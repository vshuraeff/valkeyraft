//! cluster driver: three valkey 9.2.2 containers and three valkeyraft node processes in a lane, a
//! set of ports and container names that one scenario has for itself. lock files give the lanes
//! out, so scenarios of one process and of several run beside each other; one whose subject is
//! time runs alone on the host. the driver removes only containers it created itself (by id);
//! everything is torn down on drop.

use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use anyhow::{Context, Result, bail, ensure};
use rustix::{
    fs::{FlockOperation, flock},
    io::Errno,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout},
};
pub use valkeyraft_testbed::valkey_flags;
use valkeyraft_testbed::{ALONE_LOCK, HOST_LOCK, IDENTITY, Kept, LOCK_DIR, LastWill, Profile};

use crate::client::{CallError, Client, Mode};
use crate::supervisor::{Signal, Supervised};

/// the size of a cluster when a scenario does not say another, see ClusterOpts::size
pub const NODES: usize = 3;
/// the places of one cluster: those of its start and those that come later. a lane has ports and
/// names for this many
pub const MAX_PLACES: usize = 7;
/// the image of the profile, see PROFILE_OPTS
pub const IMAGE: &str =
    "valkey/valkey:9.2.2@sha256:1789cb9924bde095461d6d1f4543deefa5929aaff7808a86f4b8f0f275a60b91";
/// docker options of a backend besides its flags: the platform and the environment of the profile in
/// docs/decisions.md section 2
pub const PROFILE_OPTS: [&str; 4] = [
    "--platform",
    "linux/amd64",
    "--env-file",
    concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/valkey.env"),
];
pub const READY_TIMEOUT: Duration = Duration::from_secs(60);
/// a part of the start of every scenario
const READY_POLL: Duration = Duration::from_millis(10);
/// where a node file of the stand says that the node listens for its own backend in a load. the
/// backend is in a container: on linux it reaches the host through the bridge gateway, and that does
/// not reach the loopback interface
const FEED_LISTEN: &str = if cfg!(target_os = "linux") {
    "0.0.0.0:0"
} else {
    "127.0.0.1:0"
};
/// the name of the host in a backend container, by --add-host
const FEED_ADVERTISE: &str = "host.docker.internal";
const LOG_TAIL: usize = 60;
/// longer than a full run in one lane: the last scenario can wait for all the others
const LOCK_TIMEOUT: Duration = Duration::from_secs(3600);
/// held shared by a scenario that goes ahead of the others: until it has its lane, none of them starts
const AHEAD_LOCK: &str = "valkeyraft-e2e-ahead.lock";
/// ordinary scenarios register here while waiting for admission
const WAITING_LOCK: &str = "valkeyraft-e2e-waiting.lock";
/// how long an alone scenario lets ordinary work go first before it starts draining the lanes
const PATIENCE: Duration = Duration::from_secs(300);
/// the ports of the places 0 to 2 of a lane are a decade in each of the ranges below, those of the
/// other places a block of twenty from EXTRA_PORTS
const MAX_LANES: u16 = 10;
/// above the backends of testbed, which end at 17399
const EXTRA_PORTS: u16 = 17400;
const HOST_LANE_LIMIT: &str = "valkeyraft-e2e-lanes";
/// 5 lanes on 16 cpus. with 10 the nodes write several times less, so scenarios miss the progress they
/// need, although the cpus are almost idle
const CPUS_PER_LANE: usize = 3;

static SEQ: AtomicUsize = AtomicUsize::new(0);
static SPOILED: Mutex<BTreeMap<u16, String>> = Mutex::new(BTreeMap::new());

/// the ports and container names that one scenario has for itself
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lane(u16);

impl Lane {
    /// a port of the place `i`. the places 0 to 2 have their ports in the decade at `base`, and the
    /// others stand in the block of the lane, four for each `kind` of port
    fn port(self, base: u16, kind: u16, i: usize) -> u16 {
        assert!(i < MAX_PLACES, "no place {i}");
        match i.checked_sub(NODES) {
            None => base + 10 * self.0 + i as u16,
            Some(later) => EXTRA_PORTS + 20 * self.0 + 4 * kind + later as u16,
        }
    }

    /// not 7000: macos listens there itself (AirPlay), and the demo of deploy/compose.yaml
    /// publishes it
    pub fn client_port(self, i: usize) -> u16 {
        self.port(17000, 0, i)
    }

    pub fn client_tls_port(self, i: usize) -> u16 {
        self.port(17105, 1, i)
    }

    /// of the admin listener
    pub fn admin_port(self, i: usize) -> u16 {
        self.port(17005, 2, i)
    }

    pub fn peer_port(self, i: usize) -> u16 {
        self.port(17100, 3, i)
    }

    pub fn backend_port(self, i: usize) -> u16 {
        self.port(17200, 4, i)
    }

    /// of the valkey container that a scenario compares a node with
    pub fn native_port(self) -> u16 {
        17203 + 10 * self.0
    }

    pub fn container_name(self, i: usize) -> String {
        format!("vr-e2e-{}-valkey-{i}", self.0)
    }

    pub fn native_name(self) -> String {
        format!("vr-e2e-{}-native", self.0)
    }

    fn node_ports(self) -> impl Iterator<Item = u16> {
        (0..MAX_PLACES).flat_map(move |i| {
            [
                self.client_port(i),
                self.admin_port(i),
                self.peer_port(i),
                self.client_tls_port(i),
            ]
        })
    }

    fn container_ports(self) -> impl Iterator<Item = u16> {
        let backends = (0..MAX_PLACES).map(move |i| self.backend_port(i));
        backends.chain([self.native_port()])
    }
}

fn lane_count(host_limit: Option<&str>, run_limit: Option<&str>) -> Result<u16> {
    let parse = |name: &str, text: &str| match text.trim().parse() {
        Ok(lanes @ 1..=MAX_LANES) => Ok(lanes),
        _ => bail!("{name} is {text:?}, expected 1 to {MAX_LANES}"),
    };
    let host_limit = match host_limit {
        Some(text) => parse(HOST_LANE_LIMIT, text)?,
        None => {
            let cpus = std::thread::available_parallelism().map_or(1, usize::from);
            (cpus / CPUS_PER_LANE).clamp(1, MAX_LANES.into()) as u16
        }
    };
    let run_limit = run_limit.map_or(Ok(MAX_LANES), |text| parse("VR_E2E_LANES", text))?;
    Ok(host_limit.min(run_limit))
}

/// fails with the holder of the port as lsof names it
fn ensure_free(port: u16) -> Result<()> {
    // asked by a connection. a listener of our own would stay for a moment in any process that another
    // test spawns meanwhile, and the node would find its port taken
    match std::net::TcpStream::connect(("127.0.0.1", port)) {
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => return Ok(()),
        Err(e) => bail!("port {port}: {e}"),
        Ok(_) => {}
    }
    let holder = Command::new("lsof")
        .args(["-nP", &format!("-iTCP:{port}"), "-sTCP:LISTEN"])
        .output()
        .map_or_else(
            |e| format!("lsof: {e}"),
            |out| String::from_utf8_lossy(&out.stdout).into_owned(),
        );
    bail!("port {port} is taken:\n{holder}")
}

/// creates a new run directory `vr-e2e-<pid>-<seq>` under `parent`, taking the next number
/// while a name is occupied (a directory kept by an earlier run with the same pid is skipped,
/// never touched); any other error is returned with its path
fn fresh_dir(parent: &Path, seq: &AtomicUsize) -> Result<PathBuf> {
    loop {
        let dir = parent.join(format!(
            "vr-e2e-{}-{}",
            std::process::id(),
            seq.fetch_add(1, Ordering::Relaxed)
        ));
        match std::fs::create_dir(&dir) {
            Ok(()) => return Ok(dir),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e).with_context(|| format!("create {}", dir.display())),
        }
    }
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// a fixture password; never printed
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(pub String);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// when a scenario gets its lane
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Turn {
    /// beside others, as soon as a lane is free
    #[default]
    Any,
    /// beside others and ahead of those that wait: for a scenario much longer than the rest, so that
    /// a run does not end with it as the last one
    First,
    /// while no other scenario runs on the host: for one whose subject is time
    Alone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientTls {
    ServerAuth,
    Mutual,
}

#[derive(Clone, Debug)]
pub struct ClusterOpts {
    /// the nodes that the cluster starts with, 3 to MAX_PLACES. the node of this base takes only
    /// odd sizes
    pub size: usize,
    pub peer_tls: bool,
    pub client_tls: Option<ClientTls>,
    pub fast_tls_reload: bool,
    pub client_write_stall_ms: Option<u64>,
    pub default_mode: Mode,
    pub fsync: &'static str,
    pub debug_faults: bool,
    pub heartbeat_ms: u64,
    pub suspect_ms: u64,
    pub lease_ms: u64,
    pub max_skew_ms: u64,
    pub read_pool: usize,
    /// MiB a node accepts for its open subscribed clients together (decisions B4)
    pub subscriber_memory_mb: usize,
    /// MiB a node holds for the requests of its clients together (decisions B4)
    pub request_memory_mb: usize,
    /// background reap (decisions B8); 0 turns it off
    pub reap_interval_ms: u64,
    pub reap_batch: usize,
    /// per place, or use the program's default, which the places above 2 always do
    pub apply_reaps: Option<[&'static str; NODES]>,
    /// places of data nodes that claim their slots ahead (R17)
    pub give_way: &'static [usize],
    /// keep the whole log for a replay from slot zero
    pub keep_log: bool,
    /// password of the initial user `default`, given to the nodes in a file (decisions B6)
    pub password: Option<Secret>,
    /// how long a stop by `terminate` may take
    pub drain_timeout_ms: u64,
    /// more lines for the file of each node with data
    pub settings: &'static str,
    /// the place of the start whose node is an arbiter, beside two masters: it has no backend and no clients
    pub arbiter: Option<usize>,
    /// more lines for the file of each arbiter
    pub arbiter_settings: &'static str,
    /// form of the log of the nodes, text or json
    pub log_format: &'static str,
    /// RUST_LOG of the nodes; otherwise the caller's, or info
    pub log_filter: Option<String>,
    /// more valkey-server arguments for the backend of one node, after those of deploy/valkey.conf
    pub backend_args: Option<(usize, &'static [&'static str])>,
    /// nodes whose backend is a container of this scenario, as one with `backend_args` is: for data
    /// that outlives its process, and for a container that stops
    pub private_backends: &'static [usize],
    /// the node program from the next start of a node on, in place of the one that this run built
    pub program: Option<PathBuf>,
    pub turn: Turn,
}

impl Default for ClusterOpts {
    fn default() -> Self {
        Self {
            size: NODES,
            default_mode: Mode::Quorum,
            peer_tls: false,
            client_tls: None,
            fast_tls_reload: false,
            client_write_stall_ms: None,
            fsync: "always",
            debug_faults: false,
            heartbeat_ms: 50,
            suspect_ms: 500,
            lease_ms: 1500,
            max_skew_ms: 2000,
            read_pool: 8,
            subscriber_memory_mb: 1024,
            request_memory_mb: 512,
            reap_interval_ms: 1000,
            reap_batch: 256,
            apply_reaps: None,
            // A full run can give one of the initial three places the distant role.
            // A scenario with its own map (including the control) overrides this.
            give_way: match std::env::var("VR_E2E_GIVE_WAY").as_deref() {
                Err(std::env::VarError::NotPresent) => &[],
                Ok("0") => &[0],
                Ok("1") => &[1],
                Ok("2") => &[2],
                _ => panic!("VR_E2E_GIVE_WAY must be 0, 1 or 2"),
            },
            keep_log: false,
            password: None,
            drain_timeout_ms: 8000,
            settings: "",
            arbiter: None,
            arbiter_settings: "",
            log_format: "text",
            log_filter: None,
            backend_args: None,
            private_backends: &[],
            program: None,
            turn: Turn::Any,
        }
    }
}

/// what the file of a node says of its cluster: the lines in front of the tables, and the tables. a joiner has
/// no member list and knows where the places of the start are, the others name these
fn membership(lane: Lane, ids: &[usize], join: bool, opts: &ClusterOpts) -> (String, String) {
    let places = ids.iter().enumerate().take(opts.size);
    let places = places.map(|(place, id)| (place, id, lane.peer_port(place)));
    if join {
        // the first state of the log names no address, and the node takes its base file by a dial of its own
        let addrs: Vec<_> = places
            .map(|(_, id, port)| format!("{id} = \"127.0.0.1:{port}\""))
            .collect();
        let addrs = addrs.join(", ");
        let keys = format!("join = true\npeer_addrs = {{ {addrs} }}\n");
        return (keys, String::new());
    }
    let tables = places.map(|(place, id, port)| {
        let role = match opts.arbiter == Some(place) {
            true => "role = \"arbiter\"\n",
            false => "",
        };
        format!("\n[[members]]\nid = {id}\naddr = \"127.0.0.1:{port}\"\n{role}")
    });
    (String::new(), tables.collect())
}

fn peer_tls(keys: &Path, id: usize) -> String {
    format!(
        "peer_tls = {{cert = {:?}, key = {:?}, ca = {:?}}}\n",
        keys.join(format!("node-{id}.pem")),
        keys.join(format!("node-{id}.key")),
        keys.join(format!("node-{id}.ca"))
    )
}

/// the same for an arbiter, which refuses each key that has no effect on it
fn arbiter_file(
    lane: Lane,
    i: usize,
    ids: &[usize],
    join: bool,
    opts: &ClusterOpts,
    wal_dir: &Path,
) -> String {
    let id = ids[i];
    let (keys, tables) = membership(lane, ids, join, opts);
    let mut s = format!(
        "cluster_name = \"stand\"\nnode_id = {id}\n\
         role = \"arbiter\"\n\
         admin_addr = \"127.0.0.1:{}\"\n\
         peer_addr = \"127.0.0.1:{}\"\n\
         wal_dir = {:?}\n\
         fsync = \"{}\"\n\
         debug_faults = {}\n\
         heartbeat_ms = {}\n\
         suspect_ms = {}\n\
         lease_ms = {}\n\
         max_skew_ms = {}\n\
         drain_timeout_ms = {}\n\
         log_format = \"{}\"\n\
         {keys}{}",
        lane.admin_port(i),
        lane.peer_port(i),
        wal_dir.display().to_string(),
        opts.fsync,
        opts.debug_faults,
        opts.heartbeat_ms,
        opts.suspect_ms,
        opts.lease_ms,
        opts.max_skew_ms,
        opts.drain_timeout_ms,
        opts.log_format,
        opts.arbiter_settings,
    );
    if opts.peer_tls {
        s += &peer_tls(&wal_dir.parent().unwrap().join("certs"), id);
    }
    s + &tables
}

/// TOML config of the node with data in place `i`, whose id is `ids[i]`
#[allow(clippy::too_many_arguments)]
fn node_file(
    lane: Lane,
    i: usize,
    ids: &[usize],
    join: bool,
    opts: &ClusterOpts,
    backend_addr: &str,
    wal_dir: &Path,
    password_file: Option<&Path>,
) -> String {
    let id = ids[i];
    let mut s = format!(
        "cluster_name = \"stand\"\nnode_id = {id}\n\
         client_addr = \"127.0.0.1:{}\"\n\
         admin_addr = \"127.0.0.1:{}\"\n\
         peer_addr = \"127.0.0.1:{}\"\n\
         backend_addr = \"{backend_addr}\"\n\
         allow_insecure = [\"backend\"]\n\
         wal_dir = {:?}\n\
         fsync = \"{}\"\n\
         default_mode = \"{}\"\n\
         debug_faults = {}\n\
         heartbeat_ms = {}\n\
         suspect_ms = {}\n\
         lease_ms = {}\n\
         max_skew_ms = {}\n\
         read_pool = {}\n\
         subscriber_memory_mb = {}\n\
         request_memory_mb = {}\n\
         reap_interval_ms = {}\n\
         reap_batch = {}\n\
         drain_timeout_ms = {}\n\
         log_format = \"{}\"\n\
         feed_listen = \"{FEED_LISTEN}\"\n\
         feed_advertise = \"{FEED_ADVERTISE}\"\n",
        lane.client_port(i),
        lane.admin_port(i),
        lane.peer_port(i),
        wal_dir.display().to_string(),
        opts.fsync,
        opts.default_mode,
        opts.debug_faults,
        opts.heartbeat_ms,
        opts.suspect_ms,
        opts.lease_ms,
        opts.max_skew_ms,
        opts.read_pool,
        opts.subscriber_memory_mb,
        opts.request_memory_mb,
        opts.reap_interval_ms,
        opts.reap_batch,
        opts.drain_timeout_ms,
        opts.log_format,
    );
    let (joins, tables) = membership(lane, ids, join, opts);
    s += &joins;
    s += opts.settings;
    if opts.give_way.contains(&i) {
        s += "give_way = true\n";
    }
    if let Some(mode) = opts.apply_reaps.as_ref().and_then(|modes| modes.get(i)) {
        s += &format!("apply_reaps = {mode:?}\n");
    }
    if opts.keep_log {
        s += "base_every_slots = 4294967296\nbase_max_slots = 4294967296\nbase_every_bytes = 1099511627776\n";
    }
    if let Some(path) = password_file {
        s += &format!("password_file = {:?}\n", path.display().to_string());
    }
    let keys = || wal_dir.parent().unwrap().join("certs");
    if opts.peer_tls {
        s += &peer_tls(&keys(), id);
    }
    if let Some(auth) = opts.client_tls {
        let keys = keys();
        s += &format!(
            "client_tls = {{addr = \"127.0.0.1:{}\", cert = {:?}, key = {:?}",
            lane.client_tls_port(i),
            keys.join(format!("node-{id}.pem")),
            keys.join(format!("node-{id}.key"))
        );
        if auth == ClientTls::Mutual {
            s += &format!(
                ", client_ca = {:?}",
                keys.join(format!("node-{id}.client-ca"))
            );
        }
        s += "}\n";
    }
    s + &tables
}

pub fn make_trial_certs(name: &str, dir: &Path) -> Result<()> {
    trial_certs(name, NODES, dir)
}

/// for the ids 0 to `nodes - 1`
fn trial_certs(name: &str, nodes: usize, dir: &Path) -> Result<()> {
    ensure!(
        Command::new("bash")
            .arg(workspace_root().join("deploy/make-certs.sh"))
            .arg(name)
            .arg(nodes.to_string())
            .arg(dir)
            .status()?
            .success(),
        "make trial certificates"
    );
    Ok(())
}

pub fn docker(args: &[&str]) -> Result<String> {
    let out = Command::new("docker")
        .args(args)
        .output()
        .context("run docker")?;
    ensure!(
        out.status.success(),
        "docker {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// what a killed run left in a lane that nobody holds: its containers, and whoever listens on its
/// ports. for None what still runs in any lane, those that this run does not use and the containers
/// of the harness before the lanes included. empty when there is nothing
pub fn leftovers(lane: Option<Lane>) -> Result<String> {
    let (name, ports): (_, Vec<u16>) = match lane {
        Some(lane) => (
            format!("name=^vr-e2e-{}-", lane.0),
            lane.node_ports().chain(lane.container_ports()).collect(),
        ),
        None => (
            "name=^vr-e2e-".into(),
            (0..MAX_LANES).flat_map(|n| Lane(n).node_ports()).collect(),
        ),
    };
    // a container that does not run disturbs nobody but the next one of its name
    let all = format!("--all={}", lane.is_some());
    let format = "container {{.Names}}: {{.Status}}";
    let mut found = docker(&["ps", &all, "--filter", &name, "--format", format])?;
    for port in ports {
        if let Err(taken) = ensure_free(port) {
            found += &format!("{taken}\n");
        }
    }
    Ok(found)
}

/// None while somebody else holds the file
fn try_lock(path: &Path, operation: FlockOperation) -> Result<Option<File>> {
    // keep the inode across runs so every waiter locks the same file
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("open e2e lock {}", path.display()))?;
    // macos deletes from /tmp what was not touched for three days, and to open or lock a file does
    // not touch it
    file.set_modified(SystemTime::now())
        .with_context(|| format!("touch e2e lock {}", path.display()))?;
    match flock(&file, operation) {
        Ok(()) => Ok(Some(file)),
        Err(Errno::WOULDBLOCK) => Ok(None),
        Err(err) => Err(err).with_context(|| format!("lock {}", path.display())),
    }
}

/// where a scenario looks for its lane
struct Host<'a> {
    /// of the lock files
    dir: &'a Path,
    lanes: u16,
    /// lanes of which a scenario of this process has reported what was left there, by failing. the
    /// others leave them out: else one such lane, free again at once, would fail most of them
    spoiled: &'a Mutex<BTreeMap<u16, String>>,
    leftovers: fn(Option<Lane>) -> Result<String>,
}

/// fails with what a killed run left where the scenario, which holds the locks of `lane`, would meet
/// it. such a run holds no lock any more, but its nodes and containers can live on
fn ensure_clean(host: &Host<'_>, lane: Lane, turn: Turn) -> Result<()> {
    const HINT: &str = "a killed run can have left it, remove it as docs/E2E.md says";
    if turn == Turn::Alone {
        let found = (host.leftovers)(None)?;
        ensure!(
            found.is_empty(),
            "this scenario runs alone, but something still runs on the host. {HINT}:\n{found}"
        );
    }
    let found = (host.leftovers)(Some(lane))?;
    if !found.is_empty() {
        let mut spoiled = host.spoiled.lock().unwrap();
        spoiled.insert(lane.0, found.clone());
        bail!("lane {} is free, but not empty. {HINT}:\n{found}", lane.0);
    }
    Ok(())
}

/// a lane that is free now, with the locks that keep it
fn try_lane(host: &Host<'_>, turn: Turn) -> Result<Option<(Lane, [File; 2])>> {
    use FlockOperation::{NonBlockingLockExclusive, NonBlockingLockShared};
    let dir = host.dir;
    let shared = match turn {
        Turn::Alone => NonBlockingLockExclusive,
        Turn::Any | Turn::First => NonBlockingLockShared,
    };
    let Some(shared) = try_lock(&dir.join(HOST_LOCK), shared)? else {
        return Ok(None);
    };
    for n in 0..host.lanes {
        let path = dir.join(format!("valkeyraft-e2e-lane-{n}.lock"));
        if let Some(lane) = try_lock(&path, NonBlockingLockExclusive)?
            && !host.spoiled.lock().unwrap().contains_key(&n)
        {
            return Ok(Some((Lane(n), [shared, lane])));
        }
    }
    Ok(None)
}

/// shared guard for one scenario's exclusive use of a lane
#[derive(Clone)]
pub struct RunLock {
    guard: Arc<RunLockGuard>,
}

struct RunLockGuard {
    lane: Lane,
    taken: Instant,
    _files: [File; 2],
    _alone: Option<File>,
}

impl Drop for RunLockGuard {
    fn drop(&mut self) {
        println!(
            "lane {} is free after {:?}",
            self.lane.0,
            self.taken.elapsed()
        );
    }
}

impl RunLock {
    pub fn lane(&self) -> Lane {
        self.guard.lane
    }

    /// for what the scenario creates in the lane: the shell keeps the lane until it has removed it
    pub fn will(&self) -> Result<LastWill> {
        let [host, lane] = &self.guard._files;
        LastWill::new([host.try_clone()?, lane.try_clone()?])
    }
}

/// waits for a free lane, and fails with what a killed run left in it (Host::spoiled)
pub async fn acquire(turn: Turn) -> Result<RunLock> {
    ensure!(
        std::env::var("VR_E2E").as_deref() == Ok("1"),
        "e2e tests need docker and VR_E2E=1 (docs/E2E.md)"
    );
    let dir = Path::new(LOCK_DIR);
    let limit_path = dir.join(HOST_LANE_LIMIT);
    let host_limit = match std::fs::read_to_string(&limit_path) {
        Ok(limit) => Some(limit),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e).with_context(|| format!("read {}", limit_path.display())),
    };
    let run_limit = std::env::var("VR_E2E_LANES");
    let lanes = lane_count(host_limit.as_deref(), run_limit.ok().as_deref())?;
    let turn = if turn == Turn::Any && std::env::var("VR_E2E_FILTERED").as_deref() == Ok("1") {
        Turn::First
    } else {
        turn
    };
    let host = Host {
        dir,
        lanes,
        spoiled: &SPOILED,
        leftovers,
    };
    acquire_in(&host, turn, PATIENCE, LOCK_TIMEOUT).await
}

async fn acquire_in(
    host: &Host<'_>,
    turn: Turn,
    patience: Duration,
    timeout: Duration,
) -> Result<RunLock> {
    use FlockOperation::{NonBlockingLockExclusive as Exclusive, NonBlockingLockShared as Shared};

    let asked = Instant::now();
    let mut patient_since = asked;
    let lanes = host.lanes;
    let alone_path = host.dir.join(ALONE_LOCK);
    let waiting_path = host.dir.join(WAITING_LOCK);
    let ahead_path = host.dir.join(AHEAD_LOCK);
    let mut alone = None;
    let mut waiting = None;
    let mut ahead = None;
    loop {
        {
            let spoiled = host.spoiled.lock().unwrap();
            ensure!(
                spoiled.len() < lanes.into(),
                "none of the {lanes} lanes is empty, see docs/E2E.md:\n{}",
                spoiled.values().cloned().collect::<String>()
            );
        }
        let taken = match turn {
            Turn::Alone => {
                if alone.is_none() {
                    alone = try_lock(&alone_path, Exclusive)?;
                    if alone.is_none() && try_lock(&host.dir.join(HOST_LOCK), Shared)?.is_none() {
                        // reset only for a running alone scenario, not for a probe of the gate
                        patient_since = Instant::now();
                    }
                }
                let patient = patient_since.elapsed() < patience;
                let idle = if alone.is_some() && patient {
                    try_lock(&waiting_path, Exclusive)?
                } else {
                    None
                };
                let taken = if alone.is_some() && (!patient || idle.is_some()) {
                    try_lane(host, turn)?
                } else {
                    None
                };
                if taken.is_none() && patient {
                    alone = None;
                }
                taken
            }
            Turn::First | Turn::Any => {
                if waiting.is_none() {
                    waiting = try_lock(&waiting_path, Shared)?;
                }
                if turn == Turn::First && ahead.is_none() {
                    ahead = try_lock(&ahead_path, Shared)?;
                }
                let any = if turn == Turn::Any {
                    try_lock(&ahead_path, Exclusive)?
                } else {
                    None
                };
                if waiting.is_some()
                    && (ahead.is_some() || any.is_some())
                    && let Some(_admission) = try_lock(&alone_path, Shared)?
                {
                    try_lane(host, turn)?
                } else {
                    None
                }
            }
        };
        if let Some((lane, files)) = taken {
            drop(waiting);
            drop(ahead);
            ensure_clean(host, lane, turn)?;
            println!(
                "lane {} of {lanes}, turn {turn:?}, after {:?}",
                lane.0,
                asked.elapsed()
            );
            return Ok(RunLock {
                guard: Arc::new(RunLockGuard {
                    lane,
                    taken: Instant::now(),
                    _files: files,
                    _alone: alone,
                }),
            });
        }
        ensure!(
            asked.elapsed() < timeout,
            "no free lane of {lanes} after {timeout:?}: the locks are {}/valkeyraft-e2e*",
            host.dir.display()
        );
        sleep(Duration::from_millis(200)).await;
    }
}

enum Backend {
    /// a new process without data in a container that stays (docs/E2E.md)
    Kept(Kept),
    /// a container of this scenario, by the id that docker confirmed creating
    Private { id: String, name: String },
    /// the node of this place is an arbiter
    None,
}

/// the backends of the nodes, by place, each with the valkey flags of deploy/valkey.conf and the
/// environment of deploy/valkey.env. removes only what it has created itself
pub struct Backends {
    nodes: Vec<Backend>,
    /// ends before the lock does: it holds the lane too
    will: LastWill,
    lock: RunLock,
}

impl Backends {
    pub async fn start() -> Result<Backends> {
        let lock = acquire(Turn::Any).await?;
        Backends::start_under(&lock, &ClusterOpts::default()).await
    }

    /// retains the caller's lock through teardown. docker's exclusive name creation fails when a
    /// name is occupied; that container is left alone and the containers created so far are
    /// removed
    pub async fn start_under(lock: &RunLock, opts: &ClusterOpts) -> Result<Backends> {
        let size = opts.size;
        ensure!(
            (NODES..=MAX_PLACES).contains(&size),
            "a cluster of {size} nodes: this harness runs {NODES} to {MAX_PLACES}"
        );
        let profile = profile()?;
        let mut backends = Backends {
            nodes: Vec::new(),
            will: lock.will()?,
            lock: lock.clone(),
        };
        let private = |i: &usize| is_private(opts, *i);
        let arbiter = |i: &usize| opts.arbiter == Some(*i);
        let mut kept = std::thread::scope(|s| {
            let leases: Vec<_> = (0..size)
                .filter(|i| !private(i) && !arbiter(i))
                .map(|_| s.spawn(|| Kept::lease(&profile)))
                .collect();
            let leases = leases.into_iter().map(|t| t.join().expect("lease"));
            leases.collect::<Result<Vec<_>>>()
        })?;
        for i in 0..size {
            if arbiter(&i) {
                backends.nodes.push(Backend::None);
            } else if private(&i) {
                backends.start_private(i, &profile.flags, opts)?;
            } else {
                let kept = kept.pop().expect("a lease for each");
                backends.nodes.push(Backend::Kept(kept));
            }
        }
        for i in (0..size).filter(private) {
            backends.wait_ready(i).await?;
        }
        Ok(backends)
    }

    /// the backend of one more place
    async fn add(&mut self, opts: &ClusterOpts) -> Result<()> {
        let i = self.nodes.len();
        let profile = profile()?;
        if is_private(opts, i) {
            self.start_private(i, &profile.flags, opts)?;
        } else {
            self.nodes.push(Backend::Kept(Kept::lease(&profile)?));
        }
        Ok(())
    }

    /// the container of node `i`, which is the next one
    fn start_private(&mut self, i: usize, flags: &[String], opts: &ClusterOpts) -> Result<()> {
        let extra = opts.backend_args.filter(|(node, _)| *node == i);
        let extra = extra.map_or(&[][..], |(_, args)| args);
        let lane = self.lock.lane();
        let name = lane.container_name(i);
        let port = format!("127.0.0.1:{}:6379", lane.backend_port(i));
        let mut args = vec![
            "--name",
            &name,
            "-p",
            &port,
            "--add-host=host.docker.internal:host-gateway",
        ];
        args.extend(PROFILE_OPTS);
        // by its path: otherwise it does not find itself again, see bounce_backend. the entrypoint
        // changes to this user only for the bare name
        args.extend(["--user", "valkey", IMAGE, "/usr/local/bin/valkey-server"]);
        args.extend(flags.iter().map(String::as_str));
        args.extend(extra);
        // docker lets only one container have the name
        let identity = format!("--{IDENTITY}");
        args.extend([&*identity, &name]);
        let id = self.will.create(&args).map_err(|e| {
            if format!("{e:#}").contains("is already in use") {
                anyhow::anyhow!(
                    "container name {name} is occupied by a container this run did not \
                     create and will not remove; if it is a stale leftover, remove it with \
                     `docker rm -f {name}`: {e:#}"
                )
            } else {
                e
            }
        })?;
        // owned from here on, so a start that fails (port in use) is cleaned up too
        self.nodes.push(Backend::Private {
            id: id.clone(),
            name,
        });
        docker(&["start", &id])?;
        Ok(())
    }

    fn private_ids(&self) -> impl Iterator<Item = &str> {
        self.nodes.iter().filter_map(|backend| match backend {
            Backend::Kept(_) | Backend::None => None,
            Backend::Private { id, .. } => Some(id.as_str()),
        })
    }

    /// for what a kept backend cannot do: its data is gone with its process, and its container is
    /// not the scenario's to stop
    fn private(&self, i: usize) -> Result<&str> {
        match &self.nodes[i] {
            Backend::Private { id, .. } => Ok(id),
            Backend::Kept(_) => {
                bail!("backend {i} is a kept one, see ClusterOpts::private_backends")
            }
            Backend::None => bail!("node {i} is an arbiter, it has no backend"),
        }
    }

    async fn wait_ready(&self, i: usize) -> Result<()> {
        let deadline = Instant::now() + READY_TIMEOUT;
        let mut c = self.client(i).with_timeout(Duration::from_secs(1));
        while let Err(e) = c.query(&redis::cmd("PING")).await {
            ensure!(Instant::now() < deadline, "backend {i} is not ready: {e}");
            sleep(READY_POLL).await;
        }
        Ok(())
    }

    /// a client of backend `i` itself. each of its connections first shows that it leads to this
    /// backend, so what the client changes or flushes is the scenario's own
    pub fn client(&self, i: usize) -> Client {
        Client::new(i, self.addr(i)).with_identity(self.identity(i))
    }

    fn identity(&self, i: usize) -> &str {
        match &self.nodes[i] {
            Backend::Kept(kept) => kept.identity(),
            Backend::Private { name, .. } => name,
            Backend::None => panic!("node {i} is an arbiter, it has no backend"),
        }
    }

    pub fn addr(&self, i: usize) -> String {
        match &self.nodes[i] {
            Backend::Kept(kept) => kept.addr(),
            Backend::Private { .. } => {
                format!("127.0.0.1:{}", self.lock.lane().backend_port(i))
            }
            Backend::None => panic!("node {i} is an arbiter, it has no backend"),
        }
    }

    fn has(&self, i: usize) -> bool {
        !matches!(self.nodes[i], Backend::None)
    }

    /// of each place that has one
    pub fn addrs(&self) -> Vec<String> {
        let places = (0..self.nodes.len()).filter(|&i| self.has(i));
        places.map(|i| self.addr(i)).collect()
    }
}

/// what every backend of a scenario is started with
fn profile() -> Result<Profile<'static>> {
    let conf = std::fs::read_to_string(workspace_root().join("deploy/valkey.conf"))
        .context("read deploy/valkey.conf")?;
    let [_, platform, _, env_file] = PROFILE_OPTS;
    Ok(Profile {
        image: IMAGE,
        platform,
        env_file: Path::new(env_file),
        flags: valkey_flags(&conf),
    })
}

fn is_private(opts: &ClusterOpts, i: usize) -> bool {
    opts.private_backends.contains(&i) || opts.backend_args.is_some_and(|(node, _)| node == i)
}

impl Drop for Backends {
    fn drop(&mut self) {
        let mut args = vec!["rm", "-f", "-v"];
        args.extend(self.private_ids());
        if args.len() > 3
            && let Err(e) = docker(&args)
        {
            eprintln!("teardown: {e}");
        }
    }
}

/// how long each part of a scenario took, printed when all is torn down: `phases`, the name of the
/// test, and `name=seconds` for each part
struct Phases {
    line: String,
    since: Instant,
}

impl Phases {
    fn begin() -> Phases {
        let test = std::thread::current();
        Phases {
            line: format!("phases {}", test.name().unwrap_or("-")),
            since: Instant::now(),
        }
    }

    fn end(&mut self, phase: &str) {
        self.line += &format!(" {phase}={:.3}", self.since.elapsed().as_secs_f64());
        self.since = Instant::now();
    }
}

impl Drop for Phases {
    fn drop(&mut self) {
        self.end("teardown");
        println!("{}", self.line);
    }
}

pub struct Cluster {
    pub opts: ClusterOpts,
    dir: PathBuf,
    bin: PathBuf,
    /// by place
    procs: Vec<Option<Supervised>>,
    /// the node id of each place. equal to the place for the places of the start; a place that comes
    /// later has an id that no node had
    ids: Vec<usize>,
    backends: Backends,
    /// keep the temp dir on drop (a start that failed has no panic to signal it)
    keep_dir: bool,
    /// user and password of the clients this harness opens
    credentials: Option<(String, Secret)>,
    /// the last field: the teardown of the others is a phase too
    phases: Phases,
}

impl Cluster {
    /// starts the backends and all nodes and waits until every node answers PING with +PONG
    pub async fn start(opts: ClusterOpts) -> Result<Cluster> {
        let mut cluster = Self::prepare(opts).await?;
        for i in 0..cluster.opts.size {
            cluster.start_node(i)?;
        }
        for i in 0..cluster.opts.size {
            if let Err(e) = cluster.wait_ready(i, READY_TIMEOUT).await {
                cluster.keep_dir = true;
                return Err(e);
            }
        }
        cluster.phases.end("nodes");
        Ok(cluster)
    }

    /// Start the backends and write the files. The caller chooses the order of the first starts.
    pub async fn prepare(opts: ClusterOpts) -> Result<Cluster> {
        let mut phases = Phases::begin();
        let lock = acquire(opts.turn).await?;
        phases.end("lane");
        let backends = Backends::start_under(&lock, &opts).await?;
        phases.end("backends");
        let root = workspace_root();
        let bin = std::env::var_os("VR_BIN")
            .map_or_else(|| root.join("target/release/valkeyraft"), |p| root.join(p));
        ensure!(
            bin.is_file(),
            "node binary {} not found: cargo build --release -p valkeyraft-server, or set VR_BIN",
            bin.display()
        );
        let dir = fresh_dir(&std::env::temp_dir(), &SEQ)?;
        let size = opts.size;
        let mut cluster = Cluster {
            opts,
            dir,
            bin,
            procs: (0..size).map(|_| None).collect(),
            ids: (0..size).collect(),
            backends,
            keep_dir: false,
            credentials: None,
            phases,
        };
        let keys = cluster.dir.join("certs");
        if cluster.opts.peer_tls || cluster.opts.client_tls.is_some() {
            // one more for the first place that comes later
            trial_certs("stand", size + 1, &keys)?;
        }
        let password_file = cluster.dir.join("password");
        if let Some(password) = cluster.opts.password.clone() {
            std::fs::write(&password_file, &password.0)?;
            cluster.credentials = Some(("default".into(), password));
        }
        for i in 0..=size {
            if cluster.opts.peer_tls {
                std::fs::copy(keys.join("ca.pem"), keys.join(format!("node-{i}.ca")))?;
            }
            if cluster.opts.client_tls == Some(ClientTls::Mutual) {
                std::fs::copy(
                    keys.join("ca.pem"),
                    keys.join(format!("node-{i}.client-ca")),
                )?;
            }
        }
        for i in 0..size {
            std::fs::create_dir_all(cluster.wal_dir(i))?;
            cluster.write_config(i, false)?;
        }
        Ok(cluster)
    }

    /// one more place: its backend, directories and node file, for a node that is added to the
    /// cluster. the node is not started
    pub async fn add_place(&mut self) -> Result<usize> {
        self.add_place_for(false).await
    }

    /// the same for an arbiter, which gets no backend
    pub async fn add_arbiter_place(&mut self) -> Result<usize> {
        self.add_place_for(true).await
    }

    async fn add_place_for(&mut self, arbiter: bool) -> Result<usize> {
        let place = self.places();
        ensure!(place < MAX_PLACES, "a cluster has {MAX_PLACES} places");
        ensure!(
            !(self.opts.peer_tls || self.opts.client_tls.is_some()) || place == self.opts.size,
            "add_place: there is a trial certificate for one node that comes later"
        );
        let id = self.ids.iter().max().map_or(0, |id| id + 1);
        self.ids.push(id);
        let added = self.prepare_place(place, arbiter).await;
        if added.is_err() {
            self.ids.pop();
        }
        added.map(|()| place)
    }

    async fn prepare_place(&mut self, place: usize, arbiter: bool) -> Result<()> {
        // asked before there is a backend, with the port that a private one would have
        let later = format!("127.0.0.1:{}", self.lane().backend_port(place));
        self.write_config_at(place, true, (!arbiter).then_some(&later))?;
        let check = Command::new(self.program())
            .args(["check-config", "--config"])
            .arg(self.config_path(place))
            .output()
            .context("run check-config")?;
        ensure!(
            check.status.success(),
            "add_place: the node of this build refuses the file of a node that joins:\n{}",
            String::from_utf8_lossy(&check.stderr).trim()
        );
        // an attempt that failed behind this point left the backend of this place
        if self.backends.nodes.len() == place {
            match arbiter {
                true => self.backends.nodes.push(Backend::None),
                false => self.backends.add(&self.opts).await?,
            }
        }
        if !arbiter {
            self.backends.wait_ready(place).await?;
        }
        std::fs::create_dir_all(self.wal_dir(place))?;
        self.write_config(place, true)?;
        self.procs.push(None);
        Ok(())
    }

    fn write_config(&self, i: usize, join: bool) -> Result<()> {
        let addr = self.backends.has(i).then(|| self.backends.addr(i));
        self.write_config_at(i, join, addr.as_ref())
    }

    /// the file of an arbiter when there is no address of a backend
    fn write_config_at(&self, i: usize, join: bool, backend: Option<&String>) -> Result<()> {
        let password_file = self.dir.join("password");
        let (lane, ids, opts, wal_dir) = (self.lane(), &self.ids, &self.opts, self.wal_dir(i));
        let text = match backend {
            None => arbiter_file(lane, i, ids, join, opts, &wal_dir),
            Some(backend) => node_file(
                lane,
                i,
                ids,
                join,
                opts,
                backend,
                &wal_dir,
                opts.password.as_ref().map(|_| password_file.as_path()),
            ),
        };
        std::fs::write(self.config_path(i), text)?;
        Ok(())
    }

    /// the node program from the next start on
    fn program(&self) -> &Path {
        self.opts.program.as_ref().unwrap_or(&self.bin)
    }

    /// the places of the cluster, running or not
    pub fn places(&self) -> usize {
        self.procs.len()
    }

    /// the node id of the place `i`
    pub fn id(&self, i: usize) -> usize {
        self.ids[i]
    }

    fn config_path(&self, i: usize) -> PathBuf {
        self.dir.join(format!("node{i}.toml"))
    }

    fn wal_dir(&self, i: usize) -> PathBuf {
        self.dir.join(format!("node{i}"))
    }

    fn log_path(&self, i: usize) -> PathBuf {
        self.dir.join(format!("node{i}.log"))
    }

    pub fn lane(&self) -> Lane {
        self.backends.lock.lane()
    }

    pub fn run_lock(&self) -> RunLock {
        self.backends.lock.clone()
    }

    pub fn addr(&self, i: usize) -> String {
        format!("127.0.0.1:{}", self.lane().client_port(i))
    }

    /// what the admin listener of node `i` answers to a path: the status code and the body. it answers
    /// whatever the node does, so an error is one of the scenario
    pub async fn admin(&self, i: usize, path: &str) -> Result<(u16, String)> {
        let ask = async {
            let addr = ("127.0.0.1", self.lane().admin_port(i));
            let mut stream = TcpStream::connect(addr).await?;
            let request = format!("GET {path} HTTP/1.1\r\nHost: node\r\n\r\n");
            stream.write_all(request.as_bytes()).await?;
            let mut answer = String::new();
            stream.read_to_string(&mut answer).await?;
            std::io::Result::Ok(answer)
        };
        let answer = timeout(Duration::from_secs(5), ask)
            .await
            .with_context(|| format!("{path} of node {i} hangs"))?
            .with_context(|| format!("{path} of node {i}"))?;
        let (head, body) = answer.split_once("\r\n\r\n").context("an HTTP answer")?;
        let code = head.split(' ').nth(1).context("a status code")?.parse()?;
        Ok((code, body.trim_end().to_owned()))
    }

    pub fn addrs(&self) -> Vec<(usize, String)> {
        (0..self.places()).map(|i| (i, self.addr(i))).collect()
    }

    /// an arbiter votes and keeps the log. nobody can ask it anything but its admin listener
    pub fn is_arbiter(&self, i: usize) -> bool {
        !self.backends.has(i)
    }

    /// for reading; what changes a backend goes through `backend`. an arbiter has no address among them
    pub fn backend_addrs(&self) -> Vec<String> {
        self.backends.addrs()
    }

    pub fn backend_addr(&self, i: usize) -> String {
        self.backends.addr(i)
    }

    /// see Backends::client
    pub fn backend(&self, i: usize) -> Client {
        self.backends.client(i)
    }

    /// what backend `i` answers to CONFIG GET with IDENTITY
    pub fn backend_identity(&self, i: usize) -> &str {
        self.backends.identity(i)
    }

    /// the name of the container that backend `i` runs in
    pub fn backend_container(&self, i: usize) -> &str {
        match &self.backends.nodes[i] {
            Backend::Kept(kept) => kept.container(),
            Backend::Private { name, .. } => name,
            Backend::None => panic!("node {i} is an arbiter, it has no backend"),
        }
    }

    pub fn client(&self, i: usize) -> Client {
        let client = Client::new(i, self.addr(i));
        match &self.credentials {
            Some((user, password)) => client.with_auth(user, &password.0),
            None => client,
        }
    }

    /// the user and password of the clients this harness opens from now on (readiness, quiesce)
    pub fn set_credentials(&mut self, user: &str, password: Secret) {
        self.credentials = Some((user.into(), password));
    }

    /// the run's directory: configs, WALs and node logs
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// everything node `i` has logged so far
    pub fn log(&self, i: usize) -> String {
        std::fs::read_to_string(self.log_path(i)).unwrap_or_default()
    }

    pub fn is_running(&self, i: usize) -> bool {
        self.procs[i].is_some()
    }

    /// starts a stopped node without waiting for it to serve clients
    pub fn start_node(&mut self, i: usize) -> Result<()> {
        self.start_node_with_stderr(i, None)
    }

    /// the log file unless the test supplies its own stderr
    pub fn start_node_with_stderr(&mut self, i: usize, stderr: Option<Stdio>) -> Result<()> {
        ensure!(!self.is_running(i), "node {i} is running");
        ensure_free(self.lane().client_port(i))?;
        ensure_free(self.lane().admin_port(i))?;
        ensure_free(self.lane().peer_port(i))?;
        if self.opts.client_tls.is_some() {
            ensure_free(self.lane().client_tls_port(i))?;
        }
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_path(i))?;
        // the lane and the backend are nobody else's as long as the node lives
        let [host, lane] = &self.backends.lock.guard._files;
        let lease = match &self.backends.nodes[i] {
            Backend::Kept(kept) => Some(kept.share()?),
            Backend::Private { .. } | Backend::None => None,
        };
        let locks: Vec<&File> = [host, lane].into_iter().chain(&lease).collect();
        let mut cmd = Supervised::command(self.program())?;
        cmd.arg("--config")
            .arg(self.config_path(i))
            .stdout(log.try_clone()?)
            .stderr(stderr.unwrap_or_else(|| log.into()));
        if self.opts.fast_tls_reload {
            cmd.env("VR_TEST_TLS_RELOAD", "1");
        }
        if let Some(ms) = self.opts.client_write_stall_ms {
            cmd.env("VR_TEST_CLIENT_WRITE_STALL_MS", ms.to_string());
        }
        if let Some(filter) = &self.opts.log_filter {
            cmd.env("RUST_LOG", filter);
        } else if std::env::var_os("RUST_LOG").is_none() {
            cmd.env("RUST_LOG", "info");
        }
        self.procs[i] = Some(Supervised::start(cmd, &locks)?);
        Ok(())
    }

    /// fails when a node has ended that nobody here stopped
    pub fn all_alive(&mut self) -> Result<()> {
        for i in 0..self.places() {
            if let Some(child) = &mut self.procs[i]
                && let Some(status) = child.try_wait()?
            {
                bail!("node {i} ended by itself: {status}\n{}", self.log_tail(i));
            }
        }
        Ok(())
    }

    /// SIGKILL, and waits for the end; a no-op for a node that is not running
    pub fn kill(&mut self, i: usize) {
        self.procs[i] = None;
    }

    /// SIGTERM: the node drains and ends on its own, which `wait_exit` sees
    pub fn terminate(&self, i: usize) -> Result<()> {
        self.signal(i, Signal::TERM)
    }

    /// terminates the nodes, then stops all backend containers, which have to be private, without
    /// removing them
    pub fn stop_all(&mut self) -> Result<()> {
        let ids = self.all_private()?;
        for i in 0..self.places() {
            if self.is_running(i) {
                self.terminate(i)?;
            }
        }
        for child in &mut self.procs {
            if let Some(mut process) = child.take() {
                process.wait().context("wait for node to stop")?;
            }
        }
        let mut args = vec!["stop"];
        args.extend(ids.iter().map(String::as_str));
        docker(&args)?;
        Ok(())
    }

    fn all_private(&self) -> Result<Vec<String>> {
        let ids = (0..self.places()).map(|i| self.backends.private(i).map(String::from));
        ids.collect()
    }

    /// starts the previously stopped containers without starting the nodes
    pub async fn start_backends(&self) -> Result<()> {
        let ids = self.all_private()?;
        let mut args = vec!["start"];
        args.extend(ids.iter().map(String::as_str));
        docker(&args)?;
        for i in 0..self.places() {
            self.backends.wait_ready(i).await?;
        }
        Ok(())
    }

    /// discards the wal of a stopped node in this harness. its id is lost with it (decisions A12):
    /// the process that starts on the empty directory under the old id is refused with `lost_log` by
    /// the nodes that know the log of that id, and never serves. after a wipe of every node there
    /// is none of them, and the cluster starts for the first time
    pub fn wipe_wal(&self, i: usize) -> Result<()> {
        ensure!(!self.is_running(i), "node {i} is running");
        std::fs::remove_dir_all(self.wal_dir(i)).with_context(|| format!("wipe wal of node {i}"))
    }

    /// `restart_backend_under_node` while its frontend is stopped
    pub async fn restart_backend(&self, i: usize) -> Result<()> {
        ensure!(!self.is_running(i), "node {i} is running");
        self.restart_backend_under_node(i).await
    }

    /// a new process in place of the backend whatever its frontend does, which has to recover on its
    /// own. a kept backend starts empty. a private one ends without a save and loads what it had
    /// persisted
    pub async fn restart_backend_under_node(&self, i: usize) -> Result<()> {
        if let Backend::Kept(kept) = &self.backends.nodes[i] {
            return kept.restart();
        }
        self.bounce_backend(i, Duration::ZERO).await?;
        self.backends.wait_ready(i).await
    }

    /// the same for a private backend, without waiting until it has loaded and answers. nothing listens
    /// for the time `down`. valkey does this itself, in its container: docker can need longer for a
    /// start than a node waits for its backend
    pub async fn bounce_backend(&self, i: usize, down: Duration) -> Result<()> {
        self.backends.private(i)?;
        let mut crash = redis::cmd("DEBUG");
        crash.arg("CRASH-AND-RECOVER").arg(down.as_millis() as u64);
        let ended = self.backend(i).query_ends(&crash).await;
        ended.with_context(|| format!("backend {i} did not end"))
    }

    pub fn pause(&self, i: usize) -> Result<()> {
        self.signal(i, Signal::STOP)
    }

    pub fn resume(&self, i: usize) -> Result<()> {
        self.signal(i, Signal::CONT)
    }

    /// bytes of memory that the process of the node holds
    pub fn memory(&self, i: usize) -> Result<u64> {
        let node = self.procs[i].as_ref().context("node is not running")?;
        node.memory()
    }

    fn signal(&self, i: usize, signal: Signal) -> Result<()> {
        let node = self.procs[i].as_ref().context("node is not running")?;
        let sent = node.signal(signal);
        sent.with_context(|| format!("{signal:?} to node {i}"))
    }

    /// kills the node if it runs, starts it again with the same config and wal dir, waits ready
    pub async fn restart(&mut self, i: usize) -> Result<()> {
        self.kill(i);
        self.start_node(i)?;
        self.wait_ready(i, READY_TIMEOUT).await
    }

    pub async fn wait_ready(&mut self, i: usize, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let mut c = self.client(i).with_timeout(Duration::from_secs(1));
        loop {
            let child = self.procs[i].as_mut().context("node is not running")?;
            if let Some(status) = child.try_wait()? {
                bail!("node {i} exited with {status}\n{}", self.log_tail(i));
            }
            let ready = match self.is_arbiter(i) {
                true => matches!(self.admin(i, "/readyz").await, Ok((200, _))),
                false => c.ping().await,
            };
            if ready {
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!("node {i} not ready after {timeout:?}\n{}", self.log_tail(i));
            }
            sleep(READY_POLL).await;
        }
    }

    /// waits until the log of node `i` contains `needle`
    pub async fn wait_log(&self, i: usize, needle: &str, timeout: Duration) -> Result<()> {
        self.wait_log_since(i, 0, needle, timeout).await.map(drop)
    }

    /// the length of node `i`'s log so far: taken before `start_node`, it marks where that boot's
    /// lines begin (the log is appended to across boots)
    pub fn log_len(&self, i: usize) -> usize {
        std::fs::metadata(self.log_path(i)).map_or(0, |m| m.len() as usize)
    }

    /// waits until node `i` has logged `needle` after the first `from` bytes of its log; the
    /// log from there on
    pub async fn wait_log_since(
        &self,
        i: usize,
        from: usize,
        needle: &str,
        timeout: Duration,
    ) -> Result<String> {
        let deadline = Instant::now() + timeout;
        loop {
            let text = std::fs::read_to_string(self.log_path(i)).unwrap_or_default();
            if let Some(since) = text.get(from..)
                && since.contains(needle)
            {
                return Ok(since.to_string());
            }
            ensure!(
                Instant::now() < deadline,
                "node {i} did not log {needle:?} within {timeout:?}\n{}",
                self.log_tail(i)
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// waits until node `i` has exited on its own and reaps it
    pub async fn wait_exit(&mut self, i: usize, timeout: Duration) -> Result<ExitStatus> {
        let deadline = Instant::now() + timeout;
        loop {
            let child = self.procs[i].as_mut().context("node is not running")?;
            if let Some(status) = child.try_wait()? {
                self.procs[i] = None;
                return Ok(status);
            }
            ensure!(
                Instant::now() < deadline,
                "node {i} still running after {timeout:?}"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    /// RING SYNC on `nodes`, tried again while a node answers LOADING: a restarted node is ready for
    /// reads before it has settled its reserved own slots, and refuses every write until then (A15). so does one
    /// that a load has left far behind, with another word
    pub async fn settled(&self, nodes: impl IntoIterator<Item = usize>) -> Result<()> {
        let started = Instant::now();
        for i in nodes {
            let mut client = self.client(i);
            let (asked, mut refused) = (Instant::now(), 0);
            while let Err(e) = client.sync().await {
                let later = match &e {
                    CallError::Failed(m) => m.starts_with("LOADING"),
                    CallError::Unknown(m) => m.ends_with("slots behind the cluster"),
                };
                ensure!(
                    later && started.elapsed() < READY_TIMEOUT,
                    "RING SYNC on node {i}: {e}"
                );
                refused += 1;
                sleep(Duration::from_millis(50)).await;
            }
            if refused > 0 {
                let waited = asked.elapsed();
                println!("node {i} refused {refused} RING SYNC, for {waited:?}");
            }
        }
        Ok(())
    }

    /// RING SYNC on every running node, then waits until their applied slots are equal and
    /// unchanged across two polls
    pub async fn quiesce(&self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let mut clients: Vec<Client> = (0..self.places())
            .filter(|&i| self.is_running(i) && !self.is_arbiter(i))
            .map(|i| self.client(i))
            .collect();
        for c in &mut clients {
            while let Err(e) = c.sync().await {
                ensure!(
                    Instant::now() < deadline,
                    "RING SYNC on node {}: {e}",
                    c.node()
                );
                sleep(Duration::from_millis(100)).await;
            }
        }
        let mut last = None;
        loop {
            let mut applied = Vec::new();
            for c in &mut clients {
                applied.push(c.info().await.ok().and_then(|info| info.num("applied")));
            }
            let settled = applied.iter().all(|a| a.is_some() && *a == applied[0]);
            if settled && last.as_ref() == Some(&applied) {
                return Ok(());
            }
            ensure!(
                Instant::now() < deadline,
                "cluster did not quiesce: applied {applied:?}"
            );
            last = Some(applied);
            sleep(Duration::from_millis(250)).await;
        }
    }

    pub fn log_tail(&self, i: usize) -> String {
        let text = std::fs::read_to_string(self.log_path(i)).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        let tail = lines[lines.len().saturating_sub(LOG_TAIL)..].join("\n");
        format!(
            "--- {} (last {LOG_TAIL} lines) ---\n{tail}",
            self.log_path(i).display()
        )
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.phases.end("body");
        let failed = std::thread::panicking();
        for i in 0..self.places() {
            self.kill(i);
            if failed {
                eprintln!("{}", self.log_tail(i));
            }
        }
        if failed || self.keep_dir {
            eprintln!("node logs kept in {}", self.dir.display());
        } else if let Err(e) = std::fs::remove_dir_all(&self.dir) {
            eprintln!("teardown: remove {}: {e}", self.dir.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{future::poll_fn, pin::pin, task::Poll};

    use super::*;

    #[test]
    fn config_matches_contract() {
        let opts = ClusterOpts {
            debug_faults: true,
            default_mode: Mode::Full,
            ..ClusterOpts::default()
        };
        let text = node_file(
            Lane(2),
            1,
            &[0, 1, 2],
            false,
            &opts,
            "127.0.0.1:17321",
            Path::new("/tmp/vr \"x\"/node1"),
            Some(Path::new("/tmp/vr/password")),
        );
        let t: toml::Table = toml::from_str(&text).expect("valid toml");
        assert_eq!(t["node_id"].as_integer(), Some(1));
        assert_eq!(t["client_addr"].as_str(), Some("127.0.0.1:17021"));
        assert_eq!(t["admin_addr"].as_str(), Some("127.0.0.1:17026"));
        assert_eq!(t["peer_addr"].as_str(), Some("127.0.0.1:17121"));
        assert_eq!(t["backend_addr"].as_str(), Some("127.0.0.1:17321"));
        let allowed = t["allow_insecure"].as_array().unwrap();
        assert_eq!(allowed.len(), 1);
        assert_eq!(allowed[0].as_str(), Some("backend"));
        assert_eq!(t["wal_dir"].as_str(), Some("/tmp/vr \"x\"/node1"));
        assert_eq!(t["default_mode"].as_str(), Some("full"));
        assert_eq!(t["fsync"].as_str(), Some("always"));
        assert_eq!(t["log_format"].as_str(), Some("text"));
        assert_eq!(t["feed_listen"].as_str(), Some(FEED_LISTEN));
        assert_eq!(t["feed_advertise"].as_str(), Some("host.docker.internal"));
        assert_eq!(t["debug_faults"].as_bool(), Some(true));
        assert_eq!(t["password_file"].as_str(), Some("/tmp/vr/password"));
        for key in [
            "heartbeat_ms",
            "suspect_ms",
            "lease_ms",
            "max_skew_ms",
            "read_pool",
            "subscriber_memory_mb",
            "request_memory_mb",
            "reap_interval_ms",
            "reap_batch",
        ] {
            assert!(t[key].as_integer().is_some(), "{key}");
        }
        let members: Vec<(i64, &str)> = t["members"]
            .as_array()
            .expect("members")
            .iter()
            .map(|p| (p["id"].as_integer().unwrap(), p["addr"].as_str().unwrap()))
            .collect();
        assert_eq!(
            members,
            [
                (0, "127.0.0.1:17120"),
                (1, "127.0.0.1:17121"),
                (2, "127.0.0.1:17122")
            ]
        );
    }

    #[test]
    fn the_file_of_a_joiner_and_of_a_larger_cluster() {
        let opts = ClusterOpts {
            size: 5,
            ..ClusterOpts::default()
        };
        let file = |i, ids: &[usize], join| {
            let wal = Path::new("/tmp/vr/node");
            let text = node_file(Lane(2), i, ids, join, &opts, "127.0.0.1:1", wal, None);
            toml::from_str::<toml::Table>(&text).expect("valid toml")
        };
        let ids = [0, 1, 2, 3, 4, 9];
        let member = file(4, &ids, false);
        assert_eq!(member["peer_addr"].as_str(), Some("127.0.0.1:17453"));
        assert_eq!(member["members"].as_array().unwrap().len(), 5);
        let addrs = file(5, &ids, true)["peer_addrs"]
            .as_table()
            .unwrap()
            .clone();
        assert_eq!(
            (addrs.len(), addrs["4"].as_str()),
            (5, Some("127.0.0.1:17453"))
        );
        let joiner = file(5, &ids, true);
        assert_eq!(joiner["node_id"].as_integer(), Some(9));
        assert_eq!(joiner["join"].as_bool(), Some(true));
        assert!(!joiner.contains_key("members"));
    }

    #[test]
    fn a_taken_port_is_named_with_its_holder() {
        let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = held.local_addr().unwrap().port();
        let client = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        let error = ensure_free(port).unwrap_err().to_string();
        assert!(error.contains(&format!("port {port} is taken")), "{error}");
        // a host without lsof gets the error of the bind alone
        if Command::new("lsof").arg("-v").output().is_ok() {
            assert!(error.contains(&std::process::id().to_string()), "{error}");
            assert!(!error.contains("ESTABLISHED"), "{error}");
        }
        drop((client, held));
        // a process that is being spawned meanwhile holds the port too, until its exec or its end
        let closed = Instant::now();
        while let Err(error) = ensure_free(port) {
            assert!(closed.elapsed() < READY_TIMEOUT, "{error}");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn no_two_lanes_share_a_port() {
        let ports = |lane: Lane| lane.node_ports().chain(lane.container_ports());
        let all: Vec<u16> = (0..MAX_LANES).flat_map(|n| ports(Lane(n))).collect();
        assert_eq!(all.len(), usize::from(MAX_LANES) * (5 * MAX_PLACES + 1));
        let distinct: std::collections::BTreeSet<_> = all.iter().collect();
        assert_eq!(distinct.len(), all.len());
        // where the kept backends of testbed are
        assert!(all.iter().all(|port| !(17300..EXTRA_PORTS).contains(port)));
    }

    #[test]
    fn the_lane_count_is_checked() {
        assert!((1..=MAX_LANES).contains(&lane_count(None, None).unwrap()));
        assert_eq!(lane_count(Some("3\n"), Some("9")).unwrap(), 3);
        assert_eq!(lane_count(Some("3"), Some("2")).unwrap(), 2);
        for bad in ["", "0", "11", "-1", "many"] {
            let error = lane_count(None, Some(bad)).unwrap_err().to_string();
            assert!(error.contains("VR_E2E_LANES"), "{error}");
            let error = lane_count(Some(bad), None).unwrap_err().to_string();
            assert!(error.contains(HOST_LANE_LIMIT), "{error}");
        }
    }

    /// a lane of a host without leftovers. these tests look at no real container or port: a run can be
    /// under way beside them
    async fn take(
        dir: &Path,
        lanes: u16,
        turn: Turn,
        patience: Duration,
        timeout: Duration,
    ) -> Result<RunLock> {
        let host = Host {
            dir,
            lanes,
            spoiled: &Mutex::default(),
            leftovers: |_| Ok(String::new()),
        };
        acquire_in(&host, turn, patience, timeout).await
    }

    /// a lane, at once or not at all
    async fn now(dir: &Path, lanes: u16, turn: Turn) -> Option<RunLock> {
        let none = Duration::ZERO;
        match take(dir, lanes, turn, READY_TIMEOUT, none).await {
            Ok(lock) => Some(lock),
            Err(e) => {
                assert!(e.to_string().contains("no free lane"), "{e:#}");
                None
            }
        }
    }

    /// a lane that is free or gets free: a process that another test starts holds a lock that was just
    /// given back too, from its fork to its exec
    async fn soon(dir: &Path, lanes: u16, turn: Turn) -> RunLock {
        let patience = Duration::ZERO;
        take(dir, lanes, turn, patience, READY_TIMEOUT)
            .await
            .unwrap()
    }

    /// one bad lane makes one scenario of a run fail, not each that is given it
    #[tokio::test]
    async fn a_lane_with_leftovers_is_reported_once_and_left_out() {
        let dir = own_parent();
        let get = async |host: &Host<'_>, turn| {
            let patience = Duration::ZERO;
            acquire_in(host, turn, patience, READY_TIMEOUT).await
        };
        let error = |got: Result<RunLock>| got.map(|lock| lock.lane()).unwrap_err().to_string();
        let mut host = Host {
            dir: &dir,
            lanes: 2,
            spoiled: &Mutex::default(),
            leftovers: |lane| {
                let found = (lane == Some(Lane(0))).then_some("container x");
                Ok(found.unwrap_or_default().into())
            },
        };
        let reported = error(get(&host, Turn::Any).await);
        assert!(reported.contains("lane 0"), "{reported}");
        assert!(reported.contains("container x"), "{reported}");
        for turn in [Turn::Any, Turn::First, Turn::Alone] {
            assert_eq!(get(&host, turn).await.unwrap().lane(), Lane(1), "{turn:?}");
        }
        // without another lane nobody waits for one
        host.lanes = 1;
        let reported = error(get(&host, Turn::Any).await);
        assert!(reported.contains("container x"), "{reported}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_scenario_that_runs_alone_fails_beside_a_killed_run() {
        let dir = own_parent();
        let host = Host {
            dir: &dir,
            lanes: 1,
            spoiled: &Mutex::default(),
            // in a lane that this run does not use
            leftovers: |lane| Ok(lane.map_or("container x", |_| "").into()),
        };
        for _ in 0..2 {
            let alone = acquire_in(&host, Turn::Alone, Duration::ZERO, READY_TIMEOUT).await;
            let error = alone.map(|lock| lock.lane()).unwrap_err().to_string();
            assert!(error.contains("container x"), "{error}");
        }
        let beside = acquire_in(&host, Turn::Any, Duration::ZERO, READY_TIMEOUT).await;
        assert_eq!(beside.unwrap().lane(), Lane(0));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_lane_is_taken_until_its_last_guard_drops() {
        let dir = own_parent();
        let first = soon(&dir, 2, Turn::Any).await;
        let second = soon(&dir, 2, Turn::First).await;
        assert_eq!((first.lane(), second.lane()), (Lane(0), Lane(1)));
        assert!(now(&dir, 2, Turn::Any).await.is_none());
        let backends = Backends {
            nodes: Vec::new(),
            will: first.will().unwrap(),
            lock: first.clone(),
        };
        drop(first);
        assert!(now(&dir, 2, Turn::First).await.is_none());
        drop(backends);
        assert_eq!(soon(&dir, 2, Turn::Any).await.lane(), Lane(0));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_scenario_runs_alone_when_the_others_are_done() {
        let dir = own_parent();
        let running = soon(&dir, 3, Turn::Any).await;
        // it waits at this line: polled once, and again only when it is awaited
        let mut alone = pin!(take(&dir, 3, Turn::Alone, READY_TIMEOUT, LOCK_TIMEOUT));
        let first_look = poll_fn(|cx| Poll::Ready(alone.as_mut().poll(cx).is_pending()));
        assert!(first_look.await);
        // it lets others go first while it is patient
        drop(soon(&dir, 3, Turn::Any).await);
        drop(running);
        let alone = alone.await.unwrap();
        for turn in [Turn::Any, Turn::First, Turn::Alone] {
            assert!(now(&dir, 3, turn).await.is_none(), "{turn:?} beside it");
        }
        drop(alone);
        soon(&dir, 3, Turn::Any).await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// `Alone` waits for the scenario that runs, `First` for its lane
    #[tokio::test]
    async fn nobody_overtakes_a_scenario_that_goes_ahead() {
        for (turn, lanes) in [(Turn::Alone, 2), (Turn::First, 1)] {
            let dir = own_parent();
            let running = soon(&dir, lanes, Turn::Any).await;
            let mut waiting = pin!(take(&dir, lanes, turn, Duration::ZERO, LOCK_TIMEOUT));
            let (gate, operation) = if turn == Turn::Alone {
                (ALONE_LOCK, FlockOperation::NonBlockingLockShared)
            } else {
                (AHEAD_LOCK, FlockOperation::NonBlockingLockExclusive)
            };
            let asked = Instant::now();
            // a process that another test starts just then has a copy of a look of ours until its exec
            let mut held = 0;
            while held < 20 {
                assert!(poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await);
                let free = try_lock(&dir.join(gate), operation).unwrap().is_some();
                held = if free { 0 } else { held + 1 };
                assert!(
                    asked.elapsed() < READY_TIMEOUT,
                    "{turn:?} did not take the gate"
                );
                sleep(Duration::from_millis(10)).await;
            }
            // a run with more lanes would have one for the next scenario
            assert!(now(&dir, 3, Turn::Any).await.is_none());
            if turn == Turn::Alone {
                assert!(now(&dir, 3, Turn::First).await.is_none());
            }
            drop(running);
            drop(waiting.await.unwrap());
            soon(&dir, 3, Turn::Any).await;
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    #[tokio::test]
    async fn ordinary_waiters_get_a_turn_between_alone_scenarios() {
        let dir = own_parent();
        let running = soon(&dir, 2, Turn::Alone).await;
        let mut next = pin!(take(&dir, 2, Turn::Alone, READY_TIMEOUT, LOCK_TIMEOUT));
        let mut ordinary = pin!(take(&dir, 2, Turn::Any, READY_TIMEOUT, LOCK_TIMEOUT));
        assert!(poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await);
        assert!(poll_fn(|cx| Poll::Ready(ordinary.as_mut().poll(cx).is_pending())).await);
        drop(running);
        sleep(Duration::from_millis(210)).await;
        assert!(poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx).is_pending())).await);
        drop(ordinary.await.unwrap());
        drop(next.await.unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_probe_of_the_alone_gate_does_not_restart_patience() {
        let dir = own_parent();
        let running = soon(&dir, 2, Turn::Any).await;
        let patience = Duration::from_secs(1);
        let mut alone = pin!(take(&dir, 2, Turn::Alone, patience, LOCK_TIMEOUT));
        assert!(poll_fn(|cx| Poll::Ready(alone.as_mut().poll(cx).is_pending())).await);

        sleep(patience).await;
        let probe = try_lock(
            &dir.join(ALONE_LOCK),
            FlockOperation::NonBlockingLockExclusive,
        )
        .unwrap()
        .unwrap();
        assert!(poll_fn(|cx| Poll::Ready(alone.as_mut().poll(cx).is_pending())).await);
        drop(probe);
        sleep(Duration::from_millis(210)).await;
        assert!(poll_fn(|cx| Poll::Ready(alone.as_mut().poll(cx).is_pending())).await);
        assert!(now(&dir, 2, Turn::First).await.is_none());

        drop(running);
        drop(alone.await.unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// macos deletes a file in /tmp once it was neither changed nor read for three days
    #[tokio::test]
    async fn a_lock_file_in_use_is_never_old() {
        let dir = own_parent();
        drop(soon(&dir, 1, Turn::First).await);
        let old = SystemTime::now() - Duration::from_secs(5 * 86_400);
        let files = || std::fs::read_dir(&dir).unwrap().map(|f| f.unwrap().path());
        for path in files() {
            let file = OpenOptions::new().append(true).open(path).unwrap();
            file.set_modified(old).unwrap();
        }
        let held = soon(&dir, 1, Turn::First).await;
        assert_eq!(files().count(), 5);
        for path in files() {
            let changed = path.metadata().unwrap().modified().unwrap();
            assert!(changed > old + Duration::from_secs(86_400), "{path:?}");
        }
        drop(held);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// the harness before the lanes takes the host lock exclusively
    #[tokio::test]
    async fn no_lane_beside_a_run_of_the_older_harness() {
        let dir = own_parent();
        let older = || {
            let operation = FlockOperation::NonBlockingLockExclusive;
            try_lock(&dir.join(HOST_LOCK), operation).unwrap()
        };
        let held = older().unwrap();
        for turn in [Turn::Any, Turn::First, Turn::Alone] {
            assert!(now(&dir, 2, turn).await.is_none(), "{turn:?}");
        }
        drop(held);
        let _lane = soon(&dir, 2, Turn::Any).await;
        assert!(older().is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn flags_from_valkey_conf() {
        let conf = "# comment\nimport-mode yes\n\nsave \"\"\ndatabases 17\n  maxmemory 0  \n\
                    port 0\nunixsocket /run/valkey.sock\n";
        // a flag that stands in the file and among those of the harness is there once
        assert_eq!(
            valkey_flags(conf),
            [
                "--import-mode",
                "yes",
                "--save",
                "",
                "--databases",
                "17",
                "--maxmemory",
                "0",
                "--port",
                "6379",
                "--unixsocket",
                "",
                "--bind",
                "0.0.0.0",
                "--protected-mode",
                "no",
                "--enable-debug-command",
                "yes",
            ]
        );
        let repo = std::fs::read_to_string(workspace_root().join("deploy/valkey.conf")).unwrap();
        let flags = valkey_flags(&repo);
        for pair in [
            ["--import-mode", "yes"],
            ["--databases", "17"],
            ["--save", ""],
            ["--locale-collate", "C"],
            ["--busy-reply-threshold", "0"],
            ["--acl-pubsub-default", "resetchannels"],
            ["--hll-sparse-max-bytes", "3000"],
            ["--notify-keyspace-events", ""],
            ["--cluster-enabled", "no"],
        ] {
            assert!(flags.windows(2).any(|w| w == pair), "{pair:?} in {flags:?}");
        }
    }

    /// a parent directory this test alone created (exclusive create, never reused)
    fn own_parent() -> PathBuf {
        let stamp = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        for n in 0.. {
            let dir = std::env::temp_dir().join(format!(
                "vr-e2e-test-fresh-dir-{}-{stamp}-{n}",
                std::process::id()
            ));
            match std::fs::create_dir(&dir) {
                Ok(()) => return dir,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("create {}: {e}", dir.display()),
            }
        }
        unreachable!()
    }

    #[test]
    fn kept_run_directories_do_not_block_a_new_run() {
        let parent = own_parent();
        let seq = AtomicUsize::new(7);
        // directories kept by earlier runs that had the same pid, more than any fixed ceiling
        let kept: Vec<PathBuf> = (7..1207)
            .map(|n| parent.join(format!("vr-e2e-{}-{n}", std::process::id())))
            .collect();
        for dir in &kept {
            std::fs::create_dir(dir).unwrap();
        }
        std::fs::write(kept[0].join("marker"), "kept").unwrap();
        let dir = fresh_dir(&parent, &seq).unwrap();
        assert_eq!(
            dir,
            parent.join(format!("vr-e2e-{}-1207", std::process::id()))
        );
        assert!(dir.is_dir());
        assert_eq!(
            std::fs::read_to_string(kept[0].join("marker")).unwrap(),
            "kept"
        );
        std::fs::remove_dir_all(&parent).unwrap();
    }

    #[test]
    fn other_errors_name_the_path() {
        let parent = own_parent();
        let missing = parent.join("absent");
        let err = fresh_dir(&missing, &AtomicUsize::new(0)).unwrap_err();
        assert!(format!("{err:#}").contains("absent"), "{err:#}");
        std::fs::remove_dir_all(&parent).unwrap();
    }
}
