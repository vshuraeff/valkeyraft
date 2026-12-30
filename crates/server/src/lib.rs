//! server runtime and physical interfaces for the ValkeyRaft node.

mod admin_http;
mod api;
mod auth;
mod backup;
mod client;
mod clock;
#[cfg(test)]
mod cluster_tests;
mod control;
mod drain;
mod metrics;
mod monitor;
mod node;
mod pinned;
mod private_keys;
mod proposal;
mod reap;
mod restore;
pub use restore::restore;
mod rollout;
mod status;
mod store;
#[cfg(test)]
mod testing;
mod tls;

pub mod basefile;
pub mod config;
pub mod failpoints;
pub mod hello;
pub mod log;
pub mod transfer;
pub mod transport;
pub mod wal;

pub use admin_http::ask;
pub use backup::{shown, verify as backup_verify, verify_log as log_verify};
pub use control::{Password, recover};
pub use node::wal::{StoppedRecovery, begin_again, recover_one, wal_info};

use std::convert::Infallible;
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use rustix::process::{Resource, Rlimit, geteuid, getrlimit, setrlimit};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinSet;

use crate::api::End;

/// sockets and files besides the clients, the read pool and the peer links: sockets that are read out
/// after their end (64), pinned connections in use and in reset (256), peer handshakes (16), and the
/// log, the listeners, the other backend connections and the runtime
const OTHER_FILES: usize = 400;
/// a start writes records before anything can free space
const MIN_WAL_SPACE: u64 = 64 << 20;

/// the commit of the build, if the build was told
pub(crate) const COMMIT: &str = match option_env!("VR_COMMIT") {
    Some(commit) => commit,
    None => "unknown",
};

/// the cluster levels supported by this build (docs/decisions.md section 11)
pub(crate) const LEVELS: RangeInclusive<u16> = 1..=1;

/// what `--version` prints after the name
pub fn version() -> &'static str {
    static VERSION: LazyLock<String> = LazyLock::new(|| version_of(COMMIT));
    &VERSION
}

fn version_of(commit: &str) -> String {
    format!(
        "{} (commit {commit}, levels {} to {}, WAL format {}, peer protocol {})",
        env!("CARGO_PKG_VERSION"),
        LEVELS.start(),
        LEVELS.end(),
        node::WAL_FORMAT,
        transport::MAGIC.escape_ascii()
    )
}

/// a configuration that passed the checks before anything is opened
pub struct Checked {
    tls: Option<Arc<tls::PeerTls>>,
    client_tls: Option<tls::ClientTls>,
    config: config::Config,
    acl: Arc<auth::Acl>,
    control: Option<control::Place>,
    warnings: Vec<String>,
}

impl Checked {
    pub fn config(&self) -> &config::Config {
        &self.config
    }

    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }
}

/// the checks of a start that open nothing, after those of `Config::parse`. `check-config` runs the
/// same ones
pub fn check(config: config::Config) -> Result<Checked> {
    config.check_listeners()?;
    config.check_backup_dir()?;
    let mut warnings = config.warnings();
    let tls = config
        .peer_tls
        .as_ref()
        .map(|files| tls::PeerTls::load(files, &config.cluster_name, config.node_id, &mut warnings))
        .transpose()?;
    let client_tls = config
        .client_tls
        .as_ref()
        .map(|files| tls::ClientTls::load(files, &mut warnings))
        .transpose()?;
    let acl = auth::Acl::new(&config).context("initial ACL users")?;
    let control = config.control_socket.as_deref();
    let control = control
        .map(|socket| control::place(socket, &config.backend_addr, geteuid().as_raw()))
        .transpose()?;
    raise_open_files(&config)?;
    Ok(Checked {
        warnings,
        tls,
        client_tls,
        acl: Arc::new(acl),
        control,
        config,
    })
}

/// raises the soft limit of open files to the hard one
fn raise_open_files(config: &config::Config) -> Result<()> {
    let admin = config.admin_addr.is_some();
    let admin = if admin {
        admin_http::MAX_CONNECTIONS + 1
    } else {
        0
    };
    let handshakes = if config.client_tls.is_some() {
        // the listener and one socket that waits for an aborted task to end
        client::HANDSHAKES + 2
    } else {
        0
    };
    let backend = match config.arbiter {
        true => 0,
        false => config.max_clients + 2 * config.read_pool,
    };
    // the log can name more peers than the file, and is not open yet
    let peers = valkeyraft_core::config::MAX_MEMBERS - 1;
    let others = peers + OTHER_FILES + admin + handshakes;
    let need = (backend + others) as u64;
    let limit = getrlimit(Resource::Nofile);
    let raise = |current| {
        let maximum = limit.maximum;
        setrlimit(Resource::Nofile, Rlimit { current, maximum }).is_ok()
    };
    // a system can refuse a soft limit as high as the hard one, macos an unlimited one
    ensure!(
        limit.maximum.is_none_or(|hard| hard >= need)
            && (raise(limit.maximum)
                || limit.current.is_none_or(|soft| soft >= need)
                || raise(Some(need))),
        "the node needs max_clients + 2 * read_pool + {others} open files, the limits are soft {:?} \
         and hard {:?}",
        limit.current,
        limit.maximum
    );
    Ok(())
}

/// `dir` may not exist yet
fn ensure_space(dir: &Path, need: u64) -> Result<()> {
    let dir = std::path::absolute(dir)?;
    let existing = dir
        .ancestors()
        .find(|path| path.exists())
        .context("no directory above wal_dir exists")?;
    let free = metrics::free_bytes(existing).context("free space for wal_dir")?;
    ensure!(
        free >= need,
        "wal_dir has {} MiB free, a start needs {} MiB",
        free >> 20,
        need >> 20
    );
    Ok(())
}

/// its start line shows settings, and only some that passed their checks. a later error or warning names
/// the setting and not the value, which the check that failed has refused. the lines about a backend that
/// has answered show its address, and the one about a control socket that another node holds its path
///
/// it returns only with an error, whose exit code is settled then
pub async fn run(checked: Checked) -> Result<Infallible> {
    let ended = ENDS_THE_NODE.scope((), start(checked)).await;
    Err(ended.unwrap_or_else(|error| failed(&OUTCOME, error)))
}

/// settles the end by this error and says it in the log
fn failed(outcome: &Outcome, error: anyhow::Error) -> anyhow::Error {
    let says = || tracing::error!(target: "valkeyraft", event = "fatal", "{error:#}");
    let line = log::line(says);
    outcome.tells(FAILED, || line);
    error
}

/// the error that ended the node, which the log has. an `Err` is one of the start, and nobody has said it yet
async fn start(checked: Checked) -> Result<anyhow::Error> {
    let Checked {
        tls,
        client_tls,
        config,
        acl,
        control,
        warnings,
    } = checked;
    tracing::info!(
        event = "start",
        version = env!("CARGO_PKG_VERSION"),
        commit = COMMIT,
        levels = ?LEVELS,
        node_id = config.node_id,
        client_addr = config.client_addr,
        client_tls_addr = config.client_tls.as_ref().map(|tls| tls.addr.as_str()),
        peer_addr = config.peer_addr,
        backend_addr = config.backend_addr,
        admin_addr = config.admin_addr,
        fsync = ?config.fsync,
        max_clients = config.max_clients,
        "node starts"
    );
    for warning in warnings {
        tracing::warn!("{warning}");
    }
    // before the replay of the log, which holds up the runtime of the node
    let status = Arc::new(status::Status::new(&config));
    let (updates, tls) = tls
        .map(|tls| {
            status.tls.lock().unwrap().start(&tls);
            tokio::sync::watch::channel(tls)
        })
        .unzip();
    status.acl.get_or_init(|| acl.clone());
    let _admin = admin_http::start(config.admin_addr.as_deref(), status.clone()).await?;
    let (clients, requests) = api::clients(128);
    let (to_store, mut store_requests) = mpsc::unbounded_channel();
    if config.arbiter {
        // no store reads it, so nothing may wait there
        store_requests.close();
    }
    let (store_events, from_store) = mpsc::unbounded_channel();
    drain::listen(&config, status.clone(), &OUTCOME)?;
    let points = Arc::new(failpoints::Failpoints::new(config.debug_faults));
    // for a point that no client reaches, because this node serves none
    if config.debug_faults
        && let Ok(name) = std::env::var("VR_FAILPOINT")
    {
        points.configure(&name, None)?;
    }
    let opened = node::wal::open(&config, &status)?;
    if config.admin_addr.is_some() {
        metrics::sample_space(config.wal_dir.clone(), config.base_dir(), &status);
    }
    let plain = if config.client_addr.is_empty() {
        None
    } else {
        Some(
            TcpListener::bind(&config.client_addr)
                .await
                .context("bind client_addr")?,
        )
    };
    let mut tasks = JoinSet::new();
    let secure = if let Some((files, active)) = config.client_tls.clone().zip(client_tls) {
        let listener = TcpListener::bind(&files.addr)
            .await
            .context("bind client_tls.addr")?;
        {
            let mut report = status.tls.lock().unwrap();
            report.ca_since_start = true;
            report.client(&active);
        }
        let (updates, acceptor) = tokio::sync::watch::channel(active.acceptor.clone());
        let reload = tls::reload::clients(
            Arc::new(active),
            updates,
            files,
            config.debug_faults,
            status.clone(),
        );
        tasks.spawn(beside(clients.clone(), reload));
        Some((listener, acceptor))
    } else {
        None
    };
    let listener = client::Listeners { plain, tls: secure };
    let socket = control.as_ref().map(control::listen).transpose()?;
    let node = node::Node::from_wal(
        config.clone(),
        to_store.clone(),
        points.clone(),
        acl.clone(),
        status.clone(),
        opened,
        tls,
    )
    .await?;
    status.drain.serves();
    let hints = Arc::new(valkeyraft_backend::Hints::new(&config.backend_addr));
    if let Some(updates) = updates
        && status.ended.get().is_none()
    {
        let reload = tls::reload::run(
            updates,
            config.clone(),
            node.head.subscribe(),
            node.peers.subscribe(),
            node.transport.kinds(),
            status.clone(),
        );
        tasks.spawn(beside(clients.clone(), reload));
    }
    // the actor alone tells by its end that it has left. for it no other worker ever does: `clients`,
    // `store_events` and this queue live as long as this function, so a turn of the actor that is late in
    // a stop still delivers to a store that has ended, and does not take that for an error of its own
    let store_requests = Arc::new(Mutex::new(store_requests));
    let has_store = !config.arbiter && status.ended.get().is_none();
    if config.reap_interval_ms > 0 && has_store {
        let reaper = reap::run(
            config.clone(),
            clients.clone(),
            to_store.clone(),
            status.wall.clone(),
        );
        tasks.spawn(beside(clients.clone(), reaper));
    }
    if config.arbiter {
        (status.drain.clients_gone).store(true, std::sync::atomic::Ordering::Release);
    } else {
        let server = client::serve(
            listener,
            config.clone(),
            clients.clone(),
            acl.clone(),
            hints.clone(),
            status.clone(),
            client::RequestMemory::new(config.request_memory()),
        );
        tasks.spawn(beside(clients.clone(), server));
    }
    if let Some((place, socket)) = control.zip(socket) {
        let control = control::Control::new(clients.clone(), acl.clone(), status.clone(), &place);
        tasks.spawn(beside(clients.clone(), control.serve(socket)));
    }
    if !has_store {
        status.drain.store_ends();
    } else {
        tasks.spawn(ENDS_THE_NODE.scope((), {
            let (queue, events, status) =
                (store_requests.clone(), store_events.clone(), status.clone());
            async move {
                let mut queue = queue.lock().await;
                let timing = store::TIMING;
                store::serve(
                    config, &mut queue, events, points, acl, hints, status, timing,
                )
                .await
            }
        }));
    }
    let actor = node::serve(node, requests, from_store);
    tasks.spawn(ENDS_THE_NODE.scope((), async { actor.await.map(|()| End::Done) }));
    Ok(supervise(tasks, &status, &OUTCOME).await)
}

/// a worker that has no part in the end of the actor. it is dropped when the actor has left, but its own
/// error comes first
async fn beside(node: api::Clients, work: impl Future<Output = Result<()>>) -> Result<End> {
    let ends = async {
        tokio::select! {
            biased;
            ended = work => ended.map(|()| End::Done),
            () = node.closed() => Ok(End::NodeGone),
        }
    };
    ENDS_THE_NODE.scope((), ends).await
}

/// waits for the error that ends the node. an error is always the worker's own (`End`), so the first one
/// counts in every state. it is settled and said here, before the end of the other workers can take time
async fn supervise(
    mut tasks: JoinSet<Result<End>>,
    status: &status::Status,
    outcome: &Outcome,
) -> anyhow::Error {
    loop {
        let Some(ended) = tasks.join_next().await else {
            // the thread of the drain ends the process
            std::future::pending().await
        };
        let own = match ended.context("node worker panicked").flatten() {
            // the actor ends too, and says why
            Ok(End::NodeGone) => continue,
            Ok(End::Done) if status.drain.begun() => continue,
            Ok(End::Done) => anyhow!("a worker of the node has ended without a stop"),
            Err(error) => error,
        };
        return failed(outcome, own);
    }
}

/// the exit code of an error or a panic. README and docs/decisions.md name them all
pub const FAILED: u8 = 1;

/// the exit code of the process, which is settled before anything is waited for. the first one stands, so it
/// does not matter which thread ends the process
pub static OUTCOME: Outcome = Outcome::new();

pub struct Outcome(OnceLock<u8>);

impl Outcome {
    const fn new() -> Self {
        Self(OnceLock::new())
    }

    /// the code that stands
    pub fn settle(&self, code: u8) -> u8 {
        *self.0.get_or_init(|| code)
    }

    /// settles the code together with the line of the log that says why. every end of the process asks for the
    /// code before it closes the log, and it gets no answer until the line has its place there. the end that
    /// comes second gets its line in when there is room and time.
    ///
    /// `says` runs while the others wait, so an event has its line made before (`log::line`)
    pub(crate) fn tells(&self, code: u8, says: impl FnOnce() -> Vec<u8>) {
        self.tells_to(log::tell, code, says);
    }

    fn tells_to(&self, tell: impl Fn(&[u8], bool), code: u8, says: impl FnOnce() -> Vec<u8>) {
        let mut says = Some(says);
        self.0.get_or_init(|| {
            tell(&says.take().expect("runs once")(), true);
            code
        });
        if let Some(says) = says {
            tell(&says(), false);
        }
    }
}

tokio::task_local! {
    /// a panic in here is the end of the node. the hook that writes it settles that first (`log::start`)
    static ENDS_THE_NODE: ();
}

/// how the process ends
pub enum Exit {
    /// with its work done or given up: the end of a start, of a stop, or by an error. the code is that of
    /// `OUTCOME`
    Planned {
        /// the last line of the log
        last: Option<String>,
        /// how long the log may take, a second at most
        within: Duration,
    },
    /// by a second signal. nothing is waited for or written any more
    AtOnce(u8),
}

/// the one way out of the process. what a planned end still owes belongs here, and to that form alone
pub fn exit(end: Exit) -> ! {
    let code = match end {
        Exit::Planned { last, within } => {
            // an end that nobody has settled is an error
            let code = OUTCOME.settle(FAILED);
            log::finish(last, within);
            code
        }
        Exit::AtOnce(code) => code,
    };
    std::process::exit(code.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATES: [drain::State; 8] = {
        use drain::State::*;
        [
            Serving, Announced, Closing, Settling, Leaving, StoreStop, LogClose, Exit,
        ]
    };

    const NODE_FILE: &str = r#"
cluster_name = "test"
node_id = 0
client_addr = "127.0.0.1:7000"
peer_addr = "127.0.0.1:7100"
backend_addr = "127.0.0.1:6380"
wal_dir = "/nonexistent"
[[members]]
id = 0
addr = "127.0.0.1:7100"
[[members]]
id = 1
addr = "127.0.0.1:7101"
[[members]]
id = 2
addr = "127.0.0.1:7102"
"#;

    /// how the node ends when its workers end like this, in this order. None: it does not
    async fn node_ends(
        state: drain::State,
        ends: impl IntoIterator<Item = Result<End>>,
    ) -> Option<String> {
        let status = status::tests::status();
        status.drain.set(state);
        let mut tasks = JoinSet::new();
        for (at, end) in ends.into_iter().enumerate() {
            tasks.spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(at as u64)).await;
                end
            });
        }
        let outcome = Outcome::new();
        let ended = supervise(tasks, &status, &outcome);
        let ended = tokio::time::timeout(std::time::Duration::from_secs(1), ended).await;
        // with the error, not after whatever its caller does next
        assert_eq!(outcome.0.get().copied(), ended.is_ok().then_some(FAILED));
        Some(ended.ok()?.to_string())
    }

    /// an own error is the end of the node in each state, before and after the workers that end because of
    /// it, and nothing else is but an end that nobody asked for
    #[tokio::test(start_paused = true)]
    async fn only_an_own_error_and_an_end_without_a_stop_end_the_node() {
        let own = || Err(anyhow!("the disk"));
        for state in STATES {
            let ended = node_ends(state, [own(), Ok(End::NodeGone)]).await;
            assert_eq!(ended.as_deref(), Some("the disk"), "{state:?}");
            let ended = node_ends(state, [Ok(End::NodeGone), Ok(End::NodeGone), own()]).await;
            assert_eq!(ended.as_deref(), Some("the disk"), "{state:?}");
            let ended = node_ends(state, [Ok(End::NodeGone), Ok(End::Done)]).await;
            let unasked = (state == drain::State::Serving)
                .then_some("a worker of the node has ended without a stop");
            assert_eq!(ended.as_deref(), unasked, "{state:?}");
        }
    }

    #[tokio::test]
    async fn a_worker_that_panics_ends_the_node_in_each_state() {
        for state in STATES {
            let status = status::tests::status();
            status.drain.set(state);
            let mut tasks = JoinSet::new();
            tasks.spawn(async { panic!("a panic of the test") });
            let outcome = Outcome::new();
            let error = supervise(tasks, &status, &outcome).await;
            assert_eq!(error.to_string(), "node worker panicked");
            assert_eq!(outcome.0.get(), Some(&FAILED));
        }
    }

    /// the client side wakes late, when the actor has left with the log closed or with an error
    #[tokio::test(start_paused = true)]
    async fn a_client_side_that_outlives_the_actor_says_nothing_of_its_own() {
        let listens = async || TcpListener::bind("127.0.0.1:0").await.unwrap();
        for state in STATES {
            for actor_fails in [false, true] {
                let config = config::Config::parse(NODE_FILE).unwrap();
                let status = Arc::new(status::Status::new(&config));
                status.drain.set(state);
                let (clients, requests) = api::clients(1);
                drop(requests);
                let acl = Arc::new(auth::Acl::open());
                let hints = Arc::new(valkeyraft_backend::Hints::new(&config.backend_addr));
                let server = client::serve(
                    listens().await.into(),
                    config,
                    clients.clone(),
                    acl,
                    hints,
                    status.clone(),
                    client::RequestMemory::new(64 << 20),
                );
                let mut tasks = JoinSet::new();
                tasks.spawn(beside(clients.clone(), server));
                // one that has not come to its own end yet, as with a connection of a client left
                tasks.spawn(beside(clients, std::future::pending()));
                if actor_fails {
                    tasks.spawn(async {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                        Err(anyhow!("the disk"))
                    });
                }
                let outcome = Outcome::new();
                let ended = supervise(tasks, &status, &outcome);
                let ended = tokio::time::timeout(std::time::Duration::from_secs(1), ended).await;
                match ended {
                    Ok(ended) => {
                        assert!(actor_fails, "{state:?}: {ended:?}");
                        assert_eq!(ended.to_string(), "the disk", "{state:?}");
                    }
                    // the thread of the drain ends the process
                    Err(_) => assert!(!actor_fails, "{state:?}"),
                }
            }
        }
    }

    #[test]
    fn the_first_code_stands_for_whoever_ends_the_process() {
        let codes = [FAILED, drain::FORCED];
        for [first, second] in [codes, [codes[1], codes[0]]] {
            let outcome = Outcome::new();
            assert_eq!([first, second].map(|code| outcome.settle(code)), [first; 2]);
        }
        for _ in 0..200 {
            let (outcome, together) = (&Outcome::new(), &std::sync::Barrier::new(2));
            let ends = std::thread::scope(|scope| {
                let end = |code| {
                    scope.spawn(move || {
                        together.wait();
                        outcome.settle(code)
                    })
                };
                codes.map(end).map(|end| end.join().unwrap())
            });
            assert!(ends[0] == ends[1] && codes.contains(&ends[0]), "{ends:?}");
        }
    }

    #[test]
    fn the_version_names_the_commit_and_what_other_builds_must_fit() {
        let text = version_of("0123abc");
        for part in [
            env!("CARGO_PKG_VERSION").to_owned(),
            "commit 0123abc,".into(),
            format!("levels {} to {},", LEVELS.start(), LEVELS.end()),
            format!("WAL format {},", node::WAL_FORMAT),
            format!("peer protocol {})", transport::MAGIC.escape_ascii()),
        ] {
            assert!(text.contains(&part), "no {part}: {text}");
        }
        assert_eq!(version(), version_of(COMMIT));
    }
}
