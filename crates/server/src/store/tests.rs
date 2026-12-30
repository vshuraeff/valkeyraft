use std::{
    collections::{BTreeSet, HashMap},
    os::unix::fs::{MetadataExt, PermissionsExt},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use anyhow::bail;
use bytes::{Buf, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, Semaphore, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::{sleep, timeout},
};
use valkeyraft_backend::{BACKEND_BULK_LEN, Draw, Drawn, PROFILE_MATH, published_marker};
use valkeyraft_cmd::{Command, normalize};
use valkeyraft_proto::{ACL_LOG_KEY, Entry, EntryId, EntryKind, MARKER_KEY, Mode, VERIFIED_KEY};
use valkeyraft_resp::parse_request;

use super::*;
use crate::config::Fsync;
use crate::pinned::tests::Fake;
use crate::testing::{WAIT, without_timers};
use crate::wal::tests::until_free;
use crate::{
    api::{FENCED, Request},
    config::Peer,
    node,
};

// the probe uses real sockets, so the clock runs. a step has the time of the product: these tests count opens and
// events, and a host that stands still for a moment is no silent backend
const TEST_TIMING: Timing = Timing {
    step_timeout: STEP_TIMEOUT,
    retry_delay: Duration::from_millis(10),
    waiting_check: Duration::from_millis(30),
    feed_connect: None,
    take_pause: Duration::from_millis(20),
    take_late: Duration::from_secs(120),
};

/// for a test that waits until the node gives up a backend which does not answer or is not there
const SILENT: Timing = Timing {
    step_timeout: Duration::from_millis(400),
    ..TEST_TIMING
};

pub(super) fn to_backup(dir: &std::path::Path, label: &str) -> TakeTo {
    TakeTo::Backup {
        dir: dir.to_owned(),
        label: label.into(),
        by: crate::api::Asker {
            user: "al\nice".into(),
            addr: ([192, 0, 2, 7], 5).into(),
        },
    }
}

/// for one open that has to reach its step on a busy host
const OPEN_TIMING: Timing = Timing {
    feed_connect: Some(Duration::from_millis(500)),
    ..TEST_TIMING
};

/// where a log begins in the tests of failed batches: a start changes nothing for them. no multiple of a
/// batch, so an index in place of a slot shows
const STARTS: [Slot; 2] = [0, 1000];

type Ends = Box<dyn FnMut(&Arc<Probe>, &str) -> bool + Send>;

#[derive(Default)]
struct Probe {
    bulk_limit: Option<usize>,
    version_line: Option<&'static str>,
    reply_denied: AtomicBool,
    /// the marker keys of db 16
    state: Mutex<HashMap<Bytes, Bytes>>,
    refused: AtomicBool,
    repeat_refusal: AtomicBool,
    /// queues to refuse before executing an INCR of each test key
    queue_refusals: Mutex<HashMap<Bytes, usize>>,
    counts: Mutex<[usize; 2]>,
    gap_reads: AtomicBool,
    completed_batches: AtomicUsize,
    reads_after_batches: Mutex<Vec<usize>>,
    /// the backend commits the next marker, then its transport drops the acknowledgment
    drop_finalized: AtomicBool,
    /// the next EXEC arrives and its connection closes without a reply; the marker is left pending, or
    /// is the verified one given here
    cut: Mutex<Option<Option<&'static str>>>,
    /// this many batches lose their connection before they send a transaction
    lost_pending: AtomicUsize,
    rebuild_started: Notify,
    finish_rebuild: Notify,
    /// the ACL log in db 16 is not a list until FLUSHALL
    bad_acl_log: AtomicBool,
    acl_log_reads: AtomicUsize,
    /// the next MGET closes its connection
    drop_read: AtomicBool,
    /// the run id of the process, for INFO server
    run: AtomicUsize,
    /// the next INFO server of an applier answers with an error: the open fails, and is not tried again at
    /// once
    refuse_info: AtomicBool,
    /// appliers that opened the backend: each cuts off the one before
    opens: AtomicUsize,
    marker_reads: AtomicUsize,
    /// the process loads its dataset: it refuses to read the marker
    loading: AtomicBool,
    /// it begins to load after the last loading check, so a marker read gets -LOADING
    loads_once_asked: AtomicBool,
    /// it begins to load right before it is asked for its profile, which it then refuses to compute
    loads_at_profile: AtomicBool,
    /// each question whether it loads is answered by another process
    dies_once_asked: AtomicBool,
    /// FLUSHALL ends the process, and the next one, with the marker 2, loads if its run id is at most this
    dies_at_flush: Option<usize>,
    flushes: AtomicUsize,
    /// the applier's next batch waits while this many INCR b are committed (stall - 1; 0: never)
    stall: AtomicUsize,
    /// closes every connection to the process that ended
    ended: watch::Sender<()>,
    /// a connection made meanwhile gets no answer and outlives `ended`
    silent: AtomicBool,
    unanswered: Notify,
    /// a command that begins like this gets no answer, nor does anything after it on its connection
    mute: Mutex<Option<&'static str>>,
    /// the client closed such a connection
    mute_closed: Notify,
    /// a SCAN arrived and gets no reply; its connection was closed
    scan_withheld: Notify,
    scan_closed: Notify,
    /// INFO server answers after this many milliseconds
    slow_ms: AtomicUsize,
    /// connections subscribed to the channel of a mark, and the marks that were sent
    receivers: AtomicUsize,
    marks: AtomicUsize,
    /// ACL GETUSER, GETROLE and PUBSUB commands, and the round trips they took
    lookups: Mutex<Vec<String>>,
    round_trips: AtomicUsize,
    /// an ACL write took `&c*` away and gave `&d*`
    narrowed: AtomicBool,
    /// an EXEC with INCR of this key ends the process, and the next one loads its dataset for 700 ms
    fatal: Mutex<Option<&'static [u8]>>,
    monitor_disabled: AtomicBool,
    /// checks of the execution profile, and the number of them that find it
    profile_checks: AtomicUsize,
    profile_lost_after: Option<usize>,
    no_import_mode: bool,
    debug_command: Option<&'static str>,
    /// port, tls-port, bind and protected-mode, where it is not only behind a socket
    listening: Option<[&'static str; 4]>,
    /// the reply to ACL GETUSER default, else that question ends the connection
    default_user: Option<&'static str>,
    /// an ACL write was applied, ACL DELUSER was
    written: AtomicBool,
    deleted: AtomicBool,
    /// an ACL write took the role from every user, and GETROLE then answers this
    left_role: Mutex<Option<&'static str>>,
    connections: AtomicUsize,
    /// an ACL GETUSER that arrived waits for its answer
    hold: AtomicBool,
    asked: Notify,
    answer: Notify,
    /// every command, in the order of arrival
    commands: Mutex<Vec<String>>,
    /// says of each of them whether its connection ends there, without an answer
    ends: Mutex<Option<Ends>>,
    /// an INCR takes one of these, and waits while there is none
    increments: Option<Semaphore>,
    replay_faults: Option<ReplayFaults>,
    /// the names of the function libraries, which FLUSHALL leaves
    libraries: Mutex<Vec<String>>,
    /// one more library comes when an RDB is taken
    late_library: Mutex<Option<String>>,
    /// `primaryauth`
    password: Mutex<String>,
    /// the link of a replica, up to `NO ONE`
    following: Mutex<Option<JoinHandle<()>>>,
    /// a replica of somebody else
    replica: AtomicBool,
    /// the replication id of the last load
    loaded_from: Mutex<String>,
    forks: AtomicUsize,
    /// this many loads never come to the feed
    lost_feeds: AtomicUsize,
    /// a take waits for a permit of the first before the line that answers PSYNC, and of the second behind it
    gates: Mutex<Option<Arc<[Semaphore; 2]>>>,
    /// this many takes find another offset in that line than INFO has
    pings: AtomicUsize,
    used_memory: AtomicUsize,
}

#[derive(Default)]
struct ReplayFaults {
    /// keys whose EXEC loses the connection in a batch after this many flushes
    batches: &'static [(&'static [u8], usize)],
    any_batch: bool,
    during_start: bool,
    healed: AtomicBool,
    /// the key whose EXEC loses the connection, chosen by the flush count
    cycle: &'static [&'static [u8]],
    /// the process with this run id ends at the EXEC of this key, and an empty one answers
    replace_at: &'static [(&'static [u8], usize)],
    /// the marker of that one, not verified
    replacement_marker: Option<&'static str>,
    fail_next_open_after: &'static [usize],
    refuse_first: &'static [&'static [u8]],
    disconnect_on_open: Option<(&'static [u8], usize)>,
    seen: Mutex<Vec<Bytes>>,
}

impl ReplayFaults {
    fn disconnect(&self, key: &Bytes, after_exec: bool, flushes: usize) -> bool {
        let batch = after_exec
            && !self.healed.load(Ordering::Relaxed)
            && (self.any_batch
                || self
                    .batches
                    .iter()
                    .any(|(word, after)| &key[..] == *word && flushes >= *after));
        let cycle = !self.cycle.is_empty() && &key[..] == self.cycle[flushes % self.cycle.len()];
        if batch || cycle {
            self.seen.lock().unwrap().push(key.clone());
        }
        batch || cycle
    }
}

/// an array of bulk strings, or of the frames that follow a `:`
fn array(items: &[&str]) -> String {
    let item = |i: &&str| match i.strip_prefix(':') {
        Some(frame) => frame.to_string(),
        None => format!("${}\r\n{i}\r\n", i.len()),
    };
    let items: Vec<_> = items.iter().map(item).collect();
    format!("*{}\r\n{}", items.len(), items.concat())
}

/// the role `r` (`user` is None), or a user with these channels of its own or with that role
fn acl_facts(user: Option<&str>, channels: &str) -> Bytes {
    let nested = |items: &[&str]| format!(":{}", array(items));
    let (flags, none, held) = (nested(&["on"]), nested(&[]), nested(&["r"]));
    let own = user.is_none_or(|name| name.starts_with("vr:own"));
    let mut fields = vec!["commands", "+@all", "keys", "~*", "databases", "alldbs"];
    fields.extend(["channels", if own { channels } else { "" }]);
    fields.extend(["selectors", &none]);
    if user.is_some() {
        fields.extend(["flags", &flags, "roles", if own { &none } else { &held }]);
    }
    array(&fields).into()
}

impl Probe {
    fn refuse_queue(&self, key: &Bytes) -> bool {
        if (&key[..] == b"a"
            && (self.repeat_refusal.load(Ordering::Relaxed)
                || !self.refused.swap(true, Ordering::Relaxed)))
            || self
                .replay_faults
                .as_ref()
                .is_some_and(|faults| self.opens() == 1 && faults.refuse_first.contains(&&key[..]))
        {
            return true;
        }
        self.queue_refusals
            .lock()
            .unwrap()
            .get_mut(key)
            .is_some_and(|left| {
                if *left == 0 {
                    return false;
                }
                *left -= 1;
                true
            })
    }

    fn ends_at(self: &Arc<Self>, command: &str) -> bool {
        let mut ends = self.ends.lock().unwrap();
        ends.as_mut().is_some_and(|ends| ends(self, command))
    }

    fn empty(&self) {
        self.state.lock().unwrap().clear();
        *self.counts.lock().unwrap() = [0, 0];
    }

    fn opens(&self) -> usize {
        self.opens.load(Ordering::Relaxed)
    }

    /// a waiting node has read the marker at least once from now on. the first of the two reads can
    /// have begun before
    async fn checked(&self) {
        let reads = || self.marker_reads.load(Ordering::Relaxed);
        let enough = reads() + 2;
        while reads() < enough {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// another process answers at the address, with this verified marker or empty
    fn replace(&self, run: usize, marker: Option<&'static str>) {
        self.empty();
        if let Some(marker) = marker {
            self.set_marker(marker);
        }
        self.libraries.lock().unwrap().clear();
        self.password.lock().unwrap().clear();
        self.follow(None);
        self.run.store(run, Ordering::Relaxed);
        self.ended.send_replace(());
    }

    fn follow(&self, link: Option<JoinHandle<()>>) {
        if let Some(before) = std::mem::replace(&mut *self.following.lock().unwrap(), link) {
            before.abort();
        }
        self.replica.store(false, Ordering::Relaxed);
    }

    /// what every INFO of the node asks for, in one text
    fn info(&self) -> String {
        let loading = u8::from(self.loading.load(Ordering::Relaxed));
        let follows = self.following.lock().unwrap().is_some();
        let role = match follows || self.replica.load(Ordering::Relaxed) {
            true => "slave",
            false => "master",
        };
        let mut info = format!(
            "loading:{loading}\r\nrun_id:{}\r\n{}role:{role}\r\n\
             master_host:primary.test\r\nmaster_port:6379\r\nconnected_slaves:0\r\n\
             rdb_bgsave_in_progress:0\r\naof_rewrite_in_progress:0\r\n\
             module_fork_in_progress:0\r\nused_memory:{}\r\nlatest_fork_usec:1\r\n\
             total_forks:{}\r\nmaster_repl_offset:0\r\nmaster_replid2:{}\r\n\
             number_of_libraries:{}\r\n# Keyspace\r\n",
            run_id(self.run.load(Ordering::Relaxed)),
            self.version_line.unwrap_or("valkey_version:9.2.2\r\n"),
            self.used_memory.load(Ordering::Relaxed),
            self.forks.load(Ordering::Relaxed),
            self.loaded_from.lock().unwrap(),
            self.libraries.lock().unwrap().len(),
        );
        let counters = *self.counts.lock().unwrap();
        let counters = counters.iter().filter(|count| **count != 0).count();
        for (db, keys) in [(0, counters), (16, self.state.lock().unwrap().len())] {
            if keys != 0 {
                info.push_str(&format!("db{db}:keys={keys},expires=0,avg_ttl=0\r\n"));
            }
        }
        info
    }

    /// an RDB: the libraries, the counters and the keys of db 16, a line for each kind
    fn rdb(&self) -> Vec<u8> {
        self.forks.fetch_add(1, Ordering::Relaxed);
        let late = self.late_library.lock().unwrap().take();
        let mut libraries = self.libraries.lock().unwrap();
        libraries.extend(late);
        let text = |bytes: &Bytes| String::from_utf8(bytes.to_vec()).unwrap();
        let state = self.state.lock().unwrap();
        let state: Vec<_> = state.iter().flat_map(|(k, v)| [text(k), text(v)]).collect();
        let [a, b] = *self.counts.lock().unwrap();
        rdb_of(&libraries.join(","), [a, b], &state.join(","))
    }

    /// the reply to GET
    fn stored(&self, key: &Bytes) -> Bytes {
        match self.state.lock().unwrap().get(key) {
            Some(value) => [format!("${}\r\n", value.len()).as_bytes(), value, b"\r\n"]
                .concat()
                .into(),
            None => Bytes::from_static(b"$-1\r\n"),
        }
    }

    fn flushes(&self) -> usize {
        self.flushes.load(Ordering::Relaxed)
    }

    fn set(&self, pairs: &[Bytes]) {
        let pairs = pairs
            .as_chunks()
            .0
            .iter()
            .map(|[k, v]| (k.clone(), v.clone()));
        self.state.lock().unwrap().extend(pairs);
    }

    /// the commands that change what the backend holds, or how it is reached, since the last call. a command
    /// that is not named here counts, until somebody has judged it
    fn changes(&self) -> Vec<String> {
        const READS: [&str; 20] = [
            "HELLO",
            "SELECT",
            "CLIENT",
            "CONFIG GET",
            "INFO",
            "GET",
            "MGET",
            "MODULE LIST",
            "EVAL_RO",
            "PING",
            "FUNCTION LIST",
            "XREAD",
            "XINFO",
            "ACL GETUSER",
            "ACL LIST",
            "LRANGE",
            "SCAN",
            "ACL USERS",
            "ACL ROLES",
            // the census of private keys, once in a process
            "PEXPIRETIME",
        ];
        let mut commands = std::mem::take(&mut *self.commands.lock().unwrap());
        commands.retain(|command| !READS.iter().any(|read| command.starts_with(read)));
        commands
    }

    fn has_marker(&self) -> Option<String> {
        let state = self.state.lock().unwrap();
        let marker = state.get(MARKER_KEY.as_bytes())?;
        Some(String::from_utf8_lossy(marker).into_owned())
    }

    /// the length of the ACL log. it holds nothing else
    fn acl_calls(&self) -> usize {
        let state = self.state.lock().unwrap();
        let calls = state.get(ACL_LOG_KEY.as_bytes());
        calls.map_or(0, |n| std::str::from_utf8(n).unwrap().parse().unwrap())
    }

    fn hold_library(&self, name: &str) {
        self.libraries.lock().unwrap().push(name.into());
    }

    fn library_names(&self) -> Vec<String> {
        self.libraries.lock().unwrap().clone()
    }

    /// a verified marker, as the applier publishes it
    fn set_marker(&self, marker: &'static str) {
        self.set(&[MARKER_KEY, marker, "__vr:verified", marker].map(Bytes::from));
    }
}

/// what a probe that loads it holds then
fn rdb_of(libraries: &str, [a, b]: [usize; 2], state: &str) -> Vec<u8> {
    let body = format!("{libraries}\n{a} {b}\n{state}");
    let mut rdb = [b"VALKEY081", body.as_bytes(), b"\xff"].concat();
    let sum = valkeyraft_backend::rdb_crc64(0, &rdb);
    rdb.extend_from_slice(&sum.to_le_bytes());
    rdb
}

/// a replica loads the RDB of its primary, and says so until its link is taken away
async fn follow(probe: Arc<Probe>, primary: String) -> std::io::Result<()> {
    let mut stream = TcpStream::connect(primary).await?;
    let password = probe.password.lock().unwrap().clone();
    let auth = format!("*2\r\n$4\r\nAUTH\r\n${}\r\n{password}\r\n", password.len());
    let mut input = BytesMut::new();
    for command in ["*1\r\n$4\r\nPING\r\n", &auth] {
        stream.write_all(command.as_bytes()).await?;
        while !input.ends_with(b"\r\n") {
            if stream.read_buf(&mut input).await? == 0 {
                return Ok(());
            }
        }
        input.clear();
    }
    let psync = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
    stream.write_all(psync).await?;
    // +FULLRESYNC <replid> 0, $EOF:<mark>, the RDB, the mark
    let rdb = loop {
        if stream.read_buf(&mut input).await? == 0 {
            return Ok(());
        }
        let lines = 1 + 11 + 40 + 2 + 2;
        if let Some((head, rest)) = input.split_at_checked(lines + 5 + 40 + 2)
            && let Some(rdb) = rest.strip_suffix(&head[lines + 5..lines + 45])
        {
            *probe.loaded_from.lock().unwrap() =
                String::from_utf8_lossy(&head[12..52]).into_owned();
            break rdb.to_vec();
        }
    };
    let body = String::from_utf8_lossy(&rdb[9..rdb.len() - 9]).into_owned();
    let mut lines = body
        .split('\n')
        .map(|line| line.split([',', ' ']).filter(|word| !word.is_empty()));
    probe.empty();
    *probe.libraries.lock().unwrap() = lines.next().unwrap().map(Into::into).collect();
    let counts: Vec<_> = lines.next().unwrap().map(|n| n.parse().unwrap()).collect();
    *probe.counts.lock().unwrap() = counts.try_into().unwrap();
    // a marker has a space in it
    let state = body.rsplit('\n').next().unwrap().split(',');
    let state: Vec<_> = state
        .map(|word| Bytes::copy_from_slice(word.as_bytes()))
        .collect();
    probe.set(&state);
    let ack = b"*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$1\r\n0\r\n";
    stream.write_all(ack).await?;
    while stream.read_buf(&mut input).await? != 0 {}
    Ok(())
}

enum ProbeClose {
    Client,
    Backend,
    Shutdown,
}

async fn serve(mut stream: TcpStream, probe: Arc<Probe>) -> Result<()> {
    // release the port when the client disconnects or the test cancels the task.
    rustix::net::sockopt::set_socket_linger(&stream, Some(Duration::ZERO))?;
    let close = serve_requests(&mut stream, probe).await;
    if matches!(close, Ok(ProbeClose::Client)) {
        return Ok(());
    }
    // deliberate backend closes keep the original EOF and any buffered replies.
    rustix::net::sockopt::set_socket_linger(&stream, None)?;
    if matches!(close?, ProbeClose::Shutdown) {
        stream.shutdown().await?;
    }
    Ok(())
}

async fn serve_requests(stream: &mut TcpStream, probe: Arc<Probe>) -> Result<ProbeClose> {
    let bulk_limit = probe.bulk_limit.unwrap_or(BACKEND_BULK_LEN).to_string();
    if probe.replay_faults.is_some() {
        stream.set_nodelay(true)?;
    }
    let mut input = BytesMut::new();
    // the commands queued since MULTI
    let mut queued = None::<Vec<Vec<Bytes>>>;
    let mut aborted = false;
    let mut after_exec = false;
    let mut flagged = false;
    // it cut off the applier before it
    let mut applier = false;
    let mut seeded_errors = Vec::new();
    let mut ended = probe.ended.subscribe();
    if probe.silent.load(Ordering::Relaxed) {
        probe.unanswered.notify_one();
        while stream.read_buf(&mut input).await? != 0 {}
        return Ok(ProbeClose::Client);
    }
    loop {
        let trip = usize::from(input.is_empty());
        let read = tokio::select! {
            read = stream.read_buf(&mut input) => read?,
            _ = ended.changed() => return Ok(ProbeClose::Backend),
        };
        if read == 0 {
            return Ok(ProbeClose::Client);
        }
        let mut lookups = Vec::new();
        while let Some((args, used)) = parse_request(&input)? {
            input.advance(used);
            let words: Vec<_> = args
                .iter()
                .map(|arg| String::from_utf8_lossy(arg).into_owned())
                .collect();
            let command = words.join(" ");
            let mute = *probe.mute.lock().unwrap();
            // a step that ends with the line is the whole command
            let muted = mute.is_some_and(|step| format!("{command}\n").starts_with(step));
            let cut = probe.ends_at(&command);
            probe.commands.lock().unwrap().push(command);
            if cut {
                return Ok(ProbeClose::Shutdown);
            }
            if muted {
                let closed = async {
                    while stream.read_buf(&mut input).await? != 0 {}
                    Ok::<(), std::io::Error>(())
                };
                tokio::select! {
                    closed = closed => closed?,
                    _ = ended.changed() => return Ok(ProbeClose::Backend),
                }
                probe.mute_closed.notify_one();
                return Ok(ProbeClose::Client);
            }
            if let Some(increments) = &probe.increments
                && args[0] == "INCR"
            {
                tokio::select! {
                    permit = increments.acquire() => permit?.forget(),
                    _ = ended.changed() => return Ok(ProbeClose::Backend),
                }
            }
            let reply = match args.first().map(AsRef::as_ref) {
                Some(b"HELLO") => Bytes::from_static(b"%0\r\n"),
                Some(b"CONFIG") if words[1..3] == ["SET", "primaryauth"] => {
                    probe.password.lock().unwrap().clone_from(&words[3]);
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"CONFIG") if words[2] == "primaryauth" => {
                    array(&["primaryauth", &probe.password.lock().unwrap()]).into()
                }
                Some(b"REPLICAOF") if words[1..] == ["NO", "ONE"] => {
                    probe.follow(None);
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"REPLICAOF") => {
                    let lost = &probe.lost_feeds;
                    let link = if lost.load(Ordering::Relaxed) > 0 {
                        lost.fetch_sub(1, Ordering::Relaxed);
                        tokio::spawn(std::future::pending())
                    } else {
                        let primary = format!("{}:{}", words[1], words[2]);
                        let load = follow(probe.clone(), primary);
                        tokio::spawn(async { drop(load.await) })
                    };
                    probe.follow(Some(link));
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"REPLCONF") => Bytes::from_static(b"+OK\r\n"),
                Some(b"PSYNC") => {
                    let pings = &probe.pings;
                    let less = |left: usize| left.checked_sub(1);
                    let pinged = pings.try_update(Ordering::Relaxed, Ordering::Relaxed, less);
                    let offset = u8::from(pinged.is_ok());
                    let line = format!("+FULLRESYNC {} {offset}\r\n", "f".repeat(40));
                    // as a random one does, it fits nowhere across the end of the RDB
                    let mark = "0123456789abcdef0123456789abcdef01234567";
                    let head = format!("$EOF:{mark}\r\n");
                    let rdb = probe.rdb();
                    let gates = probe.gates.lock().unwrap().clone();
                    let whole = [head.as_bytes(), &rdb, mark.as_bytes()].concat();
                    for (at, bytes) in [line.as_bytes(), &whole].into_iter().enumerate() {
                        if let Some(gates) = &gates {
                            gates[at].acquire().await?.forget();
                        }
                        stream.write_all(bytes).await?;
                    }
                    while stream.read_buf(&mut input).await? != 0 {}
                    return Ok(ProbeClose::Shutdown);
                }
                Some(b"FUNCTION")
                    if words[1] == "LIST" && probe.loading.load(Ordering::Relaxed) =>
                {
                    Bytes::from_static(b"-LOADING Valkey is loading the dataset in memory\r\n")
                }
                Some(b"FUNCTION") if words[1] == "LIST" => {
                    let libraries = probe.libraries.lock().unwrap();
                    let library = |name: &String| {
                        format!(":{}", array(&["library_name", name, "engine", "LUA"]))
                    };
                    let list: Vec<_> = libraries.iter().map(library).collect();
                    array(&list.iter().map(|one| &one[..]).collect::<Vec<_>>()).into()
                }
                Some(b"FUNCTION") => {
                    probe.libraries.lock().unwrap().clear();
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"SLOWLOG" | b"COMMANDLOG" | b"HOTKEYS") => Bytes::from_static(b"+OK\r\n"),
                // asked for together with the other settings of who reaches it
                Some(b"CONFIG") if &args[2][..] == b"port" => {
                    let [port, tls_port, bind, protected] =
                        probe.listening.unwrap_or(["0", "0", "", "yes"]);
                    let (ports, mode) = (["port", port, "tls-port", tls_port], "protected-mode");
                    array(&[&ports[..], &["bind", bind, mode, protected]].concat()).into()
                }
                Some(b"CONFIG") => {
                    let key = std::str::from_utf8(&args[2])?;
                    let value = match key {
                        "import-mode" if probe.no_import_mode => "no",
                        "enable-debug-command" => probe.debug_command.unwrap_or("yes"),
                        "import-mode" | "repl-diskless-sync" | "rdbchecksum" => "yes",
                        "forkless-infrastructure-enabled" | "cluster-enabled" | "appendonly" => {
                            "no"
                        }
                        "databases" => "17",
                        "maxmemory" | "busy-reply-threshold" | "repl-diskless-sync-delay" => "0",
                        "locale-collate" => "C",
                        "proto-max-bulk-len" => &bulk_limit,
                        "repl-diskless-load" => "flush-before-load",
                        "acl-pubsub-default" => "resetchannels",
                        "hll-sparse-max-bytes" => "3000",
                        "notify-keyspace-events" | "save" => "",
                        _ => bail!("unexpected config key {key}"),
                    };
                    Bytes::from(format!(
                        "*2\r\n${}\r\n{key}\r\n${}\r\n{value}\r\n",
                        key.len(),
                        value.len()
                    ))
                }
                Some(b"EVAL_RO") if probe.loads_at_profile.swap(false, Ordering::Relaxed) => {
                    probe.loading.store(true, Ordering::Relaxed);
                    Bytes::from_static(b"-LOADING Valkey is loading the dataset in memory\r\n")
                }
                Some(b"EVAL_RO") => {
                    let checks = probe.profile_checks.fetch_add(1, Ordering::Relaxed);
                    let mut results = PROFILE_MATH.map(|(_, result)| result);
                    if probe.profile_lost_after.is_some_and(|n| checks >= n) {
                        results[0] = "0.5";
                    }
                    array(&results).into()
                }
                Some(b"MODULE") => Bytes::from_static(
                    b"*1\r\n*4\r\n$4\r\nname\r\n$3\r\nlua\r\n$3\r\nver\r\n:1\r\n",
                ),
                Some(b"CLIENT") if &args[1][..] == b"ID" => Bytes::from_static(b":7\r\n"),
                Some(b"CLIENT")
                    if words[1..] == ["REPLY", "ON"]
                        && probe.reply_denied.load(Ordering::Relaxed) =>
                {
                    Bytes::from_static(b"-NOPERM fixture\r\n")
                }
                Some(b"CLIENT") if &args[1][..] == b"KILL" => {
                    if words[2] == "ID" {
                        lookups.push(words.join(" "));
                    } else {
                        applier = true;
                        probe.opens.fetch_add(1, Ordering::Relaxed);
                    }
                    Bytes::from_static(b":0\r\n")
                }
                Some(b"CLIENT") if &args[1][..] == b"IMPORT-SOURCE" && probe.no_import_mode => {
                    Bytes::from_static(b"-ERR Server is not in import mode\r\n")
                }
                Some(b"CLIENT") if &args[1][..] == b"IMPORT-SOURCE" => {
                    flagged = true;
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"PEXPIRETIME") if flagged => Bytes::from_static(b":150\r\n"),
                Some(b"GET" | b"MGET" | b"FLUSHALL") if probe.loading.load(Ordering::Relaxed) => {
                    probe.marker_reads.fetch_add(1, Ordering::Relaxed);
                    Bytes::from_static(b"-LOADING Valkey is loading the dataset in memory\r\n")
                }
                Some(b"GET") if queued.is_none() => probe.stored(&args[1]),
                Some(b"XREAD") if queued.is_none() => Bytes::from_static(b"*-1\r\n"),
                Some(b"XINFO") if queued.is_none() => Bytes::from_static(b"-ERR no such key\r\n"),
                Some(b"MGET") if &args[1][..] == MARKER_KEY.as_bytes() => {
                    probe.marker_reads.fetch_add(1, Ordering::Relaxed);
                    let values = [&args[1], &args[2]].map(|key| probe.stored(key));
                    [b"*2\r\n", &values[0][..], &values[1][..]].concat().into()
                }
                Some(b"INFO") if words[1..] == ["persistence", "server"] => {
                    let info = probe.info();
                    if probe.dies_once_asked.load(Ordering::Relaxed) {
                        probe.run.fetch_add(1, Ordering::Relaxed);
                    }
                    Bytes::from(format!("${}\r\n{info}\r\n", info.len()))
                }
                Some(b"INFO") if args.len() > 1 && &args[1][..] == b"server" => {
                    if applier && probe.refuse_info.swap(false, Ordering::Relaxed) {
                        stream.write_all(b"-ERR scripted\r\n").await?;
                        continue;
                    }
                    let slow = probe.slow_ms.load(Ordering::Relaxed) as u64;
                    tokio::time::sleep(Duration::from_millis(slow)).await;
                    let info = probe.info();
                    if words[1..] == ["server", "persistence"]
                        && probe.loads_once_asked.swap(false, Ordering::Relaxed)
                    {
                        probe.loading.store(true, Ordering::Relaxed);
                    }
                    Bytes::from(format!("${}\r\n{info}\r\n", info.len()))
                }
                Some(b"EVAL")
                    if queued.is_none() && args[1].starts_with(b"local e={} for i=1,#ARGV do") =>
                {
                    seeded_errors = args[3..].to_vec();
                    let mut reply = format!("*{}\r\n", seeded_errors.len());
                    for code in &seeded_errors {
                        reply.push_str(&format!("-{} fixture\r\n", std::str::from_utf8(code)?));
                    }
                    Bytes::from(reply)
                }
                Some(b"INFO")
                    if args.get(1).is_some_and(|arg| arg == "stats")
                        && !seeded_errors.is_empty() =>
                {
                    let mut info = probe.info();
                    info.push_str(&format!("total_error_replies:{}\r\n", seeded_errors.len()));
                    for code in &seeded_errors {
                        info.push_str(&format!(
                            "errorstat_{}:count=1\r\n",
                            std::str::from_utf8(code)?
                        ));
                    }
                    let mut reply = BytesMut::new();
                    valkeyraft_resp::encode::bulk(&mut reply, info.as_bytes());
                    reply.freeze()
                }
                Some(b"INFO") => {
                    let info = probe.info();
                    Bytes::from(format!("${}\r\n{info}\r\n", info.len()))
                }
                Some(b"CLIENT")
                    if args
                        .get(1)
                        .is_some_and(|sub| sub.eq_ignore_ascii_case(b"id")) =>
                {
                    Bytes::from_static(b":1\r\n")
                }
                Some(b"SET")
                    if words[1..] == [MARKER_KEY, "pending"]
                        && probe.lost_pending.load(Ordering::Relaxed) > 0 =>
                {
                    probe.lost_pending.fetch_sub(1, Ordering::Relaxed);
                    return Ok(ProbeClose::Backend);
                }
                Some(b"PING") => Bytes::from(format!(
                    "${}\r\n{}\r\n",
                    args[1].len(),
                    std::str::from_utf8(&args[1])?
                )),
                Some(b"MULTI") => {
                    queued = Some(Vec::new());
                    aborted = false;
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"INCR") if probe.refuse_queue(&args[1]) => {
                    aborted = true;
                    Bytes::from_static(b"-ERR transient queue refusal\r\n")
                }
                Some(b"EXEC") if aborted => {
                    queued = None;
                    Bytes::from_static(b"-EXECABORT incomplete\r\n")
                }
                Some(b"EXEC") => {
                    if let Some(left) = probe.cut.lock().unwrap().take() {
                        if let Some(marker) = left {
                            probe.set_marker(marker);
                        }
                        return Ok(ProbeClose::Shutdown);
                    }
                    let cmds = queued.take().expect("MULTI");
                    let run_id = probe.run.load(Ordering::Relaxed);
                    let fatal = *probe.fatal.lock().unwrap();
                    if cmds
                        .iter()
                        .any(|c| &c[0][..] == b"INCR" && fatal == Some(&c[1]))
                    {
                        probe.loading.store(true, Ordering::Relaxed);
                        probe.replace(run_id + 1, None);
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(700)).await;
                            probe.loading.store(false, Ordering::Relaxed);
                        });
                        return Ok(ProbeClose::Backend);
                    }
                    if let Some(faults) = &probe.replay_faults
                        && let Some(cmd) = cmds.iter().find(|cmd| &cmd[0][..] == b"INCR")
                    {
                        if faults.replace_at.contains(&(&cmd[1][..], run_id)) {
                            probe.replace(run_id + 1, faults.replacement_marker);
                            return Ok(ProbeClose::Shutdown);
                        }
                        if faults.disconnect_on_open == Some((&cmd[1][..], probe.opens())) {
                            return Ok(ProbeClose::Shutdown);
                        }
                        let flushes = probe.flushes();
                        if (run_id != 0 || faults.during_start)
                            && faults.disconnect(&cmd[1], after_exec, flushes)
                        {
                            if faults.fail_next_open_after.contains(&flushes) {
                                probe.refuse_info.store(true, Ordering::Relaxed);
                            }
                            return Ok(ProbeClose::Shutdown);
                        }
                    }
                    after_exec = true;
                    let run = |cmd: &Vec<Bytes>| match &cmd[0][..] {
                        b"INCR" => {
                            let mut counts = probe.counts.lock().unwrap();
                            let count = &mut counts[usize::from(&cmd[1][..] == b"b")];
                            *count += 1;
                            format!(":{count}\r\n")
                        }
                        b"SPUBLISH" => {
                            probe.marks.fetch_add(1, Ordering::Relaxed);
                            format!(":{}\r\n", probe.receivers.load(Ordering::Relaxed))
                        }
                        b"ACL" if cmd.last().is_some_and(|rule| rule == "bad") => {
                            "-ERR Error in ACL SETUSER modifier 'bad': Syntax error\r\n".into()
                        }
                        b"RPUSH" if cmd[1] == ACL_LOG_KEY => {
                            let n = probe.acl_calls() + 1;
                            probe.set(&[ACL_LOG_KEY.into(), n.to_string().into()]);
                            format!(":{n}\r\n")
                        }
                        // the report of a background reap: no key was due
                        b"EVAL" if cmd[1].starts_with(b"local d={}") => "*0\r\n".into(),
                        b"EVAL" => ":0\r\n".into(),
                        b"ACL" => {
                            probe.written.store(true, Ordering::Relaxed);
                            if cmd.last().is_some_and(|rule| rule == "&d*") {
                                probe.narrowed.store(true, Ordering::Relaxed);
                            }
                            if cmd.last().is_some_and(|rule| rule == "-monitor") {
                                probe.monitor_disabled.store(true, Ordering::Relaxed);
                            }
                            if cmd[1] == "DELUSER" {
                                probe.deleted.store(true, Ordering::Relaxed);
                            }
                            match &cmd[1][..] {
                                b"DELUSER" | b"DELROLE" => ":1\r\n".into(),
                                _ => "+OK\r\n".into(),
                            }
                        }
                        _ => "+OK\r\n".into(),
                    };
                    let replies: Vec<_> = cmds.iter().map(run).collect();
                    Bytes::from(format!("*{}\r\n{}", replies.len(), replies.concat()))
                }
                Some(_) if queued.is_some() => {
                    queued.as_mut().expect("MULTI").push(args);
                    Bytes::from_static(b"+QUEUED\r\n")
                }
                Some(b"ACL") if words[1..] == ["GETUSER", "default"] => match probe.default_user {
                    Some(reply) => Bytes::from_static(reply.as_bytes()),
                    None => return Ok(ProbeClose::Backend),
                },
                Some(b"ACL") if words[1] == "GETUSER" || words[1] == "GETROLE" => {
                    let channels = if probe.narrowed.load(Ordering::Relaxed) {
                        "&d*"
                    } else {
                        "&c*"
                    };
                    let user = (words[1] == "GETUSER").then_some(&words[2][..]);
                    lookups.push(words[1].clone());
                    if user.is_some() && probe.hold.load(Ordering::Relaxed) {
                        probe.asked.notify_one();
                        probe.answer.notified().await;
                    }
                    let left_role = *probe.left_role.lock().unwrap();
                    if user.is_some() && probe.deleted.load(Ordering::Relaxed) {
                        Bytes::from_static(b"$-1\r\n")
                    } else if let Some(role) =
                        left_role.filter(|_| probe.written.load(Ordering::Relaxed))
                    {
                        // a user without channels and roles
                        user.map_or(role.into(), |_| acl_facts(Some("vr:own"), ""))
                    } else {
                        acl_facts(user, channels)
                    }
                }
                Some(b"ACL") if words[1] == "DRYRUN" && words[3] == "MONITOR" => {
                    if probe.monitor_disabled.load(Ordering::Relaxed) && words[2] == "vr:viewer" {
                        Bytes::from_static(b"-NOPERM fixture monitor permission removed\r\n")
                    } else {
                        Bytes::from_static(b"+OK\r\n")
                    }
                }
                Some(b"PUBSUB") => {
                    lookups.push(words.join(" "));
                    Bytes::from_static(b"*0\r\n")
                }
                Some(b"FLUSHALL") => {
                    probe.bad_acl_log.store(false, Ordering::Relaxed);
                    probe.rebuild_started.notify_one();
                    if probe.replay_faults.is_none() {
                        probe.finish_rebuild.notified().await;
                    }
                    probe.flushes.fetch_add(1, Ordering::Relaxed);
                    if let Some(last) = probe.dies_at_flush {
                        let next = probe.run.load(Ordering::Relaxed) + 1;
                        probe.loading.store(next <= last, Ordering::Relaxed);
                        probe.replace(next, Some("2 2"));
                        return Ok(ProbeClose::Backend);
                    }
                    probe.empty();
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"SCRIPT") if words == ["SCRIPT", "FLUSH", "SYNC"] => {
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"SCAN") if flagged => {
                    probe.scan_withheld.notify_one();
                    while stream.read_buf(&mut input).await? != 0 {}
                    probe.scan_closed.notify_one();
                    return Ok(ProbeClose::Client);
                }
                Some(b"MGET") if probe.drop_read.swap(false, Ordering::Relaxed) => {
                    return Ok(ProbeClose::Backend);
                }
                Some(b"MGET") => {
                    probe
                        .reads_after_batches
                        .lock()
                        .unwrap()
                        .push(probe.completed_batches.load(Ordering::Relaxed));
                    let [a, b] = *probe.counts.lock().unwrap();
                    if a == 0 && b != 0 {
                        probe.gap_reads.store(true, Ordering::Relaxed);
                    }
                    let [a, b] = [a.to_string(), b.to_string()];
                    Bytes::from(format!(
                        "*2\r\n${}\r\n{a}\r\n${}\r\n{b}\r\n",
                        a.len(),
                        b.len()
                    ))
                }
                Some(b"MSET") => {
                    probe.set(&args[1..]);
                    probe.completed_batches.fetch_add(1, Ordering::Relaxed);
                    if probe.drop_finalized.swap(false, Ordering::Relaxed) {
                        return Ok(ProbeClose::Backend);
                    }
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"SISMEMBER") if args[1] == valkeyraft_proto::script::REJECTED => {
                    let found = probe.state.lock().unwrap().get(&args[1]) == Some(&args[2]);
                    Bytes::from_static(if found { b":1\r\n" } else { b":0\r\n" })
                }
                Some(b"ACL") if &args[1][..] == b"USERS" || &args[1][..] == b"ROLES" => {
                    Bytes::from_static(b"*0\r\n")
                }
                Some(b"LRANGE") => {
                    probe.acl_log_reads.fetch_add(1, Ordering::Relaxed);
                    if probe.bad_acl_log.load(Ordering::Relaxed) {
                        Bytes::from_static(
                            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
                        )
                    } else {
                        let calls = "$44\r\n*4\r\n$3\r\nACL\r\n$7\r\nSETUSER\r\n$4\r\nvr:u\r\n$2\r\non\r\n\r\n";
                        let n = probe.acl_calls();
                        format!("*{n}\r\n{}", calls.repeat(n)).into()
                    }
                }
                Some(b"AUTH") if args[2] == "right-pw" => Bytes::from_static(b"+OK\r\n"),
                Some(b"AUTH") => Bytes::from_static(b"-WRONGPASS fixture\r\n"),
                Some(b"RESET") => Bytes::from_static(b"+RESET\r\n"),
                Some(b"SET") => {
                    while probe.stall.load(Ordering::Relaxed) == probe.counts.lock().unwrap()[1] + 1
                    {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    if ended.has_changed()? {
                        return Ok(ProbeClose::Backend);
                    }
                    probe.set(&args[1..]);
                    after_exec = false;
                    Bytes::from_static(b"+OK\r\n")
                }
                Some(b"DEL") => {
                    probe.state.lock().unwrap().remove(&args[1]);
                    Bytes::from_static(b":1\r\n")
                }
                // every set holds the name of the process
                Some(b"SRANDMEMBER") => array(&[&run_id(probe.run.load(Ordering::Relaxed))]).into(),
                Some(b"SELECT" | b"CLIENT") => Bytes::from_static(b"+OK\r\n"),
                command => bail!("unexpected test command: {command:?}"),
            };
            stream.write_all(&reply).await?;
        }
        if !lookups.is_empty() {
            probe.round_trips.fetch_add(trip, Ordering::Relaxed);
            probe.lookups.lock().unwrap().append(&mut lookups);
        }
    }
}

fn run_id(run: usize) -> String {
    format!("{run:040}")
}

fn increment(slot: Slot, ts_ms: u64, key: &'static [u8]) -> Delivery {
    Delivery {
        slot,
        value: Value::Entry(
            Entry {
                id: EntryId {
                    origin: 0,
                    incarnation: 1,
                    seq: slot,
                },
                ts_ms,
                seed: 0,
                db: 0,
                kind: EntryKind::Cmd,
                mode: Mode::Quorum,
                keys: Vec::new(),
                cmds: vec![vec![Bytes::from_static(b"INCR"), Bytes::from_static(key)]],
                boundaries: Vec::new(),
                watch: Vec::new(),
                touches: Vec::new(),
            }
            .into(),
        ),
        reply_resp3: Some(false),
        boundary: None,
        registration: None,
    }
}

async fn start_probe(probe: Arc<Probe>) -> (Config, JoinHandle<()>) {
    start_probes(move |_| probe.clone()).await
}

/// `process` gives the one that takes the connection with this number
async fn start_probes(
    process: impl Fn(usize) -> Arc<Probe> + Send + 'static,
) -> (Config, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // removed with the server task
    let dir = tempfile::tempdir().unwrap();
    let wal_dir = dir.path().display().to_string();
    let server = tokio::spawn(async move {
        let _dir = dir;
        for connection in 0.. {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let probe = process(connection);
            probe.connections.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(serve(stream, probe));
        }
    });
    (config_of(&addr.to_string(), &wal_dir), server)
}

fn config_of(addr: &str, wal_dir: &str) -> Config {
    let mut config = Config::parse(&format!(
        r#"
cluster_name = "test"
node_id = 0
client_addr = "127.0.0.1:7000"
peer_addr = "127.0.0.1:7100"
backend_addr = "{addr}"
wal_dir = {wal_dir:?}
read_pool = 1
[[members]]
id = 0
addr = "127.0.0.1:7100"
[[members]]
id = 1
addr = "127.0.0.1:7101"
[[members]]
id = 2
addr = "127.0.0.1:7102"
"#,
    ))
    .unwrap();
    // a test gives the volume that it judges, whatever is free on the host
    config.lifecycle.backup_reserve_mb = 0;
    config
}

fn read_counts(send: &mpsc::UnboundedSender<StoreRequest>) -> oneshot::Receiver<Bytes> {
    let (reply, recv) = oneshot::channel();
    let argv = [b"MGET".as_slice(), b"a", b"b"].map(Bytes::from_static);
    send.send(StoreRequest::Read {
        db: 0,
        resp3: false,
        argv: argv.to_vec(),
        reply,
    })
    .unwrap();
    recv
}

/// the same read as a turn of a blocking command asks for it (B2)
async fn turn_reads(send: &mpsc::UnboundedSender<StoreRequest>) -> Result<Vec<Bytes>, Bytes> {
    let (reply, frames) = oneshot::channel();
    let argv = [b"MGET".as_slice(), b"a", b"b"].map(Bytes::from_static);
    let batch = ReadBatch {
        reads: vec![(false, argv.to_vec())],
        first_room: None,
        pin: None,
        reply,
    };
    send.send(StoreRequest::Reads { db: 0, batch }).unwrap();
    frames.await.unwrap()
}

#[tokio::test]
async fn watch_observes_the_applied_prefix_on_a_flagged_connection() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.refused.store(true, Ordering::Relaxed);
        let (config, server) = start_probe(probe).await;
        let (send, recv) = mpsc::unbounded_channel();
        let (events, _watch) = mpsc::unbounded_channel();
        let worker = tokio::spawn(run(
            config,
            recv,
            events,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
        ));
        for from in [0, 1] {
            let (reply, observed) = oneshot::channel();
            let key = Bytes::from_static(b"a");
            let minimum = wall_ms();
            send.send(StoreRequest::Watch {
                db: 1,
                keys: vec![key.clone()],
                reply,
            })
            .unwrap();
            let records = observed.await.unwrap().unwrap();
            assert_eq!(
                records,
                [Watch {
                    db: 1,
                    key,
                    from,
                    seen_ms: records[0].seen_ms,
                    deadline: 150
                }]
            );
            assert!(records[0].seen_ms >= minimum);
            if from == 0 {
                send.send(StoreRequest::Apply(vec![increment(0, u64::MAX, b"a")]))
                    .unwrap();
            } else {
                assert_eq!(records[0].seen_ms, u64::MAX);
            }
        }
        drop(send);
        worker.await.unwrap().unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

#[test]
fn watch_aborts_do_not_touch_keys_and_slot_zero_is_a_real_conflict() {
    let mut index = TouchTable::default();
    let mut first = increment(0, 100, b"a").value;
    let Value::Entry(initial) = &mut first else {
        unreachable!()
    };
    initial.keys.push(Bytes::from_static(b"a"));
    assert!(!index.certify(&first, 0, 100));

    let mut candidate = increment(1, 100, b"b").value;
    let Value::Entry(txn) = &mut candidate else {
        unreachable!()
    };
    txn.kind = EntryKind::Txn;
    txn.keys.push(Bytes::from_static(b"b"));
    txn.watch.push(Watch {
        db: 0,
        key: Bytes::from_static(b"a"),
        from: 0,
        seen_ms: 100,
        deadline: -1,
    });
    assert!(index.certify(&candidate, 1, 100));
    let Value::Entry(txn) = &mut candidate else {
        unreachable!()
    };
    txn.watch[0].key = Bytes::from_static(b"b");
    assert!(!index.certify(&candidate, 2, 100));
}

#[tokio::test]
async fn watch_certifies_against_the_prefix_skipped_by_the_backend_marker() {
    use valkeyraft_proto::script::{Call, REJECTED, Source};

    for rejected in [false, true] {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            probe.set_marker("0 100");
            if rejected {
                probe.state.lock().unwrap().insert(
                    Bytes::from_static(REJECTED.as_bytes()),
                    Bytes::from_static(b"0"),
                );
            }
            let (config, server) = start_probe(probe.clone()).await;
            identity::record(&config.wal_dir, &run_id(0)).unwrap();
            let (send, recv) = mpsc::unbounded_channel();
            let (events, mut applied) = mpsc::unbounded_channel();
            let worker = tokio::spawn(run(
                config,
                recv,
                events,
                Arc::new(Failpoints::new(false)),
                Arc::new(Acl::open()),
            ));
            assert!(matches!(
                applied.recv().await,
                Some(StoreEvent::Online { marker: Some(0) })
            ));

            let key = Bytes::from_static(b"a");
            let mut original = increment(0, 100, b"a");
            let Value::Entry(entry) = &mut original.value else {
                unreachable!()
            };
            entry.keys.push(key.clone());
            if rejected {
                entry.cmds = vec![
                    Call {
                        id: &Bytes::from(vec![b'a'; 64]),
                        source: Source::Eval,
                        read_only: false,
                        seed: 1,
                        numkeys: 1,
                        input: std::slice::from_ref(&key),
                    }
                    .operation(),
                ];
            }
            let mut candidate = increment(1, 101, b"b");
            let Value::Entry(txn) = &mut candidate.value else {
                unreachable!()
            };
            txn.kind = EntryKind::Txn;
            txn.watch.push(Watch {
                db: 0,
                key,
                from: 0,
                seen_ms: 100,
                deadline: -1,
            });
            send.send(StoreRequest::Apply(vec![original, candidate]))
                .unwrap();

            assert!(matches!(
                applied.recv().await,
                Some(StoreEvent::Applied {
                    slot: 0,
                    replies: None,
                    ..
                })
            ));
            let Some(StoreEvent::Applied {
                slot: 1,
                replies: Some(reply),
                t_eff: 101,
                ..
            }) = applied.recv().await
            else {
                panic!("missing WATCH transaction result")
            };
            match reply {
                AppliedReplies::Backend(replies) if rejected => {
                    assert_eq!(replies, [Bytes::from_static(b":1\r\n")]);
                }
                AppliedReplies::WatchAborted if !rejected => {}
                _ => panic!("unexpected WATCH certification"),
            }
            assert_eq!(*probe.counts.lock().unwrap(), [0, usize::from(rejected)]);
            assert_eq!(probe.completed_batches.load(Ordering::Relaxed), 1);

            drop(send);
            worker.await.unwrap().unwrap();
            server.abort();
        })
        .await
        .unwrap();
    }
}

#[test]
fn watch_checks_cross_database_touches_and_only_live_deadlines() {
    use valkeyraft_proto::Touch;

    let mut original = increment(0, 100, b"a").value;
    let Value::Entry(entry) = &mut original else {
        unreachable!()
    };
    let b = Bytes::from_static(b"b");
    entry.touches = vec![
        Touch::Key {
            db: 1,
            key: b.clone(),
        },
        Touch::Db(2),
    ];
    let mut index = TouchTable::default();
    assert!(!index.certify(&original, 0, 100));

    let mut candidate = increment(1, 120, b"b").value;
    for (db, key, from, seen_ms, deadline, t_eff, aborted) in [
        (1, b"b", 0, 100, -1, 120, true),
        (1, b"c", 0, 100, -1, 120, false),
        (2, b"c", 0, 100, -1, 120, true),
        (2, b"c", 1, 100, -1, 120, false),
        (3, b"c", 0, 100, 120, 119, false),
        (3, b"c", 0, 100, 120, 120, true),
        (3, b"c", 0, 120, 120, 120, false),
    ] {
        let Value::Entry(txn) = &mut candidate else {
            unreachable!()
        };
        txn.kind = EntryKind::Txn;
        txn.watch = vec![Watch {
            db,
            key: Bytes::from_static(key),
            from,
            seen_ms,
            deadline,
        }];
        let Value::Entry(txn) = &candidate else {
            unreachable!()
        };
        assert_eq!(index.breaks(&txn.watch, t_eff), aborted);
        assert_eq!(index.certify(&candidate, 1, t_eff), aborted);
    }
}

/// what the store answers before EXEC is what the log decides then, as far as this node has applied it
#[tokio::test]
async fn a_watch_is_broken_once_the_touch_is_applied() {
    let probe = Arc::new(Probe::default());
    let (send, mut events) = start_store(&probe, Arc::new(Acl::open())).await;
    let broken = async |key: &'static [u8], deadline| {
        let watch = vec![Watch {
            db: 0,
            key: Bytes::from_static(key),
            from: 0,
            seen_ms: 100,
            deadline,
        }];
        let (reply, answer) = oneshot::channel();
        send.send(StoreRequest::Broken { watch, reply }).unwrap();
        timeout(WAIT, answer).await.unwrap().unwrap()
    };
    assert!(!broken(b"b", -1).await);
    let mut touch = increment(0, 100, b"b");
    let Value::Entry(entry) = &mut touch.value else {
        unreachable!()
    };
    entry.keys.push(Bytes::from_static(b"b"));
    send.send(StoreRequest::Apply(vec![touch])).unwrap();
    assert!(matches!(
        events.recv().await,
        Some(StoreEvent::Applied { slot: 0, .. })
    ));
    assert!(broken(b"b", -1).await);
    assert!(!broken(b"c", -1).await);
    // the key was live when it was watched, and its deadline has passed or is far away
    assert!(broken(b"c", 101).await);
    assert!(!broken(b"c", i64::MAX).await);
}

#[tokio::test]
async fn queued_read_cannot_observe_a_gap_during_recovery() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let (send, recv) = mpsc::unbounded_channel();
        let (events, mut watch) = mpsc::unbounded_channel();
        let worker = tokio::spawn(run(
            config,
            recv,
            events,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
        ));
        assert!(matches!(
            watch.recv().await,
            Some(StoreEvent::Online { marker: None })
        ));

        let mut neighbor = increment(2, 90, b"b");
        let Value::Entry(entry) = &mut neighbor.value else {
            unreachable!()
        };
        entry.kind = EntryKind::Txn;
        entry.cmds.push(["GET", "b"].map(Bytes::from).to_vec());
        send.send(StoreRequest::Apply(vec![
            increment(0, 100, b"a"),
            Delivery {
                slot: 1,
                value: Value::Noop,
                reply_resp3: None,
                boundary: None,
                registration: None,
            },
            neighbor,
        ]))
        .unwrap();
        assert!(matches!(watch.recv().await, Some(StoreEvent::Recovering)));
        probe.rebuild_started.notified().await;
        assert_eq!(*probe.counts.lock().unwrap(), [0, 1]);

        let mut result = read_counts(&send);
        assert!(
            timeout(Duration::from_millis(30), &mut result)
                .await
                .is_err()
        );
        assert!(!probe.gap_reads.load(Ordering::Relaxed));
        probe.finish_rebuild.notify_one();

        for slot in 0..3 {
            assert!(matches!(watch.recv().await, Some(StoreEvent::Applied {
                slot: got, id, replies: None, t_eff: 100
            }) if got == slot && id.is_some() == (slot != 1)));
        }
        assert!(matches!(watch.recv().await, Some(StoreEvent::Recovered)));
        assert_eq!(result.await.unwrap(), "*2\r\n$1\r\n1\r\n$1\r\n1\r\n");
        assert!(!probe.gap_reads.load(Ordering::Relaxed));
        assert_eq!(
            probe
                .commands
                .lock()
                .unwrap()
                .iter()
                .filter(|line| line.as_str() == "GET b")
                .count(),
            1
        );
        drop(send);
        worker.await.unwrap().unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replay_preserves_the_verified_reply_before_a_queue_refusal() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        node.send
            .send(StoreRequest::Apply(vec![
                increment(0, 100, b"b"),
                increment(1, 101, b"a"),
            ]))
            .unwrap();
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        assert!(matches!(node.event().await, StoreEvent::Applied {
            slot: 0, replies: Some(AppliedReplies::Backend(frames)), ..
        } if frames == [Bytes::from_static(b":1\r\n")]));
        assert!(matches!(
            node.event().await,
            StoreEvent::Applied {
                slot: 1,
                replies: None,
                ..
            }
        ));
        assert!(matches!(node.event().await, StoreEvent::Recovered));
        assert_eq!(*probe.counts.lock().unwrap(), [1, 1]);
        assert_eq!(probe.flushes(), 0);
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replay_replies_only_with_the_first_attempts_verified_prefix() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe {
            replay_faults: Some(ReplayFaults {
                refuse_first: &[b"x", b"y"],
                disconnect_on_open: Some((b"x", 2)),
                ..ReplayFaults::default()
            }),
            ..Probe::default()
        });
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        let with_read = |slot, ts, key, read| {
            let mut delivery = increment(slot, ts, key);
            let Value::Entry(entry) = &mut delivery.value else {
                unreachable!()
            };
            entry.kind = EntryKind::Txn;
            entry.cmds.push(["GET", read].map(Bytes::from).to_vec());
            delivery
        };
        node.send
            .send(StoreRequest::Apply(vec![
                with_read(0, 100, b"b", "replay-prefix-read"),
                with_read(1, 101, b"x", "failed-attempt-read"),
                increment(2, 102, b"y"),
            ]))
            .unwrap();
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        for expected in 0..3 {
            let StoreEvent::Applied { slot, replies, .. } = node.event().await else {
                panic!("missing reply event for slot {expected}");
            };
            assert_eq!(slot, expected);
            if slot == 0 {
                assert!(matches!(replies, Some(AppliedReplies::Backend(frames))
                    if frames.len() == 2 && frames[0] == ":1\r\n"));
            } else {
                assert!(replies.is_none());
            }
        }
        assert!(node.recovered().await.is_empty());
        assert_eq!(*probe.counts.lock().unwrap(), [2, 1]);
        assert_eq!(probe.flushes(), 1);
        for read in ["GET replay-prefix-read", "GET failed-attempt-read"] {
            assert_eq!(
                probe
                    .commands
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|cmd| cmd.as_str() == read)
                    .count(),
                1
            );
        }
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn only_first_attempts_consume_the_reply_failpoint() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let points = Arc::new(Failpoints::new(true));
        let point = Failpoint::AfterExecBeforeReply;
        points
            .configure(point.as_str(), std::num::NonZeroU64::new(10))
            .unwrap();
        let mut node = Node::start_with_points(&config, points.clone());
        assert_eq!(node.online().await, None);
        node.apply(0..1).await;
        assert_eq!(points.remaining(point), 9);

        probe.replace(1, None);
        node.deliver(1..2);
        assert!(node.applied_with_recovery(1..2).await.is_empty());
        assert!(node.recovered().await.is_empty());
        assert_eq!(points.remaining(point), 9);
        assert_eq!(*probe.counts.lock().unwrap(), [0, 2]);
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

#[test]
fn replay_cuts_at_the_isolated_range() {
    for start in STARTS {
        let mut windows = BTreeMap::new();
        windows.insert(
            start + 3,
            FailedWindow::new(
                start + 3..start + 8,
                FailureEvidence::Unlocated,
                true,
                "old",
            ),
        );
        let batching = Batching::default();
        assert_eq!(
            replay_end(start, start + 20, false, &batching, &windows),
            start + 3
        );
        assert_eq!(
            replay_end(start + 3, start + 20, false, &batching, &windows),
            start + 4
        );
        assert_eq!(
            replay_end(start + 8, start + 20, false, &batching, &windows),
            start + 20
        );
        assert_eq!(
            replay_end(start + 8, start + 20, true, &batching, &windows),
            start + 9
        );
        let lost_before_write = BackendError::Retryable {
            reason: "lost pending reply".into(),
            applied: Vec::new(),
            failed_slot: None,
            last_attempted_slot: None,
        };
        assert_eq!(
            FailureEvidence::apply(&lost_before_write, &(start..start + 3)),
            FailureEvidence::Undispatched
        );
        assert_eq!(
            FailureEvidence::apply(&lost_before_write, &(start..start + 1)),
            FailureEvidence::Undispatched
        );
        let first_refusal = BackendError::Retryable {
            reason: "queue refusal".into(),
            applied: Vec::new(),
            failed_slot: Some(start),
            last_attempted_slot: Some(start + 2),
        };
        assert_eq!(
            FailureEvidence::apply(&first_refusal, &(start..start + 3)),
            FailureEvidence::Slot(start)
        );
    }
}

#[tokio::test]
async fn an_uncertain_apply_isolates_through_the_last_attempted_execution() {
    for start in STARTS {
        let (config, server) = start_probe(Arc::new(Probe::default())).await;
        let slots = (start..start + 8).map(|slot| increment(slot, slot, b"k"));
        let log = history_of(start, slots);
        let opened = open_beside(&config, &log_of(0, []), false).await;
        let Local::Online(backend) = opened.unwrap() else {
            panic!("expected the empty backend");
        };
        let failure = BackendError::UncertainApply {
            failed_slot: None,
            last_attempted_slot: start + 5,
            reason: "lost write acknowledgement".into(),
            applied: Vec::new(),
        };
        let window =
            FailedWindow::for_apply(&failure, start + 2..start + 8, &backend, &log).unwrap();
        assert_eq!(window.slots, start + 2..start + 6);
        let isolated = BTreeMap::from([(start + 2, window)]);
        let batching = Batching::default();
        assert_eq!(
            replay_end(start + 2, start + 8, false, &batching, &isolated),
            start + 3
        );
        assert_eq!(
            replay_end(start + 6, start + 8, false, &batching, &isolated),
            start + 8
        );
        server.abort();
    }
}

/// one batch of the store can take several windows of the applier: the recorded range and the end of a
/// healthy streak follow the window that failed (A9)
#[tokio::test]
async fn a_failure_in_a_later_window_counts_from_that_window() {
    let (config, server) = start_probe(Arc::new(Probe::default())).await;
    let log = history_of(0, (0..3).map(|slot| increment(slot, slot, b"k")));
    let opened = open_beside(&config, &log_of(0, []), false).await;
    let Local::Online(backend) = opened.unwrap() else {
        panic!("expected the empty backend");
    };
    let applied = |slot, window| ApplyOutcome::Applied {
        script_hashes: Vec::new(),
        slot,
        window,
        replies: Vec::new(),
        marked: 0,
        acl: None,
    };
    let uncertain = |last_attempted_slot| BackendError::UncertainApply {
        failed_slot: None,
        last_attempted_slot,
        reason: "lost receipt".into(),
        applied: Vec::new(),
    };
    let refused = |failed: Option<Slot>| BackendError::Retryable {
        reason: "refused".into(),
        applied: Vec::new(),
        failed_slot: failed,
        last_attempted_slot: failed.map(|_| 2),
    };
    let first = vec![applied(0, 0)];
    let in_second = vec![applied(0, 0), applied(1, 1)];
    for (error, verified, recorded, a_batch) in [
        // a second window of one entry, and one of two
        (uncertain(1), &first, 1..2, false),
        (uncertain(2), &first, 1..3, true),
        // the refusal behind a verified entry of its own window, slots 1 and 2
        (refused(Some(2)), &in_second, 2..3, true),
        // the refusal of the entry that opened the second window reads like one behind slot 0
        (refused(Some(1)), &first, 1..3, true),
        // nothing was sent: what is left of the batch is what failed
        (refused(None), &first, 1..3, true),
        (refused(None), &in_second, 2..3, false),
    ] {
        let window =
            FailedWindow::for_apply(&error, verified.len() as Slot..3, &backend, &log).unwrap();
        assert_eq!(window.slots, recorded, "{error}");
        assert_eq!(
            failed_a_batch(&error, verified, &window.slots),
            a_batch,
            "{error}"
        );
    }
    server.abort();
}

#[tokio::test]
async fn unsupported_helper_reports_only_the_prior_verified_replies() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.refused.store(true, Ordering::Relaxed);
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        let monitor = node.acl.subscribers.monitor(None, &"viewer".into());
        let mut remote = increment(1, 101, b"remote");
        let mut unknown = increment(2, 102, b"a");
        for delivery in [&mut remote, &mut unknown] {
            delivery.reply_resp3 = None;
            let Value::Entry(entry) = &mut delivery.value else {
                unreachable!();
            };
            entry.id.origin = 1;
        }
        let Value::Entry(entry) = &mut unknown.value else {
            unreachable!();
        };
        entry.cmds = vec![["EVAL", "return 0", "0"].map(Bytes::from).to_vec()];
        node.send
            .send(StoreRequest::Apply(vec![
                increment(0, 100, b"a"),
                remote,
                unknown,
                increment(3, 103, b"b"),
            ]))
            .unwrap();
        assert!(matches!(
            node.event().await,
            StoreEvent::Applied { slot: 0, replies: Some(AppliedReplies::Backend(replies)), .. }
                if replies == [Bytes::from_static(b":1\r\n")]
        ));
        assert!(matches!(
            node.event().await,
            StoreEvent::Applied {
                slot: 1,
                replies: None,
                ..
            }
        ));
        // the monitor has the verified prefix before the node stops, and nothing of the refused entry
        let frame = timeout(WAIT, monitor.output.next()).await.unwrap();
        assert!(matches!(frame, Some(crate::pinned::Item::Monitor(batch, _))
            if batch.frame(0).is_some_and(|frame| frame.ends_with(b" \"INCR\" \"remote\"\r\n"))));
        assert_eq!(monitor.output.queued(), 0);
        node.sync_request().await.send(()).unwrap();
        let error = node.worker.await.unwrap().unwrap_err();
        assert!(matches!(
            error.downcast_ref::<BackendError>(),
            Some(BackendError::UnsupportedApply { slot: 2, command, .. }) if command == "EVAL"
        ));
        assert!(!error.to_string().contains("return 0"));
        assert!(node.events.recv().await.is_none());
        assert_eq!(*probe.counts.lock().unwrap(), [2, 0]);
        assert_eq!(probe.flushes(), 0);
        assert_eq!(
            probe.stored(&Bytes::from_static(MARKER_KEY.as_bytes())),
            "$5\r\n1 101\r\n"
        );
        assert!(
            !probe
                .commands
                .lock()
                .unwrap()
                .iter()
                .any(|cmd| cmd == "EVAL return 0 0")
        );
        server.abort();
    })
    .await
    .unwrap();
}

#[test]
fn an_uncertain_apply_charges_only_a_located_failure() {
    for (failed_slot, evidence) in [
        (Some(4), FailureEvidence::Slot(4)),
        (None, FailureEvidence::Unlocated),
    ] {
        let failure = BackendError::UncertainApply {
            failed_slot,
            last_attempted_slot: 5,
            reason: "window remains pending".into(),
            applied: Vec::new(),
        };
        assert_eq!(FailureEvidence::apply(&failure, &(2..6)), evidence);
    }
}

#[test]
fn uncertain_replay_advances_only_through_its_verified_prefix() {
    let failure = Err(BackendError::UncertainApply {
        failed_slot: Some(5),
        last_attempted_slot: 6,
        reason: "later receipt was refused".into(),
        applied: vec![
            ApplyOutcome::Applied {
                slot: 2,
                window: 2,
                script_hashes: Vec::new(),
                replies: Vec::new(),
                marked: 0,
                acl: None,
            },
            ApplyOutcome::Skipped { slot: 3 },
        ],
    });
    let mut failures = BTreeMap::from([(1, 1), (2, 2), (3, 3), (4, 2), (5, 1), (6, 2)]);
    assert_eq!(verified_replay_prefix(2, &failure, &mut failures), 4);
    assert_eq!(failures, BTreeMap::from([(1, 1), (4, 2), (5, 1), (6, 2)]));
}

#[tokio::test]
async fn replay_counts_repeated_failures_at_the_isolated_slot() {
    for start in STARTS {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            probe.refused.store(true, Ordering::Relaxed);
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start_from(&config, start);
            assert_eq!(node.online().await, None);
            node.send
                .send(StoreRequest::Apply(vec![
                    increment(start, 100, b"b"),
                    increment(start + 1, 101, b"b"),
                    increment(start + 2, 102, b"a"),
                    increment(start + 3, 103, b"b"),
                ]))
                .unwrap();
            node.applied(start..start + 4).await;

            probe.repeat_refusal.store(true, Ordering::Relaxed);
            probe.replace(1, None);
            probe.finish_rebuild.notify_one();
            node.reopen(&probe).await;
            let error = node.ended().await.unwrap_err().to_string();
            let told = format!("slot {} after 3 attempts", start + 2);
            assert!(error.contains(&told), "{error}");
            assert_eq!(probe.flushes(), 1);
            assert_eq!(*probe.counts.lock().unwrap(), [0, 2]);
            let commands = probe.commands.lock().unwrap();
            // the queue refusal names slot 2 even when a later commit makes the batch unverified.
            assert_eq!(commands.iter().filter(|cmd| *cmd == "INCR a").count(), 4);
            server.abort();
        })
        .await
        .unwrap();
    }
}

async fn start_replay_with_faults(
    probe: &Arc<Probe>,
    start: Slot,
    windows: &[[&'static [u8]; 2]],
) -> (Node, JoinHandle<()>) {
    let (config, server) = start_probe(probe.clone()).await;
    let mut node = Node::start_from(&config, start);
    assert_eq!(node.online().await, None);
    let mut entries = Vec::new();
    for (window, keys) in windows.iter().enumerate() {
        entries.extend(
            (entries.len()..window * MAX_BATCH_DELIVERIES).map(|index| Delivery {
                slot: start + index as Slot,
                value: Value::Noop,
                reply_resp3: None,
                boundary: None,
                registration: None,
            }),
        );
        for key in keys {
            let slot = start + entries.len() as Slot;
            entries.push(increment(slot, slot, key));
        }
    }
    let end = start + entries.len() as Slot;
    node.send.send(StoreRequest::Apply(entries)).unwrap();
    node.applied(start..end).await;
    probe.replace(1, None);
    node.reopen(probe).await;
    (node, server)
}

/// S5 of a stop: the window in hand ends with its marker, and the next one does not begin. a message would
/// wait here until the replay is over
#[tokio::test]
async fn a_stop_ends_a_replay_between_two_windows() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let (send, recv) = mpsc::unbounded_channel();
        let (events, mut applied) = mpsc::unbounded_channel();
        let status = Arc::new(Status::new(&config));
        let (recv, events) = log_of(0, []).beside(&config, recv, synced(events));
        let worker = tokio::spawn(super::run(
            config.clone(),
            recv,
            events,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            Arc::new(Hints::new(&config.backend_addr)),
            status.clone(),
        ));
        // one INCR in each of three windows
        let window = MAX_BATCH_DELIVERIES as Slot;
        let slots = 0..3 * window;
        let entries = slots.clone().map(|slot| match slot % window {
            0 => increment(slot, slot, b"b"),
            _ => Delivery {
                value: Value::Noop,
                ..increment(slot, slot, b"b")
            },
        });
        send.send(StoreRequest::Apply(entries.collect())).unwrap();
        let mut last = None;
        while last != Some(slots.end - 1) {
            if let StoreEvent::Applied { slot, .. } = applied.recv().await.unwrap() {
                last = Some(slot);
            }
        }
        // the second window of the replay stands still in the backend
        probe.stall.store(2, Ordering::Relaxed);
        let begun = || {
            let commands = probe.commands.lock().unwrap();
            let firsts = commands.iter().filter(|c| c.ends_with(" pending"));
            firsts.count()
        };
        let first_life = begun();
        probe.replace(1, None);
        let counted = || probe.counts.lock().unwrap()[1];
        drop(read_counts(&send));
        // the backend counts the first window before the store has begun the second one
        while begun() < first_life + 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(counted(), 1);
        let batches = || probe.completed_batches.load(Ordering::Relaxed);
        let before = batches();
        status.drain.set(State::StoreStop);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!worker.is_finished(), "the window in hand is cut");
        probe.stall.store(0, Ordering::Relaxed);
        worker.await.unwrap().unwrap();
        assert_eq!(counted(), 2);
        assert!(batches() > before, "without its marker");
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replay_keeps_disjoint_isolation_windows_in_either_order() {
    for start in STARTS {
        type BatchFault = (&'static [u8], usize);
        const WINDOWS: [[&[u8]; 2]; 3] = [[b"b", b"x"], [b"b", b"y"], [b"b", b"z"]];
        let cases: [(&'static [BatchFault], &[u8]); 3] = [
            (&[(b"x", 0), (b"y", 0)], b"xy"),
            (&[(b"x", 1), (b"y", 0)], b"yx"),
            (&[(b"x", 0), (b"y", 0), (b"z", 0)], b"xyz"),
        ];
        for (batches, order) in cases {
            timeout(WAIT, async {
                let probe = Arc::new(Probe {
                    replay_faults: Some(ReplayFaults {
                        batches,
                        ..ReplayFaults::default()
                    }),
                    ..Probe::default()
                });
                let (mut node, server) =
                    start_replay_with_faults(&probe, start, &WINDOWS[..order.len()]).await;
                assert_eq!(
                    node.recovered().await,
                    if order.len() == 3 { vec![true] } else { vec![] }
                );
                assert_eq!(probe.flushes(), order.len());
                assert_eq!(*probe.counts.lock().unwrap(), [order.len(); 2]);
                let faults = probe.replay_faults.as_ref().unwrap();
                assert_eq!(faults.seen.lock().unwrap().concat(), order);
                node.crash().await;
                server.abort();
            })
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn replay_keeps_a_slots_failures_when_a_different_window_fails() {
    for start in STARTS {
        timeout(WAIT, async {
            let probe = Arc::new(Probe {
                replay_faults: Some(ReplayFaults {
                    batches: &[(b"x", 3), (b"y", 0)],
                    cycle: &[b"z"],
                    fail_next_open_after: &[2, 4],
                    ..ReplayFaults::default()
                }),
                ..Probe::default()
            });
            let (node, server) = start_replay_with_faults(
                &probe,
                start,
                &[[b"b", b"x"], [b"b", b"y"], [b"b", b"z"]],
            )
            .await;
            let error = node.ended().await.unwrap_err().to_string();
            let slot = start + 2 * MAX_BATCH_DELIVERIES as Slot + 1;
            assert!(
                error.contains(&format!("slot {slot} after 3 attempts")),
                "{error}"
            );
            let faults = probe.replay_faults.as_ref().unwrap();
            assert_eq!(faults.seen.lock().unwrap().concat(), b"yzzxzz");
            assert_eq!(
                probe.opens(),
                9,
                "includes two failed opens in different retries"
            );
            server.abort();
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn replay_stops_when_singleton_failures_alternate_without_progress() {
    for start in STARTS {
        timeout(WAIT, async {
            let probe = Arc::new(Probe {
                replay_faults: Some(ReplayFaults {
                    cycle: &[b"x", b"y"],
                    ..ReplayFaults::default()
                }),
                ..Probe::default()
            });
            let (node, server) = start_replay_with_faults(&probe, start, &[[b"x", b"y"]]).await;
            let error = node.ended().await.unwrap_err().to_string();
            assert!(
                error.contains("replay made no progress after 3 attempts")
                    && error.contains(&format!(
                        "last slot {start}, furthest verified prefix length 1"
                    ))
                    && error.contains("backend closed the connection"),
                "{error}"
            );
            let faults = probe.replay_faults.as_ref().unwrap();
            assert_eq!(faults.seen.lock().unwrap().concat(), b"xyxyx");
            server.abort();
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn replay_switches_to_single_entries_after_three_failed_batches() {
    for start in STARTS {
        for any_batch in [false, true] {
            timeout(WAIT, async {
                let probe = Arc::new(Probe {
                    replay_faults: Some(ReplayFaults {
                        any_batch,
                        ..ReplayFaults::default()
                    }),
                    ..Probe::default()
                });
                let windows = [[&b"b"[..], &b"x"[..]]; 20];
                let begin = Instant::now();
                let (mut node, server) = start_replay_with_faults(&probe, start, &windows).await;
                assert_eq!(
                    node.recovered().await,
                    if any_batch { vec![true] } else { vec![] }
                );
                println!(
                    "20 replay windows, batch failures {any_batch}: {:?}",
                    begin.elapsed()
                );
                let expected = if any_batch { 3 } else { 0 };
                assert_eq!(probe.flushes(), expected);
                assert_eq!(
                    probe
                        .replay_faults
                        .as_ref()
                        .unwrap()
                        .seen
                        .lock()
                        .unwrap()
                        .len(),
                    expected
                );
                assert_eq!(*probe.counts.lock().unwrap(), [20, 20]);
                node.crash().await;
                server.abort();
            })
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn replay_reopens_a_replacement_according_to_its_marker() {
    for start in STARTS {
        timeout(WAIT, async {
            // a replacement starts without data. the pending variant has an unverified private marker.
            for marker in [None, Some("pending")] {
                let probe = Arc::new(Probe {
                    replay_faults: Some(ReplayFaults {
                        replace_at: &[(b"y", 1)],
                        replacement_marker: marker,
                        ..ReplayFaults::default()
                    }),
                    ..Probe::default()
                });
                let (mut node, server) =
                    start_replay_with_faults(&probe, start, &[[b"b", b"x"], [b"b", b"y"]]).await;
                if marker.is_some() {
                    // no record names this process, so nothing says whose data these are
                    assert!(matches!(node.event().await, StoreEvent::Waiting));
                    node.assert_waiting().await;
                    assert_eq!(probe.run.load(Ordering::Relaxed), 2);
                    assert_eq!(probe.has_marker().as_deref(), marker);
                    assert_eq!(probe.flushes(), 0);
                    node.crash().await;
                    server.abort();
                    continue;
                }
                assert!(matches!(node.event().await, StoreEvent::Recovered));
                assert_eq!(probe.run.load(Ordering::Relaxed), 2);
                assert_eq!(probe.flushes(), 0);
                assert_eq!(*probe.counts.lock().unwrap(), [2, 2]);
                let end = start as usize + MAX_BATCH_DELIVERIES + 1;
                let verified = format!("{end} {end}");
                for key in [MARKER_KEY, "__vr:verified"] {
                    assert_eq!(
                        probe.state.lock().unwrap().get(key.as_bytes()).unwrap(),
                        verified.as_str()
                    );
                }
                node.crash().await;
                server.abort();
            }
        })
        .await
        .unwrap();
    }
}

/// each replacement cuts another window: the same window three times would count once at most
#[tokio::test]
async fn backend_replacements_do_not_count_as_batch_specific_failures() {
    for start in STARTS {
        timeout(WAIT, async {
            let probe = Arc::new(Probe {
                replay_faults: Some(ReplayFaults {
                    replace_at: &[(b"x", 1), (b"y", 2), (b"z", 3)],
                    ..ReplayFaults::default()
                }),
                ..Probe::default()
            });
            let (mut node, server) = start_replay_with_faults(
                &probe,
                start,
                &[[b"b", b"x"], [b"b", b"y"], [b"b", b"z"]],
            )
            .await;
            assert!(node.recovered().await.is_empty(), "no single-entry mode");
            assert_eq!(probe.run.load(Ordering::Relaxed), 4);
            assert_eq!(*probe.counts.lock().unwrap(), [3, 3]);
            batch_failures::batches_go_on(
                &mut node,
                &probe,
                start as usize + 2 * MAX_BATCH_DELIVERIES + 2,
            )
            .await;
            node.crash().await;
            server.abort();
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn empty_start_keeps_the_batch_fallback_across_deliveries_and_probes() {
    for (windows, bound) in [(20, 12), (80, 16)] {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe {
            replay_faults: Some(ReplayFaults {
                any_batch: true,
                during_start: true,
                ..ReplayFaults::default()
            }),
            ..Probe::default()
        });
        timeout(WAIT, async {
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            assert_eq!(node.online().await, None);
            let len = (windows * MAX_BATCH_DELIVERIES) as Slot;
            let entries = (0..len)
                .map(|slot| {
                    if slot % (MAX_BATCH_DELIVERIES as Slot) < 32 {
                        increment(slot, slot, b"b")
                    } else {
                        Delivery {
                            slot,
                            value: Value::Noop,
                            reply_resp3: None,
                            boundary: None,
                            registration: None,
                        }
                    }
                })
                .collect();
            let begin = Instant::now();
            node.send.send(StoreRequest::Apply(entries)).unwrap();
            let changes = node.applied_with_recovery(0..len).await;
            assert_eq!(changes.first(), Some(&true));
            assert!(
                changes.windows(2).all(|pair| pair[0] != pair[1]),
                "{changes:?}"
            );
            let flushes = probe.flushes();
            println!(
                "empty start, {windows} windows: {flushes} rebuilds in {:?}",
                begin.elapsed()
            );
            assert!(
                (3..=bound).contains(&flushes),
                "{flushes} rebuilds in {windows} windows"
            );
            assert_eq!(*probe.counts.lock().unwrap(), [0, windows * 32]);

            if windows == 20 {
                probe
                    .replay_faults
                    .as_ref()
                    .unwrap()
                    .healed
                    .store(true, Ordering::Relaxed);
                let before = probe.completed_batches.load(Ordering::Relaxed);
                let end = len + 4096;
                node.deliver(len..end);
                let changes = node.applied_with_recovery(len..end).await;
                assert!(!changes.contains(&true), "{changes:?}");
                assert!(probe.completed_batches.load(Ordering::Relaxed) - before < 2048);
                assert_eq!(probe.flushes(), flushes);
                assert_eq!(*probe.counts.lock().unwrap(), [0, windows * 32 + 4096]);
            }
            node.crash().await;
            server.abort();
        })
        .await
        .unwrap_or_else(|err| {
            panic!(
                "{err}: {:?}; commands {:?}",
                logs.lines("")
                    .into_iter()
                    .rev()
                    .take(24)
                    .collect::<Vec<_>>(),
                probe
                    .commands
                    .lock()
                    .unwrap()
                    .iter()
                    .rev()
                    .take(20)
                    .collect::<Vec<_>>()
            )
        });
    }
}

#[tokio::test]
async fn backend_bulk_limit_matches_the_fixed_execution_profile() {
    let limit = BACKEND_BULK_LEN;
    for bulk_limit in [16 * 1024 * 1024, limit - 1, limit, limit + 1] {
        let probe = Arc::new(Probe {
            bulk_limit: Some(bulk_limit),
            ..Probe::default()
        });
        let (config, server) = start_probe(probe).await;
        let opened = timeout(WAIT, Applier::connect(&config.backend_addr, false))
            .await
            .unwrap();
        if bulk_limit == limit {
            assert!(opened.is_ok());
        } else {
            assert!(matches!(opened, Err(BackendError::Config(reason))
                if reason == format!("proto-max-bulk-len is \"{bulk_limit}\", required {limit}")));
        }
        server.abort();
    }
}

#[tokio::test]
async fn an_open_checks_the_version_after_a_load_and_again_after_a_disconnect() {
    for (line, got) in [
        ("valkey_version:9.2.3\r\n", "9.2.3"),
        ("redis_version:9.2.2\r\n", "<unset>"),
    ] {
        let probe = Arc::new(Probe {
            version_line: Some(line),
            loading: true.into(),
            ..Probe::default()
        });
        let (config, server) = start_probe(probe.clone()).await;
        assert!(matches!(
            Found::attempt(&config).await,
            Ok(Found::Loading(_))
        ));
        assert!(matches!(
            Checked::connect(&config.backend_addr, false).await,
            Err(BackendError::Loading)
        ));
        probe.commands.lock().unwrap().clear();
        probe.loading.store(false, Ordering::Relaxed);
        let mut cut = true;
        *probe.ends.lock().unwrap() = Some(Box::new(move |_, cmd| {
            cmd == "INFO server persistence" && std::mem::take(&mut cut)
        }));
        let mut patient = true;
        let opened = Found::at(&config, &mut patient, OPEN_TIMING).await;
        assert!(matches!(opened, Err(BackendError::Config(reason))
            if reason == format!("valkey_version is {got:?}, required 9.2.2")));
        let commands = probe.commands.lock().unwrap();
        let checks = commands.iter().filter(|c| *c == "INFO server persistence");
        assert_eq!(checks.count(), 2);
        assert_eq!(probe.opens(), 0);
        server.abort();
    }
}

/// not the reply to the flagged reader, which fails without that setting too and does not name it
#[tokio::test]
async fn an_open_names_the_missing_import_mode() {
    let probe = Arc::new(Probe {
        no_import_mode: true,
        ..Probe::default()
    });
    let (config, server) = start_probe(probe).await;
    let Err(error) = Found::attempt(&config).await else {
        panic!("opened");
    };
    assert!(
        matches!(&error, BackendError::Config(told) if told == "import-mode is \"no\", required yes"),
        "{error}"
    );
    server.abort();
}

#[tokio::test]
async fn a_backend_that_lets_local_clients_debug_gives_no_warning() {
    for (debug_command, warnings) in [("yes", 0), ("local", 0), ("no", 1)] {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe {
            debug_command: Some(debug_command),
            ..Probe::default()
        });
        let (config, server) = start_probe(probe).await;
        Applier::connect(&config.backend_addr, false).await.unwrap();
        let told = logs.lines("enable-debug-command");
        assert_eq!(told.len(), warnings, "{debug_command}: {told:?}");
        server.abort();
    }
}

/// section 2: the question about the user `default` can be refused. it is asked only when nothing else
/// keeps others out. an unknown answer requires permission, and a broken link always ends the open
#[tokio::test]
async fn an_open_asks_for_the_default_user_only_when_the_answer_matters() {
    const REFUSAL: &str = "-NOPERM fixture";
    let nopass = "*2\r\n$5\r\nflags\r\n*2\r\n$2\r\non\r\n$6\r\nnopass\r\n";
    let refused = Some("-NOPERM fixture\r\n");
    let unclear = Some("*2\r\n$9\r\npasswords\r\n*1\r\n$6\r\nsecret\r\n");
    let wide = ["6379", "0", "0.0.0.0", "yes"];
    for (listening, default_user, asked, opens, told) in [
        (["0", "0", "0.0.0.0", "yes"], refused, 0, true, None),
        (
            ["6379", "0", "127.0.0.1 -::1", "yes"],
            refused,
            0,
            true,
            None,
        ),
        (
            ["6379", "0", "0.0.0.0", "no"],
            refused,
            0,
            true,
            Some("is not yes"),
        ),
        (wide, Some(nopass), 1, true, None),
        (wide, refused, 1, true, Some(REFUSAL)),
        (wide, unclear, 1, true, Some("without the flags")),
        (wide, None, 1, false, None),
    ] {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe {
            listening: Some(listening),
            default_user,
            ..Probe::default()
        });
        let (mut config, server) = start_probe(probe.clone()).await;
        for allow in [false, true] {
            if allow {
                config.allow_insecure.insert("backend".into());
            }
            let opened = timeout(WAIT, Found::attempt(&config)).await.unwrap();
            let state = format!("{listening:?} {default_user:?} {allow}");
            match (opened, told) {
                (Err(BackendError::Config(error)), Some(reason)) if !allow => {
                    assert!(
                        error.contains(reason) && error.contains("allow_insecure"),
                        "{error}"
                    );
                    assert!(!error.contains("secret"));
                }
                (Err(BackendError::Closed | BackendError::Io(_)), _) if !opens => {}
                (Ok(_), _) if opens && (allow || told.is_none()) => {}
                _ => panic!("{state}"),
            }
            let mut commands = probe.commands.lock().unwrap();
            let questions = commands.iter().filter(|c| *c == "ACL GETUSER default");
            assert_eq!(questions.count(), asked, "{state}");
            commands.clear();
            assert!(logs.lines("secret").is_empty());
        }
        server.abort();
    }
}

/// A9: two processes are alive, and the address moves from the first to the second between two
/// connections of an open, for good or for one connection. these are the question for a load, the
/// applier, the readers for RESP2 and RESP3, and the flagged one. a node reads from the process that it
/// writes to, or the open fails like one whose connection breaks
#[tokio::test]
async fn an_open_ends_on_one_process() {
    let for_good = (0..=5).map(|at| at..usize::MAX);
    let for_one = (1..=4).map(|at| at..at + 1);
    for away in for_good.chain(for_one) {
        for mut patient in [false, true] {
            let probes = [0, 1].map(|run| {
                let probe = Probe::default();
                probe.run.store(run, Ordering::Relaxed);
                Arc::new(probe)
            });
            let (behind, moved) = (probes.clone(), away.clone());
            let process = move |at| behind[usize::from(moved.contains(&at))].clone();
            let (config, server) = start_probes(process).await;
            let found = timeout(WAIT, Found::at(&config, &mut patient, TIMING)).await;
            let reached = |at| usize::from(away.contains(&at));
            let split = (2..=4).any(|reader| reached(reader) != reached(1));
            let state = format!("away for the connections {away:?}, patient {patient}");
            match found.unwrap() {
                Ok(Found::Ready(acquired)) => {
                    assert!(patient || !split, "{state}");
                    let Acquired {
                        reads,
                        mut flagged,
                        run_id: writer,
                        ..
                    } = *acquired;
                    // the next try begins with connection 5
                    let last = reached(if split { 5 } else { 1 });
                    assert_eq!(writer, run_id(last), "{state}");
                    for resp3 in [false, true] {
                        // every set holds the name of the process
                        let argv = [b"SRANDMEMBER".as_slice(), b"s", b"1"].map(Bytes::from_static);
                        let reader = reads.exec(0, resp3, &argv).await.unwrap();
                        assert_eq!(reader, array(&[&writer]), "{state}, resp3 {resp3}");
                    }
                    assert_eq!(flagged.run_id().await.unwrap(), writer, "{state}");
                    // another try only where the first one met both
                    let asked = probes.iter().map(|probe| probe.opens()).sum::<usize>();
                    assert_eq!(asked, 1 + usize::from(split), "{state}");
                }
                Ok(Found::Loading(_)) => panic!("{state}: no process loads"),
                Err(error) => {
                    assert!(split && !patient, "{state}: {error}");
                    assert!(matches!(error, BackendError::Io(_)), "{state}: {error}");
                    assert!(!unanswered(&error), "{state}");
                    for run in 0..2 {
                        assert!(error.to_string().contains(&run_id(run)), "{error}");
                    }
                }
            }
            server.abort();
        }
    }
}

/// the reader that takes the place of one whose census failed is opened last
#[tokio::test]
async fn a_flagged_reader_is_replaced_on_the_same_process_only() {
    let (config, server) = start_probe(Arc::default()).await;
    let addr = &config.backend_addr;
    assert!(flagged_again(addr, &run_id(0)).await.is_ok());
    let other = flagged_again(addr, &run_id(1)).await;
    assert!(matches!(other, Err(BackendError::Io(_))));
    server.abort();
}

#[tokio::test]
async fn backend_reopen_checks_reply_permission_before_fencing_old_writer() {
    let probe = Arc::new(Probe::default());
    let (config, server) = start_probe(probe.clone()).await;
    timeout(WAIT, async {
        Applier::connect(&config.backend_addr, false).await.unwrap();
        probe.reply_denied.store(true, Ordering::Relaxed);
        assert!(
            matches!(Applier::connect(&config.backend_addr, false).await,
            Err(BackendError::Backend(reason)) if reason == "-NOPERM fixture")
        );
        assert_eq!(probe.opens.load(Ordering::Relaxed), 1);
        assert_eq!(
            probe
                .commands
                .lock()
                .unwrap()
                .iter()
                .filter(|command| command.as_str() == "CLIENT REPLY ON")
                .count(),
            2
        );
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn a_lost_finalization_reply_resumes_the_same_process_at_its_verified_marker() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.refused.store(true, Ordering::Relaxed);
        let (send, mut events) = start_store(&probe, Arc::new(Acl::open())).await;
        let mut txn = increment(0, 100, b"a");
        let Value::Entry(entry) = &mut txn.value else {
            unreachable!()
        };
        entry.kind = EntryKind::Txn;
        entry.cmds.push(["GET", "a"].map(Bytes::from).to_vec());
        probe.drop_finalized.store(true, Ordering::Relaxed);
        send.send(StoreRequest::Apply(vec![txn, increment(1, 101, b"b")]))
            .unwrap();
        assert!(matches!(events.recv().await, Some(StoreEvent::Recovering)));
        for slot in 0..2 {
            assert!(matches!(events.recv().await, Some(StoreEvent::Applied {
                slot: delivered, replies: None, ..
            }) if delivered == slot));
        }
        assert!(matches!(events.recv().await, Some(StoreEvent::Recovered)));
        assert_eq!(*probe.counts.lock().unwrap(), [1, 1]);
        assert_eq!(probe.completed_batches.load(Ordering::Relaxed), 1);
        assert_eq!(probe.flushes(), 0);

        send.send(StoreRequest::Apply(vec![increment(2, 102, b"b")]))
            .unwrap();
        assert!(matches!(events.recv().await, Some(StoreEvent::Applied {
            slot: 2, replies: Some(AppliedReplies::Backend(frames)), ..
        }) if frames == [Bytes::from_static(b":2\r\n")]));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn apply_retries_charge_the_failing_slots_after_each_committed_prefix() {
    timeout(WAIT, async {
        for (refusals, stops) in [([3, 0], true), ([1, 3], false)] {
            let probe = Arc::new(Probe {
                refused: AtomicBool::new(true),
                queue_refusals: Mutex::new(
                    [Bytes::from_static(b"b"), Bytes::from_static(b"c")]
                        .into_iter()
                        .zip(refusals)
                        .collect(),
                ),
                ..Default::default()
            });
            let (config, server) = start_probe(probe.clone()).await;
            let (send, recv) = mpsc::unbounded_channel();
            let (events, mut watch) = mpsc::unbounded_channel();
            let worker = tokio::spawn(run(
                config,
                recv,
                events,
                Arc::new(Failpoints::new(false)),
                Arc::new(Acl::open()),
            ));
            assert!(matches!(
                watch.recv().await,
                Some(StoreEvent::Online { marker: None })
            ));
            let mut entries = vec![increment(0, 100, b"a"), increment(1, 101, b"b")];
            if !stops {
                entries.push(increment(2, 102, b"c"));
            }
            send.send(StoreRequest::Apply(entries)).unwrap();
            assert!(matches!(watch.recv().await, Some(StoreEvent::Recovering)));
            drop(send);
            let result = worker.await.unwrap();
            server.abort();
            assert_eq!(probe.flushes(), 0);
            if stops {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains("no progress at slot 1 after 3 attempts"),
                    "{error}"
                );
                assert_eq!(*probe.counts.lock().unwrap(), [1, 0]);
                assert_eq!(
                    probe.stored(&Bytes::from_static(MARKER_KEY.as_bytes())),
                    "$5\r\n0 100\r\n"
                );
            } else {
                result.unwrap();
                assert_eq!(*probe.counts.lock().unwrap(), [2, 1]);
                assert_eq!(
                    probe.stored(&Bytes::from_static(MARKER_KEY.as_bytes())),
                    "$5\r\n2 102\r\n"
                );
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn queued_applies_batch_up_to_reads_and_the_delivery_limit() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.refused.store(true, Ordering::Relaxed);
        let (config, server) = start_probe(probe.clone()).await;
        let (send, recv) = mpsc::unbounded_channel();
        let (events, _watch) = mpsc::unbounded_channel();

        send.send(StoreRequest::Apply(vec![increment(0, 100, b"a")]))
            .unwrap();
        send.send(StoreRequest::Apply(vec![increment(1, 100, b"b")]))
            .unwrap();
        let first = read_counts(&send);

        // one over the limit, with a mutation on both sides of the split
        let last = 2 + MAX_BATCH_DELIVERIES as Slot;
        let mut oversized = vec![increment(2, 100, b"b")];
        oversized.extend((3..last).map(|slot| Delivery {
            slot,
            value: Value::Noop,
            reply_resp3: None,
            boundary: None,
            registration: None,
        }));
        oversized.push(increment(last, 100, b"b"));
        send.send(StoreRequest::Apply(oversized)).unwrap();
        let second = read_counts(&send);

        // the queue is there when the store begins
        let events = log_of(0, []).answers(&config, synced(events));
        let hints = Arc::new(Hints::new(&config.backend_addr));
        let status = Arc::new(Status::new(&config));
        let worker = tokio::spawn(super::run(
            config,
            recv,
            events,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
            hints,
            status,
        ));
        assert_eq!(first.await.unwrap(), "*2\r\n$1\r\n1\r\n$1\r\n1\r\n");
        assert_eq!(second.await.unwrap(), "*2\r\n$1\r\n1\r\n$1\r\n3\r\n");
        assert_eq!(*probe.reads_after_batches.lock().unwrap(), [1, 3]);
        drop(send);
        worker.await.unwrap().unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// an ACL log the restore cannot read makes the node rebuild its backend, as an unverified marker
/// does, instead of stopping; recovery opens the backend the same way
#[tokio::test]
async fn an_unreadable_acl_log_rebuilds_the_backend() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe {
            bad_acl_log: AtomicBool::new(true),
            ..Default::default()
        });
        probe.set(&[ACL_LOG_KEY, "no list"].map(Bytes::from));
        probe.finish_rebuild.notify_one();
        let (config, server) = start_probe(probe.clone()).await;
        identity::record(&config.wal_dir, &run_id(0)).unwrap();
        let (send, recv) = mpsc::unbounded_channel();
        let (events, mut watch) = mpsc::unbounded_channel();
        let worker = tokio::spawn(run(
            config,
            recv,
            events,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
        ));
        assert!(matches!(
            watch.recv().await,
            Some(StoreEvent::Online { marker: None })
        ));
        assert_eq!(probe.flushes(), 1);
        let reads = probe.acl_log_reads.load(Ordering::Relaxed);
        assert_eq!(reads, 1, "read after the rebuild");
        drop(send);
        worker.await.unwrap().unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// in recovery: when the backend reopened after a broken read connection holds an ACL log
/// the restore cannot read, recovery rebuilds it, instead of failing every retry
#[tokio::test]
async fn recovery_rebuilds_a_backend_with_an_unreadable_acl_log() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.finish_rebuild.notify_one();
        let (config, server) = start_probe(probe.clone()).await;
        let (send, recv) = mpsc::unbounded_channel();
        let (events, mut watch) = mpsc::unbounded_channel();
        let worker = tokio::spawn(run(
            config,
            recv,
            events,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
        ));
        assert!(matches!(
            watch.recv().await,
            Some(StoreEvent::Online { marker: None })
        ));
        assert_eq!(probe.acl_log_reads.load(Ordering::Relaxed), 1);

        // a read whose connection breaks makes recovery reopen the backend without a rebuild
        probe.refused.store(true, Ordering::Relaxed);
        send.send(StoreRequest::Apply(vec![increment(0, 100, b"a")]))
            .unwrap();
        assert!(matches!(
            watch.recv().await,
            Some(StoreEvent::Applied { slot: 0, .. })
        ));
        probe.bad_acl_log.store(true, Ordering::Relaxed);
        probe.drop_read.store(true, Ordering::Relaxed);
        assert_eq!(read_counts(&send).await.unwrap(), LOADING);
        assert!(matches!(watch.recv().await, Some(StoreEvent::Recovering)));
        assert!(matches!(
            next_event(&mut watch).await,
            StoreEvent::Recovered
        ));
        assert_eq!(
            probe.acl_log_reads.load(Ordering::Relaxed),
            3,
            "unreadable at the reopen, read again after the rebuild"
        );
        assert_eq!(
            *probe.counts.lock().unwrap(),
            [1, 0],
            "replayed after the flush"
        );
        drop(send);
        worker.await.unwrap().unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// decisions section 2: a backend that lost its execution profile is refused at every open, before it
/// is flushed and before an entry reaches it
#[tokio::test]
async fn every_open_of_the_backend_checks_its_profile() {
    let replay = || vec![increment(0, 100, b"a"), increment(1, 100, b"b")];
    let covering = || (0..5).map(|slot| increment(slot, slot, b"b")).collect();
    for (path, marker, found, drop_read, batch) in [
        ("first attach", None, 0, false, Vec::new()),
        ("attach to one to flush", Some("pending"), 0, false, vec![]),
        ("reconnect to a replaced backend", None, 1, true, vec![]),
        // the first entry fails and the second does not
        ("rebuild before a replay", None, 1, false, replay()),
        // the log reaches the marker the node waits for (A9)
        ("end of a wait", Some("4 4"), 1, false, covering()),
    ] {
        let probe = Arc::new(Probe {
            profile_lost_after: Some(found),
            ..Default::default()
        });
        if let Some(marker) = marker {
            probe.set_marker(marker);
        }
        let (config, server) = start_probe(probe.clone()).await;
        let (send, recv) = mpsc::unbounded_channel();
        let (events, _watch) = mpsc::unbounded_channel();
        if drop_read {
            probe.drop_read.store(true, Ordering::Relaxed);
            drop(read_counts(&send));
        }
        let late = async {
            if marker == Some("4 4") {
                probe.checked().await;
            }
            send.send(StoreRequest::Apply(batch)).unwrap();
        };
        // a FLUSHALL would wait for `finish_rebuild` and end in the timeout
        let points = Arc::new(Failpoints::new(false));
        let node = run(config, recv, events, points, Arc::new(Acl::open()));
        let (ended, ()) = tokio::join!(timeout(WAIT, node), late);
        let error = format!("{:#}", ended.expect(path).expect_err(path));
        assert!(error.contains("GLIBC_TUNABLES="), "{path}: {error}");
        let checks = probe.profile_checks.load(Ordering::Relaxed);
        assert_eq!(checks, found + 1, "{path}");
        assert_eq!(probe.completed_batches.load(Ordering::Relaxed), 0, "{path}");
        server.abort();
    }
}

/// the users an applied entry deletes, for closing their sessions
#[test]
fn deleted_users_are_the_client_names_of_acl_deluser() {
    let mut value = increment(0, 1, b"a").value;
    let Value::Entry(entry) = &mut value else {
        unreachable!()
    };
    let words = |s: &str| {
        s.split(' ')
            .map(|w| Bytes::copy_from_slice(w.as_bytes()))
            .collect::<Vec<_>>()
    };
    entry.cmds = vec![
        words("ACL DELUSER vr:bob vr:carol default"),
        words("ACL SETUSER vr:bob on"),
        words("SET ACL DELUSER"),
        words("ACL DELROLE vr:dave"),
    ];
    assert_eq!(deleted_users(&value), words("bob carol"));
    assert!(deleted_users(&Value::Noop).is_empty());

    let acl = Acl::open();
    let before = acl.deletion_epoch();
    acl.deleted(deleted_users(&value));
    assert!(acl.deleted_since(b"bob", before));
    assert!(
        !acl.deleted_since(b"bob", acl.deletion_epoch()),
        "signed in after"
    );
    assert!(!acl.deleted_since(b"dave", before));
    acl.deleted(Vec::new());
    assert_eq!(
        acl.deletion_epoch(),
        before + 1,
        "no epoch without a deletion"
    );
}

/// the store of a node that nobody asks for a SPOP
async fn run(
    config: Config,
    requests: mpsc::UnboundedReceiver<StoreRequest>,
    events: mpsc::UnboundedSender<StoreEvent>,
    points: Arc<Failpoints>,
    acl: Arc<Acl>,
) -> Result<()> {
    let hints = Arc::new(Hints::new(&config.backend_addr));
    let status = Arc::new(Status::new(&config));
    let (requests, events) = log_of(0, []).beside(&config, requests, synced(events));
    super::run(config, requests, events, points, acl, hints, status).await
}

/// a node that answers SyncLog at once and passes the other events on
fn synced(events: mpsc::UnboundedSender<StoreEvent>) -> mpsc::UnboundedSender<StoreEvent> {
    let (store, mut said) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Some(event) = said.recv().await {
            let passed = match event {
                StoreEvent::SyncLog(done) => done.send(()).is_ok(),
                event => events.send(event).is_ok(),
            };
            if !passed {
                break;
            }
        }
    });
    store
}

/// `serve` with a queue of its own, beside the core of a test
#[allow(clippy::too_many_arguments)]
async fn life(
    config: Config,
    core: Core,
    requests: mpsc::UnboundedReceiver<StoreRequest>,
    events: mpsc::UnboundedSender<StoreEvent>,
    points: Arc<Failpoints>,
    acl: Arc<Acl>,
    hints: Arc<Hints>,
    status: Arc<Status>,
    timing: Timing,
) -> Result<End> {
    let (mut queue, events) = core.beside(&config, requests, events);
    super::serve(
        config, &mut queue, events, points, acl, hints, status, timing,
    )
    .await
}

/// one life of the node: its store worker, its log and its events
struct Node {
    send: mpsc::UnboundedSender<StoreRequest>,
    events: mpsc::UnboundedReceiver<StoreEvent>,
    worker: JoinHandle<Result<End>>,
    acl: Arc<Acl>,
    hints: Arc<Hints>,
    status: Arc<Status>,
}

impl Node {
    fn start(config: &Config) -> Node {
        Self::start_with_points(config, Arc::new(Failpoints::new(false)))
    }

    fn start_with_points(config: &Config, points: Arc<Failpoints>) -> Node {
        Self::start_at(config, points, log_of(0, []), TEST_TIMING)
    }

    /// a store whose log begins here, at a base file of an empty dataset
    fn start_from(config: &Config, start: Slot) -> Node {
        if start > 0 && !config.base_dir().exists() {
            files::TestFile::empty(start).publish(config);
        }
        let points = Arc::new(Failpoints::new(false));
        Self::start_at(config, points, log_of(start, []), TEST_TIMING)
    }

    /// beside a backend that will not answer
    fn start_silent(config: &Config) -> Node {
        let points = Arc::new(Failpoints::new(false));
        Self::start_at(config, points, log_of(0, []), SILENT)
    }

    fn start_at(config: &Config, points: Arc<Failpoints>, core: Core, timing: Timing) -> Node {
        let (send, recv) = mpsc::unbounded_channel();
        let (events, applied) = mpsc::unbounded_channel();
        let acl = Arc::new(Acl::open_at(&config.backend_addr));
        let hints = Arc::new(Hints::new(&config.backend_addr));
        let status = Arc::new(Status::new(config));
        let worker = tokio::spawn(life(
            config.clone(),
            core,
            recv,
            events,
            points,
            acl.clone(),
            hints.clone(),
            status.clone(),
            timing,
        ));
        Node {
            send,
            events: applied,
            worker,
            acl,
            hints,
            status,
        }
    }

    async fn event(&mut self) -> StoreEvent {
        next_event(&mut self.events).await
    }

    async fn recovered(&mut self) -> Vec<bool> {
        let mut changes = Vec::new();
        loop {
            match self.event().await {
                StoreEvent::BatchFallback(active) => changes.push(active),
                StoreEvent::Recovered => return changes,
                _ => panic!("unexpected event during recovery"),
            }
        }
    }

    async fn applied_with_recovery(&mut self, slots: Range<Slot>) -> Vec<bool> {
        let mut changes = Vec::new();
        for want in slots {
            loop {
                match self.event().await {
                    StoreEvent::Applied { slot, .. } => {
                        assert_eq!(slot, want);
                        break;
                    }
                    StoreEvent::BatchFallback(active) => changes.push(active),
                    StoreEvent::Recovering | StoreEvent::Recovered => {}
                    _ => panic!("unexpected event while applying slot {want}"),
                }
            }
        }
        changes
    }

    /// the sender that answers the store's request for a durable log
    async fn sync_request(&mut self) -> oneshot::Sender<()> {
        match self.events.recv().await {
            Some(StoreEvent::SyncLog(done)) => done,
            _ => panic!("the store did not ask for a sync"),
        }
    }

    /// the marker it resumes at
    async fn online(&mut self) -> Option<Slot> {
        match self.event().await {
            StoreEvent::Online { marker } => marker,
            _ => panic!("the store did not open its backend"),
        }
    }

    /// what the store says next about a load of the backend
    async fn loading(&mut self) -> bool {
        match self.event().await {
            StoreEvent::Loading(loading) => loading,
            _ => panic!("the store said nothing about a load"),
        }
    }

    /// delivers INCR b at the slots, at t_eff = slot
    fn deliver(&self, slots: std::ops::Range<Slot>) {
        let entries = slots.map(|s| increment(s, s, b"b")).collect();
        self.send.send(StoreRequest::Apply(entries)).unwrap();
    }

    async fn applied(&mut self, slots: std::ops::Range<Slot>) {
        for want in slots {
            match self.event().await {
                StoreEvent::Applied { slot, .. } => assert_eq!(slot, want),
                _ => panic!("slot {want} was not applied"),
            }
        }
    }

    /// these slots are applied, by an open that can have found them in the log or not
    async fn built(&mut self, slots: std::ops::Range<Slot>) {
        let (mut next, mut online) = (slots.start, false);
        while next < slots.end || !online {
            match self.event().await {
                StoreEvent::Applied { slot, .. } if slot == next => next += 1,
                StoreEvent::Online { .. } => online = true,
                _ => panic!("slot {next} was not applied"),
            }
        }
    }

    /// delivers the slots and waits until they are applied
    async fn apply(&mut self, slots: std::ops::Range<Slot>) {
        self.deliver(slots.clone());
        self.applied(slots).await;
    }

    /// the store has handled everything sent so far, reported nothing and answers LOADING
    async fn assert_waiting(&mut self) {
        assert_eq!(read_counts(&self.send).await.unwrap(), LOADING);
        assert_eq!(turn_reads(&self.send).await.unwrap_err(), LOADING);
        let (reply, watched) = oneshot::channel();
        let keys = vec![Bytes::from_static(b"b")];
        self.send
            .send(StoreRequest::Watch { db: 0, keys, reply })
            .unwrap();
        assert_eq!(watched.await.unwrap().unwrap_err(), LOADING);
        self.assert_no_fence().await;
        let target = Subscribers::new(0).add(0);
        let (reply, redirect) = oneshot::channel();
        self.send
            .send(StoreRequest::Redirect {
                target: target.clone(),
                reply,
            })
            .unwrap();
        assert_eq!(redirect.await.unwrap().err().unwrap(), LOADING);
        assert!(target.output.is_open());
        assert!(self.events.try_recv().is_err(), "an event while waiting");
    }

    /// a fence for a pinned connection: a new one when `open`, else one handed out before
    async fn fence(&self, open: bool) -> Result<Fence, Bytes> {
        let (reply, fence) = oneshot::channel();
        let open = open.then_some(crate::pinned::OpenPin {
            resp3: false,
            output: None,
        });
        self.send
            .send(StoreRequest::Fence {
                open,
                script: None,
                read_generation: 0,
                reply,
            })
            .unwrap();
        fence.await.unwrap()
    }

    async fn assert_no_fence(&self) {
        for open in [true, false] {
            assert_eq!(self.fence(open).await.err().unwrap(), LOADING, "{open}");
        }
        let (reply, fence) = oneshot::channel();
        self.send
            .send(StoreRequest::Fence {
                open: None,
                script: Some((Bytes::from_static(b"fixture"), Bytes::new())),
                read_generation: 0,
                reply,
            })
            .unwrap();
        assert_eq!(fence.await.unwrap().err().unwrap(), LOADING);
    }

    /// a client subscribes
    async fn pin(&self) -> Pin {
        self.fence(true).await.unwrap().pin.take().unwrap()
    }

    /// how the store ends. the node answers SyncLog until then
    async fn ended(self) -> Result<End> {
        let Node {
            mut events, worker, ..
        } = self;
        let node = async {
            while let Some(event) = events.recv().await {
                if let StoreEvent::SyncLog(done) = event {
                    let _ = done.send(());
                }
            }
            std::future::pending().await
        };
        tokio::select! {
            ended = worker => ended.unwrap(),
            () = node => unreachable!(),
        }
    }

    /// a crash: nothing more runs
    async fn crash(self) {
        self.worker.abort();
        assert!(self.worker.await.unwrap_err().is_cancelled());
    }

    /// breaks the read connection, so the store reopens its backend
    async fn reopen(&mut self, probe: &Probe) {
        probe.drop_read.store(true, Ordering::Relaxed);
        assert_eq!(read_counts(&self.send).await.unwrap(), LOADING);
        assert!(matches!(self.event().await, StoreEvent::Recovering));
    }
}

/// the next event; the node's answer to SyncLog is immediate here
async fn next_event(events: &mut mpsc::UnboundedReceiver<StoreEvent>) -> StoreEvent {
    let next = async {
        loop {
            match events.recv().await.expect("the store stopped") {
                StoreEvent::SyncLog(done) => done.send(()).unwrap(),
                event => return event,
            }
        }
    };
    timeout(WAIT, next).await.expect("the store says nothing")
}

/// what this thread logs
#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(line);
        Ok(line.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logs {
    fn capture(&self) -> tracing::subscriber::DefaultGuard {
        // tracing keeps for the whole process whether anybody wants a log call. with only one subscriber
        // it asks the thread that reaches the call first, and a thread without one says no for all. this
        // one is the second, for every thread. it lets through what a capture wants
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        let logs = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || logs.clone());
        tracing::subscriber::set_default(subscriber.finish())
    }

    fn lines(&self, with: &str) -> Vec<String> {
        let logs = self.0.lock().unwrap();
        let lines = std::str::from_utf8(&logs).unwrap().lines();
        lines.filter(|l| l.contains(with)).map(Into::into).collect()
    }
}

#[test]
fn a_capture_gets_a_line_that_another_thread_reached_first() {
    let logs = Logs::default();
    let _guard = logs.capture();
    let tell = || tracing::info!("told");
    std::thread::spawn(tell).join().unwrap();
    tell();
    assert_eq!(logs.lines("told").len(), 1);
}

fn record(run: usize, rebuild: bool) -> Record {
    Record {
        run_id: run_id(run),
        lineage: None,
        rebuild,
        needed_from: None,
    }
}

fn recorded(config: &Config) -> Option<String> {
    Record::load(&config.wal_dir)
        .unwrap()
        .map(|record| record.run_id)
}

/// A9: which backend an open resumes, flushes, adopts or leaves alone. every
/// row starts in process 1, and an open that does not wait ends with process 1 in the record
#[tokio::test]
async fn an_open_resumes_the_recorded_process_and_flushes_only_what_the_log_rebuilds() {
    enum Saved {
        Missing,
        Run(usize),
        /// of the process 1, with a build that did not end
        Begun,
        Text(&'static str),
        Unreadable,
    }
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Does {
        Resume,
        /// flushes whatever the log holds, after the node made the log durable
        Flush,
        /// flushes once the log holds the entry of slot 4, after the node made the log durable
        FlushWhenLogged,
        /// builds without FLUSHALL, after the node made the log durable
        Adopt,
        /// changes nothing whatever the log holds
        Foreign,
    }
    use {Does::*, Saved::*};
    const CLEAN: Option<&str> = Some("4 100");
    const PENDING: Option<&str> = Some("pending");
    for (name, marker, saved, rebuild, does) in [
        ("the process this node built", CLEAN, Run(1), false, Resume),
        (
            "a restarted backend or another address",
            CLEAN,
            Run(2),
            false,
            FlushWhenLogged,
        ),
        (
            "an older version or a lost data directory",
            CLEAN,
            Missing,
            false,
            FlushWhenLogged,
        ),
        (
            "a truncated record",
            CLEAN,
            Text("0000"),
            false,
            FlushWhenLogged,
        ),
        ("an empty record", CLEAN, Text(""), false, FlushWhenLogged),
        (
            "an unreadable record",
            CLEAN,
            Unreadable,
            false,
            FlushWhenLogged,
        ),
        (
            "recovery asks for a rebuild",
            CLEAN,
            Run(1),
            true,
            FlushWhenLogged,
        ),
        (
            "a build that did not end",
            CLEAN,
            Begun,
            false,
            FlushWhenLogged,
        ),
        ("a pending marker", PENDING, Run(1), false, Flush),
        ("a pending marker in a build", PENDING, Begun, false, Flush),
        (
            "a pending marker, rebuild asked for",
            PENDING,
            Run(1),
            true,
            Flush,
        ),
        (
            "a pending marker of another process",
            PENDING,
            Run(2),
            false,
            Foreign,
        ),
        (
            "the same, rebuild asked for",
            PENDING,
            Run(2),
            true,
            Foreign,
        ),
        (
            "a pending marker and no record",
            PENDING,
            Missing,
            false,
            Foreign,
        ),
        (
            "a pending marker, a truncated record",
            PENDING,
            Text("0000"),
            false,
            Foreign,
        ),
        ("a new empty backend", None, Missing, false, Adopt),
        (
            "a crash between the flush and the record",
            None,
            Run(2),
            false,
            Adopt,
        ),
        (
            "a crash between the record and the first entry",
            None,
            Run(1),
            false,
            Adopt,
        ),
        (
            "an unreadable record, empty",
            None,
            Unreadable,
            false,
            Adopt,
        ),
    ] {
        let probe = Arc::new(Probe::default());
        probe.run.store(1, Ordering::Relaxed);
        probe.finish_rebuild.notify_one();
        if let Some(marker) = marker {
            probe.set_marker(marker);
        }
        let (config, server) = start_probe(probe.clone()).await;
        let path = config.wal_dir.join("backend.run_id");
        match saved {
            Missing => std::fs::remove_dir(&config.wal_dir).unwrap(),
            Run(run) => identity::record(&config.wal_dir, &run_id(run)).unwrap(),
            Begun => record(1, true).write(&config.wal_dir).unwrap(),
            Text(text) => std::fs::write(&path, text).unwrap(),
            Unreadable => std::fs::write(&path, [0xff; 40]).unwrap(),
        }
        let before = recorded(&config);
        let inode = || std::fs::metadata(&path).map(|file| file.ino()).ok();
        let written = inode();

        // the node answers SyncLog late: nothing may be flushed before its answer
        let (events, mut requests) = mpsc::unbounded_channel();
        let flushed = probe.clone();
        let syncs = tokio::spawn(async move {
            let mut syncs = 0;
            while let Some(event) = requests.recv().await {
                let StoreEvent::SyncLog(done) = event else {
                    panic!("an open sends nothing but SyncLog");
                };
                tokio::time::sleep(Duration::from_millis(30)).await;
                assert_eq!(flushed.flushes(), 0, "flushed before the log was durable");
                syncs += 1;
                done.send(()).unwrap();
            }
            syncs
        });
        let acl = Acl::open();
        let open = async |log: &Core| {
            let events = log.answers(&config, events.clone());
            timeout(
                WAIT,
                Local::open(
                    &config,
                    &mut false,
                    rebuild,
                    None,
                    &acl,
                    None,
                    &events,
                    TIMING,
                    &Status::new(&config),
                ),
            )
            .await
            .unwrap_or_else(|_| panic!("{name}: flushed again"))
            .unwrap_or_else(|e| panic!("{name}: {e}"))
        };

        let assert_kept = |opened: &Local, log: &str| {
            let Local::Waiting(kept) = opened else {
                panic!("{name}: not kept, {log}");
            };
            assert_eq!(kept.marker, Some((4, 100)), "{name}");
            assert_eq!(probe.flushes(), 0, "{name}: {log}");
            assert_eq!(recorded(&config), before, "{name}: recorded, {log}");
            let acl_reads = probe.acl_log_reads.load(Ordering::Relaxed);
            assert_eq!(acl_reads, 0, "{name}: the ACL was restored, {log}");
            assert_eq!(*probe.state.lock().unwrap(), verified("4 100"), "{name}");
        };
        let log_with = |t_eff, last: Option<Delivery>| {
            log_of(
                0,
                (0..4).map(|slot| increment(slot, t_eff, b"b")).chain(last),
            )
        };

        // another item at slot 4 contradicts a marker there, whatever the reason to flush
        if marker == CLEAN {
            let noop = Delivery {
                value: Value::Noop,
                ..increment(4, 100, b"b")
            };
            for (before, other) in [
                (100, noop),
                (99, increment(4, 99, b"b")),
                (99, increment(4, 101, b"b")),
            ] {
                let log = log_with(before, Some(other));
                assert_kept(&open(&log).await, "contradicted");
            }
        }

        // slots 0 to 3 do not cover it
        let mut opened = open(&log_with(99, None)).await;
        if does == FlushWhenLogged {
            assert_kept(&opened, "not covered");
            opened = open(&log_with(99, Some(increment(4, 100, b"b")))).await;
        }
        if does == Foreign {
            assert!(matches!(opened, Local::Foreign(_)), "{name}");
            assert_eq!(probe.changes(), [""; 0], "{name}");
            assert_eq!(recorded(&config), before, "{name}");
            drop(events);
            assert_eq!(syncs.await.unwrap(), 0, "{name}: log syncs");
            server.abort();
            continue;
        }
        let Local::Online(backend) = opened else {
            panic!("{name}: still waiting");
        };
        let slot = backend.applier.marker().map(|(slot, _)| slot);
        assert_eq!(slot, (does == Resume).then_some(4), "{name}");
        let now = Record::load(&config.wal_dir).unwrap().unwrap();
        assert!(!now.rebuild, "{name}: the build ended");
        let flushes = usize::from(matches!(does, Flush | FlushWhenLogged));
        assert_eq!(probe.flushes(), flushes, "{name}");
        assert_eq!(recorded(&config), Some(run_id(1)), "{name}");
        // also a record that names this process: the open that wrote it can have failed to sync it
        let kept = does == Resume;
        assert_eq!(inode() == written, kept, "{name}: the record was replaced");
        drop(events);
        let want = usize::from(does != Resume);
        assert_eq!(syncs.await.unwrap(), want, "{name}: log syncs");
        server.abort();
    }
}

/// a log that begins at this slot, with these items. nothing below it was an entry
fn history_of(start: Slot, deliveries: impl IntoIterator<Item = Delivery>) -> History {
    let mut log = History::new(start, 0);
    for delivery in deliveries {
        log.push(delivery).unwrap();
    }
    log
}

/// db 16 of a backend with this marker
fn verified(marker: &'static str) -> HashMap<Bytes, Bytes> {
    let probe = Probe::default();
    probe.set_marker(marker);
    probe.state.into_inner().unwrap()
}

/// a verified backend without a record is neither read, written nor flushed while the log
/// ends below its marker, also across a restart of the node; the slot of the marker releases it.
/// a crash during the build, whose record is there before the flush, then replays from the log alone
#[tokio::test]
async fn a_waiting_backend_is_kept_until_the_log_covers_its_marker() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.run.store(1, Ordering::Relaxed);
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        for _ in 0..2 {
            let mut node = Node::start(&config);
            node.assert_waiting().await;
            node.deliver(0..2);
            node.deliver(2..4);
            node.assert_waiting().await;
            assert_eq!(probe.flushes(), 0);
            assert_eq!(recorded(&config), None);
            assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
            node.crash().await;
        }

        // the node stops before it answers SyncLog: no flush
        let mut node = Node::start(&config);
        node.deliver(0..5);
        let unanswered = node.sync_request().await;
        drop((unanswered, node.events));
        assert_eq!(node.worker.await.unwrap().unwrap(), End::NodeGone);
        assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));

        // the crash after the flush, before the end of the build
        let mut node = Node::start(&config);
        node.deliver(0..5);
        let done = node.sync_request().await;
        done.send(()).unwrap();
        probe.rebuild_started.notified().await;
        node.crash().await;
        probe.finish_rebuild.notify_one();
        while probe.flushes() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            Record::load(&config.wal_dir).unwrap(),
            Some(record(1, true))
        );

        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        assert_eq!(recorded(&config), Some(run_id(1)));
        node.apply(0..5).await;
        assert_eq!(*probe.counts.lock().unwrap(), [0, 5]);
        assert_eq!(probe.flushes(), 1);
        server.abort();
    })
    .await
    .unwrap();
}

/// after the wait the whole log is applied and reported once, then the node is online
#[tokio::test]
async fn a_covered_backend_is_flushed_and_the_log_replayed() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.run.store(1, Ordering::Relaxed);
        probe.set_marker("4 4");
        probe.finish_rebuild.notify_one();
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.deliver(0..3);
        node.assert_waiting().await;
        node.deliver(3..6);
        node.applied(0..6).await;
        assert_eq!(node.online().await, Some(5));
        assert_eq!(recorded(&config), Some(run_id(1)));
        assert_eq!(
            read_counts(&node.send).await.unwrap(),
            "*2\r\n$1\r\n0\r\n$1\r\n6\r\n"
        );
        node.apply(6..7).await;
        assert_eq!(*probe.counts.lock().unwrap(), [0, 7]);
        assert_eq!(probe.flushes(), 1);
        server.abort();
    })
    .await
    .unwrap();
}

/// another process answers at the address while the node waits. its own marker decides,
/// not the one read first
#[tokio::test]
async fn a_process_that_replaces_a_waiting_backend_is_inspected_again() {
    timeout(WAIT, async {
        // the slots that cover the first marker do not cover the second
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.deliver(0..3);
        node.assert_waiting().await;
        probe.replace(1, Some("7 7"));
        probe.checked().await;
        node.deliver(3..7);
        node.assert_waiting().await;
        assert_eq!(*probe.state.lock().unwrap(), verified("7 7"));
        assert_eq!(probe.flushes(), 0);
        probe.finish_rebuild.notify_one();
        node.deliver(7..8);
        node.applied(0..8).await;
        assert_eq!(node.online().await, Some(7));
        assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (8, 1));
        assert_eq!(recorded(&config), Some(run_id(1)));
        node.crash().await;

        // replaced once the node has made its log durable: the flush does not reach it
        probe.replace(8, Some("2 2"));
        let mut node = Node::start(&config);
        node.assert_waiting().await;
        node.deliver(0..3);
        let done = node.sync_request().await;
        probe.replace(9, Some("9 9"));
        probe.finish_rebuild.notify_one();
        done.send(()).unwrap();
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        node.assert_waiting().await;
        assert_eq!(*probe.state.lock().unwrap(), verified("9 9"));
        assert_eq!(probe.flushes(), 1);
        node.crash().await;
        // the permit of the flush that never came
        probe.finish_rebuild.notified().await;

        // a marker the log covers already, and an empty process: no new slot has to arrive
        for (run, marker, flushes) in [(11, Some("1 1"), 2), (13, None, 2)] {
            probe.replace(run - 1, Some("9 9"));
            let mut node = Node::start(&config);
            node.deliver(0..3);
            node.assert_waiting().await;
            probe.finish_rebuild.notify_one();
            probe.replace(run, marker);
            node.applied(0..3).await;
            assert_eq!(node.online().await, Some(2));
            assert_eq!(probe.counts.lock().unwrap()[1], 3);
            assert_eq!(probe.flushes(), flushes);
            assert_eq!(recorded(&config), Some(run_id(run)));
            node.crash().await;
        }
        server.abort();
    })
    .await
    .unwrap();
}

/// the items that can contradict a marker "4 4" at its slot: the log was cut and went on without the
/// entry
fn contradictions() -> [Delivery; 2] {
    let noop = Delivery {
        value: Value::Noop,
        ..increment(4, 4, b"b")
    };
    [noop, increment(4, 5, b"b")]
}

/// the slot of the marker arrives and holds something else. the backend is kept whatever
/// follows, with the record of this node (it had resumed there) and without, until it is
/// emptied in the same process
#[tokio::test]
async fn a_backend_that_the_log_contradicts_is_kept_until_it_is_emptied() {
    for own in [false, true] {
        for other in contradictions() {
            timeout(WAIT, async {
                let probe = Arc::new(Probe::default());
                probe.set_marker("4 4");
                let (config, server) = start_probe(probe.clone()).await;
                if own {
                    identity::record(&config.wal_dir, &run_id(0)).unwrap();
                }
                let before = recorded(&config);
                let logs = Logs::default();
                let _guard = logs.capture();
                let mut node = Node::start(&config);
                if own {
                    assert_eq!(node.online().await, Some(4));
                }
                node.deliver(0..4);
                if own {
                    node.applied(0..4).await;
                }
                let entries = 4 + u8::from(matches!(other.value, Value::Entry(_))) + 4;
                node.send.send(StoreRequest::Apply(vec![other])).unwrap();
                if own {
                    assert!(matches!(node.event().await, StoreEvent::Recovering));
                    assert!(matches!(node.event().await, StoreEvent::Waiting));
                }
                node.assert_waiting().await;
                let opens = probe.opens();
                node.deliver(5..7);
                node.deliver(7..9);
                node.assert_waiting().await;
                probe.checked().await;
                node.assert_waiting().await;
                assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
                assert_eq!(recorded(&config), before);
                assert_eq!((probe.flushes(), probe.opens()), (0, opens));
                let told = logs.lines("LOADING until an operator acts");
                assert_eq!(told.len(), 1, "{told:?}");
                assert!(told[0].contains(&config.backend_addr), "{told:?}");

                probe.empty();
                node.applied(if own { 4..9 } else { 0..9 }).await;
                assert_eq!(node.online().await, Some(8));
                assert_eq!(*probe.counts.lock().unwrap(), [0, usize::from(entries)]);
                assert_eq!(probe.flushes(), 0, "there was nothing to flush");
                assert_eq!(recorded(&config), Some(run_id(0)));
                node.apply(9..10).await;
                server.abort();
            })
            .await
            .unwrap();
        }
    }
}

/// during recovery a disagreement is no failed attempt and no reason to rebuild, in the process
/// this node built and in another one
#[tokio::test]
async fn a_running_node_keeps_a_backend_that_its_log_contradicts() {
    for run in [0, 1] {
        for other in contradictions() {
            timeout(WAIT, async {
                let probe = Arc::new(Probe::default());
                let (config, server) = start_probe(probe.clone()).await;
                let mut node = Node::start(&config);
                assert_eq!(node.online().await, None);
                node.apply(0..4).await;
                node.send.send(StoreRequest::Apply(vec![other])).unwrap();
                node.applied(4..5).await;

                probe.replace(run, Some("4 4"));
                node.deliver(5..6);
                assert!(matches!(node.event().await, StoreEvent::Recovering));
                assert!(matches!(node.event().await, StoreEvent::Waiting));
                node.deliver(6..7);
                node.assert_waiting().await;
                assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
                assert_eq!(probe.opens(), 2, "kept at the first attempt");

                // the rest of the failed batch is reported once the backend is empty
                probe.empty();
                node.applied(5..7).await;
                assert_eq!(node.online().await, Some(6));

                // the same after a lost read connection
                probe.replace(run, Some("4 4"));
                assert_eq!(read_counts(&node.send).await.unwrap(), LOADING);
                assert!(matches!(node.event().await, StoreEvent::Recovering));
                assert!(matches!(node.event().await, StoreEvent::Waiting));
                node.assert_waiting().await;
                assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
                assert_eq!((probe.flushes(), recorded(&config)), (0, Some(run_id(run))));
                server.abort();
            })
            .await
            .unwrap();
        }
    }
}

/// what a waiting node does when the marker changes in the same process. it opens the
/// backend, which cuts off any other applier, only where the open has something to do
#[tokio::test]
async fn a_waiting_node_follows_the_marker_of_its_backend() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.deliver(0..3);
        node.assert_waiting().await;

        // another applier writes there: its marker moves and is pending in between. the slots that
        // cover the first marker then release nothing
        for marker in ["9 9", "2 7", "6 6"] {
            probe.set_marker(marker);
            probe.checked().await;
            probe.set(&[MARKER_KEY, "pending"].map(Bytes::from));
            probe.checked().await;
        }
        probe.set_marker("6 6");
        probe.checked().await;
        node.deliver(3..6);
        node.assert_waiting().await;
        assert_eq!(*probe.state.lock().unwrap(), verified("6 6"));

        // its slot arrives while the other applier writes
        probe.set(&[MARKER_KEY, "pending"].map(Bytes::from));
        node.deliver(6..7);
        node.assert_waiting().await;
        assert_eq!((probe.flushes(), probe.opens()), (0, 1));

        // a marker that the log holds
        probe.finish_rebuild.notify_one();
        probe.set_marker("5 5");
        node.applied(0..7).await;
        assert_eq!(node.online().await, Some(6));
        assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (7, 1));
        server.abort();
    })
    .await
    .unwrap();
}

/// a marker that cannot be read is not a marker that is gone, however long it takes
#[tokio::test]
async fn a_read_error_is_not_an_empty_backend() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.deliver(0..3);
        node.assert_waiting().await;
        probe.loading.store(true, Ordering::Relaxed);
        for _ in 0..2 {
            probe.checked().await;
        }
        assert!(node.loading().await);
        node.assert_waiting().await;
        assert!(!node.worker.is_finished());
        assert_eq!((probe.flushes(), probe.opens()), (0, 1));

        // the backend answers again with its data, and is emptied later
        probe.loading.store(false, Ordering::Relaxed);
        probe.checked().await;
        assert!(!node.loading().await);
        node.assert_waiting().await;
        assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
        assert_eq!(probe.opens(), 1);
        probe.empty();
        node.applied(0..3).await;
        assert_eq!(node.online().await, Some(2));
        server.abort();
    })
    .await
    .unwrap();
}

/// C9: db 16 emptied before the other databases leaves data without a marker, and no record names the
/// process: they stay as they are, and nothing is opened, until the rest is gone too
#[tokio::test]
async fn a_waiting_backend_that_loses_only_its_marker_is_kept() {
    timeout(WAIT, async {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        *probe.counts.lock().unwrap() = [0, 5];
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.deliver(0..3);
        node.assert_waiting().await;
        probe.changes();
        probe.state.lock().unwrap().clear();
        while logs.lines("foreign_data").is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let opens = probe.opens();
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        probe.checked().await;
        node.assert_waiting().await;
        assert_eq!(probe.changes(), [""; 0]);
        assert_eq!((probe.counts.lock().unwrap()[1], probe.opens()), (5, opens));

        probe.empty();
        node.applied(0..3).await;
        assert_eq!(node.online().await, Some(2));
        assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (3, 0));
        server.abort();
    })
    .await
    .unwrap();
}

/// the log line: the marker, what the log holds in its place and what to do
#[test]
fn the_operator_learns_why_a_backend_is_kept() {
    let waits_for = |last: Option<Delivery>| {
        let items = (0..4).map(|slot| increment(slot, slot, b"b"));
        let why = last.as_ref().map_or(Why::NotReached, |_| Why::Contradicted);
        let sources = Sources {
            core: log_of(0, items.chain(last)).look(&[4]),
            bases: None,
            files: Vec::new(),
            checked: Vec::new(),
        };
        let marker = Some((4, 4));
        sources.waits_for(Kept { marker, why })
    };
    assert_eq!(
        waits_for(None),
        "LOADING until the log reaches its marker, slot 4"
    );
    for (other, held) in contradictions()
        .into_iter()
        .zip(["a noop", "an entry with t_eff 5"])
    {
        let line = waits_for(Some(other));
        assert!(
            line.contains("its marker is slot 4 with t_eff 4,"),
            "{line}"
        );
        assert!(line.contains(&format!("holds {held} there")), "{line}");
        assert!(line.contains("never restore the WAL of one node"), "{line}");
        assert!(line.contains("docs/decisions.md A9"), "{line}");
    }
}

/// the address stops answering while the node waits: the node waits on, however long it takes
#[tokio::test]
async fn a_waiting_node_outlives_its_backend() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.deliver(0..3);
        node.assert_waiting().await;
        // removes wal_dir too, the record creates it again
        server.abort();
        assert!(server.await.unwrap_err().is_cancelled());
        probe.replace(1, None);
        tokio::time::sleep(TEST_TIMING.waiting_check * 4).await;
        node.assert_waiting().await;
        assert!(!node.worker.is_finished());

        let server = serve_again(&config, &probe).await;
        node.applied(0..3).await;
        assert_eq!(node.online().await, Some(2));
        server.abort();
        std::fs::remove_dir_all(&config.wal_dir).unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_waiting_node_outlives_a_backend_still_loading_after_the_open_deadline() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start_silent(&config);
        node.assert_waiting().await;

        probe.loading.store(true, Ordering::Relaxed);
        node.deliver(0..5);
        tokio::time::sleep(SILENT.step_timeout + SILENT.waiting_check).await;
        assert!(node.loading().await);
        node.assert_waiting().await;
        assert_eq!((probe.opens(), probe.flushes()), (1, 0));

        probe.loading.store(false, Ordering::Relaxed);
        probe.finish_rebuild.notify_one();
        assert!(!node.loading().await);
        node.applied(0..5).await;
        assert_eq!(node.online().await, Some(4));
        assert_eq!(probe.flushes(), 1);
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

/// the address of a backend that went away answers again
async fn serve_again(config: &Config, probe: &Arc<Probe>) -> JoinHandle<()> {
    let listener = TcpListener::bind(&config.backend_addr).await.unwrap();
    let probe = probe.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, probe.clone()));
        }
    })
}

/// the process at the address ends, and nothing answers there
async fn go_away(server: JoinHandle<()>, probe: &Probe) {
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
    probe.ended.send_replace(());
}

/// A9: the backend is away when the slot of its marker arrives, and once more when the
/// node is about to flush it. neither stops the node, and the outage is logged once, until an open
/// succeeds
#[tokio::test]
async fn the_log_can_reach_the_marker_while_the_backend_is_away() {
    timeout(WAIT, async {
        let logs = Logs::default();
        let _guard = logs.capture();
        let told = || ["no answer from the backend", "answers again"].map(|l| logs.lines(l).len());
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.deliver(0..3);
        node.assert_waiting().await;

        go_away(server, &probe).await;
        node.deliver(3..5);
        while told() == [0, 0] {
            sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(TEST_TIMING.waiting_check * 4).await;
        node.assert_waiting().await;
        assert_eq!(told(), [1, 0]);

        let server = serve_again(&config, &probe).await;
        let done = node.sync_request().await;
        go_away(server, &probe).await;
        done.send(()).unwrap();
        tokio::time::sleep(TEST_TIMING.waiting_check * 4).await;
        node.assert_waiting().await;
        assert_eq!(told(), [1, 0]);
        assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
        assert_eq!(probe.flushes(), 0);

        probe.finish_rebuild.notify_one();
        let server = serve_again(&config, &probe).await;
        node.applied(0..5).await;
        assert_eq!(node.online().await, Some(4));
        assert_eq!(told(), [1, 1]);
        assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (5, 1));
        server.abort();
        std::fs::remove_dir_all(&config.wal_dir).unwrap();
    })
    .await
    .unwrap();
}

/// a backend that the node built and may not resume waits for the log like any other
#[tokio::test]
async fn an_unreadable_acl_log_beside_a_verified_marker_waits_for_the_log() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe {
            bad_acl_log: AtomicBool::new(true),
            ..Default::default()
        });
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        identity::record(&config.wal_dir, &run_id(0)).unwrap();
        let mut node = Node::start(&config);
        node.deliver(0..4);
        node.assert_waiting().await;
        assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
        probe.finish_rebuild.notify_one();
        node.deliver(4..5);
        node.applied(0..5).await;
        assert_eq!(node.online().await, Some(4));
        assert_eq!(probe.flushes(), 1);
        server.abort();
    })
    .await
    .unwrap();
}

/// while the node runs: the process that answers after a lost connection holds a marker
/// above the log. the slots of the failed batch are reported after the wait, once
#[tokio::test]
async fn a_running_node_waits_for_a_backend_ahead_of_its_log() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        node.apply(0..2).await;

        probe.replace(1, Some("4 4"));
        node.deliver(2..3);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        node.assert_waiting().await;
        assert_eq!(*probe.state.lock().unwrap(), verified("4 4"));
        assert_eq!(probe.flushes(), 0);

        probe.finish_rebuild.notify_one();
        node.deliver(3..5);
        node.applied(2..5).await;
        assert_eq!(node.online().await, Some(4));
        assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (5, 1));

        // the same after a lost read connection
        probe.replace(2, Some("5 5"));
        assert_eq!(read_counts(&node.send).await.unwrap(), LOADING);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        node.assert_waiting().await;
        assert_eq!(probe.flushes(), 1);
        server.abort();
    })
    .await
    .unwrap();
}

/// B2: the reads of a turn are repeated after a recovery, and refused when the recovery ends in a wait
/// for the log, so the waiter asks again and finds what was applied then
#[tokio::test]
async fn the_reads_of_a_turn_survive_a_recovery_and_a_wait() {
    timeout(WAIT, async {
        let counts = |b: u8| Ok(vec![Bytes::from(format!("*2\r\n$1\r\n0\r\n$1\r\n{b}\r\n"))]);
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        node.apply(0..2).await;
        probe.drop_read.store(true, Ordering::Relaxed);
        assert_eq!(turn_reads(&node.send).await, counts(2));
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        assert!(matches!(node.event().await, StoreEvent::Recovered));

        probe.replace(1, Some("4 4"));
        assert_eq!(turn_reads(&node.send).await.unwrap_err(), LOADING);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        node.assert_waiting().await;
        probe.finish_rebuild.notify_one();
        node.deliver(2..5);
        node.applied(2..5).await;
        assert_eq!(node.online().await, Some(4));
        assert_eq!(turn_reads(&node.send).await, counts(5));
        server.abort();
    })
    .await
    .unwrap();
}

/// a rebuild interrupted by a crash of the node resumes at its verified prefix in the same
/// process, and starts over in a later one
#[tokio::test]
async fn an_interrupted_rebuild_resumes_only_in_its_own_process() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let counts = || probe.counts.lock().unwrap()[1];
        let flushes = || probe.flushes.load(Ordering::Relaxed);
        // three writes over two batches so recovery can stop after it publishes its first batch.
        let next = MAX_BATCH_DELIVERIES as Slot;
        let end = next + 2;
        let deliver = |node: &Node| {
            let mut entries = vec![increment(0, 0, b"b")];
            entries.extend((1..next).map(|slot| Delivery {
                slot,
                value: Value::Noop,
                reply_resp3: None,
                boundary: None,
                registration: None,
            }));
            entries.extend((next..end).map(|slot| increment(slot, slot, b"b")));
            node.send.send(StoreRequest::Apply(entries)).unwrap();
        };

        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        deliver(&node);
        node.applied(0..end).await;
        node.crash().await;
        assert_eq!((counts(), flushes()), (3, 0));

        // the backend comes back with its data: the record names it before the flush, and says so
        probe.run.store(1, Ordering::Relaxed);
        probe.stall.store(1, Ordering::Relaxed);
        let mut node = Node::start(&config);
        deliver(&node);
        let done = node.sync_request().await;
        done.send(()).unwrap();
        probe.rebuild_started.notified().await;
        let now = || Record::load(&config.wal_dir).unwrap().unwrap();
        assert_eq!(now(), record(1, true), "not recorded before the flush");
        probe.finish_rebuild.notify_one();
        let pause = || tokio::time::sleep(Duration::from_millis(5));
        while now().rebuild {
            pause().await;
        }
        assert_eq!(now(), record(1, false));
        assert_eq!((counts(), flushes()), (0, 1), "recorded after an entry");
        probe.stall.store(2, Ordering::Relaxed);
        while counts() == 0 || probe.state.lock().unwrap().len() < 2 {
            pause().await;
        }
        node.crash().await;
        assert_eq!((counts(), flushes()), (1, 1));
        // the batch that waits is lost with its connection
        probe.ended.send_replace(());
        probe.stall.store(0, Ordering::Relaxed);

        let mut node = Node::start(&config);
        assert_eq!(node.online().await, Some(0));
        deliver(&node);
        node.applied(0..end).await;
        node.crash().await;
        assert_eq!((counts(), flushes()), (3, 1), "slot 0 is not applied twice");

        probe.run.store(2, Ordering::Relaxed);
        probe.finish_rebuild.notify_one();
        let mut node = Node::start(&config);
        deliver(&node);
        node.built(0..end).await;
        assert_eq!((counts(), flushes()), (3, 2));
        server.abort();
    })
    .await
    .unwrap();
}

/// the same rule while the node runs. the rebuild is no failed attempt: after the one failed open
/// that MAX_FAILURES still allows, a counted rebuild would stop the node
#[tokio::test]
async fn recovery_rebuilds_a_restarted_backend_once() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let flushes = || probe.flushes.load(Ordering::Relaxed);
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        node.apply(0..2).await;

        // a lost connection to the same process
        node.reopen(&probe).await;
        assert!(matches!(node.event().await, StoreEvent::Recovered));
        assert_eq!(flushes(), 0);

        probe.run.store(1, Ordering::Relaxed);
        probe.refuse_info.store(true, Ordering::Relaxed);
        probe.finish_rebuild.notify_one();
        node.reopen(&probe).await;
        assert!(matches!(node.event().await, StoreEvent::Recovered));
        assert!(!probe.refuse_info.load(Ordering::Relaxed), "no failed open");
        assert_eq!(
            *probe.counts.lock().unwrap(),
            [0, 2],
            "replayed from slot 0"
        );
        assert_eq!(flushes(), 1);
        assert_eq!(recorded(&config), Some(run_id(1)));

        node.reopen(&probe).await;
        assert!(matches!(node.event().await, StoreEvent::Recovered));
        assert_eq!(flushes(), 1, "the rebuilt process is resumed");
        server.abort();
    })
    .await
    .unwrap();
}

/// without a record no entry is applied: the node does not start, and recovery gives up
#[tokio::test]
async fn an_unwritable_record_stops_the_node() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        // a directory at the path of its replacement makes that fail, and one at its own path a read
        let path = config.wal_dir.join("backend.run_id");
        let temp = config.wal_dir.join("backend.run_id.tmp");
        for (path, failed) in [(&temp, "record"), (&path, "read")] {
            std::fs::create_dir(path).unwrap();
            let error = Node::start(&config).ended().await.unwrap_err();
            let error = format!("{error:#}");
            assert!(
                error.contains(&format!("{failed} backend identity")),
                "{error}"
            );
            std::fs::remove_dir(path).unwrap();
        }
        assert_eq!(probe.changes(), [""; 0]);

        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        node.apply(0..2).await;
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&temp).unwrap();
        probe.run.store(1, Ordering::Relaxed);
        probe.changes();
        node.reopen(&probe).await;
        let done = node.sync_request().await;
        done.send(()).unwrap();
        let error = node.ended().await.unwrap_err();
        assert!(format!("{error:#}").contains("record backend identity"));
        assert_eq!(probe.changes(), [""; 0], "without a record");
        assert_eq!(*probe.counts.lock().unwrap(), [0, 2]);
        assert_eq!(
            (probe.has_marker(), probe.flushes()),
            (Some("1 1".into()), 0)
        );
        server.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn blocking_reads_use_the_pin_only_in_the_judged_acl_generation() {
    let (config, server) = start_probe(Arc::new(Probe::default())).await;
    let mut node = Node::start(&config);
    node.online().await;
    let (fake, pin) = crate::pinned::tests::Fake::start(&node.acl.subscribers).await;
    let judged = node.acl.generation();
    for current in [true, false] {
        if !current {
            node.acl.changed();
        }
        let (reply, result) = oneshot::channel();
        let batch = ReadBatch {
            reads: vec![(
                false,
                ["XREAD", "STREAMS", "s", "0"].map(Bytes::from).to_vec(),
            )],
            pin: Some(pin.blocking_read(judged, None, None, Arc::default())),
            first_room: None,
            reply,
        };
        node.send
            .send(StoreRequest::Reads { db: 0, batch })
            .unwrap();
        let frames = timeout(WAIT, result).await.unwrap().unwrap().unwrap();
        assert_eq!(frames[0], b"*-1\r\n".as_slice());
        assert_eq!(fake.registration_count.load(Ordering::Relaxed), 1);
    }
    node.crash().await;
    server.abort();
}

#[tokio::test]
async fn the_arrival_probe_and_pinned_xread_precede_the_next_apply() {
    let probe = Arc::new(Probe::default());
    let (config, server) = start_probe(probe.clone()).await;
    let mut node = Node::start(&config);
    node.online().await;
    let pin = node.pin().await;
    let (reply, result) = oneshot::channel();
    let batch = ReadBatch {
        reads: vec![
            (false, ["XINFO", "STREAM", "s"].map(Bytes::from).to_vec()),
            (
                false,
                ["XREAD", "STREAMS", "s", "$"].map(Bytes::from).to_vec(),
            ),
        ],
        pin: Some(pin.blocking_read(node.acl.generation(), None, None, Arc::default())),
        first_room: None,
        reply,
    };
    probe.commands.lock().unwrap().clear();
    node.send
        .send(StoreRequest::Reads { db: 0, batch })
        .unwrap();
    node.deliver(0..1);
    assert_eq!(
        timeout(WAIT, result).await.unwrap().unwrap().unwrap().len(),
        2
    );
    node.applied(0..1).await;
    let commands = probe.commands.lock().unwrap().clone();
    let position = |cmd| commands.iter().position(|seen| seen == cmd).unwrap();
    assert!(position("XINFO STREAM s") < position("XREAD STREAMS s $"));
    assert!(position("XREAD STREAMS s $") < position("INCR b"));
    node.crash().await;
    server.abort();
}

/// a backend restarted behind the node's back is found by the pinned connection itself,
/// before a subscriber reads from it. the recovery takes back every connection that was handed out:
/// the pinned ones and that of the background reap (B8), whichever of the two found the cause
#[tokio::test]
async fn a_pinned_connection_opens_only_on_the_verified_backend() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let (send, recv) = mpsc::unbounded_channel();
        let (events, mut watch) = mpsc::unbounded_channel();
        let worker = tokio::spawn(run(
            config.clone(),
            recv,
            events,
            Arc::new(Failpoints::new(false)),
            Arc::new(Acl::open()),
        ));
        assert!(matches!(
            watch.recv().await,
            Some(StoreEvent::Online { .. })
        ));
        let open = || {
            let (reply, fence) = oneshot::channel();
            let open = Some(crate::pinned::OpenPin {
                resp3: false,
                output: None,
            });
            send.send(StoreRequest::Fence {
                open,
                script: None,
                reply,
                read_generation: 0,
            })
            .unwrap();
            fence
        };
        // opening the connection spends the one bound of the store turn
        probe.slow_ms.store(200, Ordering::Relaxed);
        probe.commands.lock().unwrap().clear();
        let slow = async {
            let asked = |words: &String| words == "INFO server";
            while !probe.commands.lock().unwrap().iter().any(asked) {
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_millis(201)).await;
        };
        let (fence, ()) = without_timers(async { tokio::join!(open(), slow) }).await;
        let mut fence = fence.unwrap().ok().unwrap();
        let left = fence.deadline.duration_since(Instant::now());
        assert!(left <= PIN_TIMEOUT - Duration::from_millis(200), "{left:?}");
        probe.slow_ms.store(0, Ordering::Relaxed);
        let pin = fence.pin.take().unwrap();
        drop(fence);
        let scan = lease(&send, &config).await.unwrap();

        probe.run.store(1, Ordering::Relaxed);
        assert_eq!(open().await.unwrap().err().unwrap(), LOADING);
        assert!(matches!(watch.recv().await, Some(StoreEvent::Recovering)));
        pin.subscription().output.closed().await;
        assert!(matches!(watch.recv().await, Some(StoreEvent::Recovered)));
        assert!(scan.read(FlaggedReader::expiring_dbs).await.is_err());
        let pin = open().await.unwrap().ok().unwrap().pin.take().unwrap();
        assert!(!pin.subscription().output.is_closed());

        probe.refused.store(true, Ordering::Relaxed);
        send.send(StoreRequest::Apply(vec![increment(0, 100, b"a")]))
            .unwrap();
        assert!(matches!(
            watch.recv().await,
            Some(StoreEvent::Applied { slot: 0, .. })
        ));
        // a backend that is empty behind its connections
        probe.empty();
        probe.finish_rebuild.notify_one();
        assert!(lease(&send, &config).await.is_err());
        assert!(matches!(watch.recv().await, Some(StoreEvent::Recovering)));
        pin.subscription().output.closed().await;
        assert!(matches!(watch.recv().await, Some(StoreEvent::Recovered)));
        drop(send);
        worker.await.unwrap().unwrap();
        server.abort();
    })
    .await
    .unwrap();
}

/// B4 on a kept backend (A9): a fence is refused before it takes one of the slots of the pinned
/// connections, while the store waits and while its backend is ahead of the log alike
#[tokio::test]
async fn a_backend_that_is_not_ready_costs_no_pin_slot() {
    let probe = Arc::new(Probe::default());
    probe.set_marker("4 4");
    let (config, server) = start_probe(probe).await;
    identity::record(&config.wal_dir, &run_id(0)).unwrap();
    let acl = Arc::new(Acl::open());
    let (events, _watch) = mpsc::unbounded_channel();
    let resumed = open_beside(&config, &log_of(0, []), false).await.unwrap();
    assert!(matches!(resumed, Local::Online(_)));
    let kept = Local::Waiting(Kept {
        marker: Some((4, 4)),
        why: Why::NotReached,
    });
    for backend in [resumed, kept] {
        let mut store = Store {
            noted: None,
            config: config.clone(),
            timing: TIMING,
            backend,
            log: History::new(0, 0),
            started: true,
            fresh: 0,
            given: Vec::new(),
            reported: 0,
            touches: TouchTable::default(),
            touches_at_start: TouchTable::default(),
            events: events.clone(),
            points: Arc::new(Failpoints::new(false)),
            pins: tokio::sync::watch::Sender::new(0),
            // a fence that asks for a slot is refused with another error
            pin_slots: Arc::new(Semaphore::new(0)),
            acl: acl.clone(),
            scanner: None,
            hints: Arc::new(Hints::new(&config.backend_addr)),
            heard: Heard::Answer,
            recovery: None,
            batching: Batching::default(),
            status: Arc::new(Status::new(&config)),
            taking: None,
            take_turn: Arc::new(Semaphore::new(1)),
            schedule: Schedule::default(),
            install: None,
            sessions_ended: false,
        };
        let open = crate::pinned::OpenPin {
            resp3: false,
            output: None,
        };
        for open in [Some(open), None] {
            let (reply, fence) = oneshot::channel();
            let refused = timeout(WAIT, store.fence(open, None, 0, reply)).await;
            refused.unwrap().unwrap();
            assert_eq!(fence.await.unwrap().err().unwrap(), LOADING);
        }
    }
    server.abort();
}

/// B4 and A9: whatever a running node finds in place of its backend, its subscribers are gone
/// before it replays anything there, and a client can subscribe again once the node is ready: a
/// backend it has to keep, which is then emptied, one it flushes and one it adopts empty
#[tokio::test]
async fn no_subscriber_outlives_a_change_of_the_backend() {
    for (marker, kept) in [(Some("4 9"), true), (Some("2 2"), false), (None, false)] {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            assert_eq!(node.online().await, None);
            node.apply(0..3).await;
            let pin = node.pin().await;
            subscribe(&pin);
            let (_fake, other) = subscriber(&node.acl).await;

            // the replay stops before its first entry
            probe.stall.store(1, Ordering::Relaxed);
            probe.finish_rebuild.notify_one();
            probe.replace(1, marker);
            node.deliver(3..4);
            assert!(matches!(node.event().await, StoreEvent::Recovering));
            for pin in [&pin, &other] {
                assert!(pin.subscription().output.is_closed(), "{marker:?}");
            }
            assert!(node.acl.subscribers.users().is_empty(), "{marker:?}");
            if kept {
                assert!(matches!(node.event().await, StoreEvent::Waiting));
                node.assert_waiting().await;
                assert_eq!(*probe.state.lock().unwrap(), verified("4 9"));
                probe.empty();
            }
            assert_eq!(*probe.counts.lock().unwrap(), [0, 0], "{marker:?}");

            probe.stall.store(0, Ordering::Relaxed);
            node.applied(3..4).await;
            if kept {
                assert_eq!(node.online().await, Some(3));
            } else {
                assert!(matches!(node.event().await, StoreEvent::Recovered));
            }
            let pin = node.pin().await;
            assert!(node.fence(false).await.is_ok());
            assert!(!pin.subscription().output.is_closed(), "{marker:?}");
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// B6: two processes are alive, and the address moves from the one that the node writes to. the other
/// one judges no password before the store has opened it, which a check brings about by itself. from
/// then on the first one judges none, although the connection to it lives
#[tokio::test]
async fn a_password_is_judged_by_the_process_of_the_applier() {
    for (asked_before, password) in [(false, "right-pw"), (false, "wrong"), (true, "right-pw")] {
        timeout(WAIT, async {
            let probes = [0, 1].map(|run| {
                let probe = Probe::default();
                probe.run.store(run, Ordering::Relaxed);
                Arc::new(probe)
            });
            let at = Arc::new(AtomicUsize::new(0));
            let (behind, now) = (probes.clone(), at.clone());
            let (config, server) =
                start_probes(move |_| behind[now.load(Ordering::Relaxed)].clone()).await;
            let mut node = Node::start(&config);
            assert_eq!(node.online().await, None);
            node.apply(0..2).await;
            let acl = node.acl.clone();
            let check = async || acl.check_password(b"vr:alice", password.as_bytes()).await;
            let judged = |run: usize| {
                let commands = probes[run].commands.lock().unwrap();
                commands.iter().filter(|c| c.starts_with("AUTH ")).count()
            };
            let right = password == "right-pw";
            if asked_before {
                assert_eq!(check().await.unwrap(), right);
            }

            at.store(1, Ordering::Relaxed);
            if asked_before {
                // the process of the applier still judges, on the connection that was kept
                assert_eq!(check().await.unwrap(), right);
                // an open waits three times for INFO server
                probes[1].slow_ms.store(50, Ordering::Relaxed);
                node.reopen(&probes[0]).await;
                assert!(check().await.is_err(), "the node recovers");
            } else {
                assert!(check().await.is_err());
                assert_eq!(judged(1), 0, "it did not get the password");
                assert!(matches!(node.event().await, StoreEvent::Recovering));
            }
            assert!(matches!(node.event().await, StoreEvent::Recovered));
            assert_eq!(recorded(&config), Some(run_id(1)));
            assert_eq!(check().await.unwrap(), right);
            assert_eq!((judged(0), judged(1)), (2 * usize::from(asked_before), 1));
            assert!(node.events.try_recv().is_err(), "it is opened once");
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// the log keeps the candidates of a SPOP for ever: they come from the process that the store verified,
/// not from one that took its place, nor while the node recovers or waits
#[tokio::test]
async fn candidates_come_from_the_verified_backend_only() {
    for (marker, kept) in [(Some("4 9"), true), (None, false)] {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            let hints = node.hints.clone();
            let member = async || member(&hints).await;
            assert_eq!(node.online().await, None);
            assert_eq!(member().await, [run_id(0)]);
            node.apply(0..3).await;

            probe.stall.store(1, Ordering::Relaxed);
            probe.replace(1, marker);
            assert!(member().await.is_empty(), "not verified");
            node.deliver(3..4);
            assert!(matches!(node.event().await, StoreEvent::Recovering));
            if kept {
                assert!(matches!(node.event().await, StoreEvent::Waiting));
                assert!(member().await.is_empty(), "the node waits");
                probe.empty();
            }
            assert!(member().await.is_empty(), "the replay has not begun");

            probe.stall.store(0, Ordering::Relaxed);
            node.applied(3..4).await;
            node.event().await;
            assert_eq!(member().await, [run_id(1)]);

            // a recovery that finds the same process. an open waits three times for INFO server
            probe.slow_ms.store(50, Ordering::Relaxed);
            node.reopen(&probe).await;
            assert!(member().await.is_empty(), "the node recovers");
            assert!(matches!(node.event().await, StoreEvent::Recovered));
            assert_eq!(member().await, [run_id(1)]);

            // and one that a refused entry began
            assert!(!probe.refused.load(Ordering::Relaxed));
            probe.finish_rebuild.notify_one();
            let refused = increment(4, 4, b"a");
            node.send.send(StoreRequest::Apply(vec![refused])).unwrap();
            assert!(matches!(node.event().await, StoreEvent::Recovering));
            assert!(member().await.is_empty(), "an entry was refused");
            node.applied_with_recovery(4..5).await;
            while member().await.is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(member().await, [run_id(1)]);
            server.abort();
        })
        .await
        .unwrap();
    }

    // a start that meets a load, and then a marker above its log
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.loading.store(true, Ordering::Relaxed);
        probe.replace(1, Some("4 4"));
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        let hints = node.hints.clone();
        assert!(node.loading().await);
        assert!(member(&hints).await.is_empty(), "the backend loads");
        probe.loading.store(false, Ordering::Relaxed);
        assert!(!node.loading().await);
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        assert!(member(&hints).await.is_empty(), "the node waits");
        probe.finish_rebuild.notify_one();
        node.deliver(0..5);
        node.applied(0..5).await;
        assert_eq!(node.online().await, Some(4));
        assert_eq!(member(&hints).await, [run_id(1)]);

        // a load that a running node meets
        probe.loading.store(true, Ordering::Relaxed);
        probe.replace(2, None);
        node.deliver(5..6);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        assert!(node.loading().await);
        assert!(member(&hints).await.is_empty(), "another process loads");
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        probe.loading.store(false, Ordering::Relaxed);
        assert!(!node.loading().await);
        node.applied(5..6).await;
        assert_eq!(node.online().await, Some(5));
        assert_eq!(member(&hints).await, [run_id(2)]);
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

/// what a SPOP of the set `s` would get now
async fn member(hints: &Hints) -> Vec<Bytes> {
    let draw = Draw {
        key: &Bytes::from_static(b"s"),
        needed: 1,
        spares: 3,
    };
    let take = |members: &mut Vec<_>, _, drawn: Drawn| *members = drawn.members;
    hints.draw(0, &[draw], take).await
}

/// a subscriber of channel c as the user u, whose task knows nothing of the store and its recovery
async fn subscriber(acl: &Acl) -> (Fake, Pin) {
    let (fake, pin) = Fake::start(&acl.subscribers).await;
    subscribe(&pin);
    (fake, pin)
}

fn subscribe(pin: &Pin) {
    pin.subscription().set_user(&Bytes::from_static(b"u"));
    pin.subscription()
        .record(&["SUBSCRIBE", "c"].map(Bytes::from));
}

fn acl_write<const N: usize>(slot: Slot, words: [&'static str; N]) -> Delivery {
    let mut write = increment(slot, slot, b"b");
    let Value::Entry(entry) = &mut write.value else {
        unreachable!()
    };
    entry.cmds = vec![words.map(Bytes::from).to_vec()];
    write
}

/// B6 and A9: an ACL write whose backend has to be kept asks it nothing about the subscribers, when
/// it finds the backend and while the node waits. the node only reads the marker there, so whoever
/// subscribes to the backend of another node through a wrong backend_addr stays connected
#[tokio::test]
async fn an_acl_write_leaves_a_kept_backend_alone() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        node.apply(0..3).await;
        let send = node.send.clone();
        let write = |slot| {
            let write = acl_write(slot, ["ACL", "SETROLE", "r", "&d*"]);
            send.send(StoreRequest::Apply(vec![write])).unwrap();
        };
        let commands = || std::mem::take(&mut *probe.commands.lock().unwrap());

        let _before = subscriber(&node.acl).await;
        probe.replace(1, Some("9 9"));
        commands();
        write(3);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        node.assert_waiting().await;
        // the open cuts off the applier it replaces, and nobody else
        let asked = commands();
        let killed: Vec<_> = asked.iter().filter(|c| c.contains("KILL")).collect();
        assert_eq!(killed, ["CLIENT KILL NAME valkeyraft-applier SKIPME YES"]);
        assert!(!asked.iter().any(|c| c.contains("GETUSER")), "{asked:?}");

        // the check follows another marker without an open
        let _meanwhile = subscriber(&node.acl).await;
        write(4);
        probe.set_marker("8 8");
        probe.checked().await;
        node.assert_waiting().await;
        let asked = BTreeSet::from_iter(commands());
        let marker = format!("MGET {MARKER_KEY} __vr:verified");
        assert_eq!(asked, BTreeSet::from([marker, "SELECT 16".to_string()]));

        probe.empty();
        node.applied(3..5).await;
        assert_eq!(node.online().await, Some(4));
        server.abort();
    })
    .await
    .unwrap();
}

/// a store worker on the probe, its requests and its events
async fn start_store(
    probe: &Arc<Probe>,
    acl: Arc<Acl>,
) -> (
    mpsc::UnboundedSender<StoreRequest>,
    mpsc::UnboundedReceiver<StoreEvent>,
) {
    let (config, _) = start_probe(probe.clone()).await;
    let (send, recv) = mpsc::unbounded_channel();
    let (events, mut watch) = mpsc::unbounded_channel();
    let points = Arc::new(Failpoints::new(false));
    let hints = Arc::new(Hints::new(&config.backend_addr));
    let status = Arc::new(Status::new(&config));
    tokio::spawn(life(
        config,
        log_of(0, []),
        recv,
        events,
        points,
        acl,
        hints,
        status,
        TEST_TIMING,
    ));
    assert!(matches!(
        next_event(&mut watch).await,
        StoreEvent::Online { .. }
    ));
    (send, watch)
}

/// a backend that takes too long to open a pinned connection refuses that client only.
/// nothing says that it is another backend, so the node does not recover
#[tokio::test]
async fn a_slow_open_refuses_one_client_without_a_recovery() {
    let probe = Arc::new(Probe::default());
    let (send, mut watch) = start_store(&probe, Arc::new(Acl::open())).await;
    let open = || {
        let (reply, fence) = oneshot::channel();
        let open = Some(crate::pinned::OpenPin {
            resp3: false,
            output: None,
        });
        send.send(StoreRequest::Fence {
            open,
            script: None,
            reply,
            read_generation: 0,
        })
        .unwrap();
        fence
    };
    probe.slow_ms.store(3_600_000, Ordering::Relaxed);
    tokio::time::pause();
    let refused = timeout(WAIT, open()).await.unwrap().unwrap();
    tokio::time::resume();
    assert_eq!(refused.err().unwrap(), LOADING);
    probe.slow_ms.store(0, Ordering::Relaxed);
    let fence = timeout(WAIT, open()).await.unwrap();
    assert!(fence.unwrap().is_ok());
    assert!(watch.try_recv().is_err(), "no recovery");
}

#[tokio::test]
async fn a_tracked_transaction_splits_a_batch_and_applies_after_registration_timeout() {
    let probe = Arc::new(Probe::default());
    probe.refused.store(true, Ordering::Relaxed);
    let acl = Arc::new(Acl::open());
    let (send, mut events) = start_store(&probe, acl.clone()).await;
    let (fake, pin) = Fake::start(&acl.subscribers).await;
    fake.mute.store(true, Ordering::Release);
    let mut middle = increment(1, 110, b"b");
    let Value::Entry(entry) = &mut middle.value else {
        unreachable!()
    };
    entry.kind = EntryKind::Txn;
    let registration = Arc::new(pin.registration(0, vec![Bytes::from_static(b"read-key")], false));
    middle.registration = Some(registration.clone());
    send.send(StoreRequest::Apply(vec![
        increment(0, 100, b"a"),
        middle,
        increment(2, 120, b"a"),
    ]))
    .unwrap();
    assert!(matches!(
        timeout(WAIT, events.recv()).await.unwrap(),
        Some(StoreEvent::Applied { slot: 0, .. })
    ));
    assert_eq!(*probe.counts.lock().unwrap(), [1, 0]);
    assert!(!registration.failed());

    tokio::time::pause();
    tokio::time::advance(PIN_TIMEOUT + Duration::from_millis(1)).await;
    tokio::time::resume();
    for expected in [1, 2] {
        let event = timeout(WAIT, events.recv()).await.unwrap();
        assert!(matches!(event, Some(StoreEvent::Applied { slot, .. }) if slot == expected));
    }
    assert!(registration.failed() && pin.subscription().output.is_closed());
    assert_eq!(*probe.counts.lock().unwrap(), [2, 1]);
}

#[tokio::test]
async fn each_tracked_exec_registration_phase_is_required() {
    for (script, attempts, exits) in [
        ([b"+invalid\r\n".as_slice(), b":1\r\n"], 1, true),
        ([b":1\r\n".as_slice(), b"+invalid\r\n"], 2, true),
        ([b":1\r\n".as_slice(), b":1\r\n"], 2, false),
    ] {
        let probe = Arc::new(Probe::default());
        probe.refused.store(true, Ordering::Relaxed);
        let acl = Arc::new(Acl::open());
        let (send, mut events) = start_store(&probe, acl.clone()).await;
        let (fake, pin) = Fake::start(&acl.subscribers).await;
        fake.registrations
            .lock()
            .unwrap()
            .extend(script.map(Bytes::from_static));
        let mut delivery = increment(0, 100, b"written-key");
        let Value::Entry(entry) = &mut delivery.value else {
            unreachable!()
        };
        entry.kind = EntryKind::Txn;
        let registration =
            Arc::new(pin.registration(0, vec![Bytes::from_static(b"read-key")], false));
        delivery.registration = Some(registration.clone());
        send.send(StoreRequest::Apply(vec![delivery])).unwrap();
        // a registration that waited for its limit would count as failed too
        let event = without_timers(events.recv()).await;
        assert!(matches!(event, Some(StoreEvent::Applied { slot: 0, .. })));
        assert_eq!(fake.registration_count.load(Ordering::Relaxed), attempts);
        assert_eq!(registration.failed(), exits);
        assert_eq!(pin.subscription().output.is_closed(), exits);
        assert_eq!(*probe.counts.lock().unwrap(), [1, 0]);
    }
}

/// the reads of a tracked EXEC are registered again after its apply. a recovery loses that turn with
/// the pin, so the client must not go on as if they were
#[tokio::test]
async fn a_recovery_fails_the_registration_of_the_entry_in_flight() {
    let probe = Arc::new(Probe::default());
    let acl = Arc::new(Acl::open());
    let (send, mut events) = start_store(&probe, acl.clone()).await;
    let (fake, pin) = Fake::start(&acl.subscribers).await;
    fake.registrations
        .lock()
        .unwrap()
        .push_back(Bytes::from_static(b":1\r\n"));
    let mut delivery = increment(0, 100, b"a");
    let Value::Entry(entry) = &mut delivery.value else {
        unreachable!()
    };
    entry.kind = EntryKind::Txn;
    let registration = Arc::new(pin.registration(0, vec![Bytes::from_static(b"read-key")], false));
    delivery.registration = Some(registration.clone());
    // the backend refuses the first attempt
    send.send(StoreRequest::Apply(vec![delivery])).unwrap();
    assert!(matches!(
        timeout(WAIT, events.recv()).await.unwrap(),
        Some(StoreEvent::Recovering)
    ));
    assert!(registration.failed());
    assert!(pin.subscription().output.is_closed());
    probe.finish_rebuild.notify_one();
    let event = timeout(WAIT, next_event(&mut events)).await.unwrap();
    assert!(matches!(
        event,
        StoreEvent::Applied {
            slot: 0,
            replies: None,
            ..
        }
    ));
    assert_eq!(fake.registration_count.load(Ordering::Relaxed), 1);
    assert_eq!(*probe.counts.lock().unwrap(), [1, 0]);
}

#[tokio::test]
async fn waiting_drops_an_inflight_registration() {
    let probe = Arc::new(Probe::default());
    let acl = Arc::new(Acl::open());
    let (send, mut events) = start_store(&probe, acl.clone()).await;
    probe.replace(1, Some("10 100"));
    probe.drop_read.store(true, Ordering::Relaxed);
    let refused = timeout(WAIT, read_counts(&send)).await.unwrap();
    assert_eq!(refused.unwrap(), LOADING);
    let mut event = async || next_event(&mut events).await;
    assert!(matches!(event().await, StoreEvent::Recovering));
    assert!(matches!(event().await, StoreEvent::Waiting));

    let (fake, pin) = Fake::start(&acl.subscribers).await;
    let registration = Arc::new(pin.registration(0, vec![Bytes::from_static(b"read-key")], false));
    let mut delivery = increment(0, 100, b"a");
    delivery.registration = Some(registration.clone());
    send.send(StoreRequest::Apply(vec![delivery])).unwrap();
    let refused = timeout(WAIT, read_counts(&send)).await.unwrap();
    assert_eq!(refused.unwrap(), LOADING);
    assert!(registration.failed());
    assert!(pin.subscription().output.is_closed());
    assert_eq!(fake.registration_count.load(Ordering::Relaxed), 0);
}

/// an entry with a mark takes part in its batch like any other, its mark in front of it. a
/// mark that reaches no connection closes the one it was meant for, so its client does not wait
#[tokio::test]
async fn marks_do_not_cut_a_batch() {
    let probe = Arc::new(Probe::default());
    probe.refused.store(true, Ordering::Relaxed);
    let acl = Arc::new(Acl::open());
    let (send, mut watch) = start_store(&probe, acl.clone()).await;
    let (_fake, pin) = Fake::start(&acl.subscribers).await;
    for (round, receivers) in [(0, 1), (1, 0)] {
        probe.receivers.store(receivers, Ordering::Relaxed);
        let batches = probe.completed_batches.load(Ordering::Relaxed);
        let mut batch: Vec<_> = (0..6)
            .map(|n| increment(6 * round + n, 100, b"a"))
            .collect();
        let boundaries: Vec<_> = (0..3).map(|_| pin.boundary().unwrap()).collect();
        // the client has the reply of the last one already
        assert!(!boundaries[2].placed());
        for (n, boundary) in boundaries.iter().enumerate() {
            batch[2 * n].boundary = Some(boundary.clone());
        }
        send.send(StoreRequest::Apply(batch)).unwrap();
        for n in 0..6 {
            let StoreEvent::Applied { slot, replies, .. } = next_event(&mut watch).await else {
                panic!("an applied entry");
            };
            assert_eq!(slot, 6 * round + n);
            let Some(AppliedReplies::Backend(replies)) = replies else {
                panic!("the replies of slot {slot}");
            };
            assert_eq!(replies, [format!(":{}\r\n", slot + 1)], "its own only");
        }
        assert_eq!(probe.completed_batches.load(Ordering::Relaxed), batches + 1);
        assert_eq!(probe.marks.load(Ordering::Relaxed) as u64, 2 * (round + 1));
        assert!(boundaries[0].placed() && boundaries[1].placed());
        assert_eq!(pin.subscription().output.is_closed(), receivers == 0);
    }
}

/// a recovery with an entry in flight closes the pinned connections before it applies the
/// entry again, then without the mark
#[tokio::test]
async fn a_recovery_sends_no_mark() {
    let probe = Arc::new(Probe::default());
    probe.receivers.store(1, Ordering::Relaxed);
    let acl = Arc::new(Acl::open());
    let (send, mut watch) = start_store(&probe, acl.clone()).await;
    let (_fake, pin) = Fake::start(&acl.subscribers).await;
    let boundary = pin.boundary().unwrap();
    let mut entry = increment(0, 100, b"a");
    let Value::Entry(value) = &mut entry.value else {
        unreachable!()
    };
    value.id.origin = 1;
    entry.boundary = Some(boundary.clone());
    // the first attempt is refused
    send.send(StoreRequest::Apply(vec![entry])).unwrap();
    let recovering = next_event(&mut watch).await;
    assert!(matches!(recovering, StoreEvent::Recovering));
    let during = acl.subscribers.monitor(None, &"synthetic-after-cut".into());
    probe.finish_rebuild.notify_one();
    assert!(matches!(
        next_event(&mut watch).await,
        StoreEvent::Applied { slot: 0, .. }
    ));
    assert_eq!(probe.marks.load(Ordering::Relaxed), 0);
    assert!(boundary.placed(), "the client waits for the connection");
    assert_eq!(during.output.queued(), 0, "a replay adds no monitored line");
}

/// decisions B4: clients that subscribe and leave again, over and over, open one connection between them
#[tokio::test]
async fn subscribers_that_come_and_go_use_one_connection() {
    let probe = Arc::new(Probe::default());
    let acl = Arc::new(Acl::open());
    let (send, _events) = start_store(&probe, acl.clone()).await;
    let before = probe.connections.load(Ordering::Relaxed);
    for _ in 0..50 {
        let (reply, fence) = oneshot::channel();
        let open = Some(crate::pinned::OpenPin {
            resp3: false,
            output: None,
        });
        send.send(StoreRequest::Fence {
            open,
            script: None,
            read_generation: 0,
            reply,
        })
        .unwrap();
        let kept = async {
            let mut fence = fence.await.unwrap().unwrap();
            fence
                .pin
                .take()
                .expect("a pinned connection")
                .leave(false)
                .await;
            while acl.subscribers.idle.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        timeout(WAIT, kept).await.expect("the connection is kept");
    }
    let opened = probe.connections.load(Ordering::Relaxed) - before;
    assert_eq!(opened, 1);
}

fn acl_entry(slot: Slot, call: &[&str]) -> Delivery {
    let mut entry = increment(slot, 100 + slot, b"a");
    let Value::Entry(value) = &mut entry.value else {
        unreachable!()
    };
    let call = ["ACL"].iter().chain(call);
    value.cmds = vec![call.map(|word| Bytes::from(word.to_string())).collect()];
    entry
}

/// a subscriber signed in as `user` that holds these channels
async fn holder(acl: &Acl, user: &str, channels: &[String]) -> (Fake, Pin) {
    let (fake, pin) = Fake::start(&acl.subscribers).await;
    pin.subscription().set_user(&user.to_string().into());
    let names = channels.iter().cloned().map(Bytes::from);
    let call: Vec<_> = [Bytes::from("SUBSCRIBE")]
        .into_iter()
        .chain(names)
        .collect();
    pin.subscription().record(&call);
    (fake, pin)
}

/// decisions B6: which ACL writes close a subscriber; the scenarios of docs/E2E.md compare it with valkey
#[tokio::test]
async fn an_acl_write_judges_the_subscribers_that_valkey_judges() {
    // `own` has the pattern c* itself, `held` has it from the role r
    for (user, channel, call, closes) in [
        ("own", "c", ["SETUSER", "vr:own", "+get"].as_slice(), false),
        ("own", "c", &["SETUSER", "vr:own", "&d*"], true),
        // subscribed as another user
        ("own", "x", &["SETUSER", "vr:own", "+get"], true),
        ("own", "x", &["SETUSER", "vr:own", "bad"], false),
        ("own", "x", &["SETUSER", "vr:other", "+get"], false),
        ("own", "x", &["SETROLE", "r", "+get"], false),
        ("own", "x", &["DELROLE", "r"], false),
        ("own", "c", &["DELUSER", "vr:own"], true),
        ("held", "x", &["SETUSER", "vr:held", "+get"], false),
        ("held", "c", &["SETROLE", "r", "+get"], false),
        ("held", "x", &["SETROLE", "r", "+get"], true),
        ("held", "x", &["SETROLE", "r", "bad"], false),
        ("held", "c", &["SETROLE", "r", "&d*"], true),
    ] {
        let probe = Arc::new(Probe::default());
        let acl = Arc::new(Acl::open());
        let (send, mut watch) = start_store(&probe, acl.clone()).await;
        let (_fake, pin) = holder(&acl, user, &[channel.into()]).await;
        let entries = vec![acl_entry(0, call), acl_entry(1, &["DELROLE", "none"])];
        send.send(StoreRequest::Apply(entries)).unwrap();
        for _ in 0..2 {
            let event = next_event(&mut watch).await;
            assert!(matches!(event, StoreEvent::Applied { .. }));
        }
        let closed = pin.subscription().output.is_closed();
        assert_eq!(closed, closes, "{user} on {channel}: {call:?}");
    }
}

/// decisions B6: a write that takes a role from its user judges the subscribers unless that role is known
/// to have had no channel pattern. a reply to GETROLE that cannot be read says nothing about it
#[tokio::test]
async fn a_lost_role_that_cannot_be_read_may_have_had_channels() {
    for (role, closes) in [("$-1\r\n", false), ("*1\r\n$1\r\n?\r\n", true)] {
        let probe = Arc::new(Probe {
            left_role: Some(role).into(),
            ..Default::default()
        });
        let acl = Arc::new(Acl::open());
        let (send, mut watch) = start_store(&probe, acl.clone()).await;
        let (_fake, pin) = holder(&acl, "held", &["c".into()]).await;
        let call = ["SETUSER", "vr:held", "resetroles"];
        let entries = vec![acl_entry(0, &call), acl_entry(1, &["DELROLE", "none"])];
        send.send(StoreRequest::Apply(entries)).unwrap();
        for _ in 0..2 {
            let event = next_event(&mut watch).await;
            assert!(matches!(event, StoreEvent::Applied { .. }));
        }
        let closed = pin.subscription().output.is_closed();
        assert_eq!(closed, closes, "{role:?}");
    }
}

/// decisions B6: a subscriber that signs in as another user changes its owner in a store turn. an ACL
/// write of that user which comes later judges it, and one that is being judged has no turn beside it,
/// so a sign-in that waits finds another ACL generation than the one it was checked under
#[tokio::test]
async fn a_sign_in_is_before_an_acl_write_or_after_it() {
    async fn turn(send: &mpsc::UnboundedSender<StoreRequest>) -> Fence {
        let (reply, fence) = oneshot::channel();
        let open = None;
        send.send(StoreRequest::Fence {
            open,
            script: None,
            read_generation: 0,
            reply,
        })
        .unwrap();
        timeout(WAIT, fence).await.unwrap().unwrap().unwrap()
    }
    let moment = Duration::from_millis(50);
    let write = || StoreRequest::Apply(vec![acl_entry(0, &["SETUSER", "vr:own", "+get"])]);
    let start = async || {
        let probe = Arc::new(Probe::default());
        let acl = Arc::new(Acl::open());
        let (send, events) = start_store(&probe, acl.clone()).await;
        let (fake, pin) = holder(&acl, "other", &["x".into()]).await;
        (probe, acl, send, events, fake, pin)
    };
    let closed = |pin: &Pin| pin.subscription().output.is_closed();

    let (_probe, acl, send, mut events, _fake, pin) = start().await;
    let checked = acl.generation();
    let first = turn(&send).await;
    send.send(write()).unwrap();
    sleep(moment).await;
    assert_eq!(acl.generation(), checked);
    pin.subscription().set_user(&"own".into());
    drop(first);
    let applied = next_event(&mut events).await;
    assert!(matches!(applied, StoreEvent::Applied { .. }));
    drop(turn(&send).await);
    assert!(closed(&pin), "the sign-in was first");

    let (probe, acl, send, _events, _fake, pin) = start().await;
    let (_judged, judged) = holder(&acl, "own", &["x".into()]).await;
    probe.hold.store(true, Ordering::Relaxed);
    let checked = acl.generation();
    send.send(write()).unwrap();
    let mut second = std::pin::pin!(turn(&send));
    for _ in ["before the write", "after it"] {
        let asked = probe.asked.notified();
        timeout(WAIT, asked).await.expect("the users are read");
        assert!(timeout(moment, &mut second).await.is_err());
        assert!(!closed(&judged));
        probe.answer.notify_one();
    }
    let _second = second.await;
    assert!(closed(&judged) && !closed(&pin));
    assert_ne!(acl.generation(), checked, "the write was first");
}

/// an ACL write costs what the users it concerns and their subscribers hold. the backend is asked about
/// no channel, no name of another user's client is looked at, and a write that concerns no
/// subscriber is applied with its batch
#[tokio::test]
async fn an_acl_write_costs_nothing_of_other_clients() {
    let probe = Arc::new(Probe::default());
    probe.refused.store(true, Ordering::Relaxed);
    let acl = Arc::new(Acl::open());
    let (send, mut watch) = start_store(&probe, acl.clone()).await;
    let names = |count: usize| (0..count).map(|n| format!("c{n}")).collect::<Vec<_>>();
    let mut others = Vec::new();
    for n in 0..20 {
        others.push(holder(&acl, &format!("own-{n}"), &names(5_000)).await);
    }
    let (_fake, kept) = holder(&acl, "own", &names(3)).await;
    let (_other, revoked) = holder(&acl, "own", &["x".into()]).await;
    let mut apply = async |entries: Vec<Delivery>| {
        let count = entries.len();
        probe.lookups.lock().unwrap().clear();
        let batches = probe.completed_batches.load(Ordering::Relaxed);
        send.send(StoreRequest::Apply(entries)).unwrap();
        for _ in 0..count {
            let event = next_event(&mut watch).await;
            assert!(matches!(event, StoreEvent::Applied { .. }));
        }
        // the store is past the revocation of the last entry
        timeout(WAIT, read_counts(&send)).await.unwrap().unwrap();
        let batches = probe.completed_batches.load(Ordering::Relaxed) - batches;
        (batches, probe.lookups.lock().unwrap().clone())
    };
    let around = |slot: Slot, call: &[&str]| {
        vec![
            increment(slot, 100 + slot, b"a"),
            acl_entry(slot + 1, call),
            increment(slot + 2, 102 + slot, b"a"),
        ]
    };
    let nobody = apply(around(0, &["SETUSER", "vr:other", "&d*"])).await;
    assert_eq!(nobody, (1, Vec::<String>::new()));
    probe.narrowed.store(false, Ordering::Relaxed);
    let own = apply(around(3, &["SETUSER", "vr:own", "+get"])).await;
    assert_eq!(
        own,
        (
            3,
            ["GETUSER", "GETUSER", "CLIENT KILL ID 1"]
                .map(String::from)
                .into()
        )
    );
    assert_eq!(acl.subscribers.judged.load(Ordering::Relaxed), 4, "names");
    assert!(revoked.subscription().output.is_closed());
    let open = |pin: &Pin| !pin.subscription().output.is_closed();
    assert!(open(&kept) && others.iter().all(|(_, pin)| open(pin)));
}

/// an ACL entry looks at every role once, however many subscribers hold it, in a few round
/// trips; then it closes those that lost a permission, on the backend too before it applies the next
/// entry
#[tokio::test]
async fn an_acl_entry_reads_each_role_once() {
    let probe = Arc::new(Probe::default());
    let acl = Arc::new(Acl::open());
    let (send, mut watch) = start_store(&probe, acl.clone()).await;
    let mut pins = Vec::new();
    for n in 0..40 {
        pins.push(holder(&acl, &format!("u{n}"), &["c".into()]).await);
    }
    let entry = acl_entry(0, &["SETROLE", "r", "&d*"]);
    send.send(StoreRequest::Apply(vec![entry])).unwrap();
    assert!(matches!(
        next_event(&mut watch).await,
        StoreEvent::Applied { .. }
    ));
    for (_, pin) in &pins {
        let closed = pin.subscription().output.closed();
        timeout(WAIT, closed).await.unwrap();
    }
    send.send(StoreRequest::Apply(vec![increment(1, 101, b"b")]))
        .unwrap();
    assert!(matches!(
        next_event(&mut watch).await,
        StoreEvent::Applied { slot: 1, .. }
    ));
    let lookups = probe.lookups.lock().unwrap();
    let count = |what: &str| lookups.iter().filter(|l| *l == what).count();
    assert_eq!(count("CLIENT KILL ID 1"), 40);
    assert_eq!(count("GETUSER"), 40);
    assert_eq!(count("GETROLE"), 1);
    let round_trips = probe.round_trips.load(Ordering::Relaxed);
    assert!(round_trips < 20, "{round_trips}");
}

#[tokio::test]
async fn monitor_revocation_precedes_the_applied_event() {
    let probe = Arc::new(Probe::default());
    let acl = Arc::new(Acl::open());
    let (send, mut watch) = start_store(&probe, acl.clone()).await;
    let revoked = acl.subscribers.monitor(None, &"viewer".into());
    let kept = acl.subscribers.monitor(None, &"observer".into());
    let mut entry = increment(0, 100, b"a");
    let Value::Entry(value) = &mut entry.value else {
        unreachable!()
    };
    value.cmds = vec![
        ["ACL", "SETUSER", "vr:viewer", "-monitor"]
            .map(Bytes::from)
            .into(),
    ];
    let gate = acl.subscribers.monitor_gate.read().await;
    send.send(StoreRequest::Apply(vec![entry])).unwrap();
    timeout(WAIT, async {
        while acl.subscribers.monitor_gate.try_read().is_ok() {
            assert!(
                watch.try_recv().is_err(),
                "applied before the permission fence"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(revoked.output.is_open());
    drop(gate);

    assert!(matches!(
        next_event(&mut watch).await,
        StoreEvent::Applied { .. }
    ));
    assert!(revoked.output.is_closed());
    assert!(!kept.output.is_closed());
}

#[tokio::test]
async fn monitor_observes_only_newly_applied_remote_commands() {
    let probe = Arc::new(Probe::default());
    let acl = Arc::new(Acl::open());
    let (send, mut watch) = start_store(&probe, acl.clone()).await;
    let monitor = acl.subscribers.monitor(None, &"viewer".into());
    let mut original = increment(0, 100, b"b");
    let Value::Entry(entry) = &mut original.value else {
        unreachable!()
    };
    entry.touches.push(valkeyraft_proto::Touch::Key {
        db: 0,
        key: Bytes::from_static(b"b"),
    });
    let delivery = |slot, origin, key, aborted| {
        let mut delivery = increment(slot, 100 + slot, key);
        let Value::Entry(entry) = &mut delivery.value else {
            unreachable!()
        };
        entry.id.origin = origin;
        if aborted {
            entry.kind = EntryKind::Txn;
            entry.watch.push(Watch {
                db: 0,
                key: Bytes::from_static(b"b"),
                from: 0,
                seen_ms: 100,
                deadline: -1,
            });
        }
        delivery
    };
    let (fake, pin) = Fake::start(&acl.subscribers).await;
    let registration = Arc::new(pin.registration(0, vec![Bytes::from_static(b"read-key")], false));
    let mut aborted = delivery(2, 1, b"aborted-remote", true);
    aborted.registration = Some(registration.clone());
    // the applier leaves this read out on a node without its receiver, and so does the monitor
    let mut later = delivery(4, 1, b"later", false);
    later.reply_resp3 = None;
    let Value::Entry(entry) = &mut later.value else {
        unreachable!()
    };
    entry.kind = EntryKind::Txn;
    entry
        .cmds
        .insert(0, ["GET", "skipped-read"].map(Bytes::from).to_vec());
    let mut remote = delivery(1, 1, b"remote", false);
    let Value::Entry(entry) = &mut remote.value else {
        unreachable!()
    };
    // the helpers that stand for a SPOP and an XADD in the log
    for line in ["SPOP s 2", "XADD x * f v"] {
        let argv: Vec<_> = line.split(' ').map(Bytes::from).collect();
        entry.cmds.extend(normalize(&argv, 101, 6, 0).unwrap().cmds);
    }
    entry.cmds[1].push(Bytes::from_static(b"fixture-member"));
    let entries = vec![
        original,
        remote,
        aborted,
        delivery(3, 0, b"aborted-local", true),
        later,
    ];
    send.send(StoreRequest::Apply(entries)).unwrap();
    for slot in 0..5 {
        let event = next_event(&mut watch).await;
        let StoreEvent::Applied {
            slot: applied,
            replies,
            ..
        } = event
        else {
            panic!("expected an applied event");
        };
        assert_eq!(applied, slot);
        assert_eq!(
            matches!(replies, Some(AppliedReplies::WatchAborted)),
            [2, 3].contains(&slot)
        );
    }
    assert!(!registration.failed());
    assert_eq!(
        fake.registration_count.load(Ordering::Relaxed),
        0,
        "WATCH aborted first"
    );
    for lines in [
        &[
            b" \"INCR\" \"remote\"\r\n".as_slice(),
            b" \"1\" \"s\" \"7\" \"2\" \"(redacted)\"\r\n",
            b" \"1\" \"x\" \"101\" \"1\" \"*\" \"f\" \"v\"\r\n",
        ][..],
        &[b" \"INCR\" \"later\"\r\n"],
    ] {
        let frame = timeout(WAIT, monitor.output.next()).await.unwrap();
        let Some(crate::pinned::Item::Monitor(batch, _)) = frame else {
            panic!("expected a MONITOR batch");
        };
        for (at, line) in lines.iter().enumerate() {
            let shown = batch.frame(at).unwrap();
            assert!(shown.ends_with(line), "{}", shown.escape_ascii());
        }
        assert!(batch.frame(lines.len()).is_none());
    }
    assert!(
        !probe
            .commands
            .lock()
            .unwrap()
            .iter()
            .any(|command| command == "GET skipped-read")
    );

    probe.drop_read.store(true, Ordering::Relaxed);
    let refused = timeout(WAIT, read_counts(&send)).await.unwrap();
    assert_eq!(refused.unwrap(), LOADING);
    let recovering = next_event(&mut watch).await;
    assert!(matches!(recovering, StoreEvent::Recovering));
    assert!(monitor.output.is_closed());
    let recovered = next_event(&mut watch).await;
    assert!(matches!(recovered, StoreEvent::Recovered));
    let new = acl.subscribers.monitor(None, &"viewer".into());
    send.send(StoreRequest::Apply(vec![delivery(5, 1, b"new", false)]))
        .unwrap();
    assert!(matches!(
        next_event(&mut watch).await,
        StoreEvent::Applied { slot: 5, .. }
    ));
    let frame = timeout(WAIT, new.output.next()).await.unwrap();
    assert!(matches!(
        frame,
        Some(crate::pinned::Item::Monitor(batch, _))
            if batch.frame(0).is_some_and(|frame| frame.ends_with(b" \"INCR\" \"new\"\r\n"))
    ));
}

/// once the store recovers, no subscription of the backend process it leaves counts as
/// open, even one whose task has not noticed. so no later ACL entry sends that connection's id to the
/// next process, where it can be anybody's
#[tokio::test]
async fn a_recovery_leaves_no_subscription_to_a_later_revocation() {
    let probe = Arc::new(Probe::default());
    let acl = Arc::new(Acl::open());
    let (send, mut watch) = start_store(&probe, acl.clone()).await;
    // the task of this one knows nothing of the store and its recovery
    let _subscriber = holder(&acl, "u", &["c".into()]).await;
    assert_eq!(acl.subscribers.users().len(), 1);
    probe.drop_read.store(true, Ordering::Relaxed);
    let refused = timeout(WAIT, read_counts(&send)).await.unwrap();
    assert_eq!(refused.unwrap(), LOADING);
    let recovering = next_event(&mut watch).await;
    assert!(matches!(recovering, StoreEvent::Recovering));
    assert!(acl.subscribers.users().is_empty());
    let nothing = std::collections::BTreeSet::new();
    let closed = acl.subscribers.revoke(&"u".into(), &nothing);
    assert!(closed.is_empty());
    let recovered = next_event(&mut watch).await;
    assert!(matches!(recovered, StoreEvent::Recovered));

    let entry = acl_entry(0, &["DELUSER", "vr:u"]);
    send.send(StoreRequest::Apply(vec![entry])).unwrap();
    assert!(matches!(
        next_event(&mut watch).await,
        StoreEvent::Applied { .. }
    ));
    let lookups = probe.lookups.lock().unwrap();
    assert!(lookups.is_empty(), "{lookups:?}");
}

async fn lease(
    send: &mpsc::UnboundedSender<StoreRequest>,
    config: &Config,
) -> Result<Arc<Lease>, oneshot::error::RecvError> {
    let reader = FlaggedReader::connect(&config.backend_addr).await.unwrap();
    let (reply, leased) = oneshot::channel();
    send.send(StoreRequest::Scanner { reader, reply }).unwrap();
    leased.await
}

/// B8: the background reap reads the backend only through a lease the store grants on a verified
/// backend. recovery closes the connection, with a scan step under way on it, before it reopens the
/// backend, and a backend that lost what the applier published (restarted empty, with no traffic
/// to notice it) is rebuilt instead of leased
#[tokio::test]
async fn the_scan_connection_is_leased_on_a_verified_backend_only() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        let first = lease(&node.send, &config).await.unwrap();

        // the backend withholds the reply of a scan step; recovery does not wait for it
        let leased = first.clone();
        let step =
            tokio::spawn(
                async move { leased.read(async |reader| reader.scan(0, 0, 1).await).await },
            );
        probe.scan_withheld.notified().await;
        node.reopen(&probe).await;
        assert!(matches!(node.event().await, StoreEvent::Recovered));
        probe.scan_closed.notified().await;
        // not for its STEP_TIMEOUT, which fails with another error
        let ended = step.await.unwrap().unwrap_err().to_string();
        assert_eq!(ended, "the backend is being reopened");
        let next = first.read(async |reader| reader.scan(0, 0, 1).await).await;
        assert!(next.is_err(), "a revoked connection is not used again");

        // the backend loses the marker of this entry on a connection that stays open
        assert!(lease(&node.send, &config).await.is_ok());
        node.apply(0..1).await;
        assert!(lease(&node.send, &config).await.is_ok());
        probe.empty();
        probe.commands.lock().unwrap().clear();
        // the refusal arrives after the recovery, for which the node has to sync its log
        let send = node.send.clone();
        let (leased, (first, last)) = tokio::join!(lease(&send, &config), async {
            (node.event().await, node.event().await)
        });
        assert!(leased.is_err());
        assert!(matches!(first, StoreEvent::Recovering));
        assert!(matches!(last, StoreEvent::Recovered));
        assert_eq!(*probe.counts.lock().unwrap(), [0, 1], "not replayed");
        // row 7: the one reading of an empty backend was answered, and then nothing is left for a FLUSHALL
        let asked = probe.commands.lock().unwrap().clone();
        let at = |word: &str| asked.iter().position(|command| command.starts_with(word));
        let empty = at("INFO persistence replication memory keyspace").unwrap();
        assert!(at("GET __vr:applied").unwrap() < empty && empty < at("FUNCTION FLUSH").unwrap());
        assert!(at("FUNCTION FLUSH") < at("SCRIPT FLUSH") && at("SCRIPT FLUSH") < at("REPLICAOF"));
        assert_eq!((at("FLUSHALL"), probe.flushes()), (None, 0));
        assert!(lease(&node.send, &config).await.is_ok());
        server.abort();
    })
    .await
    .unwrap();
}

/// a backend that shows an older marker than the applier published may hold entries above it, which
/// a resume would apply twice: recovery flushes it and replays from slot 0, if the log agrees with
/// the older marker. a marker that the log contradicts keeps the backend
#[tokio::test]
async fn a_backend_behind_its_published_marker_is_rebuilt() {
    for (shown, kept) in [("0 0", false), ("0 7", true)] {
        timeout(WAIT, async {
            let probe = Arc::new(Probe::default());
            probe.set_marker("0 0");
            probe.finish_rebuild.notify_one();
            let (config, server) = start_probe(probe.clone()).await;
            identity::record(&config.wal_dir, &run_id(0)).unwrap();
            let mut node = Node::start(&config);
            assert_eq!(node.online().await, Some(0));
            node.apply(0..2).await;
            assert_eq!(*probe.counts.lock().unwrap(), [0, 1], "slot 0 is covered");

            probe.set_marker(shown);
            // the refusal arrives after the recovery, for which the node has to sync its log
            let send = node.send.clone();
            let (leased, (first, last)) = tokio::join!(lease(&send, &config), async {
                (node.event().await, node.event().await)
            });
            assert!(leased.is_err());
            assert!(matches!(first, StoreEvent::Recovering));
            if kept {
                assert!(matches!(last, StoreEvent::Waiting));
                assert_eq!(*probe.state.lock().unwrap(), verified(shown));
                assert_eq!(probe.flushes(), 0);
            } else {
                assert!(matches!(last, StoreEvent::Recovered));
                assert_eq!(*probe.counts.lock().unwrap(), [0, 2], "applied twice");
                assert_eq!(probe.flushes(), 1);
            }
            server.abort();
        })
        .await
        .unwrap();
    }
}

/// at startup the marker can be ahead of the log this node has relearned: no lease, no pinned
/// connection (B4), no recovery
#[tokio::test]
async fn no_scan_connection_before_the_log_covers_the_marker() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("0 0");
        let (config, server) = start_probe(probe).await;
        identity::record(&config.wal_dir, &run_id(0)).unwrap();
        let mut node = Node::start(&config);
        assert!(lease(&node.send, &config).await.is_err());
        node.assert_no_fence().await;
        // no proof for a peer either: this node offers no base file yet (C11)
        let confirmed = |node: &Node| node.status.backend_confirmed.load(Ordering::Acquire);
        assert!(!confirmed(&node));
        node.deliver(0..1);
        assert!(lease(&node.send, &config).await.is_ok());
        assert!(confirmed(&node));
        assert!(node.fence(false).await.is_ok());
        assert!(!node.pin().await.subscription().output.is_closed());
        assert_eq!(node.online().await, Some(0));
        node.applied(0..1).await;
        assert!(node.events.try_recv().is_err(), "no recovery");
        server.abort();
    })
    .await
    .unwrap();
}

/// B8: a store that waits leases no scan connection, below the marker and after a
/// contradiction alike. a running node that starts to wait has revoked the lease it gave, and
/// leases again once the backend is emptied. a marker over databases without client keys, as a reap
/// leaves them, is not an emptied backend
#[tokio::test]
async fn a_waiting_store_leases_no_scan_connection() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        node.apply(0..3).await;
        let given = lease(&node.send, &config).await.unwrap();

        probe.replace(1, Some("4 9"));
        node.deliver(3..4);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        assert!(matches!(node.event().await, StoreEvent::Waiting));
        assert!(given.read(FlaggedReader::expiring_dbs).await.is_err());
        for slots in [4..5, 5..6] {
            assert!(lease(&node.send, &config).await.is_err());
            probe.checked().await;
            node.deliver(slots);
            node.assert_waiting().await;
        }
        assert!(lease(&node.send, &config).await.is_err());
        assert_eq!(*probe.state.lock().unwrap(), verified("4 9"));
        assert_eq!((probe.flushes(), probe.opens()), (0, 2));

        probe.empty();
        node.applied(3..6).await;
        assert_eq!(node.online().await, Some(5));
        assert!(lease(&node.send, &config).await.is_ok());
        server.abort();
    })
    .await
    .unwrap();
}

/// B1: a background reap touches nothing a WATCH certifies against, whatever it deletes; the
/// deadline rule (b) alone decides expiry, so the verdict does not depend on who reaped the key
#[test]
fn a_reap_entry_never_aborts_a_watch_by_itself() {
    let key = Bytes::from_static(b"w");
    let mut reap = increment(0, 200, b"w").value;
    let Value::Entry(entry) = &mut reap else {
        unreachable!()
    };
    entry.kind = EntryKind::Reap;
    entry.keys = vec![key.clone()];
    entry.cmds.clear();
    for (seen_ms, deadline, aborted) in [
        // reaped although the watcher saw it live
        (100, 150, true),
        // already expired when watched, reaped afterwards
        (160, 150, false),
        // persisted or absent when watched
        (100, -1, false),
        (100, -2, false),
    ] {
        let mut txn = increment(1, 200, b"other").value;
        let Value::Entry(candidate) = &mut txn else {
            unreachable!()
        };
        candidate.kind = EntryKind::Txn;
        candidate.watch = vec![Watch {
            db: 0,
            key: key.clone(),
            from: 0,
            seen_ms,
            deadline,
        }];
        let mut reaped = TouchTable::default();
        assert!(!reaped.certify(&reap, 0, 200));
        assert_eq!(
            reaped.certify(&txn, 1, 200),
            aborted,
            "{seen_ms} {deadline}"
        );
        let mut untouched = TouchTable::default();
        assert_eq!(untouched.certify(&txn, 1, 200), aborted, "without the reap");
    }
}

/// A9: a record that reached its name but not the disk does not count as made: no open
/// succeeds, so no entry is applied, until the directory is synced
#[tokio::test]
async fn an_open_after_a_record_that_was_not_made_durable_records_again() {
    let probe = Arc::new(Probe::default());
    probe.run.store(1, Ordering::Relaxed);
    let (config, server) = start_probe(probe).await;
    let core = log_of(0, []);
    let open = async || open_beside(&config, &core, false).await;
    let mode = |mode| {
        let mode = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(&config.wal_dir, mode).unwrap();
    };
    // files can be renamed in the directory, but it cannot be opened for its sync
    mode(0o300);
    for attempt in 1..=2 {
        assert!(open().await.is_err(), "open {attempt}");
        assert_eq!(recorded(&config), Some(run_id(1)), "open {attempt}");
    }
    mode(0o700);
    assert!(matches!(open().await, Ok(Local::Online(_))));
    server.abort();
}

/// a process that accepts connections and never answers does not hold up a
/// waiting store: it takes deliveries in, keeps the backend and finds the replacement
#[tokio::test]
async fn a_waiting_node_outlives_a_backend_that_stops_answering() {
    let test = async {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe::default());
        probe.run.store(1, Ordering::Relaxed);
        probe.set_marker("9 100");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start_silent(&config);
        node.assert_waiting().await;

        probe.silent.store(true, Ordering::Relaxed);
        probe.unanswered.notified().await;
        node.deliver(0..10);
        probe.unanswered.notified().await;
        assert!(
            !node.worker.is_finished(),
            "stopped while the backend was silent"
        );
        assert_eq!((probe.opens(), probe.flushes()), (1, 0), "not left alone");

        probe.silent.store(false, Ordering::Relaxed);
        probe.replace(2, None);
        node.applied(0..10).await;
        assert_eq!(node.online().await, Some(9));
        assert_eq!(probe.flushes(), 0);
        node.crash().await;
        server.abort();
    };
    timeout(WAIT, test).await.unwrap();
}

/// a node with everything but the sockets of its clients: the actor and the store with one status. the actor
/// syncs its log on its thread, so a test with one thread would hold up the backends too
struct Whole {
    clients: crate::api::Clients,
    acl: Arc<Acl>,
    status: Arc<Status>,
    tasks: JoinSet<()>,
}

impl Whole {
    fn start(config: &Config) -> Self {
        let (clients, requests) = crate::api::clients(8);
        let (to_store, store_requests) = mpsc::unbounded_channel();
        let (events, from_store) = mpsc::unbounded_channel();
        let points = Arc::new(Failpoints::new(false));
        let acl = Arc::new(Acl::open_at(&config.backend_addr));
        let status = Arc::new(Status::new(config));
        let store = super::run(
            config.clone(),
            store_requests,
            events,
            points.clone(),
            acl.clone(),
            Arc::new(Hints::new(&config.backend_addr)),
            status.clone(),
        );
        let config = config.clone();
        let node = node::run(
            config,
            requests,
            to_store,
            from_store,
            points,
            acl.clone(),
            status.clone(),
        );
        let mut tasks = JoinSet::new();
        tasks.spawn(async { store.await.expect("store") });
        tasks.spawn(async { node.await.expect("node") });
        Self {
            clients,
            acl,
            status,
            tasks,
        }
    }

    async fn stop(mut self) {
        self.tasks.shutdown().await;
    }

    /// the reason, and the age of the progress in /status, in /metrics and in /status again
    fn ages(&self) -> (String, [Option<f64>; 3]) {
        let age = || {
            let json: serde_json::Value = serde_json::from_str(&self.status.json()).unwrap();
            let age = json["backend"]["rebuild_progress_age_s"].as_f64();
            (json["reason"].as_str().unwrap_or("none").to_owned(), age)
        };
        let (_, before) = age();
        let scraped = crate::metrics::text(&self.status)
            .lines()
            .find_map(|line| line.strip_prefix("valkeyraft_rebuild_progress_age_seconds "))
            .map(|age| age.parse().unwrap());
        let (reason, after) = age();
        (reason, [before, scraped, after])
    }

    /// the actor or the store can go on between two of the three, so they are compared only when the first and the
    /// last agree about whether a replay runs. a short one can begin and end between these, but not each time
    fn shows(&self) -> (String, Option<f64>) {
        for _ in 0..5 {
            let (reason, [before, scraped, after]) = self.ages();
            if before.is_some() != after.is_some() || scraped.is_some() == after.is_some() {
                return (reason, after);
            }
        }
        panic!("the age in /metrics is another one: {}", self.status.json());
    }

    async fn until(&self, what: &str, holds: impl Fn(&Self) -> bool) {
        let wait = async {
            while !holds(self) {
                sleep(Duration::from_millis(5)).await;
            }
        };
        let waited = timeout(WAIT, wait).await;
        assert!(waited.is_ok(), "{what}: {}", self.status.json());
    }

    /// the age grows by the clock for as long as nothing is applied, beside one of these reasons
    async fn grows(&self, reasons: &[&str]) -> f64 {
        let ages = || {
            let (said, ages) = self.ages();
            assert!(reasons.contains(&&said[..]), "{said}");
            let ages = ages.map(|age| age.unwrap_or_else(|| panic!("no age beside {said}")));
            assert!(ages.is_sorted(), "{ages:?}");
            ages
        };
        let first = ages();
        let began = Instant::now();
        sleep(PAUSE).await;
        let passed = began.elapsed().as_secs_f64();
        let last = ages();
        assert!(last[0] >= first[2] + passed, "{first:?} {passed} {last:?}");
        last[2]
    }

    fn applied(&self) -> Option<Slot> {
        self.status.look().turn.applied
    }
}

const PAUSE: Duration = Duration::from_millis(100);

/// the configurations of a cluster of three and the backends that they name. each takes `permits` INCR
async fn three_nodes(lease_ms: u64, permits: usize) -> Vec<(Config, Arc<Probe>)> {
    let free = [(); 3].map(|()| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    let peers: Vec<_> = (0..)
        .zip(free.map(|listener| listener.local_addr().unwrap().to_string()))
        .map(|(id, addr)| Peer { id, addr })
        .collect();
    let mut nodes = Vec::new();
    for Peer { id, addr } in &peers {
        let probe = Arc::new(Probe {
            increments: Some(Semaphore::new(permits)),
            ..Probe::default()
        });
        let (mut config, _) = start_probe(probe.clone()).await;
        config.node_id = *id;
        config.peer_addr = addr.clone();
        config.peers = peers.iter().filter(|p| p.id != *id).cloned().collect();
        (config.suspect_ms, config.lease_ms) = (lease_ms, lease_ms);
        nodes.push((config, probe));
    }
    nodes
}

/// more than any test sends
const MANY: usize = 1000;

/// how many INCR have arrived. the one that arrives next waits
fn hold_increments(probe: &Probe) -> usize {
    probe.increments.as_ref().unwrap().forget_permits(MANY);
    increments(probe)
}

fn increments(probe: &Probe) -> usize {
    let commands = probe.commands.lock().unwrap();
    let increments = commands.iter().filter(|word| word.starts_with("INCR "));
    increments.count()
}

fn release_increments(probe: &Probe, count: usize) {
    probe.increments.as_ref().unwrap().add_permits(count);
}

/// a node starts with a log and an empty backend, which needs no flush, and the first apply gets no
/// answer. the age of the progress is there without a quorum, and stays when the lease ends in the pause
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replay_shows_its_age_with_a_quorum_and_without() {
    for quorum_first in [false, true] {
        let test = async {
            let nodes = three_nodes(1000, MANY).await;
            let start = |at: usize| Whole::start(&nodes[at].0);
            let life = [start(0), start(1), start(2)];
            for _ in 0..3 {
                write_through(&life[0].clients).await;
            }
            for (node, (config, _)) in life.into_iter().zip(&nodes) {
                node.stop().await;
                until_free(&config.wal_dir);
            }
            let (config, probe) = &nodes[0];
            probe.replace(1, None);
            let before = hold_increments(probe);
            let flushes = probe.flushes();

            let mut peers = Vec::new();
            if quorum_first {
                peers = vec![start(1), start(2)];
            }
            let node = Whole::start(config);
            if quorum_first {
                node.until("a quorum", |node| node.shows().0 == "catching_up")
                    .await;
            }
            // what the open does until then is progress
            node.until("the first apply", |_| increments(probe) > before)
                .await;
            node.until("a replay", |node| node.shows().1.is_some())
                .await;
            let before = node.shows().1.unwrap();
            let began = Instant::now();
            for peer in peers {
                peer.stop().await;
            }
            node.until("no quorum", |node| node.shows().0 == "no_quorum")
                .await;
            // it is one pause, and the loss of the quorum in it is no progress
            let passed = began.elapsed().as_secs_f64();
            assert!(node.grows(&["no_quorum"]).await >= before + passed);
            assert_eq!(node.applied(), None);
            assert_eq!(probe.flushes(), flushes);

            release_increments(probe, MANY);
            node.until("the end of the replay", |node| node.shows().1.is_none())
                .await;
            // the store says it before the actor hears of the last slot
            node.until("the last slot", |node| node.applied().is_some())
                .await;
            assert_eq!(node.shows().0, "no_quorum");
        };
        timeout(WAIT * 2, test).await.unwrap();
    }
}

/// a node goes on at a marker above its log, so it was told that every slot of the log is applied, and the backend
/// skipped them all. an empty process takes the place of that backend. the node waits for the marker no more, the
/// startup target stays, and the first answer comes when the backend holds each of those slots
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_process_gets_the_slots_that_a_backend_ahead_had_skipped() {
    let test = async {
        let nodes = three_nodes(60_000, MANY).await;
        let start = |at: usize| Whole::start(&nodes[at].0);
        let life = [start(0), start(1), start(2)];
        for _ in 0..3 {
            write_through(&life[0].clients).await;
        }
        for (node, (config, _)) in life.into_iter().zip(&nodes) {
            node.stop().await;
            until_free(&config.wal_dir);
        }
        let probe = &nodes[0].1;
        probe.set_marker("1000 1");
        let node = start(0);
        let _peers = [start(1), start(2)];
        let turn = || node.status.look().turn;
        node.until("the slots of the log", |_| {
            let shown = turn();
            (shown.ahead, shown.target) == (Some(1000), Some(1001)) && shown.applied.is_some()
        })
        .await;
        let sent = hold_increments(probe);
        assert_eq!(sent, 3, "it skips them");

        probe.replace(1, None);
        let checked = node.acl.check_password(b"vr:alice", b"right-pw").await;
        assert!(checked.is_err(), "the check finds the other process");
        let replay = async {
            node.until("the replay", |_| increments(probe) > sent).await;
            assert_eq!(*probe.counts.lock().unwrap(), [0, 0]);
            assert!(node.status.look().reason.is_some());
            let target = turn().target.unwrap();
            assert!((1..1000).contains(&target), "{target}");
            release_increments(probe, MANY);
            node.until("readiness", |node| node.status.look().reason.is_none())
                .await;
            assert!(node.applied().unwrap() >= target - 1);
        };
        let (first, ()) = tokio::join!(write_through(&node.clients), replay);
        assert_eq!(first, ":4\r\n");
        assert_eq!(probe.flushes(), 0);
    };
    timeout(WAIT * 2, test).await.unwrap();
}

/// a backend is lost under a node that was ready, and comes back empty. the age is there until the last slot
/// is applied that was delivered before the backend was back. a live write has none, before and after, and a
/// start over a backend that is level has none
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replay_under_a_ready_node_shows_its_age_to_its_last_slot() {
    let test = async {
        // a busy host must not end a lease
        let nodes = three_nodes(60_000, MANY).await;
        let life: Vec<_> = nodes
            .iter()
            .map(|(config, _)| Whole::start(config))
            .collect();
        let (node, other) = (&life[0], &life[1]);
        let probe = &nodes[0].1;
        node.until("ready", |node| node.shows().0 == "none").await;
        for _ in 0..3 {
            write_through(&other.clients).await;
        }
        let waits = |node: &Whole| node.status.look().turn.queue() > 0;
        let idle = |node: &Whole| !waits(node) && node.applied() >= other.applied();
        node.until("three writes", idle).await;

        // a live write that gets no answer
        let before = hold_increments(probe);
        write_through(&other.clients).await;
        node.until("a live write", |node| {
            waits(node) && increments(probe) > before
        })
        .await;
        for _ in 0..5 {
            assert_eq!(node.shows(), ("none".into(), None));
            sleep(PAUSE / 5).await;
        }

        // the replay of the four, and two that the others decide meanwhile
        let asked = increments(probe);
        probe.replace(1, None);
        node.until("a replay", |node| {
            node.shows().0 == "rebuilding" && increments(probe) > asked
        })
        .await;
        node.grows(&["rebuilding"]).await;
        let before = node.status.look().turn.cursor;
        for _ in 0..2 {
            write_through(&other.clients).await;
        }
        // one write moves the cursor over a whole round, so only the slots of its owner count
        node.until("two more writes", |node| {
            let cursor = node.status.look().turn.cursor;
            (before..cursor).filter(|slot| slot % 3 == 1).count() == 2
        })
        .await;
        release_increments(probe, 4);
        node.until("the backend", |node| node.status.look().turn.backend_online)
            .await;
        // the first one had arrived already
        for arrived in [5, 6] {
            node.until("the next slot", |_| increments(probe) == asked + arrived)
                .await;
            // the target of the sign-ins can lie below the slots that are left, and clients come in then
            node.grows(&["sign_in", "none"]).await;
            assert!(waits(node));
            release_increments(probe, 1);
        }
        node.until("the end of the replay", |node| node.shows().1.is_none())
            .await;
        node.until("ready", |node| node.shows().0 == "none" && idle(node))
            .await;

        write_through(&other.clients).await;
        node.until("a live write", waits).await;
        sleep(PAUSE).await;
        assert_eq!(node.shows(), ("none".into(), None));

        // every node starts again over the backend that holds its marker: nothing is applied, and no age stays
        release_increments(probe, MANY);
        node.until("the last write", idle).await;
        let (applied, asked, flushes) = (node.applied(), increments(probe), probe.flushes());
        for (node, (config, _)) in life.into_iter().zip(&nodes) {
            node.stop().await;
            until_free(&config.wal_dir);
        }
        let life = [0, 1, 2].map(|at| Whole::start(&nodes[at].0));
        life[0]
            .until("ready", |node| node.shows().0 == "none")
            .await;
        assert_eq!(life[0].shows(), ("none".into(), None));
        assert!(life[0].applied() >= applied);
        assert_eq!((increments(probe), probe.flushes()), (asked, flushes));
    };
    timeout(WAIT * 2, test).await.unwrap();
}

/// A9: a backend that answers the check and then goes silent while it is opened, at any
/// step of the open before the first change. the waiting node lets go of the connection and checks
/// again, which is no failed attempt, and opens the backend once it answers
#[tokio::test]
async fn a_waiting_node_gives_up_an_open_that_gets_no_answer() {
    const STEPS: [&str; 9] = [
        "HELLO",
        "CLIENT IMPORT-SOURCE",
        "CONFIG GET",
        "CLIENT SETNAME",
        "CLIENT KILL",
        "GET __vr:applied",
        "GET __vr:verified",
        "INFO persistence replication memory keyspace",
        "INFO server",
    ];
    let logs = Logs::default();
    let _guard = logs.capture();
    let mut steps = tokio::task::JoinSet::new();
    for step in STEPS {
        steps.spawn(timeout(WAIT, async move {
            let probe = Arc::new(Probe::default());
            probe.set_marker("2 2");
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start_silent(&config);
            node.deliver(0..2);
            node.assert_waiting().await;

            *probe.mute.lock().unwrap() = Some(step);
            // only a backend without a marker is asked for its keyspace
            let emptied = step.ends_with("keyspace");
            let end = if emptied {
                probe.empty();
                2
            } else {
                node.deliver(2..3);
                3
            };
            // twice: two failed attempts would stop the node
            for _ in 0..2 {
                let reads = probe.marker_reads.load(Ordering::Relaxed);
                probe.mute_closed.notified().await;
                node.assert_waiting().await;
                while probe.marker_reads.load(Ordering::Relaxed) == reads {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
            assert_eq!(probe.flushes(), 0, "{step}");
            if !emptied {
                assert_eq!(*probe.state.lock().unwrap(), verified("2 2"), "{step}");
            }

            *probe.mute.lock().unwrap() = None;
            probe.finish_rebuild.notify_one();
            node.applied(0..end).await;
            assert_eq!(node.online().await, Some(end - 1), "{step}");
            assert_eq!(probe.flushes(), usize::from(!emptied), "{step}");
            server.abort();
        }));
    }
    while let Some(step) = steps.join_next().await {
        step.unwrap().unwrap();
    }
    for told in ["no answer from the backend", "answers again"] {
        assert_eq!(logs.lines(told).len(), STEPS.len(), "{told}");
    }
}

/// A9: to a node that does not wait, such an open is a connection that fails. it does not
/// start, or stops when its retries run out
#[tokio::test]
async fn an_open_that_gets_no_answer_fails_like_a_connection() {
    let starting = async {
        let probe = Arc::new(Probe::default());
        *probe.mute.lock().unwrap() = Some("INFO server");
        let (config, server) = start_probe(probe).await;
        let error = Node::start_silent(&config).ended().await.unwrap_err();
        assert_eq!(error.to_string(), "open local backend");
        server.abort();
    };
    let running = async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start_silent(&config);
        assert_eq!(node.online().await, None);
        node.apply(0..2).await;
        *probe.mute.lock().unwrap() = Some("INFO server");
        probe.replace(1, None);
        node.deliver(2..3);
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        let error = node.ended().await.unwrap_err().to_string();
        assert!(
            error.contains("backend made no progress at slot 2"),
            "{error}"
        );
        assert_eq!(
            probe
                .commands
                .lock()
                .unwrap()
                .iter()
                .filter(|cmd| *cmd == "INFO persistence server")
                .count(),
            3,
            "the original open and two timed-out reopens"
        );
        server.abort();
    };
    let both = async { tokio::join!(starting, running) };
    timeout(WAIT, both).await.unwrap();
}

/// INCR b through the node, once it admits writes
async fn write_through(clients: &crate::api::Clients) -> Bytes {
    loop {
        let (reply, response) = oneshot::channel();
        let request = Request::Submit {
            db: 0,
            resp3: false,
            mode: Mode::Quorum,
            kind: EntryKind::Cmd,
            commands: vec![Command::Plain(["INCR", "b"].map(Bytes::from).to_vec())],
            watch: Vec::new(),
            reply,
            applied: oneshot::channel().0,
            early: Arc::default(),
            retry_eval: None,
            boundary: None,
            candidates: Default::default(),
            registration: None,
            read_admission: None,
        };
        assert!(clients.send(request).await.is_ok(), "the node stopped");
        let response = response.await.unwrap();
        if response != LOADING && response != FENCED {
            return response;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A13: the time of a marker that the log contradicts enters no clock: neither far ahead
/// of the wall clock, where the node would refuse every write, nor within max_skew_ms, where it
/// would stamp it on its next entry. three nodes; node 0 trusts the marker until slot 1 arrives
#[tokio::test]
async fn the_time_of_a_discarded_marker_reaches_no_write() {
    for max_skew_ms in [2000, 600_000] {
        let test = async {
            let logs = Logs::default();
            let _guard = logs.capture();
            let discarded = wall_ms() + 300_000;
            let free = [(); 3].map(|()| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
            let peers: Vec<_> = (0..)
                .zip(free.map(|listener| listener.local_addr().unwrap().to_string()))
                .map(|(id, addr)| Peer { id, addr })
                .collect();
            let mut nodes = Vec::new();
            for Peer { id, addr } in &peers {
                let probe = Arc::new(Probe::default());
                let (mut config, _) = start_probe(probe.clone()).await;
                config.node_id = *id;
                config.peer_addr = addr.clone();
                config.peers = peers.iter().filter(|p| p.id != *id).cloned().collect();
                config.max_skew_ms = max_skew_ms;
                // a busy host must not end a lease: a write under way would get an error, and the
                // client below would send it twice
                (config.suspect_ms, config.lease_ms) = (60_000, 60_000);
                if *id == 0 {
                    identity::record(&config.wal_dir, &run_id(0)).unwrap();
                    let marker = Bytes::from(format!("1 {discarded}"));
                    let keys = [MARKER_KEY, "__vr:verified"].map(Bytes::from);
                    let [marker_key, verified_key] = keys;
                    probe.set(&[marker_key, marker.clone(), verified_key, marker]);
                }
                let backend = config.backend_addr.clone();
                let (clients, requests) = crate::api::clients(8);
                let (to_store, store_requests) = mpsc::unbounded_channel();
                let (events, from_store) = mpsc::unbounded_channel();
                let points = Arc::new(Failpoints::new(false));
                let acl = Arc::new(Acl::open());
                let status = Arc::new(Status::new(&config));
                let store = super::run(
                    config.clone(),
                    store_requests,
                    events,
                    points.clone(),
                    acl.clone(),
                    Arc::new(Hints::new(&config.backend_addr)),
                    status.clone(),
                );
                tokio::spawn(store);
                let node = node::run(config, requests, to_store, from_store, points, acl, status);
                tokio::spawn(node);
                nodes.push((clients, probe, backend));
            }
            // a node that joins after a proposal gets a fence above it (a12). its own slot below the
            // fence then waits for suspect_ms, which is longer than this test
            while logs.lines("lineage recorded").len() < peers.len() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(write_through(&nodes[1].0).await, ":1\r\n");
            while logs.lines("LOADING until an operator acts").is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(logs.lines("LOADING until an operator acts").len(), 1);

            let (clients, probe, backend) = &nodes[0];
            probe.empty();
            assert_eq!(write_through(clients).await, ":2\r\n");
            let (_, t_eff) = published_marker(backend).await.unwrap().unwrap();
            assert!(t_eff < discarded, "stamped the time of the marker");
        };
        timeout(WAIT, test).await.unwrap();
    }
}

/// one open by a node whose log can be synced, and what it shows of the backend. a FLUSHALL is let through
async fn opened(
    config: &Config,
    probe: &Probe,
    rebuild: bool,
    log: &Core,
) -> (valkeyraft_backend::Result<Local>, Status) {
    probe.finish_rebuild.notify_one();
    let status = Status::new(config);
    let (events, _other) = mpsc::unbounded_channel();
    let events = log.answers(config, synced(events));
    let mut patient = false;
    let acl = Acl::open();
    let open = Local::open(
        config,
        &mut patient,
        rebuild,
        None,
        &acl,
        None,
        &events,
        OPEN_TIMING,
        &status,
    );
    let local = timeout(WAIT, open).await.expect("an open that ends");
    (local, status)
}

/// the ACL of a resumed backend is brought up to the users of its log, which are none here
const RESTORE: [&str; 2] = ["MULTI", "EXEC"];

/// INCR b in slots 0 to 4, at t_eff = slot
fn five() -> Core {
    log_of(0, (0..5).map(|slot| increment(slot, slot, b"b")))
}

/// C9: a flush that ends half way, by a node or by an operator, over each marker and each record. as long as
/// there is a library, nothing but the record of this process lets the node go on, and no state without keys
/// is resumed
#[tokio::test]
async fn a_flush_that_stops_half_way_leaves_a_state_that_is_judged_right() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Does {
        Resume,
        Flush,
        Adopt,
        Wait,
        Foreign,
    }
    use Does::*;
    // proved, not reached, contradicted, pending, and without its verifier, and without both
    for marker in [Some("4 4"), Some("9 9"), Some("4 5"), Some("pending"), None] {
        // of this process, of a build in it that did not end, of another process, and none
        let records = [
            Some(record(1, false)),
            Some(record(1, true)),
            Some(record(0, false)),
            None,
        ];
        for saved in records {
            for commands in 0..=3 {
                let name = format!("{marker:?}, {saved:?}, after {commands} commands");
                let probe = Arc::new(Probe::default());
                probe.run.store(1, Ordering::Relaxed);
                *probe.counts.lock().unwrap() = [0, 5];
                probe.hold_library("oldlib");
                if let Some(marker) = marker {
                    probe.set_marker(marker);
                }
                let (config, server) = start_probe(probe.clone()).await;
                if let Some(saved) = &saved {
                    saved.write(&config.wal_dir).unwrap();
                }
                if commands > 0 {
                    probe.empty();
                }
                if commands > 1 {
                    probe.libraries.lock().unwrap().clear();
                }
                let ours = saved
                    .as_ref()
                    .is_some_and(|saved| saved.run_id == run_id(1));
                let resumes = ours && !saved.as_ref().unwrap().rebuild;
                let does = match (commands, marker) {
                    (2.., _) => Adopt,
                    (0, Some("4 4")) if !resumes => Flush,
                    (0, Some("4 4" | "9 9")) if resumes => Resume,
                    (0, Some("4 5" | "9 9")) => Wait,
                    _ if ours => Flush,
                    _ => Foreign,
                };
                let before = (probe.has_marker(), *probe.counts.lock().unwrap());
                let (local, status) = opened(&config, &probe, false, &five()).await;
                let changes = probe.changes();
                match local.unwrap() {
                    Local::Online(backend) => {
                        assert_eq!(backend.applier.marker().is_some(), does == Resume, "{name}");
                        assert_eq!(backend.confirmed, marker != Some("9 9") || does != Resume);
                        assert_eq!(
                            Record::load(&config.wal_dir).unwrap(),
                            Some(record(1, false)),
                            "{name}"
                        );
                    }
                    Local::Waiting(_) => assert_eq!(does, Wait, "{name}"),
                    Local::Foreign(foreign) => {
                        assert_eq!(does, Foreign, "{name}");
                        assert_eq!(foreign.libraries, ["oldlib"], "{name}");
                        let keys = foreign.contents.databases.iter().map(|(_, keys)| keys);
                        let held = status.foreign(status.held()).unwrap();
                        assert_eq!(held, (keys.sum(), vec!["oldlib".to_string()]), "{name}");
                        assert_eq!(held.0 == 0, commands > 0, "{name}");
                    }
                    Local::Loading(_) => panic!("{name}"),
                }
                assert_eq!(probe.flushes(), usize::from(does == Flush), "{name}");
                if matches!(does, Flush | Adopt) {
                    let loaded = changes.iter().any(|c| c == "REPLICAOF NO ONE");
                    assert!(loaded && identity::feed_proven(&config), "{name}");
                    assert_eq!(probe.library_names(), [""; 0], "{name}");
                    assert_eq!(
                        (probe.has_marker(), *probe.counts.lock().unwrap()),
                        (None, [0, 0])
                    );
                } else {
                    let restored: &[&str] = if does == Resume { &RESTORE } else { &[] };
                    assert_eq!(changes, restored, "{name}");
                    assert_eq!(probe.library_names().len(), 1, "{name}");
                    let now = (probe.has_marker(), *probe.counts.lock().unwrap());
                    assert_eq!(now, before, "{name}");
                    assert_eq!(Record::load(&config.wal_dir).unwrap(), saved, "{name}");
                }
                server.abort();
            }
        }
    }
}

/// C9 with nothing in the log and no record: only an empty backend is built, whatever the slots that come
#[tokio::test]
async fn a_new_node_touches_no_data_that_it_finds() {
    timeout(WAIT, async {
        for marker in [Some("pending"), Some("4 4"), None] {
            let probe = Arc::new(Probe::default());
            *probe.counts.lock().unwrap() = [0, 5];
            if let Some(marker) = marker {
                probe.set_marker(marker);
                // a marker without its verifier
                probe.state.lock().unwrap().remove(VERIFIED_KEY.as_bytes());
            }
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            node.assert_waiting().await;
            node.assert_waiting().await;
            node.deliver(0..1);
            let noop = Delivery {
                value: Value::Noop,
                ..increment(1, 1, b"b")
            };
            node.send.send(StoreRequest::Apply(vec![noop])).unwrap();
            probe.checked().await;
            node.assert_waiting().await;
            assert_eq!(probe.changes(), [""; 0], "{marker:?}");
            assert_eq!(
                (probe.has_marker().as_deref(), recorded(&config)),
                (marker, None)
            );

            probe.empty();
            node.applied(0..2).await;
            assert_eq!(node.online().await, Some(0));
            assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (1, 0));
            node.crash().await;
            server.abort();
        }
    })
    .await
    .unwrap();
}

/// C9: another process with somebody else's data comes under a running node. who signed in before still asks
/// RING INFO there, and /status shows the same. what the names hold is not trusted
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_node_shows_whose_data_it_found() {
    let test = async {
        let nodes = three_nodes(1000, MANY).await;
        let life = [0, 1, 2].map(|at| Whole::start(&nodes[at].0));
        write_through(&life[0].clients).await;
        let info = async || {
            let (reply, info) = oneshot::channel();
            let asked = life[0].clients.send(Request::Info(reply)).await;
            assert!(asked.is_ok());
            String::from_utf8(info.await.unwrap().to_vec()).unwrap()
        };
        let json = || serde_json::from_str::<serde_json::Value>(&life[0].status.json()).unwrap();
        let own = info().await;
        assert!(
            own.contains("\r\napply_needed_from:none\r\n") && !own.contains("foreign"),
            "{own}"
        );
        assert!(json()["backend"]["foreign"].is_null());

        let probe = &nodes[0].1;
        probe.replace(9, None);
        probe.hold_library("oldlib");
        probe.hold_library("a\r\nready:1,\u{7}");
        *probe.counts.lock().unwrap() = [2, 5];
        // the entry of another node meets the new process
        write_through(&life[1].clients).await;
        life[0]
            .until("foreign_data", |node| node.shows().0 == "foreign_data")
            .await;
        let held = info().await;
        for line in [
            "ready:0",
            "not_ready_reason:foreign_data",
            "foreign_keys:2",
            "foreign_libraries:oldlib,a??ready:1??",
        ] {
            assert!(held.contains(&format!("\r\n{line}\r\n")), "{line}: {held}");
        }
        assert!(!held.contains("apply_needed_from"), "{held}");
        let shown = &json()["backend"];
        assert_eq!(
            (&shown["state"], &shown["marker"]),
            (&"kept".into(), &serde_json::Value::Null)
        );
        let foreign = serde_json::json!({ "keys": 2, "libraries": ["oldlib", "a??ready:1??"] });
        assert_eq!(shown["foreign"], foreign);
        assert_eq!((probe.flushes(), probe.library_names().len()), (0, 2));

        probe.libraries.lock().unwrap().clear();
        probe.empty();
        life[0]
            .until("ready again", |node| node.shows().0 == "none")
            .await;
        let own = info().await;
        assert!(
            own.contains("\r\napply_needed_from:none\r\n") && !own.contains("foreign"),
            "{own}"
        );
        assert!(json()["backend"]["foreign"].is_null());
        assert_eq!(probe.counts.lock().unwrap()[1], 2, "replayed");
    };
    timeout(WAIT * 2, test).await.unwrap();
}

/// the second look: the node runs on beside somebody else's data and opens nothing, until the one reading of
/// C9 says that the backend is empty. first the same process is emptied in two steps, then another one comes
#[tokio::test]
async fn a_running_node_admits_the_backend_once_it_is_empty() {
    let test = async {
        let logs = Logs::default();
        let _guard = logs.capture();
        for replaced in [false, true] {
            let probe = Arc::new(Probe::default());
            *probe.counts.lock().unwrap() = [0, 5];
            probe.hold_library("oldlib");
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            node.assert_waiting().await;
            node.deliver(0..3);
            node.assert_waiting().await;
            let opens = probe.opens();
            assert_eq!(probe.changes(), [""; 0]);

            // a library without a key
            let told = logs.lines("foreign_data").len();
            if replaced {
                probe.replace(1, None);
                probe.hold_library("oldlib");
            } else {
                probe.empty();
            }
            while logs.lines("foreign_data").len() == told {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            probe.checked().await;
            node.assert_waiting().await;
            let last = logs.lines("foreign_data").pop().unwrap();
            assert!(last.contains("keys=0") && last.contains("oldlib"), "{last}");
            assert_eq!((probe.changes(), probe.opens()), (vec![], opens));
            assert_eq!(probe.library_names(), ["oldlib"]);

            let looks = || probe.marker_reads.load(Ordering::Relaxed);
            let before = looks();
            if replaced {
                probe.replace(2, None);
            } else {
                probe.libraries.lock().unwrap().clear();
            }
            node.applied(0..3).await;
            assert_eq!(node.online().await, Some(2));
            // the first look that sees it empty is enough. one can have been under way
            let looks = looks() - before;
            assert!(looks <= 2, "{looks} looks");
            assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (3, 0));
            node.crash().await;
            server.abort();
        }
    };
    timeout(WAIT, test).await.unwrap();
}

/// a library that somebody loads between the reading and the take is in the RDB that the backend gets back.
/// the look after the load finds it, so nothing is proven, and the next open flushes what is ours
#[tokio::test]
async fn a_library_that_comes_during_a_build_is_found_at_its_end() {
    let probe = Arc::new(Probe::default());
    *probe.late_library.lock().unwrap() = Some("latecomer".into());
    let (config, server) = start_probe(probe.clone()).await;
    let error = opened(&config, &probe, false, &five()).await.0;
    let error = error.err().unwrap().to_string();
    assert!(error.contains("latecomer"), "{error}");
    assert!(!identity::feed_proven(&config));
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(record(0, true))
    );
    assert_eq!(
        (probe.library_names(), probe.flushes()),
        (vec!["latecomer".to_string()], 0)
    );

    let local = opened(&config, &probe, false, &five()).await.0;
    assert!(matches!(local, Ok(Local::Online(_))));
    assert_eq!((probe.library_names(), probe.flushes()), (vec![], 1));
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(record(0, false))
    );
    server.abort();
}

/// so many functions of somebody else that their list is longer than a node reads: the names are missing, and
/// the node keeps the backend and looks again as with a short one
#[tokio::test]
async fn a_list_of_libraries_that_is_too_long_stops_no_node() {
    let test = async {
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe::default());
        for at in 0..2000 {
            probe.hold_library(&format!("library-with-a-long-name-{at}"));
        }
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        node.assert_waiting().await;
        let opens = probe.opens();
        probe.checked().await;
        node.assert_waiting().await;
        assert_eq!((probe.changes(), probe.opens()), (vec![], opens));
        assert_eq!(probe.library_names().len(), 2000);
        let told = logs.lines("function libraries: 2000, keys: 0");
        assert_eq!(told.len(), 1, "{told:?}");
        node.crash().await;
        server.abort();
    };
    timeout(WAIT, test).await.unwrap();
}

/// a process that loads shows no key at first, and that is no empty backend
#[tokio::test]
async fn a_process_that_begins_to_load_is_not_empty() {
    let probe = Arc::new(Probe::default());
    probe.loading.store(true, Ordering::Relaxed);
    let (config, server) = start_probe(probe.clone()).await;
    let local = opened(&config, &probe, false, &five()).await.0;
    assert!(matches!(local, Ok(Local::Loading(_))));
    assert_eq!((probe.changes(), recorded(&config)), (vec![], None));
    server.abort();
}

/// the steps of a build in their order: from here on the backend gets no answer out, and the node stops
const BUILD: [&str; 14] = [
    "GET __vr:applied",
    "FLUSHALL",
    "FUNCTION FLUSH",
    "SCRIPT FLUSH",
    "SLOWLOG RESET",
    "COMMANDLOG RESET large-request",
    "COMMANDLOG RESET large-reply",
    "HOTKEYS RESET",
    "PSYNC",
    "CONFIG SET primaryauth",
    "REPLICAOF 127",
    "REPLICAOF NO ONE",
    "CONFIG SET primaryauth \n",
    "LRANGE",
];

/// LL6 in both modes: the node learns slots 0 to 4, and what is not synced is gone with the power, after each
/// step of a build. whenever the backend is empty by our command, the log has them all. before the end of the
/// build is recorded no open resumes. then the peers give the lost slots again, and nothing is lost
#[tokio::test]
async fn a_loss_of_power_at_each_step_of_a_build_loses_nothing() {
    let mut runs: JoinSet<Result<(), tokio::time::error::Elapsed>> = JoinSet::new();
    for (always, from_file) in [(false, false), (true, false), (false, true), (true, true)] {
        // an own backend in the middle of a batch, and one of another process that the log proves
        for (marker, saved) in [("pending", record(0, false)), ("4 4", record(7, false))] {
            // without an answer to the sync, and in the two writes of the record
            let others = ["the sync", "rebuild true", "rebuild false"];
            for step in BUILD.into_iter().chain(others) {
                // the empty dataset is taken from the backend, a file is there
                if from_file && step == "PSYNC" {
                    continue;
                }
                let saved = saved.clone();
                // each of them has a good ten sockets
                if runs.len() == 4 {
                    runs.join_next().await.unwrap().unwrap().unwrap();
                }
                runs.spawn(timeout(WAIT, async move {
                    let name = format!("always {always}, file {from_file}, {marker}, {step}");
                    let probe = Arc::new(Probe::default());
                    *probe.counts.lock().unwrap() = [0, 9];
                    probe.set_marker(marker);
                    probe.finish_rebuild.notify_one();
                    let (mut config, server) = start_probe(probe.clone()).await;
                    config.fsync = if always { Fsync::Always } else { Fsync::Never };
                    saved.write(&config.wal_dir).unwrap();
                    if from_file {
                        files::TestFile::counted(3, (2, 2), 3).publish(&config);
                    }
                    *probe.mute.lock().unwrap() = BUILD.contains(&step).then_some(step);
                    if step.starts_with("rebuild") {
                        identity::tests::fail_after_rename(&config.wal_dir, step);
                    }

                    // what the disk has of the log
                    let mut durable = if always { 5 } else { 0 };
                    let status = Status::new(&config);
                    let (events, mut requests) = mpsc::unbounded_channel();
                    let (acl, mut patient) = (Acl::open(), false);
                    let events = five().answers(&config, events);
                    {
                        let open = Local::open(
                            &config,
                            &mut patient,
                            false,
                            None,
                            &acl,
                            None,
                            &events,
                            OPEN_TIMING,
                            &status,
                        );
                        let mut open = std::pin::pin!(open);
                        let arrived = async {
                            let step = step.trim_end_matches('\n');
                            let come = |c: &String| c.starts_with(step);
                            // the password that is set comes before the one that is taken away
                            let nth = usize::from(step == "CONFIG SET primaryauth ");
                            let count = || {
                                let commands = probe.commands.lock().unwrap();
                                commands.iter().filter(|c| come(c)).count()
                            };
                            while count() <= nth {
                                tokio::time::sleep(Duration::from_millis(2)).await;
                            }
                        };
                        let mut arrived = std::pin::pin!(arrived);
                        loop {
                            tokio::select! {
                                biased;
                                Some(StoreEvent::SyncLog(done)) = requests.recv() => {
                                    if step == "the sync" {
                                        break;
                                    }
                                    durable = 5;
                                    done.send(()).unwrap();
                                }
                                () = &mut arrived => break,
                                ended = &mut open => {
                                    let error = ended.err().unwrap();
                                    assert!(step.starts_with("rebuild"), "{name}: {error}");
                                    break;
                                }
                            }
                        }
                    }
                    let changes = probe.changes();
                    let begun = Record::load(&config.wal_dir).unwrap().unwrap();
                    let flushed = changes.iter().any(|command| command == "FLUSHALL SYNC");
                    // only the fixture with a base directory gives the store a lineage.
                    let built = Record {
                        lineage: from_file.then_some(files::LINEAGE),
                        ..record(0, false)
                    };
                    if ["GET __vr:applied", "the sync", "rebuild true"].contains(&step) {
                        assert_eq!(changes, [""; 0], "{name}");
                        assert_eq!(probe.has_marker().as_deref(), Some(marker), "{name}");
                        // the record names no process before the log can give its data again
                        let written = step == "rebuild true";
                        let expected = if written { record(0, true) } else { saved };
                        assert_eq!(begun, expected, "{name}");
                    } else {
                        assert!(flushed && durable == 5, "{name}: {changes:?}");
                        let rebuilding = record(0, true);
                        let expected = if step == "rebuild false" {
                            &built
                        } else {
                            &rebuilding
                        };
                        assert_eq!(&begun, expected, "{name}");
                    }
                    assert_eq!(
                        identity::feed_proven(&config),
                        step == "rebuild false",
                        "{name}"
                    );

                    // the power is gone, and then the peers give the rest of the log again
                    *probe.mute.lock().unwrap() = None;
                    probe.finish_rebuild.notify_one();
                    let mut node = Node::start_at(
                        &config,
                        Arc::new(Failpoints::new(false)),
                        log_of(0, []),
                        OPEN_TIMING,
                    );
                    node.deliver(0..durable);
                    node.deliver(durable..5);
                    let mut next = 0;
                    while next < 5 {
                        match node.event().await {
                            StoreEvent::Applied { slot, .. } => {
                                let begins = from_file && (next, slot) == (0, 3);
                                assert!(slot == next || begins, "{name}: {slot}");
                                next = slot + 1;
                            }
                            StoreEvent::Online { marker } => {
                                let of_file = from_file && marker == Some(2);
                                assert!(of_file || marker.is_none_or(|m| m == 4), "{name}");
                            }
                            StoreEvent::Waiting => assert_eq!(probe.changes(), [""; 0], "{name}"),
                            _ => panic!("{name}"),
                        }
                    }
                    assert_eq!(*probe.counts.lock().unwrap(), [0, 5], "{name}");
                    assert_eq!(probe.has_marker().as_deref(), Some("4 4"), "{name}");
                    assert_eq!(
                        Record::load(&config.wal_dir).unwrap(),
                        Some(built),
                        "{name}"
                    );
                    assert!(identity::feed_proven(&config), "{name}");
                    assert_eq!(*probe.password.lock().unwrap(), "", "{name}");
                    node.crash().await;
                    server.abort();
                }));
            }
        }
    }
    while let Some(run) = runs.join_next().await {
        run.unwrap().unwrap();
    }
}

/// the record cannot be written before its rename: nothing is sent, and the next open begins again
#[tokio::test]
async fn a_build_without_its_first_record_sends_nothing() {
    for (marker, saved) in [("pending", record(0, false)), ("4 4", record(7, false))] {
        let probe = Arc::new(Probe::default());
        probe.set_marker(marker);
        let (config, server) = start_probe(probe.clone()).await;
        saved.write(&config.wal_dir).unwrap();
        let temp = config.wal_dir.join("backend.run_id.tmp");
        std::fs::create_dir(&temp).unwrap();
        let error = opened(&config, &probe, false, &five())
            .await
            .0
            .err()
            .unwrap();
        assert!(
            error.to_string().contains("record backend identity"),
            "{error}"
        );
        assert_eq!(
            (probe.changes(), Record::load(&config.wal_dir).unwrap()),
            (vec![], Some(saved))
        );
        assert_eq!(probe.has_marker().as_deref(), Some(marker));

        std::fs::remove_dir(&temp).unwrap();
        let local = opened(&config, &probe, false, &five()).await.0;
        assert!(matches!(local, Ok(Local::Online(_))));
        assert_eq!((probe.flushes(), probe.has_marker()), (1, None));
        assert_eq!(
            Record::load(&config.wal_dir).unwrap(),
            Some(record(0, false))
        );
        server.abort();
    }
}

/// B8: the marker of our own process was set back. the request survives a stop of the node before the flush,
/// so no start resumes above entries that the dataset holds already
#[tokio::test]
async fn a_rebuild_that_was_asked_for_outlives_the_node() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        assert_eq!(node.online().await, None);
        node.apply(0..5).await;
        probe.set_marker("2 2");
        *probe.mute.lock().unwrap() = Some("FLUSHALL");
        let send = node.send.clone();
        let asked = config.clone();
        let lease = tokio::spawn(async move { drop(lease(&send, &asked).await) });
        assert!(matches!(node.event().await, StoreEvent::Recovering));
        // the next event would come after the build, and the wait for it answers the sync
        let arrived = async {
            while !probe
                .commands
                .lock()
                .unwrap()
                .iter()
                .any(|c| c.starts_with("FLUSHALL"))
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::select! {
            () = arrived => {}
            _ = node.event() => panic!("built without an answer"),
        }
        node.crash().await;
        lease.abort();
        assert_eq!(
            Record::load(&config.wal_dir).unwrap(),
            Some(record(0, true))
        );
        assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (5, 0));

        *probe.mute.lock().unwrap() = None;
        probe.finish_rebuild.notify_one();
        let mut node = Node::start(&config);
        node.deliver(0..5);
        node.built(0..5).await;
        assert_eq!((probe.counts.lock().unwrap()[1], probe.flushes()), (5, 1));
        node.crash().await;
        server.abort();
    })
    .await
    .unwrap();
}

/// B8 and C9: a read of the record that fails for a moment is not a missing record. the open ends before it
/// changes anything, and the next one does what the record says
#[tokio::test]
async fn a_failed_read_of_the_record_is_not_a_missing_one() {
    for (rebuild, marker, reads) in [(true, "4 4", 3), (false, "pending", 2)] {
        for after in 0..reads {
            let name = format!("{marker}, read {after}");
            let probe = Arc::new(Probe::default());
            probe.set_marker(marker);
            let (config, server) = start_probe(probe.clone()).await;
            record(0, false).write(&config.wal_dir).unwrap();
            identity::tests::fail_read(&config.wal_dir, after);
            let error = opened(&config, &probe, rebuild, &five()).await.0.err();
            let error = error.expect("a read failed").to_string();
            assert!(error.contains("read backend identity"), "{name}: {error}");
            let held = probe.has_marker();
            assert_eq!((probe.changes(), held.as_deref()), (vec![], Some(marker)));
            // the request is written with the first read
            let asked = record(0, rebuild && after > 0);
            assert_eq!(Record::load(&config.wal_dir).unwrap(), Some(asked));

            let local = opened(&config, &probe, rebuild, &five()).await.0;
            assert!(matches!(local, Ok(Local::Online(_))), "{name}");
            assert_eq!(probe.flushes(), 1, "{name}");
            let built = record(0, false);
            assert_eq!(Record::load(&config.wal_dir).unwrap(), Some(built));
            server.abort();
        }
    }
}

/// the values of A9b, and B8 where another process answers by the time that the request is written
#[tokio::test]
async fn an_open_keeps_or_clears_the_slot_that_an_apply_needs() {
    let probe = Arc::new(Probe::default());
    probe.set_marker("4 4");
    let (config, server) = start_probe(probe.clone()).await;
    let with = |rebuild, needed_from| Record {
        needed_from,
        ..record(0, rebuild)
    };
    with(false, Some(3)).write(&config.wal_dir).unwrap();
    let (local, status) = opened(&config, &probe, false, &five()).await;
    assert!(matches!(local, Ok(Local::Online(_))));
    assert_eq!(status.needed_from.get(), Some(3), "resumed");
    assert_eq!(probe.changes(), RESTORE);
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(with(false, Some(3)))
    );

    probe.replace(1, Some("pending"));
    let local = opened(&config, &probe, true, &five()).await.0;
    assert!(matches!(local, Ok(Local::Foreign(_))));
    assert_eq!(
        (probe.changes(), probe.has_marker()),
        (vec![], Some("pending".into()))
    );
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(with(true, Some(3)))
    );

    probe.replace(0, Some("4 4"));
    let (local, status) = opened(&config, &probe, false, &five()).await;
    assert!(matches!(local, Ok(Local::Online(_))));
    assert_eq!((probe.flushes(), status.needed_from.get()), (1, None));
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(with(false, None))
    );
    server.abort();
}

/// C10: a stop between the two commands that begin a load, or the two that end it, leaves the password of the
/// feed on a primary. it is taken back in the own process, whatever the open does then, and nowhere else
#[tokio::test]
async fn an_open_takes_back_the_password_of_a_load_that_was_cut() {
    let logs = Logs::default();
    let _guard = logs.capture();
    for step in ["REPLICAOF 127", "CONFIG SET primaryauth \n"] {
        let probe = Arc::new(Probe::default());
        let (config, server) = start_probe(probe.clone()).await;
        *probe.mute.lock().unwrap() = Some(step);
        let log = five();
        let cut = opened(&config, &probe, false, &log);
        tokio::select! {
            _ = cut => panic!("{step} got an answer"),
            () = probe_reaches(&probe, step) => {}
        }
        *probe.mute.lock().unwrap() = None;
        let left = probe.password.lock().unwrap().clone();
        assert!(!left.is_empty(), "{step}");
        probe.changes();
        let local = opened(&config, &probe, false, &five()).await.0;
        assert!(matches!(local, Ok(Local::Online(_))), "{step}");
        assert_eq!(probe.changes()[0], "CONFIG SET primaryauth ", "{step}");
        assert_eq!(*probe.password.lock().unwrap(), "", "{step}");
        assert!(logs.lines(&left).is_empty(), "{step}: a secret in the log");
        server.abort();
    }

    // resumed, kept because the log contradicts it or ends below its marker
    for marker in ["4 4", "4 5", "9 9"] {
        for run in [0, 7] {
            let probe = Arc::new(Probe::default());
            probe.set_marker(marker);
            *probe.password.lock().unwrap() = "fixture-password".into();
            let (config, server) = start_probe(probe.clone()).await;
            // for another process no build, so that nothing else is sent either
            record(run, false).write(&config.wal_dir).unwrap();
            if run == 7 && marker == "4 4" {
                continue;
            }
            let told = logs.lines("has a primaryauth").len();
            opened(&config, &probe, false, &five()).await.0.unwrap();
            let own = run == 0;
            let mut changes = probe.changes();
            if own && marker != "4 5" {
                assert_eq!(changes.split_off(1), RESTORE, "{marker}");
            }
            let took: &[&str] = if own {
                &["CONFIG SET primaryauth "]
            } else {
                &[]
            };
            assert_eq!(changes, took, "{marker} {run}");
            assert_eq!(probe.password.lock().unwrap().is_empty(), own);
            assert_eq!(
                logs.lines("has a primaryauth").len() - told,
                usize::from(!own)
            );
            server.abort();
        }
    }
    assert!(logs.lines("fixture-password").is_empty());
}

async fn probe_reaches(probe: &Probe, step: &str) {
    let come = |c: &String| format!("{c}\n").starts_with(step);
    while !probe.commands.lock().unwrap().iter().any(come) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// C9, before anything else: a replica belongs to somebody else unless the record names its process
#[tokio::test]
async fn an_open_leaves_a_replica_that_it_did_not_make() {
    for (saved, ours) in [(None, false), (Some(7), false), (Some(0), true)] {
        let probe = Arc::new(Probe::default());
        probe.replica.store(true, Ordering::Relaxed);
        *probe.counts.lock().unwrap() = [0, 5];
        let (config, server) = start_probe(probe.clone()).await;
        if let Some(run) = saved {
            record(run, false).write(&config.wal_dir).unwrap();
        }
        let local = opened(&config, &probe, false, &five()).await.0;
        if ours {
            assert!(matches!(local, Ok(Local::Online(_))));
            let changes = probe.changes();
            let first = [
                "REPLICAOF NO ONE",
                "CONFIG SET primaryauth ",
                "FLUSHALL SYNC",
            ];
            assert_eq!(changes[..3], first);
        } else {
            let error = local.err().unwrap().to_string();
            let named = error.contains(&config.backend_addr) && error.contains("primary.test:6379");
            assert!(named, "{error}");
            assert_eq!(probe.changes(), [""; 0]);
            assert_eq!(probe.counts.lock().unwrap()[1], 5);
        }
        server.abort();
    }
}

/// a load that the backend never came for has changed nothing, so it is tried once more. a second failure
/// says in one line where the backend was sent, and which settings say so
#[tokio::test]
async fn a_load_without_a_connection_is_tried_twice() {
    for lost in [1, 2] {
        let probe = Arc::new(Probe::default());
        probe.lost_feeds.store(lost, Ordering::Relaxed);
        let (config, server) = start_probe(probe.clone()).await;
        let local = opened(&config, &probe, false, &five()).await.0;
        let begun = |command: &&String| command.starts_with("REPLICAOF 127");
        assert_eq!(probe.changes().iter().filter(begun).count(), 2, "{lost}");
        assert_eq!(*probe.password.lock().unwrap(), "", "{lost}");
        if lost == 1 {
            assert!(matches!(local, Ok(Local::Online(_))));
        } else {
            let error = local.err().unwrap().to_string();
            for told in ["127.0.0.1", "feed_listen", "feed_advertise"] {
                assert!(error.contains(told), "{told}: {error}");
            }
            assert!(!error.contains('\n'), "{error}");
            assert_eq!(
                Record::load(&config.wal_dir).unwrap(),
                Some(record(0, true))
            );
            assert!(!identity::feed_proven(&config));
            let local = opened(&config, &probe, false, &five()).await.0;
            assert!(matches!(local, Ok(Local::Online(_))), "the next open");
        }
        server.abort();
    }
}

/// row 1 is noted for the operator, at the open and when the slot comes while the node waits, and nothing
/// of the backend is changed
#[tokio::test]
async fn a_contradiction_is_noted_beside_the_record() {
    timeout(WAIT, async {
        for at_open in [true, false] {
            let probe = Arc::new(Probe::default());
            probe.set_marker("4 5");
            let (config, server) = start_probe(probe.clone()).await;
            let mut node = Node::start(&config);
            if at_open {
                node.deliver(0..4);
                node.assert_waiting().await;
                node.crash().await;
                let kept = opened(&config, &probe, false, &five()).await.0;
                assert!(matches!(
                    kept,
                    Ok(Local::Waiting(Kept {
                        marker: Some((4, 5)),
                        ..
                    }))
                ));
            } else {
                node.deliver(0..5);
                node.assert_waiting().await;
                probe.checked().await;
                probe.checked().await;
                node.crash().await;
            }
            let noted = std::fs::read_to_string(config.wal_dir.join("backend.verdict")).unwrap();
            let run_id = format!("run_id {}\n", run_id(0));
            assert!(
                noted.starts_with(&run_id) && noted.contains("marker 4 5\n"),
                "{noted}"
            );
            assert!(noted.ends_with("\nlog entry 4\n"), "{noted}");
            assert_eq!((probe.changes(), recorded(&config)), (vec![], None));
            server.abort();
        }
    })
    .await
    .unwrap();
}

/// the note names the process that is there now, also one with the marker of the one before, and a write of it
/// that fails is tried again
#[tokio::test]
async fn a_contradiction_is_noted_for_each_process_until_it_is_written() {
    timeout(WAIT, async {
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 5");
        let (config, server) = start_probe(probe.clone()).await;
        let mut node = Node::start(&config);
        let temp = config.wal_dir.join("backend.verdict.tmp");
        let noted = async |run| {
            let run_id = format!("run_id {}\n", run_id(run));
            let path = config.wal_dir.join("backend.verdict");
            while !std::fs::read_to_string(&path).is_ok_and(|text| text.starts_with(&run_id)) {
                sleep(Duration::from_millis(5)).await;
            }
        };
        std::fs::create_dir(&temp).unwrap();
        node.deliver(0..5);
        for _ in 0..2 {
            probe.checked().await;
        }
        node.assert_waiting().await;
        std::fs::remove_dir(&temp).unwrap();
        noted(0).await;

        probe.replace(9, Some("4 5"));
        noted(9).await;
        node.assert_waiting().await;
        assert_eq!((probe.changes(), recorded(&config)), (vec![], None));
        server.abort();
    })
    .await
    .unwrap();
}

/// the node waits, and its backend loads or is away for a while and comes back as it was: the reason is shown
/// again, and logged once
#[tokio::test]
async fn the_reason_to_wait_outlives_a_check_without_an_answer() {
    timeout(WAIT, async {
        let logs = Logs::default();
        let _guard = logs.capture();
        // the log ends below the marker, holds something else there, or there is no marker
        for (event, marker, end) in [
            ("backend_kept", Some("4 4"), 3),
            ("backend_kept", Some("4 5"), 5),
            ("foreign_data", None, 3),
        ] {
            let probe = Arc::new(Probe::default());
            match marker {
                Some(marker) => probe.set_marker(marker),
                None => probe.hold_library("oldlib"),
            }
            let (config, mut server) = start_probe(probe.clone()).await;
            let mut node = Node::start_silent(&config);
            node.deliver(0..end);
            node.assert_waiting().await;
            probe.checked().await;
            let shown = || (node.status.held(), node.status.foreign(node.status.held()));
            let (before, told) = (shown(), logs.lines(event).len());
            for loads in [true, false] {
                if loads {
                    probe.loading.store(true, Ordering::Relaxed);
                } else {
                    go_away(server, &probe).await;
                    server = tokio::spawn(async {});
                }
                while shown().0 == before.0 {
                    sleep(Duration::from_millis(5)).await;
                }
                if loads {
                    probe.loading.store(false, Ordering::Relaxed);
                } else {
                    server = serve_again(&config, &probe).await;
                }
                while shown() != before {
                    sleep(Duration::from_millis(5)).await;
                }
            }
            probe.checked().await;
            assert_eq!(logs.lines(event).len(), told, "{event} {marker:?}");
            assert_eq!(probe.changes(), [""; 0]);
            node.crash().await;
            server.abort();
        }
    })
    .await
    .unwrap();
}

/// a key and the ACL log prove nothing, readable or not
#[tokio::test]
async fn an_unreadable_acl_log_without_a_marker_or_a_record_is_foreign_data() {
    let probe = Arc::new(Probe {
        bad_acl_log: AtomicBool::new(true),
        ..Default::default()
    });
    probe.set(&[ACL_LOG_KEY, "no list"].map(Bytes::from));
    let (config, server) = start_probe(probe.clone()).await;
    let local = opened(&config, &probe, false, &five()).await.0;
    assert!(matches!(local, Ok(Local::Foreign(_))));
    assert_eq!((probe.changes(), recorded(&config)), (vec![], None));
    assert_eq!(probe.acl_log_reads.load(Ordering::Relaxed), 0);
    server.abort();
}

mod drain;
mod files;
use files::{Core, log_of, open_beside};
mod cut;
mod install;
mod loading;
mod races;
mod reap_mode;
mod start;
mod take;
mod touches;
mod valkey;

pub(super) mod batch_failures;
