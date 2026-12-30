//! node-wide state of client authentication (docs/decisions.md B6): the initial users, the
//! generation of the backend ACL with a cache of user facts, the dedicated AUTH-check connection
//! and this node's ACL LOG of denials.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use tokio::sync::watch;
use valkeyraft_backend::AuthCheck;
use valkeyraft_cmd::acl::{DenialReason, initial_users, sorts_every_key};
use valkeyraft_cmd::read_keys;
use valkeyraft_resp::{encode, parse_bulk, split_array};

use crate::client::{CLIENT_REPLY_BUDGET, ExecReplyBudget, LOCAL_REPLY_TOO_LARGE};
use crate::config::Config;
use crate::pinned::Subscribers;

/// valkey's acllog-max-len default
const LOG_LEN: usize = 128;
/// deleted users that the node keeps by name at most, so that the names of clients cannot fill its memory
const DELETIONS: usize = 1 << 16;
/// valkey groups repeated denials within this window into one entry
const LOG_GROUPING_MS: u64 = 60_000;
/// an ACL LOG entry keeps at most this much of a client-chosen user name, object or client name
pub(crate) const LOG_FIELD_MAX: usize = 128;
/// a password check, its wait for the dedicated connection and each new connection included, that takes
/// longer fails (LOADING at the client): a stalled backend must not hold every sign-in of the node
const CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// what the proxy needs to know of a user, from ACL GETUSER
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct UserFacts {
    pub on: bool,
    pub nopass: bool,
    /// root commands are exactly +@all
    pub all_commands: bool,
    /// root keys are exactly ~*
    pub all_keys: bool,
    /// root channels are exactly &*
    pub all_channels: bool,
    pub all_dbs: bool,
    /// the user's selectors, the root first
    pub selectors: Vec<Selector>,
    /// the roles the user holds; their selectors add permissions (roles never narrow a user, probe
    /// 9.2.2 measurement 2)
    pub roles: Vec<Bytes>,
}

/// one selector of a user or a role as ACL GETUSER and GETROLE describe it
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Selector {
    commands: Bytes,
    keys: Bytes,
    databases: Bytes,
    channels: Bytes,
}

impl Selector {
    /// a selector map (field and value pairs) with its commands, keys and databases
    fn parse(pairs: &[[&[u8]; 2]]) -> Option<Selector> {
        let (mut commands, mut keys, mut databases, mut channels) = (None, None, None, None);
        for [field, value] in pairs {
            let slot = match parse_bulk(field)? {
                b"commands" => &mut commands,
                b"keys" => &mut keys,
                b"databases" => &mut databases,
                b"channels" => &mut channels,
                _ => continue,
            };
            *slot = Some(Bytes::copy_from_slice(parse_bulk(value)?));
        }
        Some(Selector {
            commands: commands?,
            keys: keys?,
            databases: databases?,
            // a selector that does not tell grants no channel
            channels: channels.unwrap_or_default(),
        })
    }

    /// its channel patterns, without valkey's `&` (a pattern holds no blank)
    pub fn channels(&self) -> impl Iterator<Item = Bytes> {
        self.channels
            .split(|&c| c == b' ')
            .filter_map(|rule| rule.strip_prefix(b"&"))
            .map(Bytes::copy_from_slice)
    }

    /// the selectors of a RESP2 ACL GETROLE reply, the root first; none for a missing role (it
    /// grants nothing), None for a reply of another shape
    pub fn of_role(reply: &[u8]) -> Option<Vec<Selector>> {
        if reply == b"$-1\r\n" {
            return Some(Vec::new());
        }
        let fields = split_array(reply).ok()?;
        let (pairs, []) = fields.as_chunks::<2>() else {
            return None;
        };
        selectors(pairs)
    }

    /// valkey's check behind the BY and GET options of this SORT or SORT_RO, in this selector
    /// alone. `sole`: the user has no other selector and no role, and ACL DRYRUN has allowed `argv`
    pub fn sorts_every_key(&self, db: u8, argv: &[Bytes], sole: bool) -> bool {
        sorts_every_key(&self.commands, &self.keys, &self.databases, db, argv, sole)
    }
}

/// the root selector of a GETUSER or GETROLE field list, then its `selectors`
fn selectors(pairs: &[[&[u8]; 2]]) -> Option<Vec<Selector>> {
    let mut all = vec![Selector::parse(pairs)?];
    for [field, value] in pairs {
        if parse_bulk(field)? == b"selectors" {
            for selector in split_array(value).ok()? {
                let items = split_array(selector).ok()?;
                let (pairs, []) = items.as_chunks::<2>() else {
                    return None;
                };
                all.push(Selector::parse(pairs)?);
            }
        }
    }
    Some(all)
}

impl UserFacts {
    /// every command, key, channel and database: `argv` needs no check of its own. valkey prints
    /// the key pattern `%RW~*` as `~*` too, and that one does not match an empty key name, so a
    /// command that names such a key is left to ACL DRYRUN
    pub fn unrestricted(&self, argv: &[Bytes]) -> bool {
        self.all_commands
            && self.all_keys
            && self.all_channels
            && self.all_dbs
            && !(argv.iter().any(Bytes::is_empty) && read_keys(argv).iter().any(Bytes::is_empty))
    }

    /// whether a connection is signed in as this user without a password: valkey's rule for `default`
    pub fn needs_no_password(&self) -> bool {
        self.on && self.nopass
    }

    /// a complete root grant whose empty-key rights can be attributed by ACL DRYRUN
    pub fn script_root(&self) -> Result<(), DenialReason> {
        if !self.all_commands {
            Err(DenialReason::Command)
        } else if !self.all_keys || self.selectors.len() != 1 || !self.roles.is_empty() {
            // GETUSER renders the allkeys flag and the %RW~* pattern identically
            Err(DenialReason::Key)
        } else if !self.all_channels {
            Err(DenialReason::Channel)
        } else if !self.all_dbs {
            Err(DenialReason::Database)
        } else {
            Ok(())
        }
    }

    /// a RESP2 ACL GETUSER reply: Some(None) for a missing user, None for anything unexpected
    pub fn parse(reply: &[u8]) -> Option<Option<UserFacts>> {
        if reply == b"$-1\r\n" {
            return Some(None);
        }
        let fields = split_array(reply).ok()?;
        let pairs = fields.as_chunks::<2>().0;
        let mut facts = UserFacts {
            selectors: selectors(pairs)?,
            ..UserFacts::default()
        };
        let mut seen = 0;
        for [field, value] in pairs {
            let value = *value;
            match parse_bulk(field)? {
                b"flags" => {
                    for flag in split_array(value).ok()? {
                        match parse_bulk(flag)? {
                            b"on" => facts.on = true,
                            b"nopass" => facts.nopass = true,
                            _ => {}
                        }
                    }
                }
                b"commands" => facts.all_commands = parse_bulk(value)? == b"+@all",
                b"keys" => facts.all_keys = parse_bulk(value)? == b"~*",
                b"channels" => facts.all_channels = parse_bulk(value)? == b"&*",
                b"databases" => facts.all_dbs = parse_bulk(value)? == b"alldbs",
                b"selectors" => {}
                b"roles" => {
                    for role in split_array(value).ok()? {
                        facts.roles.push(Bytes::copy_from_slice(parse_bulk(role)?));
                    }
                }
                _ => continue,
            }
            seen += 1;
        }
        (seen == 7).then_some(Some(facts))
    }
}

/// one ACL LOG entry (valkey's fields)
struct Denial {
    count: u64,
    reason: &'static str,
    context: &'static str,
    object: Bytes,
    username: Bytes,
    client_info: String,
    entry_id: u64,
    created_ms: u64,
    updated_ms: u64,
}

#[derive(Default)]
struct DenialLog {
    entries: VecDeque<Denial>,
    next_id: u64,
}

struct Users {
    generation: u64,
    /// client user name -> facts, None for a missing `default`
    facts: HashMap<Bytes, Option<UserFacts>>,
}

/// the last ACL DELUSER of each user name
#[derive(Default)]
struct Deletions {
    /// hash of a name -> its deletion epoch. two names with one hash can only close a session too many
    epochs: HashMap<u64, u64>,
    names: RandomState,
    /// deletions up to this epoch are no longer kept by name: each user counts as deleted here
    forgotten: u64,
}

impl Deletions {
    fn add(&mut self, user: &[u8], epoch: u64) {
        self.epochs.insert(self.names.hash_one(user), epoch);
        if self.epochs.len() > DELETIONS {
            let mut epochs: Vec<u64> = self.epochs.values().copied().collect();
            let (_, middle, _) = epochs.select_nth_unstable(DELETIONS / 2);
            self.forgotten = *middle;
            self.epochs.retain(|_, at| *at > self.forgotten);
        }
    }
}

/// the backend process that may judge passwords
#[derive(Default)]
struct Judge {
    /// the one that the store verified, None while there is none
    run_id: Option<String>,
    /// a password check found another one at the address
    moved: bool,
}

pub(crate) struct Acl {
    initial: Vec<Vec<Bytes>>,
    pub(crate) peer_initial_users: Option<[u8; 32]>,
    generation: watch::Sender<u64>,
    /// backend opens, and losses of sign-in readiness, so far: a password check that
    /// overlaps one proves nothing
    reopens: AtomicU64,
    users: Mutex<Users>,
    deletions: Mutex<Deletions>,
    deletion_epoch: AtomicU64,
    /// how often all client sessions have ended
    lives: Arc<AtomicU64>,
    /// the answer of a node that serves nobody again
    over: watch::Sender<Option<&'static [u8]>>,
    log: Mutex<DenialLog>,
    check: tokio::sync::Mutex<AuthCheck>,
    /// changes with every open of the backend and every recovery
    judge: watch::Sender<Judge>,
    /// the pinned clients of the node (B4): an ACL change can close them
    pub subscribers: Arc<Subscribers>,
    pub(crate) metrics: crate::metrics::ClientMetrics,
}

impl Acl {
    /// reads the configured password once; a source that is set but unreadable or empty fails
    pub fn new(config: &Config) -> Result<Acl> {
        use sha2::{Digest, Sha256};
        let hash = config.password_hash()?;
        Ok(Acl {
            subscribers: Arc::new(Subscribers::new(config.subscriber_memory())),
            peer_initial_users: hash.as_ref().map(|hash| {
                Sha256::new()
                    .chain_update(config.cluster_name.as_bytes())
                    .chain_update(hash.as_bytes())
                    .finalize()
                    .into()
            }),
            ..Acl::with_initial(&config.backend_addr, initial_users(hash.as_deref()))
        })
    }

    pub fn with_initial(backend_addr: &str, initial: Vec<Vec<Bytes>>) -> Acl {
        Acl {
            initial,
            peer_initial_users: None,
            generation: watch::Sender::new(0),
            reopens: AtomicU64::new(0),
            users: Mutex::new(Users {
                generation: 0,
                facts: HashMap::new(),
            }),
            deletions: Mutex::default(),
            deletion_epoch: AtomicU64::new(0),
            lives: Arc::default(),
            over: watch::Sender::default(),
            log: Mutex::default(),
            check: tokio::sync::Mutex::new(AuthCheck::new(backend_addr)),
            judge: watch::Sender::default(),
            subscribers: Arc::new(Subscribers::new(0)),
            metrics: Default::default(),
        }
    }

    /// backend argv of the initial users, created before the ACL log is replayed
    pub fn initial(&self) -> &[Vec<Bytes>] {
        &self.initial
    }

    /// the backend ACL may have changed: an ACL entry was applied or the backend was reopened.
    /// every cached fact is stale from now on
    pub fn changed(&self) {
        self.generation.send_modify(|g| *g += 1);
    }

    /// the store is about to open the backend: flush, restore and replay may follow
    pub fn reopening(&self) {
        self.reopens.fetch_add(1, Ordering::SeqCst);
    }

    /// the node stopped admitting sign-ins until its ACL catches up again
    pub fn sign_in_lost(&self) {
        self.reopens.fetch_add(1, Ordering::SeqCst);
    }

    pub fn reopens(&self) -> u64 {
        self.reopens.load(Ordering::SeqCst)
    }

    pub fn generation(&self) -> u64 {
        *self.generation.borrow()
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.generation.subscribe()
    }

    /// facts of a client user read under `generation`, if still current
    pub fn cached(&self, generation: u64, user: &[u8]) -> Option<Option<UserFacts>> {
        let users = self.users.lock().expect("acl cache");
        (users.generation == generation && generation == self.generation())
            .then(|| users.facts.get(user).cloned())
            .flatten()
    }

    /// keeps facts read under `generation` unless the ACL changed meanwhile
    pub fn remember(&self, generation: u64, user: Bytes, facts: Option<UserFacts>) {
        let mut users = self.users.lock().expect("acl cache");
        if generation != self.generation() {
            return;
        }
        if users.generation != generation {
            users.generation = generation;
            users.facts.clear();
        }
        users.facts.insert(user, facts);
    }

    /// the current deletion epoch: a session reads it before it checks a password, and is closed
    /// once its user is deleted in a later epoch, even if the user is created again (probe case 6)
    pub fn deletion_epoch(&self) -> u64 {
        self.deletion_epoch.load(Ordering::SeqCst)
    }

    /// the store applied ACL DELUSER of these client users for the first time. called before
    /// changed(), so a session woken by the change sees the deletion
    pub fn deleted(&self, users: Vec<Bytes>) {
        if users.is_empty() {
            return;
        }
        let mut deletions = self.deletions.lock().expect("acl deletions");
        let epoch = self.deletion_epoch.fetch_add(1, Ordering::SeqCst) + 1;
        for user in users {
            deletions.add(&user, epoch);
        }
    }

    /// the node took a base file of a peer (decisions C12): the slots that it passed can have deleted any user,
    /// also one that is there again. so each connection of before ends, with a sign-in that is under way too
    pub fn sessions_end(&self) {
        self.lives.fetch_add(1, Ordering::SeqCst);
        self.changed();
    }

    /// the log here has ended, or this node was removed: every wait of a client ends, and one that begins later too.
    /// the open subscribers go first, and one that comes meanwhile sees the word (`Session::over`)
    pub(crate) fn serves_no_more(&self, word: &'static [u8]) {
        self.subscribers.close_all();
        self.over.send_replace(Some(word));
    }

    pub(crate) fn over(&self) -> watch::Receiver<Option<&'static [u8]>> {
        self.over.subscribe()
    }

    /// for a connection that begins now
    pub(crate) fn life(&self) -> crate::api::Life {
        crate::api::Life::new(&self.lives)
    }

    /// whether `user` was deleted after `epoch`
    pub fn deleted_since(&self, user: &[u8], epoch: u64) -> bool {
        let deletions = self.deletions.lock().expect("acl deletions");
        let last = deletions.epochs.get(&deletions.names.hash_one(user));
        last.copied().unwrap_or(0).max(deletions.forgotten) > epoch
    }

    /// the store verified the backend process with this run id, or None before it opens one again. until
    /// then no password is judged
    pub fn verified(&self, run_id: Option<&str>) {
        self.judge.send_replace(Judge {
            run_id: run_id.map(str::to_string),
            moved: false,
        });
    }

    /// waits until a password check has found another process at the address of the backend than the one
    /// that is verified now; cancel-safe
    pub async fn backend_moved(&self) {
        // an error would say that the sender is gone, and it lives in self
        let _ = self.judge.subscribe().wait_for(|judge| judge.moved).await;
    }

    /// AUTH of a backend user on the dedicated connection, an error after CHECK_TIMEOUT. a yes and a no
    /// come only from the process that the store has verified, from the question to the answer
    pub async fn check_password(
        &self,
        backend_user: &[u8],
        password: &[u8],
    ) -> valkeyraft_backend::Result<bool> {
        use std::io::ErrorKind;
        let unjudged = |kind, why: &str| std::io::Error::new(kind, why);
        let check = async {
            let mut check = self.check.lock().await;
            let mut judge = self.judge.subscribe();
            let verified = judge.borrow_and_update().run_id.clone();
            let verified = verified
                .ok_or_else(|| unjudged(ErrorKind::NotConnected, "no verified backend process"))?;
            let accepted = check.check(&verified, backend_user, password).await?;
            if judge.has_changed().unwrap_or(true) {
                let why = "the backend was opened again during a password check";
                return Err(unjudged(ErrorKind::ConnectionAborted, why).into());
            }
            accepted.ok_or_else(|| {
                self.judge.send_if_modified(|judge| {
                    judge.moved = judge.run_id.as_ref() == Some(&verified);
                    judge.moved
                });
                let why = "another process answers at the address of the backend";
                unjudged(ErrorKind::ConnectionAborted, why).into()
            })
        };
        tokio::time::timeout(CHECK_TIMEOUT, check)
            .await
            .unwrap_or_else(|_| {
                Err(unjudged(ErrorKind::TimedOut, "password check timed out").into())
            })
    }

    /// records a denial in this node's ACL LOG, grouped like valkey's
    pub fn deny(
        &self,
        reason: &'static str,
        context: &'static str,
        object: Bytes,
        username: Bytes,
        client_info: String,
    ) {
        let step = LogStep::Deny {
            reason,
            context,
            object,
            username,
            client_info,
        };
        self.log_steps(vec![step], None);
    }

    pub fn reset_log(&self) {
        self.log_steps(vec![LogStep::Reset], None);
    }

    /// ACL LOG [count]: the newest entries first
    pub fn log_reply(&self, count: usize, resp3: bool) -> Bytes {
        let mut shown = self.log_steps(vec![LogStep::Show { count, resp3 }], None);
        shown.pop().expect("one reply per Show")
    }

    /// runs the steps in order under one lock, so that no other connection's entry lands between
    /// them; the reply of each Show, in order
    pub fn log_steps(
        &self,
        steps: Vec<LogStep>,
        mut budget: Option<&mut ExecReplyBudget>,
    ) -> Vec<Bytes> {
        let now = now_ms();
        let mut log = self.log.lock().expect("acl log");
        let mut shown = Vec::new();
        for step in steps {
            match step {
                LogStep::Deny {
                    reason,
                    context,
                    object,
                    username,
                    client_info,
                } => log.record(reason, context, object, username, client_info, now),
                LogStep::Reset => log.entries.clear(),
                LogStep::Show { count, resp3 } => {
                    let limit = budget
                        .as_ref()
                        .map_or(CLIENT_REPLY_BUDGET, |budget| budget.slot_limit());
                    let reply = log.reply(count, resp3, now, limit);
                    shown.push(match &mut budget {
                        Some(budget) => budget.finish(reply),
                        None => reply,
                    });
                }
            }
        }
        shown
    }
}

/// one step on this node's ACL LOG: an entry, RESET, or a read of the newest `count` entries
pub(crate) enum LogStep {
    Deny {
        reason: &'static str,
        context: &'static str,
        object: Bytes,
        username: Bytes,
        client_info: String,
    },
    Reset,
    Show {
        count: usize,
        resp3: bool,
    },
}

impl DenialLog {
    fn record(
        &mut self,
        reason: &'static str,
        context: &'static str,
        object: Bytes,
        username: Bytes,
        client_info: String,
        now: u64,
    ) {
        // copies: a slice would keep the whole argument, up to 16 MiB, for as long as the entry
        let field =
            |value: &Bytes| Bytes::copy_from_slice(&value[..value.len().min(LOG_FIELD_MAX)]);
        let (object, username) = (field(&object), field(&username));
        let similar = self.entries.iter().position(|e| {
            e.reason == reason
                && e.context == context
                && e.object == object
                && e.username == username
                && now.saturating_sub(e.updated_ms) < LOG_GROUPING_MS
        });
        if let Some(i) = similar {
            let mut entry = self.entries.remove(i).expect("found above");
            entry.count += 1;
            entry.updated_ms = now;
            entry.client_info = client_info;
            self.entries.push_front(entry);
            return;
        }
        let entry_id = self.next_id;
        self.next_id += 1;
        self.entries.push_front(Denial {
            count: 1,
            reason,
            context,
            object,
            username,
            client_info,
            entry_id,
            created_ms: now,
            updated_ms: now,
        });
        self.entries.truncate(LOG_LEN);
    }

    fn reply(&self, count: usize, resp3: bool, now: u64, limit: usize) -> Bytes {
        let shown = self.entries.len().min(count);
        // each line has five fixed or numeric values, five strings and ten constant keys.
        // allow up to twenty digits for each number and every length plus their RESP framing.
        let upper = self.entries.iter().take(shown).fold(24usize, |size, e| {
            size.saturating_add(768)
                .saturating_add(e.reason.len())
                .saturating_add(e.context.len())
                .saturating_add(e.object.len())
                .saturating_add(e.username.len())
                .saturating_add(e.client_info.len())
        });
        if upper > limit {
            return Bytes::from_static(LOCAL_REPLY_TOO_LARGE);
        }
        let mut buf = BytesMut::new();
        encode::array_header(&mut buf, shown);
        for e in self.entries.iter().take(shown) {
            encode::map_header(&mut buf, 10, resp3);
            encode::bulk(&mut buf, b"count");
            encode::integer(&mut buf, e.count as i64);
            for (field, value) in [
                (b"reason".as_slice(), e.reason.as_bytes()),
                (b"context", e.context.as_bytes()),
                (b"object", &e.object),
                (b"username", &e.username),
            ] {
                encode::bulk(&mut buf, field);
                encode::bulk(&mut buf, value);
            }
            encode::bulk(&mut buf, b"age-seconds");
            let age = format!("{:.3}", now.saturating_sub(e.created_ms) as f64 / 1000.0);
            if resp3 {
                buf.extend_from_slice(format!(",{age}\r\n").as_bytes());
            } else {
                encode::bulk(&mut buf, age.as_bytes());
            }
            encode::bulk(&mut buf, b"client-info");
            encode::bulk(&mut buf, e.client_info.as_bytes());
            for (field, value) in [
                (b"entry-id".as_slice(), e.entry_id),
                (b"timestamp-created", e.created_ms),
                (b"timestamp-last-updated", e.updated_ms),
            ] {
                encode::bulk(&mut buf, field);
                encode::integer(&mut buf, value as i64);
            }
        }
        buf.freeze()
    }
}

#[cfg(test)]
impl Acl {
    /// a node whose `default` user needs no password and may run everything, known without a read
    pub fn open() -> Acl {
        Acl::open_at("127.0.0.1:1")
    }

    /// the same with a backend that can check passwords
    pub fn open_at(backend_addr: &str) -> Acl {
        let acl = Acl::with_initial(backend_addr, Vec::new());
        let all = UserFacts {
            on: true,
            nopass: true,
            all_commands: true,
            all_keys: true,
            all_channels: true,
            all_dbs: true,
            selectors: vec![Selector {
                commands: Bytes::from_static(b"+@all"),
                keys: Bytes::from_static(b"~*"),
                databases: Bytes::from_static(b"alldbs"),
                channels: Bytes::from_static(b"&*"),
            }],
            roles: Vec::new(),
        };
        acl.remember(0, Bytes::from_static(b"default"), Some(all));
        acl
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    use super::*;
    use crate::testing::{WAIT, without_timers};

    const GETUSER: &[u8] =
        b"*16\r\n$5\r\nflags\r\n*2\r\n$2\r\non\r\n$6\r\nnopass\r\n$9\r\npasswords\r\n*0\r\n\
$8\r\ncommands\r\n$5\r\n+@all\r\n$4\r\nkeys\r\n$2\r\n~*\r\n$8\r\nchannels\r\n$2\r\n&*\r\n\
$9\r\ndatabases\r\n$6\r\nalldbs\r\n$9\r\nselectors\r\n*0\r\n$5\r\nroles\r\n*0\r\n";

    #[test]
    fn getuser_replies_give_facts() {
        let open = UserFacts::parse(GETUSER).unwrap().unwrap();
        assert!(open.on && open.nopass);
        // a command that names an empty key is not free of the check
        for (line, free) in [
            (&["GET", "k"][..], true),
            (&["SET", "k", ""], true),
            (&["GET", ""], false),
            (&["MSET", "k", "", "", "v"], false),
            (&["SORT", "k", "STORE", ""], false),
            // the client's own line, before its arity is checked: no key is found in it
            (&["GET", "", ""], true),
            (&["MOVE", ""], true),
            (&["COPY", ""], true),
            (&["SET", ""], true),
            (&["MSETEX", ""], true),
            (&["GEORADIUS", ""], true),
            (&["ACL", ""], true),
            (&[""], true),
        ] {
            let argv: Vec<Bytes> = line.iter().copied().map(Bytes::from).collect();
            assert_eq!(open.unrestricted(&argv), free, "{line:?}");
        }
        assert_eq!(open.script_root(), Ok(()));
        let mut ambiguous = open.clone();
        ambiguous.selectors.push(Selector::default());
        assert_eq!(ambiguous.script_root(), Err(DenialReason::Key));
        let mut ambiguous = open;
        ambiguous.roles.push(Bytes::from_static(b"role"));
        assert_eq!(ambiguous.script_root(), Err(DenialReason::Key));
        assert_eq!(UserFacts::parse(b"$-1\r\n"), Some(None));
        assert_eq!(UserFacts::parse(b"-LOADING x\r\n"), None);
        assert_eq!(UserFacts::parse(b"*0\r\n"), None, "fields missing");
        // probe D3: a restricted user (valkey 9.2.2)
        let restricted = b"*16\r\n$5\r\nflags\r\n*1\r\n$2\r\non\r\n$9\r\npasswords\r\n*0\r\n\
$8\r\ncommands\r\n$27\r\n-@all +get +set -@dangerous\r\n$4\r\nkeys\r\n$3\r\n~k*\r\n\
$8\r\nchannels\r\n$2\r\n&*\r\n$9\r\ndatabases\r\n$6\r\nalldbs\r\n$9\r\nselectors\r\n*0\r\n$5\r\nroles\r\n*0\r\n";
        let f = UserFacts::parse(restricted).unwrap().unwrap();
        assert!(f.on && !f.nopass && !f.all_commands && !f.all_keys && f.all_channels);
        assert!(!f.unrestricted(&[Bytes::from_static(b"PING")]));
    }

    #[test]
    fn cache_follows_the_generation() {
        let acl = Acl::with_initial("127.0.0.1:1", Vec::new());
        let facts = Some(UserFacts::default());
        acl.remember(0, Bytes::from_static(b"u"), facts.clone());
        assert_eq!(acl.cached(0, b"u"), Some(facts.clone()));
        acl.changed();
        assert_eq!(acl.cached(0, b"u"), None);
        assert_eq!(acl.cached(1, b"u"), None);
        // read before the change: never cached under the new generation
        acl.remember(0, Bytes::from_static(b"u"), facts.clone());
        assert_eq!(acl.cached(1, b"u"), None);
        acl.remember(1, Bytes::from_static(b"u"), None);
        assert_eq!(acl.cached(1, b"u"), Some(None));
    }

    #[test]
    fn deletions_have_a_bound_and_none_of_them_is_missed() {
        let acl = Acl::with_initial("127.0.0.1:1", Vec::new());
        acl.deleted(vec!["first".into()]);
        for n in 0..DELETIONS {
            acl.deleted(vec![format!("user-{n}").into()]);
        }
        assert!(acl.deletions.lock().unwrap().epochs.len() <= DELETIONS);
        assert!(acl.deleted_since(b"first", 0));
        assert!(acl.deleted_since(b"user-65535", 65536));
        let now = acl.deletion_epoch();
        assert!(!acl.deleted_since(b"user-65535", now));
        assert!(!acl.deleted_since(b"other", now - 1));
    }

    #[test]
    fn denials_are_grouped_newest_first() {
        let acl = Acl::with_initial("127.0.0.1:1", Vec::new());
        let deny = |object: &'static [u8]| {
            acl.deny(
                "key",
                "toplevel",
                Bytes::from_static(object),
                Bytes::from_static(b"alice"),
                "id=1".into(),
            )
        };
        deny(b"a");
        deny(b"b");
        deny(b"a");
        let reply = acl.log_reply(10, false);
        let entries = split_array(&reply).unwrap();
        assert_eq!(entries.len(), 2);
        let first = split_array(entries[0]).unwrap();
        assert_eq!(first.len(), 20);
        assert_eq!(first[1], b":2\r\n", "grouped count");
        assert_eq!(parse_bulk(first[7]), Some(b"a".as_slice()), "object");
        assert_eq!(parse_bulk(first[9]), Some(b"alice".as_slice()), "username");
        assert_eq!(split_array(&acl.log_reply(1, false)).unwrap().len(), 1);
        assert!(acl.log_reply(1, true).starts_with(b"*1\r\n%10\r\n"));
        acl.reset_log();
        assert_eq!(&acl.log_reply(10, false)[..], b"*0\r\n");
    }

    /// a long key or user name is cut to 128 bytes in the log
    #[test]
    fn long_log_fields_are_cut() {
        let acl = Acl::with_initial("127.0.0.1:1", Vec::new());
        acl.deny(
            "key",
            "toplevel",
            Bytes::from(vec![b'k'; 4096]),
            Bytes::from(vec![b'u'; 300]),
            String::new(),
        );
        let reply = acl.log_reply(10, false);
        let entry = split_array(split_array(&reply).unwrap()[0]).unwrap();
        assert_eq!(parse_bulk(entry[7]).unwrap(), [b'k'; LOG_FIELD_MAX]);
        assert_eq!(parse_bulk(entry[9]).unwrap(), [b'u'; LOG_FIELD_MAX]);
        let kept = acl.log.lock().unwrap().entries.pop_front().unwrap();
        for field in [kept.object, kept.username] {
            let memory = field.try_into_mut().expect("shared with nothing");
            assert_eq!(memory.capacity(), LOG_FIELD_MAX, "no more than is shown");
        }
    }

    /// the backend hears one command on a connection of the password check, and it is this one
    async fn hears(stream: &mut TcpStream, name: &str) {
        let mut buf = vec![0; 256];
        let n = stream.read(&mut buf).await.unwrap();
        let heard = String::from_utf8_lossy(&buf[..n]);
        assert!(heard.contains(&format!("\r\n{name}\r\n")), "{heard}");
    }

    /// a new connection of the password check, which has heard that it leads to this process
    async fn reaches(listener: &TcpListener, run_id: &str) -> TcpStream {
        let (mut stream, _) = listener.accept().await.unwrap();
        hears(&mut stream, "INFO").await;
        let info = format!("run_id:{run_id}\r\n");
        let reply = format!("${}\r\n{info}\r\n", info.len());
        stream.write_all(reply.as_bytes()).await.unwrap();
        stream
    }

    async fn listening() -> (TcpListener, Acl) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        (listener, Acl::with_initial(&addr, Vec::new()))
    }

    /// B6: the store can leave the process, or rebuild its ACL, between the question and the answer. a no
    /// is then worth as little as a yes
    #[tokio::test]
    async fn an_answer_from_before_an_open_is_dropped() {
        for reply in ["+OK\r\n", "-WRONGPASS invalid\r\n"] {
            for next in [None, Some("one"), Some("two")] {
                let (listener, acl) = listening().await;
                acl.verified(Some("one"));
                let backend = async {
                    let mut stream = reaches(&listener, "one").await;
                    hears(&mut stream, "AUTH").await;
                    acl.verified(next);
                    stream.write_all(reply.as_bytes()).await.unwrap();
                    stream
                };
                let check = acl.check_password(b"vr:alice", b"fixture");
                let both = async { tokio::join!(check, backend) };
                let (judged, _stream) = timeout(WAIT, both).await.unwrap();
                assert!(judged.is_err(), "{reply:?}, then {next:?}: {judged:?}");
            }
        }
    }

    /// B6: no verified process, no verdict. another process at the address gets no password, and the
    /// store hears of it until it has opened that one
    #[tokio::test]
    async fn only_the_verified_process_judges_a_password() {
        let (listener, acl) = listening().await;
        let check = || timeout(WAIT, acl.check_password(b"vr:alice", b"fixture"));
        let moved = async || {
            tokio::select! {
                biased;
                () = acl.backend_moved() => true,
                () = std::future::ready(()) => false,
            }
        };
        assert!(check().await.unwrap().is_err(), "nothing is verified");
        assert!(!moved().await);

        acl.verified(Some("one"));
        let (judged, mut stream) = tokio::join!(check(), reaches(&listener, "two"));
        let failure = judged.unwrap().unwrap_err();
        assert!(failure.to_string().contains("another process"), "{failure}");
        assert_eq!(stream.read(&mut [0; 16]).await.unwrap(), 0, "no password");
        assert!(moved().await);

        acl.verified(None);
        assert!(!moved().await, "the store opens it");
        acl.verified(Some("two"));
        assert!(!moved().await);
        let backend = async {
            let mut stream = reaches(&listener, "two").await;
            hears(&mut stream, "AUTH").await;
            stream.write_all(b"+OK\r\n").await.unwrap();
            stream
        };
        let (judged, _stream) = tokio::join!(check(), backend);
        assert!(judged.unwrap().unwrap());
    }

    /// B6: no number of closed connections ends a check, only its deadline does
    #[tokio::test]
    async fn a_backend_that_closes_for_ever_ends_a_check_at_its_deadline() {
        let (listener, acl) = listening().await;
        acl.verified(Some("one"));
        let mut questions = 0;
        let closes = async {
            loop {
                let mut stream = reaches(&listener, "one").await;
                hears(&mut stream, "AUTH").await;
                questions += 1;
            }
        };
        let started = std::time::Instant::now();
        let failure = tokio::select! {
            judged = timeout(WAIT, acl.check_password(b"vr:alice", b"fixture")) => judged,
            () = closes => unreachable!(),
        };
        let failure = failure.expect("it has a deadline").unwrap_err();
        assert!(failure.to_string().contains("timed out"), "{failure}");
        assert!(started.elapsed() >= CHECK_TIMEOUT);
        // a pause of 10 ms lies between two of them
        assert!((10..=501).contains(&questions), "{questions}");
    }

    /// a backend that takes the AUTH of a password check and never answers fails that check
    /// at the timeout (LOADING at the client) instead of holding every sign-in of the node; the next
    /// check opens a fresh connection
    #[tokio::test]
    async fn a_stalled_password_check_times_out() {
        let (listener, acl) = listening().await;
        acl.verified(Some("one"));
        without_timers(async {
            let guard = CHECK_TIMEOUT + Duration::from_millis(10);
            let check = timeout(guard, acl.check_password(b"vr:alice", b"fixture"));
            let stall = async {
                let mut stream = reaches(&listener, "one").await;
                hears(&mut stream, "AUTH").await;
                tokio::time::advance(guard + Duration::from_millis(1)).await;
                stream
            };
            let (result, _stalled) = tokio::join!(check, stall);
            let failure = result.expect("the check itself gives up").unwrap_err();
            assert!(failure.to_string().contains("timed out"), "{failure}");
            let answers = async {
                let mut stream = reaches(&listener, "one").await;
                hears(&mut stream, "AUTH").await;
                stream.write_all(b"+OK\r\n").await.unwrap();
                stream
            };
            let check = acl.check_password(b"vr:alice", b"fixture");
            let (judged, _stream) = tokio::join!(check, answers);
            assert!(judged.unwrap(), "on a second connection");
        })
        .await;
    }

    /// checks queued behind a stalled one each give up within one CHECK_TIMEOUT of their
    /// start, their wait for the connection included, instead of one timeout per check ahead
    #[tokio::test]
    async fn queued_password_checks_share_one_bound() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                // no connection gets an answer
                tokio::spawn(async move {
                    let _stream = stream;
                    std::future::pending::<()>().await;
                });
            }
        });
        let acl = std::sync::Arc::new(Acl::with_initial(&addr, Vec::new()));
        acl.verified(Some("one"));
        // only the bounds of the checks move this clock, not a busy host
        tokio::time::pause();
        let started = tokio::time::Instant::now();
        let checks = (0..3).map(|_| {
            let acl = acl.clone();
            tokio::spawn(async move { acl.check_password(b"vr:alice", b"fixture").await })
        });
        for check in checks.collect::<Vec<_>>() {
            assert!(check.await.unwrap().is_err());
        }
        let took = started.elapsed();
        assert!(
            took < 2 * CHECK_TIMEOUT,
            "three queued checks took {took:?}"
        );
    }

    /// GETUSER: every selector, root first, and the roles; GETROLE: a missing role grants nothing.
    /// each selector is judged alone
    #[test]
    fn the_selectors_of_a_user_and_a_role_are_read() {
        let sorts = |s: &Selector| {
            let sort = ["SORT", "a", "GET", "b*"].map(Bytes::from);
            s.sorts_every_key(0, &sort, false)
        };
        let mut buf = BytesMut::new();
        encode::array_header(&mut buf, 6);
        for (field, value) in [
            ("commands", "-@all +sort"),
            ("keys", "%R~*"),
            ("databases", "alldbs"),
        ] {
            encode::bulk(&mut buf, field.as_bytes());
            encode::bulk(&mut buf, value.as_bytes());
        }
        let selector_map = buf;
        let mut user = BytesMut::new();
        encode::array_header(&mut user, 16);
        encode::bulk(&mut user, b"flags");
        encode::array_header(&mut user, 0);
        for (field, value) in [
            ("passwords", None),
            ("commands", Some("-@all +get")),
            ("keys", Some("~a*")),
            ("channels", Some("")),
            ("databases", Some("alldbs")),
        ] {
            encode::bulk(&mut user, field.as_bytes());
            match value {
                Some(v) => encode::bulk(&mut user, v.as_bytes()),
                None => encode::array_header(&mut user, 0),
            }
        }
        encode::bulk(&mut user, b"selectors");
        encode::array_header(&mut user, 1);
        user.extend_from_slice(&selector_map);
        encode::bulk(&mut user, b"roles");
        encode::array_header(&mut user, 2);
        encode::bulk(&mut user, b"r1");
        encode::bulk(&mut user, b"r2");
        let facts = UserFacts::parse(&user).unwrap().unwrap();
        assert_eq!(facts.selectors.len(), 2);
        assert!(!sorts(&facts.selectors[0]));
        assert!(sorts(&facts.selectors[1]));
        assert_eq!(
            facts.roles,
            [Bytes::from_static(b"r1"), Bytes::from_static(b"r2")]
        );
        assert_eq!(Selector::of_role(b"$-1\r\n"), Some(Vec::new()));
        assert_eq!(Selector::of_role(b"-LOADING x\r\n"), None);
        let mut role = BytesMut::new();
        encode::array_header(&mut role, 12);
        role.extend_from_slice(&selector_map[4..]);
        encode::bulk(&mut role, b"channels");
        encode::bulk(&mut role, b"");
        encode::bulk(&mut role, b"selectors");
        encode::array_header(&mut role, 0);
        encode::bulk(&mut role, b"users");
        encode::array_header(&mut role, 0);
        let role = Selector::of_role(&role).unwrap();
        assert_eq!(role.len(), 1);
        assert!(sorts(&role[0]));
    }
}
