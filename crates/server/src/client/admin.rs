//! CLIENT commands that describe or control the proxy connection (decisions B5).

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fmt::Write;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;

use anyhow::Result as AnyResult;
use bytes::{Bytes, BytesMut};
use valkeyraft_cmd::{ClientSub, parse_i64};
use valkeyraft_proto::CLIENT_DBS;

use super::auth::Lookup;
use super::{OK, Session, bulk_encoded_len, error};
use crate::pinned::Subscription;

pub(crate) const CLIENT_REPLY_BUDGET: usize = 32 * 1024 * 1024;
pub(crate) const LOCAL_REPLY_TOO_LARGE: &[u8] = b"-ERR local reply exceeds size limit\r\n";

#[derive(Clone, Default)]
pub(super) struct Registry(Arc<Mutex<BTreeMap<i64, Info>>>);

struct Registration {
    registry: Registry,
    id: i64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let _removed = self.registry.0.lock().unwrap().remove(&self.id);
    }
}

#[derive(Default)]
pub(super) struct State {
    registration: Option<Registration>,
    stats: Stats,
    redirect_capable: bool,
    pub(super) replies: Replies,
    pub(super) executing: Option<(usize, usize, usize)>,
    pub(super) received: usize,
    pub(super) sent: usize,
    pub(super) executed: usize,
}

impl State {
    pub(super) fn register(&mut self, registry: &Registry, id: i64, fd: i32) {
        self.stats.fd = fd;
        self.registration = Some(Registration {
            registry: registry.clone(),
            id,
        });
    }

    pub(super) fn reset(&mut self) {
        self.replies = Replies {
            skip: self.replies.skip,
            ..Replies::default()
        };
    }
}

#[derive(Default)]
pub(super) struct Replies {
    off: bool,
    skip: bool,
    skip_next: bool,
}

impl Replies {
    pub(super) fn enabled(&self) -> bool {
        !self.off && !self.skip
    }

    pub(super) fn enable(&mut self) {
        *self = Self::default();
    }

    fn set(&mut self, mode: &[u8]) -> Bytes {
        if mode.eq_ignore_ascii_case(b"on") {
            self.enable();
            OK
        } else if mode.eq_ignore_ascii_case(b"off") {
            self.off = true;
            Bytes::new()
        } else if mode.eq_ignore_ascii_case(b"skip") {
            self.skip_next = !self.off;
            Bytes::new()
        } else {
            error("ERR syntax error")
        }
    }

    pub(super) fn finish_command(&mut self) -> bool {
        let skipped = std::mem::replace(&mut self.skip, std::mem::take(&mut self.skip_next));
        !self.off && !skipped
    }
}

#[derive(Clone)]
struct Stats {
    created: Instant,
    active: Instant,
    fd: i32,
    query_bytes: usize,
    query_free: usize,
    argv_bytes: usize,
    command: Bytes,
}

impl Default for Stats {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            created: now,
            active: now,
            fd: -1,
            query_bytes: 0,
            query_free: 0,
            argv_bytes: 0,
            command: Bytes::from_static(b"NULL"),
        }
    }
}

#[derive(Clone)]
struct Info {
    id: i64,
    peer: SocketAddr,
    local_addr: SocketAddr,
    name: Bytes,
    db: u8,
    resp3: bool,
    user: Bytes,
    lib_name: Bytes,
    lib_version: Bytes,
    redirect_capable: bool,
    transaction: Option<(usize, usize)>,
    watches: usize,
    stats: Stats,
    received: usize,
    sent: usize,
    executed: usize,
    monitoring: bool,
    subscriptions: (usize, usize, usize),
    pin: Option<Weak<Subscription>>,
    tracking: Option<super::tracking::CacheMode>,
    redir: i64,
}

impl Info {
    fn flags(&self) -> String {
        let mut flags = String::new();
        if self.monitoring {
            flags.push('O');
        }
        if self.subscriptions != (0, 0, 0) {
            flags.push('P');
        }
        if self.transaction.is_some() {
            flags.push('x');
        }
        if self.tracking.is_some() {
            flags.push('t');
        }
        if self.tracking == Some(super::tracking::CacheMode::Broadcast) {
            flags.push('B');
        }
        if self
            .pin
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|pin| pin.redirect_broken())
        {
            flags.push('R');
        }
        if flags.is_empty() {
            flags.push('N');
        }
        flags
    }

    fn line(&self, now: Instant) -> Line<'_> {
        let (oll, omem) = self
            .pin
            .as_ref()
            .and_then(Weak::upgrade)
            .map_or((0, 0), |output| {
                (output.output.queued(), output.account.held())
            });
        Line {
            info: self,
            age: now.duration_since(self.stats.created).as_secs(),
            idle: now.duration_since(self.stats.active).as_secs(),
            flags: self.flags(),
            oll,
            omem,
        }
    }
}

struct Line<'a> {
    info: &'a Info,
    age: u64,
    idle: u64,
    flags: String,
    oll: usize,
    omem: usize,
}

impl fmt::Display for Line<'_> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            info,
            age,
            idle,
            flags,
            oll,
            omem,
        } = self;
        let Stats {
            fd,
            query_bytes,
            query_free,
            argv_bytes,
            command,
            ..
        } = &info.stats;
        let (sub, psub, ssub) = info.subscriptions;
        let capa = if info.redirect_capable { "r" } else { "" };
        let (multi, multi_mem) = info
            .transaction
            .map_or((-1, 0), |(n, bytes)| (n as i64, bytes));
        let name = ClientText(&info.name);
        let user = ClientText(&info.user);
        let lib_name = ClientText(&info.lib_name);
        let lib_ver = ClientText(&info.lib_version);
        let cmd = ClientText(command);
        let resp = if info.resp3 { 3 } else { 2 };
        let tot_mem =
            size_of::<Session>() + query_bytes + query_free + multi_mem + argv_bytes + omem;
        writeln!(
            output,
            "id={} addr={} laddr={} fd={fd} name={name} age={age} idle={idle} flags={flags} capa={capa} \
             db={} sub={sub} psub={psub} ssub={ssub} multi={multi} watch={} qbuf={query_bytes} qbuf-free={query_free} \
             argv-mem={argv_bytes} multi-mem={multi_mem} rbs=0 rbp=0 obl=0 oll={oll} omem={omem} tot-mem={tot_mem} \
             events=r cmd={cmd} user={user} redir={} resp={resp} lib-name={lib_name} lib-ver={lib_ver} \
             tot-net-in={} tot-net-out={} tot-cmds={}",
            info.id,
            info.peer,
            info.local_addr,
            info.db,
            info.watches,
            info.redir,
            info.received,
            info.sent,
            info.executed,
        )
    }
}

struct ClientText<'a>(&'a [u8]);

impl fmt::Display for ClientText<'_> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        for chunk in self.0.utf8_chunks() {
            output.write_str(chunk.valid())?;
            if !chunk.invalid().is_empty() {
                output.write_char(char::REPLACEMENT_CHARACTER)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Normal,
    Pubsub,
    Replication,
}

#[derive(Default)]
struct Fields {
    kind: Option<Kind>,
    user: Option<Bytes>,
    name: Option<Bytes>,
    addr: Option<Bytes>,
    laddr: Option<Bytes>,
    ip: Option<Bytes>,
    db: Option<u8>,
    flags: Option<u32>,
    capa: Option<bool>,
    lib_name: Option<Bytes>,
    lib_ver: Option<Bytes>,
}

impl Fields {
    fn matches(&self, line: &Line<'_>, include: bool) -> bool {
        let info = line.info;
        let kind = if info.subscriptions == (0, 0, 0) {
            Kind::Normal
        } else {
            Kind::Pubsub
        };
        self.kind.is_none_or(|v| (kind == v) == include)
            && self
                .user
                .as_deref()
                .is_none_or(|v| (info.user.as_ref() == v) == include)
            && self
                .name
                .as_deref()
                .is_none_or(|v| named(&info.name, v) == include)
            && self
                .addr
                .as_deref()
                .is_none_or(|v| (info.peer.to_string().as_bytes() == v) == include)
            && self
                .laddr
                .as_deref()
                .is_none_or(|v| (info.local_addr.to_string().as_bytes() == v) == include)
            && self.ip.as_deref().is_none_or(|v| {
                (info.peer.port() != 0 && info.peer.ip().to_string().as_bytes() == v) == include
            })
            && self.db.is_none_or(|v| (info.db == v) == include)
            && self.flags.is_none_or(|v| {
                // Valkey displays O for monitors, which also match the replica flag S.
                let flags = line.flags.bytes().chain(info.monitoring.then_some(b'S'));
                let mask = flag_mask(flags).expect("known client flags");
                (mask & v == v) == include
            })
            && self
                .capa
                .is_none_or(|v| (!v || info.redirect_capable) == include)
            && self
                .lib_name
                .as_deref()
                .is_none_or(|v| named(&info.lib_name, v) == include)
            && self
                .lib_ver
                .as_deref()
                .is_none_or(|v| named(&info.lib_version, v) == include)
    }
}

fn named(actual: &[u8], expected: &[u8]) -> bool {
    !actual.is_empty() && actual == expected
}

fn flag_mask(flags: impl IntoIterator<Item = u8>) -> Option<u32> {
    const FLAGS: &[u8] = b"OSMPxbtRBdcuAUreThIiEHN";
    flags.into_iter().try_fold(0, |mask, flag| {
        FLAGS
            .iter()
            .position(|&v| v == flag)
            .map(|bit| mask | 1 << bit)
    })
}

#[derive(Default)]
pub(super) struct ListFilters {
    include: Fields,
    exclude: Fields,
    ids: Option<HashSet<i64>>,
    excluded_ids: HashSet<i64>,
    skipme: bool,
    max_age: u64,
    idle: u64,
}

impl ListFilters {
    pub(super) fn parse(mut args: &[Bytes]) -> Result<Self, Bytes> {
        if args.len() == 1 {
            return Err(error("ERR syntax error"));
        }
        let mut filters = Self::default();
        while let Some((option, tail)) = args.split_first() {
            args = tail;
            if option.len() > b"not-lib-name".len() {
                return Err(error("ERR syntax error"));
            }
            let option = option.to_ascii_lowercase();
            let positive = !option.starts_with(b"not-");
            let name = option.strip_prefix(b"not-").unwrap_or(&option);
            let fields = if positive {
                &mut filters.include
            } else {
                &mut filters.exclude
            };
            if name == b"id" {
                let ids = if positive {
                    filters.ids.get_or_insert_with(HashSet::new)
                } else {
                    &mut filters.excluded_ids
                };
                while let Some((id, tail)) = args.split_first() {
                    let Some(id) = parse_i64(id) else {
                        break;
                    };
                    if id < 1 {
                        return Err(error("ERR client-id should be greater than 0"));
                    }
                    ids.insert(id);
                    args = tail;
                }
                continue;
            }
            let Some((value, tail)) = args.split_first() else {
                return Err(error("ERR syntax error"));
            };
            args = tail;
            match name {
                b"type" => {
                    fields.kind = Some(if value.eq_ignore_ascii_case(b"normal") {
                        Kind::Normal
                    } else if value.eq_ignore_ascii_case(b"pubsub") {
                        Kind::Pubsub
                    } else if [b"primary".as_slice(), b"master", b"replica", b"slave"]
                        .iter()
                        .any(|v| value.eq_ignore_ascii_case(v))
                    {
                        Kind::Replication
                    } else {
                        return Err(filter_error("Unknown client type '", value, "'"));
                    });
                }
                b"user" => fields.user = Some(value.clone()),
                b"name" => fields.name = Some(value.clone()),
                b"addr" => fields.addr = Some(value.clone()),
                b"laddr" => fields.laddr = Some(value.clone()),
                b"ip" => fields.ip = Some(value.clone()),
                b"lib-name" => fields.lib_name = Some(value.clone()),
                b"lib-ver" => fields.lib_ver = Some(value.clone()),
                b"flags" => {
                    let Some(mask) = flag_mask(value.iter().copied()) else {
                        let message = if positive {
                            "Unknown flags found in the provided filter: "
                        } else {
                            "Unknown flags found in the NOT-FLAGS filter: "
                        };
                        return Err(filter_error(message, value, ""));
                    };
                    fields.flags = Some(mask);
                }
                b"capa" => {
                    if !value.iter().all(|&c| c == b'r') {
                        let message = if positive {
                            "Unknown capa found in the provided filter: "
                        } else {
                            "Unknown capa found in the NOT-CAPA filter: "
                        };
                        return Err(filter_error(message, value, ""));
                    }
                    fields.capa = Some(!value.is_empty());
                }
                b"db" => {
                    let label = if positive { "DB" } else { "NOT-DB" };
                    let Some(db) = parse_i64(value).and_then(|n| i32::try_from(n).ok()) else {
                        return Err(error(&format!(
                            "ERR {label} is not an integer or out of range"
                        )));
                    };
                    if !(0..i32::from(CLIENT_DBS)).contains(&db) {
                        return Err(error(&format!(
                            "ERR {label} number should be between 0 and {}",
                            CLIENT_DBS - 1
                        )));
                    }
                    fields.db = Some(db as u8);
                }
                b"skipme" if positive => {
                    if value.eq_ignore_ascii_case(b"yes") {
                        filters.skipme = true;
                    } else if value.eq_ignore_ascii_case(b"no") {
                        filters.skipme = false;
                    } else {
                        return Err(error("ERR syntax error"));
                    }
                }
                b"maxage" if positive => filters.max_age = positive_seconds("maxage", value)?,
                b"idle" if positive => filters.idle = positive_seconds("idle", value)?,
                _ => return Err(error("ERR syntax error")),
            }
        }
        Ok(filters)
    }

    fn users(&self) -> impl Iterator<Item = &Bytes> {
        let positive = self.include.user.as_ref();
        let negative = self
            .exclude
            .user
            .as_ref()
            .filter(|user| Some(*user) != positive);
        positive.into_iter().chain(negative)
    }

    fn selects_id(&self, id: i64, own: i64) -> bool {
        !(self.skipme && id == own || self.excluded_ids.contains(&id))
            && self.ids.as_ref().is_none_or(|ids| ids.contains(&id))
    }

    fn matches(&self, line: &Line<'_>) -> bool {
        line.age >= self.max_age
            && line.idle >= self.idle
            && self.include.matches(line, true)
            && self.exclude.matches(line, false)
    }
}

fn positive_seconds(name: &str, value: &[u8]) -> Result<u64, Bytes> {
    match parse_i64(value) {
        Some(n) if n > 0 => Ok(n as u64),
        Some(_) => Err(error(&format!("ERR {name} should be greater than 0"))),
        None => Err(error(&format!(
            "ERR {name} is not an integer or out of range"
        ))),
    }
}

fn filter_error(prefix: &str, value: &[u8], suffix: &str) -> Bytes {
    let value = String::from_utf8_lossy(&value[..value.len().min(128)]).replace(['\r', '\n'], " ");
    error(&format!("ERR {prefix}{value}{suffix}"))
}

struct LineSize(usize);

impl Write for LineSize {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.0 = self.0.checked_sub(text.len()).ok_or(fmt::Error)?;
        Ok(())
    }
}

fn lines_reply(lines: &[Line<'_>], resp3: bool, limit: usize) -> Bytes {
    let limit_error = Bytes::from_static(LOCAL_REPLY_TOO_LARGE);
    let mut size = LineSize(limit);
    for line in lines {
        if write!(size, "{line}").is_err() {
            return limit_error;
        }
    }
    // Measure the same immutable lines both times and allocate the complete frame once.
    let payload = limit - size.0 + if resp3 { b"txt:".len() } else { 0 };
    let encoded = bulk_encoded_len(payload);
    if encoded > limit {
        return limit_error;
    }
    let mut output = String::with_capacity(encoded);
    if resp3 {
        write!(output, "={payload}\r\ntxt:").expect("writing to a String cannot fail");
    } else {
        write!(output, "${payload}\r\n").expect("writing to a String cannot fail");
    }
    for line in lines {
        write!(output, "{line}").expect("writing to a String cannot fail");
    }
    output.push_str("\r\n");
    debug_assert_eq!(output.len(), encoded);
    Bytes::from(output)
}

impl Session {
    pub(super) fn note_command(&mut self, argv: &[Bytes], incoming: &BytesMut) {
        let stats = &mut self.admin.stats;
        stats.active = Instant::now();
        stats.query_bytes = incoming.len();
        stats.query_free = incoming.capacity() - incoming.len();
        stats.argv_bytes = argv.iter().map(Bytes::len).sum();
        stats.command = Bytes::from_static(b"NULL");
        self.refresh_client_info();
    }

    pub(super) fn record_command(&mut self, argv: &[Bytes]) {
        if let Some(command) = valkeyraft_cmd::command_identity(argv) {
            self.admin.stats.command = command;
        }
    }

    pub(super) fn clear_command_args(&mut self) {
        self.admin.stats.argv_bytes = 0;
    }

    pub(super) fn refresh_client_info(&self) {
        if let Some(registered) = &self.admin.registration {
            let info = self.list_info();
            let _previous = registered.registry.0.lock().unwrap().insert(self.id, info);
        }
    }

    pub(super) fn redirect_target(&self, id: i64) -> Option<Arc<Subscription>> {
        let registration = self.admin.registration.as_ref()?;
        registration
            .registry
            .0
            .lock()
            .unwrap()
            .get(&id)?
            .pin
            .as_ref()?
            .upgrade()
    }

    pub(super) fn client_admin(&mut self, sub: ClientSub, args: &[Bytes]) -> Bytes {
        match sub {
            ClientSub::Capa => {
                self.admin.redirect_capable |=
                    args.iter().any(|arg| arg.eq_ignore_ascii_case(b"redirect"));
                OK
            }
            ClientSub::Info => self.client_info_reply(CLIENT_REPLY_BUDGET),
            ClientSub::Reply => self.admin.replies.set(&args[0]),
            _ => unreachable!("other CLIENT commands have separate handlers"),
        }
    }

    pub(super) fn client_info_reply(&self, limit: usize) -> Bytes {
        lines_reply(&[self.list_info().line(Instant::now())], self.resp3, limit)
    }

    pub(super) async fn prepare_client_list(
        &mut self,
        args: &[Bytes],
    ) -> AnyResult<Result<ListFilters, Bytes>> {
        let filters = match ListFilters::parse(args) {
            Ok(filters) => filters,
            Err(reply) => return Ok(Err(reply)),
        };
        for user in filters.users() {
            match self.facts(user).await? {
                Lookup::Found(_) => {}
                Lookup::Missing => return Ok(Err(filter_error("No such user '", user, "'"))),
                Lookup::Unavailable(reply) => return Ok(Err(reply)),
            }
        }
        Ok(Ok(filters))
    }

    fn list_info(&self) -> Info {
        let mut watches = self.watch.len();
        let mut transaction = self.txn.as_ref().map(|txn| (txn.args.len(), txn.bytes));
        if let Some((n, bytes, watched)) = self.admin.executing {
            transaction = Some((n, bytes));
            watches = watched;
        }
        Info {
            id: self.id,
            peer: self.peer,
            local_addr: self.local_addr,
            name: self.name.clone(),
            db: self.db,
            resp3: self.resp3,
            user: self.auth.user.clone(),
            lib_name: self.lib_name.clone(),
            lib_version: self.lib_version.clone(),
            redirect_capable: self.admin.redirect_capable,
            transaction,
            watches,
            stats: self.admin.stats.clone(),
            received: self.admin.received,
            sent: self.admin.sent,
            executed: self.admin.executed,
            monitoring: self.monitor.is_some(),
            subscriptions: self
                .pubsub
                .pin
                .as_ref()
                .map_or((0, 0, 0), |pin| pin.subscription().counts()),
            pin: self
                .pubsub
                .pin
                .as_ref()
                .map(|pin| pin.subscription())
                .or(self.monitor.as_ref())
                .or(Some(&self.output))
                .map(Arc::downgrade),
            tracking: self.tracking.mode,
            redir: self.redirect_id(),
        }
    }

    pub(super) fn render_client_list(&self, filters: &ListFilters, limit: usize) -> Bytes {
        let Some(registered) = &self.admin.registration else {
            return lines_reply(&[], self.resp3, limit);
        };
        let own = self.list_info();
        let snapshots = {
            let registry = registered.registry.0.lock().unwrap();
            // IDs are assigned in connection order. Walk this bounded registry once,
            // with constant-time ID predicates and shared metadata in each snapshot.
            registry
                .values()
                .filter(|info| filters.selects_id(info.id, own.id))
                .cloned()
                .collect::<Vec<_>>()
        };
        let now = Instant::now();
        let lines = snapshots
            .iter()
            .map(|info| if info.id == own.id { &own } else { info })
            .map(|info| info.line(now))
            .filter(|line| filters.matches(line))
            .collect::<Vec<_>>();
        lines_reply(&lines, self.resp3, limit)
    }
}

#[cfg(test)]
mod tests;
