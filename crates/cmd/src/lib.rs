//! valkeyraft-cmd: the fail-closed route table, key extraction and origin-side
//! normalisation of client commands (docs/decisions.md sections 3 and 4).

use std::cmp::Ordering;

use bytes::Bytes;

pub mod acl;
#[cfg(feature = "admission-fixtures")]
#[doc(hidden)]
pub mod admission_fixtures;
mod block;
mod deadline;
mod glob;
mod normalize;
#[cfg(any(test, feature = "admission-fixtures"))]
#[path = "../tests/options/cases.rs"]
mod option_cases;
mod options;
mod reply;
pub mod script;
pub mod spop;
mod table;

use options::Options;

pub use acl::{AclSub, redact};
pub use block::{Blocking, KeyType, blocking};
pub use deadline::{DeadlineEffect, deadline_effect};
pub use glob::covers;
pub use normalize::{CmdError, Command, Normalized, ReplyPick, normalize};
pub use reply::{ReplyHelper, UnusedReply, reply_elements, unused_reply};
pub use script::ScriptCmd;

/// what the proxy does with a client command
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    /// ordered through the log; build the entry with [normalize]
    Write,
    /// served by the local backend read pool, verbatim
    Read,
    /// answered by the proxy itself
    Local(LocalCmd),
    /// transaction control, queued in the proxy
    Txn(TxnCmd),
    /// scripting (docs/decisions.md B3): permission check and registry lookups in the proxy, then
    /// ordered or read like a write or a read
    Script(ScriptCmd),
    /// waits in the proxy outside MULTI (docs/decisions.md B2); check it with [blocking]
    Block(BlockCmd),
    /// answered with an error, never sent to a backend
    Reject(Reject),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalCmd {
    Monitor,
    Ping,
    Echo,
    Hello,
    /// already validated: 0..=15
    Select(u8),
    Quit,
    Reset,
    Client(ClientSub),
    Ring,
    /// AUTH, checked by the proxy against the backend ACL (decisions B6)
    Auth,
    /// ACL subcommands other than the ordered SETUSER and DELUSER
    Acl(AclSub),
    Watch,
    Unwatch,
    /// SUBSCRIBE, PSUBSCRIBE, SSUBSCRIBE and their UNSUBSCRIBE forms: answered by the client's own
    /// pinned backend connection (decisions B4)
    Subscribe,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientSub {
    SetName,
    GetName,
    Id,
    SetInfo,
    Info,
    Capa,
    List,
    Reply,
    Tracking,
    Caching,
    GetRedir,
    TrackingInfo,
}

/// a command that can wait for other clients' writes
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockCmd {
    /// BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BLMPOP, BZPOPMIN, BZPOPMAX, BZMPOP: an ordered pop
    Pop,
    /// XREAD BLOCK: a local read on every wake-up
    XRead,
    /// WAIT numreplicas timeout
    Wait,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnCmd {
    Multi,
    Exec,
    Discard,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reject {
    pub reason: RejectKind,
    /// client-facing error text without the leading '-'
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectKind {
    /// unknown command or subcommand, wrong arity, or a proxy error reported before ACL checks
    Invalid,
    /// invalid argument reported after ACL checks, or as an EXEC error element
    InvalidArgument,
    /// well-formed, but not run in the subscribed state of RESP2; same text as valkey
    Subscribed,
    /// not supported by this build
    NotSupportedYet,
    /// never supported (docs/decisions.md section 4)
    ByDesign,
}

pub(crate) struct Cmd {
    pub(crate) name: &'static str,
    pub(crate) arity: i16,
    pub(crate) class: Class,
    pub(crate) keys: &'static [Spec],
}

#[derive(Clone, Copy)]
pub(crate) enum Class {
    Write,
    Read,
    Local,
    Txn,
    Script,
    Block,
    Design(&'static str),
    Sub(&'static [Cmd]),
}

/// a valkey key spec: where the search for keys begins, and how keys are found from there
pub(crate) type Spec = (Begin, Find);

#[derive(Clone, Copy)]
pub(crate) enum Begin {
    Index(i64),
    /// keyword, startfrom (negative: search backwards from the end)
    Keyword(&'static str, i64),
}

#[derive(Clone, Copy)]
pub(crate) enum Find {
    /// lastkey (relative to the first key; negative: from the end), keystep, limit
    Range(i64, i64, i64),
    /// keynumidx, firstkey (both relative to the begin index), keystep
    Keynum(i64, i64, i64),
}

pub(crate) const NOT_INT: &str = "ERR value is not an integer or out of range";
pub(crate) const SYNTAX: &str = "ERR syntax error";
const DB_RANGE: &str = "ERR DB index is out of range";
pub(crate) const NOT_SUPPORTED_YET: &str = "ERR not supported yet";

/// routes a client command; case-insensitive, subcommand-aware, arity-checked
pub fn route(argv: &[Bytes]) -> Route {
    route_client(argv, false)
}

fn route_client(argv: &[Bytes], queued: bool) -> Route {
    match resolve(argv) {
        Ok((parent, cmd)) => match options_of(argv, parent, cmd) {
            Ok(options) => classify(argv, parent, cmd, &options),
            // ordinary syntax errors are reported at EXEC, by normalization.
            Err(r) if queued && r.reason == RejectKind::InvalidArgument => {
                classify(argv, parent, cmd, &Options::None)
            }
            Err(r) => Route::Reject(r),
        },
        Err(r) => Route::Reject(r),
    }
}

/// canonical command identity for connection metadata. no argument bytes enter the result.
pub fn command_identity(argv: &[Bytes]) -> Option<Bytes> {
    let (parent, cmd) = resolve(argv).ok()?;
    if let Some(parent) = parent.filter(|parent| matches!(parent.name, "acl" | "client")) {
        return Some(Bytes::from(fullname(Some(parent), cmd)));
    }
    if cmd.name == "ring" {
        return Some(Bytes::from_static(match argv.get(1)?.as_ref() {
            name if name.eq_ignore_ascii_case(b"info") => b"ring|info",
            name if name.eq_ignore_ascii_case(b"sync") => b"ring|sync",
            name if name.eq_ignore_ascii_case(b"mode") => b"ring|mode",
            name if name.eq_ignore_ascii_case(b"debug") => b"ring|debug",
            name if name.eq_ignore_ascii_case(b"backup") => b"ring|backup",
            name if name.eq_ignore_ascii_case(b"members") => b"ring|members",
            name if name.eq_ignore_ascii_case(b"add") => b"ring|add",
            name if name.eq_ignore_ascii_case(b"promote") => b"ring|promote",
            name if name.eq_ignore_ascii_case(b"remove") => b"ring|remove",
            name if name.eq_ignore_ascii_case(b"addr") => b"ring|addr",
            _ => return None,
        }));
    }
    Some(Bytes::from_static(parent.unwrap_or(cmd).name.as_bytes()))
}

/// whether the declared key count can grow with the argument list
pub fn variable_keys(argv: &[Bytes]) -> bool {
    resolve(argv).is_ok_and(|(_, cmd)| {
        cmd.name == "xread"
            || cmd.keys.iter().any(|(_, find)| {
                matches!(find, Find::Keynum(..))
                    || matches!(find, Find::Range(last, ..) if *last < 0)
            })
    })
}

/// routes a command queued inside MULTI. a replicated transaction never carries a command the
/// backend can refuse at queue time for configuration reasons (EXECABORT on every node, A5): DEBUG
/// is protected by enable-debug-command, and COMMAND checks its subcommand there. a blocking
/// command is queued like its write or read and never blocks there (B2)
pub fn route_queued(argv: &[Bytes]) -> Route {
    match route_client(argv, true) {
        Route::Local(LocalCmd::Monitor) => Route::Reject(invalid(
            "ERR Command 'monitor' not allowed inside a transaction".into(),
        )),
        Route::Local(LocalCmd::Client(ClientSub::Reply)) => Route::Reject(invalid(
            "ERR Command 'client|reply' not allowed inside a transaction".into(),
        )),
        Route::Local(LocalCmd::Client(ClientSub::Tracking)) => Route::Reject(invalid(
            "ERR CLIENT TRACKING must be sent outside MULTI".into(),
        )),
        Route::Block(BlockCmd::Pop | BlockCmd::Wait) => Route::Write,
        Route::Block(BlockCmd::XRead) => Route::Read,
        Route::Local(LocalCmd::Watch) => Route::Reject(invalid(
            "ERR Command 'watch' not allowed inside a transaction".into(),
        )),
        Route::Read if eq(&argv[0], "debug") => Route::Reject(Reject {
            reason: RejectKind::NotSupportedYet,
            message: "ERR DEBUG inside MULTI is not supported".into(),
        }),
        Route::Read if eq(&argv[0], "command") && argv.len() > 1 => Route::Reject(Reject {
            reason: RejectKind::NotSupportedYet,
            message: "ERR COMMAND with arguments inside MULTI is not supported".into(),
        }),
        route => route,
    }
}

/// routes a command of a RESP2 connection in the subscribed state: valkey runs only
/// (P|S)SUBSCRIBE, (P|S)UNSUBSCRIBE, PING, QUIT and RESET there, after its unknown-command and
/// arity checks (decisions B4, probe B2)
pub fn route_subscribed(argv: &[Bytes]) -> Route {
    let named = |(parent, cmd)| Ok((parent, cmd, checked_fullname(argv, parent, cmd)?));
    let (parent, cmd, name) = match resolve(argv).and_then(named) {
        Ok(found) => found,
        Err(r) => return Route::Reject(r),
    };
    // Commands admitted in this context have no options interpreted by the proxy.
    match classify(argv, parent, cmd, &Options::None) {
        route @ Route::Local(
            LocalCmd::Subscribe | LocalCmd::Ping | LocalCmd::Quit | LocalCmd::Reset,
        ) => route,
        _ => {
            let refusal = format!(
                "Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
            );
            // valkey answers a refused EXEC as an aborted transaction, also without MULTI
            Route::Reject(Reject {
                reason: RejectKind::Subscribed,
                message: if name == "exec" {
                    format!("EXECABORT Transaction discarded because of: {refusal}")
                } else {
                    format!("ERR {refusal}")
                },
            })
        }
    }
}

/// the declared keys of a routed command, in valkey key-spec order (COMMAND GETKEYS);
/// empty for unknown commands and commands without keys
pub fn read_keys(argv: &[Bytes]) -> Vec<Bytes> {
    resolve(argv)
        .and_then(|(parent, cmd)| Ok(keys_of(argv, cmd, &options_of(argv, parent, cmd)?)))
        .unwrap_or_default()
}

pub(crate) fn eq(a: &[u8], b: &str) -> bool {
    a.eq_ignore_ascii_case(b.as_bytes())
}

/// valkey's string2ll: optional '-', no leading zeros, no sign '+', no spaces
pub fn parse_i64(b: &[u8]) -> Option<i64> {
    let (neg, digits) = match b {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, b),
    };
    match digits {
        [b'0'] if !neg => return Some(0),
        [b'1'..=b'9', ..] => {}
        _ => return None,
    }
    // accumulate negatively so that i64::MIN parses
    let mut v: i64 = 0;
    for &c in digits {
        if !c.is_ascii_digit() {
            return None;
        }
        v = v.checked_mul(10)?.checked_sub(i64::from(c - b'0'))?;
    }
    if neg { Some(v) } else { v.checked_neg() }
}

fn invalid(message: String) -> Reject {
    Reject {
        reason: RejectKind::Invalid,
        message,
    }
}

fn invalid_argument(message: impl Into<String>) -> Reject {
    Reject {
        reason: RejectKind::InvalidArgument,
        message: message.into(),
    }
}

fn db_out_of_range() -> Route {
    Route::Reject(Reject {
        reason: RejectKind::ByDesign,
        message: DB_RANGE.into(),
    })
}

fn lookup(table: &'static [Cmd], name: &[u8]) -> Option<&'static Cmd> {
    let lower = |c: &u8| c.to_ascii_lowercase();
    table
        .binary_search_by(|c| -> Ordering {
            c.name
                .as_bytes()
                .iter()
                .copied()
                .cmp(name.iter().map(lower))
        })
        .ok()
        .map(|i| &table[i])
}

/// like valkey's error formatting: printf-style truncation, CR/LF mapped to spaces
pub(crate) fn quoted(b: &[u8], max: usize) -> String {
    let s = String::from_utf8_lossy(&b[..b.len().min(max)]);
    s.replace(['\r', '\n'], " ")
}

fn unknown_command(argv: &[Bytes]) -> Reject {
    let name = argv.first().map(|b| b.as_ref()).unwrap_or_default();
    let mut args = Vec::new();
    for a in argv.iter().skip(1) {
        if args.len() >= 128 {
            break;
        }
        let room = 128 - args.len();
        args.push(b'\'');
        args.extend_from_slice(&a[..a.len().min(room)]);
        args.extend_from_slice(b"' ");
    }
    invalid(format!(
        "ERR unknown command '{}', with args beginning with: {}",
        quoted(name, 128),
        quoted(&args, usize::MAX)
    ))
}

fn check_arity(arity: i16, argc: usize, fullname: &str) -> Result<(), Reject> {
    let n = usize::from(arity.unsigned_abs());
    if (arity > 0 && argc != n) || argc < n {
        return Err(invalid(format!(
            "ERR wrong number of arguments for '{fullname}' command"
        )));
    }
    Ok(())
}

/// table lookup plus the dispatch-time checks valkey does before running a command
fn resolve(argv: &[Bytes]) -> Result<(Option<&'static Cmd>, &'static Cmd), Reject> {
    let cmd = argv
        .first()
        .and_then(|n| lookup(table::COMMANDS, n))
        .ok_or_else(|| unknown_command(argv))?;
    check_arity(cmd.arity, argv.len(), cmd.name)?;
    let Class::Sub(subs) = cmd.class else {
        return Ok((None, cmd));
    };
    let sub = lookup(subs, &argv[1]).ok_or_else(|| unknown_subcommand(argv, cmd))?;
    check_arity(sub.arity, argv.len(), &format!("{}|{}", cmd.name, sub.name))?;
    Ok((Some(cmd), sub))
}

/// whether valkey has this command, its subcommand included
fn known(argv: &[Bytes]) -> bool {
    let Some(cmd) = argv.first().and_then(|n| lookup(table::COMMANDS, n)) else {
        return false;
    };
    let Some(sub) = argv.get(1) else {
        return true;
    };
    if let Class::Sub(subs) = cmd.class {
        return lookup(subs, sub).is_some();
    }
    table::WHOLE_CONTAINERS
        .iter()
        .find(|(name, _)| *name == cmd.name)
        .is_none_or(|(_, subs)| subs.iter().any(|(name, _)| eq(sub, name)))
}

fn unknown_subcommand(argv: &[Bytes], container: &Cmd) -> Reject {
    invalid(format!(
        "ERR unknown subcommand '{}'. Try {} HELP.",
        quoted(&argv[1], 128),
        container.name.to_ascii_uppercase()
    ))
}

/// fullname of a resolved command, after the checks of the subcommand that `resolve` leaves to the
/// backend
fn checked_fullname(argv: &[Bytes], parent: Option<&Cmd>, cmd: &Cmd) -> Result<String, Reject> {
    let whole = table::WHOLE_CONTAINERS
        .iter()
        .find(|(name, _)| parent.is_none() && argv.len() > 1 && *name == cmd.name);
    let Some((_, subs)) = whole else {
        return Ok(fullname(parent, cmd));
    };
    let (sub, arity) = subs
        .iter()
        .find(|(name, _)| eq(&argv[1], name))
        .ok_or_else(|| unknown_subcommand(argv, cmd))?;
    let name = format!("{}|{sub}", cmd.name);
    check_arity(*arity, argv.len(), &name)?;
    Ok(name)
}

pub(crate) fn fullname(parent: Option<&Cmd>, cmd: &Cmd) -> String {
    match parent {
        Some(p) => format!("{}|{}", p.name, cmd.name),
        None => cmd.name.to_string(),
    }
}

fn int_db(b: &[u8]) -> Option<i64> {
    parse_i64(b).filter(|n| i32::try_from(*n).is_ok())
}

fn options_of(argv: &[Bytes], parent: Option<&Cmd>, cmd: &Cmd) -> Result<Options, Reject> {
    if let Some(parent) = parent {
        if parent.name == "script"
            && cmd.name == "flush"
            && let [_, _, mode] = argv
        {
            options::word(mode)?;
        }
        if parent.name == "acl"
            && cmd.name == "deluser"
            && argv[2..]
                .iter()
                .any(|name| options::c_string(name) == b"default")
        {
            return Err(invalid_argument("ERR The 'default' user cannot be removed"));
        }
        return Ok(Options::None);
    }
    Options::parse(cmd.name, argv)
}

fn classify(argv: &[Bytes], parent: Option<&Cmd>, cmd: &Cmd, options: &Options) -> Route {
    if let Some(route) = by_args(argv, parent, cmd, options) {
        return route;
    }
    match cmd.class {
        Class::Write => Route::Write,
        Class::Read => Route::Read,
        Class::Local => Route::Local(local_cmd(parent, cmd)),
        Class::Txn => Route::Txn(match cmd.name {
            "multi" => TxnCmd::Multi,
            "exec" => TxnCmd::Exec,
            _ => TxnCmd::Discard,
        }),
        Class::Script => Route::Script(script::command(parent, cmd)),
        Class::Block if cmd.name == "wait" => Route::Block(BlockCmd::Wait),
        Class::Block => Route::Block(BlockCmd::Pop),
        Class::Design(reason) => Route::Reject(Reject {
            reason: RejectKind::ByDesign,
            message: format!(
                "ERR '{}' is rejected by design: {reason}",
                fullname(parent, cmd)
            ),
        }),
        Class::Sub(_) => unreachable!("resolve descends into subcommand tables"),
    }
}

/// routes that depend on arguments, not only on the command name
fn by_args(argv: &[Bytes], parent: Option<&Cmd>, cmd: &Cmd, options: &Options) -> Option<Route> {
    if parent.is_some() {
        return None;
    }
    match options {
        Options::DestinationDb(Some(db)) if *db >= i64::from(valkeyraft_proto::CLIENT_DBS) => {
            return Some(db_out_of_range());
        }
        Options::Stream(args, Some(_)) if args.len() - 2 > normalize::XADD_MAX_ARGS => {
            return Some(Route::Reject(Reject {
                reason: RejectKind::NotSupportedYet,
                message: format!(
                    "ERR XADD with more than {} arguments after the key is not supported by ValkeyRaft",
                    normalize::XADD_MAX_ARGS
                ),
            }));
        }
        Options::Xread { block: true, .. } => return Some(Route::Block(BlockCmd::XRead)),
        Options::Sort(sort) if sort.undefined_order => {
            return Some(Route::Reject(Reject {
                reason: RejectKind::ByDesign,
                message: "ERR 'sort' with ALPHA, STORE and a BY pattern is rejected by design: equal weights have no defined order".into(),
            }));
        }
        _ => {}
    }
    match cmd.name {
        "select" => Some(match int_db(&argv[1]) {
            None => Route::Reject(invalid(NOT_INT.into())),
            Some(n) if (0..i64::from(valkeyraft_proto::CLIENT_DBS)).contains(&n) => {
                Route::Local(LocalCmd::Select(n as u8))
            }
            Some(n) if n < 0 => Route::Reject(invalid(DB_RANGE.into())),
            Some(_) => db_out_of_range(),
        }),
        "swapdb" => {
            let highest = int_db(&argv[1])
                .zip(int_db(&argv[2]))
                .map(|(a, b)| a.max(b));
            highest
                .is_some_and(|n| n >= i64::from(valkeyraft_proto::CLIENT_DBS))
                .then(db_out_of_range)
        }
        // valkey 9.2 conditional EXEC (IFEQ/IFNE/NX/XX) is outside the MVP; MULTI, DISCARD and WATCH
        // take no semantics-changing arguments (COMMAND DOCS 9.2.2)
        "exec" => (argv.len() > 1).then(|| {
            Route::Reject(Reject {
                reason: RejectKind::NotSupportedYet,
                message: "ERR EXEC with arguments is not supported yet".into(),
            })
        }),
        "debug" => (eq(&argv[1], "digest") || eq(&argv[1], "digest-value")).then_some(Route::Read),
        _ => None,
    }
}

fn local_cmd(parent: Option<&Cmd>, cmd: &Cmd) -> LocalCmd {
    match (parent.map(|p| p.name), cmd.name) {
        (Some("acl"), sub) => LocalCmd::Acl(acl::sub(sub)),
        (Some(_), "setname") => LocalCmd::Client(ClientSub::SetName),
        (Some(_), "getname") => LocalCmd::Client(ClientSub::GetName),
        (Some(_), "id") => LocalCmd::Client(ClientSub::Id),
        (Some(_), "setinfo") => LocalCmd::Client(ClientSub::SetInfo),
        (Some("client"), "capa") => LocalCmd::Client(ClientSub::Capa),
        (Some("client"), "list") => LocalCmd::Client(ClientSub::List),
        (Some("client"), "reply") => LocalCmd::Client(ClientSub::Reply),
        (Some("client"), "tracking") => LocalCmd::Client(ClientSub::Tracking),
        (Some("client"), "caching") => LocalCmd::Client(ClientSub::Caching),
        (Some("client"), "getredir") => LocalCmd::Client(ClientSub::GetRedir),
        (Some("client"), "trackinginfo") => LocalCmd::Client(ClientSub::TrackingInfo),
        (Some(_), _) => LocalCmd::Client(ClientSub::Info),
        (None, "ping") => LocalCmd::Ping,
        (None, "echo") => LocalCmd::Echo,
        (None, "hello") => LocalCmd::Hello,
        (None, "quit") => LocalCmd::Quit,
        (None, "reset") => LocalCmd::Reset,
        (None, "ring") => LocalCmd::Ring,
        (None, "auth") => LocalCmd::Auth,
        (None, "watch") => LocalCmd::Watch,
        (None, "unwatch") => LocalCmd::Unwatch,
        (None, "monitor") => LocalCmd::Monitor,
        (None, name) if name.ends_with("subscribe") => LocalCmd::Subscribe,
        (None, other) => unreachable!("local command without a LocalCmd: {other}"),
    }
}

fn keys_of(argv: &[Bytes], cmd: &Cmd, options: &Options) -> Vec<Bytes> {
    let mut out = Vec::new();
    for &spec in cmd.keys {
        spec_keys(argv, spec, &mut out);
    }
    match options {
        Options::Sort(options) => out.extend(options.store.map(|i| argv[i].clone())),
        Options::Geo(store) => out.extend(store.map(|i| argv[i].clone())),
        Options::Xread { streams, .. } => {
            let count = (argv.len() - streams) / 2;
            out.extend_from_slice(&argv[*streams..streams + count]);
        }
        _ => {}
    }
    out
}

/// valkey's getKeysUsingKeySpecs for one spec, a port from db.c of 9.2.2 (BSD-3-Clause, LICENSE-VALKEY)
fn spec_keys(argv: &[Bytes], (begin, find): Spec, out: &mut Vec<Bytes>) {
    let argc = argv.len() as i64;
    let first = match begin {
        Begin::Index(i) => i,
        Begin::Keyword(kw, from) => {
            let start = if from > 0 { from } else { argc + from };
            let end = if from > 0 { argc - 1 } else { 1 };
            let mut i = start;
            let mut found = None;
            while i != end {
                if i >= argc || i < 1 {
                    break;
                }
                if eq(&argv[i as usize], kw) {
                    found = Some(i + 1);
                    break;
                }
                i += if start <= end { 1 } else { -1 };
            }
            match found {
                Some(f) => f,
                None => return,
            }
        }
    };
    let (first, last, step) = match find {
        Find::Range(lastkey, step, limit) => {
            let last = if lastkey >= 0 {
                first + lastkey
            } else if limit == 0 {
                argc + lastkey
            } else {
                first + ((argc - first) / limit + lastkey)
            };
            (first, last, step)
        }
        Find::Keynum(idx, firstkey, step) => {
            let Some(numkeys) = argv
                .get((first + idx) as usize)
                .and_then(|n| parse_i64(n))
                .filter(|n| *n >= 0)
            else {
                return;
            };
            // a client-chosen count: never more keys than arguments
            let f = first + firstkey;
            (f, f + (numkeys.min(argc) - 1) * step, step)
        }
    };
    let mut i = first;
    while i <= last && i < argc {
        out.push(argv[i as usize].clone());
        i += step;
    }
}

/// markdown lists of the route table: replicated, served locally, rejected with reasons
pub fn command_lists_markdown() -> String {
    let (mut repl, mut local, mut rej) = (Vec::new(), Vec::new(), Vec::new());
    let mut entries: Vec<(String, Option<&Cmd>, &Cmd)> = Vec::new();
    for c in table::COMMANDS {
        match c.class {
            Class::Sub(subs) => entries.extend(
                subs.iter()
                    .map(|s| (format!("{} {}", c.name, s.name), Some(c), s)),
            ),
            _ => entries.push((c.name.to_string(), None, c)),
        }
    }
    for (name, parent, c) in entries {
        let name = name.to_ascii_uppercase();
        match c.class {
            Class::Write => repl.push(format!("| `{name}` | {} |", normalize::note(c.name))),
            Class::Txn => repl.push(format!(
                "| `{name}` | queued in the proxy, proposed as one transaction entry |"
            )),
            Class::Read => local.push(format!("| `{name}` | read from the local backend |")),
            Class::Script => {
                let cmd = script::command(parent, c);
                let rows = if cmd.replicated() {
                    &mut repl
                } else {
                    &mut local
                };
                rows.push(format!("| `{name}` | {} |", cmd.note()));
            }
            Class::Local if c.name == "select" => local.push(format!(
                "| `{name}` | proxy-handled; db 16 and above rejected |"
            )),
            Class::Local if c.name.ends_with("subscribe") => local.push(format!(
                "| `{name}` | proxy-handled on the client's own pinned backend connection |"
            )),
            Class::Local => local.push(format!("| `{name}` | proxy-handled |")),
            Class::Block if c.name == "wait" => local.push(format!(
                "| `{name}` | proxy-handled; counts the nodes that applied the connection's last write |"
            )),
            Class::Block => repl.push(format!(
                "| `{name}` | waits in the proxy; proposed with timeout 0 once a local read finds data |"
            )),
            Class::Design(r) => rej.push(format!("| `{name}` | by design | {r} |")),
            Class::Sub(_) => unreachable!("flattened above"),
        }
    }
    let mut md = String::from(
        "# ValkeyRaft command routing\n\n## Replicated\n\n| command | normalisation |\n|---|---|\n",
    );
    md += &repl.join("\n");
    md += "\n\n## Served locally\n\n| command | how |\n|---|---|\n";
    md += &local.join("\n");
    md += "\n\n## Rejected\n\n| command | kind | reason |\n|---|---|---|\n";
    md += &rej.join("\n");
    md += &format!(
        "\n\nArgument-dependent routes: `DEBUG DIGEST`/`DIGEST-VALUE` are local reads outside `MULTI` (inside it DEBUG and COMMAND with arguments are not supported), `XADD` with an automatic id and more than {} arguments after the key, counted after trimming-option normalisation (the `LIMIT` of an approximate trim is dropped), is not supported, `XREAD BLOCK` waits in the proxy (inside `MULTI` it is queued with `BLOCK 0`), `SORT .. BY <pattern with *> .. ALPHA .. STORE` and any db index of 16 or more (`SELECT`, `MOVE`, `COPY .. DB`, `SWAPDB`) are rejected.\n",
        normalize::XADD_MAX_ARGS
    );
    md
}

#[cfg(test)]
mod tests;
