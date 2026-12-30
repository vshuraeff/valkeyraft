//! origin-side normalisation: a write becomes backend commands whose effect is the same
//! on every node (docs/decisions.md sections 3 and 4).

use bytes::Bytes;
use valkeyraft_proto::{CLIENT_DBS, Touch};

use crate::options::{Options, word};
use crate::{
    BlockCmd, LocalCmd, NOT_INT, NOT_SUPPORTED_YET, Reject, Route, SYNTAX, acl, block, classify,
    eq, fullname, int_db, invalid_argument, keys_of, options_of, parse_i64, resolve, route, script,
    spop,
};

/// a client command ready to be proposed
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Normalized {
    /// backend commands, run in order inside the apply transaction
    pub cmds: Vec<Vec<Bytes>>,
    /// declared keys (reaped before and after cmds)
    pub keys: Vec<Bytes>,
    /// watch conflicts beyond the declared keys
    pub touches: Vec<Touch>,
    pub reply: ReplyPick,
    /// the client reply is a constant +OK whatever the state (async mode may ack early)
    pub blind_ok: bool,
    /// the command writes: not a read, a WAIT or an UNWATCH queued in a transaction
    pub writes: bool,
}

/// a client command on its way into an entry
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// normalised where the entry is made, which gives it its time and its seed
    Plain(Vec<Bytes>),
    /// a blocking command, checked and normalised already: it needs neither (docs/decisions.md B2)
    Checked(Result<Normalized, CmdError>),
    /// sorted entry keys; the command retains the original keys for an EXEC boundary
    Indexed {
        command: Box<Command>,
        keys: Vec<Bytes>,
    },
    /// a checked command that cannot fit even as the only element of an entry
    TooLarge,
}

impl Command {
    /// Original arguments where normalization is still pending. The positions of checked
    /// commands also count when looking up a SPOP candidate list.
    pub fn argv(&self) -> Option<&[Bytes]> {
        match self {
            Command::Plain(argv) => Some(argv),
            Command::Indexed { command, .. } => command.argv(),
            Command::Checked(_) | Command::TooLarge => None,
        }
    }

    /// now_ms: the clock the timeout of a blocking command is checked against
    pub fn new(argv: Vec<Bytes>, now_ms: u64) -> Self {
        match route(&argv) {
            Route::Block(_) => Command::Checked(normalize(&argv, now_ms, 0, 0)),
            _ => Command::Plain(argv),
        }
    }

    /// [normalize], for a command that is not normalised yet
    pub fn normalize(self, ts_ms: u64, seed: u64, db: u8) -> Result<Normalized, CmdError> {
        match self {
            Command::Plain(argv) => normalize(&argv, ts_ms, seed, db),
            Command::Checked(normalized) => normalized,
            Command::Indexed { command, .. } => command.normalize(ts_ms, seed, db),
            Command::TooLarge => Err(CmdError(
                "ERR ordered command exceeds the entry size limit".into(),
            )),
        }
    }
}

/// which part of the apply result is the client's reply
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyPick {
    /// the reply of cmds[i]
    Index(usize),
    /// a constant RESP frame
    Const(&'static [u8]),
    /// the reply of cmds[i] (WAIT inside MULTI): an integer reply becomes the number of other
    /// nodes that applied the entry when the origin answers
    Replicas(usize),
}

/// client-facing error text without the leading '-'
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct CmdError(pub String);

/// XADD key .. * ..: the id becomes '<ms>-*' with ms = max(ARGV[1], last-generated ms), so the
/// backend picks seq 0 on a newer ms and last seq + 1 otherwise. ms stays a decimal string
/// (stream id parts are u64, beyond a double); a full last seq moves to ms + 1, as native '*'
/// does. ARGV[2] is the 1-based position of the id among the XADD arguments after the key,
/// ARGV[3..] are those arguments.
pub(crate) const XADD_LUA: &str = "\
local function gt(a, b)
  if #a ~= #b then return #a > #b end
  return a > b
end
local ms = ARGV[1]
if redis.call('TYPE', KEYS[1]).ok == 'stream' then
  local info = redis.call('XINFO', 'STREAM', KEYS[1])
  for i = 1, #info, 2 do
    if info[i] == 'last-generated-id' then
      local last, seq = string.match(info[i + 1], '^(%d+)-(%d+)$')
      if gt(last, ms) then ms = last end
      if last == ms and seq == '18446744073709551615' and ms ~= '18446744073709551615' then
        local d = {string.byte(ms, 1, -1)}
        local k = #d
        while k > 0 and d[k] == 57 do d[k] = 48; k = k - 1 end
        if k == 0 then
          ms = '1' .. string.char(unpack(d))
        else
          d[k] = d[k] + 1
          ms = string.char(unpack(d))
        end
      end
      break
    end
  end
end
local args = {}
for i = 3, #ARGV do args[i - 2] = ARGV[i] end
args[tonumber(ARGV[2])] = ms .. '-*'
return redis.pcall('XADD', KEYS[1], unpack(args))
";

/// most XADD arguments after the key the helper can pass through one Lua unpack (measured
/// on valkey 9.2.2: lua_checkstack fails past it, "too many results to unpack")
pub(crate) const XADD_MAX_ARGS: usize = 7999;

const OK: &[u8] = b"+OK\r\n";

/// normalises a Write-routed command (Read-routed ones pass verbatim, for transactions).
/// ts_ms is the entry time, seed the entry seed, db the client's database.
pub fn normalize(argv: &[Bytes], ts_ms: u64, seed: u64, db: u8) -> Result<Normalized, CmdError> {
    if let Some(resolved) = script::normalize_resolved(argv, seed) {
        return resolved;
    }
    let (parent, cmd) = resolve(argv).map_err(|r| CmdError(r.message))?;
    let options = options_of(argv, parent, cmd).map_err(|r| CmdError(r.message))?;
    let keys = keys_of(argv, cmd, &options);
    match classify(argv, parent, cmd, &options) {
        Route::Write => {}
        // backstop of route_queued: COMMAND subcommands are not arity-checked here and DEBUG can be
        // disabled on a backend, so either could abort a whole apply transaction
        Route::Read
            if parent.is_none()
                && (cmd.name == "debug" || cmd.name == "command" && argv.len() > 1) =>
        {
            return Err(CmdError(NOT_SUPPORTED_YET.into()));
        }
        Route::Read => {
            return Ok(Normalized {
                writes: false,
                ..single(argv.to_vec(), keys, false)
            });
        }
        // inside MULTI (B2): a blocking command carries timeout 0 once the origin checked the
        // client's (XREAD BLOCK 0); WAIT's integer reply is replaced at EXEC
        Route::Block(kind) => {
            let spec = block::parse(argv, cmd, kind, ts_ms);
            return Ok(Normalized {
                reply: match kind {
                    BlockCmd::Wait => ReplyPick::Replicas(0),
                    BlockCmd::Pop | BlockCmd::XRead => ReplyPick::Index(0),
                },
                writes: kind == BlockCmd::Pop,
                ..single(spec.rewrite(argv)?, keys, false)
            });
        }
        Route::Script(c) => return script::normalize(c, argv),
        Route::Reject(r) => return Err(CmdError(r.message)),
        // queued UNWATCH replies at EXEC, after the transaction has been certified
        Route::Local(LocalCmd::Unwatch) => {
            return Ok(Normalized {
                cmds: vec![],
                keys,
                touches: vec![],
                reply: ReplyPick::Const(OK),
                blind_ok: false,
                writes: false,
            });
        }
        Route::Local(_) | Route::Txn(_) => {
            return Err(CmdError(format!(
                "ERR '{}' is handled by the proxy",
                fullname(parent, cmd)
            )));
        }
    }
    let ts = i64::try_from(ts_ms).unwrap_or(i64::MAX);
    Ok(match (cmd.name, options) {
        ("expire", Options::Expire) => single(expire(argv, ts, 1000, "expire")?, keys, false),
        ("pexpire", Options::Expire) => single(expire(argv, ts, 1, "pexpire")?, keys, false),
        (_, Options::Ttl(parsed)) => {
            let out = ttl_opts(argv, &parsed, ts, cmd.name)?;
            // blind only when the backend cannot fail it: no condition, no GET, valid absolute deadline
            let blind = cmd.name == "set"
                && parsed.iter().all(|&(i, o)| match o.tok {
                    "exat" => deadline(&argv[i + 1], 1000, 0, "set", true).is_ok(),
                    "pxat" => deadline(&argv[i + 1], 1, 0, "set", true).is_ok(),
                    _ => o.grp == Grp::Expire,
                });
            single(out, keys, blind)
        }
        ("setex" | "psetex", _) => {
            let unit = if cmd.name == "setex" { 1000 } else { 1 };
            let at = deadline(&argv[2], unit, ts, cmd.name, true)?;
            single(
                vec![
                    b("SET"),
                    argv[1].clone(),
                    argv[3].clone(),
                    b("PXAT"),
                    num(at),
                ],
                keys,
                true,
            )
        }
        (_, Options::Restore { absolute }) => single(restore(argv, ts, absolute)?, keys, false),
        ("spop", _) => single(spop::helper(argv, seed)?, keys, false),
        (_, Options::Stream(mut args, star)) => {
            if let Some(pos) = star {
                let mut eval = vec![
                    b("EVAL"),
                    b(XADD_LUA),
                    b("1"),
                    argv[1].clone(),
                    num(ts),
                    num(pos as i64 - 1),
                ];
                eval.extend(args.drain(2..));
                args = eval;
            }
            single(args, keys, false)
        }
        (name, _) if parent.is_some_and(|p| p.name == "acl") => match acl::AclWrite::of(name) {
            Some(kind) => acl::write(argv, db, kind)?,
            None => unreachable!("an ACL subcommand routed as a write: {name}"),
        },
        ("flushall", _) => {
            let mut cmds = Vec::new();
            for i in 0..CLIENT_DBS {
                cmds.push(vec![b("SELECT"), num(i64::from(i))]);
                cmds.push(vec![b("FLUSHDB")]);
            }
            cmds.push(vec![b("SELECT"), num(i64::from(db))]);
            Normalized {
                cmds,
                keys,
                touches: vec![Touch::All],
                reply: ReplyPick::Const(OK),
                blind_ok: true,
                writes: true,
            }
        }
        ("flushdb", Options::Flush { valid }) => {
            let mut normalized = single(argv.to_vec(), keys, valid);
            normalized.touches.push(Touch::Db(db));
            normalized
        }
        ("mset", _) => single(argv.to_vec(), keys, argv.len() % 2 == 1),
        ("swapdb", _) => {
            let dbs = [client_db(int_db(&argv[1])), client_db(int_db(&argv[2]))];
            let mut result = single(argv.to_vec(), keys, false);
            if let [Some(a), Some(b)] = dbs {
                result.blind_ok = true;
                result.touches = vec![Touch::Db(a), Touch::Db(b)];
            }
            result
        }
        (name, Options::DestinationDb(target)) => {
            let mut normalized = single(argv.to_vec(), keys, false);
            let key = &argv[if name == "copy" { 2 } else { 1 }];
            if let Some(db) = client_db(target) {
                normalized.touches.push(Touch::Key {
                    db,
                    key: key.clone(),
                });
            }
            normalized
        }
        _ => single(argv.to_vec(), keys, false),
    })
}

fn client_db(db: Option<i64>) -> Option<u8> {
    db.and_then(|n| u8::try_from(n).ok())
        .filter(|&n| n < CLIENT_DBS)
}

/// markdown note of a replicated command
pub(crate) fn note(name: &str) -> &'static str {
    match name {
        "expire" | "pexpire" => "rewritten to PEXPIREAT with a deadline from the entry time",
        "set" | "getex" | "increx" | "msetex" => "EX/PX rewritten to PXAT from the entry time",
        "setex" | "psetex" => "rewritten to SET .. PXAT from the entry time",
        "restore" => "positive relative ttl rewritten to an ABSTTL deadline",
        "spop" => "Lua helper: random candidates from the origin, the rest by a seeded hash",
        "xadd" => {
            "auto id (*) computed by a Lua helper from the entry time; approximate trimming (~) made exact, LIMIT dropped"
        }
        "xtrim" => "approximate trimming (~) made exact, LIMIT dropped",
        "flushall" => "FLUSHDB on each client db 0..15",
        "sort" => "BY with a pattern plus ALPHA plus STORE rejected",
        "move" | "copy" | "swapdb" => "db 16 rejected",
        "publish" | "spublish" => "verbatim; the reply is the receiver count on the origin node",
        "setuser" => {
            "user u becomes vr:u, passwords become SHA-256 hashes; appended to the ACL log in db 16"
        }
        "deluser" => "user u becomes vr:u; appended to the ACL log in db 16",
        _ => "verbatim",
    }
}

pub(crate) fn single(cmd: Vec<Bytes>, keys: Vec<Bytes>, blind_ok: bool) -> Normalized {
    Normalized {
        cmds: vec![cmd],
        keys,
        touches: vec![],
        reply: ReplyPick::Index(0),
        blind_ok,
        writes: true,
    }
}

pub(crate) fn b(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

pub(crate) fn num(n: i64) -> Bytes {
    Bytes::from(n.to_string())
}

/// relative ttl argument -> absolute unix ms, with valkey's checks and error texts;
/// set-like commands require a positive ttl, the expire family takes any
fn deadline(arg: &[u8], unit: i64, ts: i64, cmd: &str, positive: bool) -> Result<i64, CmdError> {
    let v = parse_i64(arg).ok_or_else(|| CmdError(NOT_INT.into()))?;
    let bad = || CmdError(format!("ERR invalid expire time in '{cmd}' command"));
    if positive && v <= 0 {
        return Err(bad());
    }
    v.checked_mul(unit)
        .and_then(|ms| ms.checked_add(ts))
        .ok_or_else(bad)
}

/// EXPIRE/PEXPIRE key ttl [NX|XX|GT|LT ..] -> PEXPIREAT key deadline [flags]
fn expire(argv: &[Bytes], ts: i64, unit: i64, name: &str) -> Result<Vec<Bytes>, CmdError> {
    let mut out = vec![
        b("PEXPIREAT"),
        argv[1].clone(),
        num(deadline(&argv[2], unit, ts, name, false)?),
    ];
    out.extend_from_slice(&argv[3..]);
    Ok(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Grp {
    Cond,
    Expire,
    Get,
    Enx,
    By,
    Lower,
    Upper,
    Saturate,
}

const OPTION_GROUPS: usize = Grp::Saturate as usize + 1;

/// an option token; a group holds mutually exclusive tokens, repeat allows the same token twice
pub(crate) struct Opt {
    pub(crate) tok: &'static str,
    pub(crate) grp: Grp,
    value: bool,
    repeat: bool,
}

const fn opt(tok: &'static str, grp: Grp, value: bool, repeat: bool) -> Opt {
    Opt {
        tok,
        grp,
        value,
        repeat,
    }
}

const SET_OPTS: &[Opt] = &[
    opt("nx", Grp::Cond, false, true),
    opt("xx", Grp::Cond, false, true),
    opt("ifeq", Grp::Cond, true, false),
    opt("ifne", Grp::Cond, true, false),
    opt("get", Grp::Get, false, true),
    opt("ex", Grp::Expire, true, true),
    opt("px", Grp::Expire, true, true),
    opt("exat", Grp::Expire, true, true),
    opt("pxat", Grp::Expire, true, true),
    opt("keepttl", Grp::Expire, false, true),
];

const GETEX_OPTS: &[Opt] = &[
    opt("ex", Grp::Expire, true, true),
    opt("px", Grp::Expire, true, true),
    opt("exat", Grp::Expire, true, true),
    opt("pxat", Grp::Expire, true, true),
    opt("persist", Grp::Expire, false, true),
];

const MSETEX_OPTS: &[Opt] = &[
    opt("nx", Grp::Cond, false, true),
    opt("xx", Grp::Cond, false, true),
    opt("ex", Grp::Expire, true, true),
    opt("px", Grp::Expire, true, true),
    opt("exat", Grp::Expire, true, true),
    opt("pxat", Grp::Expire, true, true),
    opt("keepttl", Grp::Expire, false, true),
];

const INCREX_OPTS: &[Opt] = &[
    opt("nx", Grp::Cond, false, false),
    opt("xx", Grp::Cond, false, false),
    opt("ex", Grp::Expire, true, false),
    opt("px", Grp::Expire, true, false),
    opt("exat", Grp::Expire, true, false),
    opt("pxat", Grp::Expire, true, false),
    opt("persist", Grp::Expire, false, false),
    opt("enx", Grp::Enx, false, false),
    opt("byint", Grp::By, true, false),
    opt("byfloat", Grp::By, true, false),
    opt("lbound", Grp::Lower, true, false),
    opt("ubound", Grp::Upper, true, false),
    opt("saturate", Grp::Saturate, false, false),
];

/// indices and types of the checked TTL-related options
pub(crate) type ParsedTtl = Vec<(usize, &'static Opt)>;

pub(crate) fn parse_ttl(name: &str, argv: &[Bytes]) -> Result<ParsedTtl, Reject> {
    let (start, opts) = match name {
        "set" => (3, SET_OPTS),
        "getex" => (2, GETEX_OPTS),
        "increx" => (2, INCREX_OPTS),
        "msetex" => {
            let numkeys = parse_i64(&argv[1])
                .filter(|n| (1..=i64::from(i32::MAX)).contains(n))
                .ok_or_else(|| invalid_argument("ERR invalid numkeys value or out of range"))?;
            let start = (numkeys as usize)
                .checked_mul(2)
                .and_then(|n| n.checked_add(2))
                .filter(|&n| n <= argv.len())
                .ok_or_else(|| invalid_argument(SYNTAX))?;
            (start, MSETEX_OPTS)
        }
        _ => unreachable!("command with TTL options: {name}"),
    };
    let mut parsed = Vec::new();
    let mut seen: [Option<&Opt>; OPTION_GROUPS] = [None; OPTION_GROUPS];
    let mut i = start;
    while i < argv.len() {
        let option = word(&argv[i])?;
        let o = opts
            .iter()
            .find(|o| eq(option, o.tok))
            .ok_or_else(|| invalid_argument(SYNTAX))?;
        let group = o.grp as usize;
        if (o.value && i + 1 == argv.len())
            || seen[group].is_some_and(|first| first.tok != o.tok || !o.repeat)
        {
            return Err(invalid_argument(SYNTAX));
        }
        seen[group] = Some(o);
        parsed.push((i, o));
        i += 1 + usize::from(o.value);
    }
    Ok(parsed)
}

/// where in `parsed` the last option of each group stands: the one whose value valkey uses when an
/// option is repeated. 0 for a group without an option
pub(crate) fn last_of_groups(parsed: &ParsedTtl) -> [usize; OPTION_GROUPS] {
    let mut last = [0; OPTION_GROUPS];
    for (n, (_, o)) in parsed.iter().enumerate() {
        last[o.grp as usize] = n;
    }
    last
}

/// rewrites an EX/PX option into PXAT <deadline>. of a repeated deadline option valkey reads only the
/// last value, so the earlier ones are dropped unread
fn ttl_opts(
    argv: &[Bytes],
    parsed: &ParsedTtl,
    ts: i64,
    name: &str,
) -> Result<Vec<Bytes>, CmdError> {
    let last = last_of_groups(parsed)[Grp::Expire as usize];
    let first = parsed.first().map_or(argv.len(), |&(i, _)| i);
    let mut out = Vec::with_capacity(argv.len());
    out.extend_from_slice(&argv[..first]);
    for (n, &(i, o)) in parsed.iter().enumerate() {
        if o.grp == Grp::Expire && o.value && n != last {
            continue;
        }
        let unit = match o.tok {
            "ex" => 1000,
            "px" => 1,
            _ => {
                out.extend_from_slice(&argv[i..=i + usize::from(o.value)]);
                continue;
            }
        };
        out.push(b("PXAT"));
        out.push(num(deadline(&argv[i + 1], unit, ts, name, true)?));
    }
    Ok(out)
}

/// RESTORE key ttl payload [..]: a relative ttl > 0 becomes an ABSTTL deadline. any other ttl
/// goes verbatim: valkey checks the options and BUSYKEY before the ttl, so the backend's reply is
/// the native one, and it does not depend on the backend clock
fn restore(argv: &[Bytes], ts: i64, absolute: bool) -> Result<Vec<Bytes>, CmdError> {
    let mut out = argv.to_vec();
    let Some(ttl) = parse_i64(&argv[2]) else {
        return Ok(out);
    };
    if ttl > 0 && !absolute {
        let at = ts
            .checked_add(ttl)
            .ok_or_else(|| CmdError("ERR invalid expire time in 'restore' command".into()))?;
        out[2] = num(at);
        out.push(b("ABSTTL"));
    }
    Ok(out)
}

/// XADD/XTRIM trimming: "~" becomes "=", and LIMIT (valid only with "~") is dropped.
/// also returns, for XADD, the position in the result of a "*" id.
pub(crate) fn stream_args(
    argv: &[Bytes],
    xadd: bool,
) -> Result<(Vec<Bytes>, Option<usize>), Reject> {
    let mut out = argv[..2].to_vec();
    let (mut approx, mut limits, mut auto_id) = (false, Vec::new(), false);
    let mut i = 2;
    // valkey's streamParseAddOrTrimArgsOrReply loop, a port from t_stream.c of 9.2.2 (BSD-3-Clause,
    // LICENSE-VALKEY)
    while i < argv.len() {
        let more = argv.len() - 1 - i;
        let a = word(&argv[i])?;
        if xadd && a == b"*" {
            auto_id = true;
            break;
        }
        if (eq(a, "maxlen") || eq(a, "minid")) && more >= 1 {
            out.push(argv[i].clone());
            let op = argv[i + 1].as_ref();
            if more >= 2 && matches!(op.first(), Some(b'~' | b'=')) {
                word(op)?;
            }
            if more >= 2 && (op == b"~" || op == b"=") {
                approx |= op == b"~";
                out.push(b("="));
                i += 1;
            }
            out.push(argv[i + 1].clone());
            i += 2;
        } else if eq(a, "limit") && more >= 1 {
            if parse_i64(&argv[i + 1]).is_none_or(|n| n < 0) {
                return Ok((argv.to_vec(), None));
            }
            limits.push(out.len());
            out.extend_from_slice(&argv[i..i + 2]);
            i += 2;
        } else if xadd && eq(a, "nomkstream") {
            out.push(argv[i].clone());
            i += 1;
        } else if xadd
            && a.iter()
                .all(|&b| matches!(b, b'0'..=b'9' | b'+' | b'-' | b'*' | b'\t'..=b'\r' | b' '))
        {
            // valkey validates explicit IDs, including their numeric ranges.
            break;
        } else if xadd {
            return Err(invalid_argument(
                "ERR Invalid stream ID specified as stream command argument",
            ));
        } else {
            return Err(invalid_argument(SYNTAX));
        }
    }
    if approx && !limits.is_empty() {
        let mut discard = limits.iter().flat_map(|&start| start..start + 2).peekable();
        let mut index = 0;
        out.retain(|_| {
            let keep = discard.next_if_eq(&index).is_none();
            index += 1;
            keep
        });
    }
    let star = auto_id.then_some(out.len());
    out.extend_from_slice(&argv[i..]);
    Ok((out, star))
}

#[cfg(test)]
mod stream_tests {
    use std::hint::black_box;
    use std::time::Instant;

    use super::*;

    #[test]
    fn repeated_trim_group_cost() {
        for (command, xadd) in [("xtrim", false), ("xadd", true)] {
            let mut exact = vec![b(command), b("s")];
            let mut trimmed = exact.clone();
            for group in 0..25_000 {
                let trim = if group % 2 == 0 {
                    [b("MAXLEN"), b("="), b("100")]
                } else {
                    [b("minid"), b("="), b("1-0")]
                };
                trimmed.extend_from_slice(&trim);
                exact.extend(trim);
                exact.extend([b("LIMIT"), b("1")]);
            }
            let last_operator = exact.len() - 4;
            let exact_star = xadd.then_some(exact.len());
            let trimmed_star = xadd.then_some(trimmed.len());
            if xadd {
                let suffix = [b("*"), b("LIMIT"), b("opaque\0value")];
                exact.extend_from_slice(&suffix);
                trimmed.extend(suffix);
            }
            let mut approx = exact.clone();
            approx[last_operator] = b("~");

            let best_time = |input: &[Bytes], expected: &[Bytes], star| {
                (0..3)
                    .map(|_| {
                        let start = Instant::now();
                        let (out, id) = stream_args(black_box(input), xadd).unwrap();
                        let elapsed = start.elapsed();
                        assert!(out == expected);
                        assert_eq!(id, star);
                        elapsed
                    })
                    .min()
                    .unwrap()
            };
            let exact_time = best_time(&exact, &exact, exact_star);
            let approx_time = best_time(&approx, &trimmed, trimmed_star);
            assert!(
                approx_time < 20 * exact_time,
                "{command}: exact {exact_time:?}, approximate {approx_time:?}"
            );
        }
    }
}
