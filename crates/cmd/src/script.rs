//! scripts behind the guarded Lua preamble (docs/decisions.md B3): the preamble, whose key-spec
//! table is generated from the route table, the origin-side normalisation of EVAL, EVAL_RO and the
//! SCRIPT subcommands, and the helpers that keep the script registry in db 16.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::sync::OnceLock;

use bytes::{Bytes, BytesMut};
use valkeyraft_proto::script::{self as wire, MAX_FUNCTION, MAX_SOURCE};
use valkeyraft_proto::{INFRA_ERRORS, SCRIPT_GUARD};

use valkeyraft_resp::{encode, parse_bulk, split_array};
pub use wire::sha1;

use crate::normalize::{b, num, single};
use crate::{
    Begin, Class, Cmd, CmdError, Find, NOT_INT, Normalized, ReplyPick, parse_i64, quoted, table,
};

/// a command of the scripting family (route table class Script)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScriptCmd {
    Eval,
    EvalRo,
    EvalSha,
    EvalShaRo,
    /// SCRIPT LOAD
    Load,
    /// SCRIPT FLUSH
    Flush,
    /// SCRIPT EXISTS
    Exists,
    /// SCRIPT SHOW
    Show,
    /// SCRIPT HELP
    Help,
}

impl ScriptCmd {
    /// a normalised command of this kind may run on the unflagged read pool: valkey refuses
    /// writes in EVAL_RO itself, and the registry reads are EVAL_RO helpers
    pub fn on_read_pool(self) -> bool {
        matches!(
            self,
            ScriptCmd::EvalRo | ScriptCmd::EvalShaRo | ScriptCmd::Help
        )
    }

    /// a subcommand of SCRIPT (its ACL name is script|<sub>)
    pub fn is_subcommand(self) -> bool {
        !matches!(
            self,
            ScriptCmd::Eval | ScriptCmd::EvalRo | ScriptCmd::EvalSha | ScriptCmd::EvalShaRo
        )
    }

    /// replicated (true) or served locally (false), for the command lists
    pub(crate) fn replicated(self) -> bool {
        matches!(
            self,
            ScriptCmd::Eval | ScriptCmd::EvalSha | ScriptCmd::Load | ScriptCmd::Flush
        )
    }

    pub(crate) fn note(self) -> &'static str {
        match self {
            ScriptCmd::Eval => {
                "orders a guarded script by content, registering the body when needed"
            }
            ScriptCmd::EvalSha => {
                "resolves the script identity at the origin and orders the guarded call"
            }
            ScriptCmd::EvalRo => "runs the guarded script on the local read pool",
            ScriptCmd::EvalShaRo => {
                "resolves the script identity and runs it on the local read pool"
            }
            ScriptCmd::Load => "records the body in the script registry, replies its sha1",
            ScriptCmd::Flush => "clears client script aliases",
            ScriptCmd::Exists | ScriptCmd::Show => "read from the script registry",
            ScriptCmd::Help => "read from the local backend",
        }
    }
}

pub(crate) fn command(parent: Option<&Cmd>, cmd: &Cmd) -> ScriptCmd {
    match (parent.is_some(), cmd.name) {
        (false, "eval") => ScriptCmd::Eval,
        (false, "eval_ro") => ScriptCmd::EvalRo,
        (false, "evalsha") => ScriptCmd::EvalSha,
        (false, "evalsha_ro") => ScriptCmd::EvalShaRo,
        (true, "load") => ScriptCmd::Load,
        (true, "flush") => ScriptCmd::Flush,
        (true, "exists") => ScriptCmd::Exists,
        (true, "show") => ScriptCmd::Show,
        (true, "help") => ScriptCmd::Help,
        (_, other) => unreachable!("script command without a ScriptCmd: {other}"),
    }
}

/// argv[0] of a SCRIPT SHOW inside MULTI whose body the origin resolved at EXEC (argv[1])
const SHOWN: &[u8] = b"script show resolved";

/// argv[0] of SCRIPT EXISTS resolved at EXEC; the remaining arguments are its integer results
const EXISTS_RESOLVED: &[u8] = b"script exists resolved";
const PREPARED: &[u8] = b"script prepared";
const PREPARE_ERROR: &[u8] = b"script prepare error";
pub const LOCAL_PREPARED: &[u8] = b"script local prepared";

const COMPILER: &str = concat!(
    include_str!("script/transform.lua"),
    "\n",
    include_str!("script/compile.lua"),
);

const EXISTS_RESOLVED_LUA: &str =
    "local out = {} for i = 1, #ARGV do out[i] = tonumber(ARGV[i]) end return out";
const SHOW_RESOLVED_LUA: &str = "return ARGV[1]";

pub const NOSCRIPT: &str = "NOSCRIPT No matching script.";

/// commands reviewed for scripts against Valkey 9.2.2 (docs/scripts.md).
/// an ordinary route-table addition alone does not admit a command to Lua.
fn reviewed_commands() -> impl Iterator<Item = &'static str> {
    include_str!("script/commands.tsv")
        .lines()
        .skip(1)
        .map(|row| {
            row.split_once('\t')
                .expect("script command inventory row")
                .0
        })
}

/// keyless commands a script may run whatever their route-table class; the preamble answers
/// them with 0 (B3, B4)
const PUBLISHES: &[&str] = &["publish", "spublish"];
const KEYLESS_READS: &[&str] = &["ping", "echo"];

/// Lua table constructors: allowed command -> key specs, and the write commands among them
fn lua_tables() -> (String, String) {
    let (mut specs, mut writes) = (String::from("{"), String::from("{"));
    let mut reviewed: HashSet<_> = reviewed_commands().collect();
    let mut put = |name: &str, cmd: &Cmd| {
        if !reviewed.remove(name) {
            return false;
        }
        let write = match cmd.class {
            Class::Write => true,
            Class::Read => false,
            _ => unreachable!("unsupported route for Lua command {name}"),
        };
        write!(specs, "[\"{name}\"]={},", lua_spec(cmd)).expect("writing to String");
        if write {
            write!(writes, "[\"{name}\"]=true,").expect("writing to String");
        }
        true
    };
    let mut parents = Vec::new();
    for c in table::COMMANDS {
        match c.class {
            Class::Sub(subs) => {
                let mut any = false;
                for s in subs {
                    any |= put(&format!("{}|{}", c.name, s.name), s);
                }
                if any {
                    parents.push(c.name);
                }
            }
            _ => {
                put(c.name, c);
            }
        }
    }
    for p in parents {
        write!(specs, "[\"{p}\"]=true,").expect("writing to String");
    }
    for p in PUBLISHES {
        write!(specs, "[\"{p}\"]=0,").expect("writing to String");
        write!(writes, "[\"{p}\"]=true,").expect("writing to String");
    }
    for name in KEYLESS_READS {
        write!(specs, "[\"{name}\"]=0,").expect("writing to String");
    }
    assert!(
        reviewed.is_empty(),
        "unknown reviewed Lua commands: {reviewed:?}"
    );
    specs.push('}');
    writes.push('}');
    (specs, writes)
}

/// 0: no keys; n: one key at argv[n]; false: the Lua grammar must supply keys.
fn lua_spec(cmd: &Cmd) -> String {
    // Their route parser supplies option-dependent keys beyond the static key spec.
    if matches!(cmd.name, "georadius" | "georadiusbymember" | "xread") {
        return "false".into();
    }
    match cmd.keys {
        [] => "0".into(),
        [(Begin::Index(i), Find::Range(0, 1, 0))] => i.to_string(),
        _ => {
            let mut out = String::from("{");
            for (begin, find) in cmd.keys {
                let Begin::Index(i) = begin else {
                    return "false".into();
                };
                write!(out, "{{{i},").expect("writing to String");
                out += &match find {
                    Find::Range(last, step, 0) => format!("'r',{last},{step}}},"),
                    Find::Range(..) => return "false".into(),
                    Find::Keynum(idx, first, step) => format!("'n',{idx},{first},{step}}},"),
                };
            }
            out.push('}');
            out
        }
    }
}

/// the Lua set of the applier's infrastructure error codes
fn lua_infra() -> String {
    let mut out = String::from("{");
    for code in INFRA_ERRORS {
        write!(out, "[\"{}\"]=true,", String::from_utf8_lossy(code)).expect("writing to String");
    }
    out.push_str("VRFAULT=true");
    out.push('}');
    out
}

const PREAMBLE_SOURCE: &str = include_str!("script/preamble.lua");
pub fn guard_preamble() -> &'static str {
    static PREAMBLE: OnceLock<String> = OnceLock::new();
    PREAMBLE.get_or_init(|| {
        let names = include_str!("script/compile.lua")
            .lines()
            .find(|line| line.starts_with("local NAMES = "))
            .expect("compiler shadow list");
        let source = PREAMBLE_SOURCE
            .replacen("__COMPILE__", names, 1)
            .replacen("__RUN__", include_str!("script/run.lua"), 1)
            .replacen("__STATE__", include_str!("script/budget.lua"), 1)
            .replacen("__WORK_LIMIT__", &wire::WORK_LIMIT.to_string(), 1)
            .replacen("__MEMORY_LIMIT__", &wire::MEMORY_LIMIT.to_string(), 1)
            .replacen("__ACCOUNT__", wire::BUDGET, 1);
        render_preamble(&source)
    })
}

fn render_preamble(source: &str) -> String {
    let (specs, writes) = lua_tables();
    let mut out = String::from(SCRIPT_GUARD);
    let source = source.replacen(
        "__NATIVE_BUDGET__",
        concat!(
            include_str!("script/native_budget.lua"),
            "\n",
            include_str!("script/stream_budget.lua"),
            "\n",
            include_str!("script/path_budget.lua"),
        ),
        1,
    );
    let source = source.replacen(
        "__STRING_BUDGET__",
        concat!(
            include_str!("script/string_budget.lua"),
            "\n",
            include_str!("script/pattern_budget.lua"),
        ),
        1,
    );
    let source = source.replacen(
        "__CODEC_BUDGET__",
        include_str!("script/codec_budget.lua"),
        1,
    );
    for line in source.lines().map(str::trim) {
        if !line.is_empty() && !line.starts_with("--") {
            out.push(' ');
            out += line;
        }
    }
    out.replacen("__SPECS__", &specs, 1)
        .replacen("__WRITES__", &writes, 1)
        .replacen("__INFRA__", &lua_infra(), 1)
}

pub fn prepare_code(body: &Bytes) -> Result<Vec<Bytes>, CmdError> {
    if body.len() > MAX_SOURCE {
        return Err(CmdError("ERR script source exceeds 64 KiB".into()));
    }
    let (_, source) = split_shebang(body)?;
    static PREPARE: OnceLock<String> = OnceLock::new();
    let lua = PREPARE.get_or_init(|| {
        format!(
            r#"{COMPILER}
local f, e, source = compile(ARGV[1])
if not f then return redis.error_reply('ERR Error compiling script (new function): ' .. e) end
if #source > {MAX_FUNCTION} then return redis.error_reply('ERR transformed script exceeds the size limit') end
local wrapper, problem = loadstring(ARGV[2] .. "('', " .. source .. ')', '@user_script')
if not wrapper then return redis.error_reply('ERR Error compiling script (new function): ' .. problem) end
return source"#
        )
    });
    Ok(helper(lua, &[body.slice_ref(source), b(guard_preamble())]))
}

pub fn prepared_code(body: Bytes, function: Bytes) -> Option<wire::Code> {
    wire::Code::new(
        wire::guard_id(guard_preamble().as_bytes())?,
        no_writes(&body),
        body,
        function,
    )
}

pub fn prepared_command(steps: Vec<Vec<Bytes>>) -> Vec<Bytes> {
    let mut argv = vec![Bytes::from_static(PREPARED)];
    argv.extend(steps.iter().map(|step| {
        let mut packed = BytesMut::new();
        encode::command(&mut packed, step);
        packed.freeze()
    }));
    argv
}

pub fn prepare_error(text: &str) -> Vec<Bytes> {
    vec![
        Bytes::from_static(PREPARE_ERROR),
        Bytes::copy_from_slice(text.as_bytes()),
    ]
}

pub fn prepared_error_reply(argv: &[Bytes]) -> Option<Bytes> {
    if argv.first()?.as_ref() != PREPARE_ERROR {
        return None;
    }
    let mut frame = BytesMut::new();
    encode::error(&mut frame, &argv[1]);
    Some(frame.freeze())
}

pub fn observe_show(body: Option<Bytes>) -> Vec<Bytes> {
    match body {
        Some(body) => vec![Bytes::from_static(SHOWN), body],
        None => prepare_error(NOSCRIPT),
    }
}

pub fn observe_exists(found: impl Iterator<Item = bool>) -> Vec<Bytes> {
    std::iter::once(Bytes::from_static(EXISTS_RESOLVED))
        .chain(found.map(|found| b(if found { "1" } else { "0" })))
        .collect()
}

pub fn registry_snapshot(shas: &BTreeMap<Bytes, bool>, limit: usize, fifo: bool) -> Vec<Bytes> {
    const LUA: &str = r#"redis.call('SELECT','16')
local left = tonumber(ARGV[1])
local aliases, out = {}, {}
local cold = false
for i = 3, #ARGV, 2 do
    local alias = redis.call('HGET', KEYS[1], ARGV[i])
    aliases[i] = alias
    if not alias then cold = true end
    if alias and ARGV[i+1] == '1' then
        left = left - redis.call('HSTRLEN', KEYS[2], string.sub(alias, 2))
        if left < 0 then return redis.error_reply('ERR script registry snapshot exceeds the size limit') end
    end
end
for i = 3, #ARGV, 2 do
    local alias = aliases[i]
    local code = alias and ARGV[i+1] == '1' and redis.call('HGET', KEYS[2], string.sub(alias, 2))
    out[#out+1] = {alias, code}
end
local ordered = false
if cold and ARGV[2] == '1' then
    ordered = {}
    local ids = redis.call('LRANGE', KEYS[3], 0, 10000)
    if #ids > 10000 then return redis.error_reply('ERR invalid script FIFO') end
    for i, id in ipairs(ids) do
        local len = redis.call('HSTRLEN', KEYS[4], id)
        if len == 0 or len > 512 then return redis.error_reply('ERR invalid script metadata') end
        ordered[i] = redis.call('HGET', KEYS[4], id)
    end
end
return {out, ordered}"#;
    let mut argv = vec![
        b("EVAL_RO"),
        b(LUA),
        b("4"),
        b(wire::ALIASES),
        b(wire::CODE),
        b(wire::FIFO),
        b(wire::META),
        Bytes::from(limit.to_string()),
        b(if fifo { "1" } else { "0" }),
    ];
    for (sha, code) in shas {
        argv.extend([sha.clone(), b(if *code { "1" } else { "0" })]);
    }
    argv
}

pub fn decode_code(packed: Bytes) -> Option<wire::Code> {
    let argv = split_array(&packed)
        .ok()?
        .into_iter()
        .map(|part| parse_bulk(part).map(|value| packed.slice_ref(value)))
        .collect::<Option<Vec<_>>>()?;
    match wire::Operation::parse(&argv).ok()? {
        Some(wire::Operation::Record {
            code,
            persistent: true,
        }) => Some(code),
        _ => None,
    }
}

fn prepared(argv: &[Bytes], seed: u64) -> Result<Normalized, CmdError> {
    let invalid = || CmdError("ERR invalid prepared script".into());
    let mut cmds = Vec::with_capacity(argv.len() - 1);
    let mut keys = Vec::new();
    let mut writes = false;
    for packed in &argv[1..] {
        let mut step = split_array(packed)
            .map_err(|_| invalid())?
            .into_iter()
            .map(|part| parse_bulk(part).map(|value| packed.slice_ref(value)))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(invalid)?;
        match wire::Operation::parse(&step).map_err(|_| invalid())? {
            Some(wire::Operation::Call(call)) => {
                writes |= !call.read_only;
                keys.extend_from_slice(&call.input[..call.numkeys]);
                step[6] = num((seed % 2_147_483_646 + 1) as i64);
            }
            Some(
                wire::Operation::Activate(_)
                | wire::Operation::Flush
                | wire::Operation::Record {
                    persistent: true, ..
                },
            ) => writes = true,
            _ => {}
        }
        cmds.push(step);
    }
    Ok(Normalized {
        reply: ReplyPick::Index(cmds.len().checked_sub(1).ok_or_else(invalid)?),
        cmds,
        keys,
        touches: Vec::new(),
        blind_ok: false,
        writes,
    })
}

/// valkey's evalExtractShebangFlags: None without a shebang, else the length of the shebang line
/// and whether its flags hold no-writes. errors carry valkey's texts
fn shebang(body: &[u8]) -> Result<Option<(usize, bool)>, CmdError> {
    if !body.starts_with(b"#!") {
        return Ok(None);
    }
    let end = body
        .iter()
        .position(|&c| c == b'\n')
        .ok_or_else(|| CmdError("ERR Invalid script shebang".into()))?;
    let mut parts = body[..end]
        .split(u8::is_ascii_whitespace)
        .filter(|p| !p.is_empty());
    let engine = parts.next().unwrap_or(b"#!");
    if engine != b"#!lua" {
        return Err(CmdError(format!(
            "ERR Could not find scripting engine '{}'",
            quoted(&engine[2..], usize::MAX)
        )));
    }
    let mut no_writes = false;
    for part in parts {
        let Some(flags) = part.strip_prefix(b"flags=") else {
            return Err(CmdError(format!(
                "ERR Unknown lua shebang option: {}",
                quoted(part, usize::MAX)
            )));
        };
        for flag in flags.split(|&c| c == b',') {
            match flag {
                b"no-writes" => no_writes = true,
                b"allow-oom" | b"allow-stale" | b"no-cluster" | b"allow-cross-slot-keys" => {}
                other => {
                    return Err(CmdError(format!(
                        "ERR Unexpected flag in script shebang: {}",
                        quoted(other, usize::MAX)
                    )));
                }
            }
        }
    }
    Ok(Some((end, no_writes)))
}

/// the body's shebang declares no-writes (an invalid shebang does not: the write path reports it)
pub fn no_writes(body: &[u8]) -> bool {
    matches!(shebang(body), Ok(Some((_, true))))
}

fn split_shebang(body: &[u8]) -> Result<(&[u8], &[u8]), CmdError> {
    Ok(match shebang(body)? {
        Some((end, _)) => (&body[..=end], &body[end..]),
        None => (&body[..0], body),
    })
}

/// valkey's numkeys checks of EVAL and EVALSHA argv, against the client's arguments
pub fn numkeys(argv: &[Bytes]) -> Result<(), CmdError> {
    let numkeys = parse_i64(&argv[2]).ok_or_else(|| CmdError(NOT_INT.into()))?;
    if numkeys < 0 {
        return Err(CmdError("ERR Number of keys can't be negative".into()));
    }
    if numkeys > (argv.len() - 3) as i64 {
        return Err(CmdError(
            "ERR Number of keys can't be greater than number of args".into(),
        ));
    }
    Ok(())
}

/// the errors of EVALSHA[_RO] argv that valkey gives before it looks the sha up: a sha that is
/// not 40 characters long is NOSCRIPT, then numkeys (probed on 9.2.2, also as EXEC elements)
pub fn evalsha_check(argv: &[Bytes]) -> Result<(), CmdError> {
    if argv[1].len() != 40 {
        return Err(CmdError(NOSCRIPT.into()));
    }
    numkeys(argv)
}

fn helper(lua: &'static str, args: &[Bytes]) -> Vec<Bytes> {
    let mut out = vec![b("EVAL_RO"), b(lua), b("0")];
    out.extend_from_slice(args);
    out
}

/// SCRIPT HELP has no invocation to prepare.
pub(crate) fn normalize(cmd: ScriptCmd, argv: &[Bytes]) -> Result<Normalized, CmdError> {
    if cmd != ScriptCmd::Help {
        return Err(CmdError("ERR unprepared script command".into()));
    }
    Ok(read_command(argv.to_vec()))
}

fn read_command(argv: Vec<Bytes>) -> Normalized {
    Normalized {
        writes: false,
        ..single(argv, Vec::new(), false)
    }
}
/// lower trusted origin script operations into the entry
pub(crate) fn normalize_resolved(
    argv: &[Bytes],
    seed: u64,
) -> Option<Result<Normalized, CmdError>> {
    match argv.first().map(Bytes::as_ref)? {
        PREPARED => Some(prepared(argv, seed)),
        PREPARE_ERROR => Some(Err(CmdError(
            String::from_utf8_lossy(&argv[1]).into_owned(),
        ))),
        SHOWN => Some(Ok(read_command(helper(SHOW_RESOLVED_LUA, &argv[1..])))),
        EXISTS_RESOLVED => Some(Ok(read_command(helper(EXISTS_RESOLVED_LUA, &argv[1..])))),
        _ => None,
    }
}

/// Helpers used only to return the origin's registry observations in EXEC.
pub fn is_prepared_lookup(argv: &[Bytes]) -> bool {
    matches!(
        argv,
        [eval, source, keys, ..] if eval.as_ref() == b"EVAL_RO" && keys.as_ref() == b"0"
            && [SHOW_RESOLVED_LUA.as_bytes(), EXISTS_RESOLVED_LUA.as_bytes()].contains(&source.as_ref())
    )
}

/// Whether an ordered script submitted by the origin can publish to its own subscriber.
/// EXEC and standalone EVALSHA have already resolved the body at this point.
pub fn may_publish(argv: &[Bytes]) -> bool {
    prepared_invocation(argv).is_some_and(|(read_only, _)| !read_only)
}

/// Read-only flag and declared key count of the invocation resolved at the origin.
pub fn prepared_invocation(argv: &[Bytes]) -> Option<(bool, usize)> {
    if argv.first().is_none_or(|name| name.as_ref() != PREPARED) {
        return None;
    }
    let parts = split_array(argv.last()?).ok()?;
    if parse_bulk(parts.get(2)?)? != b"call" {
        return None;
    }
    let read_only = match parse_bulk(parts.get(5)?)? {
        b"0" => false,
        b"1" => true,
        _ => return None,
    };
    let keys = std::str::from_utf8(parse_bulk(parts.get(7)?)?)
        .ok()?
        .parse()
        .ok()?;
    Some((read_only, keys))
}
pub fn flush_ok(argv: &[Bytes]) -> bool {
    let mode = argv.get(2).map(|m| m.to_ascii_lowercase());
    argv.len() <= 3 && mode.is_none_or(|m| m == b"async" || m == b"sync")
}

#[cfg(test)]
mod tests;
