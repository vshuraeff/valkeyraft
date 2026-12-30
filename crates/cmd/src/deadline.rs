//! deadline effects of the backend commands in the replicated log.

use bytes::Bytes;

use crate::normalize::{Grp, XADD_LUA, last_of_groups};
use crate::spop::{LUA, LUA_1};
use crate::{Class, Options, options_of, parse_i64, resolve};

/// what a normalized command can do to key deadlines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadlineEffect {
    /// deadlines can be removed or transferred among declared keys in the entry's database.
    None,
    /// the command can also set this absolute deadline in milliseconds.
    Sets(i64),
    /// there is no bound on the command's effect on deadlines.
    Unknown,
}

use DeadlineEffect::{None as NoDeadline, Sets, Unknown};

/// classifies one command as it stands in the log, after normalization.
///
/// the caller must also check entry-wide effects such as database touches.
pub fn deadline_effect(argv: &[Bytes]) -> DeadlineEffect {
    let Ok((parent, cmd)) = resolve(argv) else {
        return Unknown;
    };
    if parent.is_some() {
        return if matches!(cmd.class, Class::Read) {
            NoDeadline
        } else {
            Unknown
        };
    }
    match cmd.name {
        "expireat" | "pexpireat" => {
            if options_of(argv, parent, cmd).is_err() {
                return Unknown;
            }
            absolute(&argv[2], if cmd.name == "expireat" { 1_000 } else { 1 })
        }
        "set" | "getex" | "increx" | "msetex" => {
            let Ok(Options::Ttl(parsed)) = options_of(argv, parent, cmd) else {
                return Unknown;
            };
            let last = last_of_groups(&parsed)[Grp::Expire as usize];
            match parsed.get(last).filter(|(_, opt)| opt.grp == Grp::Expire) {
                Some((i, opt)) => match opt.tok {
                    "pxat" => absolute(&argv[i + 1], 1),
                    "exat" => absolute(&argv[i + 1], 1_000),
                    "keepttl" | "persist" => NoDeadline,
                    _ => Unknown,
                },
                None => NoDeadline,
            }
        }
        "restore" => match (options_of(argv, parent, cmd), parse_i64(&argv[2])) {
            (Ok(Options::Restore { .. }), Some(0)) => NoDeadline,
            (Ok(Options::Restore { absolute: true }), Some(ms)) => Sets(ms.max(0)),
            _ => Unknown,
        },
        "copy" => match options_of(argv, parent, cmd) {
            Ok(Options::DestinationDb(None)) => NoDeadline,
            _ => Unknown,
        },
        "eval" if argv.len() >= 4 && argv[2].as_ref() == b"1" => {
            let body = argv[1].as_ref();
            if [LUA, LUA_1, XADD_LUA]
                .iter()
                .any(|text| body == text.as_bytes())
            {
                NoDeadline
            } else {
                Unknown
            }
        }
        "eval" | "eval_ro" | "evalsha" | "evalsha_ro" | "fcall" | "fcall_ro" | "function"
        | "script" | "select" | "move" | "swapdb" => Unknown,
        "blmove" | "blmpop" | "blpop" | "brpop" | "brpoplpush" | "bzmpop" | "bzpopmax"
        | "bzpopmin" | "wait" => NoDeadline,
        "append" | "bitfield" | "bitop" | "decr" | "decrby" | "del" | "delex" | "delifeq"
        | "flushdb" | "geoadd" | "georadius" | "georadiusbymember" | "geosearchstore"
        | "getdel" | "getset" | "hdel" | "hgetdel" | "hincrby" | "hincrbyfloat" | "hmset"
        | "hset" | "hsetnx" | "incr" | "incrby" | "incrbyfloat" | "linsert" | "lmove" | "lmpop"
        | "lpop" | "lpush" | "lpushx" | "lrem" | "lset" | "ltrim" | "mset" | "msetnx"
        | "persist" | "pfadd" | "pfcount" | "pfmerge" | "phdel" | "phmset" | "phpathdel"
        | "phset" | "publish" | "rename" | "renamenx" | "rpop" | "rpoplpush" | "rpush"
        | "rpushx" | "sadd" | "sdiffstore" | "setbit" | "setnx" | "setrange" | "sinterstore"
        | "smove" | "sort" | "spublish" | "srem" | "sunionstore" | "unlink" | "xadd" | "xdel"
        | "xdelex" | "xsetid" | "xtrim" | "zadd" | "zdiffstore" | "zincrby" | "zinterstore"
        | "zmpop" | "zpopmax" | "zpopmin" | "zrangestore" | "zrem" | "zremrangebylex"
        | "zremrangebyrank" | "zremrangebyscore" | "zunionstore" => NoDeadline,
        _ if matches!(cmd.class, Class::Read) => NoDeadline,
        _ => Unknown,
    }
}

fn absolute(arg: &[u8], unit: i64) -> DeadlineEffect {
    parse_i64(arg)
        .and_then(|n| n.checked_mul(unit))
        .map_or(Unknown, |ms| Sets(ms.max(0)))
}
