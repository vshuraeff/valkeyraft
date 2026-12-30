use bytes::Bytes;

use crate::{
    eq,
    normalize::{XADD_LUA, parse_ttl},
    options::{Options, c_string},
    parse_i64, resolve,
    spop::{LUA, LUA_1, LUA_1_NO_REPLY, LUA_NO_REPLY},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplyHelper {
    Spop,
    /// SPOP in the entries of builds before the candidates
    LegacySpop,
    Xadd,
}

impl ReplyHelper {
    pub fn source(self) -> &'static str {
        match self {
            Self::Spop => LUA_NO_REPLY,
            Self::LegacySpop => LUA_1_NO_REPLY,
            Self::Xadd => XADD_LUA,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum UnusedReply {
    /// leave out the backend command, but still run the entry's boundary reaps
    Skip,
    /// use native reply suppression for the whole entry
    Bulk,
    /// a known helper that needs its own verified outcome within a suppressed entry
    Helper(ReplyHelper),
    /// the command's native output has fixed size independent of stored data
    Small,
}

/// apply-side policy for a normalized command whose original reply has no receiver.
/// see docs/transaction-replies.md for source and scope.
pub fn unused_reply(argv: &[Bytes]) -> UnusedReply {
    use UnusedReply::{Bulk, Skip, Small};

    if crate::script::is_prepared_lookup(argv) {
        return Skip;
    }
    let Ok((parent, command)) = resolve(argv) else {
        return Bulk;
    };
    if let Some(parent) = parent {
        return match (parent.name, command.name) {
            (
                "pubsub",
                "channels" | "help" | "numpat" | "numsub" | "shardchannels" | "shardnumsub",
            )
            | ("xinfo", "consumers" | "groups" | "help" | "stream")
            | ("script", "help")
            | ("client", "help") => Skip,
            ("acl", "setuser" | "setrole" | "deluser" | "delrole")
            | ("object", "encoding" | "freq" | "idletime" | "refcount")
            | ("slowlog", "len") => Small,
            _ => Bulk,
        };
    }
    match command.name {
        "eval" => match argv.get(1).map(Bytes::as_ref) {
            Some(script) if script == LUA.as_bytes() => UnusedReply::Helper(ReplyHelper::Spop),
            Some(script) if script == LUA_1.as_bytes() => {
                UnusedReply::Helper(ReplyHelper::LegacySpop)
            }
            Some(script) if script == XADD_LUA.as_bytes() => UnusedReply::Helper(ReplyHelper::Xadd),
            _ => Bulk,
        },
        "command" | "info" | "lolwut" => Skip,
        "bitcount" | "bitfield_ro" | "bitpos" | "get" | "getbit" | "getrange" | "lcs" | "mget"
        | "strlen" | "substr" => Skip,
        "geodist" | "geohash" | "geopos" | "geosearch" => Skip,
        "hexists" | "hget" | "hgetall" | "hkeys" | "hlen" | "hmget" | "hrandfield" | "hscan"
        | "hstrlen" | "hvals" => Skip,
        "lindex" | "llen" | "lpos" | "lrange" => Skip,
        "phget" | "phgetall" | "phmget" | "phpathcount" | "phpathexists" | "phpathscan"
        | "phprefixes" | "phscan" => Skip,
        "scard" | "sdiff" | "sinter" | "sintercard" | "sismember" | "smembers" | "smismember"
        | "srandmember" | "sscan" | "sunion" => Skip,
        "xlen" | "xpending" | "xrange" | "xrevrange" => Skip,
        "xread" | "wait" => Skip,
        "zcard" | "zcount" | "zdiff" | "zinter" | "zintercard" | "zlexcount" | "zmscore"
        | "zrandmember" | "zrange" | "zrangebylex" | "zrangebyscore" | "zrank" | "zrevrange"
        | "zrevrangebylex" | "zrevrangebyscore" | "zrevrank" | "zscan" | "zscore" | "zunion" => {
            Skip
        }
        "dbsize" | "dump" | "exists" | "expiretime" | "keys" | "pexpiretime" | "pttl"
        | "randomkey" | "scan" | "ttl" | "type" => Skip,
        "sort" | "sort_ro" => match Options::parse(command.name, argv) {
            Ok(Options::Sort(o)) if o.store.is_none() => Skip,
            Ok(Options::Sort(_)) => Small,
            _ => Bulk,
        },
        "georadius" | "georadius_ro" | "georadiusbymember" | "georadiusbymember_ro" => {
            match Options::parse(command.name, argv) {
                Ok(Options::Geo(None)) => Skip,
                Ok(Options::Geo(Some(_))) => Small,
                _ => Bulk,
            }
        }
        "getex" if argv.len() == 2 => Skip,
        "set" => {
            // If the shared grammar refuses the form, preserve native validation under
            // suppression. A stored entry may predate option-word validation.
            if !argv[3..].iter().any(|arg| native_word(arg, "get"))
                || parse_ttl("set", argv)
                    .is_ok_and(|options| !options.iter().any(|&(at, _)| eq(&argv[at], "get")))
            {
                Small
            } else {
                Bulk
            }
        }
        // Successful results are scalar numbers, statuses, IDs or fixed-size tuples.
        // Keep this list positive. In particular, BITFIELD and XDELEX have variable arity.
        "append" | "bitop" | "copy" | "decr" | "decrby" | "del" | "delex" | "delifeq"
        | "expire" | "expireat" | "flushdb" | "geoadd" | "geosearchstore" | "hdel" | "hincrby"
        | "hmset" | "hset" | "hsetnx" | "incr" | "incrby" | "lastsave" | "linsert" | "lpush"
        | "lpushx" | "lrem" | "lset" | "ltrim" | "move" | "mset" | "msetex" | "msetnx"
        | "persist" | "pexpire" | "pexpireat" | "pfadd" | "pfcount" | "pfmerge" | "phdel"
        | "phmset" | "phpathdel" | "phset" | "psetex" | "publish" | "rename" | "renamenx"
        | "restore" | "rpush" | "rpushx" | "sadd" | "sdiffstore" | "select" | "setbit"
        | "setex" | "setnx" | "setrange" | "sinterstore" | "smove" | "spublish" | "srem"
        | "sunionstore" | "swapdb" | "time" | "touch" | "unlink" | "xadd" | "xdel" | "xsetid"
        | "xtrim" | "zadd" | "zdiffstore" | "zincrby" | "zinterstore" | "zrangestore" | "zrem"
        | "zremrangebylex" | "zremrangebyrank" | "zremrangebyscore" | "zunionstore" => Small,
        _ => Bulk,
    }
}

/// reply positions implied by arguments, independent of stored lengths.
/// counts with replacement charge every draw, including each value or score.
/// None means the element count overflowed.
pub fn reply_elements(argv: &[Bytes]) -> Option<u64> {
    let Ok((parent, command)) = resolve(argv) else {
        return Some(0);
    };
    if let Some(parent) = parent {
        return if parent.name == "pubsub" && matches!(command.name, "numsub" | "shardnumsub") {
            u64::try_from(argv.len() - 2).ok()?.checked_mul(2)
        } else {
            Some(0)
        };
    }
    match command.name {
        "mget" => u64::try_from(argv.len() - 1).ok(),
        "geohash" | "geopos" | "hmget" | "smismember" | "zmscore" => {
            u64::try_from(argv.len() - 2).ok()
        }
        "hgetdel" => match named_group(&argv[2..], "fields") {
            Some((names, [])) => u64::try_from(names.len()).ok(),
            _ => Some(0),
        },
        "xdelex" => {
            let mut ids = &argv[2..];
            if ids.first().is_some_and(|mode| {
                ["keepref", "delref", "acked"]
                    .iter()
                    .any(|word| native_word(mode, word))
            }) {
                ids = &ids[1..];
            }
            match named_group(ids, "ids") {
                Some((ids, [])) if ids.iter().all(|id| stream_id(id)) => {
                    u64::try_from(ids.len()).ok()
                }
                _ => Some(0),
            }
        }
        "bitfield" | "bitfield_ro" => bitfield_elements(&argv[2..], command.name == "bitfield_ro"),
        "phget" => u64::try_from(argv.len() - 3).ok(),
        "phmget" => {
            let mut groups = &argv[2..];
            let mut total = 0_u64;
            while let [_, group @ ..] = groups {
                let Some((fields, rest)) = named_group(group, "fields") else {
                    return Some(0);
                };
                total = total.checked_add(u64::try_from(fields.len()).ok()?)?;
                groups = rest;
            }
            Some(total)
        }
        "srandmember" | "hrandfield" | "zrandmember" => {
            let width = match argv {
                [_, _, _] => 1,
                [_, _, _, opt]
                    if (command.name == "hrandfield" && native_word(opt, "withvalues"))
                        || (command.name == "zrandmember" && native_word(opt, "withscores")) =>
                {
                    2
                }
                _ => return Some(0),
            };
            argv.get(2)
                .and_then(|count| parse_i64(count))
                .filter(|&count| count < 0)
                .map_or(Some(0), |count| count.unsigned_abs().checked_mul(width))
        }
        _ => Some(0),
    }
}

fn named_group<'a>(group: &'a [Bytes], token: &str) -> Option<(&'a [Bytes], &'a [Bytes])> {
    let [marker, count, names @ ..] = group else {
        return None;
    };
    if !native_word(marker, token) {
        return None;
    }
    let count = usize::try_from(parse_i64(count)?)
        .ok()
        .filter(|&n| n != 0)?;
    names.split_at_checked(count)
}

fn stream_id(id: &[u8]) -> bool {
    // Valkey copies the ID into a 128-byte C buffer before splitting it.
    id.len() < 128
        && c_string(id).splitn(2, |&b| b == b'-').all(|n| {
            std::str::from_utf8(n).is_ok_and(|n| {
                n.trim_start_matches([' ', '\t', '\n', '\r', '\x0b', '\x0c'])
                    .parse::<u64>()
                    .is_ok()
            })
        })
}

fn bitfield_elements(mut ops: &[Bytes], read_only: bool) -> Option<u64> {
    let mut count = 0_u64;
    while let [op, ..] = ops {
        if native_word(op, "overflow") {
            let [_, mode, rest @ ..] = ops else {
                return Some(0);
            };
            if !["wrap", "sat", "fail"]
                .iter()
                .any(|word| native_word(mode, word))
            {
                return Some(0);
            }
            ops = rest;
            continue;
        }
        let (format, offset, rest) = match ops {
            [_, format, offset, rest @ ..] if native_word(op, "get") => (format, offset, rest),
            [_, format, offset, value, rest @ ..]
                if !read_only
                    && (native_word(op, "set") || native_word(op, "incrby"))
                    && parse_i64(value).is_some() =>
            {
                (format, offset, rest)
            }
            _ => return Some(0),
        };
        let [sign @ (b'i' | b'u'), width @ ..] = &format[..] else {
            return Some(0);
        };
        let max = if *sign == b'i' { 64 } else { 63 };
        let Some(width) = parse_i64(width).filter(|n| (1..=max).contains(n)) else {
            return Some(0);
        };
        let offset = match offset.strip_prefix(b"#") {
            Some(index) => parse_i64(index).and_then(|n| n.checked_mul(width)),
            None => parse_i64(offset),
        };
        if !offset.is_some_and(|n| n >= 0) {
            return Some(0);
        }
        count = count.checked_add(1)?;
        ops = rest;
    }
    Some(count)
}

/// these options use C string comparison in Valkey and are passed through at ingress
fn native_word(arg: &[u8], word: &str) -> bool {
    eq(c_string(arg), word)
}

#[cfg(test)]
mod tests {
    use sha2::{Digest, Sha256};

    use super::*;

    #[test]
    fn helpers_match_the_text_recorded_in_historical_entries() {
        for (source, hash) in [
            (
                LUA_1,
                "4da3be8df9f74101527d595400215dd85e72c98b7b7a7fc284f7babf4b744cf4",
            ),
            (
                XADD_LUA,
                "bd5420e4d2b33c87e98055b9612d7231daa0567844a5433191720621c47288ed",
            ),
        ] {
            assert_eq!(format!("{:x}", Sha256::digest(source)), hash);
        }
    }

    fn args(words: &[&'static str]) -> Vec<Bytes> {
        words.iter().copied().map(Bytes::from).collect()
    }

    #[test]
    fn policy_checks_option_positions_and_retains_stateful_reads() {
        use UnusedReply::{Skip, Small};

        let cases: &[(&[&str], UnusedReply)] = &[
            (&["SORT", "k", "BY", "nosort", "GET", "STORE"], Skip),
            (&["SORT", "k", "STORE", "output"], Small),
            (&["SORT_RO", "k", "LIMIT", "0", "2"], Skip),
            (&["GEORADIUS", "k", "0", "0", "1", "m"], Skip),
            (
                &["GEORADIUS", "k", "0", "0", "1", "m", "STOREDIST", "out"],
                Small,
            ),
            (&["GEORADIUSBYMEMBER", "k", "STORE", "1", "m"], Skip),
            (
                &["GEORADIUSBYMEMBER", "k", "x", "1", "m", "STORE", "out"],
                Small,
            ),
            (&["SET", "k", "GET", "IFNE", "get"], Small),
            (&["PFCOUNT", "h"], Small),
            (&["TOUCH", "h"], Small),
        ];
        for (argv, want) in cases {
            assert_eq!(&unused_reply(&args(argv)), want, "{argv:?}");
        }
        for (argv, helper) in [
            (&["SPOP", "k"][..], ReplyHelper::Spop),
            (&["XADD", "k", "*", "f", "v"][..], ReplyHelper::Xadd),
        ] {
            let normalized = crate::normalize(&args(argv), 1, 2, 0).unwrap();
            assert_eq!(
                unused_reply(&normalized.cmds[0]),
                UnusedReply::Helper(helper)
            );
        }
    }

    #[test]
    fn data_returning_writes_use_native_suppression() {
        use UnusedReply::{Bulk, Skip, Small};
        let cases: &[(&[&str], UnusedReply)] = &[
            (&["GETEX", "k", "PXAT", "0", "PXAT", "110"], Bulk),
            (&["GETEX", "k", "EXAT", "2000"], Bulk),
            (&["GETEX", "k", "PERSIST"], Bulk),
            (&["GETEX", "k"], Skip),
            (&["SET", "k", "value", "IFNE", "get", "GET"], Bulk),
            (&["SET", "k", "value", "IFNE", "get"], Small),
            (&["SET", "k", "value", "XX", "GET"], Bulk),
            (&["GETSET", "k", "value"], Bulk),
            (&["GETDEL", "k"], Bulk),
            (&["HGETDEL", "k", "FIELDS", "2", "f", "f"], Bulk),
            (&["LMOVE", "list", "list", "RIGHT", "LEFT"], Bulk),
            (&["RPOPLPUSH", "list", "other"], Bulk),
            (&["LPOP", "list", "1"], Bulk),
            (&["ZPOPMAX", "set"], Bulk),
            (&["BITFIELD", "k", "SET", "u8", "0", "1"], Bulk),
            (&["XDELEX", "s", "IDS", "1", "1-0"], Bulk),
            (&["XREAD", "STREAMS", "s", "0"], Skip),
            (&["XREAD", "BLOCK", "0", "STREAMS", "s", "0"], Skip),
        ];
        for (argv, expected) in cases {
            assert_eq!(&unused_reply(&args(argv)), expected, "{argv:?}");
        }
    }

    #[test]
    fn generated_and_metadata_replies_never_take_the_small_path() {
        use UnusedReply::{Bulk, Skip, Small};
        for (argv, expected) in [
            (&["LOLWUT", "VERSION", "5", "8"][..], Skip),
            (&["COMMAND"][..], Skip),
            (&["INFO", "keyspace"][..], Skip),
            (&["CONFIG", "GET", "databases"][..], Bulk),
            (&["MEMORY", "USAGE", "k"][..], Bulk),
            (&["LATENCY", "HISTOGRAM", "get"][..], Bulk),
            (&["ROLE"][..], Bulk),
            (&["CLIENT", "HELP"][..], Skip),
            (&["TIME"][..], Small),
        ] {
            assert_eq!(unused_reply(&args(argv)), expected, "{argv:?}");
        }
        for argv in [
            &["GETEX"][..],
            &["GETSET", "key"][..],
            &["unclassified"][..],
        ] {
            assert_eq!(unused_reply(&args(argv)), Bulk, "{argv:?}");
        }
    }

    #[test]
    fn unbounded_reply_inventory_covers_the_routed_command_table() {
        use crate::{Class, table::COMMANDS};

        let mut bulk = Vec::new();
        for top in COMMANDS {
            let commands = match top.class {
                Class::Sub(subs) => subs,
                _ => std::slice::from_ref(top),
            };
            for command in commands {
                if !matches!(command.class, Class::Read | Class::Write | Class::Block) {
                    continue;
                }
                let mut argv = args(&[top.name]);
                let name = if command.name == top.name {
                    top.name.to_owned()
                } else {
                    argv.push(Bytes::from_static(command.name.as_bytes()));
                    format!("{}|{}", top.name, command.name)
                };
                argv.resize(
                    command.arity.unsigned_abs() as usize,
                    Bytes::from_static(b"k"),
                );
                if top.name == "xread" {
                    argv = args(&["XREAD", "STREAMS", "k", "0"]);
                }
                assert!(resolve(&argv).is_ok(), "{name}");
                if unused_reply(&argv) == UnusedReply::Bulk {
                    bulk.push(name);
                }
            }
        }
        // Bare representatives of FLUSHALL and SPOP are checked before normalization here.
        let expected = "\
            bitfield blmove blmpop blpop brpop brpoplpush bzmpop bzpopmax bzpopmin commandlog|get commandlog|help commandlog|len config|get config|help \
            config|info flushall getdel getset hgetdel hincrbyfloat hotkeys|get hotkeys|help \
            incrbyfloat increx latency|doctor latency|graph latency|help latency|histogram \
            latency|history latency|latest lmove lmpop lpop memory|doctor memory|help \
            memory|malloc-stats memory|stats memory|usage object|help role rpop rpoplpush \
            slowlog|get slowlog|help spop xdelex zmpop zpopmax zpopmin";
        assert_eq!(bulk, expected.split_ascii_whitespace().collect::<Vec<_>>());
    }

    #[test]
    fn argument_budget_counts_repeated_positions_and_replacement() {
        let cases: &[(&[&str], Option<u64>)] = &[
            (&["MGET", "k", "k"], Some(2)),
            (&["HMGET", "k", "f", "f", "g"], Some(3)),
            (&["HGETDEL", "k", "FIELDS", "2", "f", "f"], Some(2)),
            (&["HGETDEL", "k", "FIELDS", "1", "f", "f"], Some(0)),
            (&["XDELEX", "k", "ACKED", "IDS", "2", "1-0", "1-0"], Some(2)),
            (&["XDELEX", "k", "IDS", "1", "*"], Some(0)),
            (
                &[
                    "BITFIELD", "k", "GET", "i8", "#0", "OVERFLOW", "SAT", "INCRBY", "u8", "8", "1",
                ],
                Some(2),
            ),
            (
                &["BITFIELD_RO", "k", "GET", "i8", "0", "GET", "u8", "8"],
                Some(2),
            ),
            (
                &["BITFIELD_RO", "k", "GET", "i8", "0", "SET", "u8", "8", "1"],
                Some(0),
            ),
            (&["BITFIELD", "k", "GET", "u64", "0"], Some(0)),
            (&["LPOP", "k", "3"], Some(0)),
            (&["GEOPOS", "k", "m", "m"], Some(2)),
            (
                &[
                    "PHMGET", "k", "p", "FIELDS", "2", "f", "f", "q", "FIELDS", "1", "g",
                ],
                Some(3),
            ),
            (&["PUBSUB", "NUMSUB", "c", "c"], Some(4)),
            (&["SRANDMEMBER", "s", "-3"], Some(3)),
            (&["HRANDFIELD", "h", "-3", "WITHVALUES"], Some(6)),
            (&["ZRANDMEMBER", "z", "-3", "WITHSCORES"], Some(6)),
            (&["ZRANDMEMBER", "z", "-3", "anything"], Some(0)),
            (&["SRANDMEMBER", "s", "3"], Some(0)),
            (&["LRANGE", "l", "0", "-1"], Some(0)),
            (&["MGET"], Some(0)),
        ];
        for &(argv, want) in cases {
            assert_eq!(reply_elements(&args(argv)), want, "{argv:?}");
        }
        let mut overflowing = args(&["HRANDFIELD", "h", "0", "WITHVALUES"]);
        overflowing[2] = Bytes::from(i64::MIN.to_string());
        assert_eq!(reply_elements(&overflowing), None);
    }
}
