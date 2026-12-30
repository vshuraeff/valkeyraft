//! what is left of an entry's budget is replicated state: a script can turn it into data. so it follows
//! the arguments and logical counts alone, and a script never makes the guard report a backend fault

use super::script_limits::{EXCEEDED, REACHABLE, native, settled};
use super::{Conn, Reply, Valkey, enabled};

const UNEQUAL: &str = "ERR lexicographic range requires equal scores in a ValkeyRaft script";

/// two processes, and sorted sets that the second one never keeps compact
fn backends() -> [Valkey; 2] {
    [
        Valkey::start(),
        Valkey::start_with(&[
            "--enable-debug-command",
            "yes",
            "--zset-max-listpack-entries",
            "2",
        ]),
    ]
}

/// a key that is a table or a function has its place in a table by its address
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn the_account_does_not_follow_addresses() {
    if !enabled() {
        return;
    }
    let vks = backends();
    let mut conns = vks.each_ref().map(Valkey::conn);
    let mut calls: Vec<String> = REACHABLE
        .split_whitespace()
        .chain([
            "cjson.new().encode",
            "redis.call",
            "redis.error_reply",
            "redis.sha1hex",
        ])
        .map(|name| {
            format!(
                "local f = {name} if type(f) == 'function' then pcall(f, t) pcall(f, t, type) \
                 pcall(f, {{x = t}}) pcall(f, 1, t) end"
            )
        })
        .collect();
    calls.extend(
        [
            "local n = #t",
            "t[1] = nil",
            "local v = t.x",
            "pcall(function() t[nil] = 1 end)",
            "pcall(function() t.x = 1 end)",
            "pcall(function() t[t] = 1 end)",
            "pcall(function() for k in pairs(t) do break end end)",
            "pcall(function() for i, v in ipairs(t) do t[i] = nil end end)",
            "local u = {unpack(t)}",
            "pcall(next, t, 1)",
            "pcall(function() return t .. 'x' end)",
            "pcall(error, {err = t})",
        ]
        .map(String::from),
    );
    let slots: String = (1..=60).map(|i| format!(", [{i}] = 1")).collect();
    let mut wrong = Vec::new();
    let mut bodies = Vec::new();
    for key in ["{}", "function() end"] {
        for call in &calls {
            bodies.push(format!(
                "for i = 1, 40 do local t = {{[{key}] = 1{slots}}} {call} end return 1"
            ));
        }
        // the reply is measured as well, and valkey converts it
        bodies.push(format!("return {{[{key}] = 1{slots}}}"));
        bodies.push(format!("return {{map = {{[{key}] = 1{slots}}}}}"));
    }
    for body in &bodies {
        let [(one, first), (two, second)] = conns.each_mut().map(|c| settled(c, body, &[], &[]));
        assert!(!matches!(one, Reply::Error(_)), "{body}: {one:?}");
        assert!(!matches!(two, Reply::Error(_)), "{body}: {two:?}");
        if first != second {
            wrong.push(format!(
                "{first:?} {second:?} {}",
                body.replace(&slots, "..")
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// valkey defines a range by member for equal scores only: over others ZLEXCOUNT and a reverse read of
/// one range do not agree. so the guard refuses it before it counts or reads anything of the range
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_lexical_range_over_unequal_scores_is_refused_before_it_is_measured() {
    if !enabled() {
        return;
    }
    let vks = backends();
    let mut conns = vks.each_ref().map(Valkey::conn);
    let fill = "redis.call('DEL', KEYS[1]) redis.call('ZADD', KEYS[1], -1, 'a', 99999, 'z')
        local x = 1
        for i = 1, tonumber(ARGV[1]) do
          x = x * 7919 % 10007
          redis.call('ZADD', KEYS[1], x, 'm' .. (i * 104729) % 997)
        end
        return redis.call('ZCARD', KEYS[1])";
    let mut wrong = Vec::new();
    for size in ["1", "40", "700"] {
        for c in &mut conns {
            native(c, fill, &[b"z"], &[size.as_bytes()]);
        }
        for line in [
            "'ZLEXCOUNT', KEYS[1], low, high",
            "'ZRANGEBYLEX', KEYS[1], low, high",
            "'ZRANGEBYLEX', KEYS[1], low, high, 'LIMIT', 1, 5",
            "'ZREVRANGEBYLEX', KEYS[1], high, low",
            "'ZREMRANGEBYLEX', KEYS[1], low, high",
            "'ZRANGE', KEYS[1], low, high, 'BYLEX'",
            "'ZRANGE', KEYS[1], high, low, 'REV', 'BYLEX'",
            "'ZRANGE', KEYS[1], high, low, 'bylex', 'LIMIT', 0, 9, 'rev'",
            "'ZRANGESTORE', KEYS[2], KEYS[1], low, high, 'BYLEX'",
            "'ZRANGESTORE', KEYS[2], KEYS[1], high, low, 'BYLEX', 'REV'",
            "'ZRANGESTORE', KEYS[2], KEYS[1], high, low, 'REV', 'BYLEX', 'LIMIT', 1, 1",
        ] {
            let body = format!(
                "for i = 1, 40 do
                   local low, high = '[' .. (i % 2 == 0 and 'm' .. i * 17 or 'a'), '(m' .. i * 23
                   local reply = redis.pcall({line})
                   if type(reply) ~= 'table' or reply.err ~= ARGV[1] then return reply end
                 end
                 return 'refused'"
            );
            let [(one, first), (two, second)] = conns
                .each_mut()
                .map(|c| settled(c, &body, &[b"z", b"stored"], &[UNEQUAL.as_bytes()]));
            let refused = Reply::Bulk(Some(b"refused".to_vec()));
            if one != refused || two != refused || first != second {
                wrong.push(format!(
                    "{size}: {line}\n  {one:?} {first:?}\n  {two:?} {second:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// the guard counts a range before it reads it. every form of ZRANGESTORE answers as in valkey
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_stored_range_matches_valkey_in_every_form() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let zadd = |c: &mut Conn, key: &str, scores: [&str; 6]| {
        let mut call = vec!["ZADD", key];
        for (score, member) in scores.into_iter().zip(["b", "z", "c", "", "m", "b2"]) {
            call.extend([score, member]);
        }
        assert_eq!(c.call(&call), Reply::Int(6));
    };
    zadd(&mut c, "scores", ["1", "2", "3", "3", "-inf", "7.5"]);
    zadd(&mut c, "equal", ["0"; 6]);
    c.call(&["SET", "string", "text"]);
    let ranks = ["0", "-1", "2", "-3", "100", "x"];
    let scores = ["-inf", "+inf", "(2", "3", "(3", "x"];
    let members = ["-", "+", "[b", "(b", "[m", "m"];
    let mut lines = Vec::new();
    for (form, bounds, key) in [
        ("", ranks, "scores"),
        ("BYSCORE", scores, "scores"),
        ("BYLEX", members, "equal"),
        ("BYLEX", members, "string"),
        ("BYSCORE", scores, "none"),
    ] {
        for first in bounds {
            for last in bounds {
                for reversed in ["", "REV"] {
                    for limit in ["", "LIMIT 0 2", "LIMIT 1 -1", "LIMIT -1 3", "LIMIT 9 9"] {
                        lines.push(format!("{key} {first} {last} {form} {reversed} {limit}"));
                    }
                }
            }
        }
    }
    assert_eq!(lines.len(), 5 * 36 * 2 * 5);
    let (mut wrong, mut stored) = (Vec::new(), 0);
    for chunk in lines.chunks(30) {
        let calls: String = chunk
            .iter()
            .map(|line| {
                let words: Vec<_> = line.split_whitespace().map(|w| format!("'{w}'")).collect();
                format!("run({}) ", words.join(", "))
            })
            .collect();
        let body = format!(
            "local out = {{}}
             local function run(...)
               redis.call('SET', KEYS[1], 'replaced')
               out[#out + 1] = redis.pcall('ZRANGESTORE', KEYS[1], ...)
               local now = redis.pcall('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')
               out[#out + 1] = now.err and redis.call('GET', KEYS[1]) or now
             end
             {calls} return out"
        );
        let keys: [&[u8]; 5] = [b"target", b"scores", b"equal", b"string", b"none"];
        let expected = native(&mut c, &body, &keys, &[]);
        let (actual, _) = settled(&mut c, &body, &keys, &[]);
        assert_eq!(actual.items().len(), expected.items().len());
        let pairs = expected.items().chunks(2).zip(actual.items().chunks(2));
        for (line, (valkey, guard)) in chunk.iter().zip(pairs) {
            stored += usize::from(matches!(valkey[0], Reply::Int(1..)));
            if guard != valkey {
                wrong.push(format!("{line}\n  guard  {guard:?}\n  valkey {valkey:?}"));
            }
        }
    }
    assert!(stored > 150, "{stored}");
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// the account of a script that ends at its limit does not depend on where a table's walk ended
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_counter_that_spends_the_budget_ends_alike() {
    if !enabled() {
        return;
    }
    let vks = backends();
    let mut conns = vks.each_ref().map(Valkey::conn);
    let slots: String = (1..=60).map(|i| format!(", [{i}] = 1")).collect();
    for call in ["cmsgpack.pack", "cjson.encode"] {
        let body = format!(
            "for i = 1, 200 do local t = {{[{{}}] = 1{slots}}} pcall({call}, t) end
             local s, b = string.rep('x', 256000), 0 for i = 1, 440 do b = s < s end
             while true do redis.call('INCR', KEYS[1]) end"
        );
        let counts = conns.each_mut().map(|c| {
            c.call(&["DEL", "count"]);
            let (reply, _) = settled(c, &body, &[b"count"], &[]);
            assert_eq!(reply, Reply::Error(EXCEEDED.into()));
            c.call(&["GET", "count"]).text()
        });
        assert_eq!(counts[0], counts[1], "{call}");
    }
}

/// every reply that the guard examines, over the edges of valid data. a fault here would stop all nodes
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn valid_data_is_never_a_fault() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let highest = "18446744073709551615";
    // what a stream holds, and what is removed from it again
    let streams = [
        ("", ""),
        ("'5-1', 'f', 'v'", ""),
        ("'5-1', 'f', 'v'", "'5-1'"),
        ("'5-1', '', ''", ""),
        ("'0-1', 'f', 'v'", ""),
        ("'18446744073709551614-7', 'f', 'v'", ""),
        (
            "'18446744073709551614-7', 'f', 'v'",
            "'18446744073709551614-7'",
        ),
        ("'18446744073709551614-LAST', 'f', 'v'", ""),
        ("'LAST-LAST', 'f', 'v'", ""),
        ("'LAST-LAST', 'f', 'v'", "'LAST-LAST'"),
    ];
    let reads = "run('XRANGE', K, '-', '+') run('XREVRANGE', K, '+', '-') run('XRANGE', K, '(5-1', '+', 'COUNT', 2)
        run('XREAD', 'STREAMS', K, '0') run('XREAD', 'STREAMS', K, '+') run('XREAD', 'STREAMS', K, '$')
        run('XREAD', 'COUNT', 3, 'STREAMS', K, K, '0', '5-0') run('XLEN', K) ";
    let writes = [
        "run('XADD', K, '18446744073709551614-*', 'g', 'w')",
        "run('XADD', K, 'MINID', '5-1', '18446744073709551614-*', 'g', 'w')",
        "run('XADD', K, 'MINID', 'LAST-LAST', '18446744073709551614-*', 'g', 'w')",
        "run('XADD', K, 'MAXLEN', 0, '18446744073709551614-*', 'g', 'w')",
        "run('XTRIM', K, 'MINID', '5-2')",
        "run('XTRIM', K, 'MAXLEN', 0)",
        "run('XDEL', K, '5-1', '5-1')",
    ];
    let mut bodies = Vec::new();
    for (added, removed) in streams {
        let mut made = String::new();
        if !added.is_empty() {
            made += &format!("run('XADD', K, {added}) ");
        }
        if !removed.is_empty() {
            made += &format!("run('XDEL', K, {removed}) ");
        }
        for write in writes {
            bodies.push(format!("{made} {reads} {write} {reads}").replace("LAST", highest));
        }
        // only a stream ahead of the clock gives the same next id in both runs
        if added.starts_with("'184") || added.starts_with("'LAST") {
            for write in ["'*'", "'MINID', '6-0', '*'"] {
                let body = format!("{made} run('XADD', K, {write}, 'g', 'w') {reads}");
                bodies.push(body.replace("LAST", highest));
            }
        }
    }
    let makers = [
        "",
        "run('SET', K, 'text')",
        "run('PHSET', K, 'a/b', 'FIELDS', 2, 'f', '1', '', '')",
        "run('SADD', K, '')",
        "run('SADD', K, 1, 2, 3)",
        "run('ZADD', K, 'inf', '', '-inf', 'b')",
        "run('RPUSH', K, '', 'x', 2.5)",
        "run('HSET', K, '', '')",
    ];
    let uses = "run('PHGET', K, 'a/b', 'f', 'none', '') run('PHGET', K, 'a', 'f') run('PHGET', K, '', 'f')
        run('PHMGET', K, 'a/b', 'FIELDS', 2, 'f', '', 'a', 'FIELDS', 1, 'f') run('PHMGET', K, 'none', 'FIELDS', 1, '')
        run('SUNIONSTORE', T, K, 'none') run('SINTERSTORE', T, K, K) run('SDIFFSTORE', T, K, 'none')
        run('ZUNIONSTORE', T, 2, K, 'none') run('ZINTERSTORE', T, 2, K, K) run('ZDIFFSTORE', T, 2, K, 'none')
        run('ZRANGESTORE', T, K, 0, -1) run('ZRANGESTORE', T, K, 5, 1) run('SMOVE', K, T, '')
        run('SORT', K, 'ALPHA') run('SORT', K, 'ALPHA', 'LIMIT', 1, 0) run('SORT', K, 'ALPHA', 'STORE', T)
        run('SCARD', K) run('ZCARD', K) run('LLEN', K)";
    bodies.extend(makers.iter().map(|maker| format!("{maker} {uses}")));
    let keys: [&[u8]; 3] = [b"edge", b"target", b"none"];
    let clear = ["DEL", "edge", "target", "none"];
    let (mut wrong, mut errors, mut answers) = (Vec::new(), 0, 0);
    for calls in &bodies {
        let body = format!(
            "local K, T, out = KEYS[1], KEYS[2], {{}}
             local function run(...) out[#out + 1] = redis.pcall(...) or 'none' end
             {calls} return out"
        );
        c.call(&clear);
        let valkey = native(&mut c, &body, &keys, &[]);
        c.call(&clear);
        let (guard, _) = settled(&mut c, &body, &keys, &[]);
        let (Reply::Array(Some(valkey)), Reply::Array(Some(guard))) = (&valkey, &guard) else {
            wrong.push(format!("{calls}\n  guard  {guard:?}\n  valkey {valkey:?}"));
            continue;
        };
        assert_eq!(valkey.len(), guard.len(), "{calls}");
        for (i, (valkey, guard)) in valkey.iter().zip(guard).enumerate() {
            let failed = [valkey, guard].map(|reply| matches!(reply, Reply::Error(_)));
            let fault = format!("{guard:?}").contains("VRFAULT");
            errors += usize::from(failed == [true; 2]);
            answers += usize::from(failed == [false; 2]);
            if fault || (failed != [true; 2] && valkey != guard) {
                wrong.push(format!(
                    "{i} of {calls}\n  guard  {guard:?}\n  valkey {valkey:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}\n{}", wrong.len(), wrong.join("\n"));
    assert!(answers > 1000 && errors > 50, "{answers} {errors}");
}

/// valkey reads an offset or a count as an integer of 64 bits. the guard pays for what is read there
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn an_odd_offset_is_read_as_in_valkey_and_paid_for() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let numbers = "0 0.5 -0.5 1 -1 1003 1004 2147483647 2147483648 4294967295 4294967296 4294967297 \
                   -4294967296 1e300 -1e300 nan x";
    for call in [
        "unpack_one, t, n",
        "unpack_limit, t, n",
        "unpack_limit, t, n, 0",
        "unpack_limit, t, 1, n",
    ] {
        let body = format!(
            "local t = cmsgpack.pack(string.rep('x', 1000)) local n = tonumber(ARGV[1])
             local a, b, c, d for i = 1, 40 do a, b, c, d = pcall(cmsgpack.{call}) end
             return {{a and 1 or 0, a and b or 0, a and c or 0, d and 1 or 0}}"
        );
        for number in numbers.split_whitespace() {
            let args: [&[u8]; 1] = [number.as_bytes()];
            let valkey = native(&mut c, &body, &[], &args);
            let (guard, [work, _]) = settled(&mut c, &body, &[], &args);
            assert_eq!(guard, valkey, "{call} {number}");
            // forty reads of a thousand bytes
            let read = |part: &Reply| matches!(part, Reply::Bulk(Some(text)) if text.len() == 1000);
            let paid = work < 1_000_000 - 40 * 1000;
            assert!(
                paid || !guard.items().iter().any(read),
                "{call} {number}: {work} left"
            );
        }
    }
}
