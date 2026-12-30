//! what a guarded script pays for native work, and where its results match valkey's

use std::collections::BTreeSet;

use valkeyraft_proto::script::{MEMORY_LIMIT, WORK_LIMIT};

use super::{BUDGET, Conn, Reply, Valkey, enabled, load_guarded};

pub const EXCEEDED: &str = "ERR ValkeyRaft script budget exceeded";
const TS: u64 = 1_700_000_000_000;

pub fn invoke(c: &mut Conn, body: &str, keys: &[&[u8]], args: &[&[u8]], entry: &str) -> Reply {
    let (id, sha) = load_guarded(c, body);
    let (count, ts) = (keys.len().to_string(), TS.to_string());
    let mut call = vec![b"EVALSHA".as_slice(), sha.as_bytes(), count.as_bytes()];
    call.extend(keys);
    call.extend(args);
    call.extend(["0", "42", &ts, entry, "0"].map(str::as_bytes));
    call.push(&id);
    c.call(&call)
}

pub fn native(c: &mut Conn, body: &str, keys: &[&[u8]], args: &[&[u8]]) -> Reply {
    let count = keys.len().to_string();
    let mut call = vec![b"EVAL".as_slice(), body.as_bytes(), count.as_bytes()];
    call.extend(keys);
    call.extend(args);
    c.call(&call)
}

/// the reply of one invocation with the whole budget of an entry, and the work and memory left of it
pub fn settled(c: &mut Conn, body: &str, keys: &[&[u8]], args: &[&[u8]]) -> (Reply, [u64; 2]) {
    let ok = Reply::Status("OK".into());
    assert_eq!(c.call(&["SELECT", "16"]), ok);
    let (work, memory) = (WORK_LIMIT.to_string(), MEMORY_LIMIT.to_string());
    let account = [
        "HSET", BUDGET, "entry", "limits", "work", &work, "memory", &memory, "stopped", "0",
    ];
    assert!(matches!(c.call(&account), Reply::Int(_)));
    assert_eq!(c.call(&["SELECT", "0"]), ok);
    let reply = invoke(c, body, keys, args, "limits");
    assert_eq!(c.call(&["SELECT", "16"]), ok);
    let left = ["work", "memory"].map(|field| c.call(&["HGET", BUDGET, field]).text());
    assert_eq!(c.call(&["SELECT", "0"]), ok);
    (reply, left.map(|left| left.parse().unwrap()))
}

/// the reply and the work units of one invocation with the whole budget of an entry
pub fn spent(c: &mut Conn, body: &str, keys: &[&[u8]], args: &[&[u8]]) -> (Reply, u64) {
    let (reply, [work, _]) = settled(c, body, keys, args);
    (reply, WORK_LIMIT - work)
}

fn repeated(value: &str, count: usize, separator: &str) -> String {
    vec![value; count].join(separator)
}

/// the interpreter reads a string operand to its end: each of these pays for its length
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_native_operation_pays_for_the_strings_it_reads() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let long = format!("{}1", "0".repeat(256 * 1024));
    let per_read = long.len() as u64 / 256;
    let mut unpaid = Vec::new();
    for body in [
        "return ARGV[1] < ARGV[1]",
        "local a = ARGV[1] return a >= a",
        "return ARGV[1] + 1",
        "return 2 ^ ARGV[1]",
        "return -ARGV[1]",
        "return -(ARGV[1])",
        "return (ARGV[1] or 0) * 1",
        "for i = ARGV[1], 1 do end",
        "for i = 1, 1, ARGV[1] do end",
        "return tonumber(ARGV[1])",
        "return tonumber(ARGV[1], 16)",
        "return tonumber('10', ARGV[1] + 1)",
        "return math.floor(ARGV[1])",
        "return math.max(1, 2, 3, ARGV[1])",
        "return bit.band(ARGV[1], 1)",
        "return math.random(ARGV[1])",
        "math.randomseed(ARGV[1])",
        "return (select(ARGV[1], 'a', 'b'))",
        "return string.sub('abc', ARGV[1], 1)",
        "return string.rep('a', ARGV[1])",
        "return string.byte('abc', ARGV[1])",
        "return string.char(ARGV[1])",
        "return string.format('%d', ARGV[1])",
        "return struct.pack('I4', ARGV[1])",
        "return table.concat({'a'}, '', ARGV[1], 1)",
        "return unpack({'a'}, ARGV[1], 1)",
        "local t = {} table.insert(t, ARGV[1], 'a')",
        "return table.remove({'a'}, ARGV[1])",
        "local t = {ARGV[1], ARGV[1]} table.sort(t)",
        "return cjson.new().encode_max_depth(ARGV[1])",
        "return pcall(error, 'text', ARGV[1])",
    ] {
        let (reply, short) = spent(&mut c, body, &[], &[b"01"]);
        assert!(!matches!(reply, Reply::Error(_)), "{body}: {reply:?}");
        let (reply, paid) = spent(&mut c, body, &[], &[long.as_bytes()]);
        assert!(!matches!(reply, Reply::Error(_)), "{body}: {reply:?}");
        if paid < short + per_read {
            unpaid.push(format!("{body}: {short} units, then {paid}"));
        }
    }
    assert!(unpaid.is_empty(), "\n{}", unpaid.join("\n"));
}

/// one statement, condition or call cannot run more native work than its units cover
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_statement_pays_for_its_operations_and_values() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let lengths = repeated("#t", 800, "+");
    let types = repeated("type(1)", 400, "==");
    let values = "local v = {} for i = 1, 4000 do v[i] = i end ";
    let (_, filled) = spent(&mut c, values, &[], &[]);
    let member = |i: usize| format!("\"k{i}\":{i}");
    let object = |count| {
        format!(
            "{{{}}}",
            (0..count).map(member).collect::<Vec<_>>().join(",")
        )
    };
    let (small, large) = (object(10), object(1000));
    for (body, args, least) in [
        (format!("local t = {{1}} return {lengths}"), vec![], 100),
        (format!("return {types}"), vec![], 100),
        (
            format!("local t, n = {{1}}, 0 while {lengths} > 0 and n < 10 do n = n + 1 end"),
            vec![],
            1000,
        ),
        (
            format!("local t, n = {{1}}, 0 repeat n = n + 1 until {lengths} < 0 or n > 9"),
            vec![],
            1000,
        ),
        (
            format!(
                "{values} local function f(...) return {} end f(unpack(v))",
                repeated("type(...)", 100, "==")
            ),
            vec![],
            filled + 200,
        ),
        (
            format!(
                "{values} local function f(...) return (select(1, select(1, ...))) end f(unpack(v))"
            ),
            vec![],
            filled + 30,
        ),
        (
            format!("{values} return table.maxn(v)"),
            vec![],
            filled + 4000,
        ),
        // values that arrive in a constructor count even where they are nil
        (
            "local function none() return unpack({}, 1, 2000) end local t = {none()} t = {none''} t = {x = 1, none{}}".into(),
            vec![],
            6 * 2000,
        ),
        // keys outside a sequence can share one hash, and one of them can move the whole table
        (
            "local t = {} for i = 1, 1000 do t['k' .. i] = i end".into(),
            vec![],
            1000 * 1000 / 64,
        ),
        (
            "cjson.decode(ARGV[1])".into(),
            vec![small.as_bytes()],
            small.len() as u64,
        ),
        (
            "cjson.decode(ARGV[1])".into(),
            vec![large.as_bytes()],
            large.len() as u64 + 1000 * 1000 / 64,
        ),
    ] {
        let (reply, paid) = spent(&mut c, &body, &[], &args);
        let shown = &body[..body.len().min(120)];
        assert!(!matches!(reply, Reply::Error(_)), "{shown}: {reply:?}");
        assert!(paid >= least, "{shown}: {paid} units, expected {least}");
    }
}

/// scripts that ran for minutes, or killed the backend, end with the budget error; the next one runs
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_script_that_cannot_finish_stops_at_the_budget() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let zeros = "0".repeat(1_000_000);
    let low = [b"\0".repeat(1_000_000), b"x".to_vec()].concat();
    let high = [b"\0".repeat(1_000_000), b"y".to_vec()].concat();
    let vararg = |call: &str| {
        format!(
            "local function f(...) local x while true do x = {} end end local t = {{}} for i = 1, 4000 do t[i] = 1 end f(unpack(t))",
            repeated(call, 400, "==")
        )
    };
    let members: Vec<_> = (0..2000).map(|i| format!("m{i}").into_bytes()).collect();
    let mut add = vec![b"SADD".to_vec(), b"set".to_vec()];
    add.extend(members);
    assert_eq!(c.call(&add), Reply::Int(2000));
    for (body, args) in [
        ("while true do end".into(), vec![]),
        ("while true do pcall(function() while true do end end) end".into(), vec![]),
        ("local function f() return f() end f()".into(), vec![]),
        ("local s = 'x' while true do s = s .. s end".into(), vec![]),
        (
            "local t = {} for i = 1, 64 do t[i] = string.rep('x', 32 * 1024 * 1024 + i) end".into(),
            vec![],
        ),
        (
            "return string.find(string.rep('a', 26), string.rep('a?', 26) .. string.rep('a', 26))".into(),
            vec![],
        ),
        (vararg("select(1, ...)"), vec![]),
        (vararg("type(...)"), vec![]),
        (
            format!("local t = {{1}} while true do local x = {} end", repeated("#t", 800, "+")),
            vec![],
        ),
        (
            "local a, b = ARGV[1], ARGV[2] while true do local x = a < b end".into(),
            vec![low.as_slice(), high.as_slice()],
        ),
        (
            "local s = ARGV[1] while true do local x = s + 0 end".into(),
            vec![zeros.as_bytes()],
        ),
        (
            "local t = {} for i = 1, 1000 do t['k' .. i] = 1 end local i = 0 while true do i = i + 1 t['k' .. i] = nil t['k' .. (i + 1000)] = 1 end".into(),
            vec![],
        ),
        (
            "while true do redis.call('SMEMBERS', KEYS[1]) end".into(),
            vec![],
        ),
    ] {
        let reply = invoke(&mut c, &body, &[b"set"], &args, "");
        assert_eq!(reply, Reply::Error(EXCEEDED.into()), "{}", &body[..body.len().min(120)]);
    }
    // valkey 9.2.2 itself ends its process here
    let crash = "return string.find(string.rep('a', 400000), string.rep('a?', 400000))";
    let reply = invoke(&mut c, crash, &[], &[], "");
    assert!(
        matches!(&reply, Reply::Error(e) if e.starts_with("ERR string pattern exceeds the size limit")),
        "{reply:?}"
    );
    assert_eq!(invoke(&mut c, "return 1", &[], &[], ""), Reply::Int(1));
}

/// every name a body can reach. a name that valkey adds, or that the guard starts to pass on, has to
/// be reviewed for its cost and determinism before it goes into this list
pub const REACHABLE: &str = "ARGV KEYS _VERSION assert error ipairs next pairs pcall rawequal select tonumber tostring type unpack xpcall \
bit bit.arshift bit.band bit.bnot bit.bor bit.bswap bit.bxor bit.lshift bit.rol bit.ror bit.rshift bit.tobit bit.tohex \
cjson cjson._NAME cjson._VERSION cjson.decode cjson.decode_invalid_numbers cjson.decode_max_depth cjson.encode \
cjson.encode_invalid_numbers cjson.encode_keep_buffer cjson.encode_max_depth cjson.encode_number_precision cjson.encode_sparse_array cjson.new cjson.null \
cmsgpack cmsgpack._COPYRIGHT cmsgpack._DESCRIPTION cmsgpack._NAME cmsgpack._VERSION cmsgpack.pack cmsgpack.unpack cmsgpack.unpack_limit cmsgpack.unpack_one \
math math.abs math.acos math.asin math.atan math.atan2 math.ceil math.cos math.cosh math.deg math.exp math.floor math.fmod math.frexp math.huge \
math.ldexp math.log math.log10 math.max math.min math.mod math.modf math.pi math.pow math.rad math.random math.randomseed math.sin math.sinh \
math.sqrt math.tan math.tanh \
string string.byte string.char string.find string.format string.gfind string.gmatch string.gsub string.len string.lower string.match string.rep \
string.reverse string.sub string.upper \
struct struct.pack struct.size struct.unpack \
table table.concat table.foreach table.foreachi table.getn table.insert table.maxn table.remove table.setn table.sort";
pub const REACHABLE_SERVER: &str = "LOG_DEBUG LOG_NOTICE LOG_VERBOSE LOG_WARNING REPL_ALL REPL_AOF REPL_NONE REPL_REPLICA REPL_SLAVE \
REDIS_VERSION REDIS_VERSION_NUM SERVER_NAME VALKEY_VERSION VALKEY_VERSION_NUM call error_reply pcall replicate_commands setresp sha1hex status_reply";

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_body_reaches_only_reviewed_names() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let walk = "local out = {} for name in pairs(_G) do out[#out + 1] = name end return out";
    let globals = native(&mut c, walk, &[], &[]);
    let probes: String = globals
        .items()
        .iter()
        .map(|name| format!("function() return {} end, ", name.text()))
        .collect();
    let names: Vec<_> = globals.items().iter().map(Reply::text).collect();
    let body = format!(
        "local probes, out = {{{probes}}}, {{}}
         for i, probe in ipairs(probes) do
           local ok, value = pcall(probe)
           if ok and value ~= nil then
             out[#out + 1] = ARGV[i]
             if type(value) == 'table' then
               for k in pairs(value) do if type(k) == 'string' then out[#out + 1] = ARGV[i] .. '.' .. k end end
             end
           end
         end
         return out"
    );
    let args: Vec<_> = names.iter().map(String::as_bytes).collect();
    let reply = invoke(&mut c, &body, &[], &args, "");
    let reached: BTreeSet<_> = reply.items().iter().map(Reply::text).collect();
    let mut expected: BTreeSet<_> = REACHABLE.split_whitespace().map(str::to_owned).collect();
    for alias in ["redis", "server"] {
        expected.insert(alias.into());
        expected.extend(
            REACHABLE_SERVER
                .split_whitespace()
                .map(|name| format!("{alias}.{name}")),
        );
    }
    assert_eq!(reached, expected);
}

/// the same body, natively and guarded, in a database each
fn matches_native(c: &mut Conn, body: &str, args: &[&[u8]]) {
    let expected = native(c, body, &[b"plain"], args);
    let actual = invoke(c, body, &[b"guarded"], args, "");
    assert_eq!(actual, expected, "{body}");
}

/// ordinary tables: a set of ids, a queue, a drained table and next() on a key that was just cleared
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn ordinary_tables_finish_and_match_valkey() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    for body in [
        "local t, n = {}, 0 for i = 1, 3000 do local k = 'id' .. i % 2000 if not t[k] then t[k] = true n = n + 1 end end return n",
        "local t, n = {}, 0 for i = 1, 1000 do t[i * 7919] = i end for k, v in pairs(t) do n = n + v end return n",
        "local t = {} for i = 1, 2000 do t['k' .. i] = i end while next(t) do t[next(t)] = nil end return next(t) == nil",
        "local t = {a = 1, b = 2} local n = 0 for k in pairs(t) do t[k] = nil next(t, k) n = n + 1 end return n",
        "local q, first = {}, 1 for i = 1, 3000 do q[#q + 1] = i if #q > 5 then table.remove(q) end end return #q",
        "local t = {} for i = 1, 5000 do t[i] = i end return table.maxn(t)",
        "return {select('#'), select('#', nil, nil), select(2, 'a', 'b', 'c')}",
        "return {tostring(tonumber('0x10')), tonumber('10', 2), tonumber('z', 36), tostring(tonumber('no'))}",
        "return {bit.bor(1, '2'), bit.tohex(255), math.max(3, '10', 2), math.floor('2.5'), '10' + 5, -'3', 2 ^ '3'}",
        "return {'10' < '9', 'a\\0b' < 'a\\0c', 'a' <= 'a', 'b' > 'a', 10 >= 9}",
        "local t = {} for i = 10, 1, -3 do t[#t + 1] = i end for i = '1', 3 do t[#t + 1] = i end return t",
        "local n = 0 while n < 5 and not (n > 3) do n = n + 1 end repeat local done = n >= 9 n = n + 1 until done return n",
        "",
        "return (function(...) return select('#', ...) end)(1, nil, 3)",
        "return tostring(-0.0)",
        // a last call or vararg in a constructor adds as many values as it has
        "local n = 0 for i = 1, 500 do local t = {string.match('ab:12', '(%a+):(%d+)')} n = n + #t end return n",
        "local function f(...) local t = {...} return #t end local n = 0 for i = 1, 500 do n = n + f(1, i, 3) end return n",
        "local function f() return 1, 2, 3 end return {{f()}, {f(), f()}, {(f())}, {9, f(),}, {9; 8; f();}, {f(), n = 1}, {n = 1, f()}}",
        "local function f(x) return x, x end return {{f'a'}, {#{f{}}}, {f'a' .. 'b'}, {f'a', {}}}",
        "local t = {(function(...) return ... end)(nil, nil, 7)} return {t[3], select('#', unpack({}))}",
    ] {
        matches_native(&mut c, body, &[]);
    }
}

/// containers and values of ordinary sizes: a lookup costs the same however large the container is,
/// and a value is copied, compared and removed for far less than a unit for each byte
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn commands_run_on_containers_of_ordinary_sizes() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let fill = "local n = tonumber(ARGV[1]) for i = 1, n do \
                redis.call('HSET', KEYS[1], 'field' .. i, i) redis.call('ZADD', KEYS[2], i, 'member' .. i) \
                redis.call('SADD', KEYS[3], 'member' .. i) redis.call('RPUSH', KEYS[4], i % 97) end \
                redis.call('SET', KEYS[5], string.rep('x', n * 10)) return n";
    let run = "return redis.call(unpack(ARGV))";
    let lookups = [
        "HGET h field7",
        "HSET h field7 7",
        "HINCRBY h field7 0",
        "HMGET h field7 none",
        "ZADD z 7 member7",
        "ZINCRBY z 0 member7",
        "ZSCORE z member7",
        "ZRANK z member7",
        "ZRANGE z 0 9",
        "ZRANGEBYSCORE z 5 9",
        "ZCOUNT z 5 9",
        "SADD s member7",
        "SISMEMBER s member7",
        "SMOVE s s2 none",
        "LINDEX l 7",
        "LPUSH l 7",
        "LPOP l",
        "GETRANGE v 0 9",
        "SETRANGE v 0 xx",
        "SET v2 x",
        "DEL v2",
    ];
    let whole = [
        "GET v",
        "STRLEN v",
        "BITCOUNT v",
        "COPY v v2 REPLACE",
        "SET v2 y",
        "SMEMBERS s",
        "HGETALL h",
        "LRANGE l 0 -1",
        "SORT l",
        "ZRANGEBYSCORE z 5 +inf",
        "SORT s ALPHA LIMIT 0 5",
        "SINTER s s2",
        "SDIFF s s2",
        "SUNIONSTORE o s s2",
        "ZUNIONSTORE o 2 z s",
        "ZRANGESTORE o z 0 -1",
        "PFADD y a b c",
        "PFMERGE y y2 y",
    ];
    for (size, commands, most) in [
        (1_000, &whole[..], WORK_LIMIT / 2),
        (100_000, &lookups[..], WORK_LIMIT / 200),
    ] {
        assert_eq!(c.call(&["FLUSHALL"]), Reply::Status("OK".into()));
        let keys: Vec<&[u8]> = vec![b"h", b"z", b"s", b"l", b"v"];
        let count = size.to_string();
        assert_eq!(
            native(&mut c, fill, &keys, &[count.as_bytes()]),
            Reply::Int(size)
        );
        for i in 0..200 {
            c.call(&["SADD", "s2", &format!("member{}", i * 3)]);
            c.call(&["PFADD", "y2", &format!("member{i}")]);
        }
        let keys: Vec<&[u8]> = vec![
            b"h", b"z", b"s", b"s2", b"l", b"v", b"v2", b"o", b"y", b"y2",
        ];
        for command in commands {
            let args: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
            let (reply, work) = spent(&mut c, run, &keys, &args);
            assert!(
                work < most,
                "{command} on {size} took {work} units: {reply:?}"
            );
            assert!(
                !matches!(reply, Reply::Error(_)),
                "{command} on {size}: {reply:?}"
            );
        }
    }
}

/// a number becomes the same text in a command as in valkey 9.2.2
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn numbers_in_commands_have_valkeys_bytes() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let mut numbers: Vec<String> = [
        "100000/7",
        "1/3",
        "0.1",
        "0.00001",
        "9e-05",
        "0.000015",
        "1e-6",
        "1e-7",
        "2^53",
        "2^53 + 2",
        "2^63",
        "-2^63",
        "2^64",
        "1e23",
        "123456789012345678901",
        "5e-324",
        "1.7976931348623157e308",
        "1e15",
        "1e17",
        "1e21",
        "3.0",
        "-12.5",
        "1/0",
        "-1/0",
        "0/0",
    ]
    .map(String::from)
    .to_vec();
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    for i in 0..1500_i32 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let mantissa = (seed >> 11) as f64 / (1_u64 << 53) as f64;
        numbers.push(match i % 3 {
            0 => format!("{:e}", mantissa * 10_f64.powi(i % 41 - 20)),
            1 => format!("{} / {}", seed % 1_000_000, seed % 997 + 1),
            _ => format!("{}", (seed >> 8) as i64 >> (seed % 50)),
        });
    }
    for chunk in numbers.chunks(100) {
        let values = chunk.join(", ");
        matches_native(
            &mut c,
            &format!(
                "local out = {{}} for i, n in ipairs({{{values}}}) do redis.call('SET', KEYS[1], n) out[i] = redis.call('GET', KEYS[1]) end return out"
            ),
            &[],
        );
    }
}

/// an error names the client's line and never a variable of the guard. valkey also names the
/// client's variable, and the line again after the script's sha, where the guard has its own line
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn runtime_errors_name_the_clients_line() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let text = |reply: Reply| {
        let Reply::Error(text) = reply else {
            panic!("not an error: {reply:?}");
        };
        text.split_once(" script: ")
            .expect("the script's sha")
            .0
            .to_owned()
    };
    for (body, expected) in [
        (
            "\n\nlocal t = {}\nreturn t.a.b",
            "user_script:4: attempt to index a nil value",
        ),
        (
            "\nlocal t\nt.a = 1",
            "user_script:3: attempt to index a nil value",
        ),
        (
            "local t = {}\nt[nil] = 1",
            "user_script:2: table index is nil",
        ),
        (
            "local t\n\nreturn #t",
            "user_script:3: attempt to get length of a nil value",
        ),
        (
            "local a = 'x'\nreturn a .. {}",
            "user_script:2: attempt to concatenate a table value",
        ),
        (
            "local a\nlocal b = 1 + a",
            "user_script:2: attempt to perform arithmetic on a nil value",
        ),
        (
            "local a = 'x'\nreturn a < 1",
            "user_script:2: attempt to compare string with number",
        ),
        (
            "local s = 'x'\ns:nope()",
            "user_script:2: attempt to call method 'nope' (a nil value)",
        ),
        (
            "local n = 1\nn:nope()",
            "user_script:2: attempt to index a number value",
        ),
        (
            "\nlocal a = math.floor('x')",
            "user_script:2: bad argument #1 to 'floor' (number expected, got string)",
        ),
        ("\nerror('own text')", "user_script:2: own text"),
    ] {
        let expected = format!("ERR {expected}");
        assert_eq!(
            text(invoke(&mut c, body, &[], &[], "")),
            expected,
            "{body:?}"
        );
        let line = |text: &str| text.split(": ").next().unwrap().to_owned();
        assert_eq!(
            line(&text(native(&mut c, body, &[], &[]))),
            line(&expected),
            "{body:?}"
        );
    }
    // a value whose text would hold an address of this process has none
    for value in ["function() end", "print", "tostring"] {
        let reply = text(invoke(&mut c, &format!("error({value})"), &[], &[], ""));
        assert!(!reply.contains("0x"), "{reply}");
    }
}
