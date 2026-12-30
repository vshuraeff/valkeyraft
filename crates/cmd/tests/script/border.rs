//! the border between a client body, the guard and valkey's own lua: what a body can name, how
//! arguments convert, what an error looks like, and the order of a reply that valkey leaves open

use std::collections::BTreeSet;

use super::script_limits::{EXCEEDED, REACHABLE_SERVER, invoke, native, spent};
use super::{Conn, Reply, Valkey, enabled, script};

/// an error without the end that valkey adds to it, which names the sha of the script
fn outcome(reply: Reply) -> Reply {
    match reply {
        Reply::Error(text) => Reply::Error(
            text.split(" script: ")
                .next()
                .unwrap_or_default()
                .to_owned(),
        ),
        other => other,
    }
}

fn check(c: &mut Conn, body: &str, wrong: &mut Vec<String>) {
    let expected = outcome(native(c, body, &[b"plain", b"plain2"], &[]));
    let actual = outcome(invoke(c, body, &[b"guarded", b"guarded2"], &[], ""));
    if actual != expected {
        wrong.push(format!(
            "{body}\n  guard  {actual:?}\n  valkey {expected:?}"
        ));
    }
}

fn all_match(bodies: impl IntoIterator<Item = String>) {
    let vk = Valkey::start();
    let mut c = vk.conn();
    let mut wrong = Vec::new();
    for body in bodies {
        check(&mut c, &body, &mut wrong);
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// a body sees nothing of the guard: its entry function would give out the function that charges
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_body_reaches_no_name_of_the_guard() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    // names of the client's own environment that the guard uses as well
    const SHARED: &str = "ARGV KEYS bit cjson cmsgpack error ipairs math next pairs pcall rawequal redis select server \
                          string struct table tonumber tostring type unpack xpcall assert _VERSION";
    const KEYWORDS: &str = "and break do else elseif end false for function if in local nil not or repeat return then \
                            true until while";
    let known: BTreeSet<&str> = SHARED
        .split_whitespace()
        .chain(KEYWORDS.split_whitespace())
        .collect();
    let names: BTreeSet<&str> = script::guard_preamble()
        .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
        .filter(|word| word.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_'))
        .filter(|word| !known.contains(word))
        .collect();
    assert!(names.contains("charge") && names.contains("SHADOW"));
    let names: Vec<_> = names.into_iter().collect();
    let mut reached = Vec::new();
    for chunk in names.chunks(300) {
        let probes: String = chunk
            .iter()
            .map(|name| format!("function() return {name} end, "))
            .collect();
        let body = format!(
            "local probes, out = {{{probes}}}, {{}}
             for i, probe in ipairs(probes) do
               local ok, value = pcall(probe)
               if ok and value ~= nil then out[#out + 1] = ARGV[i] end
             end
             return out"
        );
        let args: Vec<_> = chunk.iter().map(|name| name.as_bytes()).collect();
        let reply = invoke(&mut c, &body, &[], &args, "");
        reached.extend(reply.items().iter().map(Reply::text));
    }
    assert!(reached.is_empty(), "{reached:?}");

    let mut wrong = Vec::new();
    for body in [
        "return type(run)",
        "return run('x', function() end)",
        "run = 1",
        "return type(__vr_charge)",
    ] {
        check(&mut c, body, &mut wrong);
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// the commands of a body that knew its own identity, which holds no secret: more budget, and a key
/// declared afterwards
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_body_cannot_enter_the_guard_again() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let refund = "local n = 0
        if type(run) == 'function' then
          run(ARGV[1], function(...)
            local charge = select(45, ...)
            return function() charge(-1e15, -1e15) return 1 end
          end)
        end
        for i = 1, 1000000 do n = n + 1 end
        return n";
    let declare = "KEYS[2] = 'undeclared'
        if type(run) == 'function' then run(ARGV[1], function() return function() return 1 end end) end
        return redis.call('SET', 'undeclared', 'written')";
    let undeclared = "ERR a ValkeyRaft script may only access keys declared in KEYS";
    for (body, expected) in [(refund, EXCEEDED), (declare, undeclared)] {
        // an unknown global is an error of its own, so this test removes only that check
        let body = body.replace(
            "type(run) == 'function'",
            "select(2, pcall(function() return type(run) end)) == 'function'",
        );
        let (id, _) = super::load_guarded(&mut c, &body);
        let reply = outcome(invoke(&mut c, &body, &[b"declared"], &[&id], ""));
        assert_eq!(reply, Reply::Error(expected.into()), "{body}");
    }
}

const NUMBERS: [&str; 30] = [
    "nil",
    "0",
    "1",
    "2",
    "3",
    "-1",
    "-2",
    "1.9",
    "2.9",
    "-1.9",
    "'2'",
    "' 0x2 '",
    "'x'",
    "{}",
    "true",
    "2^31 - 1",
    "2^31",
    "2^31 + 2",
    "-2^31",
    "-2^31 - 1",
    "2^32 + 1",
    "2^32 + 2.5",
    "-2^32 + 2",
    "2^53",
    "2^63",
    "-2^63",
    "1e300",
    "-1e300",
    "1/0",
    "0/0",
];

/// a library function reads the same integer as in valkey from every number, however large
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn numeric_arguments_convert_as_in_valkey() {
    if !enabled() {
        return;
    }
    let head = "local t = {'a', 'b', 'c', 'd'} local out = {} \
        local function show(ok, ...) local s = tostring(ok) for i = 1, select('#', ...) do local v = select(i, ...) s = s .. '|' .. tostring(type(v) == 'table' and v.err or v) end out[#out + 1] = s end ";
    // valkey itself makes 4 GB of the first two, and works for minutes on the others as a first index
    let huge = |n: &str| ["2^31 - 1", "-2^31 - 1"].contains(&n);
    let far = |n: &str| ["2^31", "-2^31", "2^31 + 2"].contains(&n);
    let mut bodies = Vec::new();
    for n in NUMBERS {
        let mut calls = vec![
            format!("string.sub('hello', {n})"),
            format!("string.sub('hello', {n}, 4)"),
            format!("string.sub('hello', 2, {n})"),
            format!("string.byte('hello', {n})"),
            format!("string.byte('hello', {n}, 4)"),
            format!("string.byte('hello', 2, {n})"),
            format!("string.find('hello', 'l', {n})"),
            format!("string.find('hello', 'l', {n}, true)"),
            format!("string.match('hello', '.l', {n})"),
            format!("string.gsub('hello', 'l', 'L', {n})"),
            format!("table.concat(t, ',', {n})"),
            format!("table.concat(t, ',', {n}, 3)"),
            format!("table.concat(t, ',', 2, {n})"),
            format!("table.remove({{'a', 'b', 'c'}}, {n})"),
            format!("select({n}, 'a', 'b', 'c')"),
        ];
        if !huge(n) {
            calls.push(format!("string.rep('ab', {n})"));
            calls.push(format!("unpack(t, 2, {n})"));
            if !far(n) {
                calls.push(format!("unpack(t, {n}, 3)"));
                calls.push(format!(
                    "(function() local q = {{'a', 'b'}} table.insert(q, {n}, 'x') return q[0], q[1], q[2], q[3], q[-1], q[-2] end)()"
                ));
            }
        }
        let calls: String = calls
            .iter()
            .map(|call| format!("show(pcall(function() local a, b, c, d, e, f = {call} return a, b, c, d, e, f end)) "))
            .collect();
        bodies.push(format!("{head}{calls}return out"));
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let mut wrong = Vec::new();
    for (n, body) in NUMBERS.iter().zip(&bodies) {
        let expected = native(&mut c, body, &[], &[]);
        let actual = invoke(&mut c, body, &[], &[], "");
        let calls: Vec<_> = body.split("show(pcall(").skip(1).collect();
        let (expected, actual) = (expected.items(), actual.items());
        assert_eq!(actual.len(), expected.len(), "{n}");
        for ((call, valkey), guard) in calls.iter().zip(expected).zip(actual) {
            if guard.text() != valkey.text() {
                wrong.push(format!(
                    "{call}\n  guard  {}\n  valkey {}",
                    guard.text(),
                    valkey.text()
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// what is charged is what the native call then does: 2^32 + 1 is index 1 for it
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_converted_index_is_charged_as_it_is_used() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let fill = "local s = string.rep('x', 200000) local t = {} for i = 1, 100 do t[i] = s end ";
    for call in [
        "table.concat(t, '')",
        "table.concat(t, '', 2^32 + 1)",
        "table.concat(t, '', 1, 2^32 + 100)",
        "table.concat(t, '', -2^32 + 1, 100)",
        "string.rep(s, 2^32 + 100)",
    ] {
        let reply = invoke(&mut c, &format!("{fill}return #{call}"), &[], &[], "");
        assert_eq!(reply, Reply::Error(EXCEEDED.into()), "{call}");
    }
    // valkey stops at the first index without a value, and so does the charge
    let (reply, work) = spent(
        &mut c,
        "return {pcall(table.concat, {'a'}, ',', -1e6, 1)}",
        &[],
        &[],
    );
    assert_eq!(reply.items().len(), 2, "{reply:?}");
    assert!(work < 1000, "{work}");
}

/// members that the C locale holds for equal, in the order of all their bytes on every backend
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn sort_alpha_orders_members_that_differ_after_a_nul() {
    if !enabled() {
        return;
    }
    let vks = [Valkey::start(), Valkey::start()];
    let mut conns = vks.each_ref().map(Valkey::conn);
    let mut members: Vec<Vec<u8>> = (0..150).map(|i| format!("a\0{i}").into_bytes()).collect();
    members.extend(
        ["", "\0", "a", "ab", "a\0", "b\0\0", "b\0", "\u{e9}\0x"].map(|m| m.as_bytes().to_vec()),
    );
    for c in &mut conns {
        for (add, key) in [("SADD", "set"), ("RPUSH", "list"), ("ZADD", "zset")] {
            for (i, member) in members.iter().enumerate() {
                let score = (i * 7 % 5).to_string();
                let mut call = vec![add.as_bytes(), key.as_bytes()];
                if add == "ZADD" {
                    call.push(score.as_bytes());
                }
                call.push(member);
                c.call(&call);
            }
        }
    }
    let mut ascending = members.clone();
    ascending.sort();
    let count = members.len() as i64;
    let limits = [
        None,
        Some((0, 3)),
        Some((5, 4)),
        Some((-3, 2)),
        Some((2, -1)),
        Some((count - 1, 9)),
        Some((count, 1)),
        Some((0, 0)),
        Some((3, i64::MAX)),
    ];
    let mut wrong = Vec::new();
    for key in ["set", "list", "zset"] {
        for name in ["SORT", "SORT_RO"] {
            for desc in [false, true] {
                for limit in limits {
                    let mut line = format!("'{name}', KEYS[1], 'alpha'");
                    if let Some((offset, count)) = limit {
                        line += &format!(", 'LIMIT', '7', '7', 'limit', '{offset}', '{count}'");
                    }
                    if desc {
                        line += ", 'DESC'";
                    }
                    let mut expected = ascending.clone();
                    if desc {
                        expected.reverse();
                    }
                    if let Some((offset, take)) = limit {
                        let take = usize::try_from(take).unwrap_or(usize::MAX);
                        expected = expected
                            .into_iter()
                            .skip(offset.max(0) as usize)
                            .take(take)
                            .collect();
                    }
                    let expected = Reply::Array(Some(
                        expected.into_iter().map(|m| Reply::Bulk(Some(m))).collect(),
                    ));
                    let body = format!("return redis.call({line})");
                    let [(one, first), (two, second)] = conns
                        .each_mut()
                        .map(|c| spent(c, &body, &[key.as_bytes()], &[]));
                    if one != expected || two != expected {
                        wrong.push(format!("{key} {line}"));
                    }
                    assert_eq!(first, second, "work of {key} {line}");
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} lines, {:?}",
        wrong.len(),
        &wrong[..wrong.len().min(6)]
    );
    // a BY without a pattern makes valkey sort a set as with ALPHA, and GET changes the reply
    for option in [
        "'BY', 'nosort'",
        "'BY', 'nosort', 'DESC', 'LIMIT', 0, 3",
        "'GET', '#'",
    ] {
        for name in ["SORT", "SORT_RO"] {
            for alpha in ["", "'ALPHA', "] {
                let body = format!("return redis.call('{name}', KEYS[1], {alpha}{option})");
                let reply = invoke(&mut conns[0], &body, &[b"set"], &[], "");
                let Reply::Error(text) = &reply else {
                    panic!("{body}: {reply:?}");
                };
                assert!(
                    text.contains("with these arguments is not allowed"),
                    "{text}"
                );
            }
        }
    }
    // valkey reports a LIMIT that is no integer, also one that a later LIMIT replaces
    for limit in [
        "'LIMIT', 'x', '1'",
        "'LIMIT', '0', '9223372036854775808', 'LIMIT', '0', '1'",
    ] {
        let body = format!("return redis.pcall('SORT', KEYS[1], 'ALPHA', {limit})");
        let expected = native(&mut conns[0], &body, &[b"set"], &[]);
        assert!(matches!(expected, Reply::Error(_)), "{expected:?}");
        assert_eq!(invoke(&mut conns[0], &body, &[b"set"], &[], ""), expected);
    }
}

/// members without a NUL byte have one order in valkey, and a script gets it with any LIMIT
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn sort_alpha_of_ordinary_members_matches_valkey() {
    if !enabled() {
        return;
    }
    let fill = "redis.call('DEL', KEYS[1]) redis.call('SADD', KEYS[1], 'b', 'a', 'B', '10', '9', '', 'ab', '\\255') ";
    all_match(
        [
            "",
            ", 'DESC'",
            ", 'LIMIT', 1, 3",
            ", 'LIMIT', -2, 3, 'DESC'",
            ", 'LIMIT', 2, -1",
            ", 'LIMIT', 99, 1",
        ]
        .map(|options| format!("{fill}return redis.call('SORT', KEYS[1], 'ALPHA'{options})")),
    );
}

/// pcall gives the text of an error table, xpcall and redis.pcall the table
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn pcall_gives_the_error_that_valkey_gives() {
    if !enabled() {
        return;
    }
    let set = "redis.call('SET', KEYS[1], 'abc') ";
    all_match(
        [
            "local ok, e = pcall(redis.call, 'INCR', KEYS[1]) return {tostring(ok), type(e), e}",
            "local ok, e = pcall(redis.call, 'INCR', KEYS[1]) if not ok and string.find(e, 'not an integer') then redis.call('SET', KEYS[1], 1) end return redis.call('GET', KEYS[1])",
            "local ok, e = pcall(redis.call, 'INCR', KEYS[1]) return 'failed: ' .. e",
            "local ok, e = pcall(redis.call, 'LPUSH', KEYS[1], 'a') return e",
            "local ok, e = pcall(redis.call, 'LPUSH', KEYS[1], 'a') error(e)",
            "local ok, e = pcall(function() error({err = 'X y'}) end) return {type(e), e}",
            "local ok, e = pcall(error, {err = 42}) return {type(e), e}",
            "local ok, e = pcall(error, {err = {}}) return type(e)",
            "local ok, e = pcall(error, {err = true, text = 'x'}) return {type(e), e.text}",
            "local ok, e = pcall(error, {'x'}) return {type(e), e[1]}",
            "return {select('#', pcall(error, {err = 'x'})), select('#', pcall(error)), select('#', pcall(function() end))}",
            "return {pcall(pcall, error, {err = 'x'})}",
            "return {tostring((pcall(nil))), (select(2, pcall(nil))), (select(2, pcall({}, 1)))}",
            "local ok, e = xpcall(function() error({err = 'X y'}) end, function(e) return type(e) .. e.err end) return e",
            "local ok, e = xpcall(function() redis.call('INCR', KEYS[1]) end, function(e) return e end) return {type(e), e.err}",
            "local e = redis.pcall('INCR', KEYS[1]) return {type(e), e.err}",
            "local ok, e = pcall(function() local ok, e = pcall(redis.call, 'INCR', KEYS[1]) error(e, 0) end) return e",
        ]
        .map(|body| format!("{set}{body}")),
    );
}

/// the position that error and assert put before a text, by level and by the depth of the call
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn error_levels_match_valkey() {
    if !enabled() {
        return;
    }
    let mut bodies: Vec<String> = [
        "assert(false, 'boom')",
        "assert(nil)",
        "assert(false, 5)",
        "assert(false, {err = 'x'})",
        "assert(false, 'a\\0b')",
        "return {assert(1, nil, 3)}",
        "error()",
        "error({err = 'LOCKED x'}, 0)",
        "error('x', 'y')",
        "error('x', {})",
        "error(7)",
        "error(7, 0)",
    ]
    .map(String::from)
    .to_vec();
    for level in [
        "",
        ", nil",
        ", 0",
        ", 1",
        ", 2",
        ", -1",
        ", 0.5",
        ", '0'",
        ", 2^32",
        ", 2^32 + 1",
    ] {
        for body in [
            "error('plain'{})",
            "\nlocal function f()\n  error('inner'{})\nend\n\nf()",
            "\nlocal ok, e = pcall(function()\n  error('text'{})\nend) return e",
            "\nlocal function f()\n  error('deep'{})\nend\nlocal ok, e = pcall(function()\n\n  f()\nend) return e",
        ] {
            bodies.push(body.replace("{}", level));
        }
    }
    // the line of a call is the line of its arguments
    for call in [
        "f\n{1}",
        "f\n\n{f{}, f\n--c\n{}}",
        "local a = {f\n(1)}",
        "local o = {f = f}\no.f\n{f{}}",
    ] {
        bodies.push(format!(
            "local function f() error('x', 2) end\n{call}\nreturn 1"
        ));
    }
    for level in ["", ", 0", ", 1"] {
        bodies.push(format!("local ok, e = pcall(error, 'x'{level}) return e"));
    }
    all_match(bodies);
}

/// a wrong argument of a library function: valkey's text, and the line of the client's call
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn argument_errors_match_valkey() {
    if !enabled() {
        return;
    }
    all_match(
        [
            "string.lower(nil)",
            "string.upper({})",
            "string.reverse(true)",
            "string.len(nil)",
            "string.sub(nil, 1)",
            "string.sub('x', nil)",
            "string.sub('x', 1, {})",
            "string.rep('x', nil)",
            "string.rep({}, 1)",
            "string.byte(nil)",
            "string.byte('x', {})",
            "string.find(nil, 'x')",
            "string.find('x', nil)",
            "string.match('x', {})",
            "string.match('x', 'x', 'y')",
            "string.gmatch(nil, 'x')",
            "string.gmatch('x', nil)",
            "string.gsub(nil, 'x', 'y')",
            "string.gsub('x', 'x', true)",
            "string.gsub('x', 'x', 'y', {})",
            "math.floor({})",
            "math.floor('x')",
            "math.floor()",
            "math.pow(2)",
            "math.pow(2, 'x')",
            "math.fmod(nil, 2)",
            "math.max()",
            "math.max(1, 'x')",
            "math.max(1, 2, 3, {})",
            "math.min(1, nil, 3)",
            "bit.band()",
            "bit.band(1, {})",
            "bit.lshift(1)",
            "bit.tobit('x')",
            "table.concat(nil)",
            "table.insert(nil, 1)",
            "table.insert({}, 1, 2, 3)",
            "table.insert({}, 'x', 2)",
            "table.remove(nil)",
            "table.sort(nil)",
            "table.sort({}, 1)",
            "table.getn(nil)",
            "table.maxn(nil)",
            "pairs(nil)",
            "next(nil)",
            "unpack(nil)",
            "unpack({}, 'x')",
            "math.random(0)",
            "math.random(5, 4)",
            "math.random(2^32)",
            "math.random({})",
            "math.random(1, 'x')",
            "cjson.decode({})",
        ]
        .map(|call| format!("\nlocal a\n = 1 a = {call}")),
    );
    // numbers are text for a string function
    all_match(
        [
            "string.format(5)",
            "string.len(12.5)",
            "string.rep(12, 2)",
            "string.byte(12, 1, -1)",
            "string.sub(123, 2)",
            "string.upper(1e20)",
        ]
        .map(|call| format!("return {{{call}}}")),
    );
}

/// what valkey's table of commands holds is there or refused as documented
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn the_server_table_is_valkeys() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    const REFUSED: &str = "acl_check_cmd breakpoint debug log set_repl";
    let docs = include_str!("../../../../docs/scripts.md");
    for name in REFUSED.split(' ') {
        assert!(docs.contains(&format!("`redis.{name}`")), "{name}");
    }
    let body = "local out = {} for name in pairs(redis) do out[#out + 1] = name end return out";
    let names: BTreeSet<_> = native(&mut c, body, &[], &[])
        .items()
        .iter()
        .map(Reply::text)
        .collect();
    let known: BTreeSet<_> = [REFUSED, REACHABLE_SERVER]
        .into_iter()
        .flat_map(str::split_whitespace)
        .map(str::to_owned)
        .collect();
    assert_eq!(known, names);
    let mut wrong = Vec::new();
    for name in &names {
        for table in ["redis", "server"] {
            let body = format!(
                "local v = {table}.{name} return type(v) == 'function' and 'function' or v"
            );
            if !REFUSED.contains(name.as_str()) {
                check(&mut c, &body, &mut wrong);
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// each row is a difference that docs/scripts.md states: a change of the guard has to change both
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn documented_differences_are_as_documented() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let error = |text: &str| Reply::Error(text.into());
    let text = |text: &str| Reply::Bulk(Some(text.into()));
    let mut wrong = Vec::new();
    let readonly = "ERR user_script:1: Attempt to modify a readonly table";
    let docs = include_str!("../../../../docs/scripts.md");
    for stated in [
        "`#{1, nil, 3}` is 1 here and 3 in Valkey",
        "`string.trim = f`, `redis.call = f`, `redis = nil`, `ARGV = {}`",
        "`('x'):rep(nil)`",
        "`string.format('%d', 'x')`, names line 1",
        "call the function `f`",
        "An error of `table.sort`",
        "A level of 3 or more in `error`",
        "`pairs()` says `got nil`",
        "`return error('x')` or `return cjson.encode(1/0)`, has no line",
        "a text that `cjson.decode` cannot read",
        "have no line anywhere",
        "damaged data",
        "of more than 1,024 bytes",
        "of NaN, of an infinity",
        "goes one level less deep",
        "`string.gfind` calls itself `gmatch`",
        "`pcall(error, 'x', 2)` adds no line",
        "answer in the order of the bytes",
        "XADD and XTRIM trim exactly",
        "has more than 60 upvalues",
        "can name the line where the expression starts",
        "`o:f()`, and raises `error('x', 2)` adds no line",
        "`i + f()`, `i < f()`, `t[f()]`, `t[i] = f()` and `t.x = f()` use the value before the call",
        "raises its error before `f` runs",
        "More than 16,000 tokens",
        "with different scores",
        "at most 4,096 values",
        "`print`, `require`",
        "`string.dump`",
        "Members that differ only behind it have no order in Valkey",
    ] {
        assert!(docs.contains(stated), "docs/scripts.md: {stated}");
    }
    for (body, guard, valkey) in [
        ("return #{1, nil, 3}", Reply::Int(1), Reply::Int(3)),
        (
            "return select('#', unpack({1, nil, 3}))",
            Reply::Int(1),
            Reply::Int(3),
        ),
        (
            "return table.getn({1, nil, 3})",
            Reply::Int(1),
            Reply::Int(3),
        ),
        (
            "local a = {}\nlocal b = a\n.b\n.c",
            error("ERR user_script:2: attempt to index a nil value"),
            error("ERR user_script:4: attempt to index field 'b' (a nil value)"),
        ),
        (
            "local o = {f = function() error('x', 2) end} o:f() return 1",
            error("ERR x"),
            error("ERR user_script:1: x"),
        ),
        (
            "local i = 1 local function f() i = 5 return 1 end return i + f()",
            Reply::Int(2),
            Reply::Int(6),
        ),
        (
            "local i = 1 local function f() i = 5 return 3 end return i < f() and 1 or 0",
            Reply::Int(1),
            Reply::Int(0),
        ),
        (
            "local t = {1, 2} local function f() t = {3, 4} return 1 end return t[f()]",
            Reply::Int(1),
            Reply::Int(3),
        ),
        (
            "local i, t = 1, {0, 0} local function f() i = 2 return 7 end t[i] = f() return t",
            Reply::Array(Some(vec![Reply::Int(7), Reply::Int(0)])),
            Reply::Array(Some(vec![Reply::Int(0), Reply::Int(7)])),
        ),
        (
            "local t = {x = 1} local u = t local function f() t = {} return 7 end t.x = f() return u.x",
            Reply::Int(7),
            Reply::Int(1),
        ),
        (
            "local o, n = {}, 0 local function f() n = 1 end pcall(function() o:name(f()) end) return n",
            Reply::Int(0),
            Reply::Int(1),
        ),
        (
            "local a = ('x'):rep(nil)",
            error("ERR bad argument #2 to 'rep' (number expected, got nil)"),
            error("ERR user_script:1: bad argument #1 to 'rep' (number expected, got nil)"),
        ),
        (
            "\nlocal a = cjson.new().encode_max_depth('x')",
            error("ERR user_script:1: bad argument #1 to 'f' (number expected, got string)"),
            error(
                "ERR user_script:2: bad argument #1 to 'encode_max_depth' (number expected, got string)",
            ),
        ),
        (
            "table.sort({1, 'a'})",
            error("ERR user_script:1: attempt to compare string with number"),
            error("ERR attempt to compare string with number"),
        ),
        (
            "return cjson.encode(1/0)",
            error("ERR Cannot serialise number: must not be NaN or Inf"),
            error("ERR user_script:1: Cannot serialise number: must not be NaN or Inf"),
        ),
        (
            "\nlocal a = cjson.decode('{')",
            error("ERR user_script:1: Expected object key string but found T_END at character 2"),
            error("ERR user_script:2: Expected object key string but found T_END at character 2"),
        ),
        (
            "\nlocal a = string.find('x', '[')",
            error("ERR malformed pattern (missing ']')"),
            error("ERR user_script:2: malformed pattern (missing ']')"),
        ),
        (
            "local a = string.gsub('x', 'x', function() return {} end)",
            error("ERR invalid replacement value (a table)"),
            error("ERR user_script:1: invalid replacement value (a table)"),
        ),
        (
            "table.sort({3, 1, 2, 5, 4}, function() return true end)",
            error("ERR invalid order function for sorting"),
            error("ERR user_script:1: invalid order function for sorting"),
        ),
        (
            "local a = cmsgpack.unpack('\\193')",
            error("ERR data shape has no ValkeyRaft codec budget"),
            error("ERR user_script:1: Bad data format in input."),
        ),
        (
            "local ok, e = pcall(string.gfind, nil) return e",
            text("bad argument #1 to 'gmatch' (string expected, got nil)"),
            text("bad argument #1 to '?' (string expected, got nil)"),
        ),
        (
            "local ok, e = pcall(error, 'x', 2) return e",
            text("x"),
            text("user_script:1: x"),
        ),
        (
            "local function f(n) local ok, deepest = pcall(f, n + 1) return ok and deepest or n end return f(1)",
            Reply::Int(198),
            Reply::Int(199),
        ),
        (
            "return #string.format(string.rep('x', 1025))",
            error("ERR invalid string format in a ValkeyRaft script"),
            Reply::Int(1025),
        ),
        (
            "return #struct.pack('d', 1 / 0)",
            error("ERR numeric struct field outside its supported range in a ValkeyRaft script"),
            Reply::Int(8),
        ),
        (
            "return #struct.pack('i16', 1)",
            error("ERR invalid struct integer width in a ValkeyRaft script"),
            Reply::Int(16),
        ),
        (
            "local t = {} t[{}] = 1 return 1",
            error("ERR unsupported table key in a ValkeyRaft script"),
            Reply::Int(1),
        ),
        (
            "return (next({[{}] = 1})) and 1",
            error(
                "ERR iteration over a table with a table key is not allowed in a ValkeyRaft script",
            ),
            Reply::Int(1),
        ),
        (
            "redis.call('ZADD', KEYS[1], 1, 'b', 2, 'z', 3, 'c') return redis.call('ZLEXCOUNT', KEYS[1], '[a', '[m')",
            error("ERR lexicographic range requires equal scores in a ValkeyRaft script"),
            Reply::Int(1),
        ),
        (
            "redis.call('ZADD', KEYS[1], 1, 'b', 2, 'z', 3, 'c') return #redis.call('ZRANGE', KEYS[1], '[m', '[a', 'BYLEX', 'REV')",
            error("ERR lexicographic range requires equal scores in a ValkeyRaft script"),
            Reply::Int(3),
        ),
        (
            "redis.call('SADD', KEYS[1], 'b', 'a', 'x') redis.call('XADD', KEYS[2], 'MAXLEN', '~', 1, '1-1', 'f', 'v') redis.call('XADD', KEYS[2], 'MAXLEN', '~', 1, '2-1', 'f', 'v') return {redis.call('SMEMBERS', KEYS[1])[1], redis.call('XLEN', KEYS[2])}",
            Reply::Array(Some(vec![text("a"), Reply::Int(1)])),
            Reply::Array(Some(vec![text("b"), Reply::Int(2)])),
        ),
        (
            "local a = string.gsub('x', 'x', '%2')",
            error("ERR invalid capture index"),
            error("ERR user_script:1: invalid capture index"),
        ),
        (
            "local a = string.format('%y', 1)",
            error("ERR unsupported string format in a ValkeyRaft script"),
            error("ERR user_script:1: invalid option '%y' to 'format'"),
        ),
        (
            "return #struct.pack('l', 2^64)",
            error("ERR numeric struct field outside its supported range in a ValkeyRaft script"),
            Reply::Int(8),
        ),
        (
            "return #struct.pack('l', 2^63)",
            Reply::Int(8),
            Reply::Int(8),
        ),
        (
            "return #struct.pack('f', 1e39)",
            error("ERR numeric struct field outside its supported range in a ValkeyRaft script"),
            Reply::Int(4),
        ),
        (
            "local a = struct.size('s')",
            error("ERR dynamic struct field without a proven bound in a ValkeyRaft script"),
            error("ERR user_script:1: bad argument #1 to 'size' (option 's' has no fixed size)"),
        ),
        (
            "local a = struct.size('c0')",
            error("ERR dynamic struct field without a proven bound in a ValkeyRaft script"),
            error("ERR user_script:1: bad argument #1 to 'size' (option 'c0' has no fixed size)"),
        ),
        (
            "local a = struct.unpack('b', 'x', 0)",
            error("ERR invalid struct offset in a ValkeyRaft script"),
            error("ERR user_script:1: bad argument #3 to 'unpack' (offset must be 1 or greater)"),
        ),
        (
            "table.foreachi({1, [{}] = 1}, function() end) return 1",
            error(
                "ERR iteration over a table with a table key is not allowed in a ValkeyRaft script",
            ),
            Reply::Int(1),
        ),
        (
            "local t = {} for i = 1, 33 do t = {t} end return #cjson.encode(t)",
            error("ERR user_script:1: Cannot serialise, excessive nesting (33)"),
            Reply::Int(68),
        ),
        (
            "for i = 1, 40 do redis.call('PHSET', KEYS[1], 'p', 'FIELDS', 1, i, 1) end return redis.call('PHGETALL', KEYS[1], 'p')[3]",
            text("10"),
            text("2"),
        ),
        (
            "redis.call('SET', KEYS[1], 1) return redis.call('MOVE', KEYS[1], 1)",
            error("ERR 'move' with these arguments is not allowed in a ValkeyRaft script"),
            Reply::Int(1),
        ),
        (
            "redis.call('SET', KEYS[1], 1) return redis.call('COPY', KEYS[1], KEYS[2], 'DB', 2)",
            error("ERR 'copy' with these arguments is not allowed in a ValkeyRaft script"),
            Reply::Int(1),
        ),
        (
            "redis.call('SWAPDB', 3, 4) return 1",
            error("ERR 'swapdb' with these arguments is not allowed in a ValkeyRaft script"),
            Reply::Int(1),
        ),
        (
            "redis.call('FLUSHDB') return 1",
            error("ERR 'flushdb' with these arguments is not allowed in a ValkeyRaft script"),
            Reply::Int(1),
        ),
        (
            "redis.call('FLUSHALL') return 1",
            error("ERR 'flushall' with these arguments is not allowed in a ValkeyRaft script"),
            Reply::Int(1),
        ),
        (
            "redis.call('SELECT', 1) return 1",
            error("ERR a ValkeyRaft script may only SELECT the database it runs in"),
            Reply::Int(1),
        ),
        (
            "return select('#', unpack({}, 1, 4097))",
            error("ERR ValkeyRaft script budget exceeded"),
            Reply::Int(4097),
        ),
        (
            "return select('#', unpack({}, 1, 4096))",
            Reply::Int(4096),
            Reply::Int(4096),
        ),
        (
            "return select('#', string.byte(string.rep('x', 4097), 1, -1))",
            error("ERR ValkeyRaft script budget exceeded"),
            Reply::Int(4097),
        ),
        ("string.trim = 1 return 1", Reply::Int(1), error(readonly)),
        ("redis.call = 1 return 1", Reply::Int(1), error(readonly)),
        ("redis = nil return 1", Reply::Int(1), error(readonly)),
        ("ARGV = {7} return ARGV[1]", Reply::Int(7), error(readonly)),
        (
            "return error('x')",
            error("ERR x"),
            error("ERR user_script:1: x"),
        ),
        (
            "error('x', 3)",
            error("ERR user_script:1: x"),
            error("ERR x"),
        ),
        (
            "\n\nlocal a = string.format('%d', 'x')",
            error("ERR user_script:1: bad argument #2 to 'format' (number expected, got string)"),
            error("ERR user_script:3: bad argument #2 to 'format' (number expected, got string)"),
        ),
        (
            "local a = pairs()",
            error("ERR user_script:1: bad argument #1 to 'pairs' (table expected, got nil)"),
            error("ERR user_script:1: bad argument #1 to 'pairs' (table expected, got no value)"),
        ),
        (
            "return tostring()",
            Reply::Bulk(Some(b"nil".to_vec())),
            error("ERR user_script:1: bad argument #1 to 'tostring' (value expected)"),
        ),
        (
            "return print",
            Reply::Bulk(None),
            error(
                "ERR user_script:1: Script attempted to access nonexistent global variable 'print'",
            ),
        ),
        (
            "return type(string.dump)",
            Reply::Bulk(Some(b"nil".to_vec())),
            Reply::Bulk(Some(b"function".to_vec())),
        ),
    ] {
        let keys: [&[u8]; 2] = [b"stated", b"stated2"];
        c.call(&["DEL", "stated", "stated2"]);
        let found = outcome(native(&mut c, body, &keys, &[]));
        c.call(&["DEL", "stated", "stated2"]);
        let ours = outcome(invoke(&mut c, body, &keys, &[], ""));
        if (&found, &ours) != (&valkey, &guard) {
            wrong.push(format!("{body}\n  guard  {ours:?}\n  valkey {found:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// a body that valkey runs and the guard refuses while it is prepared, as docs/scripts.md states
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn bodies_refused_before_they_are_ordered_are_documented() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let docs = include_str!("../../../../docs/scripts.md");
    let list = |count: usize, item: &dyn Fn(usize) -> String, by: &str| {
        (0..count).map(item).collect::<Vec<_>>().join(by)
    };
    let locals = |count| list(count, &|i| format!("local a{i} = 1"), " ");
    let around = |count| {
        format!(
            "{} local function f() return {} end return f()",
            list(count, &|i| format!("local u{i} = 1"), " "),
            list(count, &|i| format!("u{i}"), " + ")
        )
    };
    let nested = |count| format!("return {}1{}", "(".repeat(count), ")".repeat(count));
    let calls = |count| {
        format!(
            "local function f(a) return a end return {}1{}",
            "f(1 + ".repeat(count),
            ")".repeat(count)
        )
    };
    let tables = |count| {
        format!(
            "local t = {}{} return 1",
            "{".repeat(count),
            "}".repeat(count)
        )
    };
    let indexes = |count| {
        format!(
            "local a = {{}} a.x = a return type(a{})",
            ".x".repeat(count)
        )
    };
    let unsupported = "unsupported Lua construct in a ValkeyRaft script";
    let levels = "chunk has too many syntax levels";
    for (body, refusal) in [
        (format!("{} return 1", locals(199)), None),
        (format!("{} return select('#', ...)", locals(199)), None),
        (
            format!("{} return select('#', ...)", locals(200)),
            Some("has more than 200 local variables"),
        ),
        (around(50), None),
        (around(60), Some("has more than 60 upvalues")),
        (format!("return 1{}", "+1".repeat(7_990)), None),
        (format!("return 1{}", "+1".repeat(8_010)), Some(unsupported)),
        (nested(90), None),
        (nested(100), Some(unsupported)),
        (format!("return {}1", "1^".repeat(90)), None),
        (format!("return {}1", "1^".repeat(100)), Some(unsupported)),
        (calls(45), None),
        (calls(50), Some(unsupported)),
        (tables(48), None),
        (tables(49), Some(levels)),
        (indexes(185), None),
        (indexes(195), Some(levels)),
        (
            format!("{} return {}1", locals(110), "1 .. ".repeat(60)),
            None,
        ),
        (
            format!("{} return {}1", locals(130), "1 .. ".repeat(60)),
            Some("function or expression too complex"),
        ),
        (
            format!(
                "local t = {{}} return select('#', {}t.x)",
                "1, ".repeat(244)
            ),
            Some("function or expression too complex"),
        ),
        (
            "local a = {} function a.dump() return 1 end return a.dump()".into(),
            None,
        ),
        (
            "local a = {dump = {}} function a.dump.b() return 1 end return a.dump.b()".into(),
            Some(unsupported),
        ),
        (
            "local t = {} t[1], t[2] = 1, 2 return t".into(),
            Some(unsupported),
        ),
    ] {
        let shown = &body[..body.len().min(80)];
        let valkey = native(&mut c, &body, &[], &[]);
        assert!(!matches!(valkey, Reply::Error(_)), "{shown}: {valkey:?}");
        let prepared = c.call(&script::prepare_code(&body.clone().into()).unwrap());
        match (&prepared, refusal) {
            (Reply::Bulk(Some(_)), None) => {}
            (Reply::Error(text), Some(refusal)) => {
                assert!(text.contains(refusal), "{shown}: {text}");
                assert!(docs.contains(refusal), "{refusal}");
            }
            _ => panic!("{shown}: {refusal:?}, but {prepared:?}"),
        }
    }
}
