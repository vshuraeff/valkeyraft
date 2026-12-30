//! checks against real valkey 9.2.2 containers. ignored by default; run with
//! VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored (needs docker and the image).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::sleep;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use valkeyraft_cmd::{
    Normalized, RejectKind, Route, acl, blocking, command_lists_markdown, covers, normalize,
    read_keys, route, route_queued, route_subscribed, script,
};
use valkeyraft_proto::script::BUDGET;
use valkeyraft_testbed::{ENV_FILE, Kept, Private, profile};

#[path = "acl/cases.rs"]
mod acl_cases;
#[path = "acl/grammar.rs"]
mod acl_grammar;
#[path = "deadline/mod.rs"]
mod deadline;
#[path = "options/cases.rs"]
mod option_cases;
#[path = "options/docs.rs"]
mod option_docs;
#[path = "protocol/mod.rs"]
mod protocol;
#[path = "script/account.rs"]
mod script_account;
#[path = "script/border.rs"]
mod script_border;
#[path = "script/library.rs"]
mod script_library;
#[path = "script/limits.rs"]
mod script_limits;
#[path = "script/patterns.rs"]
mod script_patterns;
#[path = "script/syntax.rs"]
mod script_syntax;
mod spop;

fn enabled() -> bool {
    let on = std::env::var("VR_VALKEY_TEST").as_deref() == Ok("1");
    if !on {
        eprintln!("skipped: set VR_VALKEY_TEST=1");
    }
    on
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Reply {
    Status(String),
    Error(String),
    Int(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
}

fn load_guarded(c: &mut Conn, source: &str) -> (Bytes, String) {
    let body = Bytes::copy_from_slice(source.as_bytes());
    let request = script::prepare_code(&body).unwrap();
    let reply = c.call(&request);
    let Reply::Bulk(Some(transformed)) = reply else {
        panic!("failed to prepare an ordinary fixture: {reply:?}\n{source}");
    };
    let code = script::prepared_code(body, transformed.into()).unwrap();
    let wrapper = code.wrapper(script::guard_preamble().as_bytes()).unwrap();
    let sha = c.call(&[b"SCRIPT".as_slice(), b"LOAD", &wrapper]).text();
    (code.id, sha)
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn scripts_share_budget_across_an_ordered_read_and_write() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let read_reply = "r".repeat(120);
    // the read leaves too little for the write, which fits into the same budget alone
    let (read_id, read) = load_guarded(
        &mut c,
        &format!("for i = 1, 700 do end return '{read_reply}'"),
    );
    let (write_id, write) = load_guarded(&mut c, "return redis.call('SET', KEYS[1], 'script')");
    for (run_read, key) in [(true, "mixed:kept-read"), (false, "mixed:omitted-read")] {
        assert_eq!(c.call(&["SELECT", "16"]), Reply::Status("OK".into()));
        assert_eq!(
            c.call(&[
                "HSET", BUDGET, "entry", "test", "work", "800", "memory", "65536", "stopped", "0"
            ]),
            Reply::Int(4)
        );
        assert_eq!(c.call(&["SELECT", "0"]), Reply::Status("OK".into()));
        assert_eq!(c.call(&["MULTI"]), Reply::Status("OK".into()));
        if run_read {
            assert_eq!(
                c.call(&[
                    b"EVALSHA".as_slice(),
                    read.as_bytes(),
                    b"0",
                    b"0",
                    b"1",
                    b"1000",
                    b"test",
                    b"1",
                    &read_id
                ]),
                Reply::Status("QUEUED".into())
            );
        }
        assert_eq!(
            c.call(&[
                b"EVALSHA".as_slice(),
                write.as_bytes(),
                b"1",
                key.as_bytes(),
                b"0",
                b"1",
                b"1000",
                b"test",
                b"0",
                &write_id
            ]),
            Reply::Status("QUEUED".into())
        );
        assert_eq!(
            c.call(&["SET", "mixed:ordinary", "continued"]),
            Reply::Status("QUEUED".into())
        );
        let result = c.call(&["EXEC"]);
        assert_eq!(result.items().last(), Some(&Reply::Status("OK".into())));
        let reply = &result.items()[usize::from(run_read)];
        let value = c.call(&["GET", key]);
        if run_read {
            assert_eq!(result.items()[0].text(), read_reply);
            assert_eq!(
                reply,
                &Reply::Error("ERR ValkeyRaft script budget exceeded".into())
            );
            assert_eq!(value, Reply::Bulk(None));
        } else {
            assert_eq!(reply, &Reply::Status("OK".into()));
            assert_eq!(value.text(), "script");
        }
        assert_eq!(c.call(&["GET", "mixed:ordinary"]).text(), "continued");
        assert_eq!(c.call(&["SELECT", "16"]), Reply::Status("OK".into()));
        assert_eq!(c.call(&["DEL", BUDGET]), Reply::Int(1));
    }
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn scripts_pay_for_each_stream_record_before_the_next_page() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    for id in ["1-0", "2-0"] {
        assert_eq!(c.call(&["XADD", "stream", id, "job", "ready"]).text(), id);
    }
    let (id, sha) = load_guarded(
        &mut c,
        "return #redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', ARGV[1])",
    );
    let xranges = |c: &mut Conn| {
        c.call(&["INFO", "commandstats"])
            .text()
            .lines()
            .find_map(|line| {
                Some(
                    line.strip_prefix("cmdstat_xrange:calls=")?
                        .split_once(',')?
                        .0,
                )
            })
            .map_or(0, |calls| calls.parse::<u64>().unwrap())
    };
    for count in ["1", "2"] {
        assert_eq!(c.call(&["SELECT", "16"]), Reply::Status("OK".into()));
        assert!(matches!(
            c.call(&[
                "HSET", BUDGET, "entry", "test", "work", "80000", "memory", "6000", "stopped", "0"
            ]),
            Reply::Int(_)
        ));
        assert_eq!(c.call(&["SELECT", "0"]), Reply::Status("OK".into()));
        let before = xranges(&mut c);
        let reply = c.call(&[
            b"EVALSHA".as_slice(),
            sha.as_bytes(),
            b"1",
            b"stream",
            count.as_bytes(),
            b"0",
            b"42",
            b"1000",
            b"test",
            b"1",
            &id,
        ]);
        assert_eq!(xranges(&mut c) - before, 2, "probe and one paid page");
        if count == "1" {
            assert_eq!(reply, Reply::Int(1));
        } else {
            assert_eq!(
                reply,
                Reply::Error("ERR ValkeyRaft script budget exceeded".into())
            );
        }
    }
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn scripts_set_and_sort_inputs_match_native() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let (mut plain, mut guarded) = (vk.conn(), vk.conn());
    assert_eq!(guarded.call(&["SELECT", "1"]), Reply::Status("OK".into()));
    for c in [&mut plain, &mut guarded] {
        assert_eq!(c.call(&["SADD", "a", "one", "two", "three"]), Reply::Int(3));
        assert_eq!(c.call(&["SADD", "b", "two", "four"]), Reply::Int(2));
        assert_eq!(c.call(&["RPUSH", "nums", "3", "1", "2"]), Reply::Int(3));
    }
    let body = "
        local overlap = redis.call('SINTER', KEYS[1], KEYS[2])
        local diff = redis.call('SDIFF', KEYS[1], KEYS[2])
        local union = redis.call('SUNION', KEYS[1], KEYS[2])
        table.sort(overlap); table.sort(diff); table.sort(union)
        local matches = redis.call('SINTERCARD', 3, KEYS[1], KEYS[2], KEYS[1], 'LIMIT', 1)
        local all = redis.call('SUNIONSTORE', KEYS[3], KEYS[1], KEYS[2])
        local only = redis.call('SDIFFSTORE', KEYS[4], KEYS[1], KEYS[2])
        local both = redis.call('SINTERSTORE', KEYS[5], KEYS[1], KEYS[2])
        local moved = redis.call('SMOVE', KEYS[4], KEYS[5], 'one')
        local sorted = redis.call('SORT', KEYS[6], 'ASC', 'LIMIT', 0, 2)
        local sliced = redis.call('SORT_RO', KEYS[6], 'DESC', 'LIMIT', 1, 1)
        local ordered = redis.call('SORT', KEYS[6], 'ALPHA', 'DESC', 'STORE', KEYS[7])
        return {overlap, diff, union, matches, all, only, both, moved, sorted, sliced, ordered}
    ";
    let expected = plain.call(&[
        "EVAL", body, "7", "a", "b", "all", "only", "both", "nums", "ordered",
    ]);
    assert!(!matches!(expected, Reply::Error(_)), "{expected:?}");
    let (id, sha) = load_guarded(&mut guarded, body);
    assert_eq!(
        guarded.call(&[
            b"EVALSHA".as_slice(),
            sha.as_bytes(),
            b"7",
            b"a",
            b"b",
            b"all",
            b"only",
            b"both",
            b"nums",
            b"ordered",
            b"1",
            b"42",
            b"1000",
            b"",
            b"0",
            &id,
        ]),
        expected
    );
    for key in ["a", "b", "all", "only", "both"] {
        let mut plain_members = plain.call(&["SMEMBERS", key]).items().to_vec();
        let mut guarded_members = guarded.call(&["SMEMBERS", key]).items().to_vec();
        plain_members.sort_by_key(Reply::text);
        guarded_members.sort_by_key(Reply::text);
        assert_eq!(guarded_members, plain_members, "{key}");
    }
    let ordered = ["LRANGE", "ordered", "0", "-1"];
    assert_eq!(guarded.call(&ordered), plain.call(&ordered));
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn scripts_sorted_set_aggregates_and_geo_match_native() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let (mut plain, mut guarded) = (vk.conn(), vk.conn());
    assert_eq!(guarded.call(&["SELECT", "1"]), Reply::Status("OK".into()));
    for c in [&mut plain, &mut guarded] {
        assert_eq!(
            c.call(&["ZADD", "scores", "1", "a", "2", "b", "3", "c"]),
            Reply::Int(3)
        );
        assert_eq!(c.call(&["SADD", "mixed", "b", "d"]), Reply::Int(2));
        assert_eq!(
            c.call(&["ZADD", "lex", "0", "a", "0", "b", "0", "c"]),
            Reply::Int(3)
        );
        assert_eq!(
            c.call(&[
                "GEOADD", "sites", "0", "0", "origin", "0.01", "0", "near", "0.02", "0", "far",
            ]),
            Reply::Int(3)
        );
        assert_eq!(
            c.call(&["SET", "wrong", "a string"]),
            Reply::Status("OK".into())
        );
    }
    let body = "
        local overlap = redis.call('ZINTER', 3, KEYS[1], KEYS[2], KEYS[1],
                                   'WEIGHTS', 1, 2, 3, 'WITHSCORES')
        local diff = redis.call('ZDIFF', 2, KEYS[1], KEYS[2], 'WITHSCORES')
        local all = redis.call('ZUNION', 2, KEYS[1], KEYS[2], 'AGGREGATE', 'MAX', 'WITHSCORES')
        local matches = redis.call('ZINTERCARD', 2, KEYS[1], KEYS[2], 'LIMIT', 1)
        local stored = {
          redis.call('ZUNIONSTORE', KEYS[3], 2, KEYS[1], KEYS[2]),
          redis.call('ZINTERSTORE', KEYS[4], 2, KEYS[1], KEYS[2]),
          redis.call('ZDIFFSTORE', KEYS[5], 2, KEYS[1], KEYS[2]),
          redis.call('ZRANGESTORE', KEYS[6], KEYS[1], 3, 1, 'BYSCORE', 'REV', 'LIMIT', 1, 1),
          redis.call('ZRANGESTORE', KEYS[7], KEYS[8], '[a', '[c', 'BYLEX', 'LIMIT', 1, 1),
        }
        local geo = {
          redis.call('GEORADIUS', KEYS[9], 0, 0, 4, 'km', 'STORE', KEYS[10]),
          redis.call('GEORADIUS_RO', KEYS[9], 0, 0, 4, 'km',
                     'WITHCOORD', 'WITHDIST', 'WITHHASH', 'COUNT', 2),
          redis.call('GEORADIUSBYMEMBER', KEYS[9], 'origin', 4, 'km', 'STOREDIST', KEYS[11]),
          redis.call('GEORADIUSBYMEMBER_RO', KEYS[9], 'origin', 4, 'km', 'COUNT', 1, 'ANY'),
          redis.call('GEOSEARCH', KEYS[9], 'FROMLONLAT', 0, 0, 'BYBOX', 5, 5, 'km', 'ASC'),
          redis.call('GEOSEARCHSTORE', KEYS[12], KEYS[9], 'FROMMEMBER', 'origin', 'BYRADIUS',
                     4, 'km', 'DESC', 'COUNT', 1, 'STOREDIST'),
          redis.call('GEOSEARCH', KEYS[9], 'BYPOLYGON', 4, -0.005, -0.005, 0.015, -0.005,
                     0.015, 0.005, -0.005, 0.005, 'ASC'),
        }
        local wrong = redis.pcall('ZUNION', 2, KEYS[1], KEYS[13]).err
        return {overlap, diff, all, matches, stored, geo, wrong}
    ";
    let keys = [
        "scores",
        "mixed",
        "all",
        "overlap",
        "diff",
        "slice",
        "lex_slice",
        "lex",
        "sites",
        "circle",
        "distances",
        "farthest",
        "wrong",
    ];
    let expected = plain.call(&[&["EVAL", body, "13"], keys.as_slice()].concat());
    assert!(!matches!(expected, Reply::Error(_)), "{expected:?}");
    let (id, sha) = load_guarded(&mut guarded, body);
    let args = [b"EVALSHA".as_slice(), sha.as_bytes(), b"13"]
        .into_iter()
        .chain(keys.map(str::as_bytes))
        .chain([b"1".as_slice(), b"42", b"1000", b"", b"0", &id])
        .collect::<Vec<_>>();
    assert_eq!(guarded.call(&args), expected);
    for key in [
        "all",
        "overlap",
        "diff",
        "slice",
        "lex_slice",
        "circle",
        "distances",
        "farthest",
    ] {
        let read = ["ZRANGE", key, "0", "-1", "WITHSCORES"];
        assert_eq!(guarded.call(&read), plain.call(&read), "{key}");
    }
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn scripts_path_fields_match_across_compact_limits() {
    if !enabled() {
        return;
    }
    let compact = Valkey::start();
    let indexed = Valkey::start_with(&[
        "--enable-debug-command",
        "yes",
        "--hash-max-listpack-entries",
        "2",
        "--hash-max-listpack-value",
        "8",
    ]);
    let (mut plain, mut derived) = (compact.conn(), indexed.conn());
    for c in [&mut plain, &mut derived] {
        assert_eq!(
            c.call(&["SET", "wrong", "string"]),
            Reply::Status("OK".into())
        );
    }
    let body = "
        local a = redis.call('PHSET', KEYS[1], 'root', 'FIELDS', 3, 'a', 'first', 'b', 'second', '', '')
        local b = redis.call('PHSET', KEYS[1], 'root', 'FNX', 'FIELDS', 1, 'b', 'unused')
        local c = redis.call('PHSET', KEYS[1], 'root', 'FXX', 'FIELDS', 1, 'a', 'updated')
        local d = redis.call('PHMSET', KEYS[1], 'root/child', 'FIELDS', 1, 'a', 'third',
                            'other', 'FIELDS', 2, 'a', 'x', 'a', 'last')
        local e = redis.call('PHGET', KEYS[1], 'root', '', 'a', 'missing', 'a')
        local f = redis.call('PHMGET', KEYS[1], 'root', 'FIELDS', 2, 'a', '',
                            'missing', 'FIELDS', 1, 'a', 'root/child', 'FIELDS', 1, 'a')
        local g = redis.call('PHGET', KEYS[2], 'root', 'a')
        local h = redis.pcall('PHMGET', KEYS[3], 'root', 'FIELDS', 1, 'a').err
        local i = redis.pcall('PHMSET', KEYS[1], 'other', 'FIELDS', 1, 'absent', 'unused',
                             'root', 'FIELDS', 2, 'incorrect').err
        local j = redis.call('PHDEL', KEYS[1], 'root', 'b', 'b')
        local k = redis.call('PHPATHDEL', KEYS[1], 'root', 'WITHSUBPATHS')
        redis.call('PHSET', KEYS[1], 'exact', 'FIELDS', 2, 'z', '1', 'a', '2')
        local l = redis.call('PHDEL', KEYS[1], 'other')
        return {a, b, c, d, e, f, g, h, i, j, k, l}
    ";
    let expected = plain.call(&["EVAL", body, "3", "tree", "missing", "wrong"]);
    assert!(!matches!(expected, Reply::Error(_)), "{expected:?}");
    let (id, sha) = load_guarded(&mut derived, body);
    assert_eq!(
        derived.call(&[
            b"EVALSHA".as_slice(),
            sha.as_bytes(),
            b"3",
            b"tree",
            b"missing",
            b"wrong",
            b"0",
            b"42",
            b"1000",
            b"",
            b"0",
            &id,
        ]),
        expected
    );
    assert_eq!(digest(&mut derived), digest(&mut plain));
    let budget_error = Reply::Error("ERR ValkeyRaft script budget exceeded".into());
    for c in [&mut plain, &mut derived] {
        let (id, sha) = load_guarded(c, "return redis.call('PHGETALL', KEYS[1], 'exact')");
        assert_eq!(
            c.call(&[
                b"EVALSHA".as_slice(),
                sha.as_bytes(),
                b"1",
                b"tree",
                b"0",
                b"42",
                b"1000",
                b"",
                b"1",
                &id,
            ]),
            Reply::Array(Some(
                ["a", "2", "z", "1"]
                    .map(|s| Reply::Bulk(Some(s.into())))
                    .to_vec()
            ))
        );
        for (body, wrote) in [
            (
                "return redis.call('PHMGET', KEYS[1], 'exact', 'FIELDS', 2, 'a', 'a')",
                false,
            ),
            (
                "return redis.call('PHMSET', KEYS[1], 'exact', 'FIELDS', 2, 'a', 'new', 'z', 'new')",
                true,
            ),
        ] {
            let (id, sha) = load_guarded(c, body);
            let phmget_calls = |c: &mut Conn| {
                let stats = c.call(&["INFO", "commandstats"]).text();
                stats
                    .lines()
                    .find_map(|line| {
                        line.strip_prefix("cmdstat_phmget:calls=")?
                            .split(',')
                            .next()?
                            .parse::<u64>()
                            .ok()
                    })
                    .unwrap_or(0)
            };
            let before = phmget_calls(c);
            assert_eq!(c.call(&["SELECT", "16"]), Reply::Status("OK".into()));
            c.call(&[
                "HSET", BUDGET, "entry", "paths", "work", "12000", "memory", "32768", "stopped",
                "0",
            ]);
            assert_eq!(c.call(&["SELECT", "0"]), Reply::Status("OK".into()));
            assert_eq!(
                c.call(&[
                    b"EVALSHA".as_slice(),
                    sha.as_bytes(),
                    b"1",
                    b"tree",
                    b"0",
                    b"42",
                    b"1000",
                    b"paths",
                    b"0",
                    &id,
                ]),
                budget_error
            );
            assert_eq!(phmget_calls(c) - before, u64::from(!wrote));
            assert_eq!(
                c.call(&["PHGET", "tree", "exact", "a", "z"]),
                Reply::Array(Some(vec![
                    Reply::Bulk(Some(b"2".to_vec())),
                    Reply::Bulk(Some(b"1".to_vec())),
                ]))
            );
        }
    }
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn scripts_stream_mutations_match_across_node_limits() {
    if !enabled() {
        return;
    }
    let standard = Valkey::start();
    let compact = Valkey::start_with(&[
        "--enable-debug-command",
        "yes",
        "--stream-node-max-bytes",
        "64",
        "--stream-node-max-entries",
        "2",
    ]);
    let (mut plain, mut guarded) = (standard.conn(), compact.conn());
    for c in [&mut plain, &mut guarded] {
        assert_eq!(
            c.call(&["XADD", "source", "1-0", "", "first"]),
            Reply::Bulk(Some(b"1-0".to_vec()))
        );
        assert_eq!(
            c.call(&["XADD", "source", "2-0", "", "second"]),
            Reply::Bulk(Some(b"2-0".to_vec()))
        );
        let Reply::Bulk(Some(dump)) = c.call(&["DUMP", "source"]) else {
            panic!("expected a dump of the ordinary stream fixture");
        };
        assert_eq!(
            c.call(&[b"RESTORE".as_slice(), b"jobs", b"0", &dump]),
            Reply::Status("OK".into())
        );
        c.call(&["DEL", "source"]);
        c.call(&["XADD", "ahead", "1200-3", "f", "a"]);
        c.call(&["XADD", "ahead", "1201-2", "g", "b"]);
        c.call(&["XADD", "roll", "1000-18446744073709551615", "f", ""]);
        c.call(&["XADD", "empty", "1300-4", "", ""]);
        c.call(&["XTRIM", "empty", "MAXLEN", "0"]);
        c.call(&["XSETID", "empty", "1400-4"]);
    }
    let body = "
        local a = redis.call('XADD', KEYS[1], ARGV[1], 'f', 'third')
        local b = redis.call('XADD', KEYS[1], 'MAXLEN', '=', 3, ARGV[2], 'f', 'fourth')
        local c = redis.call('XDEL', KEYS[1], '2-0', '1-0')
        local d = redis.call('XDELEX', KEYS[1], 'KEEPREF', 'IDS', 2, '1000-0', '1000-0')
        local e = redis.call('XADD', KEYS[2], ARGV[3], '', '')
        local f = redis.call('XADD', KEYS[3], ARGV[4], 'f', '')
        local g = redis.call('XADD', KEYS[4], ARGV[5], 'f', '')
        local h = redis.call('XADD', KEYS[5], 'NOMKSTREAM', ARGV[1], 'f', '')
        local i = redis.call('XTRIM', KEYS[2], 'MINID', '=', '1201-0')
        local j = redis.call('XADD', KEYS[2], 'MINID', '=', '1300-0', ARGV[6], 'f', '')
        local k = redis.call('XSETID', KEYS[2], '1301-2', 'ENTRIESADDED', 10)
        local l = redis.pcall('XADD', KEYS[2], '1000-*', 'f', '').err
        local data = struct.pack('>!4I2c3I2', 3, 'two', 9)
        local m, n, o = struct.unpack('>!4I2c0I2', data)
        local p, q = struct.unpack('Bc0', string.char(0))
        return {a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q}
    ";
    let keys = ["jobs", "ahead", "roll", "empty", "missing"];
    let ids = ["1000-0", "1000-1", "1201-3", "1001-0", "1400-5", "1201-4"];
    let expected = plain.call(&[&["EVAL", body, "5"], keys.as_slice(), ids.as_slice()].concat());
    assert!(!matches!(expected, Reply::Error(_)), "{expected:?}");
    let (id, sha) = load_guarded(&mut guarded, body);
    let args = [b"EVALSHA".as_slice(), sha.as_bytes(), b"5"]
        .into_iter()
        .chain(keys.map(str::as_bytes))
        .chain([b"*".as_slice(); 6])
        .chain([b"0".as_slice(), b"42", b"1000", b"", b"0", &id])
        .collect::<Vec<_>>();
    assert_eq!(guarded.call(&args), expected);
    assert_eq!(digest(&mut guarded), digest(&mut plain));

    for c in [&mut plain, &mut guarded] {
        c.call(&["XADD", "budget", "1-0", "field", "one"]);
        c.call(&["XADD", "budget", "2-0", "field", "two"]);
        let (id, sha) = load_guarded(c, "return redis.pcall('XTRIM', KEYS[1], 'MINID', ARGV[1])");
        let set_work = |c: &mut Conn, work: &str| {
            assert_eq!(c.call(&["SELECT", "16"]), Reply::Status("OK".into()));
            c.call(&[
                "HSET", BUDGET, "entry", "stream", "work", work, "memory", "32768", "stopped", "0",
            ]);
            assert_eq!(c.call(&["SELECT", "0"]), Reply::Status("OK".into()));
        };
        let trim = |c: &mut Conn, minid: &[u8]| {
            c.call(&[
                b"EVALSHA".as_slice(),
                sha.as_bytes(),
                b"1",
                b"budget",
                minid,
                b"0",
                b"42",
                b"1000",
                b"stream",
                b"0",
                &id,
            ])
        };
        set_work(c, "20000");
        assert_eq!(trim(c, b"1-0"), Reply::Int(0));
        assert_eq!(c.call(&["SELECT", "16"]), Reply::Status("OK".into()));
        let remaining = c
            .call(&["HGET", BUDGET, "work"])
            .text()
            .parse::<u64>()
            .unwrap();
        // a scalar result pays one unit for its inspection and three for its emission
        let precharge = 20000 - remaining - 4;
        let stopped = Reply::Error("ERR ValkeyRaft script budget exceeded".into());
        set_work(c, &(precharge - 1).to_string());
        assert_eq!(trim(c, b"2-0"), stopped);
        assert_eq!(
            c.call(&["XLEN", "budget"]),
            Reply::Int(2),
            "known charge stopped before write"
        );
        set_work(c, &precharge.to_string());
        assert_eq!(trim(c, b"2-0"), stopped);
        assert_eq!(
            c.call(&["XLEN", "budget"]),
            Reply::Int(1),
            "late charge kept trim"
        );
        assert_eq!(trim(c, b"3-0"), stopped);
        assert_eq!(
            c.call(&["XLEN", "budget"]),
            Reply::Int(1),
            "later script stayed stopped"
        );
    }
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn scripts_ordinary_corpus() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let (mut plain, mut guarded) = (vk.conn(), vk.conn());
    assert_eq!(guarded.call(&["SELECT", "1"]), Reply::Status("OK".into()));
    for connection in [&mut plain, &mut guarded] {
        for command in [
            &["MSET", "lock", "token", "cas", "old"][..],
            &["ZADD", "due", "1", "a", "2", "b", "3", "c"],
            &["ZADD", "ranked", "1", "a", "2", "b", "3", "c"],
            &["ZADD", "lex", "0", "a", "0", "b", "0", "c"],
            &["HSET", "fields", "a", "first", "b", "second"],
            &["RPUSH", "batch", "a", "b", "c"],
            &["RPUSH", "positions", "a", "b", "a"],
            &["PFADD", "hll", "a", "b", "c"],
            &["XADD", "stream-a", "1-0", "job", ""],
            &["XADD", "stream-a", "2-0", "job", "build", "state", "done"],
            &["XADD", "stream-b", "2-0", "job", "review"],
            &["RPUSH", "rename-source", "old list"],
            &["HSET", "rename-target", "field", "old hash"],
            &[
                "PHSET",
                "paths",
                "demo/path",
                "FIELDS",
                "1",
                "field",
                "value",
            ],
        ] {
            assert!(!matches!(connection.call(command), Reply::Error(_)));
        }
    }
    let fixtures: &[(&str, &[&str], &str)] = &[
        (
            "lock renewal",
            &["lock"],
            "if redis.call('GET', KEYS[1]) == 'token' then return redis.call('PEXPIRE', KEYS[1], 60000) end",
        ),
        (
            "lock release",
            &["lock"],
            "if redis.call('GET', KEYS[1]) == 'token' then return redis.call('DEL', KEYS[1]) end",
        ),
        (
            "compare and set",
            &["cas"],
            "if redis.call('GET', KEYS[1]) == 'old' then return redis.call('SET', KEYS[1], 'new') end",
        ),
        (
            "fixed window",
            &["fixed"],
            "local n = redis.call('INCR', KEYS[1]); if n == 1 then redis.call('EXPIRE', KEYS[1], 60) end; return n",
        ),
        (
            "sliding window",
            &["sliding"],
            "redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', 0); redis.call('ZADD', KEYS[1], 1, 'request'); return redis.call('ZCARD', KEYS[1])",
        ),
        (
            "token bucket",
            &["tokens"],
            "local t = redis.call('TIME'); local n = tonumber(redis.call('GET', KEYS[1])) or 3; redis.call('SET', KEYS[1], n - 1); return {n - 1, #t}",
        ),
        (
            "move due jobs",
            &["due", "jobs"],
            "local jobs = redis.call('ZRANGEBYSCORE', KEYS[1], 0, 2, 'LIMIT', 0, 2); for _, job in ipairs(jobs) do redis.call('ZREM', KEYS[1], job); redis.call('RPUSH', KEYS[2], job) end; return jobs",
        ),
        (
            "batch pop",
            &["batch"],
            "return redis.call('LPOP', KEYS[1], 2)",
        ),
        (
            "slices and counted sorted-set replies",
            &["ranked"],
            "return {redis.call('ZRANGE', KEYS[1], -2, -1, 'WITHSCORES'), redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '+inf', 'LIMIT', 1, 1), redis.call('ZPOPMIN', KEYS[1], 1)}",
        ),
        (
            "hash reply shapes",
            &["fields"],
            "return {redis.call('HMGET', KEYS[1], 'b', 'a', 'b'), redis.call('HVALS', KEYS[1]), redis.call('HGETALL', KEYS[1]), redis.call('HGETDEL', KEYS[1], 'FIELDS', 2, 'b', 'b')}",
        ),
        (
            "lexicographic sorted-set replies",
            &["lex"],
            "return {redis.call('ZRANGEBYLEX', KEYS[1], '[a', '[c', 'LIMIT', 0, 1), redis.call('ZLEXCOUNT', KEYS[1], '-', '+')}",
        ),
        (
            "list positions and move",
            &["positions", "moved"],
            "return {redis.call('LPOS', KEYS[1], 'a', 'COUNT', 1), redis.call('LMOVE', KEYS[1], KEYS[2], 'RIGHT', 'LEFT'), redis.call('LMPOP', 2, KEYS[2], KEYS[1], 'LEFT', 'COUNT', 1)}",
        ),
        (
            "conditional string commands",
            &["conditional", "extended"],
            "return {redis.call('SETNX', KEYS[1], 'token'), redis.call('DELEX', KEYS[1], 'IFEQ', 'token'), redis.call('INCREX', KEYS[2], 'BYINT', 2)}",
        ),
        (
            "fixed bitmap results",
            &["bitmap", "copy-bitmap"],
            "local a = redis.call('BITFIELD', KEYS[1], 'SET', 'u8', '#0', 7, 'OVERFLOW', 'SAT', 'INCRBY', 'u8', '#0', 1); local b = redis.call('BITOP', 'OR', KEYS[2], KEYS[1]); return {a, b, redis.call('BITFIELD_RO', KEYS[2], 'GET', 'u8', '#0')}",
        ),
        (
            "HyperLogLog add, merge, and count",
            &["hll", "hll-extra", "hll-combined"],
            "local r = redis.call('PFADD', KEYS[2], 'c', 'd'); local m = redis.call('PFMERGE', KEYS[3], KEYS[1], KEYS[2]); return {r, m, redis.call('PFCOUNT', KEYS[3])}",
        ),
        (
            "rename and remove typed values",
            &["rename-source", "rename-target"],
            "local r = redis.call('RENAME', KEYS[1], KEYS[2]); return {r, redis.call('LLEN', KEYS[2]), redis.call('RENAMENX', KEYS[2], KEYS[1]), redis.call('UNLINK', KEYS[1])}",
        ),
        (
            "copy a string over a typed destination",
            &["copy-source", "copy-target"],
            "redis.call('SET', KEYS[1], 'value'); redis.call('LPUSH', KEYS[2], 'old'); return {redis.call('COPY', KEYS[1], KEYS[2], 'REPLACE'), redis.call('GET', KEYS[2])}",
        ),
        (
            "fixed path hash lookups",
            &["paths"],
            "return {redis.call('PHPATHEXISTS', KEYS[1], 'demo/path'), redis.call('PHPATHEXISTS', KEYS[1], 'missing'), redis.call('PHPATHCOUNT', KEYS[1]), redis.call('PHPATHCOUNT', KEYS[1], 'PREFIX', '')}",
        ),
        (
            "geo coordinates",
            &["geo"],
            "redis.call('GEOADD', KEYS[1], 2.3522, 48.8566, 'paris', 4.9041, 52.3676, 'amsterdam'); return {redis.call('GEOPOS', KEYS[1], 'paris'), redis.call('GEOHASH', KEYS[1], 'amsterdam'), redis.call('GEODIST', KEYS[1], 'paris', 'amsterdam', 'km')}",
        ),
        (
            "queue payload",
            &["payload"],
            "local doc = cjson.decode('{\"job\":\" warm up \",\"count\":2}'); local job = string.match(doc.job, '^%s*(.*%w)'); job = string.gsub(job, '%s+', '-'); local payload = cmsgpack.pack({string.format('%s-%02d', job, doc.count)}); redis.call('SET', KEYS[1], payload); return cmsgpack.unpack(payload)",
        ),
        (
            "gsub callback and table replacements",
            &[],
            "local a,n=string.gsub('x=2 y=3', '(%a)=(%d)', function(k,v) if k == 'x' then return k .. tonumber(v) + 1 end return false end); local b,m=string.gsub('one two three', '%a+', {one='first', two='second'}); return {a,n,b,m}",
        ),
        (
            "bounded struct pack and unpack",
            &[],
            "local packed=struct.pack('<I2I4c3', 42, 1000, 'job'); local id, count, label, pos=struct.unpack('<I2I4c3', packed); return {id,count,label,pos,struct.size('<I2I4c3')}",
        ),
        (
            "bounded search by candidate",
            &[],
            "local text='2024-17 ' .. string.rep('word ', 23); local a,b,year,month=string.find(text, '(%d+)%-(%d+)'); local y,m=string.match(text, '(%d+)%-(%d+)'); return {a,b,year,month,y,m}",
        ),
        (
            "paged stream ranges and repeated streams",
            &["stream-a", "stream-b", "empty-stream"],
            "local a=redis.call('XRANGE',KEYS[1],'(1-0','+','COUNT',5,'COUNT',1); local b=redis.call('XREVRANGE',KEYS[1],'+','-','COUNT',2); local c=redis.call('XREAD','COUNT',1,'STREAMS',KEYS[1],KEYS[2],KEYS[1],'0','0','1-0'); local d=redis.call('XRANGE',KEYS[1],'-','+','COUNT',0); local e=redis.call('XRANGE',KEYS[3],'-','+','COUNT',0); return {a,b,c,type(d),type(e)}",
        ),
        (
            "paged stream null replies and error precedence",
            &["stream-a", "stream-b", "cas"],
            "local rows=redis.call('XREAD','STREAMS',KEYS[1],KEYS[2],KEYS[1],'0','+','1-0'); local n=redis.call('XREAD','STREAMS',KEYS[1],'$'); local a=redis.pcall('XRANGE',KEYS[3],'invalid','+'); local b=redis.pcall('XREAD','STREAMS',KEYS[1],KEYS[3],'0','invalid'); return {rows,type(n),a.err,b.err}",
        ),
        (
            "local loop",
            &[],
            "local n = 0; for i = 1, 3000 do n = n + i end; return n",
        ),
        (
            "command loop",
            &["counter"],
            "for i = 1, 1000 do redis.call('INCR', KEYS[1]) end; return redis.call('GET', KEYS[1])",
        ),
    ];
    for &(name, keys, source) in fixtures {
        let bytes = Bytes::copy_from_slice(source.as_bytes());
        let transformed = script::prepare_code(&bytes).unwrap();
        let Reply::Bulk(Some(function)) = guarded.call(&transformed) else {
            panic!("could not prepare {name}");
        };
        let code = script::prepared_code(bytes, function.into()).unwrap();
        let wrapper = code.wrapper(script::guard_preamble().as_bytes()).unwrap();
        let key_count = keys.len().to_string();
        let mut native = vec![b"EVAL".as_slice(), source.as_bytes(), key_count.as_bytes()];
        native.extend(keys.iter().map(|key| key.as_bytes()));
        let expected = plain.call(&native);
        assert!(!matches!(expected, Reply::Error(_)), "{name}: {expected:?}");
        native[1] = &wrapper;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            .to_string();
        native.extend(["1", "42", &now, "", "0"].map(str::as_bytes));
        native.push(&code.id);
        assert_eq!(guarded.call(&native), expected, "{name}");
    }
    for command in [
        &["GET", "cas"][..],
        &["GET", "fixed"],
        &["GET", "tokens"],
        &["GET", "payload"],
        &["GET", "counter"],
        &["GET", "bitmap"],
        &["GET", "copy-bitmap"],
        &["EXISTS", "rename-source", "rename-target"],
        &["LRANGE", "jobs", "0", "-1"],
        &["LRANGE", "batch", "0", "-1"],
        &["LRANGE", "positions", "0", "-1"],
        &["LRANGE", "moved", "0", "-1"],
        &["ZRANGE", "due", "0", "-1"],
        &["ZRANGE", "ranked", "0", "-1", "WITHSCORES"],
        &["HGETALL", "fields"],
        &["ZRANGE", "geo", "0", "-1", "WITHSCORES"],
    ] {
        assert_eq!(guarded.call(command), plain.call(command), "{command:?}");
    }
}

impl Reply {
    fn items(&self) -> &[Reply] {
        match self {
            Reply::Array(Some(v)) => v,
            other => panic!("not an array: {other:?}"),
        }
    }
    fn text(&self) -> String {
        match self {
            Reply::Status(s) | Reply::Error(s) => s.clone(),
            Reply::Bulk(Some(b)) => String::from_utf8_lossy(b).into_owned(),
            other => panic!("no text: {other:?}"),
        }
    }

    fn field(&self, name: &str) -> Option<&Self> {
        self.items()
            .as_chunks::<2>()
            .0
            .iter()
            .find_map(|pair| match &pair[0] {
                Self::Bulk(Some(key)) if key == name.as_bytes() => Some(&pair[1]),
                _ => None,
            })
    }
}

const PUBLISH: &str = "127.0.0.1::6379";

fn container_name() -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    format!(
        "vr-test-respcmd-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

enum Valkey {
    Kept(Kept),
    Private(Private),
}

impl Valkey {
    fn start() -> Self {
        Self::Kept(valkeyraft_testbed::lease().expect("lease a backend"))
    }

    fn start_with(extra: &[&str]) -> Self {
        Self::Private(start_private(extra))
    }

    fn conn(&self) -> Conn {
        match self {
            Self::Kept(backend) => connect(&backend.addr()),
            Self::Private(backend) => connect(backend.addr()),
        }
    }
}

fn connect(addr: &str) -> Conn {
    Conn(BufReader::new(TcpStream::connect(addr).expect("connect")))
}

fn create_private(name: &str, publish: &str, extra: &[&str]) -> Result<Private, String> {
    let mut flags: Vec<_> = profile()
        .map_err(|e| format!("{e:#}"))?
        .flags
        .as_chunks::<2>()
        .0
        .iter()
        .filter(|pair| pair[0] != "--enable-debug-command")
        .flatten()
        .cloned()
        .collect();
    flags.extend(extra.iter().map(|&arg| String::from(arg)));
    Private::create(name, &["-p", publish, "--env-file", ENV_FILE], &flags)
        .map_err(|e| format!("{e:#}"))
}

fn start_private(extra: &[&str]) -> Private {
    create_private(&container_name(), PUBLISH, extra)
        .expect("docker create")
        .start_created()
        .expect("docker start")
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn private_container_ownership_after_docker_errors() {
    if !enabled() {
        return;
    }
    let name = container_name();
    let occupant = create_private(&name, PUBLISH, &[])
        .expect("create the occupant")
        .start_created()
        .expect("start the occupant");

    let error = create_private(&name, PUBLISH, &[])
        .err()
        .expect("created a second container with the same name");
    assert!(error.contains("already in use"), "{error}");
    let current = Command::new("docker")
        .args(["inspect", "--format", "{{.Id}} {{.State.Running}}", &name])
        .output()
        .expect("docker inspect");
    assert!(current.status.success());
    assert_eq!(
        String::from_utf8_lossy(&current.stdout).trim(),
        format!("{} true", occupant.id())
    );

    let taken = format!("{}:6379", occupant.addr());
    let blocked = create_private(&container_name(), &taken, &[])
        .expect("create a container with the same port");
    let id = blocked.id().to_owned();
    assert!(
        blocked.start_created().is_err(),
        "started although its port was taken"
    );
    let left = Command::new("docker")
        .args(["ps", "-aq", "--filter", &format!("id={id}")])
        .output()
        .expect("docker ps");
    assert!(left.status.success());
    assert!(left.stdout.is_empty());
}

struct Conn(BufReader<TcpStream>);

impl Conn {
    fn call<A: AsRef<[u8]>>(&mut self, argv: &[A]) -> Reply {
        self.try_call(argv).expect("connection closed")
    }

    fn try_call<A: AsRef<[u8]>>(&mut self, argv: &[A]) -> Option<Reply> {
        self.write_commands(&[argv]).ok()?;
        self.read()
    }

    fn write_commands<A: AsRef<[u8]>>(&mut self, commands: &[&[A]]) -> std::io::Result<()> {
        let mut buf = BytesMut::new();
        for command in commands {
            valkeyraft_resp::encode::command(&mut buf, command);
        }
        self.0.get_mut().write_all(&buf)
    }

    fn pipeline<A: AsRef<[u8]>, const N: usize>(&mut self, commands: [&[A]; N]) -> [Reply; N] {
        self.write_commands(&commands).expect("connection closed");
        std::array::from_fn(|_| self.read().expect("connection closed"))
    }

    fn read(&mut self) -> Option<Reply> {
        let mut line = Vec::new();
        if self.0.read_until(b'\n', &mut line).ok()? == 0 {
            return None;
        }
        // an error can quote bytes that are not UTF-8
        let line = String::from_utf8_lossy(&line);
        let (kind, rest) = line.trim_end_matches("\r\n").split_at(1);
        let n = || rest.parse::<i64>().expect("length");
        Some(match kind {
            "+" => Reply::Status(rest.into()),
            "-" => Reply::Error(rest.into()),
            ":" => Reply::Int(n()),
            "\x24" if n() < 0 => Reply::Bulk(None),
            "\x24" => {
                let mut b = vec![0; n() as usize + 2];
                self.0.read_exact(&mut b).ok()?;
                b.truncate(b.len() - 2);
                Reply::Bulk(Some(b))
            }
            "*" if n() < 0 => Reply::Array(None),
            "*" => Reply::Array(Some((0..n()).map(|_| self.read()).collect::<Option<_>>()?)),
            other => panic!("unexpected resp type {other}"),
        })
    }
}

fn argv(s: &str) -> Vec<Bytes> {
    s.split(' ')
        .map(|a| Bytes::copy_from_slice(a.as_bytes()))
        .collect()
}

/// ordered although valkey does not flag them write: the hidden may_replicate list, and the ACL
/// writes that ValkeyRaft replicates itself (decisions B6)
const MAY_REPLICATE: &[&str] = &[
    "publish",
    "spublish",
    "eval",
    "evalsha",
    "fcall",
    "pfcount",
    "acl|setuser",
    "acl|deluser",
    "acl|setrole",
    "acl|delrole",
];

/// checks one COMMAND entry: routed, write-flagged never Read, same arity verdict as valkey
fn check_command(c: &mut Conn, info: &Reply, checked: &mut usize) {
    let it = info.items();
    let full = it[0].text();
    let Reply::Int(arity) = it[1] else {
        panic!("arity of {full}")
    };
    let flags: Vec<String> = it[2].items().iter().map(Reply::text).collect();
    let write = flags.iter().any(|f| f == "write") || MAY_REPLICATE.contains(&full.as_str());
    let mut base: Vec<Bytes> = full
        .split('|')
        .map(|p| Bytes::copy_from_slice(p.as_bytes()))
        .collect();
    let sub = base.len() > 1;
    let n = arity.unsigned_abs() as usize;
    while base.len() < n {
        base.push(Bytes::from_static(b"0"));
    }
    let r = route(&base);
    // a container is routed through its subcommands; only its own arity is checked here
    let container = !it[9].items().is_empty();
    if let Route::Reject(rej) = &r
        && !container
    {
        assert!(
            !rej.message.starts_with("ERR unknown command")
                && !rej.message.starts_with("ERR wrong number of arguments"),
            "{full} falls through: {}",
            rej.message
        );
    }
    if write {
        assert_ne!(r, Route::Read, "write-flagged {full} routed Read");
    }
    if r == Route::Write {
        assert!(
            write,
            "{full} is routed Write but valkey does not flag it as a write"
        );
    }
    // a subscribed RESP2 connection names every subcommand
    if sub {
        match route_subscribed(&base) {
            Route::Reject(r) if r.reason == RejectKind::Subscribed => {
                assert!(
                    r.message.contains(&format!("'{full}'")),
                    "{full}: {}",
                    r.message
                );
            }
            other => panic!("{full}: {other:?}"),
        }
    }
    let mut wrong = Vec::new();
    if n >= 2 {
        wrong.push(base[..n - 1].to_vec());
    }
    if arity > 0 {
        let mut more = base.clone();
        more.push(Bytes::from_static(b"0"));
        wrong.push(more);
    }
    for w in wrong {
        let Reply::Error(native) = c.call(&w) else {
            // valkey itself accepted it (COMMAND COUNT ignores extra arguments)
            assert!(
                !matches!(route(&w), Route::Reject(r) if r.reason == RejectKind::Invalid),
                "{full}: {w:?}"
            );
            continue;
        };
        if sub && w.len() > 1 {
            let Route::Reject(r) = route_subscribed(&w) else {
                panic!("{full}: {w:?}")
            };
            assert_eq!(r.message, native, "{full} in the subscribed state");
        }
        match route(&w) {
            Route::Reject(rej) if rej.reason == RejectKind::Invalid => {
                assert_eq!(rej.message, native, "{full}")
            }
            // container-level classes (SCRIPT, CLUSTER, ..) do not check subcommand arity;
            // COMMAND subcommands go to the read pool, never into an apply transaction
            Route::Reject(_) if sub => {}
            Route::Read if full.starts_with("command|") => {}
            other => panic!("{full}: wrong arity routed {other:?}, valkey says {native}"),
        }
    }
    *checked += 1;
}

fn getkeys(c: &mut Conn, a: &[Bytes]) -> Option<Vec<Bytes>> {
    let mut q: Vec<Bytes> = argv("COMMAND GETKEYS");
    q.extend_from_slice(a);
    match c.call(&q) {
        Reply::Array(Some(keys)) => Some(keys.iter().map(|k| Bytes::from(k.text())).collect()),
        _ => None,
    }
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn route_table_covers_valkey() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let all = c.call(&["COMMAND"]);
    let mut checked = 0;
    for info in all.items() {
        check_command(&mut c, info, &mut checked);
        for sub in info.items()[9].items() {
            check_command(&mut c, sub, &mut checked);
        }
    }
    assert!(checked >= 420, "checked {checked}");

    // key extraction: every non-movable command with keys, padded with distinct names
    let mut compared = 0;
    for info in all
        .items()
        .iter()
        .flat_map(|i| std::iter::once(i).chain(i.items()[9].items()))
    {
        let it = info.items();
        let full = it[0].text();
        let flags: Vec<String> = it[2].items().iter().map(Reply::text).collect();
        if it[3] == Reply::Int(0) || flags.iter().any(|f| f == "movablekeys") {
            continue;
        }
        let Reply::Int(arity) = it[1] else {
            unreachable!()
        };
        let mut a: Vec<Bytes> = full
            .split('|')
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect();
        let len = if arity > 0 {
            arity as usize
        } else {
            arity.unsigned_abs() as usize + 2
        };
        while a.len() < len {
            a.push(Bytes::from(format!("a{}", a.len())));
        }
        // rejected commands never reach a backend; container-level rejects carry no key specs
        if matches!(route(&a), Route::Reject(_)) {
            continue;
        }
        if let Some(native) = getkeys(&mut c, &a) {
            assert_eq!(read_keys(&a), native, "{full}");
            compared += 1;
        }
    }
    assert!(compared >= 150, "compared {compared}");

    // movable and special key specs
    let samples = [
        "zunionstore d 2 a b weights 1 2",
        "zinterstore d 3 a b c",
        "zdiffstore d 2 a b",
        "zunion 2 a b withscores",
        "zinter 2 a b",
        "zdiff 2 a b",
        "zintercard 2 a b limit 1",
        "sintercard 3 a b c",
        "lmpop 2 a b left count 2",
        "zmpop 1 a min",
        "msetex 2 a 1 b 2 ex 5",
        "georadius g 0 0 1 km store d",
        "georadius g 0 0 1 km storedist d",
        "georadiusbymember g m 1 km store d",
        "georadius g 0 0 1 km",
        "sort l by w_* get o_* store d",
        "sort l limit 0 1 alpha store d",
        "sort l",
        "sort_ro l by w_*",
        "xread count 1 streams s1 s2 0 0",
        "mset a 1 b 2 c 3",
        "msetnx a 1 b 2",
        "bitop or d a b c",
        "pfmerge d a b",
        "pfcount a b",
        "copy a b db 1",
        "rename a b",
        "smove a b m",
        "lmove a b left right",
        "geosearchstore d g frommember m byradius 1 km",
        "zrangestore d s 0 -1",
        "object encoding k",
        "memory usage k",
        "xinfo stream s",
        "lcs a b",
        "set k v ex 10",
        "xadd s maxlen ~ 5 * f v",
        "spop s 3",
    ];
    for s in samples {
        let a = argv(s);
        let native = getkeys(&mut c, &a).unwrap_or_else(|| panic!("GETKEYS failed for {s}"));
        assert_eq!(read_keys(&a), native, "{s}");
        if route(&a) == Route::Write {
            assert_eq!(normalize(&a, 1, 1, 0).expect(s).keys, native, "{s}");
        }
    }

    // error texts that the crate produces itself
    let long = format!("foo a {} b", "x".repeat(200));
    let invalid = [
        long.as_str(),
        "nosuch",
        "config bogus",
        "client bogus x",
        "select abc",
        "select -1",
        "set nk v ex 0",
        "set nk v ex abc",
        "set nk v ex 10 px 10",
        "set nk v keepttl ex 5",
        "set nk v ex 9223372036854775",
        "set nk v px 9223372036854775807",
        "setex nk 0 v",
        "setex nk abc v",
        "psetex nk -5 v",
        "getex nk ex 0",
        "getex nk persist ex 1",
        "getex nk px abc",
        "expire nk abc",
        "expire nk 10 foo",
        "expire nk abc foo",
        "expire nk 10 nx xx",
        "expire nk 10 gt lt",
        "expire nk 9223372036854775807",
        "pexpire nk 9223372036854775807",
        "spop nk -1",
        "spop nk abc",
        "spop nk 1 2",
        "flushall foo",
        "flushall async sync",
        "increx nk ex 0",
        "increx nk ex abc",
        "increx nk ex 10 px 5",
        "increx nk ex 10 ex 5",
        "msetex 1 a 1 ex 0",
        "msetex 1 a 1 ex abc",
        "msetex 1 a 1 ex 1 px 5",
        "msetex x a 1 ex 1",
        "msetex 3 a 1 ex 1",
    ];
    for s in invalid {
        let a = argv(s);
        let Reply::Error(native) = c.call(&a) else {
            panic!("valkey accepted {s}")
        };
        let ours = match route(&a) {
            Route::Reject(r) => r.message,
            _ => normalize(&a, 1_700_000_000_000, 1, 0).expect_err(s).0,
        };
        assert_eq!(ours, native, "{s}");
    }
}

/// a replicated transaction must never carry a command the backend refuses at queue time: the
/// applier would get EXECABORT on every node (decisions A5). every command the table lets into
/// MULTI as a read or write is queued in normalised form on a backend with valkey's defaults
/// beyond the required settings (DEBUG disabled) and must answer QUEUED. backend-wide refusals
/// (ACL, MISCONF, OOM, READONLY, NOREPLICAS, BUSY, LOADING) do not depend on the command.
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn every_command_allowed_in_multi_is_queued_by_the_backend() {
    if !enabled() {
        return;
    }
    let vk = start_private(&[]);
    let mut c = connect(vk.addr());
    assert_eq!(
        c.call(&["CLIENT", "IMPORT-SOURCE", "ON"]),
        Reply::Status("OK".into())
    );
    let all = c.call(&["COMMAND"]);
    let (mut samples, mut names): (Vec<(String, Vec<Bytes>)>, Vec<String>) = Default::default();
    for info in all
        .items()
        .iter()
        .flat_map(|i| std::iter::once(i).chain(i.items()[9].items()))
    {
        let it = info.items();
        let full = it[0].text();
        let Reply::Int(arity) = it[1] else {
            panic!("arity of {full}")
        };
        let flags: Vec<String> = it[2].items().iter().map(Reply::text).collect();
        let mut a: Vec<Bytes> = full
            .split('|')
            .map(|p| Bytes::copy_from_slice(p.as_bytes()))
            .collect();
        while a.len() < arity.unsigned_abs() as usize {
            a.push(Bytes::from_static(b"1"));
        }
        samples.push((format!("{full} {flags:?}"), a));
        names.push(full.replace('|', " ").to_ascii_uppercase());
    }
    // argument-dependent routes the padded forms do not reach
    for s in [
        "debug digest",
        "debug digest-value k",
        "command bogus",
        "command info get",
        "xadd s * f v",
    ] {
        samples.push((s.into(), argv(s)));
    }
    let mut refused = Vec::new();
    for (name, a) in samples {
        if !matches!(route_queued(&a), Route::Read | Route::Write) {
            continue;
        }
        // a padded option list may fail origin normalization at EXEC without reaching the backend
        let n = match normalize(&a, 1_700_000_000_000, 1, 0) {
            Ok(n) => n,
            Err(e) if matches!(route(&a), Route::Reject(r) if r.reason == RejectKind::InvalidArgument && r.message == e.0) =>
            {
                continue;
            }
            Err(e) => {
                refused.push(format!("{name}: normalize: {e}"));
                continue;
            }
        };
        assert_eq!(c.call(&["MULTI"]), Reply::Status("OK".into()));
        for cmd in &n.cmds {
            match c.call(cmd) {
                Reply::Status(s) if s == "QUEUED" => {}
                other => refused.push(format!("{name}: {other:?}")),
            }
        }
        assert_eq!(c.call(&["DISCARD"]), Reply::Status("OK".into()));
    }
    assert!(refused.is_empty(), "refused at queue time: {refused:#?}");
    // the other direction: every replicated or locally read row of the table was among them
    let (mut section, mut rows) = ("", 0);
    for line in command_lists_markdown().lines() {
        if let Some(s) = line.strip_prefix("## ") {
            section = if s == "Rejected" { "" } else { "routed" };
        }
        let Some(name) = line.strip_prefix("| `").and_then(|l| l.split('`').next()) else {
            continue;
        };
        if section.is_empty()
            || line.contains("queued in the proxy")
            || line.contains("proxy-handled")
        {
            continue;
        }
        assert!(
            names.iter().any(|n| n == name),
            "{name} is not a valkey command"
        );
        rows += 1;
    }
    assert!(rows >= 200, "rows {rows}");
}

/// runs a normalised entry like the applier: MULTI; SELECT db; cmds; EXEC
fn apply(c: &mut Conn, n: &Normalized, db: u8) -> Vec<Reply> {
    assert_eq!(c.call(&["MULTI"]), Reply::Status("OK".into()));
    let mut queued = vec![vec![
        Bytes::from_static(b"SELECT"),
        Bytes::from(db.to_string()),
    ]];
    queued.extend(n.cmds.iter().cloned());
    for cmd in &queued {
        assert_eq!(
            c.call(cmd),
            Reply::Status("QUEUED".into()),
            "queue-time error for {cmd:?}"
        );
    }
    c.call(&["EXEC"]).items()[1..].to_vec()
}

fn digest(c: &mut Conn) -> Reply {
    let d = c.call(&["DEBUG", "DIGEST"]);
    assert!(
        matches!(&d, Reply::Status(s) if s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())),
        "{d:?}"
    );
    d
}

fn doc_tokens(doc: &Reply, out: &mut BTreeSet<String>) {
    if let Some(token) = doc.field("token") {
        out.insert(token.text().to_ascii_uppercase());
    }
    if let Some(args) = doc.field("arguments") {
        for arg in args.items() {
            doc_tokens(arg, out);
        }
    }
}

fn stream_state(c: &mut Conn, key: &[u8]) -> Vec<Reply> {
    let info = c.call(&[b"XINFO".as_slice(), b"STREAM", key, b"FULL", b"COUNT", b"0"]);
    let mut state = ["last-generated-id", "entries"]
        .map(|field| info.field(field).unwrap().clone())
        .to_vec();
    let groups = info.field("groups").unwrap().items();
    assert_eq!(groups.len(), 1, "fixture has a pending consumer group");
    let group = &groups[0];
    let pending = group.field("pending").unwrap().items();
    assert_eq!(pending.len(), 1, "fixture has a pending delivery");
    assert_eq!(pending[0].items()[2], Reply::Int(1_000_000));
    // consumer seen/active times belong to the native fixture. compare stored delivery time.
    for field in [
        "name",
        "last-delivered-id",
        "entries-read",
        "lag",
        "pel-count",
        "pending",
    ] {
        state.push(group.field(field).unwrap().clone());
    }
    state
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn native_command_docs_cover_option_words() {
    if !enabled() {
        return;
    }
    use option_docs::{BACKEND_WORDS, PUBSUB_FORMS, SCRIPT_FENCES, SOURCE_MARKERS};

    let vk = Valkey::start();
    let doc = vk.conn().call(&["COMMAND", "DOCS"]);
    let markdown = command_lists_markdown();
    let ordered = markdown
        .split("## Replicated\n")
        .nth(1)
        .expect("replicated command list")
        .split("\n## ")
        .next()
        .unwrap();
    let mut scope: BTreeSet<_> = ordered
        .lines()
        .filter_map(|line| {
            let (name, note) = line.strip_prefix("| `")?.split_once("` | ")?;
            if note.starts_with("queued in the proxy") {
                return None;
            }
            Some(name.to_ascii_lowercase().replace(' ', "|"))
        })
        .collect();
    let ordered_count = scope.len();
    assert!(ordered_count >= 95, "{ordered_count} ordered commands");
    scope.extend(PUBSUB_FORMS.iter().map(|name| (*name).to_owned()));
    scope.extend(
        [
            "georadius_ro",
            "georadiusbymember_ro",
            "sort_ro",
            "wait",
            "xread",
        ]
        .map(str::to_owned),
    );
    scope.extend(
        [
            "eval_ro",
            "evalsha_ro",
            "script|exists",
            "script|help",
            "script|show",
        ]
        .map(str::to_owned),
    );
    for (name, _, _) in BACKEND_WORDS.iter().chain(SOURCE_MARKERS) {
        assert!(
            scope.contains(*name),
            "inventory entry outside command scope: {name}"
        );
    }

    let mut fixtures: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for &(line, positions) in option_cases::CASES {
        let args: Vec<_> = line.split(' ').collect();
        let name = args[0].to_ascii_lowercase();
        assert!(
            scope.contains(&name),
            "fixture outside command scope: {line}"
        );
        fixtures
            .entry(name)
            .or_default()
            .extend(positions.iter().map(|&i| args[i].to_ascii_uppercase()));
    }
    for line in SCRIPT_FENCES {
        assert!(
            matches!(route_queued(&argv(line)), Route::Reject(_)),
            "unguarded scripting admitted: {line}"
        );
    }
    fixtures.insert(
        "script|flush".into(),
        BTreeSet::from(["SYNC".into(), "ASYNC".into()]),
    );
    for mode in ["SYNC", "ASYNC"] {
        let clean = argv(&format!("SCRIPT FLUSH {mode}"));
        assert!(matches!(route_queued(&clean), Route::Script(_)));
        let invalid = argv(&format!("SCRIPT FLUSH {mode}\0"));
        assert!(
            matches!(route_queued(&invalid), Route::Reject(r) if r.message == "ERR syntax error")
        );
    }

    for name in scope {
        let info = if let Some((parent, _)) = name.split_once('|') {
            doc.field(parent)
                .and_then(|d| d.field("subcommands"))
                .and_then(|d| d.field(&name))
        } else {
            doc.field(&name)
        }
        .unwrap_or_else(|| panic!("{name} has no stock COMMAND DOCS entry"));
        let mut documented = BTreeSet::new();
        doc_tokens(info, &mut documented);
        let guarded = fixtures.get(&name).cloned().unwrap_or_default();
        let native: BTreeSet<_> = BACKEND_WORDS
            .iter()
            .filter(|(command, _, _)| *command == name)
            .flat_map(|(_, words, reason)| {
                assert!(!reason.is_empty());
                words.split_whitespace().map(str::to_owned)
            })
            .collect();
        for word in &documented {
            assert!(
                guarded.contains(word) ^ native.contains(word),
                "{name} {word} needs one option policy"
            );
        }
        assert!(
            native.is_subset(&documented),
            "stale native-only tokens for {name}: {:?}",
            native.difference(&documented)
        );
        for word in guarded.difference(&documented) {
            assert!(
                SOURCE_MARKERS.iter().any(|(cmd, markers, reason)| {
                    *cmd == name
                        && !reason.is_empty()
                        && markers.split_whitespace().any(|marker| marker == word)
                }),
                "{name} {word} needs a source-only marker entry"
            );
        }
    }
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn option_words_and_binary_operands_match_valkey() {
    if !enabled() {
        return;
    }
    let (va, vb) = (Valkey::start(), Valkey::start());
    let (mut a, mut b) = (va.conn(), vb.conn());
    for c in [&mut a, &mut b] {
        assert_eq!(
            c.call(&["CLIENT", "IMPORT-SOURCE", "ON"]),
            Reply::Status("OK".into())
        );
    }
    let prepare = |c: &mut Conn, group_key: Option<&[u8]>| {
        for db in ["5", "4", "3"] {
            assert_eq!(c.call(&["SELECT", db]), Reply::Status("OK".into()));
            assert_eq!(c.call(&["FLUSHDB"]), Reply::Status("OK".into()));
        }
        for line in [
            "MSET k old number 10 weight_x 1 weight_y 2 k\0part v\0part",
            "RPUSH list x y",
            "GEOADD geo 0 0 member 0 0 member\0part",
            "XADD stream 1-0 field value",
            "XADD stream\0part 1-0 field\0part value\0part",
            "SADD bag\0part member\0part",
        ] {
            let got = c.call(&argv(line));
            assert!(!matches!(got, Reply::Error(_)), "fixture {line:?}: {got:?}");
        }
        if let Some(key) = group_key {
            for command in [
                &[b"XGROUP".as_slice(), b"CREATE", key, b"fixture", b"0"][..],
                &[
                    b"XREADGROUP".as_slice(),
                    b"GROUP",
                    b"fixture",
                    b"c",
                    b"STREAMS",
                    key,
                    b">",
                ][..],
                &[
                    b"XCLAIM".as_slice(),
                    key,
                    b"fixture",
                    b"c",
                    b"0",
                    b"1-0",
                    b"TIME",
                    b"1000000",
                    b"RETRYCOUNT",
                    b"1",
                    b"JUSTID",
                ][..],
            ] {
                let got = c.call(command);
                assert!(!matches!(got, Reply::Error(_)), "group fixture: {got:?}");
            }
        }
    };
    let backend_micros = |c: &mut Conn| {
        let reply = c.call(&["TIME"]);
        let time = reply.items();
        let parse = |i: usize| time[i].text().parse::<u64>().unwrap();
        parse(0) * 1_000_000 + parse(1)
    };
    let fixture_time = 4_102_444_700_000;
    let operands = [
        "SET k\0part result\0part IFEQ v\0part",
        "SET k\0part result\0part IFNE other\0part",
        "GETEX k\0part PX 60000",
        // valkey reads the last of a repeated deadline option
        "SET k value EX bad EX 60",
        "GETEX k PX 0 PX 60000",
        "MSETEX 1 k v EX bad XX EX 60",
        "MSETEX 2 k\0a v\0a k\0b v\0b PX 60000",
        "EXPIRE k\0part 60",
        "RESTORE fresh\0part 60000 payload",
        "COPY k\0part DB\0key DB 4 REPLACE DB 5",
        "MOVE k\0part 4 REPLACE",
        "SORT list BY weight_*\0pattern GET #\0pattern STORE first STORE last\0part",
        "GEORADIUS geo 0 0 1 m STORE STORE STOREDIST last\0part",
        "GEORADIUSBYMEMBER geo member\0part 1 m STORE first STORE last\0part",
        "XADD stream\0part * field\0part value\0part",
        "XTRIM stream\0part MAXLEN 5",
        "XREAD STREAMS stream\0part 0",
        "SPOP bag\0part 1",
    ];
    for (line, words) in option_cases::CASES
        .iter()
        .copied()
        .chain(operands.map(|line| (line, &[][..])))
    {
        let mut args = argv(line);
        let group_key = matches!(args[0].as_ref(), b"XADD" | b"XTRIM").then(|| args[1].clone());
        let group_key = group_key.as_deref();
        prepare(&mut a, group_key);
        prepare(&mut b, group_key);
        if args[0] == b"RESTORE"[..] {
            let Reply::Bulk(Some(payload)) = a.call(&argv("DUMP k\0part")) else {
                panic!("DUMP")
            };
            args[3] = Bytes::from(payload);
        }
        for &i in words {
            let mut malformed = args.clone();
            let mut token = malformed[i].to_vec();
            token.push(0);
            malformed[i] = Bytes::from(token);
            assert!(
                matches!(route_queued(&malformed), Route::Reject(r) if r.message == "ERR syntax error"),
                "{line}: option {i}"
            );
            assert_eq!(
                normalize(&malformed, fixture_time, 1, 3).unwrap_err().0,
                "ERR syntax error",
                "{line}: option {i}"
            );
        }

        let mut native_args = args.clone();
        if args[0] == b"XADD"[..]
            && let Some(id) = args.iter().position(|arg| arg.as_ref() == b"*")
        {
            native_args[id] = Bytes::from(format!("{fixture_time}-*"));
        }
        let native = a.call(&native_args);
        assert!(
            !matches!(&native, Reply::Error(_)),
            "native {line:?}: {native:?}"
        );
        assert!(!matches!(route_queued(&args), Route::Reject(_)), "{line:?}");
        assert_eq!(
            read_keys(&args),
            getkeys(&mut a, &args).unwrap_or_default(),
            "{line:?}"
        );
        if line.contains(" last") {
            let last = args.last().unwrap().as_ref();
            assert_eq!(a.call(&[b"EXISTS", last]), Reply::Int(1), "{line:?}");
            assert_eq!(
                a.call(&["EXISTS", "first", "STORE"]),
                Reply::Int(0),
                "{line:?}"
            );
        }
        if line.starts_with("COPY ") && line.ends_with(" DB 5") {
            let exists = [b"EXISTS".as_slice(), args[2].as_ref()];
            assert_eq!(a.call(&["SELECT", "4"]), Reply::Status("OK".into()));
            assert_eq!(a.call(&exists), Reply::Int(0), "{line:?}");
            assert_eq!(a.call(&["SELECT", "5"]), Reply::Status("OK".into()));
            assert_eq!(a.call(&exists), Reply::Int(1), "{line:?}");
        }
        let n = normalize(&args, fixture_time, 1, 3).unwrap_or_else(|e| panic!("{line:?}: {e}"));
        let native_stream = group_key.map(|key| stream_state(&mut a, key));
        prepare(&mut a, group_key);
        let ra = apply(&mut a, &n, 3);
        let after_a = backend_micros(&mut a);
        sleep(Duration::from_millis(125));
        let before_b = backend_micros(&mut b);
        let rb = apply(&mut b, &n, 3);
        assert!(before_b >= after_a + 100_000, "{line:?}");
        assert_eq!(ra, rb, "{line:?}");
        if !line.starts_with("FLUSHALL ") {
            assert_eq!(ra, [native], "{line:?}");
        }
        if args[0] == b"XADD"[..] {
            let expected = Reply::Bulk(Some(format!("{fixture_time}-0").into_bytes()));
            assert_eq!(ra, [expected], "{line:?}");
        }
        if let Some(key) = group_key {
            let expected = native_stream.unwrap();
            assert_eq!(stream_state(&mut a, key), expected, "{line:?}");
            assert_eq!(stream_state(&mut b, key), expected, "{line:?}");
        }
        let relative_key = match line {
            "SET fresh value NX EX 60 GET" | "RESTORE fresh 60000 payload FREQ 1" => Some("fresh"),
            "SET k value XX PX 60000"
            | "GETEX k EX 60"
            | "GETEX k PX 60000"
            | "MSETEX 1 k v XX PX 60000"
            | "SET k value EX bad EX 60"
            | "GETEX k PX 0 PX 60000"
            | "MSETEX 1 k v EX bad XX EX 60"
            | "EXPIRE k 60 NX"
            | "PEXPIRE k 60000 NX" => Some("k"),
            "INCREX number XX PX 60000 BYFLOAT 1.5" => Some("number"),
            "RESTORE fresh\0part 60000 payload" => Some("fresh\0part"),
            "EXPIRE k\0part 60" | "GETEX k\0part PX 60000" => Some("k\0part"),
            _ => None,
        };
        if let Some(key) = relative_key {
            for c in [&mut a, &mut b] {
                assert_eq!(
                    c.call(&["PEXPIRETIME", key]),
                    Reply::Int(fixture_time as i64 + 60_000),
                    "{line:?}"
                );
            }
        }
        assert_eq!(digest(&mut a), digest(&mut b), "{line:?}");
        for db in ["3", "4", "5"] {
            for key in [
                "k",
                "k\0part",
                "fresh",
                "fresh\0part",
                "number",
                "k2",
                "k\0a",
                "k\0b",
            ] {
                let at = [&mut a, &mut b].map(|c| {
                    c.call(&["SELECT", db]);
                    c.call(&["PEXPIRETIME", key])
                });
                assert_eq!(at[0], at[1], "{line:?}, {db} {key:?}");
            }
        }
    }
}

/// decisions B7: path-hash writes, applied as ValkeyRaft replicates them, answer and store what they
/// do on valkey itself, also on a backend with other payload encodings (small listpack limits) and
/// across a reload from RDB. every deadline lies far ahead: a reload drops keys of any type whose
/// deadline has passed
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn path_hash_writes_match_valkey() {
    if !enabled() {
        return;
    }
    let va = Valkey::start();
    let vb = start_private(&[
        "--enable-debug-command",
        "yes",
        "--hash-max-listpack-entries",
        "2",
        "--hash-max-listpack-value",
        "8",
    ]);
    let (mut native, mut ours) = (va.conn(), connect(vb.addr()));
    let ok = Reply::Status("OK".into());
    for c in [&mut native, &mut ours] {
        assert_eq!(c.call(&["CLIENT", "IMPORT-SOURCE", "ON"]), ok);
    }
    let both = |native: &mut Conn, ours: &mut Conn, a: &[Bytes]| -> Reply {
        let n = normalize(a, 1_700_000_000_000, 1, 0).unwrap_or_else(|e| panic!("{a:?}: {e}"));
        let want = native.call(a);
        assert_eq!(apply(ours, &n, 0), std::slice::from_ref(&want), "{a:?}");
        assert_eq!(digest(native), digest(ours), "{a:?}");
        want
    };

    let int = Reply::Int;
    let nil = Reply::Bulk(None);
    let error = |text: &str| Reply::Error(text.into());
    let syntax = error("ERR syntax error");
    let wrongtype = error("WRONGTYPE Operation against a key holding the wrong kind of value");
    let bulk = |text: &str| Reply::Bulk(Some(text.into()));
    // two spaces in a row are an empty argument
    let steps = [
        ("phset k a/b fields 2 f 1 g 2", ok.clone()),
        ("phset k a/b fnx fields 2 f 9 new 9", nil.clone()),
        ("phset k a/b fnx fields 1 new 3", ok.clone()),
        ("phset k a/b fxx fields 2 f 9 none 9", nil.clone()),
        ("phset k none fxx fields 1 f 9", nil.clone()),
        ("phset k a/b fxx fields 1 f 4", ok.clone()),
        ("phset nokey a fxx fields 1 f 1", nil.clone()),
        ("exists nokey", int(0)),
        ("phset k a/b fields 3 h 1 h 5 i 6", ok.clone()),
        ("phget k a/b h", Reply::Array(Some(vec![bulk("5")]))),
        (
            "phmset k a/c fields 1 f 1 a/c fields 1 f 2 ab fields 2 f 1 g 1",
            ok.clone(),
        ),
        ("phget k a/c f", Reply::Array(Some(vec![bulk("2")]))),
        ("phset k  fields 1  ", ok.clone()),
        ("phdel k a/b g none g", int(1)),
        ("phdel k a/b", int(1)),
        ("phdel k a/b", int(0)),
        ("phdel nokey a", int(0)),
        ("phpathdel k a", int(0)),
        ("phpathdel k a/ withsubpaths", int(1)),
        ("phpathdel nokey a", int(0)),
        ("phpathcount k", int(2)),
        // refused as a whole: nothing of it is stored
        ("phset k a fnx fxx fields 1 f v", syntax.clone()),
        ("phset k a fields 2 f v", syntax.clone()),
        (
            "phset k a fields 0 f v",
            error("ERR value is out of range, value must between 1 and 9223372036854775807"),
        ),
        (
            "phset k a fields x f v",
            error("ERR value is not an integer or out of range"),
        ),
        ("phmset k a fields 1 f v b", syntax.clone()),
        ("phpathdel k a bogus", syntax.clone()),
        ("phpathcount k", int(2)),
        ("set s v", ok.clone()),
        ("phset s a fields 1 f v", wrongtype.clone()),
        ("phmset s a fields 1 f v", wrongtype.clone()),
        ("phdel s a", wrongtype.clone()),
        ("phpathdel s a", wrongtype.clone()),
        ("phpathdel s a bogus", syntax.clone()),
        ("hset k f v", wrongtype.clone()),
        // a write keeps the key's deadline; the key goes with its last path and takes it along
        ("pexpireat k 9999999999999", int(1)),
        ("phset k ab fields 1 f 7", ok.clone()),
        ("pexpiretime k", int(9_999_999_999_999)),
        ("phpathdel k  withsubpaths", int(2)),
        ("pexpiretime k", int(-2)),
        ("phset k p fields 1 f v", ok.clone()),
        ("pexpiretime k", int(-1)),
        ("phdel k p f", int(1)),
        ("exists k", int(0)),
        ("phmset src a fields 1 f 1 b fields 1 f 2", ok.clone()),
        ("pexpireat src 9999999999999", int(1)),
        ("copy src copied", int(1)),
        ("copy src copied db 5", int(1)),
        ("rename src renamed", ok.clone()),
        ("phset renamed a fields 1 f 3", ok.clone()),
        ("move copied 6", int(1)),
        ("phpathcount renamed", int(2)),
    ];
    for (cmd, want) in &steps {
        assert_eq!(&both(&mut native, &mut ours, &argv(cmd)), want, "{cmd}");
    }

    // binary and large arguments, many fields in one payload, many paths in one key
    let large = vec![b'x'; 1 << 20];
    let binary: [&[u8]; 8] = [
        b"PHSET",
        b"bin",
        b"\0\xff/\r\n",
        b"FIELDS",
        b"2",
        b"\0",
        b"\xff\r\n",
        b"large",
    ];
    let mut a: Vec<Bytes> = binary.into_iter().map(Bytes::from_static).collect();
    a.push(Bytes::from(large));
    assert_eq!(both(&mut native, &mut ours, &a), ok);
    let mut fields = argv("phset wide p fields 600");
    let mut paths = argv("phmset wide");
    for i in 0..600 {
        fields.extend(argv(&format!("f{i} {i}")));
        paths.extend(argv(&format!("d/{i} fields 1 f {i}")));
    }
    assert_eq!(both(&mut native, &mut ours, &fields), ok);
    assert_eq!(both(&mut native, &mut ours, &paths), ok);
    let Reply::Bulk(Some(payload)) = native.call(&argv("dump wide")) else {
        panic!("DUMP")
    };
    let mut restore = argv("restore restored 0");
    restore.push(Bytes::from(payload));
    assert_eq!(both(&mut native, &mut ours, &restore), ok);

    let values = argv("debug digest-value renamed bin wide restored");
    let before = native.call(&values);
    let distinct: std::collections::BTreeSet<String> =
        before.items().iter().map(Reply::text).collect();
    assert_eq!(distinct.len(), 3, "restored equals wide: {before:?}");
    assert_eq!(ours.call(&values), before);
    for c in [&mut native, &mut ours] {
        let all = digest(c);
        assert_eq!(c.call(&argv("debug reload")), ok);
        assert_eq!(c.call(&values), before, "after a reload");
        assert_eq!(digest(c), all, "after a reload");
    }
    for (cmd, want) in [
        ("phset wide p fnx fields 1 f599 0", nil),
        ("phset wide p fields 2 f0 new f600 600", ok),
        ("phpathdel wide d/1 withsubpaths", int(111)),
        ("phdel wide p f1 f2 f1", int(2)),
        ("phpathdel wide  withsubpaths", int(490)),
        ("exists wide", int(0)),
    ] {
        assert_eq!(both(&mut native, &mut ours, &argv(cmd)), want, "{cmd}");
    }
}

fn sadd(c: &mut Conn, key: &str, members: impl Iterator<Item = String>) {
    let mut cmd = argv("SADD");
    cmd.push(Bytes::from(key.to_string()));
    cmd.extend(members.map(Bytes::from));
    c.call(&cmd);
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn helpers_are_deterministic_across_backends() {
    if !enabled() {
        return;
    }
    let (va, vb) = (Valkey::start(), Valkey::start());
    let (mut a, mut b) = (va.conn(), vb.conn());
    for c in [&mut a, &mut b] {
        assert_eq!(
            c.call(&["CLIENT", "IMPORT-SOURCE", "ON"]),
            Reply::Status("OK".into())
        );
        assert_eq!(c.call(&["SELECT", "3"]), Reply::Status("OK".into()));
    }
    // same contents, different insertion order (so a different SMEMBERS order)
    let members = |rev: bool| -> Vec<String> {
        let mut m: Vec<String> = (0..300).map(|i| format!("m{i}")).collect();
        if rev {
            m.reverse();
        }
        m
    };
    sadd(&mut a, "s", members(false).into_iter());
    sadd(&mut b, "s", members(true).into_iter());
    sadd(&mut a, "small", (1..=20).map(|i| i.to_string()));
    sadd(&mut b, "small", (1..=20).rev().map(|i| i.to_string()));
    for c in [&mut a, &mut b] {
        c.call(&argv("SET str x"));
        c.call(&argv("SADD scratch x"));
        c.call(&argv("XADD st 5000-0 f v"));
    }
    assert_ne!(
        a.call(&argv("SMEMBERS s")),
        b.call(&argv("SMEMBERS s")),
        "insertion order should differ"
    );

    // (command, ts_ms, seed)
    let steps: &[(&str, u64, u64)] = &[
        ("spop s", 1_000, 1),
        ("spop s 5", 1_000, 2),
        ("spop s 0", 1_000, 3),
        ("spop small 3", 1_000, 4),
        ("spop small 100", 1_000, 5),
        ("spop missing", 1_000, 6),
        ("spop missing 3", 1_000, 7),
        ("spop str", 1_000, 8),
        ("spop str 2", 1_000, 9),
        ("xadd st * a 1", 1_000, 0),
        ("xadd st * a 2", 9_000, 0),
        ("xadd st * a 3", 9_000, 0),
        ("xadd st maxlen ~ 2 limit 10 * a 4", 9_500, 0),
        ("xadd nost nomkstream * a 1", 9_500, 0),
        ("xadd str * a 1", 9_500, 0),
        ("xadd fresh * a 1", 7_000, 0),
        ("xtrim st maxlen ~ 1", 9_500, 0),
        ("set k v ex 100", 1_700_000_000_000, 0),
        ("expire k 50 gt", 1_700_000_000_000, 0),
        ("getex k px 10", 1_700_000_000_000, 0),
        ("set past v pxat 1", 1_700_000_000_000, 0),
        ("spop s 1000", 1_000, 10),
        ("increx ik ex 100 byint 5", 1_700_000_000_000, 0),
        ("msetex 2 ma 1 mb 2 px 500", 1_700_000_000_000, 0),
        ("getex k ex 1 ex 2", 1_700_000_000_000, 0),
    ];
    let mut replies = Vec::new();
    for &(cmd, ts, seed) in steps {
        let n = normalize(&argv(cmd), ts, seed, 3).expect(cmd);
        let (ra, rb) = (apply(&mut a, &n, 3), apply(&mut b, &n, 3));
        assert_eq!(ra, rb, "{cmd}");
        assert_eq!(digest(&mut a), digest(&mut b), "{cmd}");
        replies.push(ra[0].clone());
    }
    let pexpiretime = |c: &mut Conn, k: &str| c.call(&argv(&format!("PEXPIRETIME {k}")));
    for (k, at) in [
        ("ik", 1_700_000_100_000),
        ("ma", 1_700_000_000_500),
        ("mb", 1_700_000_000_500),
        ("k", 1_700_000_002_000),
    ] {
        assert_eq!(pexpiretime(&mut a, k), Reply::Int(at), "{k}");
        assert_eq!(pexpiretime(&mut b, k), Reply::Int(at), "{k}");
    }
    let Reply::Bulk(Some(payload)) = a.call(&argv("DUMP str")) else {
        panic!("DUMP")
    };
    let mut restore = argv("RESTORE r 100000");
    restore.push(Bytes::from(payload));
    let n = normalize(&restore, 1_700_000_000_000, 0, 3).unwrap();
    assert_eq!(apply(&mut a, &n, 3), apply(&mut b, &n, 3));
    assert_eq!(pexpiretime(&mut a, "r"), Reply::Int(1_700_000_100_000));
    assert_eq!(pexpiretime(&mut b, "r"), Reply::Int(1_700_000_100_000));
    let wrongtype = a.call(&argv("SPOP str"));
    assert!(matches!(&wrongtype, Reply::Error(e) if e.starts_with("WRONGTYPE")));
    assert_eq!(replies[7], wrongtype, "same error as native SPOP");
    assert_eq!(replies[8], a.call(&argv("SPOP str 2")));
    assert_eq!(
        replies[14],
        a.call(&argv("XADD str 1-1 a 1")),
        "same error as native XADD"
    );
    assert!(matches!(&replies[0], Reply::Bulk(Some(_))));
    assert_eq!(replies[1].items().len(), 5);
    assert_eq!(replies[2], Reply::Array(Some(vec![])));
    assert_eq!(
        replies[2],
        a.call(&argv("SPOP scratch 0")),
        "count 0 reply shape"
    );
    assert_eq!(replies[3].items().len(), 3);
    assert_eq!(replies[4].items().len(), 17);
    assert_eq!(replies[5], Reply::Bulk(None));
    assert_eq!(replies[6], Reply::Array(Some(vec![])));
    assert_eq!(replies[9], Reply::Bulk(Some(b"5000-1".to_vec())));
    assert_eq!(replies[10], Reply::Bulk(Some(b"9000-0".to_vec())));
    assert_eq!(replies[11], Reply::Bulk(Some(b"9000-1".to_vec())));
    assert_eq!(replies[12], Reply::Bulk(Some(b"9500-0".to_vec())));
    assert_eq!(
        replies[13],
        Reply::Bulk(None),
        "NOMKSTREAM on a missing key"
    );
    assert_eq!(replies[15], Reply::Bulk(Some(b"7000-0".to_vec())));
    assert_eq!(replies[16], Reply::Int(1));
    assert_eq!(replies[21].items().len(), 300 - 1 - 5);
    assert_eq!(
        a.call(&argv("EXISTS s small")),
        Reply::Int(0),
        "emptied sets are deleted"
    );

    let (da, db) = (digest(&mut a), digest(&mut b));
    assert_eq!(da, db);
    assert_ne!(da, Reply::Status("0".repeat(40)));

    // a different seed picks differently from the same contents
    let mut picks = Vec::new();
    for seed in [11, 12] {
        a.call(&argv("DEL p"));
        sadd(&mut a, "p", members(false).into_iter());
        picks.push(
            apply(
                &mut a,
                &normalize(&argv("spop p 5"), 1, seed, 3).unwrap(),
                3,
            )[0]
            .clone(),
        );
    }
    assert_ne!(picks[0], picks[1]);
    a.call(&argv("DEL p"));

    // flushall leaves db 16 alone, returns to the client db, replies +OK (constant)
    for c in [&mut a, &mut b] {
        c.call(&argv("SELECT 16"));
        c.call(&argv("SET marker 1"));
        let r = apply(c, &normalize(&argv("flushall"), 1, 1, 3).unwrap(), 3);
        assert_eq!(r.len(), 33);
        assert_eq!(c.call(&argv("DBSIZE")), Reply::Int(0), "back on db 3");
        c.call(&argv("SELECT 16"));
        assert_eq!(
            c.call(&argv("GET marker")),
            Reply::Bulk(Some(b"1".to_vec()))
        );
    }
    assert_eq!(digest(&mut a), digest(&mut b));
}

/// a source of SORT in one encoding: its members, and the command that loads it
struct SortSource {
    key: &'static str,
    encoding: &'static str,
    load: Vec<Bytes>,
    /// the members in the order that SORT .. BY nosort .. STORE keeps
    order: Vec<String>,
}

/// each type in each encoding, with repeated list elements and equal scores
fn sort_sources() -> Vec<SortSource> {
    let int = |i: usize| (i as i64 * 7 - 600).to_string();
    let text = |i: usize| format!("m{}", i * 7);
    let sources: [(_, _, _, &dyn Fn(usize) -> String, usize); 7] = [
        ("ll", "listpack", "RPUSH", &|i| int(i % 13), 40),
        ("lq", "quicklist", "RPUSH", &|i| int(i % 900), 3000),
        ("si", "intset", "SADD", &int, 200),
        ("sl", "listpack", "SADD", &text, 60),
        ("sh", "hashtable", "SADD", &int, 700),
        ("zl", "listpack", "ZADD", &text, 60),
        ("zb", "btree", "ZADD", &int, 700),
    ];
    sources
        .map(|(key, encoding, command, member, n)| {
            let mut load = argv(&format!("{command} {key}"));
            let mut order = Vec::new();
            for i in 0..n {
                if command == "ZADD" {
                    load.push(Bytes::from((i % 5).to_string()));
                }
                load.push(Bytes::from(member(i)));
                // a sorted set is ordered by score and then by element, a set by element
                let score = if command == "ZADD" { i % 5 } else { 0 };
                order.push((score, member(i)));
            }
            if command != "RPUSH" {
                order.sort();
            }
            SortSource {
                key,
                encoding,
                load,
                order: order.into_iter().map(|(_, member)| member).collect(),
            }
        })
        .into()
}

/// two thirds of the members have a weight, of three values, and an object to GET
fn has_weight(member: &str) -> bool {
    !member.bytes().map(u32::from).sum::<u32>().is_multiple_of(3)
}

fn load_sort_objects(c: &mut Conn, sources: &[SortSource]) {
    assert_eq!(
        c.call(&["CLIENT", "IMPORT-SOURCE", "ON"]),
        Reply::Status("OK".into())
    );
    assert_eq!(c.call(&["SELECT", "3"]), Reply::Status("OK".into()));
    let members: BTreeSet<&String> = sources.iter().flat_map(|s| &s.order).collect();
    for m in members.into_iter().filter(|m| has_weight(m)) {
        let weight = m.len() % 3;
        for line in [
            format!("MSET w_{m} {weight} t_{m} text{weight} o_{m} object{m}"),
            format!("HSET h_{m} w {weight} f field{m}"),
        ] {
            assert!(!matches!(c.call(&argv(&line)), Reply::Error(_)), "{line}");
        }
    }
    for s in sources {
        c.call(&s.load);
    }
}

/// SORT turns a listpack sorted set into a tree, so each line gets its source anew
fn reload(c: &mut Conn, s: &SortSource) {
    c.call(&["DEL", s.key, "d"]);
    c.call(&s.load);
    assert_eq!(
        c.call(&["OBJECT", "ENCODING", s.key]).text(),
        s.encoding,
        "{}",
        s.key
    );
}

/// the hash tables of the two processes list the same members in another order
fn assert_hash_orders_differ(a: &mut Conn, b: &mut Conn) {
    for line in ["SMEMBERS sh", "ZSCAN zb 0 COUNT 100000"] {
        assert_ne!(a.call(&argv(line)), b.call(&argv(line)), "{line}");
    }
}

/// with a BY that has no pattern STORE keeps the order of a list, the index order of a
/// sorted set and the byte order of a set, on every backend and in every encoding
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn sort_store_without_a_pattern_keeps_a_defined_order() {
    if !enabled() {
        return;
    }
    let (va, vb) = (Valkey::start(), Valkey::start());
    let (mut a, mut b) = (va.conn(), vb.conn());
    let sources = sort_sources();
    for c in [&mut a, &mut b] {
        load_sort_objects(c, &sources);
    }
    assert_hash_orders_differ(&mut a, &mut b);

    let by = [
        "BY nosort",
        "BY w_* BY nosort",
        "BY nosort BY t_* ALPHA",
        "BY w_\0*",
    ];
    let limits = [
        None,
        Some((0, 5)),
        Some((3, -1)),
        Some((-2, 4)),
        Some((10, 0)),
        Some((5000, 5)),
    ];
    let gets: [&[&str]; 3] = [&[], &["#", "o_*"], &["h_*->f"]];
    let mut cases = Vec::new();
    for s in &sources {
        for desc in [false, true] {
            for limit in limits {
                for get in gets {
                    let mut line = format!("SORT {} {}", s.key, by[cases.len() / 2 % by.len()]);
                    let mut order = s.order.clone();
                    if desc {
                        line += " DESC";
                        order.reverse();
                    }
                    if let Some((offset, count)) = limit {
                        line += &format!(" LIMIT {offset} {count}");
                        let rest = order.into_iter().skip(offset.max(0) as usize);
                        order = match usize::try_from(count) {
                            Ok(count) => rest.take(count).collect(),
                            Err(_) => rest.collect(),
                        };
                    }
                    let mut want = Vec::new();
                    for m in &order {
                        if get.is_empty() {
                            want.push(m.clone());
                        }
                        for g in get {
                            want.push(match *g {
                                "#" => m.clone(),
                                _ if !has_weight(m) => String::new(),
                                "o_*" => format!("object{m}"),
                                _ => format!("field{m}"),
                            });
                        }
                    }
                    for g in get {
                        line += &format!(" GET {g}");
                    }
                    for dest in ["d", s.key] {
                        cases.push((s, format!("{line} STORE {dest}"), dest, want.clone()));
                    }
                }
            }
        }
    }
    let run = |c: &mut Conn| {
        for (s, line, dest, want) in &cases {
            reload(c, s);
            let n = normalize(&argv(line), 1_000, 1, 3).unwrap_or_else(|e| panic!("{line}: {e}"));
            assert_eq!(apply(c, &n, 3), [Reply::Int(want.len() as i64)], "{line}");
            let stored = c.call(&["LRANGE", dest, "0", "-1"]);
            let stored: Vec<String> = stored.items().iter().map(Reply::text).collect();
            assert_eq!(&stored, want, "{line}");
        }
    };
    run(&mut a);
    sleep(Duration::from_millis(125));
    run(&mut b);
    assert_eq!(digest(&mut a), digest(&mut b));
}

/// over generated SORT .. STORE lines with many equal and missing weights, the lists that
/// two backends store are equal for every line the gate admits; those it refuses do differ
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn generated_sort_store_lines_agree_on_both_backends() {
    if !enabled() {
        return;
    }
    const OPTIONS: [&str; 16] = [
        "BY w_*",
        "BY w_*",
        "BY h_*->w",
        "BY t_*",
        "BY missing_*",
        "BY nosort",
        "ALPHA",
        "ALPHA",
        "ALPHA",
        "DESC",
        "DESC",
        "ASC",
        "GET #",
        "GET o_*",
        "GET h_*->f",
        "LIMIT",
    ];
    let (va, vb) = (Valkey::start(), Valkey::start());
    let (mut a, mut b) = (va.conn(), vb.conn());
    let sources = sort_sources();
    for c in [&mut a, &mut b] {
        load_sort_objects(c, &sources);
    }
    assert_hash_orders_differ(&mut a, &mut b);

    let mut state = 20_261_211_u64;
    let mut below = |n: usize| {
        state = state * 48_271 % 2_147_483_647;
        state as usize % n
    };
    let mut lines = Vec::new();
    for _ in 0..3000 {
        let s = &sources[below(sources.len())];
        let mut options: Vec<String> = (0..1 + below(6))
            .map(|_| match OPTIONS[below(OPTIONS.len())] {
                "LIMIT" => format!("LIMIT {} {}", below(60) as i64 - 5, below(40) as i64 - 3),
                option => option.into(),
            })
            .collect();
        let alpha = options.iter().any(|o| o == "ALPHA");
        let by = |star| move |o: &String| o.starts_with("BY ") && o.contains('*') == star;
        let weights = options.iter().any(by(true)) && !options.iter().any(by(false));
        let dest = ["d", "d", s.key][below(3)];
        options.insert(below(options.len() + 1), format!("STORE {dest}"));
        let line = format!("SORT {} {}", s.key, options.join(" "));
        let refused = matches!(route(&argv(&line)), Route::Reject(_));
        assert_eq!(refused, alpha && weights, "{line}");
        lines.push((s, line, dest, refused, weights));
    }
    let run = |c: &mut Conn| -> Vec<(Vec<Reply>, Reply)> {
        let mut out = Vec::new();
        let multi = argv("MULTI");
        let select = argv("SELECT 3");
        let exec = argv("EXEC");
        for (s, line, dest, refused, _) in &lines {
            let del = argv(&format!("DEL {} d", s.key));
            let encoding = argv(&format!("OBJECT ENCODING {}", s.key));
            let sort = argv(line);
            let range = argv(&format!("LRANGE {dest} 0 -1"));
            let normalized = (!refused).then(|| normalize(&sort, 1_000, 1, 3).expect(line));
            let mut commands: Vec<&[Bytes]> = vec![&del, &s.load, &encoding];
            if let Some(n) = &normalized {
                commands.extend([multi.as_slice(), &select]);
                commands.extend(n.cmds.iter().map(Vec::as_slice));
                commands.push(&exec);
            } else {
                commands.push(&sort);
            }
            commands.push(&range);
            // write one case at a time so the next load waits for the list reply
            c.write_commands(&commands).expect("connection closed");
            let mut reply = || c.read().expect("connection closed");
            reply(); // DEL
            reply(); // load
            assert_eq!(reply().text(), s.encoding, "{}", s.key);
            let result = if let Some(n) = &normalized {
                assert_eq!(reply(), Reply::Status("OK".into()));
                for cmd in std::iter::once(&select).chain(&n.cmds) {
                    assert_eq!(
                        reply(),
                        Reply::Status("QUEUED".into()),
                        "queue-time error for {cmd:?}"
                    );
                }
                reply().items()[1..].to_vec()
            } else {
                vec![reply()]
            };
            out.push((result, reply()));
        }
        out
    };
    let ra = run(&mut a);
    sleep(Duration::from_millis(125));
    let rb = run(&mut b);
    let (mut by_weight, mut unequal) = (0, 0);
    for ((_, line, _, refused, weights), (ra, rb)) in lines.iter().zip(ra.iter().zip(&rb)) {
        if *refused {
            unequal += usize::from(ra != rb);
        } else {
            assert_eq!(ra, rb, "{line}");
            by_weight += usize::from(*weights && matches!(ra.0[0], Reply::Int(n) if n > 1));
        }
    }
    eprintln!(
        "{} lines, {by_weight} stored by weight, {unequal} refused ones differ",
        lines.len()
    );
    assert!(by_weight > 300, "numeric weights with ties: {by_weight}");
    assert!(unequal > 100, "the refused form differs: {unequal}");
}

fn xadd_id(c: &mut Conn, stream: &str, last: &str, star: &str, ts: u64) -> Reply {
    c.call(&argv(&format!("XADD {stream} {last} f v")));
    let a = argv(&format!("XADD {stream} * {star}"));
    apply(c, &normalize(&a, ts, 0, 0).unwrap(), 0)[0].clone()
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn xadd_ids_beyond_2_pow_53_match_native() {
    if !enabled() {
        return;
    }
    let (va, vb) = (Valkey::start(), Valkey::start());
    let (mut native, mut helper) = (va.conn(), vb.conn());
    const SEQ_MAX: &str = "18446744073709551615";
    // (last id of the stream, expected id of the next automatic one)
    let cases = [
        ("9007199254740993-0", "9007199254740993-1"),
        ("9007199254740993-7", "9007199254740993-8"),
        (
            "9007199254740993-18446744073709551615",
            "9007199254740994-0",
        ),
        (
            "18446744073709551614-18446744073709551615",
            "18446744073709551615-0",
        ),
        ("18446744073709551615-5", "18446744073709551615-6"),
        (
            "9999999999999999999-18446744073709551615",
            "10000000000000000000-0",
        ),
    ];
    for (i, (last, want)) in cases.iter().enumerate() {
        let key = format!("st{i}");
        native.call(&argv(&format!("XADD {key} {last} f v")));
        let n = native.call(&argv(&format!("XADD {key} * f v")));
        let h = xadd_id(&mut helper, &key, last, "f v", 1_700_000_000_000);
        let want = Reply::Bulk(Some(want.as_bytes().to_vec()));
        assert_eq!(n, want, "native after {last}");
        assert_eq!(h, want, "helper after {last}");
    }
    // a full last id: native and helper fail with the same text
    let last = format!("18446744073709551615-{SEQ_MAX}");
    native.call(&argv(&format!("XADD full {last} f v")));
    let n = native.call(&argv("XADD full * f v"));
    let h = xadd_id(&mut helper, "full", &last, "f v", 1_700_000_000_000);
    assert!(
        matches!(&n, Reply::Error(e) if e.contains("exhausted")),
        "{n:?}"
    );
    assert_eq!(n, h);

    // an entry time beyond 2^53 (no native counterpart: the server clock is far below)
    let h = xadd_id(
        &mut helper,
        "ts1",
        "9007199254740993-7",
        "f v",
        9_007_199_254_740_995,
    );
    assert_eq!(h, Reply::Bulk(Some(b"9007199254740995-0".to_vec())));
    let h = xadd_id(
        &mut helper,
        "ts2",
        "9007199254740993-7",
        "f v",
        9_007_199_254_740_993,
    );
    assert_eq!(h, Reply::Bulk(Some(b"9007199254740993-8".to_vec())));
    let h = xadd_id(
        &mut helper,
        "ts3",
        "9007199254740995-7",
        "f v",
        9_007_199_254_740_993,
    );
    assert_eq!(h, Reply::Bulk(Some(b"9007199254740995-8".to_vec())));
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn xadd_argument_limit_is_the_lua_unpack_limit() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let xadd = |pairs: usize| {
        let mut a = argv("XADD big *");
        for i in 0..pairs {
            a.push(Bytes::from(format!("f{i}")));
            a.push(Bytes::from_static(b"v"));
        }
        a
    };
    // 3999 pairs plus the id are 7999 arguments after the key: accepted and applied
    let n = normalize(&xadd(3999), 1_700_000_000_000, 0, 0).expect("at the limit");
    let r = apply(&mut c, &n, 0);
    assert_eq!(r[0], Reply::Bulk(Some(b"1700000000000-0".to_vec())));
    assert_eq!(c.call(&["XLEN", "big"]), Reply::Int(1));
    // one argument more is rejected by normalize, and the backend would fail the helper
    normalize(&xadd(4000), 1_700_000_000_000, 0, 0).expect_err("over the limit");
    let mut over = n.cmds[0].clone();
    over.push(Bytes::from_static(b"fx"));
    over.push(Bytes::from_static(b"v"));
    let Reply::Error(e) = c.call(&over) else {
        panic!("the helper passed more arguments than the limit")
    };
    assert!(e.contains("too many results to unpack"), "{e}");
}

/// RESTORE checks its options, then BUSYKEY, then the TTL, then the payload (valkey 9.2.2): a TTL
/// that needs no deadline (negative or not an integer) reaches the backend verbatim, so the reply
/// is native standalone and inside MULTI
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn restore_errors_keep_native_precedence() {
    if !enabled() {
        return;
    }
    let (va, vb) = (Valkey::start(), Valkey::start());
    let (mut native, mut ours) = (va.conn(), vb.conn());
    let mut payload = Vec::new();
    for c in [&mut native, &mut ours] {
        assert_eq!(
            c.call(&["CLIENT", "IMPORT-SOURCE", "ON"]),
            Reply::Status("OK".into())
        );
        c.call(&argv("SET k v"));
        c.call(&argv("SET src v"));
        let Reply::Bulk(Some(p)) = c.call(&argv("DUMP src")) else {
            panic!("DUMP")
        };
        payload = p;
    }
    let restore = |key_ttl: &str, extra: &str| {
        let mut a = argv(&format!("RESTORE {key_ttl}"));
        a.push(Bytes::from(payload.clone()));
        a.extend(extra.split_whitespace().map(|s| Bytes::from(s.to_string())));
        a
    };
    let busy = Reply::Error("BUSYKEY Target key name already exists.".into());
    for (key_ttl, extra) in [
        ("k -1", ""),
        ("k abc", ""),
        ("k -1", "BADOPT"),
        ("k -1", "REPLACE"),
        ("nk -1", ""),
        ("nk abc", ""),
    ] {
        let a = restore(key_ttl, extra);
        let want = native.call(&a);
        assert!(
            matches!(want, Reply::Error(_)),
            "{key_ttl} {extra}: {want:?}"
        );
        let got = match normalize(&a, 1_700_000_000_000, 0, 0) {
            Ok(n) => apply(&mut ours, &n, 0),
            Err(e) => vec![Reply::Error(e.0)],
        };
        assert_eq!(got, [want], "{key_ttl} {extra}");
    }
    assert_eq!(native.call(&restore("k -1", "")), busy);

    // MULTI; SET m v; RESTORE m -1 payload; EXEC
    let txn = [argv("SET m v"), restore("m -1", "")];
    assert_eq!(native.call(&["MULTI"]), Reply::Status("OK".into()));
    for a in &txn {
        assert_eq!(native.call(a), Reply::Status("QUEUED".into()));
    }
    let want = native.call(&["EXEC"]);
    assert_eq!(
        want,
        Reply::Array(Some(vec![Reply::Status("OK".into()), busy]))
    );
    assert_eq!(ours.call(&["MULTI"]), Reply::Status("OK".into()));
    for a in &txn {
        for cmd in normalize(a, 1_700_000_000_000, 0, 0).expect("queued").cmds {
            assert_eq!(ours.call(&cmd), Reply::Status("QUEUED".into()));
        }
    }
    assert_eq!(ours.call(&["EXEC"]), want);
    assert_eq!(digest(&mut native), digest(&mut ours));
}

/// B2: the origin checks a blocking command as valkey does (the same error, in valkey's parse
/// order), and the form it queues, timeout 0, answers valkey's empty replies without blocking
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn blocking_commands_match_valkey() {
    if !enabled() {
        return;
    }
    let v = Valkey::start();
    let mut c = v.conn();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let listed = [
        "BLPOP k 0",
        "BLPOP k -1",
        "BLPOP k x",
        "BLPOP k 0x10",
        "BLPOP k 1e-5000",
        "BLPOP k 1e-400",
        "BLPOP k 1e400",
        "BLPOP k 1e5000",
        "BLPOP k nan",
        "BLPOP k inf",
        "BLPOP k -inf",
        "BLPOP k -0.0001",
        "BLPOP k +1",
        "BLPOP k 9223372036854775807",
        "BLPOP k 9223372036854775",
        "BRPOP a b 0.5",
        "BZPOPMIN a b x",
        "BZPOPMAX a 1",
        "BRPOPLPUSH a b -1",
        "BLMOVE a b BAD LEFT -1",
        "BLMOVE a b left right -1",
        "BLMOVE a b left right 1",
        "BLMPOP -1 0 k LEFT",
        "BLMPOP 1 x k LEFT",
        "BLMPOP -1 1 k BAD",
        "BLMPOP -1 1 k LEFT COUNT 0",
        "BLMPOP -1 1 k LEFT EXTRA",
        "BLMPOP 1 5 k LEFT",
        "BLMPOP -1 1 k LEFT",
        "BLMPOP x 1 k LEFT",
        "BLMPOP 0.1 2 a b RIGHT COUNT 2",
        "BZMPOP -1 1 k BAD",
        "BZMPOP -1 1 k MIN",
        "BZMPOP 1 1 k max count 5",
        "WAIT x -1",
        "WAIT 0 x",
        "WAIT 0 -1",
        "WAIT 5 0.5",
        "WAIT 1 100",
        "XREAD BLOCK x STREAMS s 0",
        "XREAD COUNT x BLOCK -1 STREAMS s 0",
        "XREAD BLOCK -1 COUNT x STREAMS s 0",
        "XREAD BLOCK 10 BLOCK -1 STREAMS s 0",
        "XREAD COUNT 2 BLOCK 10 STREAMS s $",
        // the range of WAIT numreplicas, checked before the timeout
        "WAIT -1 0",
        "WAIT 2147483648 0",
        "WAIT 2147483648 x",
        "WAIT 2147483647 x",
        "WAIT -1 x",
        "WAIT 9223372036854775808 0",
        // XREAD's option loop up to STREAMS
        "XREAD BLOCK 10 STREAMS s",
        "XREAD BLOCK 10 COUNT -5 STREAMS s",
        "XREAD BLOCK 10 COUNT 1",
        "XREAD COUNT 1 BLOCK 10",
        "XREAD BLOCK 10 NOACK STREAMS s 0",
        "XREAD BLOCK 10 GROUP g c STREAMS s 0",
        "XREAD BLOCK 10 STREAMS",
        "XREAD BLOCK 10 FOO STREAMS s 0",
        "XREAD BLOCK 10 BLOCK",
        // the precision and the limits of the image's long double (x87 on amd64)
        "BLPOP k 0.100000000000000001",
        "BLPOP k -0.000999999999999999999",
        "BLPOP k -0.00099999999999999999999",
        "BLPOP k -0.0010000000000000000001",
        "BLPOP k 1e4932",
        "BLPOP k 1.2e4932",
        "BLPOP k 1e4933",
        "BLPOP k 1.189731495357231765054e4932",
        "BLPOP k 1.189731495357231765053e4932",
        "BLPOP k 1e-4940",
        "BLPOP k 1e-4950",
        "BLPOP k 1.9e-4951",
        "BLPOP k 1.8e-4951",
        "BLPOP k 1.822599765941237301264e-4951",
        "BLPOP k 1.822599765941237301265e-4951",
        "BLPOP k 1e-4952",
        "BLPOP k -1e-4950",
        "BLPOP k -1e-4952",
        "BLPOP k 0x1p-16445",
        "BLPOP k 0x1p-16446",
        "BLPOP k 0x1.8p-16446",
        "BLPOP k 0x1p16383",
        "BLPOP k 0x1p16384",
        "BLPOP k 0x1.ffffffffffffffffp16383",
        "BLPOP k 0x1.fffffffffffffffep16383",
        "BLPOP k 0e99999999999",
        "BLPOP k 1e",
        "BLPOP k .5",
        "BLPOP k 5.",
        "BLPOP k infinity",
        "BLPOP k 0x",
        "BLPOP k 0x.8",
        "BLPOP k 1_0",
    ];
    // which negative fractions the image's long double rounds to a ceiling of 0
    let sweep = (1..1000).flat_map(|i| {
        [
            format!("BLPOP k -0.{i:03}"),
            format!("BLPOP k -0.000{i:03}999999999999999"),
            format!("BLPOP k -{}e-4", f64::from(i) / 100.0),
        ]
    });
    let cases: Vec<String> = listed.iter().map(|s| s.to_string()).chain(sweep).collect();
    assert_eq!(c.call(&["MULTI"]), Reply::Status("OK".into()));
    for s in &cases {
        assert_eq!(c.call(&argv(s)), Reply::Status("QUEUED".into()), "{s}");
    }
    let exec = c.call(&["EXEC"]);
    assert_eq!(exec.items().len(), cases.len());
    for (s, native) in cases.iter().zip(exec.items()) {
        let ours = blocking(&argv(s), now)
            .unwrap_or_else(|| panic!("{s} is not blocking"))
            .error
            .map(|e| e.0);
        match native {
            Reply::Error(e) => assert_eq!(ours.as_deref(), Some(e.as_str()), "{s}"),
            other => assert_eq!(ours, None, "{s}: valkey answered {other:?}"),
        }
    }

    // the queued forms, on empty keys
    let empty = [
        ("BLPOP a b 5", Reply::Array(None)),
        ("BZPOPMIN z 5", Reply::Array(None)),
        ("BLMPOP 5 1 a LEFT", Reply::Array(None)),
        ("BZMPOP 5 1 z MIN", Reply::Array(None)),
        ("BLMOVE a b LEFT RIGHT 5", Reply::Bulk(None)),
        ("BRPOPLPUSH a b 5", Reply::Bulk(None)),
        ("XREAD BLOCK 5000 STREAMS s $", Reply::Array(None)),
        ("WAIT 1 100", Reply::Int(0)),
    ];
    assert_eq!(c.call(&["MULTI"]), Reply::Status("OK".into()));
    for (s, _) in &empty {
        let n = normalize(&argv(s), now, 1, 0).unwrap_or_else(|e| panic!("{s}: {e}"));
        assert_eq!(n.cmds.len(), 1);
        assert_eq!(c.call(&n.cmds[0]), Reply::Status("QUEUED".into()), "{s}");
    }
    let exec = c.call(&["EXEC"]);
    for ((s, want), got) in empty.iter().zip(exec.items()) {
        assert_eq!(got, want, "{s}");
    }

    // what the proxy reads for XREAD BLOCK: XINFO STREAM gives the last generated id, `+` the
    // last entry, nothing for a missing or emptied stream
    assert_eq!(
        c.call(&argv("XINFO STREAM missing")),
        Reply::Error("ERR no such key".into())
    );
    c.call(&argv("XADD s 5-1 f v"));
    c.call(&argv("XADD s 6-1 f w"));
    let info = c.call(&argv("XINFO STREAM s"));
    let fields = info.items();
    let at = fields
        .iter()
        .position(|f| matches!(f, Reply::Bulk(Some(b)) if b == b"last-generated-id"))
        .expect("last-generated-id");
    assert_eq!(fields[at + 1], Reply::Bulk(Some(b"6-1".to_vec())));
    let last = c.call(&argv("XREAD STREAMS s +"));
    assert_eq!(
        last.items()[0].items()[1].items()[0].items()[0].text(),
        "6-1"
    );
    assert_eq!(c.call(&argv("XREAD STREAMS missing +")), Reply::Array(None));
    c.call(&argv("XDEL s 5-1 6-1"));
    assert_eq!(c.call(&argv("XREAD STREAMS s +")), Reply::Array(None));
    assert_eq!(c.call(&argv("XREAD STREAMS s 6-1")), Reply::Array(None));
}

/// probe B2: what a subscribed RESP2 connection refuses, with valkey's texts, and the reply forms
/// the proxy relies on (decisions B4)
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn subscribed_resp2_context_matches_valkey() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let bulk = |s: &str| Reply::Bulk(Some(s.as_bytes().to_vec()));
    // not subscribed: PING with an argument is a bulk string
    assert_eq!(c.call(&["PING", "t"]), bulk("t"));
    // UNSUBSCRIBE without subscriptions: a null channel and a count of 0
    assert_eq!(
        c.call(&["UNSUBSCRIBE"]),
        Reply::Array(Some(vec![
            bulk("unsubscribe"),
            Reply::Bulk(None),
            Reply::Int(0)
        ]))
    );
    // SUBSCRIBE inside MULTI is queued by valkey; the proxy refuses it (a deviation)
    assert_eq!(c.call(&["MULTI"]), Reply::Status("OK".into()));
    assert_eq!(c.call(&["SUBSCRIBE", "q"]), Reply::Status("QUEUED".into()));
    assert_eq!(c.call(&["DISCARD"]), Reply::Status("OK".into()));
    let confirm = |kind: &str, ch: &str, n: i64| {
        Reply::Array(Some(vec![bulk(kind), bulk(ch), Reply::Int(n)]))
    };
    assert_eq!(c.call(&["SUBSCRIBE", "a"]), confirm("subscribe", "a", 1));
    assert_eq!(
        c.call(&["PSUBSCRIBE", "p*"]),
        confirm("psubscribe", "p*", 2)
    );
    // shard channels count separately
    assert_eq!(c.call(&["SSUBSCRIBE", "s"]), confirm("ssubscribe", "s", 1));
    // subscribed: PING answers an array, the barrier form of the proxy
    assert_eq!(
        c.call(&["PING", "t"]),
        Reply::Array(Some(vec![bulk("pong"), bulk("t")]))
    );
    assert_eq!(
        c.call(&["PING"]),
        Reply::Array(Some(vec![bulk("pong"), bulk("")]))
    );
    let mut compared = 0;
    for s in [
        "GET k",
        "get",
        "SET k v",
        "nosuch x",
        "client id",
        "CLIENT bogus",
        "config set a b",
        "config get maxmemory",
        "MULTI",
        "EXEC",
        "HELLO 3",
        "HELLO 2",
        "SELECT 1",
        "SELECT 16",
        "PUBLISH c m",
        "PUBSUB CHANNELS",
        "WATCH k",
        "ECHO x",
        // containers, also those the route table keeps whole
        "ACL WHOAMI",
        "ACL bogus",
        "ACL GETUSER",
        "CLUSTER INFO",
        "cluster bogus",
        "CLUSTER KEYSLOT",
        "COMMAND",
        "COMMAND COUNT",
        "COMMAND BOGUS",
        "COMMAND GETKEYS",
        "FUNCTION LIST",
        "FUNCTION",
        "FUNCTION DELETE",
        "MODULE LIST",
        "MODULE BOGUS x",
        "SCRIPT EXISTS x",
        "script load",
        "SCRIPT BOGUS",
        "XGROUP CREATE s g 0",
        "XGROUP CREATE s",
        "XGROUP BOGUS",
        "XINFO STREAM s",
        // the blocking commands (B2), also with an argument error
        "BLPOP k 0",
        "BLPOP k x",
        "BLMOVE a b UP LEFT 0",
        "XREAD BLOCK 0 STREAMS s $",
        "WAIT 1 0",
    ] {
        let a = argv(s);
        let Reply::Error(native) = c.call(&a) else {
            panic!("valkey ran {s} in the subscribed context")
        };
        match route_subscribed(&a) {
            Route::Reject(r) => assert_eq!(r.message, native, "{s}"),
            other => panic!("{s}: routed {other:?}, valkey says {native}"),
        }
        compared += 1;
    }
    assert_eq!(compared, 45);
    assert_eq!(c.call(&["SUNSUBSCRIBE"]), confirm("sunsubscribe", "s", 0));
    assert_eq!(c.call(&["PUNSUBSCRIBE"]), confirm("punsubscribe", "p*", 1));
    assert_eq!(
        c.call(&["UNSUBSCRIBE", "a"]),
        confirm("unsubscribe", "a", 0)
    );
    // out of the subscribed state: commands run again and PING is a simple reply
    assert_eq!(c.call(&["PING"]), Reply::Status("PONG".into()));
    assert_eq!(c.call(&["GET", "k"]), Reply::Bulk(None));
    // RESET leaves the subscribed state too
    c.call(&["SUBSCRIBE", "a"]);
    assert_eq!(c.call(&["RESET"]), Reply::Status("RESET".into()));
    assert_eq!(c.call(&["GET", "k"]), Reply::Bulk(None));
}

/// the authentication and permission texts the proxy sends are valkey's, and the origin's
/// password rewrite gives the user that the plaintext rules give (decisions B6, probes C4, D1-D4)
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn acl_texts_and_password_rewrite_match_valkey() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut admin = vk.conn();
    let ok = Reply::Status("OK".into());
    let rules = [
        "on", ">pw one", "<nothing", "~k*", "&ch*", "+get", "+set", "+ping", "+publish",
    ];

    // a default user without a password: one-argument AUTH is refused before any check
    assert_eq!(
        vk.conn().call(&["AUTH", "x"]),
        Reply::Error(acl::AUTH_WITHOUT_PASSWORD.into())
    );

    // the normalised entry, as the applier runs it: inside MULTI on the flagged connection
    let mut flagged = vk.conn();
    assert_eq!(flagged.call(&["CLIENT", "IMPORT-SOURCE", "ON"]), ok);
    let mut client = vec!["ACL", "SETUSER", "alice"];
    client.extend(rules);
    let n = normalize(
        &client
            .iter()
            .map(|a| Bytes::from(a.to_string()))
            .collect::<Vec<_>>(),
        1,
        1,
        0,
    )
    .expect("setuser normalises");
    assert_eq!(flagged.call(&["MULTI"]), ok);
    for cmd in &n.cmds {
        assert_eq!(flagged.call(cmd), Reply::Status("QUEUED".into()));
    }
    let Reply::Array(Some(exec)) = flagged.call(&["EXEC"]) else {
        panic!("EXEC")
    };
    // the removal of an unknown password fails the whole call, which changes nothing (probe D7)
    assert!(
        matches!(&exec[0], Reply::Error(e) if e.starts_with("ERR Error in ACL SETUSER modifier '!"))
    );
    assert_eq!(exec[1..], [ok.clone(), Reply::Int(1), ok.clone()]);
    assert_eq!(
        admin.call(&["ACL", "GETUSER", "vr:alice"]),
        Reply::Bulk(None)
    );
    // without the failing rule: the same user as the plaintext rules give
    let mut client: Vec<&str> = client.into_iter().filter(|r| *r != "<nothing").collect();
    let n = normalize(
        &client
            .iter()
            .map(|a| Bytes::from(a.to_string()))
            .collect::<Vec<_>>(),
        1,
        1,
        0,
    )
    .expect("setuser normalises");
    assert_eq!(flagged.call(&["MULTI"]), ok);
    for cmd in &n.cmds {
        assert_eq!(flagged.call(cmd), Reply::Status("QUEUED".into()));
    }
    assert!(matches!(flagged.call(&["EXEC"]), Reply::Array(Some(r)) if r[0] == ok));
    client[2] = "vr:native";
    assert_eq!(admin.call(&client), ok);
    let alice = admin.call(&["ACL", "GETUSER", "vr:alice"]);
    assert_eq!(alice, admin.call(&["ACL", "GETUSER", "vr:native"]));
    let list = admin.call(&["ACL", "LIST"]);
    let lines: Vec<String> = list.items().iter().map(Reply::text).collect();
    assert!(lines.iter().any(|l| l.starts_with("user vr:alice ")));
    assert_eq!(
        lines
            .iter()
            .find(|l| l.starts_with("user vr:alice "))
            .unwrap()["user vr:alice ".len()..],
        lines
            .iter()
            .find(|l| l.starts_with("user vr:native "))
            .unwrap()["user vr:native ".len()..]
    );
    let log = admin.call(&["LRANGE", "__vr:acl:log", "0", "-1"]);
    assert_eq!(
        log,
        Reply::Array(Some(Vec::new())),
        "the log lives in db 16"
    );
    admin.call(&["SELECT", "16"]);
    assert_eq!(admin.call(&["LLEN", "__vr:acl:log"]), Reply::Int(2));
    admin.call(&["SELECT", "0"]);

    // AUTH and HELLO AUTH outcomes
    let mut conn = vk.conn();
    assert_eq!(
        conn.call(&["AUTH", "vr:alice", "wrong"]),
        Reply::Error(acl::WRONGPASS.into())
    );
    assert_eq!(conn.call(&["AUTH", "vr:alice", "pw one"]), ok);
    assert!(matches!(
        conn.call(&["HELLO", "2", "AUTH", "vr:alice", "pw one"]),
        Reply::Array(Some(_))
    ));

    // DRYRUN's verdict, mapped by the proxy, is the NOPERM reply valkey gives the user itself
    for cmd in [
        "get x1",
        "del k1",
        "publish zz m",
        "config get maxmemory",
        "set k1 v",
        "ping",
        "mget k1 x1",
    ] {
        let a = argv(cmd);
        let mut dry = argv("ACL DRYRUN vr:alice");
        dry.extend(a.iter().cloned());
        let native = conn.call(&a);
        match admin.call(&dry) {
            Reply::Status(s) if s == "OK" => {
                assert!(
                    !matches!(native, Reply::Error(ref e) if e.starts_with("NOPERM")),
                    "{cmd}"
                )
            }
            Reply::Bulk(Some(text)) => {
                let denial = acl::dryrun_denial(&text).unwrap_or_else(|| panic!("{cmd}"));
                assert_eq!(
                    native,
                    Reply::Error(acl::noperm(b"vr:alice", &denial)),
                    "{cmd}"
                );
            }
            other => panic!("{cmd}: DRYRUN replied {other:?}"),
        }
    }

    // with a password on the default user: what an unauthenticated connection gets (probe C4)
    let closed = start_private(&["--enable-debug-command", "yes"]);
    let mut admin = connect(closed.addr());
    assert_eq!(admin.call(&["CONFIG", "SET", "requirepass", "adminpw"]), ok);
    let mut anon = connect(closed.addr());
    for cmd in ["PING", "GET k", "NOSUCH a", "GET", "SELECT 1"] {
        assert_eq!(
            anon.call(&argv(cmd)),
            Reply::Error(acl::NOAUTH.into()),
            "{cmd}"
        );
    }
    assert_eq!(
        anon.call(&["EXEC"]),
        Reply::Error(format!(
            "EXECABORT Transaction discarded because of: {}",
            acl::NOAUTH
        ))
    );
    for cmd in ["HELLO", "HELLO 3"] {
        assert_eq!(
            anon.call(&argv(cmd)),
            Reply::Error(acl::NOAUTH_HELLO.into()),
            "{cmd}"
        );
    }
    assert_eq!(
        anon.call(&["HELLO", "2", "AUTH", "default", "wrong"]),
        Reply::Error(acl::WRONGPASS.into())
    );
    assert_eq!(anon.call(&["RESET"]), Reply::Status("RESET".into()));
}

/// against valkey: queued commands judged again at EXEC element by element, AUTH and
/// HELLO AUTH queued and switching the user for later elements, SORT patterns refused to a
/// user without read access to every key, password rules inside a single argument
/// refused, and roles as plain ACL writes
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn vote4_texts_match_valkey() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut admin = vk.conn();
    let ok = Reply::Status("OK".into());
    let queued = Reply::Status("QUEUED".into());
    let setuser = |admin: &mut Conn, rules: &str| {
        assert_eq!(
            admin.call(&argv(&format!("ACL SETUSER {rules}"))),
            ok,
            "{rules}"
        );
    };

    // the reason for each kind of rule that changed between MULTI and EXEC
    setuser(&mut admin, "q2 on >fixture-q2 +@all ~* &*");
    for (change, cmd, reason) in [
        ("resetkeys ~x*", "get a1", acl::DenialReason::Key),
        ("-get", "get x1", acl::DenialReason::Command),
        (
            "resetchannels &other",
            "publish ch m",
            acl::DenialReason::Channel,
        ),
    ] {
        setuser(&mut admin, "q2 reset on >fixture-q2 +@all ~* &*");
        let mut c = vk.conn();
        assert_eq!(c.call(&["AUTH", "q2", "fixture-q2"]), ok);
        assert_eq!(c.call(&["MULTI"]), ok);
        assert_eq!(c.call(&argv(cmd)), queued);
        assert_eq!(c.call(&["SET", "x2", "v"]), queued);
        setuser(&mut admin, &format!("q2 {change}"));
        assert_eq!(
            c.call(&["EXEC"]),
            Reply::Array(Some(vec![
                Reply::Error(acl::exec_noperm(reason)),
                ok.clone()
            ])),
            "{change}"
        );
    }

    // AUTH in MULTI is queued; its success switches the user for the elements after it, a
    // wrong password is an element of its own and logged in the multi context
    setuser(&mut admin, "q3r on >fixture-q3r +get +acl ~a*");
    let mut c = vk.conn();
    assert_eq!(c.call(&["MULTI"]), ok);
    for cmd in [
        "get x1",
        "auth q3r fixture-q3r",
        "acl whoami",
        "get x1",
        "auth q3r wrong",
        "hello 2 auth q3r fixture-q3r",
    ] {
        assert_eq!(c.call(&argv(cmd)), queued, "{cmd}");
    }
    let exec = c.call(&["EXEC"]);
    let exec = exec.items();
    assert_eq!(exec.len(), 6);
    assert_eq!(exec[0], Reply::Bulk(None));
    assert_eq!(exec[1], ok);
    assert_eq!(exec[2], Reply::Bulk(Some(b"q3r".to_vec())));
    assert_eq!(
        exec[3],
        Reply::Error(acl::exec_noperm(acl::DenialReason::Key))
    );
    assert_eq!(exec[4], Reply::Error(acl::WRONGPASS.into()));
    assert!(matches!(&exec[5], Reply::Array(Some(_))), "HELLO's reply");
    let log = admin.call(&["ACL", "LOG", "2"]);
    let field = |entry: &Reply, name: &str| {
        let items = entry.items();
        let at = items
            .iter()
            .position(|i| matches!(i, Reply::Bulk(Some(b)) if b == name.as_bytes()))
            .unwrap();
        items[at + 1].text()
    };
    let auth = &log.items()[0];
    assert_eq!(
        [
            field(auth, "reason"),
            field(auth, "context"),
            field(auth, "object")
        ],
        ["auth", "multi", "auth"],
        "the command name as typed"
    );
    let key = &log.items()[1];
    assert_eq!(
        [
            field(key, "reason"),
            field(key, "context"),
            field(key, "object")
        ],
        ["key", "multi", "x1"]
    );

    // a failed HELLO .. AUTH outside MULTI: its own entry, the command name as typed
    let mut h = vk.conn();
    assert_eq!(
        h.call(&argv("hello 2 auth q3r wrong")),
        Reply::Error(acl::WRONGPASS.into())
    );
    let log = admin.call(&["ACL", "LOG", "1"]);
    let hello = &log.items()[0];
    assert_eq!(
        [
            field(hello, "reason"),
            field(hello, "context"),
            field(hello, "object")
        ],
        ["auth", "toplevel", "hello"]
    );

    // HELLO without AUTH is queued in every form, its errors are elements of the EXEC
    let mut c = vk.conn();
    assert_eq!(c.call(&["MULTI"]), ok);
    for cmd in ["hello 4", "hello 3 bogus", "hello 2 setname nm"] {
        assert_eq!(c.call(&argv(cmd)), queued, "{cmd}");
    }
    let exec = c.call(&["EXEC"]);
    let exec = exec.items();
    assert_eq!(
        exec[..2],
        [
            Reply::Error("NOPROTO unsupported protocol version".into()),
            Reply::Error("ERR Syntax error in HELLO option 'bogus'".into()),
        ]
    );
    assert!(matches!(&exec[2], Reply::Array(Some(_))), "HELLO's reply");
    assert_eq!(
        c.call(&["CLIENT", "GETNAME"]),
        Reply::Bulk(Some(b"nm".to_vec()))
    );

    // for a database rule: valkey's reason is "no permission" and every element in the now
    // forbidden db is denied; DRYRUN names the command, which the log shows as the object
    setuser(&mut admin, "q2 reset on >fixture-q2 +@all ~* &*");
    let mut c = vk.conn();
    assert_eq!(c.call(&["AUTH", "q2", "fixture-q2"]), ok);
    assert_eq!(c.call(&["MULTI"]), ok);
    assert_eq!(c.call(&["GET", "a1"]), queued);
    assert_eq!(c.call(&["SET", "x2", "v"]), queued);
    setuser(&mut admin, "q2 resetdbs db=1");
    let denied = Reply::Error(acl::exec_noperm(acl::DenialReason::Database));
    assert_eq!(
        c.call(&["EXEC"]),
        Reply::Array(Some(vec![denied.clone(), denied]))
    );
    let dryrun = admin.call(&["ACL", "DRYRUN", "q2", "GET", "a1"]);
    assert_eq!(
        acl::dryrun_denial(dryrun.text().as_bytes()),
        Some(acl::Denial {
            reason: acl::DenialReason::Database,
            object: Bytes::from_static(b"get"),
        })
    );
    let log = admin.call(&["ACL", "LOG", "1"]);
    let db = &log.items()[0];
    assert_eq!(
        [
            field(db, "reason"),
            field(db, "context"),
            field(db, "object")
        ],
        ["database", "multi", "set"]
    );

    // S1: the texts valkey gives and the option that raises them, for users without read access
    // to every key; the root of s4 has every key but no SORT
    setuser(
        &mut admin,
        "sortuser on >fixture-s1 +sort +sort_ro +get ~a* (+ping ~*)",
    );
    setuser(&mut admin, "sortuser2 on >fixture-s1 +@all %W~* %R~a*");
    setuser(
        &mut admin,
        "sortuser4 on >fixture-s1 -@all +ping ~* (+sort +sort_ro ~a*)",
    );
    for user in ["sortuser", "sortuser2", "sortuser4"] {
        let mut c = vk.conn();
        assert_eq!(c.call(&["AUTH", user, "fixture-s1"]), ok);
        for cmd in [
            "sort alist by w*",
            "sort alist get #",
            "sort alist asc limit 0 1 by k* get #",
            "sort_ro alist alpha get x",
        ] {
            let a = argv(cmd);
            assert_eq!(
                c.call(&a),
                Reply::Error(acl::sort_denial(&a).expect("refused").into()),
                "{user} {cmd}"
            );
        }
        let a = argv("sort alist by nosort");
        assert_eq!(acl::sort_denial(&a), None);
        assert_eq!(c.call(&a), Reply::Array(Some(Vec::new())), "{user}");
    }

    // roles are named as the client names them, given to users by role=, and kept while
    // assigned
    let role = normalize(&argv("ACL SETROLE reader +get ~r*"), 1, 1, 0).expect("setrole");
    assert_eq!(role.cmds[0], argv("ACL SETROLE reader +get ~r*"));
    assert_eq!(admin.call(&role.cmds[0]), ok);
    assert!(matches!(
        admin.call(&argv("ACL SETROLE reader on +get")),
        Reply::Error(e) if e.ends_with("Syntax error")
    ));
    let user = normalize(&argv("ACL SETUSER ru on nopass role=reader"), 1, 1, 0).expect("user");
    assert_eq!(admin.call(&user.cmds[0]), ok);
    assert_eq!(
        admin.call(&argv("ACL DELROLE reader")),
        Reply::Error(
            "ERR Role 'reader' is assigned to one or more users. Remove it from them first.".into()
        )
    );
    let getrole = admin.call(&argv("ACL GETROLE reader"));
    let fields: Vec<String> = getrole.items().iter().step_by(2).map(Reply::text).collect();
    assert_eq!(
        fields,
        [
            "commands",
            "keys",
            "channels",
            "databases",
            "selectors",
            "users"
        ]
    );
    let delrole = normalize(&argv("ACL DELROLE reader nosuch"), 1, 1, 0).expect("delrole");
    assert_eq!(delrole.cmds[0], argv("ACL DELROLE reader nosuch"));
    assert_eq!(admin.call(&argv("ACL SETUSER vr:ru resetroles")), ok);
    assert_eq!(admin.call(&delrole.cmds[0]), Reply::Int(1));
}

/// the categories of SORT and SORT_RO behind their BY/GET check, and LIMIT's integer error before a
/// later GET or BY
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn sort_categories_and_limits_match_valkey() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut admin = vk.conn();
    let ok = Reply::Status("OK".into());
    let categories = admin.call(&["ACL", "CAT"]);
    let mut checked = 0;
    for category in categories.items() {
        let category = category.text();
        let members: Vec<String> = admin
            .call(&["ACL", "CAT", category.as_str()])
            .items()
            .iter()
            .map(Reply::text)
            .collect();
        for (command, table) in [
            ("sort", acl::SORT_CATEGORIES),
            ("sort_ro", acl::SORT_RO_CATEGORIES),
        ] {
            assert_eq!(
                members.iter().any(|m| m == command),
                table.contains(&category.as_str()),
                "{command} in @{category}"
            );
            checked += 1;
        }
    }
    assert!(checked > 20, "{checked}");

    // LIMIT's integers come before a later BY or GET (probe 2)
    assert_eq!(
        admin.call(&argv("ACL SETUSER s3 on >fixture-s3 -@all +sort ~a*")),
        ok
    );
    let mut c = vk.conn();
    assert_eq!(c.call(&["AUTH", "s3", "fixture-s3"]), ok);
    for cmd in [
        "SORT a1 LIMIT x 1 GET b*",
        "SORT a1 LIMIT 0 +1 GET b*",
        "SORT a1 LIMIT 00 1 BY b*",
        "SORT a1 LIMIT 0 1 GET b*",
        "SORT a1 GET b* LIMIT x 1",
        "SORT a1 LIMIT -1 9223372036854775807 BY b*",
    ] {
        let native = c.call(&argv(cmd));
        match acl::sort_denial(&argv(cmd)) {
            Some(text) => assert_eq!(native, Reply::Error(text.into()), "{cmd}"),
            None => assert_eq!(
                native,
                Reply::Error("ERR value is not an integer or out of range".into()),
                "{cmd}"
            ),
        }
    }
}

/// the selectors of an ACL GETUSER or GETROLE reply, the root first
fn selector_texts(reply: &Reply) -> Vec<[String; 3]> {
    let more = reply.field("selectors").expect("selectors").items();
    std::iter::once(reply)
        .chain(more)
        .map(|s| ["commands", "keys", "databases"].map(|f| s.field(f).expect(f).text()))
        .collect()
}

/// what the gate of the node answers `user` to this SORT in `db`, where `admin` is too: the NOPERM of
/// ACL DRYRUN, then the BY and GET check over the selectors of the user and its roles, else None
fn sort_refusal(admin: &mut Conn, user: &str, db: u8, a: &[Bytes]) -> Option<String> {
    let mut dryrun = vec!["ACL".into(), "DRYRUN".into(), Bytes::from(user.to_owned())];
    dryrun.extend_from_slice(a);
    if let Reply::Bulk(Some(text)) = admin.call(&dryrun) {
        let denial = acl::dryrun_denial(&text).expect("a denial");
        return Some(acl::noperm(user.as_bytes(), &denial));
    }
    let text = acl::sort_denial(a)?;
    let facts = admin.call(&["ACL", "GETUSER", user]);
    let mut selectors = selector_texts(&facts);
    for role in facts.field("roles").expect("roles").items() {
        let role = admin.call(&["ACL", "GETROLE", role.text().as_str()]);
        selectors.extend(selector_texts(&role));
    }
    let sole = selectors.len() == 1;
    let sorts = |[commands, keys, databases]: &[String; 3]| {
        let (keys, databases) = (keys.as_bytes(), databases.as_bytes());
        acl::sorts_every_key(commands.as_bytes(), keys, databases, db, a, sole)
    };
    (!selectors.iter().any(sorts)).then(|| text.into())
}

/// one line as `user`, alone and inside MULTI, against the answer of the gate, which it returns
fn compare_sort(
    client: Option<&mut Conn>,
    admin: &mut Conn,
    user: &str,
    db: u8,
    line: &str,
) -> Option<String> {
    let ok = Reply::Status("OK".into());
    let a = argv(line);
    let refusal = sort_refusal(admin, user, db, &a);
    let c = client?;
    let what = format!("{user} in db {db}: {line:?}");
    let judge = |native: &Reply| match &refusal {
        Some(text) => assert_eq!(native, &Reply::Error(text.clone()), "{what}"),
        None => assert!(
            !matches!(native, Reply::Error(e) if e.contains("NOPERM") || e.contains("denied")),
            "{what}: {native:?}"
        ),
    };
    let [native, multi] = c.pipeline([a.as_slice(), &[Bytes::from_static(b"MULTI")]]);
    judge(&native);
    if multi == ok {
        let [queued, exec] = c.pipeline([a.as_slice(), &[Bytes::from_static(b"EXEC")]]);
        match (queued, exec) {
            (Reply::Status(_), Reply::Array(Some(elements))) => judge(&elements[0]),
            (queued, exec) => {
                judge(&queued);
                let text = exec.text();
                assert!(text.starts_with("EXECABORT"), "{what}: {text}");
            }
        }
    }
    refusal
}

/// decisions B6: who may SORT by or get through a pattern. valkey asks one selector for the db, the
/// command, the source, the destination and a read of every key; what the gate answers is compared
/// with valkey over a table, and over generated users and lines, alone and inside MULTI
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn sort_patterns_ask_one_selector_for_everything() {
    if !enabled() {
        return;
    }
    const GET: &str = "ERR GET option of SORT denied due to insufficient ACL permissions.";
    const KEY: &str = "NOPERM No permissions to access a key";
    const STORE: &str = "SORT alist GET b* STORE adest";
    const READ: &str = "SORT_RO alist GET b*";
    let vk = Valkey::start();
    let mut admin = vk.conn();
    let ok = Reply::Status("OK".into());
    let connect_as = |user: &str, db: u8| {
        let mut c = vk.conn();
        let [auth, selected] =
            c.pipeline([&["AUTH", user, "any"][..], &["SELECT", &db.to_string()]]);
        assert_eq!(auth, ok);
        // test SELECT from DB 0 once per user, database and set of permissions
        (selected == ok).then_some(c)
    };
    for line in [
        "SELECT 1",
        "RPUSH alist 1",
        "SELECT 0",
        "RPUSH alist 1",
        "SET b1 s1",
    ] {
        assert!(
            !matches!(admin.call(&argv(line)), Reply::Error(_)),
            "{line}"
        );
    }
    for role in ["every (%R~* %W~adest +sort +sort_ro)", "none ~a* +sort"] {
        let role = argv(&format!("ACL SETROLE {role}"));
        assert_eq!(admin.call(&role), ok);
    }
    let lines = [
        STORE,
        READ,
        "SORT alist",
        "SORT alist BY wb* STORE adest",
        "SORT alist BY wb*",
        "SORT alist BY nosort STORE adest",
        "SORT alist GET # STORE other",
        "SORT alist GET # STORE other STORE adest",
        "SORT alist GET # STORE adest STORE other",
        "SORT alist GET # STORE",
        "SORT alist GET # BOGUS STORE adest",
        "SORT alist GET # LIMIT x 1 STORE adest",
        "SORT alist LIMIT x 1 GET # STORE adest",
        "SORT alist BY wb* ALPHA STORE adest",
        "SORT_RO alist BY wb*",
        "SORT_RO alist GET # STORE adest",
        "SORT_RO alist",
    ];
    // the rules of a user, and the refusals of STORE and READ in db 0 and of STORE in db 1
    let table = [
        ("%R~* %W~adest +@all", None, None, None),
        ("%R~* %W~ad* +@all", None, None, None),
        ("%R~* %W~*st +@all", None, None, None),
        ("~alist %R~* ~adest +@all", None, None, None),
        // no selector writes the destination
        ("%R~* +@all", Some(KEY), None, Some(KEY)),
        // the read of everything in one selector, the destination in another
        (
            "%R~* +@all (%R~alist %W~adest +@all)",
            Some(GET),
            None,
            Some(GET),
        ),
        (
            "%R~alist %W~adest +@all (%R~* +@all)",
            Some(GET),
            None,
            Some(GET),
        ),
        ("~x* +@all (%R~* %W~adest +sort +sort_ro)", None, None, None),
        // the command in one selector, the keys in another
        (
            "~* +@all -sort -sort_ro (~alist ~adest +sort +sort_ro)",
            Some(GET),
            Some(GET),
            Some(GET),
        ),
        // the db of the selector; this one needs another for SELECT, whose error goes first
        (
            "%R~* %W~adest +@all resetdbs db=0 (+select)",
            None,
            None,
            Some("NOPERM User t9 has no permissions to run the 'sort' command"),
        ),
        (
            "%R~* %W~adest +@all resetdbs db=1 (%R~alist %W~adest +@all)",
            Some(GET),
            Some(GET),
            None,
        ),
        ("~* +@all", None, None, None),
        ("~* +@all -flushall", None, None, None),
        ("%RW~* +@all", None, None, None),
        ("%R~* %W~* +@all", None, None, None),
        ("%W~* %R~alist +@all", Some(GET), Some(GET), Some(GET)),
        // the pattern has to be * itself
        ("%R~** %W~adest +@all", Some(GET), Some(GET), Some(GET)),
        (
            "%R~* %W~adest -@all +@transaction +select +sort|alist +sort_ro|ALIST",
            None,
            None,
            None,
        ),
        (
            "%R~* %W~adest +@all -sort -sort_ro +sort|b +sort_ro|b (~a* +sort +sort_ro)",
            Some(GET),
            Some(GET),
            Some(GET),
        ),
        ("~x* +@all role=every", None, None, None),
        ("~x* +@all role=none", Some(GET), Some(KEY), Some(GET)),
    ];
    for (n, (rules, store, read, other_db)) in table.into_iter().enumerate() {
        let user = format!("t{n}");
        let set = format!("ACL SETUSER {user} on nopass {rules}");
        // a selector in parentheses is one argument
        let mut set = argv(&set);
        if let Some(at) = set.iter().position(|w| w.starts_with(b"(")) {
            let end = set.iter().position(|w| w.ends_with(b")")).expect("closed");
            let selector = set[at..=end].join(&b' ');
            set.splice(at..=end, [Bytes::from(selector)]);
        }
        assert_eq!(admin.call(&set), ok, "{rules}");
        for (db, expected) in [
            (0, &[(STORE, store), (READ, read)][..]),
            (1, &[(STORE, other_db)]),
        ] {
            assert_eq!(admin.call(&["SELECT", &db.to_string()]), ok);
            let mut c = connect_as(&user, db);
            for line in lines {
                let refusal = compare_sort(c.as_mut(), &mut admin, &user, db, line);
                if let Some((_, want)) = expected.iter().find(|(l, _)| *l == line) {
                    assert_eq!(refusal.as_deref(), *want, "{rules} | {db} | {line}");
                }
            }
        }
    }

    // an empty key name is in allkeys and not in the pattern, and GETUSER prints both as ~*
    for (rules, denied) in [("~*", false), ("%RW~*", true)] {
        let set = format!("ACL SETUSER empty reset on nopass {rules} +@all &* alldbs");
        assert_eq!(admin.call(&argv(&set)), ok);
        let facts = admin.call(&["ACL", "GETUSER", "empty"]);
        assert_eq!(facts.field("keys").expect("keys").text(), "~*", "{rules}");
        let mut c = vk.conn();
        assert_eq!(c.call(&["AUTH", "empty", "any"]), ok);
        let native = c.call(&["GET", ""]);
        assert_eq!(native == Reply::Error(KEY.into()), denied, "{rules}");
    }

    let mut state = 20_261_211_u64;
    let mut below = |n: usize| {
        state = state * 48_271 % 2_147_483_647;
        state as usize % n
    };
    const KEYS: [&str; 14] = [
        "%R~*",
        "%R~*",
        "%R~*",
        "%W~*",
        "%RW~*",
        "~*",
        "%W~adest",
        "%W~a*",
        "%W~*st",
        "%W~[^b]dest",
        "%R~alist",
        "~al?st",
        "%R~**",
        "~b*",
    ];
    const COMMANDS: [&str; 16] = [
        "+sort",
        "+sort",
        "+sort_ro",
        "-sort",
        "-sort_ro",
        "+@all",
        "-@all",
        "+@read",
        "+@write",
        "-@list",
        "+@sortedset",
        "-@dangerous",
        "+sort|alist",
        "+sort|adest",
        "+sort_ro|ALIST",
        "+get",
    ];
    const DBS: [&str; 5] = ["alldbs", "alldbs", "db=0", "db=1", "db=0,1,11"];
    let mut selector = || -> String {
        let keys = (0..1 + below(3)).map(|_| KEYS[below(KEYS.len())]);
        let keys: Vec<&str> = keys.collect();
        let commands = (0..1 + below(4)).map(|_| COMMANDS[below(COMMANDS.len())]);
        let commands: Vec<&str> = commands.collect();
        let db = DBS[below(DBS.len())];
        format!("{} {} {db}", keys.join(" "), commands.join(" "))
    };
    let mut counts = BTreeMap::new();
    for _ in 0..400 {
        // SELECT and the transaction commands come from a selector without any key
        let mut set = argv("ACL SETUSER g reset on nopass");
        set.extend(argv(&selector()));
        set.push(Bytes::from(format!("({})", selector())));
        set.push(Bytes::from_static(b"(+select +@transaction)"));
        // valkey takes no key pattern after ~*
        if admin.call(&set) != ok {
            continue;
        }
        for db in [0, 1] {
            assert_eq!(admin.call(&["SELECT", &db.to_string()]), ok);
            let mut c = connect_as("g", db);
            for line in &lines[..14] {
                let refusal = compare_sort(c.as_mut(), &mut admin, "g", db, line);
                let pattern = acl::sort_denial(&argv(line)).is_some();
                let kind = match refusal {
                    Some(text) if text.starts_with("NOPERM") => "NOPERM",
                    Some(_) => "pattern refused",
                    None if pattern => "pattern admitted",
                    None => "no pattern",
                };
                *counts.entry(kind).or_insert(0) += 1;
            }
        }
    }
    eprintln!("{counts:?}");
    assert!(
        counts.values().all(|&n| n > 300) && counts.len() == 4,
        "{counts:?}"
    );
}

/// grants that ACL GETUSER prints alike. the gate admits such a text only for a user with one
/// selector and no role; beside others it refuses, also where valkey allows, and the clear form of
/// the same right passes
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn sort_is_refused_where_the_printed_rules_have_two_meanings() {
    if !enabled() {
        return;
    }
    const GET: Option<&str> =
        Some("ERR GET option of SORT denied due to insufficient ACL permissions.");
    const KEY: Option<&str> = Some("NOPERM No permissions to access a key");
    let vk = Valkey::start();
    let mut admin = vk.conn();
    let ok = Reply::Status("OK".into());
    assert_eq!(admin.call(&["RPUSH", "alist", "1"]), Reply::Int(1));
    for (role, rules) in [
        ("all", &["~*", "+@all"][..]),
        ("pattern", &["%RW~*", "+@all"]),
        ("clear", &["~", "%RW~*", "+@all"]),
    ] {
        assert_eq!(admin.call(&[&["ACL", "SETROLE", role], rules].concat()), ok);
    }
    let empty = [
        "SORT  GET b*",
        "SORT alist GET b* STORE ",
        "SORT  GET b* STORE ",
    ];
    let first = ["SORT alist GET b* STORE adest"];
    // the rules of a user, the lines, the refusal of valkey and that of the gate
    for (rules, lines, native, gate) in [
        (&["~*", "+@all"][..], &empty[..], None, None),
        (&["%RW~*", "+@all"], &empty, KEY, KEY),
        // allkeys in the root, in a selector, in a role, beside something else
        (&["~*", "+@all", "(~x +get)"], &empty, None, GET),
        (&["~x", "+@all", "(~* +@all)"], &empty, None, GET),
        (&["~x", "+@all", "role=all"], &empty, None, GET),
        // the same texts, with the empty name in another selector
        (&["%RW~*", "+@all", "(~ ~alist +@all)"], &empty, GET, GET),
        (&["~", "~alist", "+@all", "role=pattern"], &empty, GET, GET),
        // the clear form
        (&["~", "%RW~*", "+@all", "(~x +get)"], &empty, None, None),
        (&["~x", "+@all", "role=clear"], &empty, None, None),
        // a first-argument rule and another one: the origin refuses one rule with the same print
        (&["~*", "+sort|alist", "-sort_ro"], &first, None, None),
        (
            &["~*", "+sort|alist", "-sort_ro", "(~x +get)"],
            &first,
            None,
            None,
        ),
    ] {
        let set = [&["ACL", "SETUSER", "two", "reset", "on", "nopass"], rules].concat();
        assert_eq!(admin.call(&set), ok, "{rules:?}");
        let mut user = vk.conn();
        assert_eq!(user.call(&["AUTH", "two", "any"]), ok);
        for line in lines {
            admin.call(&["DEL", ""]);
            let a = argv(line);
            let refusal = match user.call(&a) {
                Reply::Error(text) => Some(text),
                _ => None,
            };
            assert_eq!(refusal.as_deref(), native, "valkey: {rules:?} | {line:?}");
            let refusal = sort_refusal(&mut admin, "two", 0, &a);
            assert_eq!(refusal.as_deref(), gate, "gate: {rules:?} | {line:?}");
        }
    }
    // the rights that print as one text. the origin refuses the rule with a blank
    for (one, other, field, ordered) in [
        (&["~*"][..], &["%RW~*"][..], "keys", true),
        (
            &["+sort|a", "-sort_ro"],
            &["+sort|a -sort_ro"],
            "commands",
            false,
        ),
    ] {
        let text = |admin: &mut Conn, rules: &[&str]| {
            let set = [&["ACL", "SETUSER", "two", "reset"], rules].concat();
            assert_eq!(admin.call(&set), ok, "{rules:?}");
            let facts = admin.call(&["ACL", "GETUSER", "two"]);
            facts.field(field).expect(field).text()
        };
        assert_eq!(text(&mut admin, one), text(&mut admin, other));
        let set = [&["ACL", "SETUSER", "two"], other].concat();
        let set: Vec<Bytes> = set.into_iter().map(Bytes::from).collect();
        assert_eq!(normalize(&set, 1, 2, 0).is_ok(), ordered, "{other:?}");
    }
}

/// decisions B6: whom an ACL write closes is judged with a port of valkey's glob. generated patterns,
/// broken ones and binary bytes included, against the channels that PUBSUB CHANNELS finds with them.
/// where signed and unsigned chars can read a range in two ways, ours finds no more than valkey
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn no_pattern_covers_what_valkey_refuses() {
    if !enabled() {
        return;
    }
    const BYTES: &[u8] = b"aaabbcc**??[[]]^--\\\\\x00\x01 \n\x7f\x80\xc3\xff";
    const ENDS: &[u8] = b"\x01A\x7f\x80\xff";
    const AROUND: &[u8] = b"**?[]^-\x01A\x7f\x80\xff";
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 16) as usize % below
    };
    let mut word = |bytes: &[u8], most: usize| -> Vec<u8> {
        let len = random(most + 1);
        (0..len).map(|_| bytes[random(bytes.len())]).collect()
    };
    let mut names: BTreeSet<Vec<u8>> = (0..700).map(|_| word(BYTES, 6)).collect();
    names.extend((0..300).map(|_| word(ENDS, 3)));
    let vk = Valkey::start();
    let (mut subscriber, mut admin) = (vk.conn(), vk.conn());
    let subscribe = [b"SUBSCRIBE".to_vec()].into_iter().chain(names.clone());
    subscriber.call(&subscribe.collect::<Vec<_>>());
    for _ in 1..names.len() {
        subscriber.read().expect("a confirmation");
    }
    let (mut matches, mut refused) = (0, 0);
    for n in 0..20_000 {
        let pattern = if n % 2 == 0 {
            word(BYTES, 9)
        } else {
            let mut range = [word(AROUND, 2), b"[".to_vec(), word(b"^", 1)].concat();
            range.extend([word(ENDS, 1), b"-".to_vec(), word(ENDS, 1)].concat());
            range.extend([word(AROUND, 1), b"]".to_vec(), word(AROUND, 2)].concat());
            range
        };
        let found = admin.call(&[b"PUBSUB", b"CHANNELS".as_slice(), &pattern]);
        let found = found.items().iter().map(|name| match name {
            Reply::Bulk(Some(name)) => name.clone(),
            other => panic!("a channel: {other:?}"),
        });
        let found: BTreeSet<_> = found.collect();
        let ours = names.iter().filter(|name| covers(&pattern, name));
        let ours: BTreeSet<_> = ours.cloned().collect();
        let text = pattern.escape_ascii();
        assert!(ours.is_subset(&found), "{text}");
        if pattern.is_ascii() || !pattern.contains(&b'[') {
            assert_eq!(ours, found, "{text}");
        }
        matches += ours.len();
        refused += found.len() - ours.len();
    }
    assert!(matches > 50_000, "the patterns match something: {matches}");
    assert!(refused > 500, "the two readings differ: {refused}");
}
