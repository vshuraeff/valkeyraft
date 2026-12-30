use std::collections::BTreeSet;

use crate::table::COMMANDS;

use super::*;

fn argv(s: &str) -> Vec<Bytes> {
    s.split(' ')
        .map(|a| Bytes::copy_from_slice(a.as_bytes()))
        .collect()
}

fn strs(v: &[Bytes]) -> Vec<String> {
    v.iter()
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .collect()
}

fn reject(s: &str) -> Reject {
    match route(&argv(s)) {
        Route::Reject(r) => r,
        other => panic!("{s}: expected a reject, got {other:?}"),
    }
}

fn norm(s: &str) -> Normalized {
    normalize(&argv(s), TS, 42, 3).unwrap_or_else(|e| panic!("{s}: {e}"))
}

/// the single rewritten backend command of a normalised write
fn one(s: &str) -> String {
    let n = norm(s);
    assert_eq!(n.cmds.len(), 1, "{s}");
    assert_eq!(n.reply, ReplyPick::Index(0), "{s}");
    strs(&n.cmds[0]).join(" ")
}

fn err(s: &str) -> String {
    normalize(&argv(s), TS, 42, 3).expect_err(s).0
}

const TS: u64 = 1_700_000_000_000;

#[test]
fn table_is_sorted_and_unique() {
    fn check(t: &[Cmd]) {
        for w in t.windows(2) {
            assert!(w[0].name < w[1].name, "{} !< {}", w[0].name, w[1].name);
        }
        for c in t {
            assert_eq!(c.name, c.name.to_ascii_lowercase());
            if let Class::Sub(s) = c.class {
                check(s);
            }
        }
    }
    check(COMMANDS);
}

#[test]
fn parse_i64_matches_string2ll() {
    assert_eq!(parse_i64(b"0"), Some(0));
    assert_eq!(parse_i64(b"-12"), Some(-12));
    assert_eq!(parse_i64(b"9223372036854775807"), Some(i64::MAX));
    assert_eq!(parse_i64(b"-9223372036854775808"), Some(i64::MIN));
    for bad in [
        "",
        "-",
        "-0",
        "01",
        "+1",
        " 1",
        "1 ",
        "1.0",
        "9223372036854775808",
        "abc",
    ] {
        assert_eq!(parse_i64(bad.as_bytes()), None, "{bad}");
    }
}

#[test]
fn routes_by_class_case_insensitive() {
    assert_eq!(route(&argv("GeT k")), Route::Read);
    assert_eq!(route(&argv("set k v")), Route::Write);
    assert_eq!(route(&argv("PFCOUNT h")), Route::Write, "may_replicate");
    assert_eq!(
        route(&argv("sort l")),
        Route::Write,
        "write-flagged even without STORE"
    );
    assert_eq!(route(&argv("georadius g 0 0 1 km")), Route::Write);
    assert_eq!(route(&argv("getex k")), Route::Write);
    assert_eq!(route(&argv("ping")), Route::Local(LocalCmd::Ping));
    assert_eq!(route(&argv("ECHO x")), Route::Local(LocalCmd::Echo));
    assert_eq!(
        route(&argv("hello 3 setname x")),
        Route::Local(LocalCmd::Hello)
    );
    assert_eq!(route(&argv("quit")), Route::Local(LocalCmd::Quit));
    assert_eq!(route(&argv("reset")), Route::Local(LocalCmd::Reset));
    assert_eq!(
        route(&argv("ring mode async")),
        Route::Local(LocalCmd::Ring)
    );
    let shown = command_identity(&argv("ring BACKUP a"));
    assert_eq!(shown.unwrap(), "ring|backup");
    assert_eq!(route(&argv("multi")), Route::Txn(TxnCmd::Multi));
    assert_eq!(route(&argv("EXEC")), Route::Txn(TxnCmd::Exec));
    assert_eq!(route(&argv("discard")), Route::Txn(TxnCmd::Discard));
    assert_eq!(route(&argv("info")), Route::Read);
    assert_eq!(route(&argv("time")), Route::Read);
}

#[test]
fn routes_subcommands() {
    assert_eq!(route(&argv("OBJECT encoding k")), Route::Read);
    assert_eq!(route(&argv("xinfo STREAM s")), Route::Read);
    assert_eq!(route(&argv("config get maxmemory")), Route::Read);
    assert_eq!(route(&argv("command docs get")), Route::Read);
    assert_eq!(route(&argv("memory usage k")), Route::Read);
    assert_eq!(route(&argv("debug digest")), Route::Read);
    assert_eq!(route(&argv("DEBUG digest-value k")), Route::Read);
    assert_eq!(
        route(&argv("script flush")),
        Route::Script(ScriptCmd::Flush)
    );
    assert_eq!(
        route(&argv("client setname x")),
        Route::Local(LocalCmd::Client(ClientSub::SetName))
    );
    assert_eq!(
        route(&argv("client GETNAME")),
        Route::Local(LocalCmd::Client(ClientSub::GetName))
    );
    assert_eq!(
        route(&argv("client id")),
        Route::Local(LocalCmd::Client(ClientSub::Id))
    );
    assert_eq!(
        route(&argv("client setinfo lib-name x")),
        Route::Local(LocalCmd::Client(ClientSub::SetInfo))
    );
    assert_eq!(
        route(&argv("client info")),
        Route::Local(LocalCmd::Client(ClientSub::Info))
    );
    for (words, sub) in [
        ("client list", ClientSub::List),
        ("CLIENT CAPA redirect", ClientSub::Capa),
        ("client REPLY OFF", ClientSub::Reply),
    ] {
        assert_eq!(route(&argv(words)), Route::Local(LocalCmd::Client(sub)));
    }
    for s in [
        "config set maxmemory 1",
        "config rewrite",
        "client kill id 1",
        "client pause 10",
        "client import-source on",
        "debug sleep 0",
        "memory purge",
        "slowlog reset",
        "cluster info",
        "module list",
        "xgroup create s g $",
        "function list",
    ] {
        assert_eq!(reject(s).reason, RejectKind::ByDesign, "{s}");
    }
    assert_eq!(
        reject("config set a b").message,
        "ERR 'config|set' is rejected by design: backend configuration is a node invariant"
    );
}

#[test]
fn phase2_and_by_design() {
    for (s, invocation) in [
        ("eval x 0", ScriptCmd::Eval),
        ("eval_ro x 0", ScriptCmd::EvalRo),
        ("evalsha x 0", ScriptCmd::EvalSha),
        ("evalsha_ro x 0", ScriptCmd::EvalShaRo),
    ] {
        assert_eq!(route(&argv(s)), Route::Script(invocation), "{s}");
    }
    for s in [
        "blpop l 0",
        "bzpopmin z 0",
        "wait 1 0",
        "xread block 0 streams s 0",
    ] {
        assert!(matches!(route(&argv(s)), Route::Block(_)), "{s}");
    }
    for s in [
        "fcall f 0",
        "fcall_ro f 0",
        "xreadgroup group g c streams s >",
        "xclaim s g c 0 1",
        "xautoclaim s g c 0 0",
        "xack s g 1",
        "hexpire h 1 fields 1 f",
        "hsetex h fields 1 f v",
        "httl h fields 1 f",
        "replicaof no one",
        "shutdown",
        "save",
        "bgsave",
        "migrate h 1 k 0 0",
        "waitaof 0 0 0",
        "readonly",
        "failover",
    ] {
        assert_eq!(reject(s).reason, RejectKind::ByDesign, "{s}");
    }
    assert_eq!(route(&argv("xread count 1 streams s 0")), Route::Read);
}

/// STORE never keeps an order that equal ALPHA weights leave undefined, and every other
/// form is ordered; the forms are those of valkey's option loop (sort.c)
#[test]
fn sort_store_refuses_only_an_undefined_order() {
    let refusal = "ERR 'sort' with ALPHA, STORE and a BY pattern is rejected by design: equal weights have no defined order";
    for line in [
        "sort l by w_* alpha store d",
        "SORT l STORE d ALPHA BY w_*",
        "SORT l BY * GET # LIMIT 0 1 DESC ALPHA STORE STORE",
        "SORT l BY a* BY b* ALPHA STORE d STORE e",
        "SORT l BY w*\0z ALPHA STORE d",
        "SORT l BY h_*->f ALPHA STORE d",
    ] {
        let want = Route::Reject(Reject {
            reason: RejectKind::ByDesign,
            message: refusal.into(),
        });
        assert_eq!(route(&argv(line)), want, "{line}");
        assert_eq!(route_queued(&argv(line)), want, "{line}");
        assert_eq!(err(line), refusal, "{line}");
    }
    for line in [
        "sort l by w_* store d",
        "sort l by w_* alpha",
        "sort l alpha store d",
        "sort l by nosort store d",
        "SORT l BY constant ALPHA STORE d",
        // a BY without a pattern wins over any other BY
        "SORT l BY nosort BY w_* ALPHA STORE d",
        "SORT l BY w_* BY nosort ALPHA STORE d",
        // valkey's strchr reads the pattern up to the first NUL
        "SORT l BY w\0* ALPHA STORE d",
        // operands named like options
        "SORT l BY ALPHA STORE d",
        "SORT l BY w_* GET alpha STORE d",
        "SORT l BY w_* ALPHA GET store",
        // valkey answers these with its own error
        "SORT l BY w_* ALPHA STORE d LIMIT x 1",
    ] {
        assert_eq!(route(&argv(line)), Route::Write, "{line}");
        assert_eq!(route_queued(&argv(line)), Route::Write, "{line}");
        assert_eq!(norm(line).cmds, [argv(line)], "{line}");
    }
    for line in [
        "SORT l BY w_* ALPHA STORE d BOGUS",
        "SORT l BY w_* ALPHA STORE d LIMIT 1",
        "SORT_RO l BY w_* ALPHA STORE d",
    ] {
        assert_eq!(err(line), SYNTAX, "{line}");
        assert!(
            !matches!(route_queued(&argv(line)), Route::Reject(_)),
            "{line}"
        );
    }
}

/// docs/decisions.md B2: blocking commands wait in the proxy and are queued inside MULTI
#[test]
fn blocking_commands_route_to_the_proxy_and_queue_inside_multi() {
    for s in [
        "blpop l 0",
        "BRPOP a b 1",
        "blmove a b left right 0",
        "brpoplpush a b 0",
        "blmpop 0 1 a left",
        "bzpopmin z 0",
        "bzpopmax z 0",
        "bzmpop 0 1 z min",
    ] {
        assert_eq!(route(&argv(s)), Route::Block(BlockCmd::Pop), "{s}");
        assert_eq!(route_queued(&argv(s)), Route::Write, "{s}");
    }
    for s in [
        "xread block 0 streams s 0",
        "XREAD COUNT 1 BLOCK 0 STREAMS s 0",
    ] {
        assert_eq!(route(&argv(s)), Route::Block(BlockCmd::XRead), "{s}");
        assert_eq!(route_queued(&argv(s)), Route::Read, "{s}");
    }
    assert_eq!(route(&argv("wait 1 0")), Route::Block(BlockCmd::Wait));
    assert_eq!(route_queued(&argv("wait 1 0")), Route::Write);
    assert_eq!(reject("waitaof 0 0 0").reason, RejectKind::ByDesign);
    // inside MULTI: the timeout becomes 0 after the origin checked it; WAIT's integer reply is
    // replaced at EXEC
    assert_eq!(one("blpop a b 5"), "blpop a b 0");
    assert_eq!(
        one("XREAD BLOCK 100 STREAMS s $"),
        "XREAD BLOCK 0 STREAMS s $"
    );
    assert_eq!(norm("blmove a b left right 1").keys, argv("a b"));
    assert_eq!(err("bzpopmin z -1"), "ERR timeout is negative");
    let wait = norm("wait 1 100");
    assert_eq!(wait.cmds, vec![argv("wait 1 0")]);
    assert_eq!(err("wait 1 -1"), "ERR timeout is negative");
    // valkey reports numreplicas errors before the timeout's, so the backend does
    assert_eq!(norm("wait -1 -1").cmds, vec![argv("wait -1 0")]);
    assert_eq!(wait.reply, ReplyPick::Replicas(0));
}

/// decisions B4: PUBLISH and SPUBLISH are ordered writes without keys and without an early
/// reply, the subscribe family is answered by the client's pinned connection, PUBSUB is a read
#[test]
fn pubsub_routes() {
    for s in ["publish c m", "SPUBLISH c m"] {
        assert_eq!(route(&argv(s)), Route::Write, "{s}");
        let n = norm(s);
        assert_eq!(strs(&n.cmds[0]).join(" "), s);
        assert!(n.keys.is_empty() && n.touches.is_empty(), "{s}");
        assert_eq!(n.reply, ReplyPick::Index(0));
        assert!(!n.blind_ok, "{s} replies with a receiver count");
    }
    for s in [
        "subscribe a b",
        "PSUBSCRIBE p*",
        "ssubscribe s",
        "unsubscribe",
        "punsubscribe p*",
        "sunsubscribe",
    ] {
        assert_eq!(route(&argv(s)), Route::Local(LocalCmd::Subscribe), "{s}");
        assert_eq!(route_queued(&argv(s)), Route::Local(LocalCmd::Subscribe));
    }
    for s in [
        "pubsub channels",
        "pubsub channels a*",
        "pubsub numsub a b",
        "pubsub numpat",
        "pubsub shardchannels",
        "pubsub shardnumsub s",
        "pubsub help",
    ] {
        assert_eq!(route(&argv(s)), Route::Read, "{s}");
    }
    assert_eq!(
        reject("subscribe").message,
        "ERR wrong number of arguments for 'subscribe' command"
    );
    assert_eq!(
        reject("pubsub numpat x").message,
        "ERR wrong number of arguments for 'pubsub|numpat' command"
    );
}

/// probe B2: a subscribed RESP2 connection runs only the subscribe family, PING, QUIT and RESET
#[test]
fn subscribed_resp2_context() {
    for s in [
        "subscribe a",
        "unsubscribe",
        "ping",
        "PING x",
        "quit",
        "reset",
    ] {
        assert!(
            !matches!(route_subscribed(&argv(s)), Route::Reject(_)),
            "{s}"
        );
    }
    let context = |name: &str| {
        format!(
            "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
        )
    };
    for (s, name) in [
        ("GET k", "get"),
        ("set k v", "set"),
        ("client id", "client|id"),
        ("CONFIG SET a b", "config|set"),
        ("multi", "multi"),
        ("exec", "exec"),
        ("hello 3", "hello"),
        ("select 16", "select"),
        ("publish c m", "publish"),
        ("COMMAND", "command"),
        ("COMMAND count", "command|count"),
        ("SCRIPT LOAD x", "script|load"),
        ("xgroup destroy s g", "xgroup|destroy"),
    ] {
        let r = match route_subscribed(&argv(s)) {
            Route::Reject(r) => r,
            other => panic!("{s}: {other:?}"),
        };
        let want = context(name);
        let want = match name {
            "exec" => want.replace("ERR ", "EXECABORT Transaction discarded because of: "),
            _ => want,
        };
        assert_eq!(r.message, want, "{s}");
        // the permission check runs before this refusal, unlike before an unknown command's
        assert_eq!(r.reason, RejectKind::Subscribed, "{s}");
    }
    let unknown = match route_subscribed(&argv("nosuch")) {
        Route::Reject(r) => r.message,
        other => panic!("{other:?}"),
    };
    assert!(unknown.starts_with("ERR unknown command"), "{unknown}");
    let arity = match route_subscribed(&argv("get")) {
        Route::Reject(r) => r.message,
        other => panic!("{other:?}"),
    };
    assert_eq!(arity, "ERR wrong number of arguments for 'get' command");
}

#[test]
fn unknown_and_arity_errors_match_valkey_text() {
    assert_eq!(
        reject("foo a b").message,
        "ERR unknown command 'foo', with args beginning with: 'a' 'b' "
    );
    assert_eq!(
        reject("FOO").message,
        "ERR unknown command 'FOO', with args beginning with: "
    );
    let long = format!("foo {} b", "x".repeat(200));
    assert_eq!(
        reject(&long).message,
        format!(
            "ERR unknown command 'foo', with args beginning with: '{}' ",
            "x".repeat(128)
        )
    );
    assert_eq!(
        reject("config bogus").message,
        "ERR unknown subcommand 'bogus'. Try CONFIG HELP."
    );
    assert_eq!(
        reject("object FOO x").message,
        "ERR unknown subcommand 'FOO'. Try OBJECT HELP."
    );
    assert_eq!(
        reject("config").message,
        "ERR wrong number of arguments for 'config' command"
    );
    assert_eq!(
        reject("CONFIG get").message,
        "ERR wrong number of arguments for 'config|get' command"
    );
    assert_eq!(
        reject("get").message,
        "ERR wrong number of arguments for 'get' command"
    );
    assert_eq!(
        reject("get a b").message,
        "ERR wrong number of arguments for 'get' command"
    );
    assert_eq!(
        reject("set k").message,
        "ERR wrong number of arguments for 'set' command"
    );
    assert_eq!(reject("foo").reason, RejectKind::Invalid);
    assert_eq!(
        route(&[]),
        Route::Reject(invalid(
            "ERR unknown command '', with args beginning with: ".into()
        ))
    );
    assert_eq!(
        err("get"),
        "ERR wrong number of arguments for 'get' command"
    );
}

#[test]
fn db16_is_protected() {
    assert_eq!(
        route(&argv("select 15")),
        Route::Local(LocalCmd::Select(15))
    );
    assert_eq!(route(&argv("select 0")), Route::Local(LocalCmd::Select(0)));
    let out = "ERR DB index is out of range";
    assert_eq!(reject("select 16").message, out);
    assert_eq!(reject("select 16").reason, RejectKind::ByDesign);
    assert_eq!(reject("select 2147483647").message, out);
    assert_eq!(reject("select -1").message, out);
    assert_eq!(
        reject("select abc").message,
        "ERR value is not an integer or out of range"
    );
    assert_eq!(
        reject("select 016").message,
        "ERR value is not an integer or out of range"
    );
    assert_eq!(reject("move k 16").message, out);
    assert_eq!(route(&argv("move k 15")), Route::Write);
    assert_eq!(reject("copy a b db 16").message, out);
    assert_eq!(reject("COPY a b REPLACE DB 16").message, out);
    assert_eq!(route(&argv("copy a b db 2 replace")), Route::Write);
    assert_eq!(
        reject("copy a b bogus db 16").message,
        SYNTAX,
        "native syntax error comes first"
    );
    assert_eq!(reject("swapdb 0 16").message, out);
    assert_eq!(reject("swapdb 16 0").message, out);
    assert_eq!(
        route(&argv("swapdb x 16")),
        Route::Write,
        "native 'invalid first DB index' comes first"
    );
    assert_eq!(err("swapdb 0 16"), out);
    assert_eq!(err("move k 16"), out);
}

#[test]
fn keys_follow_key_specs() {
    let k = |s: &str| strs(&read_keys(&argv(s)));
    assert_eq!(k("get a"), ["a"]);
    assert_eq!(k("mset a 1 b 2"), ["a", "b"]);
    assert_eq!(k("del a b c"), ["a", "b", "c"]);
    assert_eq!(k("bitop and d s1 s2"), ["d", "s1", "s2"]);
    assert_eq!(k("rename a b"), ["a", "b"]);
    assert_eq!(k("zunionstore d 2 a b weights 1 2"), ["d", "a", "b"]);
    assert_eq!(k("zunion 2 a b"), ["a", "b"]);
    assert_eq!(k("lmpop 2 a b left"), ["a", "b"]);
    assert_eq!(k("msetex 2 a 1 b 2 ex 5"), ["a", "b"]);
    assert_eq!(k("sintercard 2 a b limit 1"), ["a", "b"]);
    assert_eq!(k("xread count 1 streams s1 s2 0 0"), ["s1", "s2"]);
    assert_eq!(k("georadius g 0 0 1 km store d"), ["g", "d"]);
    assert_eq!(k("georadiusbymember g m 1 km storedist d"), ["g", "d"]);
    assert_eq!(k("sort l by w_* get o_* store d"), ["l", "d"]);
    assert_eq!(k("sort l limit 0 1 store d"), ["l", "d"]);
    assert_eq!(k("object encoding k"), ["k"]);
    assert_eq!(k("memory usage k"), ["k"]);
    assert_eq!(k("blpop a b 0"), ["a", "b"]);
    // static specs only: valkey's own getkeys proc would skip the empty key
    assert_eq!(k("migrate h 1 \"\" 0 0 keys a b"), ["\"\"", "a", "b"]);
    assert!(k("ping").is_empty());
    assert!(k("zunion x a").is_empty(), "bad numkeys");
    assert_eq!(k("lmpop 9223372036854775807 a left"), ["a", "left"]);
    assert_eq!(
        norm("zunionstore d 9223372036854775807 a").keys,
        argv("d a")
    );
    assert!(k("nosuch a").is_empty());
}

#[test]
fn expire_becomes_pexpireat() {
    assert_eq!(one("expire k 10"), "PEXPIREAT k 1700000010000");
    assert_eq!(one("EXPIRE k -5 nx"), "PEXPIREAT k 1699999995000 nx");
    assert_eq!(
        one("pexpire k 250 GT xx"),
        "PEXPIREAT k 1700000000250 GT xx"
    );
    assert_eq!(norm("expire k 1").keys, argv("k"));
    assert_eq!(
        err("expire k abc"),
        "ERR value is not an integer or out of range"
    );
    assert_eq!(err("expire k 10 foo"), "ERR Unsupported option foo");
    assert_eq!(err("expire k abc foo"), "ERR Unsupported option foo");
    assert_eq!(
        err("expire k 10 nx xx"),
        "ERR NX and XX, GT or LT options at the same time are not compatible"
    );
    assert_eq!(
        err("expire k 10 gt lt"),
        "ERR GT and LT options at the same time are not compatible"
    );
    assert_eq!(
        err("expire k 9223372036854775807"),
        "ERR invalid expire time in 'expire' command"
    );
    assert_eq!(
        err("pexpire k 9223372036854775807"),
        "ERR invalid expire time in 'pexpire' command"
    );
    assert_eq!(one("expireat k 5"), "expireat k 5");
    assert!(!norm("expire k 1").blind_ok);
}

#[test]
fn set_family_gets_absolute_deadlines() {
    assert_eq!(one("set k v EX 10"), "set k v PXAT 1700000010000");
    assert_eq!(one("set k v px 5 get"), "set k v PXAT 1700000000005 get");
    assert_eq!(one("set k v nx ex 1"), "set k v nx PXAT 1700000001000");
    for (line, want) in [
        ("set k v ex 10 ex 20", "set k v PXAT 1700000020000"),
        (
            "set k v ex bad nx ex 20 get",
            "set k v nx PXAT 1700000020000 get",
        ),
        ("set k v px 0 px -1 px 5", "set k v PXAT 1700000000005"),
        ("set k v exat bad exat 5", "set k v exat 5"),
        ("set k v keepttl keepttl", "set k v keepttl keepttl"),
        ("getex k px bad px 5", "getex k PXAT 1700000000005"),
        (
            "msetex 1 ex ex ex bad xx ex 1",
            "msetex 1 ex ex xx PXAT 1700000001000",
        ),
    ] {
        assert_eq!(one(line), want);
    }
    assert_eq!(err("set k v ex 20 ex bad"), NOT_INT);
    assert_eq!(err("set k v ex bad px 20"), SYNTAX);
    assert_eq!(one("set k v exat 5"), "set k v exat 5");
    assert_eq!(one("set k v keepttl"), "set k v keepttl");
    assert_eq!(one("set k ex ifeq ex"), "set k ex ifeq ex");
    assert_eq!(
        err("set k v ex 0"),
        "ERR invalid expire time in 'set' command"
    );
    assert_eq!(
        err("set k v ex abc"),
        "ERR value is not an integer or out of range"
    );
    assert_eq!(err("set k v ex 10 px 10"), "ERR syntax error");
    assert_eq!(err("set k v keepttl ex 5"), "ERR syntax error");
    assert_eq!(
        err("set k v ex 9223372036854775"),
        "ERR invalid expire time in 'set' command"
    );
    assert_eq!(
        err("set k v px 9223372036854775807"),
        "ERR invalid expire time in 'set' command"
    );
    assert_eq!(err("set k v bogus"), SYNTAX);
    assert_eq!(one("setex k 10 v"), "SET k v PXAT 1700000010000");
    assert_eq!(one("psetex k 10 v"), "SET k v PXAT 1700000000010");
    assert_eq!(
        err("setex k 0 v"),
        "ERR invalid expire time in 'setex' command"
    );
    assert_eq!(
        err("setex k abc v"),
        "ERR value is not an integer or out of range"
    );
    assert_eq!(
        err("psetex k -5 v"),
        "ERR invalid expire time in 'psetex' command"
    );
    assert_eq!(one("getex k ex 1"), "getex k PXAT 1700000001000");
    assert_eq!(one("getex k persist"), "getex k persist");
    assert_eq!(one("getex k"), "getex k");
    assert_eq!(
        err("getex k ex 0"),
        "ERR invalid expire time in 'getex' command"
    );
    assert_eq!(err("getex k persist ex 1"), "ERR syntax error");
    assert_eq!(
        err("getex k px abc"),
        "ERR value is not an integer or out of range"
    );
}

/// random lines of repeated options against the rule itself: options of one group that differ are a
/// syntax error, and of the deadlines the last one counts, the others are dropped unread
#[test]
fn only_the_last_of_repeated_deadlines_is_kept() {
    let mut state = 20_261_211_u64;
    let mut below = |n: usize| {
        state = state * 48_271 % 2_147_483_647;
        state as usize % n
    };
    let (mut kept, mut dropped) = (0, 0);
    for _ in 0..20_000 {
        let pool = [
            ["EX 7", "EX 9", "EX bad", "GET", "NX"],
            ["PX 7", "PX 9", "PX 0", "GET", "XX"],
            ["PXAT 7", "PXAT 9", "PXAT bad", "GET", "EX 7"],
            ["KEEPTTL", "KEEPTTL", "KEEPTTL", "GET", "NX"],
        ][below(4)];
        let options: Vec<&str> = (0..below(8)).map(|_| pool[below(5)]).collect();
        let line = ["SET k v", &options.join(" ")].join(" ");
        let result = normalize(&argv(line.trim_end()), TS, 42, 3);

        let deadline = |o: &&&str| ["EX", "PX", "PXAT"].contains(&o.split(' ').next().unwrap());
        let deadlines: Vec<_> = options.iter().filter(deadline).collect();
        let token = |o: &str| o.split(' ').next().unwrap().to_owned();
        let mixed = deadlines.iter().any(|o| token(o) != token(deadlines[0]));
        let want = match deadlines.last() {
            _ if mixed => Err(SYNTAX.to_owned()),
            Some(&&"EX bad") => Err(NOT_INT.to_owned()),
            Some(&&"PX 0") => Err("ERR invalid expire time in 'set' command".to_owned()),
            _ => {
                let mut left = deadlines.len();
                let mut out = vec!["SET k v".to_owned()];
                for o in &options {
                    if deadline(&o) {
                        left -= 1;
                        if left > 0 {
                            dropped += 1;
                            continue;
                        }
                    }
                    out.push(match *o {
                        "EX 7" => format!("PXAT {}", TS + 7000),
                        "EX 9" => format!("PXAT {}", TS + 9000),
                        "PX 7" => format!("PXAT {}", TS + 7),
                        "PX 9" => format!("PXAT {}", TS + 9),
                        o => o.to_owned(),
                    });
                }
                kept += 1;
                Ok(out.join(" "))
            }
        };
        let got = result.map(|n| strs(&n.cmds[0]).join(" ")).map_err(|e| e.0);
        assert_eq!(got, want, "{line}");
    }
    assert!(kept > 5_000 && dropped > 5_000, "{kept} {dropped}");
}

/// the cost of repeated options grows with their number, not with its square: 100,000 of them took 48 s
/// in a debug build, most of it to compare each option with all earlier ones, and take 0.03 s now. the
/// second size shows the smaller part, taking the dropped ones out one at a time
#[test]
fn many_repeated_options_cost_one_pass() {
    for pairs in [50_000, 250_000] {
        let mut line = argv("SET k v");
        for _ in 0..pairs {
            line.extend(argv("EX 5 GET"));
        }
        let start = std::time::Instant::now();
        let done = normalize(&line, TS, 42, 3).unwrap();
        let took = start.elapsed();
        assert!(
            took < std::time::Duration::from_secs(4),
            "{pairs}: {took:?}"
        );
        assert_eq!(done.cmds[0].len(), 3 + pairs + 2);
    }
}

#[test]
fn new_ttl_commands_get_absolute_deadlines() {
    assert_eq!(
        one("increx k ex 10 byint 5"),
        "increx k PXAT 1700000010000 byint 5"
    );
    assert_eq!(
        one("increx k byfloat 1.5 lbound ex"),
        "increx k byfloat 1.5 lbound ex"
    );
    assert_eq!(err("increx k ex 10 ex 5"), "ERR syntax error");
    assert_eq!(
        err("increx k ex 0"),
        "ERR invalid expire time in 'increx' command"
    );
    assert_eq!(
        err("increx k ex abc"),
        "ERR value is not an integer or out of range"
    );
    assert_eq!(err("increx k bogus"), SYNTAX);
    assert_eq!(
        one("msetex 2 a 1 b 2 px 7 nx"),
        "msetex 2 a 1 b 2 PXAT 1700000000007 nx"
    );
    assert_eq!(
        one("msetex 1 ex px"),
        "msetex 1 ex px",
        "key and value named like options"
    );
    assert_eq!(
        err("msetex 1 a 1 ex 0"),
        "ERR invalid expire time in 'msetex' command"
    );
    assert_eq!(
        err("msetex x a 1 ex 1"),
        "ERR invalid numkeys value or out of range"
    );
    assert_eq!(err("msetex 3 a 1 ex 1"), "ERR syntax error");
    assert_eq!(
        err("msetex x a 1"),
        "ERR invalid numkeys value or out of range"
    );
    assert!(!norm("msetex 1 a 1").blind_ok, "replies 0 or 1");
}

#[test]
fn restore_gets_absttl() {
    assert_eq!(one("restore k 0 p"), "restore k 0 p");
    assert_eq!(
        one("restore k 100 p replace"),
        "restore k 1700000000100 p replace ABSTTL"
    );
    for line in [
        "restore k 5 p absttl",
        "restore k 5 p absttl replace",
        "restore k 5 p replace absttl",
        "restore k 5 p absttl freq 1",
    ] {
        assert_eq!(one(line), line);
    }
    // no deadline to compute: the backend reports BUSYKEY or the TTL error in its own order
    assert_eq!(one("restore k -1 p"), "restore k -1 p");
    assert_eq!(one("restore k abc p replace"), "restore k abc p replace");
}

#[test]
fn spop_becomes_seeded_helper() {
    let n = norm("spop s");
    assert_eq!(n.keys, argv("s"));
    let c = strs(&n.cmds[0]);
    assert_eq!(c[0], "EVAL");
    assert_eq!(c[1], crate::spop::LUA);
    assert_eq!(c[2..], ["1", "s", "43", ""]);
    assert_eq!(strs(&norm("spop s 3").cmds[0])[2..], ["1", "s", "43", "3"]);
    let big = normalize(&argv("spop s"), TS, u64::MAX, 0).unwrap();
    assert_eq!(
        strs(&big.cmds[0])[4],
        (u64::MAX % 2_147_483_646 + 1).to_string()
    );
    assert_eq!(
        err("spop s -1"),
        "ERR value is out of range, must be positive"
    );
    assert_eq!(
        err("spop s abc"),
        "ERR value is out of range, must be positive"
    );
    assert_eq!(err("spop s 1 2"), "ERR syntax error");
}

#[test]
fn exec_with_arguments_is_not_a_plain_exec() {
    for s in [
        "exec ifeq k v",
        "exec ifne k v",
        "exec nx k",
        "exec xx k",
        "exec foo",
    ] {
        let r = reject(s);
        assert_eq!(r.reason, RejectKind::NotSupportedYet, "{s}");
        assert_eq!(
            r.message, "ERR EXEC with arguments is not supported yet",
            "{s}"
        );
        assert_eq!(
            err(s),
            "ERR EXEC with arguments is not supported yet",
            "{s}"
        );
    }
    // the other transaction commands take no arguments that change their meaning
    for s in ["multi x", "discard x"] {
        assert_eq!(reject(s).reason, RejectKind::Invalid, "{s}");
    }
    assert_eq!(reject("unwatch x").reason, RejectKind::Invalid);
    assert_eq!(reject("watch").reason, RejectKind::Invalid);
}

#[test]
fn xadd_star_argument_limit() {
    let with_pairs = |pairs: usize| {
        let mut a = argv("xadd s *");
        for i in 0..pairs {
            a.push(Bytes::from(format!("f{i}")));
            a.push(Bytes::from_static(b"v"));
        }
        normalize(&a, TS, 1, 0)
    };
    // 1 id + 2 per pair after the key: 3999 pairs is 7999 arguments, the Lua unpack limit
    assert!(with_pairs(3999).is_ok());
    // refused when routed, so inside MULTI at queue time
    let mut over = argv("xadd s *");
    over.extend((0..8000).map(|_| Bytes::from_static(b"f")));
    assert!(matches!(route(&over), Route::Reject(_)));
    over[2] = Bytes::from_static(b"1-1");
    assert_eq!(route(&over), Route::Write);
    // counted after trimming-option normalisation: the LIMIT of an approximate trim is dropped
    let mut limited = argv("xadd s maxlen ~ 100 limit 1 *");
    limited.extend((0..2 * 3997).map(|_| Bytes::from_static(b"f")));
    assert_eq!(limited.len() - 2, 8000);
    assert_eq!(route(&limited), Route::Write);
    assert_eq!(
        with_pairs(4000).unwrap_err().0,
        "ERR XADD with more than 7999 arguments after the key is not supported by ValkeyRaft"
    );
}

#[test]
fn xadd_and_xtrim() {
    let c = strs(&norm("xadd s * f v").cmds[0]);
    assert_eq!(c[0], "EVAL");
    assert!(c[1].contains("last-generated-id"));
    assert_eq!(c[2..], ["1", "s", "1700000000000", "1", "*", "f", "v"]);
    let c = strs(&norm("XADD s NOMKSTREAM MAXLEN ~ 10 LIMIT 5 * f v").cmds[0]);
    assert_eq!(
        c[5..],
        ["5", "NOMKSTREAM", "MAXLEN", "=", "10", "*", "f", "v"]
    );
    let c = strs(&norm("xadd s limit 5 minid ~ 3-0 * f v").cmds[0]);
    assert_eq!(c[5..], ["4", "minid", "=", "3-0", "*", "f", "v"]);
    let c = strs(&norm("xadd s maxlen = 1 limit 5 * f v").cmds[0]);
    assert_eq!(
        c[5..],
        ["6", "maxlen", "=", "1", "limit", "5", "*", "f", "v"],
        "exact trim keeps LIMIT: native error"
    );
    assert_eq!(one("xadd s maxlen 2 5-1 f v"), "xadd s maxlen 2 5-1 f v");
    assert_eq!(
        one("xadd s maxlen ~ 2 5-* f *"),
        "xadd s maxlen = 2 5-* f *"
    );
    assert_eq!(one("xtrim s maxlen ~ 10 limit 3"), "xtrim s maxlen = 10");
    assert_eq!(one("xtrim s minid 5"), "xtrim s minid 5");
    assert_eq!(one("xdel s 1-0"), "xdel s 1-0");
}

#[test]
fn flushes_and_blind_flags() {
    let n = norm("flushall async");
    assert_eq!(n.reply, ReplyPick::Const(b"+OK\r\n"));
    assert!(n.blind_ok);
    assert_eq!(n.cmds.len(), 33);
    assert_eq!(strs(&n.cmds[0]), ["SELECT", "0"]);
    assert_eq!(strs(&n.cmds[1]), ["FLUSHDB"]);
    assert_eq!(strs(&n.cmds[30]), ["SELECT", "15"]);
    assert_eq!(strs(&n.cmds[32]), ["SELECT", "3"]);
    assert!(n.cmds.iter().all(|c| c[1..] != argv("16")[..]));
    assert_eq!(err("flushall foo"), "ERR syntax error");
    assert_eq!(err("flushall async sync"), "ERR syntax error");
    let blind = |s: &str| norm(s).blind_ok;
    assert!(blind("flushdb"));
    assert!(blind("flushdb SYNC"));
    assert!(!blind("flushdb foo"));
    assert!(blind("set k v"));
    assert!(blind("set k v ex 1"));
    assert!(blind("set k v keepttl"));
    assert!(!blind("set k v nx"));
    assert!(!blind("set k v xx"));
    assert!(!blind("set k v get"));
    assert!(!blind("set k v ifeq x"));
    assert!(blind("set k v exat 5"));
    assert!(blind("set k v pxat 5 pxat 6"));
    for s in [
        "set k v exat abc",
        "set k v pxat 0",
        "set k v exat -1",
        "set k v exat 9223372036854776",
    ] {
        assert!(!blind(s), "{s}: the backend rejects it");
    }
    assert!(blind("mset a 1 b 2"));
    assert!(!blind("mset a 1 b"));
    assert!(blind("setex k 1 v"));
    assert!(blind("psetex k 1 v"));
    assert!(blind("swapdb 0 1"));
    assert!(!blind("swapdb 0 -1"));
    for s in [
        "incr k",
        "lpush l a",
        "hset h f v",
        "hmset h f v",
        "del k",
        "msetnx a 1",
        "rename a b",
        "lset l 0 v",
        "ltrim l 0 1",
    ] {
        assert!(!blind(s), "{s}");
    }
}

#[test]
fn normalize_passes_reads_and_refuses_the_rest() {
    let n = norm("mget a b");
    assert_eq!(n.cmds, vec![argv("mget a b")]);
    assert_eq!(n.keys, argv("a b"));
    assert!(!n.blind_ok);
    assert_eq!(one("incrbyfloat k 1.5"), "incrbyfloat k 1.5");
    assert_eq!(norm("sunionstore d a b").keys, argv("d a b"));
    assert_eq!(err("watch k"), "ERR 'watch' is handled by the proxy");
    assert_eq!(err("ping"), "ERR 'ping' is handled by the proxy");
    assert_eq!(err("multi"), "ERR 'multi' is handled by the proxy");
    assert_eq!(err("command getkeys"), "ERR not supported yet");
    assert_eq!(err("debug digest"), "ERR not supported yet");
    assert_eq!(norm("command").cmds, vec![argv("command")]);
}

/// what an entry holds for a client's command, but for the log of ACL writes, is a command that a client
/// can send too. the helpers of SPOP and XADD are scripts, so the MONITOR feed of other nodes shows them
#[test]
fn an_entry_holds_routed_commands() {
    let mut lines: Vec<_> = option_cases::CASES.iter().map(|(l, _)| argv(l)).collect();
    for cmd in COMMANDS {
        let mut line = argv(cmd.name);
        line.resize(cmd.arity.unsigned_abs() as usize, "1".into());
        lines.push(line);
    }
    lines.extend(["spop s", "spop s 3", "xadd s * f v"].map(argv));
    let mut helpers = BTreeSet::new();
    for line in lines {
        let Ok(n) = normalize(&line, TS, 42, 3) else {
            continue;
        };
        for cmd in n.cmds {
            match route(&cmd) {
                Route::Reject(why) => panic!("{why:?}: {cmd:?}"),
                Route::Script(_) => _ = helpers.insert(line[0].to_ascii_lowercase()),
                _ => {}
            }
        }
    }
    assert_eq!(helpers, [b"spop".to_vec(), b"xadd".to_vec()].into());
}

#[test]
fn queued_route_refuses_what_a_backend_can_refuse_at_queue_time() {
    for s in [
        "debug digest",
        "DEBUG digest-value k",
        "command info get",
        "command bogus",
    ] {
        let Route::Reject(r) = route_queued(&argv(s)) else {
            panic!("{s} is queued");
        };
        assert!(r.message.ends_with("inside MULTI is not supported"), "{s}");
    }
    for s in ["command", "get k", "set k v", "debug sleep 0", "nosuch"] {
        assert_eq!(route_queued(&argv(s)), route(&argv(s)), "{s}");
    }
}

#[test]
fn queued_tracking_mode_changes_preserve_validation_order() {
    for command in ["client tracking on", "client tracking off"] {
        let Route::Reject(reply) = route_queued(&argv(command)) else {
            panic!("{command} accepted inside MULTI");
        };
        assert_eq!(
            reply.message,
            "ERR CLIENT TRACKING must be sent outside MULTI"
        );
    }
    for command in ["client tracking", "client unknown"] {
        let direct = route(&argv(command));
        assert!(matches!(direct, Route::Reject(_)));
        assert_eq!(route_queued(&argv(command)), direct);
    }
    for command in [
        "client caching yes",
        "client getredir",
        "client trackinginfo",
    ] {
        let direct = route(&argv(command));
        assert!(matches!(direct, Route::Local(LocalCmd::Client(_))));
        assert_eq!(route_queued(&argv(command)), direct);
    }
}

/// decisions B7: every form of a path-hash write is ordered as typed, on the key of its key spec and
/// never acknowledged early (WRONGTYPE depends on the state); valkey answers the argument errors
#[test]
fn path_hash_writes_are_ordered_verbatim() {
    for s in [
        "phset k a/b fields 1 f v",
        "PHSET k a/b FNX FIELDS 2 f v g w",
        "phset k a/b fxx fields 1 f v",
        "phmset k a fields 1 f v b fields 1 g w",
        "phdel k a/b",
        "PHDEL k a/b f g",
        "phpathdel k a/b",
        "phpathdel k a/ WITHSUBPATHS",
        "phset k a/b fnx fxx fields 1 f v",
        "phmset k a fields 1 f v b",
        "phpathdel k a/b bogus",
    ] {
        assert_eq!(route(&argv(s)), Route::Write, "{s}");
        assert_eq!(route_queued(&argv(s)), Route::Write, "{s}");
        let want = Normalized {
            cmds: vec![argv(s)],
            keys: argv("k"),
            touches: vec![],
            reply: ReplyPick::Index(0),
            blind_ok: false,
            writes: true,
        };
        assert_eq!(norm(s), want, "{s}");
    }
    for (s, name) in [
        ("phset k p fields 1 f", "phset"),
        ("phmset k p fields 1 f", "phmset"),
        ("phdel k", "phdel"),
        ("phpathdel k", "phpathdel"),
    ] {
        assert_eq!(
            reject(s).message,
            format!("ERR wrong number of arguments for '{name}' command")
        );
    }
}

#[test]
fn watch_is_local_and_unwatch_can_be_queued() {
    assert_eq!(route(&argv("WATCH a b")), Route::Local(LocalCmd::Watch));
    let unwatch = Route::Local(LocalCmd::Unwatch);
    assert_eq!(route(&argv("UNWATCH")), unwatch);
    assert_eq!(route_queued(&argv("UNWATCH")), unwatch);
    assert_eq!(
        route_queued(&argv("WATCH a")),
        Route::Reject(invalid(
            "ERR Command 'watch' not allowed inside a transaction".into()
        ))
    );
    let n = norm("UNWATCH");
    assert!(n.cmds.is_empty());
    assert_eq!(n.reply, ReplyPick::Const(b"+OK\r\n"));
}

#[test]
fn cross_database_writes_keep_both_key_specs_and_watch_touches() {
    use valkeyraft_proto::Touch;

    let key = |db, key: &'static [u8]| Touch::Key {
        db,
        key: Bytes::from_static(key),
    };
    let copy = norm("CoPy src dst REPLACE dB 2");
    assert_eq!(copy.keys, argv("src dst"));
    assert_eq!(copy.touches, [key(2, b"dst")]);
    assert_eq!(norm("MOVE src 3").touches, [key(3, b"src")]);
    assert!(norm("COPY src dst REPLACE").touches.is_empty());
    assert!(norm("COPY src dst DB -1").touches.is_empty());
    assert!(norm("MOVE src abc").touches.is_empty());
    assert_eq!(
        normalize(&argv("FLUSHDB"), TS, 1, 9).unwrap().touches,
        [Touch::Db(9)]
    );
    assert_eq!(norm("SWAPDB 1 3").touches, [Touch::Db(1), Touch::Db(3)]);
    assert_eq!(norm("FLUSHALL").touches, [Touch::All]);
}

#[test]
fn option_word_checks_cover_the_command_table() {
    use option_cases::CASES;

    for cmd in table::COMMANDS {
        let sample = CASES
            .iter()
            .find(|(line, _)| eq(line.split_once(' ').unwrap().0.as_bytes(), cmd.name));
        let args = match sample {
            Some((line, _)) => argv(line),
            None => Vec::new(),
        };
        assert_eq!(
            matches!(Options::parse(cmd.name, &args), Ok(Options::None)),
            sample.is_none(),
            "{}",
            cmd.name,
        );
    }
    for &(line, positions) in CASES {
        let args = argv(line);
        let (parent, cmd) = resolve(&args).expect(line);
        assert!(parent.is_none());
        assert!(!matches!(
            Options::parse(cmd.name, &args).expect(line),
            Options::None
        ));
        for &position in positions {
            for suffix in ["\0", "\0tail"] {
                let mut edited = args.clone();
                let word = String::from_utf8_lossy(&edited[position]);
                edited[position] = Bytes::from(format!("{word}{suffix}"));
                let want = Route::Reject(Reject {
                    reason: RejectKind::Invalid,
                    message: SYNTAX.into(),
                });
                assert_eq!(route(&edited), want, "{line}: argument {position}");
                assert_eq!(route_queued(&edited), want, "{line}: argument {position}");
                assert_eq!(
                    normalize(&edited, TS, 1, 3).unwrap_err().0,
                    SYNTAX,
                    "{line}: argument {position}"
                );
            }
        }
    }
    for line in [
        "HSETEX k EX\0 10 FIELDS 1 f v",
        "HGETEX k PX\0 10 FIELDS 1 f",
        "HEXPIRE k 1 FIELDS\0 1 f",
        "XGROUP CREATE k group $\0 MKSTREAM",
        "XCLAIM k group consumer 0 1-0 IDLE\0 0",
        "XREADGROUP GROUP group c STREAMS\0 k >",
    ] {
        assert_eq!(reject(line).reason, RejectKind::ByDesign, "{line}");
    }
}

#[test]
fn ordinary_argument_errors_are_exec_elements() {
    for (line, queued) in [
        ("SORT list BOGUS GET #", Route::Write),
        ("SORT_RO list STORE destination", Route::Read),
        ("SET k value BOGUS", Route::Write),
        ("COPY src dst BOGUS DB 16", Route::Write),
    ] {
        assert_eq!(reject(line).reason, RejectKind::InvalidArgument, "{line}");
        assert_eq!(route_queued(&argv(line)), queued, "{line}");
        assert_eq!(err(line), SYNTAX, "{line}");
    }
}

#[test]
fn repeated_destinations_use_the_last_operand_and_keep_its_bytes() {
    for (line, keys) in [
        (
            "SORT list BY weight_* STORE LIMIT STORE last\0part",
            "list last\0part",
        ),
        (
            "GEORADIUS geo 0 0 1 m STORE STORE STOREDIST last\0part",
            "geo last\0part",
        ),
        (
            "GEORADIUSBYMEMBER geo COUNT\0member 1 m STOREDIST first STORE last\0part",
            "geo last\0part",
        ),
    ] {
        assert_eq!(read_keys(&argv(line)), argv(keys), "{line}");
        let normalized = norm(line);
        assert_eq!(normalized.keys, argv(keys), "{line}");
        assert!(normalized.touches.is_empty(), "{line}");
        assert_eq!(normalized.cmds[0], argv(line), "{line}");
    }
    let copy = norm("COPY src\0one DB\0key DB 4 REPLACE DB 5");
    assert_eq!(copy.keys, argv("src\0one DB\0key"));
    assert_eq!(
        copy.touches,
        [valkeyraft_proto::Touch::Key {
            db: 5,
            key: Bytes::from_static(b"DB\0key")
        }]
    );
    for (line, message) in [
        ("COPY src dst DB\0 16", SYNTAX),
        ("COPY src dst DB 16 DB 5", DB_RANGE),
        ("COPY src dst DB 5 DB 16", DB_RANGE),
        ("MOVE src 16 REPLACE\0", SYNTAX),
        ("MOVE src 16 REPLACE", DB_RANGE),
        ("SWAPDB 16 0", DB_RANGE),
        ("SWAPDB 0 16", DB_RANGE),
        ("SELECT 16", DB_RANGE),
    ] {
        assert!(
            matches!(route_queued(&argv(line)), Route::Reject(r) if r.message == message),
            "{line}"
        );
        assert_eq!(err(line), message, "{line}");
    }
}

#[test]
fn markdown_lists_every_table_entry() {
    let md = command_lists_markdown();
    let mut n = 0;
    for c in COMMANDS {
        let names: Vec<String> = match c.class {
            Class::Sub(subs) => subs
                .iter()
                .map(|s| format!("{} {}", c.name, s.name))
                .collect(),
            _ => vec![c.name.to_string()],
        };
        for name in names {
            let cell = format!("| `{}` |", name.to_ascii_uppercase());
            assert_eq!(md.matches(&cell).count(), 1, "{cell}");
            n += 1;
        }
    }
    assert_eq!(md.lines().filter(|l| l.starts_with("| `")).count(), n);
    assert!(
        md.contains("## Replicated")
            && md.contains("## Served locally")
            && md.contains("## Rejected")
    );
}
