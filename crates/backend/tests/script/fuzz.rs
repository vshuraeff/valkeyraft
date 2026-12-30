//! generated guarded scripts, applied by the real applier on backends whose clocks differ (B3)
//!
//! one log runs three times: on a backend, later on a second one with other encoding limits, and
//! again on the first after a flush. entry times lie on both sides of each backend's clock and most
//! deadlines fall between the runs, so a reply, a branch or a removal that follows a backend's clock
//! instead of the entry's time gives another result. the clocks differ by the time between the runs
//! only: this shows nothing about a clock that jumps or is wrong by days.

use std::collections::{BTreeMap, BTreeSet};

use valkeyraft_cmd::{normalize, script};
use valkeyraft_proto::script::{self as wire, Call, Source};
use valkeyraft_resp::parse_bulk;

use super::*;

const ENTRIES: usize = 500;
/// entry times, from this long before the first run to this long after its start
const SPREAD_MS: (i64, i64) = (-15_000, 60_000);
const BETWEEN_RUNS: Duration = Duration::from_secs(25);
const DB: u8 = 3;

/// a form of every admitted command. (a | b) chooses, with + one to three times; [a] is optional and
/// can come twice; a word after a colon is generated, all others are sent as they are
const FORMS: &[&str] = &[
    "APPEND :s :val",
    "BITCOUNT :s [ :int :int ( | BYTE | BIT ) ]",
    "BITFIELD :s ( OVERFLOW ( WRAP | SAT | FAIL ) | SET u8 # :val | SET u8 :n :n | INCRBY i5 :n :int | GET u4 :n )+",
    "BITFIELD :s INCRBY i5 :n 9 OVERFLOW SAT INCRBY u3 #1 5",
    "BITFIELD_RO :s ( GET u8 :n | GET i7 #2 )+",
    "BITOP ( AND | OR | XOR ) :s :s :s",
    "BITOP NOT :s :s",
    "BITPOS :s ( 0 | 1 ) [ :int ]",
    "BITPOS :s 1 0 -1 ( BYTE | BIT )",
    "COPY :s :s [ REPLACE ]",
    "DBSIZE",
    "DECR :c",
    "DECRBY :c :int",
    "DEL :k ( | :k )",
    "DELEX :s [ ( IFEQ | IFNE ) :val ]",
    "DELIFEQ :s :val",
    "EXISTS :k :k :k",
    "EXPIRE :k :sec [ ( NX | XX | GT | LT ) ]",
    "EXPIREAT :k :at [ ( NX | XX | GT | LT ) ]",
    "EXPIRETIME :k",
    "GEOADD :g [ ( NX | XX ) ] [ CH ] :lon :lat :mem",
    "GEODIST :g :mem :mem [ ( m | km ) ]",
    "GEOHASH :g :mem :mem",
    "GEOPOS :g :mem",
    "GEORADIUS :g :lon :lat :km km [ WITHDIST ] [ WITHCOORD ] ( | COUNT 2 ) ( ASC | DESC )",
    "GEORADIUS :g :lon :lat :km km STORE :z",
    "GEORADIUS_RO :g :lon :lat :km km ( | WITHHASH )",
    "GEORADIUSBYMEMBER :g :mem :km km ASC",
    "GEORADIUSBYMEMBER_RO :g :mem :km km DESC",
    "GEOSEARCH :g ( FROMMEMBER :mem | FROMLONLAT :lon :lat ) ( BYRADIUS :km km | BYBOX :km :km km ) [ ASC ] ( | COUNT 3 | COUNT 1 ANY )",
    "GEOSEARCHSTORE :g :g FROMLONLAT :lon :lat BYRADIUS :km km [ STOREDIST ]",
    "GET :s",
    "GETBIT :s :n",
    "GETDEL :s",
    "GETEX :s ( EX :sec | PX :ms | EXAT :at | PXAT :atms | PERSIST | )",
    "GETRANGE :s :int :int",
    "GETSET :s :val",
    "HDEL :h :mem :mem",
    "HEXISTS :h :mem",
    "HGET :h :mem",
    "HGETALL :h",
    "HGETDEL :h FIELDS 2 :mem :mem",
    "HINCRBY :h :num :int",
    "HINCRBYFLOAT :h :num :score",
    "HKEYS :h",
    "HLEN :h",
    "HMGET :h :mem :mem :mem",
    "HMSET :h :mem :val :mem :val",
    "HSET :h ( :mem :val )+",
    "HSETNX :h :mem :val",
    "HSTRLEN :h :mem",
    "HVALS :h",
    "INCR :c",
    "INCRBY :c :int",
    "INCRBYFLOAT :c :score",
    "INCREX :c ( BYINT :int | BYFLOAT :score | ) ( EX :sec | PX :ms | PXAT :atms | PERSIST | ) [ ENX ]",
    "INCREX :c BYINT 3 LBOUND 0 UBOUND 50 SATURATE",
    "LINDEX :l :int",
    "LINSERT :l ( BEFORE | AFTER ) :mem :val",
    "LLEN :l",
    "LMOVE :l :l ( LEFT | RIGHT ) ( LEFT | RIGHT )",
    "LMPOP 2 :l :l ( LEFT | RIGHT ) [ COUNT 2 ]",
    "LPOP :l [ 2 ]",
    "LPOS :l :mem ( | RANK -1 | COUNT 0 | COUNT 2 MAXLEN 5 )",
    "LPUSH :l ( :mem )+",
    "LPUSHX :l :mem",
    "LRANGE :l :int :int",
    "LREM :l :int :mem",
    "LSET :l ( 0 | -1 | :int ) :val",
    "LTRIM :l :int -1",
    "MGET :s :k :s",
    "MSET :s :val :s :val",
    "MSETEX 2 :s :val :s :val [ ( NX | XX ) ] ( EX :sec | PX :ms | KEEPTTL | PXAT :atms )",
    "MSETNX :s :val :s :val",
    "PERSIST :k",
    "PEXPIRE :k :ms [ ( NX | XX | GT | LT ) ]",
    "PEXPIREAT :k :atms [ ( NX | XX | GT | LT ) ]",
    "PEXPIRETIME :k",
    "PFADD :y ( :val )+",
    "PFCOUNT :y ( | :y )",
    "PFMERGE :y :y :y",
    "PHDEL :p :path :mem",
    "PHGET :p :path :mem",
    "PHGETALL :p :path",
    "PHMGET :p :path FIELDS 2 :mem :mem",
    "PHMSET :p :path FIELDS 1 :mem :val",
    "PHPATHCOUNT :p",
    "PHPATHDEL :p :path [ WITHSUBPATHS ]",
    "PHPATHEXISTS :p :path",
    "PHSET :p :path FIELDS 1 :mem :val",
    "PSETEX :s :ms :val",
    "PTTL :k",
    "RENAME ( :k :k | :l :l | :h :h | :t :t )",
    "RENAMENX ( :k :k | :S :S | :z :z )",
    "RESTORE :s :ms :dump ( REPLACE | )",
    "RESTORE :s :atms :dump REPLACE ABSTTL",
    "RPOP :l [ 1 ]",
    "RPOPLPUSH :l :l",
    "RPUSH :l ( :mem )+",
    "RPUSHX :l :mem",
    "SADD :S ( :mem )+",
    "SCARD :S",
    "SDIFF :S :S",
    "SDIFFSTORE :S :S :S",
    "SET :s :val ( EX :sec | PX :ms | EXAT :at | PXAT :atms | KEEPTTL | ) [ ( NX | XX ) ] [ GET ]",
    "SET :s :val PX :ms",
    "SETBIT :s :n ( 0 | 1 )",
    "SETEX :s :sec :val",
    "SETNX :s :val",
    "SETRANGE :s :n :val",
    "SINTER :S :S",
    "SINTERCARD 2 :S :S [ LIMIT 1 ]",
    "SINTERSTORE :S :S :S",
    "SISMEMBER :S :mem",
    "SMEMBERS :S",
    "SMISMEMBER :S :mem :mem",
    "SMOVE :S :S :mem",
    "SORT ( :l | :S | :z ) [ LIMIT 0 3 ] ALPHA ( | DESC ) ( | STORE :l )",
    "SORT_RO ( :l | :S ) ALPHA",
    "SPOP :S [ 2 ]",
    "SREM :S :mem :mem",
    "STRLEN :s",
    "SUBSTR :s :int :int",
    "SUNION :S :S",
    "SUNIONSTORE :S :S :S",
    "TIME",
    "TOUCH :k :k",
    "TTL :k",
    "TYPE :k",
    "UNLINK :k",
    "XADD :t [ NOMKSTREAM ] ( MAXLEN ~ :n | MAXLEN = 5 | MINID :id | MAXLEN ~ 3 LIMIT 2 | ) * :mem :val",
    "XADD :t ( :id | 9-* ) :mem :val",
    "XDEL :t :id :id",
    "XDELEX :t [ KEEPREF ] IDS 1 :id",
    "XINFO GROUPS :t",
    "XLEN :t",
    "XPENDING :t group",
    "XRANGE :t - + [ COUNT 2 ]",
    "XREAD ( | COUNT 2 ) STREAMS ( :t 0 | :t :t 0 :id )",
    "XREVRANGE :t + - [ COUNT 1 ]",
    "XSETID :t :next",
    "XTRIM :t ( MAXLEN | MINID ) ( = | ~ | ) 2",
    "ZADD :z [ ( NX | XX ) ] [ CH ] ( :score :mem )+",
    "ZADD :z INCR :score :mem",
    "ZADD :x ( 0 :mem )+",
    "ZCARD :z",
    "ZCOUNT :z -inf :score",
    "ZDIFF 2 :z :S [ WITHSCORES ]",
    "ZDIFFSTORE :z 2 :z :z",
    "ZINCRBY :z :score :mem",
    "ZINTER 2 :z :z ( | WEIGHTS 2 :int ) ( | AGGREGATE ( MIN | MAX ) ) [ WITHSCORES ]",
    "ZINTERCARD 2 :z :S",
    "ZINTERSTORE :z 2 :z :S",
    "ZLEXCOUNT ( :x | :z ) ( - + | :lex :lex )",
    "ZMPOP 2 :z :z ( MIN | MAX ) [ COUNT 2 ]",
    "ZMSCORE :z :mem :mem",
    "ZPOPMAX :z [ 2 ]",
    "ZPOPMIN :z",
    "ZRANGE :z 0 -1 [ REV ] [ WITHSCORES ]",
    "ZRANGE :z -inf +inf BYSCORE ( | LIMIT 1 2 )",
    "ZRANGEBYLEX ( :x | :z ) ( - + | :lex :lex ) ( | LIMIT 0 2 )",
    "ZRANGEBYSCORE :z -inf +inf [ WITHSCORES ]",
    "ZRANGE ( :x | :z ) :lex :lex BYLEX [ REV ] ( | LIMIT :int :int )",
    "ZRANGESTORE :z :z ( 0 2 | :int :int ) [ REV ]",
    "ZRANGESTORE :z ( :x | :z ) :lex :lex BYLEX [ REV ] ( | LIMIT :int :int )",
    "ZRANGESTORE :z :z :score :score BYSCORE [ REV ] ( | LIMIT :int :int )",
    "ZRANK :z :mem [ WITHSCORE ]",
    "ZREM :z :mem :mem",
    "ZREMRANGEBYLEX :x - (c",
    "ZREMRANGEBYRANK :z 3 -1",
    "ZREMRANGEBYSCORE :z -inf (-3",
    "ZREVRANGE :z 0 :int",
    "ZREVRANGEBYLEX ( :x | :z ) ( + - | :lex :lex )",
    "ZREVRANGEBYSCORE :z +inf 0 ( | LIMIT 0 1 )",
    "ZREVRANK :z :mem",
    "ZSCORE :z :mem",
    "ZUNION 2 :z :S [ WITHSCORES ]",
    "ZUNIONSTORE :z 2 :z :z AGGREGATE SUM",
];

/// lua around the calls. K and Q are declared keys, N is a number
const FRAGMENTS: &[&str] = &[
    "out[#out + 1] = redis.call('TIME')",
    "out[#out + 1] = math.random(1000) .. ':' .. string.format('%.6f', math.random())",
    "math.randomseed(N) out[#out + 1] = math.random(N + 1)",
    "if redis.call('PTTL', K) > N * 100 then redis.pcall('SET', Q, 'late') else redis.pcall('PEXPIRE', Q, N * 100) end",
    "if redis.call('TTL', K) == -2 then redis.pcall('APPEND', Q, 'gone') end",
    "redis.pcall('SET', Q, redis.call('EXISTS', K) + redis.call('TIME')[1] / 7)",
    "redis.pcall('PEXPIRE', K, 0) out[#out + 1] = redis.call('EXISTS', K)",
    "local left = redis.call('PEXPIRETIME', K) out[#out + 1] = left - redis.call('TIME')[1] * 1000",
    "local seen, list = {}, {} for i, v in ipairs(redis.pcall('SMEMBERS', K)) do seen[v] = i end for k, v in pairs(seen) do list[#list + 1] = k .. v end redis.pcall('SET', Q, table.concat(list, ','))",
    "local map = {b = 1, a = {N, 2}, [3] = 'x', [1.5] = K, z = redis.pcall('HGETALL', K)} redis.pcall('SET', Q, cjson.encode({1, map.a, {k = N}}) .. redis.sha1hex(cmsgpack.pack(map)))",
    "for i = 1, 20 do redis.pcall('SADD', K, 'm\\0' .. i) end redis.pcall('SET', Q, cjson.encode(redis.pcall('SORT', K, 'ALPHA', 'LIMIT', N % 7, 4)))",
    "for i, v in ipairs(redis.pcall('HVALS', K)) do redis.pcall('RPUSH', Q, #v, v) end",
    "local list = redis.pcall('LRANGE', K, 0, -1) if not list.err then table.sort(list) out[#out + 1] = list end",
    "out[#out + 1] = {pcall(function() return K + N end)}",
    "for id in pairs({x = 1, y = 2, w = 3}) do redis.pcall('RPUSH', Q, id .. tostring(N / 7)) end",
    "redis.pcall('SET', Q, N / 3) redis.pcall('INCRBYFLOAT', Q, 0.1)",
    "local t = {[{}] = 1, [next] = 1} for i = 1, 40 do t = {[t] = 1, [1] = 1, [2] = 1, [3] = 1, [4] = 1, [5] = 1, [6] = 1, [7] = 1} pcall(cmsgpack.pack, t) pcall(cjson.encode, {t}) end",
    "redis.pcall('DEL', K) redis.pcall('ZADD', K, 1, 'b', 2, 'z', 3, 'c') out[#out + 1] = redis.pcall('ZRANGESTORE', Q, K, '[m', '[a', 'BYLEX', 'REV')",
];

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 16) % n as u64) as usize
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    fn within(&mut self, from: i64, to: i64) -> i64 {
        from + self.below((to - from) as usize) as i64
    }
}

/// the kind of a key is its first letter: s string, c counter, l list, S set, z sorted set, x sorted
/// set of one score, h hash, t stream, p path hash, y hyperloglog, g geo
const KEYS: [&str; 22] = [
    "s1", "s2", "s\0", "c1", "c2", "l1", "l2", "S1", "S2", "S\r\n", "z1", "z2", "x1", "h1", "h2",
    "t1", "t2", "p1", "y1", "y2", "g1", "g2",
];
const MEMBERS: [&str; 11] = [
    "a",
    "b",
    "c",
    "Paris",
    "\0",
    "m\0n",
    // equal to the one above for strcoll, which SORT ALPHA uses
    "m\0a",
    "m\0b",
    "m\0c",
    "",
    "long member with \r\n in it",
];

struct Generator<'a> {
    rng: Rng,
    dump: &'a [u8],
    start: i64,
    declared: Vec<&'static str>,
}

impl Generator<'_> {
    fn key(&mut self, kind: &str) -> Vec<u8> {
        let fits: Vec<_> = self
            .declared
            .iter()
            .copied()
            .filter(|key| key.starts_with(kind))
            .collect();
        // one key in twelve has another type
        if kind == "k" || fits.is_empty() || self.rng.below(12) == 0 {
            return self.rng.pick(&self.declared).as_bytes().to_vec();
        }
        self.rng.pick(&fits).as_bytes().to_vec()
    }

    fn value(&mut self, name: &str) -> Vec<u8> {
        let text = match name {
            "val" => match self.rng.below(5) {
                0 => return vec![0, 255, b'v'],
                1 => self.rng.below(1000).to_string(),
                2 => "x".repeat(self.rng.below(90)),
                _ => return self.rng.pick(&MEMBERS).as_bytes().to_vec(),
            },
            "mem" => return self.rng.pick(&MEMBERS).as_bytes().to_vec(),
            "num" => format!("n{}", self.rng.below(2)),
            "path" => self.rng.pick(&["a", "a/b", "a/b/c", "b/\0"]).to_string(),
            "int" => self.rng.within(-4, 8).to_string(),
            "n" => self.rng.below(60).to_string(),
            "lex" => self
                .rng
                .pick(&["-", "+", "[a", "(a", "[c", "(b", "[m", "(m\0b", "[Paris"])
                .to_string(),
            "score" => format!("{}", self.rng.within(-40, 60) as f64 / 8.0),
            "lon" => format!("2.{}", self.rng.below(999)),
            "lat" => format!("48.{}", self.rng.below(999)),
            "km" => self.rng.within(1, 90).to_string(),
            "id" => format!("{}-{}", self.rng.below(9), self.rng.within(1, 4)),
            // the last id of a stream may move ahead, but not so far that XADD * fails from then on
            "next" => format!("{}-1", self.start + self.rng.within(-20_000, 20_000)),
            "dump" => return self.dump.to_vec(),
            // around the time that passes between the runs, and a value valkey refuses
            "sec" => self
                .rng
                .pick(&["1", "5", "20", "40", "70", "100000", "0", "-1", "x"])
                .to_string(),
            "ms" => match self.rng.below(12) {
                0 => "-5".into(),
                1 => "9223372036854775807".into(),
                _ => self.rng.within(1, 90_000).to_string(),
            },
            "at" => (self.start / 1000 + self.rng.within(-30, 120)).to_string(),
            "atms" => (self.start + self.rng.within(-30_000, 120_000)).to_string(),
            kind => return self.key(kind),
        };
        text.into_bytes()
    }

    /// the arguments of a form, from words[*at] to the end or to the close of the group
    fn expand(&mut self, words: &[&str], at: &mut usize, out: &mut Vec<Vec<u8>>) {
        while let Some(&word) = words.get(*at) {
            match word {
                "(" => {
                    let from = *at + 1;
                    let (ends, close) = alternatives(words, *at);
                    let times = if words[close] == ")+" {
                        1 + self.rng.below(3)
                    } else {
                        1
                    };
                    for _ in 0..times {
                        let chosen = self.rng.below(ends.len());
                        let mut start = if chosen == 0 {
                            from
                        } else {
                            ends[chosen - 1] + 1
                        };
                        self.expand(&words[..ends[chosen]], &mut start, out);
                    }
                    *at = close + 1;
                }
                "[" => {
                    let (ends, close) = alternatives(words, *at);
                    let times = [0, 0, 0, 1, 1, 1, 1, 2][self.rng.below(8)];
                    for _ in 0..times {
                        let mut start = *at + 1;
                        self.expand(&words[..ends[0]], &mut start, out);
                    }
                    *at = close + 1;
                }
                _ => {
                    out.push(match word.strip_prefix(':') {
                        Some(name) => self.value(name),
                        None => word.as_bytes().to_vec(),
                    });
                    *at += 1;
                }
            }
        }
    }

    fn body(
        &mut self,
        forms: &mut impl Iterator<Item = &'static str>,
    ) -> (String, Vec<(usize, String)>) {
        let mut body = String::from("local out = {} ");
        let mut calls = Vec::new();
        for _ in 0..2 + self.rng.below(5) {
            if self.rng.below(3) == 0 {
                let fragment = *self.rng.pick(FRAGMENTS);
                let (key, other) = (quote(&self.key("k")), quote(&self.key("s")));
                let number = self.rng.within(1, 400).to_string();
                body += "do ";
                body += &replace_words(fragment, &[("K", &key), ("Q", &other), ("N", &number)]);
                body += " end ";
            }
            let form = forms.next().unwrap();
            let words: Vec<_> = form.split_whitespace().collect();
            let mut argv = Vec::new();
            self.expand(&words, &mut 0, &mut argv);
            let mut name = words[0].to_ascii_lowercase();
            if name == "xinfo" {
                name += "|groups";
            }
            body += "calls = calls + 1 replies[calls] = redis.pcall(";
            body += &argv
                .iter()
                .map(|arg| quote(arg))
                .collect::<Vec<_>>()
                .join(", ");
            body += ") ";
            calls.push((calls.len(), name));
        }
        let head = "local replies, calls = {}, 0 ";
        (format!("{head}{body}return {{replies, out}}"), calls)
    }
}

/// the ends of the alternatives of the group that opens at words[open], and its closing word
fn alternatives(words: &[&str], open: usize) -> (Vec<usize>, usize) {
    let (mut depth, mut ends) = (0, Vec::new());
    for (at, word) in words.iter().enumerate().skip(open) {
        match *word {
            "(" | "[" => depth += 1,
            "|" if depth == 1 => ends.push(at),
            ")" | ")+" | "]" => {
                depth -= 1;
                if depth == 0 {
                    ends.push(at);
                    return (ends, at);
                }
            }
            _ => {}
        }
    }
    panic!("open group in {words:?}")
}

fn quote(bytes: &[u8]) -> String {
    let mut out = String::from("'");
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || b" -+.:/#=~*()".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out += &format!("\\{byte:03}");
        }
    }
    out + "'"
}

/// replaces identifiers and leaves the quoted strings of the fragment alone
fn replace_words(text: &str, words: &[(&str, &String)]) -> String {
    text.split('\'')
        .enumerate()
        .map(|(i, part)| {
            if i % 2 == 1 {
                return part.to_owned();
            }
            part.split_inclusive(|c: char| !c.is_ascii_alphanumeric())
                .map(|piece| {
                    let (word, end) = piece
                        .strip_suffix(|c: char| !c.is_ascii_alphanumeric())
                        .map_or((piece, ""), |word| (word, &piece[word.len()..]));
                    let value = words.iter().find(|(name, _)| *name == word);
                    format!("{}{end}", value.map_or(word, |(_, value)| value.as_str()))
                })
                .collect()
        })
        .collect::<Vec<_>>()
        .join("'")
}

/// what one run leaves: the replies of each entry, and the state after every 25th and the last
#[derive(PartialEq)]
struct Run {
    replies: Vec<Vec<Bytes>>,
    states: Vec<(usize, Bytes, Vec<Bytes>)>,
}

async fn run(addr: &str, log: &[Value]) -> Run {
    let mut applier = rebuilt(addr).await;
    let mut raw = dial(addr).await.unwrap();
    // reads see a key until an entry removes it, as the applier's connection does
    assert_eq!(
        &command(&mut raw, &["CLIENT", "IMPORT-SOURCE", "ON"]).await[..],
        b"+OK\r\n"
    );
    command(&mut raw, &["SELECT", &DB.to_string()]).await;
    let mut out = Run {
        replies: Vec::new(),
        states: Vec::new(),
    };
    for (slot, value) in log.iter().enumerate() {
        let item = ApplyItem {
            slot: slot as Slot,
            value,
            reply_resp3: Some(false),
            watch_aborted: false,
            mark: None,
        };
        let applied = applier
            .apply_script(item, || true, async || {})
            .await
            .unwrap();
        let [ApplyOutcome::Applied { replies, .. }] = applied.as_slice() else {
            panic!("slot {slot} was not applied");
        };
        out.replies.push(replies.clone());
        if slot % 25 == 24 || slot + 1 == log.len() {
            let digest = command(&mut raw, &["DEBUG", "DIGEST"]).await;
            let mut deadlines = Vec::new();
            for key in KEYS {
                deadlines.push(command(&mut raw, &["PEXPIRETIME", key]).await);
            }
            out.states.push((slot, digest, deadlines));
        }
    }
    out
}

fn assert_same(name: &str, first: &Run, other: &Run, bodies: &[String]) {
    for (slot, (a, b)) in first.replies.iter().zip(&other.replies).enumerate() {
        assert_eq!(a, b, "{name}: replies of slot {slot}\n{}", bodies[slot]);
    }
    for (a, b) in first.states.iter().zip(&other.states) {
        assert_eq!(a, b, "{name}: state after slot {}", a.0);
    }
}

#[tokio::test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
async fn generated_scripts_agree_on_backends_with_other_clocks() {
    let inventory: BTreeSet<String> = include_str!("../../../cmd/src/script/commands.tsv")
        .lines()
        .skip(1)
        .map(|row| row.split('\t').next().unwrap().to_owned())
        .collect();
    let one = backend();
    let custom = start_private(true, &["--env-file", ENV_FILE]);
    let two = custom.addr();
    let mut raw = dial(&one.addr).await.unwrap();
    // a value of each kind, encoded by the first backend, for the RESTOREs of the log
    let mut dumps = Vec::new();
    for fill in [
        &["SET", "s1", "restored"][..],
        &["RPUSH", "l1", "c", "a", "b"],
        &["SADD", "S1", "a", "b", "c"],
        &["ZADD", "z1", "1", "a", "2", "b", "3", "c"],
        &["HSET", "h1", "a", "1", "b", "2", "c", "3"],
        &["XADD", "t1", "1-*", "a", "b"],
        &["PHSET", "p1", "a/b", "FIELDS", "1", "a", "1"],
    ] {
        for _ in 0..4 {
            command(&mut raw, fill).await;
        }
        let dump = command(&mut raw, &["DUMP", fill[1]]).await;
        dumps.push((fill[1], Bytes::copy_from_slice(parse_bulk(&dump).unwrap())));
    }
    let mut other = dial(two).await.unwrap();
    for setting in [
        "hash-max-listpack-entries",
        "set-max-listpack-entries",
        "set-max-intset-entries",
        "zset-max-listpack-entries",
        "list-max-listpack-size",
        "stream-node-max-entries",
    ] {
        let set = command(&mut other, &["CONFIG", "SET", setting, "2"]).await;
        assert_eq!(&set[..], b"+OK\r\n", "{setting}");
    }

    let seed = std::env::var("VR_SCRIPT_FUZZ_SEED").map_or(1, |seed| seed.parse().unwrap());
    let reads = ReadPool::connect(&one.addr, 1).await.unwrap();
    // preparing the bodies takes longer than applying them: the clock of the log starts after it
    let mut generator = Generator {
        rng: Rng(0x9e37_79b9_7f4a_7c15 ^ (seed << 32 | seed)),
        dump: &dumps[0].1,
        start: now_ms() as i64 + 20_000,
        declared: Vec::new(),
    };
    let mut forms = FORMS.iter().copied().cycle();
    let (mut calls, mut bodies, mut prepared) = (Vec::new(), Vec::new(), Vec::new());
    for _ in 0..ENTRIES {
        let mut declared: Vec<_> = KEYS
            .into_iter()
            .filter(|_| generator.rng.below(3) > 0)
            .collect();
        if declared.is_empty() {
            declared.push("s1");
        }
        generator.declared = declared;
        let (body, names) = generator.body(&mut forms);
        let request = script::prepare_code(&Bytes::from(body.clone())).unwrap();
        let reply = reads.exec(0, false, &request).await.unwrap();
        let function = parse_bulk(&reply).unwrap_or_else(|| panic!("{reply:?}\n{body}"));
        let code = script::prepared_code(body.clone().into(), reply.slice_ref(function)).unwrap();
        prepared.push((code, generator.declared.clone()));
        calls.push(names);
        bodies.push(body);
    }
    let guard = wire::guard(Bytes::from_static(script::guard_preamble().as_bytes())).unwrap();
    let start = now_ms() as i64;
    let log: Vec<_> = prepared
        .iter()
        .enumerate()
        .map(|(slot, (code, declared))| {
            let ts =
                start + SPREAD_MS.0 + (SPREAD_MS.1 - SPREAD_MS.0) * slot as i64 / ENTRIES as i64;
            let input: Vec<_> = declared
                .iter()
                .map(|key| Bytes::from_static(key.as_bytes()))
                .collect();
            let call = Call {
                id: &code.id,
                source: Source::Eval,
                read_only: false,
                seed: 1,
                numkeys: input.len(),
                input: &input,
            };
            let mut commands = vec![script::prepared_command(vec![
                guard.clone(),
                code.operation(false),
                wire::activate(&code.id),
                call.operation(),
            ])];
            // some entries are transactions with a RESTORE and the same script again
            if slot % 5 == 0 {
                let (key, dump) = &dumps[slot / 5 % dumps.len()];
                let mut restore = argv(&["RESTORE", key, "9000", "dump", "REPLACE"]);
                restore[3] = dump.clone();
                commands.push(restore);
                commands.push(script::prepared_command(vec![call.operation()]));
            }
            let mut value = entry(EntryKind::Txn, slot as u64, ts as u64, DB, &[], &[]);
            let Value::Entry(entry) = &mut value else {
                unreachable!()
            };
            let entry: &mut valkeyraft_proto::Entry = entry;
            for (i, argv) in commands.iter().enumerate() {
                let part = normalize(argv, ts as u64, (slot * 8 + i) as u64, DB).unwrap();
                if !entry.cmds.is_empty() {
                    entry.boundaries.push(Boundary {
                        at: entry.cmds.len() as u32,
                        keys: part.keys.clone(),
                    });
                }
                entry.keys.extend(part.keys);
                entry.cmds.extend(part.cmds);
            }
            entry.keys.sort_unstable();
            entry.keys.dedup();
            entry.cmds.push(argv(&["SELECT", "16"]));
            entry
                .cmds
                .push(argv(&["HMGET", wire::BUDGET, "work", "memory", "stopped"]));
            entry.cmds.push(argv(&["SELECT", &DB.to_string()]));
            value
        })
        .collect();

    let clock = async |addr: &str| {
        let mut raw = dial(addr).await.unwrap();
        String::from_utf8_lossy(&command(&mut raw, &["TIME"]).await).replace("\r\n", " ")
    };
    let mut runs = Vec::new();
    for (round, addr) in [one.addr.as_str(), two, &one.addr].into_iter().enumerate() {
        let due = start + (round as u32 * BETWEEN_RUNS).as_millis() as i64;
        tokio::time::sleep(Duration::from_millis((due - now_ms() as i64).max(0) as u64)).await;
        println!(
            "run {round}: backend TIME {} entry times from {}",
            clock(addr).await,
            start + SPREAD_MS.0
        );
        runs.push(run(addr, &log).await);
        println!("run {round} ends: backend TIME {}", clock(addr).await);
    }
    assert_same("another backend, later", &runs[0], &runs[1], &bodies);
    assert_same("the first backend again", &runs[0], &runs[2], &bodies);

    for replies in &runs[0].replies {
        let account = split_array(&replies[replies.len() - 2]).unwrap();
        let left = |part: &[u8]| parse_bulk(part).is_some_and(|text| text[0].is_ascii_digit());
        assert!(account.len() == 3 && account.into_iter().all(left));
    }

    // every admitted command ran, and answered without an error at least once
    let mut answers: BTreeMap<&str, (usize, usize)> = BTreeMap::new();
    let mut stopped = 0;
    for (names, replies) in calls.iter().zip(&runs[0].replies) {
        let script = split_array(&replies[3]).ok();
        let Some(results) = script
            .as_ref()
            .and_then(|parts| split_array(parts.first()?).ok())
        else {
            stopped += 1;
            continue;
        };
        for ((_, name), result) in names.iter().zip(results) {
            let count = answers.entry(name).or_default();
            count.0 += 1;
            count.1 += usize::from(!result.starts_with(b"-"));
        }
    }
    println!(
        "{} calls, {stopped} scripts ended by an error",
        answers.values().map(|count| count.0).sum::<usize>()
    );
    assert!(
        stopped * 10 < ENTRIES,
        "{stopped} of {ENTRIES} scripts ended by an error"
    );
    let called: BTreeSet<_> = answers.keys().map(ToString::to_string).collect();
    assert_eq!(called, inventory, "a form for every admitted command");
    // which keys exist follows the time of day, so a few commands can miss a fitting one. RESTORE,
    // XINFO GROUPS and XPENDING are refused in every form (docs/scripts.md)
    let unanswered: Vec<_> = answers.iter().filter(|(_, count)| count.1 == 0).collect();
    assert!(unanswered.len() <= 8, "{unanswered:?}");
    for refused in ["restore", "xinfo|groups", "xpending"] {
        assert_eq!(answers[refused].1, 0, "{refused} is a refused form");
    }
}
