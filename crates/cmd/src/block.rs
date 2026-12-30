//! argument checks of the blocking commands (docs/decisions.md B2): the origin waits for them,
//! and the entry or the queued command it builds carries a timeout of 0, which never blocks
//! inside the applier's MULTI and parses on every backend alike

use bytes::Bytes;

use crate::normalize::{Normalized, single};
use crate::{
    BlockCmd, Cmd, CmdError, NOT_INT, Route, SYNTAX, classify, eq, options_of, parse_i64, resolve,
};

mod long_double;

const NOT_FLOAT: &str = "ERR timeout is not a float or out of range";
const NOT_INTEGER: &str = "ERR timeout is not an integer or out of range";
const NEGATIVE: &str = "ERR timeout is negative";
const OUT_OF_RANGE: &str = "ERR timeout is out of range";
const REPLICAS_RANGE: &str = "ERR value is out of range, value must between 0 and 2147483647";
const UNBALANCED: &str =
    "ERR Unbalanced 'xread' list of streams: for each stream key an ID or '$' must be specified.";
pub(crate) const GROUP: &str =
    "ERR The GROUP option is only supported by XREADGROUP. You called XREAD instead.";
pub(crate) const NOACK: &str =
    "ERR The NOACK option is only supported by XREADGROUP. You called XREAD instead.";

/// the type of the keys a blocking command waits on: a key of another type never wakes it
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyType {
    List,
    Zset,
    Stream,
}

impl KeyType {
    /// the reply of TYPE for a key of this type
    pub fn reply(self) -> &'static [u8] {
        match self {
            KeyType::List => b"+list\r\n",
            KeyType::Zset => b"+zset\r\n",
            KeyType::Stream => b"+stream\r\n",
        }
    }
}

/// a blocking command checked the way valkey parses it
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Blocking {
    pub cmd: BlockCmd,
    /// none for WAIT, which waits on no key
    pub key_type: Option<KeyType>,
    /// how long to wait, in ms; 0 waits forever (the last timeout valkey parses)
    pub timeout_ms: u64,
    /// the keys a waiter waits on: the keys it pops from, or the streams of XREAD
    pub keys: Vec<Bytes>,
    /// the list BLMOVE and BRPOPLPUSH push to
    pub destination: Option<Bytes>,
    /// WAIT numreplicas
    pub replicas: i64,
    /// the first argument error valkey reports for the command, in its parse order
    pub error: Option<CmdError>,
    /// the error is a timeout's, which depends on the clock and is reported by the origin
    timeout_error: bool,
    /// argv positions of the timeouts the entry carries as 0, in order
    timeouts: Vec<usize>,
    /// argv position of the last COUNT of XREAD, the one valkey goes by
    count: Option<usize>,
}

impl Blocking {
    /// argv with every parsed timeout replaced by 0, or the origin's timeout error
    pub(crate) fn rewrite(&self, argv: &[Bytes]) -> Result<Vec<Bytes>, CmdError> {
        if self.timeout_error
            && let Some(error) = &self.error
        {
            return Err(error.clone());
        }
        let mut out = argv.to_vec();
        for &i in &self.timeouts {
            out[i] = Bytes::from_static(b"0");
        }
        Ok(out)
    }

    /// the validated pop, ready for an entry, with timeout 0 and only the keys this waiter can pop
    pub fn pop(&self, argv: &[Bytes], keys: Vec<Bytes>) -> Normalized {
        let cmd = self.pop_with_keys(argv, &keys);
        let destination = self.destination.iter().cloned();
        single(cmd, keys.into_iter().chain(destination).collect(), false)
    }

    fn pop_with_keys(&self, argv: &[Bytes], keys: &[Bytes]) -> Vec<Bytes> {
        let counted = eq(&argv[0], "blmpop") || eq(&argv[0], "bzmpop");
        let first = if counted { 3 } else { 1 };
        let rest = first + self.keys.len();
        // the keys left out are not copied: a waiter of very many keys pops one at a time
        let mut out = [&argv[..first], keys, &argv[rest..]].concat();
        for &i in &self.timeouts {
            let moved = if i < first {
                i
            } else {
                i - rest + first + keys.len()
            };
            out[moved] = Bytes::from_static(b"0");
        }
        if counted && keys.len() != self.keys.len() {
            out[2] = Bytes::from(keys.len().to_string());
        }
        out
    }

    /// XREAD without its BLOCK options and with one COUNT at most: the read run on every wake-up, which
    /// must not repeat options that its client gave many times
    pub fn without_block(&self, argv: &[Bytes]) -> Vec<Bytes> {
        let count = self.count.map_or(&[][..], |at| &argv[at..at + 2]);
        let streams = argv.len() - 2 * self.keys.len() - 1;
        [&argv[..1], count, &argv[streams..]].concat()
    }
}

/// the blocking form of a command routed `Route::Block`, checked against the clock now_ms
pub fn blocking(argv: &[Bytes], now_ms: u64) -> Option<Blocking> {
    let (parent, cmd) = resolve(argv).ok()?;
    let options = options_of(argv, parent, cmd).ok()?;
    let Route::Block(kind) = classify(argv, parent, cmd, &options) else {
        return None;
    };
    Some(parse(argv, cmd, kind, now_ms))
}

/// the arguments of a command routed as this kind
pub(crate) fn parse(argv: &[Bytes], cmd: &Cmd, kind: BlockCmd, now_ms: u64) -> Blocking {
    let now = i64::try_from(now_ms).unwrap_or(i64::MAX);
    let mut b = Blocking {
        cmd: kind,
        key_type: match kind {
            BlockCmd::Wait => None,
            BlockCmd::XRead => Some(KeyType::Stream),
            BlockCmd::Pop if cmd.name.starts_with("bz") => Some(KeyType::Zset),
            BlockCmd::Pop => Some(KeyType::List),
        },
        timeout_ms: 0,
        keys: Vec::new(),
        destination: None,
        replicas: 0,
        error: None,
        timeout_error: false,
        timeouts: Vec::new(),
        count: None,
    };
    let argc = argv.len();
    match cmd.name {
        "blpop" | "brpop" | "bzpopmin" | "bzpopmax" => {
            b.keys = argv[1..argc - 1].to_vec();
            b.timeouts.push(argc - 1);
            b.timeout(argv, argc - 1, true, now);
        }
        "brpoplpush" => {
            b.keys = vec![argv[1].clone()];
            b.destination = Some(argv[2].clone());
            b.timeouts.push(3);
            b.timeout(argv, 3, true, now);
        }
        "blmove" => {
            b.keys = vec![argv[1].clone()];
            b.destination = Some(argv[2].clone());
            b.timeouts.push(5);
            if [&argv[3], &argv[4]]
                .iter()
                .all(|a| eq(a, "left") || eq(a, "right"))
            {
                b.timeout(argv, 5, true, now);
            } else {
                b.error = Some(CmdError(SYNTAX.into()));
            }
        }
        "blmpop" | "bzmpop" => {
            let ends: [&str; 2] = if cmd.name == "blmpop" {
                ["left", "right"]
            } else {
                ["min", "max"]
            };
            b.timeouts.push(1);
            // valkey parses numkeys, the direction and COUNT before the timeout
            match mpop_args(argv, ends) {
                Ok(keys) => {
                    b.keys = keys;
                    b.timeout(argv, 1, true, now);
                }
                Err(error) => b.error = Some(error),
            }
        }
        "wait" => {
            // valkey checks numreplicas, then its range, then the timeout; the entry always
            // carries timeout 0, so no backend parses the client's
            b.timeouts.push(2);
            match parse_i64(&argv[1]) {
                None => b.error = Some(CmdError(NOT_INT.into())),
                Some(n) if !(0..=i64::from(i32::MAX)).contains(&n) => {
                    b.error = Some(CmdError(REPLICAS_RANGE.into()));
                }
                Some(n) => {
                    b.replicas = n;
                    b.timeout(argv, 2, false, now);
                }
            }
        }
        _ => b.xread(argv, now),
    }
    b
}

impl Blocking {
    /// XREAD: valkey's option loop up to STREAMS, so the read without BLOCK is well formed;
    /// the ids and the key types are the backend's to check
    fn xread(&mut self, argv: &[Bytes], now: i64) {
        let argc = argv.len();
        let mut streams = None;
        let mut i = 1;
        while i < argc && self.error.is_none() {
            let more = argc - i - 1;
            let error = |text: &str| Some(CmdError(text.into()));
            if eq(&argv[i], "block") && more > 0 {
                i += 1;
                self.timeouts.push(i);
                self.timeout(argv, i, false, now);
            } else if eq(&argv[i], "count") && more > 0 {
                self.count = Some(i);
                i += 1;
                if parse_i64(&argv[i]).is_none() {
                    self.error = error(NOT_INT);
                }
            } else if eq(&argv[i], "streams") && more > 0 {
                if !more.is_multiple_of(2) {
                    self.error = error(UNBALANCED);
                }
                streams = Some(i + 1);
                break;
            } else if eq(&argv[i], "group") && more >= 2 {
                self.error = error(GROUP);
            } else if eq(&argv[i], "noack") {
                self.error = error(NOACK);
            } else {
                self.error = error(SYNTAX);
            }
            i += 1;
        }
        match streams {
            Some(first) if self.error.is_none() => {
                self.keys = argv[first..first + (argc - first) / 2].to_vec();
            }
            None if self.error.is_none() => self.error = Some(CmdError(SYNTAX.into())),
            _ => {}
        }
    }

    /// parses the timeout at argv[i] unless an earlier argument failed
    fn timeout(&mut self, argv: &[Bytes], i: usize, seconds: bool, now: i64) {
        if self.error.is_some() {
            return;
        }
        match timeout(&argv[i], seconds, now) {
            Ok(ms) => self.timeout_ms = ms,
            Err(text) => {
                self.error = Some(CmdError(text.into()));
                self.timeout_error = true;
            }
        }
    }
}

/// position of the direction of BLMPOP and BZMPOP: after the timeout, numkeys and the keys
pub(crate) fn multi_pop_direction(argv: &[Bytes]) -> Result<usize, CmdError> {
    let numkeys = parse_i64(&argv[2])
        .filter(|n| *n >= 1)
        .ok_or_else(|| CmdError("ERR numkeys should be greater than 0".into()))?;
    usize::try_from(numkeys)
        .ok()
        .and_then(|n| n.checked_add(3))
        .filter(|at| *at < argv.len())
        .ok_or_else(|| CmdError(SYNTAX.into()))
}

/// LMPOP/ZMPOP arguments after the timeout: numkeys, keys, the direction, [COUNT n]
fn mpop_args(argv: &[Bytes], ends: [&str; 2]) -> Result<Vec<Bytes>, CmdError> {
    let syntax = || CmdError(SYNTAX.into());
    let at = multi_pop_direction(argv)?;
    if !ends.iter().any(|e| eq(&argv[at], e)) {
        return Err(syntax());
    }
    let mut count = false;
    let mut j = at + 1;
    while j < argv.len() {
        if !count && eq(&argv[j], "count") && j + 1 < argv.len() {
            parse_i64(&argv[j + 1])
                .filter(|n| *n >= 1)
                .ok_or_else(|| CmdError("ERR count should be greater than 0".into()))?;
            count = true;
            j += 2;
        } else {
            return Err(syntax());
        }
    }
    Ok(argv[3..at].to_vec())
}

/// valkey's getTimeoutFromObjectOrReply: seconds as a long double, or ms as an integer; 0 waits
/// forever; now is the clock the deadline would be computed from
fn timeout(arg: &[u8], seconds: bool, now: i64) -> Result<u64, &'static str> {
    let ms = if seconds {
        long_double::ceil_ms(arg)
            .map_err(|()| NOT_FLOAT)?
            .ok_or(OUT_OF_RANGE)?
    } else {
        parse_i64(arg).ok_or(NOT_INTEGER)?
    };
    if ms < 0 {
        return Err(NEGATIVE);
    }
    if ms > i64::MAX - now.max(0) {
        return Err(OUT_OF_RANGE);
    }
    Ok(ms as u64)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    fn argv(s: &str) -> Vec<Bytes> {
        s.split(' ')
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect()
    }

    const NOW: u64 = 1_700_000_000_000;

    fn spec(s: &str) -> Blocking {
        blocking(&argv(s), NOW).unwrap_or_else(|| panic!("{s} is not blocking"))
    }

    fn error(s: &str) -> String {
        spec(s).error.unwrap_or_else(|| panic!("{s}: no error")).0
    }

    #[test]
    fn a_validated_pop_keeps_key_order_and_non_key_operands() {
        for (command, keys, expected) in [
            ("BLPOP a b c 20", "b c", "BLPOP b c 0"),
            (
                "BLMPOP 20 3 a b c RIGHT COUNT 4",
                "a c",
                "BLMPOP 0 2 a c RIGHT COUNT 4",
            ),
            (
                "BZMPOP 20 3 a b c MAX COUNT 4",
                "b",
                "BZMPOP 0 1 b MAX COUNT 4",
            ),
            ("BLMOVE a b LEFT RIGHT 20", "a", "BLMOVE a b LEFT RIGHT 0"),
            ("BRPOPLPUSH a b 20", "a", "BRPOPLPUSH a b 0"),
        ] {
            assert_eq!(
                spec(command).pop_with_keys(&argv(command), &argv(keys)),
                argv(expected)
            );
        }

        let command = argv("BLPOP a 1");
        let near_limit = (i64::MAX as u64) - 1_000;
        let validated = blocking(&command, near_limit).unwrap();
        assert!(validated.error.is_none());
        assert!(blocking(&command, near_limit + 1).unwrap().error.is_some());
        let pop = validated.pop_with_keys(&command, &argv("a"));
        assert!(blocking(&pop, near_limit + 1).unwrap().error.is_none());
    }

    /// texts and parse order checked against valkey 9.2.2 (research section 5, b1 probes)
    #[test]
    fn argument_errors_follow_valkey() {
        for (s, want) in [
            ("blpop k -1", NEGATIVE),
            ("blpop k x", NOT_FLOAT),
            ("blpop k 1e-5000", NOT_FLOAT),
            ("blpop k 1e5000", NOT_FLOAT),
            ("blpop k nan", NOT_FLOAT),
            ("blpop k 1e400", OUT_OF_RANGE),
            ("blpop k inf", OUT_OF_RANGE),
            ("blpop k -inf", NEGATIVE),
            ("blpop k 9223372036854775807", OUT_OF_RANGE),
            ("blpop k 9223372036854775", OUT_OF_RANGE),
            ("bzpopmin a b x", NOT_FLOAT),
            ("brpoplpush a b -1", NEGATIVE),
            ("blmove a b BAD LEFT -1", SYNTAX),
            ("blmove a b left right -1", NEGATIVE),
            ("blmpop -1 0 k LEFT", "ERR numkeys should be greater than 0"),
            ("blmpop 1 x k LEFT", "ERR numkeys should be greater than 0"),
            ("blmpop -1 1 k BAD", SYNTAX),
            (
                "blmpop -1 1 k LEFT COUNT 0",
                "ERR count should be greater than 0",
            ),
            ("blmpop -1 1 k LEFT EXTRA", SYNTAX),
            ("blmpop 1 5 k LEFT", SYNTAX),
            ("blmpop -1 1 k LEFT", NEGATIVE),
            ("blmpop x 1 k LEFT", NOT_FLOAT),
            ("bzmpop -1 1 k BAD", SYNTAX),
            ("blmpop 0 1 k LEFT COUNT 1 COUNT 2", SYNTAX),
            ("blmove a b LEFT up 0", SYNTAX),
            ("blmove a b up LEFT 0", SYNTAX),
            ("bzmpop -1 1 k MIN", NEGATIVE),
            ("wait x -1", NOT_INT),
            ("wait 0 x", NOT_INTEGER),
            ("wait 0 -1", NEGATIVE),
            ("wait 5 0.5", NOT_INTEGER),
            ("xread BLOCK x STREAMS s 0", NOT_INTEGER),
            ("xread COUNT x BLOCK -1 STREAMS s 0", NOT_INT),
            ("xread BLOCK -1 COUNT x STREAMS s 0", NEGATIVE),
            ("xread BLOCK 10 BLOCK -1 STREAMS s 0", NEGATIVE),
            ("wait -1 0", REPLICAS_RANGE),
            ("wait 2147483648 x", REPLICAS_RANGE),
            ("wait 2147483647 x", NOT_INTEGER),
            ("wait 9223372036854775808 0", NOT_INT),
            ("xread BLOCK 10 STREAMS s", UNBALANCED),
            ("xread BLOCK 10 COUNT -5 STREAMS s", UNBALANCED),
            ("xread BLOCK 10 COUNT 1", SYNTAX),
            ("xread COUNT 1 BLOCK 10", SYNTAX),
            ("xread BLOCK 10 STREAMS", SYNTAX),
            ("xread BLOCK 10 BLOCK", SYNTAX),
            ("xread BLOCK 10 FOO STREAMS s 0", SYNTAX),
            ("xread BLOCK 10 NOACK STREAMS s 0", NOACK),
            ("xread BLOCK 10 GROUP g c STREAMS s 0", GROUP),
            // the limits of the pinned image's long double (x87 extended, amd64)
            ("blpop k 1.2e4932", NOT_FLOAT),
            ("blpop k 1.189731495357231765054e4932", NOT_FLOAT),
            ("blpop k 1.189731495357231765053e4932", OUT_OF_RANGE),
            ("blpop k -1.189731495357231765053e4932", NEGATIVE),
            ("blpop k 1.8e-4951", NOT_FLOAT),
            ("blpop k 1.822599765941237301264e-4951", NOT_FLOAT),
            ("blpop k -1e-4952", NOT_FLOAT),
            ("blpop k 0x1p-16446", NOT_FLOAT),
            ("blpop k 0x1p16384", NOT_FLOAT),
            ("blpop k 0x1.ffffffffffffffffp16383", NOT_FLOAT),
            ("blpop k 0x1.fffffffffffffffep16383", OUT_OF_RANGE),
            ("blpop k 0x1p16383", OUT_OF_RANGE),
            ("blpop k 1e", NOT_FLOAT),
            ("blpop k 1e+", NOT_FLOAT),
            ("blpop k 0x", NOT_FLOAT),
            ("blpop k 0x1p", NOT_FLOAT),
            ("blpop k 1_0", NOT_FLOAT),
            ("blpop k 1.2.3", NOT_FLOAT),
            ("blpop k infinity", OUT_OF_RANGE),
            ("blpop k -INF", NEGATIVE),
            ("blpop k -0.002", NEGATIVE),
            ("blpop k -0.0010000000000000000001", NEGATIVE),
        ] {
            assert_eq!(error(s), want, "{s}");
        }
        let mut spaced = argv("blpop k");
        spaced.push(Bytes::from_static(b" 1"));
        assert_eq!(blocking(&spaced, NOW).unwrap().error.unwrap().0, NOT_FLOAT);
        for (s, ms) in [
            ("blpop a b 0", 0),
            ("blpop k 0x10", 16_000),
            ("blpop k +1", 1000),
            ("blpop k 0.5", 500),
            ("blpop k 0.0001", 1),
            ("blpop k 1e-400", 1),
            ("blpop k -0.0001", 0),
            ("blmpop 2.5 2 a b right count 3", 2500),
            ("bzmpop 0 1 z max", 0),
            ("xread block 10 block 20 count 2 streams s $", 20),
            // the long double of the pinned image: -0.001 holds slightly less than 0.001,
            // 0.253 slightly more than 0.253 after the multiplication
            ("blpop k -0.001", 0),
            ("blpop k 0.253", 254),
            ("blpop k 0.1", 100),
            ("blpop k 0.100000000000000001", 101),
            ("blpop k 0.003", 3),
            ("blpop k .5", 500),
            ("blpop k 5.", 5000),
            ("blpop k 0x.8", 500),
            ("blpop k 0x1.8p1", 3000),
            ("blpop k 2.5e-3", 3),
            ("blpop k 0e99999999999", 0),
            ("blpop k 1e-4940", 1),
            ("blpop k 1.822599765941237301265e-4951", 1),
            ("blpop k -1e-4950", 0),
            ("blpop k 0x1.8p-16446", 1),
            ("blpop k 0x1p-16445", 1),
            (
                "blpop k 1000000.0000000000000000000000000000000000000000000000000001",
                1_000_000_000,
            ),
            ("blpop k 9223372036854.775", 9_223_372_036_854_775),
            ("wait 2147483647 5", 5),
        ] {
            let b = spec(s);
            assert_eq!((b.error, b.timeout_ms), (None, ms), "{s}");
        }
    }

    /// a NUL in an option word or in the `$` of a waiting XREAD is refused before anything
    /// waits or is queued; keys stay binary, also those that read like an option
    #[test]
    fn option_words_with_a_nul_are_refused_and_keys_stay_binary() {
        for s in [
            "blmove a b left\0 right 0",
            "blmove a b left right\0 0",
            "blmpop 0 1 a left\0",
            "bzmpop 0 2 a min max\0 count 1",
            "bzmpop 0 1 a max count\0 1",
            "xread block\0 0 streams s $",
            "xread block 0 count\0 1 streams s $",
            "xread block 0 streams\0 s $",
            "xread block 0 streams s t 0 $\0",
            // also after a timeout valkey would refuse first
            "blmpop -1 1 a left\0",
            "xread block -1 streams\0 s $",
        ] {
            assert_eq!(blocking(&argv(s), NOW), None, "{s:?}");
            for route in [crate::route(&argv(s)), crate::route_queued(&argv(s))] {
                let Route::Reject(refused) = route else {
                    panic!("{s:?}: {route:?}");
                };
                assert_eq!(refused.reason, crate::RejectKind::Invalid, "{s:?}");
                assert_eq!(refused.message, SYNTAX, "{s:?}");
            }
            let queued = crate::normalize(&argv(s), NOW, 1, 0);
            assert_eq!(queued.unwrap_err().0, SYNTAX, "{s:?}");
        }
        for (s, keys) in [
            ("blmove left\0 right\0 left right 0", "left\0"),
            ("blpop count\0 left 0", "count\0 left"),
            (
                "blmpop 0 3 left count\0 right left count 2",
                "left count\0 right",
            ),
            ("bzmpop 0 1 min\0 max", "min\0"),
            ("xread block 0 streams streams\0 $\0 0 $", "streams\0 $\0"),
        ] {
            assert_eq!(spec(s).error, None, "{s:?}");
            assert_eq!(spec(s).keys, argv(keys), "{s:?}");
            assert!(
                !matches!(crate::route_queued(&argv(s)), Route::Reject(_)),
                "{s:?}"
            );
        }
    }

    /// a timeout half way between two long doubles goes to the even one, and any digit behind it, however
    /// far, decides for the one above
    #[test]
    fn digits_behind_a_midpoint_count() {
        // 1 + 2^-64
        let half = "blpop k 1.0000000000000000000542101086242752217003726400434970855712890625";
        let zeros = "0".repeat(300);
        for (text, ms) in [
            (half.to_string(), 1000),
            (format!("{half}{zeros}"), 1000),
            (format!("{half}{zeros}1"), 1001),
        ] {
            assert_eq!(spec(&text).timeout_ms, ms, "{text}");
        }
    }

    /// what a waiting XREAD sends with every write that wakes it holds one COUNT, however many its client
    /// gave: the last, as in valkey
    #[test]
    fn the_read_of_a_waiting_xread_has_one_count() {
        for (line, read) in [
            ("xread block 0 streams s 5-1", "xread streams s 5-1"),
            (
                "xread count 1 block 5 count 2 block 0 count 3 streams count s 0 $",
                "xread count 3 streams count s 0 $",
            ),
        ] {
            assert_eq!(spec(line).without_block(&argv(line)), argv(read), "{line}");
        }
        let error = spec("xread count x count 1 block 0 streams s 0").error;
        assert_eq!(error.unwrap().0, NOT_INT);
    }

    /// the fastest of some runs: the others were disturbed
    fn fastest(mut run: impl FnMut()) -> Duration {
        let runs = (0..5).map(|_| {
            let at = Instant::now();
            run();
            at.elapsed()
        });
        runs.min().expect("a run").max(Duration::from_micros(20))
    }

    /// a command is parsed in one pass over its arguments, and a timeout in one over its digits: twenty
    /// times as much of them takes far less than the four hundred times of a walk for each
    #[test]
    fn parsing_is_linear_in_the_arguments_and_in_the_digits() {
        let options = |n: usize| {
            let line = argv(&format!("xread{} streams s 0", " block 7".repeat(n)));
            fastest(|| {
                let spec = blocking(&line, NOW).unwrap();
                assert_eq!(spec.timeout_ms, 7);
                assert_eq!(spec.without_block(&line).len(), 4);
            })
        };
        let (few, many) = (options(2_000), options(40_000));
        assert!(
            many < few * 100,
            "{many:?} for 40000 options, {few:?} for 2000"
        );
        for (prefix, digit, end) in [("0.", "7", ""), ("0x.", "7", ""), ("", "7", "e-5000")] {
            let timeout = |n: usize| {
                let text = format!("{prefix}{}{end}", digit.repeat(n));
                fastest(|| {
                    for _ in 0..50 {
                        assert!(long_double::ceil_ms(text.as_bytes()).is_ok());
                    }
                })
            };
            let (few, many) = (timeout(250), timeout(5_000));
            assert!(
                many < few * 100,
                "{prefix}: {many:?} for 5000 digits, {few:?} for 250"
            );
        }
    }

    #[test]
    fn waited_keys_are_the_popped_keys() {
        assert_eq!(spec("blpop a b 0").keys, argv("a b"));
        assert_eq!(spec("blmove src dst left right 0").keys, argv("src"));
        assert_eq!(spec("brpoplpush src dst 0").keys, argv("src"));
        assert_eq!(spec("blmpop 0 2 a b left").keys, argv("a b"));
        assert_eq!(
            spec("xread count 1 block 0 streams s t 0 $").keys,
            argv("s t")
        );
        for (command, key_type, destination) in [
            ("blpop a b 0", Some(KeyType::List), None),
            ("brpop a 0", Some(KeyType::List), None),
            ("blmpop 0 1 a left", Some(KeyType::List), None),
            ("blmove a b left right 0", Some(KeyType::List), Some("b")),
            ("brpoplpush a b 0", Some(KeyType::List), Some("b")),
            ("bzpopmin a 0", Some(KeyType::Zset), None),
            ("bzpopmax a 0", Some(KeyType::Zset), None),
            ("bzmpop 0 1 a min", Some(KeyType::Zset), None),
            ("xread block 0 streams a 0", Some(KeyType::Stream), None),
            ("wait 1 0", None, None),
        ] {
            let s = spec(command);
            assert_eq!(s.key_type, key_type, "{command}");
            assert_eq!(
                s.destination,
                destination.map(|d| argv(d).remove(0)),
                "{command}"
            );
        }
        assert_eq!(spec("wait 2 0").replicas, 2);
        assert_eq!(blocking(&argv("lpop a"), NOW), None);
        assert_eq!(blocking(&argv("xread streams s 0"), NOW), None);
    }

    #[test]
    fn rewrite_sets_every_parsed_timeout_to_zero() {
        let s = |s: &str| {
            spec(s).rewrite(&argv(s)).map(|v| {
                v.iter()
                    .map(|a| String::from_utf8_lossy(a).into_owned())
                    .collect::<Vec<_>>()
                    .join(" ")
            })
        };
        assert_eq!(s("blpop a b 5").unwrap(), "blpop a b 0");
        assert_eq!(s("blmpop 2.5 1 a left").unwrap(), "blmpop 0 1 a left");
        assert_eq!(
            s("blmove a b left right 1e3").unwrap(),
            "blmove a b left right 0"
        );
        assert_eq!(
            s("xread block 10 count 2 block 5 streams s $").unwrap(),
            "xread block 0 count 2 block 0 streams s $"
        );
        // the backend reports what valkey parses before the timeout
        assert_eq!(
            s("blmove a b up right -1").unwrap(),
            "blmove a b up right 0"
        );
        assert_eq!(s("blmpop -1 0 k left").unwrap(), "blmpop 0 0 k left");
        assert_eq!(
            s("xread count x block -1 streams s 0").unwrap(),
            "xread count x block -1 streams s 0"
        );
        assert_eq!(s("blpop a -1").unwrap_err().0, NEGATIVE);
        let x = spec("xread count 2 block 5 streams s $");
        assert_eq!(
            x.without_block(&argv("xread count 2 block 5 streams s $")),
            argv("xread count 2 streams s $")
        );
    }
}
