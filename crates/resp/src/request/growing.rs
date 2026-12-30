//! a request that arrives in parts: the same results as from the parser before it kept its place, which
//! read a request from its first byte again after every read, and work that is linear in the bytes.

use proptest::prelude::*;

use super::*;
use crate::frame::LOOKED;

/// the parser as it was. only the text for a bulk that does not end with CRLF is valkey's now
mod before {
    use super::*;

    /// parses one request from the start of `buf`.
    /// `Ok(None)` means more bytes are needed; `Ok(Some((argv, consumed)))` is a full request.
    /// an empty argv (blank inline line, null or empty multibulk) is consumed and must be ignored by the caller.
    pub fn parse_request(buf: &[u8]) -> Result<Option<(Vec<Bytes>, usize)>, ProtocolError> {
        match buf.first() {
            None => Ok(None),
            Some(b'*') => parse_multibulk(buf),
            Some(_) => parse_inline(buf),
        }
    }

    fn parse_inline(buf: &[u8]) -> Result<Option<(Vec<Bytes>, usize)>, ProtocolError> {
        let Some(nl) = memchr(b'\n', buf) else {
            return if buf.len() > MAX_LINE {
                Err(ProtocolError::TooBigInline)
            } else {
                Ok(None)
            };
        };
        if nl > MAX_LINE {
            return Err(ProtocolError::TooBigInline);
        }
        let line = &buf[..nl];
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if memchr(0, line).is_some() {
            return Err(ProtocolError::InlineNul);
        }
        Ok(Some((split_args(line, 0)?, nl + 1)))
    }

    /// reads a header line starting at `start`; returns its digits and the position after the CRLF
    fn header(
        buf: &[u8],
        start: usize,
        too_big: ProtocolError,
    ) -> Result<Option<(&[u8], usize)>, ProtocolError> {
        match find_crlf(&buf[start..]) {
            Some(i) => Ok(Some((&buf[start..start + i], start + i + 2))),
            None if buf.len() - start > MAX_LINE => Err(too_big),
            None => Ok(None),
        }
    }

    fn parse_multibulk(buf: &[u8]) -> Result<Option<(Vec<Bytes>, usize)>, ProtocolError> {
        let Some((digits, mut pos)) = header(buf, 1, ProtocolError::TooBigMbulkCount)? else {
            return Ok(None);
        };
        let n = number(digits)
            .filter(|n| *n <= MAX_ARGS)
            .ok_or(ProtocolError::InvalidMultibulkLength)?;
        if n <= 0 {
            return Ok(Some((Vec::new(), pos)));
        }
        let mut spans = Vec::with_capacity((n as usize).min(1024));
        for _ in 0..n {
            let Some(&t) = buf.get(pos) else {
                return Ok(None);
            };
            if t != b'$' {
                return Err(ProtocolError::ExpectedDollar(t as char));
            }
            let Some((digits, start)) = header(buf, pos + 1, ProtocolError::TooBigBulkCount)?
            else {
                return Ok(None);
            };
            let len = number(digits)
                .filter(|l| (0..=MAX_BULK_LEN).contains(l))
                .ok_or(ProtocolError::InvalidBulkLength)? as usize;
            let end = start + len;
            if buf.len() < end + 2 {
                return Ok(None);
            }
            if &buf[end..end + 2] != b"\r\n" {
                return Err(ProtocolError::InvalidCrlf);
            }
            spans.push(start..end);
            pos = end + 2;
        }
        let argv = spans
            .into_iter()
            .map(|r| Bytes::copy_from_slice(&buf[r]))
            .collect();
        Ok(Some((argv, pos)))
    }
}

#[derive(Debug, PartialEq)]
enum Event {
    Request(Vec<Bytes>, usize),
    Error(ProtocolError),
    /// bytes held of a request that is not whole
    Waits(usize),
}

/// what a connection makes of `wire` when its reads end at `ends`, up to the first error: each event
/// with the number of the read. `parse` gets what was read and not consumed yet
fn events(
    wire: &[u8],
    ends: &[usize],
    mut parse: impl FnMut(&mut &[u8]) -> Event,
) -> Vec<(usize, Event)> {
    let (mut input, mut from, mut all) = (Vec::new(), 0, Vec::new());
    for (read, &end) in ends.iter().enumerate() {
        input.extend_from_slice(&wire[from..end]);
        from = end;
        loop {
            let mut rest = &input[..];
            let event = parse(&mut rest);
            input.drain(..input.len() - rest.len());
            let (waits, over) = (
                matches!(event, Event::Waits(_)),
                matches!(event, Event::Error(_)),
            );
            all.push((read, event));
            if over {
                return all;
            }
            if waits {
                break;
            }
        }
    }
    all
}

fn before(wire: &[u8], ends: &[usize]) -> Vec<(usize, Event)> {
    events(wire, ends, |buf| match before::parse_request(buf) {
        Ok(Some((argv, used))) => {
            *buf = &buf[used..];
            Event::Request(argv, used)
        }
        Ok(None) => Event::Waits(buf.len()),
        Err(error) => Event::Error(error),
    })
}

fn now(wire: &[u8], ends: &[usize]) -> Vec<(usize, Event)> {
    let mut parser = RequestParser::default();
    events(wire, ends, |buf| match parser.parse(buf, true) {
        Ok(Some((argv, used))) => Event::Request(argv, used),
        Ok(None) => Event::Waits(parser.taken() + buf.len()),
        Err(error) => Event::Error(error),
    })
}

/// reads of `step` bytes
fn every(wire: &[u8], step: usize) -> Vec<usize> {
    (step..wire.len())
        .step_by(step)
        .chain([wire.len()])
        .collect()
}

fn multibulk<A: AsRef<[u8]>>(args: &[A]) -> Vec<u8> {
    let mut wire = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        let arg = arg.as_ref();
        wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        wire.extend_from_slice(arg);
        wire.extend_from_slice(b"\r\n");
    }
    wire
}

/// requests as they should be, requests with a fault, and bytes that mean something to the parser
fn piece() -> impl Strategy<Value = Vec<u8>> {
    const FIXED: [&[u8]; 24] = [
        b"\r\n",
        b"\n",
        b" \t\r\n",
        b"*0\r\n",
        b"*-1\r\n",
        b"*-9223372036854775808\r\n",
        b"*+2\r\n$01\r\na\r\n$-0\r\n\r\n",
        b"PING\r\r\n",
        b"SET k \"a\\x00 b\" 'c'\n",
        b"SET k \"a\r\n",
        b"GET a\0b\r\n",
        b"*\r\n",
        b"*x\r\n",
        b"*1\rx\r\n$1\r\na\r\n",
        b"*1\r\r\n",
        b"*1048576\r\n",
        b"*1048577\r\n",
        b"*2147483648\r\n",
        b"*1\r\n+a\r\n",
        b"*1\r\n\n",
        b"*1\r\n$-1\r\n",
        b"*1\r\n$536870912\r\nab",
        b"*1\r\n$536870913\r\n",
        b"*1\r\n$3\r\nabc\rX",
    ];
    let byte = || prop::sample::select(&b"*$\r\n01239+- a\"'\\\0\xff"[..]);
    prop_oneof![
        4 => prop::collection::vec(prop::collection::vec(byte(), 0..20), 1..6)
            .prop_map(|args| multibulk(&args)),
        2 => "[a-zA-Z0-9 ]{0,20}\r?\n".prop_map(String::into_bytes),
        2 => prop::sample::select(&FIXED[..]).prop_map(<[u8]>::to_vec),
        1 => prop::collection::vec(byte(), 0..12),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    /// the same requests, errors and waits after the same reads, for one cut at every place, for
    /// single bytes and for cuts anywhere
    #[test]
    fn the_same_results_after_the_same_reads(
        pieces in prop::collection::vec(piece(), 1..5),
        fault in prop::option::weighted(0.3, (any::<prop::sample::Index>(), any::<u8>())),
        cuts in prop::collection::vec(any::<prop::sample::Index>(), 0..6),
    ) {
        let mut wire = pieces.concat();
        prop_assume!(!wire.is_empty());
        if let Some((at, byte)) = fault {
            let at = at.index(wire.len());
            wire[at] = byte;
        }
        let mut cuts: Vec<_> = cuts.iter().map(|cut| cut.index(wire.len())).collect();
        cuts.sort_unstable();
        cuts.push(wire.len());
        let single = (0..wire.len()).map(|cut| vec![cut, wire.len()]);
        for ends in single.chain([every(&wire, 1), cuts]) {
            prop_assert_eq!(now(&wire, &ends), before(&wire, &ends), "reads end at {:?}", ends);
        }
    }
}

/// lines around the 64 KiB that are the most for one without an end
#[test]
fn the_same_results_for_long_lines() {
    for prefix in ["", "*", "*1\r\n$"] {
        for digits in [MAX_LINE - 1, MAX_LINE, MAX_LINE + 1, MAX_LINE + 2, 70_000] {
            for end in ["", "\r", "\n", "\r\n", "\r\na\r\n"] {
                let wire = format!("{prefix}{}{end}", "0".repeat(digits - 1) + "1").into_bytes();
                let byte_by_byte = (MAX_LINE - 3).min(wire.len())..=wire.len();
                for ends in [
                    every(&wire, wire.len()),
                    every(&wire, 8192),
                    every(&wire, 4097),
                    byte_by_byte.collect(),
                ] {
                    assert!(
                        now(&wire, &ends) == before(&wire, &ends),
                        "{prefix:?} {digits} {end:?}, reads end at {ends:?}"
                    );
                }
            }
        }
    }
}

/// bytes that were searched for the end of a line while `wire` arrived in reads of `step` bytes, and
/// the requests in it
fn work(wire: &[u8], step: usize) -> (usize, usize) {
    LOOKED.with(|n| n.set(0));
    let events = now(wire, &every(wire, step));
    let requests = events
        .iter()
        .filter(|(_, event)| matches!(event, Event::Request(..)))
        .count();
    (LOOKED.with(|n| n.get()), requests)
}

/// what was looked at for an end is looked at once, but for one byte of each read: a CR whose LF may
/// follow. the payload of a bulk is not searched
#[test]
fn the_work_is_linear_in_the_bytes() {
    let million = multibulk(&vec!["k"; 1_000_000]);
    let payload = "v".repeat(1 << 20);
    let bulk = multibulk(&["SET", "k", &payload]);
    for (name, wire, payload, steps, requests) in [
        ("arguments", &million, 0, &[8192, 64, million.len()][..], 1),
        ("a bulk", &bulk, 1 << 20, &[8192, 7, 1], 1),
        (
            "an inline line",
            &format!("GET {}\r\n", "k".repeat(60_000)).into_bytes(),
            0,
            &[8192, 7, 1],
            1,
        ),
        (
            "a header",
            &format!("*{}1\r\n$1\r\na\r\n", "0".repeat(60_000)).into_bytes(),
            0,
            &[8192, 7, 1],
            1,
        ),
        (
            "a line of CR",
            &format!("*{}\r\n", "\r".repeat(60_000)).into_bytes(),
            0,
            &[8192, 7, 1],
            0,
        ),
        (
            "a pipeline",
            &b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n".repeat(2_000),
            0,
            &[8192, 7, 1],
            2_000,
        ),
        ("blank lines", &b"\r\n".repeat(4_000), 0, &[8192, 1], 4_000),
    ] {
        for &step in steps {
            let (looked, found) = work(wire, step);
            let most = wire.len() - payload + wire.len().div_ceil(step);
            assert!(
                (requests.max(1)..=most).contains(&looked),
                "{name}, reads of {step}: looked at {looked} bytes, {most} are enough"
            );
            assert_eq!(found, requests, "{name}, reads of {step}");
        }
    }
}

/// an argument keeps its own bytes alive and nothing else, however it arrived, and the list has no
/// room to spare
#[test]
fn an_argument_keeps_only_itself() {
    let long = "v".repeat(50_000);
    let wire = multibulk(&["SET", "k", &long, "", &long[..9_000]]);
    for step in [1, 7, 8192, 9_001, wire.len()] {
        let (_, event) = now(&wire, &every(&wire, step))
            .into_iter()
            .rfind(|(_, event)| matches!(event, Event::Request(..)))
            .unwrap();
        let Event::Request(argv, _) = event else {
            unreachable!()
        };
        assert_eq!((argv.len(), argv.capacity()), (5, 5));
        for arg in argv {
            let len = arg.len();
            if len == 0 {
                continue;
            }
            let memory = arg.try_into_mut().expect("shared with nothing");
            assert_eq!(memory.capacity(), len, "reads of {step}");
        }
    }
}

/// memory is taken for what has arrived, not for what was announced
#[test]
fn an_announced_request_reserves_nothing() {
    let mut parser = RequestParser::default();
    let mut feed = |mut wire: &[u8]| {
        assert_eq!(parser.parse(&mut wire, true), Ok(None));
        assert!(wire.is_empty());
        (parser.argv.capacity(), parser.part.capacity())
    };
    assert_eq!(feed(b"*1048576\r\n"), (0, 0));
    assert_eq!(feed(b"$536870912\r\n"), (0, 0));
    for arrived in [1, 100, 10_000, 1_000_000] {
        let (_, part) = feed(&vec![b'v'; arrived]);
        assert!(
            (arrived..=2 * arrived + 200).contains(&part),
            "{part} bytes for {arrived}"
        );
    }
    let mut parser = RequestParser::default();
    let wire = multibulk(&["k"; 1000]);
    let wire = [&b"*1048576\r\n"[..], &wire[7..]].concat();
    assert_eq!(parser.parse(&mut &wire[..], true), Ok(None));
    assert_eq!(parser.argv.len(), 1000);
    assert!(parser.argv.capacity() <= 2048);
}

/// valkey 9.2.2 (probed): what a client may send that is not signed in, the order of the checks, and
/// that a request over the limit goes on from where it stood once the limit is gone
#[test]
fn a_client_that_is_not_signed_in_has_limits() {
    use ProtocolError::*;
    let bulk = |len: i64| format!("*2\r\n$4\r\nAUTH\r\n${len}\r\n").into_bytes();
    for (wire, limited, large) in [
        (b"*10\r\n".to_vec(), None, None),
        (
            b"*11\r\n".to_vec(),
            Some(UnauthenticatedMultibulkLength),
            None,
        ),
        (
            b"*1048577\r\n".to_vec(),
            Some(UnauthenticatedMultibulkLength),
            Some(InvalidMultibulkLength),
        ),
        (
            b"*2147483647\r\n".to_vec(),
            Some(UnauthenticatedMultibulkLength),
            Some(InvalidMultibulkLength),
        ),
        (
            b"*2147483648\r\n".to_vec(),
            Some(InvalidMultibulkLength),
            Some(InvalidMultibulkLength),
        ),
        (bulk(16384), None, None),
        (bulk(16385), Some(UnauthenticatedBulkLength), None),
        (bulk(536870912), Some(UnauthenticatedBulkLength), None),
        (
            bulk(536870913),
            Some(InvalidBulkLength),
            Some(InvalidBulkLength),
        ),
        (bulk(-1), Some(InvalidBulkLength), Some(InvalidBulkLength)),
    ] {
        let text = String::from_utf8_lossy(&wire);
        let mut parser = RequestParser::default();
        let mut rest = &wire[..];
        let first = parser.parse(&mut rest, false);
        assert_eq!(first.err(), limited, "{text:?}");
        assert_eq!(parser.parse(&mut rest, true).err(), large, "{text:?}");
    }
    // the same request with and without the question in the middle of it
    let wire = multibulk(&vec!["v".repeat(20_000); 11]);
    let (mut parser, mut rest) = (RequestParser::default(), &wire[..]);
    assert_eq!(
        parser.parse(&mut rest, false),
        Err(UnauthenticatedMultibulkLength)
    );
    assert_eq!(parser.taken(), 0);
    assert_eq!(parser.parse(&mut rest, true), parse_request(&wire));
    let wire = multibulk(&["GET", &"k".repeat(20_000)]);
    let (mut parser, mut rest) = (RequestParser::default(), &wire[..]);
    assert_eq!(
        parser.parse(&mut rest, false),
        Err(UnauthenticatedBulkLength)
    );
    assert_eq!(parser.parse(&mut rest, true), parse_request(&wire));
    // an inline request has the limits of everybody
    let inline = format!("MGET{}\r\n", " k".repeat(30_000));
    assert_eq!(
        RequestParser::default().parse(&mut inline.as_bytes(), false),
        parse_request(inline.as_bytes())
    );
}
