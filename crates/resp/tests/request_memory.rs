//! what `RequestParser::parse_within` says about its memory, against an allocator that counts.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use valkeyraft_resp::{ProtocolError, RequestParser, parse_request};

struct Counting;

thread_local! {
    /// bytes in use, and the most of them since it was set
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
    /// what glibc takes besides for those in use that can be pages of their own
    static PAGES: Cell<isize> = const { Cell::new(0) };
    /// the most of both together since it was set
    static WHOLE: Cell<isize> = const { Cell::new(0) };
}

/// what glibc takes for it
fn block(layout: Layout) -> isize {
    ((layout.size() + 8).next_multiple_of(16).max(32)) as isize
}

/// how much larger pages of its own are
fn pages(layout: Layout) -> isize {
    match block(layout) {
        ..131_072 => 0,
        block => (block as usize + 8).next_multiple_of(4096) as isize - block,
    }
}

// realloc is that of the trait: a new place, a copy and the end of the old place
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.set(LIVE.get() + block(layout));
        PEAK.set(PEAK.get().max(LIVE.get()));
        PAGES.set(PAGES.get() + pages(layout));
        WHOLE.set(WHOLE.get().max(LIVE.get() + PAGES.get()));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        LIVE.set(LIVE.get() - block(layout));
        PAGES.set(PAGES.get() - pages(layout));
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

fn multibulk(count: usize, arg: &[u8]) -> Vec<u8> {
    let mut wire = format!("*{count}\r\n").into_bytes();
    for _ in 0..count {
        wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        wire.extend_from_slice(arg);
        wire.extend_from_slice(b"\r\n");
    }
    wire
}

fn requests() -> Vec<(&'static str, Vec<u8>)> {
    let inline = |arg: &str, count| (arg.repeat(count) + "\r\n").into_bytes();
    vec![
        ("a small one", multibulk(3, b"key")),
        ("tiny arguments", multibulk(100_000, b"k")),
        ("empty arguments", multibulk(100_000, b"")),
        ("one large argument", multibulk(1, &vec![b'v'; 3 << 20])),
        (
            "arguments over many reads",
            multibulk(9, &vec![b'v'; 50_001]),
        ),
        ("a short line", inline("PING", 1)),
        ("a line of tiny arguments", inline("a ", 32_000)),
        ("a line of pairs", inline("ab ", 20_000)),
        (
            "a line of middle arguments",
            inline("0123456789abcdefg ", 3_000),
        ),
        ("a line of one argument", inline("v", 64_000)),
        ("a quoted line", inline("\"a b\" ", 9_000)),
    ]
}

/// the bytes in use never pass what `grant` allowed last, and at the end of each call they are what stands
/// beside the result. where glibc gives large blocks pages of their own that is a 32nd part more at most
#[test]
fn no_byte_is_taken_before_it_was_asked_for() {
    for (name, wire) in requests() {
        for step in [100, 8192, wire.len()] {
            let mut parser = RequestParser::default();
            let mut rest = &wire[..];
            let mut arrived = 0;
            let mut done = None;
            let start = LIVE.get();
            let paged = start + PAGES.get();
            while done.is_none() {
                assert!(arrived < wire.len(), "{name}: not whole");
                arrived = (arrived + step).min(wire.len());
                let taken = wire.len() - rest.len();
                let mut input = &wire[taken..arrived];
                let before = input.len();
                let mut allowed = LIVE.get() - start;
                PEAK.set(LIVE.get());
                WHOLE.set(LIVE.get() + PAGES.get());
                let mut check = |bytes: usize| {
                    let peak = PEAK.get() - start;
                    assert!(
                        peak <= allowed,
                        "{name}, reads of {step}: {peak} > {allowed}"
                    );
                    let whole = WHOLE.get() - paged;
                    assert!(whole <= allowed + allowed / 32, "{name}: {whole}");
                    allowed = bytes as isize;
                    PEAK.set(LIVE.get());
                    WHOLE.set(LIVE.get() + PAGES.get());
                    true
                };
                let (parsed, held) = parser.parse_within(&mut input, true, &mut check);
                check(held);
                done = parsed.unwrap();
                rest = &rest[before - input.len()..];
                assert_eq!(LIVE.get() - start, held as isize, "{name}, reads of {step}");
            }
            drop(done);
            assert_eq!(LIVE.get(), start, "{name}");
        }
    }
}

/// an error takes nothing out of the count: what the parser holds then stands beside it too
#[test]
fn an_error_tells_what_is_held() {
    use ProtocolError::*;
    let long = "0".repeat(70_000);
    let args = "*4\r\n$1000\r\n".to_owned() + &"v".repeat(1000) + "\r\n$3\r\nkey\r\n";
    let part = args.clone() + "$9\r\n1234567";
    for (before, fault, error) in [
        (&args[..], "+", ExpectedDollar('+')),
        (&args, &(String::from("$") + &long), TooBigBulkCount),
        (&args, "$-1\r\n", InvalidBulkLength),
        (&args, "$16385\r\n", UnauthenticatedBulkLength),
        (&part, "89xx", InvalidCrlf),
        ("", &(String::from("*") + &long), TooBigMbulkCount),
        ("", "*x\r\n", InvalidMultibulkLength),
        ("", "*11\r\n", UnauthenticatedMultibulkLength),
        ("", &long, TooBigInline),
        ("", &(long.clone() + "\n"), TooBigInline),
        ("", "GET a\0b\n", InlineNul),
        ("", "SET key \"value\n", UnbalancedQuotes),
    ] {
        let mut parser = RequestParser::default();
        let start = LIVE.get();
        let mut parse = |wire: &str| {
            let (parsed, held) = parser.parse_within(&mut wire.as_bytes(), false, &mut |_| true);
            assert_eq!(LIVE.get() - start, held as isize, "{error:?}");
            (parsed, held)
        };
        let (waits, held) = parse(before);
        assert_eq!(waits, Ok(None));
        assert_eq!(held > 1000, !before.is_empty(), "{error:?}");
        assert_eq!(parse(fault), (Err(error.clone()), held));
    }
}

/// a refusal at any question takes nothing and loses nothing, and the request goes on when there is room
#[test]
fn a_refused_request_goes_on_where_it_stood() {
    for (name, wire) in requests() {
        let whole = parse_request(&wire).unwrap().unwrap();
        for refused in 0..12 {
            let mut parser = RequestParser::default();
            let (mut from, mut to, mut questions) = (0, 0, 0);
            let parsed = loop {
                let mut input = &wire[from..to];
                let before = input.len();
                let first = questions;
                let parsed = parser.parse_within(&mut input, true, &mut |_| {
                    questions += 1;
                    questions != refused + 1
                });
                from += before - input.len();
                let parsed = parsed.0.unwrap();
                if (first..questions).contains(&refused) {
                    // it was the last one of its call
                    assert_eq!(questions, refused + 1, "{name}");
                    assert!(parsed.is_none(), "{name}");
                    continue;
                }
                match parsed {
                    Some(parsed) => break parsed,
                    None => {
                        assert!(to < wire.len(), "{name}: it does not go on");
                        to = (to + 20_000).min(wire.len());
                    }
                }
            };
            assert!(parsed == whole, "{name}, question {refused}");
        }
    }
}
