//! incremental parser for client requests: RESP multibulk arrays and inline commands.

use bytes::Bytes;
use memchr::memchr;

use crate::{
    ProtocolError,
    frame::{find_crlf, find_from},
};

/// largest bulk argument, like valkey's proto-max-bulk-len default
pub const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;
/// largest argument count of one request
pub const MAX_ARGS: i64 = 1024 * 1024;
/// longest inline request or header line
const MAX_LINE: usize = 64 * 1024;
/// what valkey takes from a client that is not signed in: arguments of one request, and the length of
/// one (9.2.2, parseMultibulk)
const UNAUTHENTICATED_ARGS: i64 = 10;
const UNAUTHENTICATED_BULK_LEN: i64 = 16 * 1024;

/// parses one request from the start of `buf`, without the limits of a client that is not signed in.
/// `Ok(None)` means more bytes are needed; `Ok(Some((argv, consumed)))` is a full request.
/// an empty argv (blank inline line, null or empty multibulk) is consumed and must be ignored by the caller.
/// for a buffer that still grows take a `RequestParser`: this starts at the first byte each time.
pub fn parse_request(buf: &[u8]) -> Result<Option<(Vec<Bytes>, usize)>, ProtocolError> {
    RequestParser::default().parse(&mut &buf[..], true)
}

/// a request and its length on the wire, None while it is not whole
type Parsed = Result<Option<(Vec<Bytes>, usize)>, ProtocolError>;

/// the place in a request that arrives in parts. what was understood is taken out of the buffer, so
/// no byte is looked at twice, however the reads cut the request, and between two calls the buffer
/// holds at most a line without its end or the first byte of a CRLF.
/// an argument is a copy of its own bytes: it keeps neither the buffer nor its neighbours alive.
/// memory grows with what has arrived, never with a number that the client announced.
#[derive(Debug, Default)]
pub struct RequestParser {
    /// bytes of the request that were taken out of the buffer
    taken: usize,
    /// bytes of the line at the start of the buffer that were searched for its end
    seen: usize,
    /// arguments still to come; 0 before the header of a multibulk
    missing: usize,
    argv: Vec<Bytes>,
    /// what the arguments in `argv` take of the memory besides their places in it
    args: usize,
    /// length of the argument in hand, once its header was read
    bulk: Option<usize>,
    /// what has arrived of that argument, when it is not whole in the buffer
    part: Vec<u8>,
}

impl RequestParser {
    /// goes on with `buf`, which holds what the last call left of it and more behind that, and takes
    /// out of it what it has understood. the result is that of `parse_request`; after a request the
    /// parser stands at the start of the next one.
    ///
    /// without `large` the limits are those of a client that is not signed in. the two errors for them
    /// leave the header in the buffer: called again with `large`, the parser goes on.
    pub fn parse(
        &mut self,
        buf: &mut &[u8],
        large: bool,
    ) -> Result<Option<(Vec<Bytes>, usize)>, ProtocolError> {
        self.parse_within(buf, large, &mut |_| true).0
    }

    /// `parse` with a say in the memory. before the parser allocates for the request it asks `grant`
    /// whether the request may hold so many bytes in all, both places where a list moves to a larger one.
    /// after a refusal nothing more is allocated and the result is `Ok(None)`, as if bytes were missing.
    /// beside the result, whatever it is, stands what the request holds now: in the parser, or in the
    /// arguments that were handed out.
    pub fn parse_within(
        &mut self,
        buf: &mut &[u8],
        large: bool,
        grant: &mut dyn FnMut(usize) -> bool,
    ) -> (Parsed, usize) {
        let whole = self.advance(buf, large, grant);
        let held = self.held();
        let request = whole.map(|whole| {
            whole.then(|| {
                let done = std::mem::take(self);
                (done.argv, done.taken)
            })
        });
        (request, held)
    }

    /// false while the request is not whole
    fn advance(
        &mut self,
        buf: &mut &[u8],
        large: bool,
        grant: &mut dyn FnMut(usize) -> bool,
    ) -> Result<bool, ProtocolError> {
        if self.missing == 0 {
            let whole = match buf.first() {
                None => false,
                Some(b'*') => self.multibulk(buf, large)?,
                Some(_) => self.inline(buf, grant)?,
            };
            if !whole {
                return Ok(false);
            }
        }
        while self.missing > 0 {
            if !self.argument(buf, large, grant)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// what the request in hand takes of the memory
    fn held(&self) -> usize {
        block(self.argv.capacity() * size_of::<Bytes>()) + self.args + block(self.part.capacity())
    }

    /// bytes of the request in hand that are no longer in the buffer
    pub fn taken(&self) -> usize {
        self.taken
    }

    fn take<'a>(&mut self, buf: &mut &'a [u8], len: usize) -> &'a [u8] {
        let (taken, rest) = buf.split_at(len);
        *buf = rest;
        self.taken += len;
        taken
    }

    /// reads an inline request; false while its line has no end
    fn inline(
        &mut self,
        buf: &mut &[u8],
        grant: &mut dyn FnMut(usize) -> bool,
    ) -> Result<bool, ProtocolError> {
        let Some(nl) = find_from(buf, &mut self.seen, |line| memchr(b'\n', line)) else {
            return if buf.len() > MAX_LINE {
                Err(ProtocolError::TooBigInline)
            } else {
                Ok(false)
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
        // what the arguments take exactly, before the first of them is made
        let (mut rest, mut count, mut args) = (line, 0, 0);
        while let Some(len) = next_len(&mut rest)? {
            count += 1;
            args += block(len);
        }
        if !grant(block(count * size_of::<Bytes>()) + args) {
            return Ok(false);
        }
        self.argv = split_args(line, count)?;
        self.args = args;
        self.take(buf, nl + 1);
        Ok(true)
    }

    /// reads the header of a multibulk; false while its line has no end
    fn multibulk(&mut self, buf: &mut &[u8], large: bool) -> Result<bool, ProtocolError> {
        let Some((n, line)) = self.header(buf, ProtocolError::TooBigMbulkCount)? else {
            return Ok(false);
        };
        // valkey's order: a number it can hold, then the limit before the sign-in
        let n = n
            .filter(|n| *n <= i64::from(i32::MAX))
            .ok_or(ProtocolError::InvalidMultibulkLength)?;
        if !large && n > UNAUTHENTICATED_ARGS {
            return Err(ProtocolError::UnauthenticatedMultibulkLength);
        }
        if n > MAX_ARGS {
            return Err(ProtocolError::InvalidMultibulkLength);
        }
        self.take(buf, line);
        self.missing = n.max(0) as usize;
        Ok(true)
    }

    /// reads the next argument; false while it is not whole
    fn argument(
        &mut self,
        buf: &mut &[u8],
        large: bool,
        grant: &mut dyn FnMut(usize) -> bool,
    ) -> Result<bool, ProtocolError> {
        let len = match self.bulk {
            Some(len) => len,
            None => {
                match buf.first() {
                    None => return Ok(false),
                    Some(b'$') => {}
                    Some(&t) => return Err(ProtocolError::ExpectedDollar(t as char)),
                }
                let Some((n, line)) = self.header(buf, ProtocolError::TooBigBulkCount)? else {
                    return Ok(false);
                };
                let n = n
                    .filter(|n| (0..=MAX_BULK_LEN).contains(n))
                    .ok_or(ProtocolError::InvalidBulkLength)?;
                if !large && n > UNAUTHENTICATED_BULK_LEN {
                    return Err(ProtocolError::UnauthenticatedBulkLength);
                }
                self.take(buf, line);
                *self.bulk.insert(n as usize)
            }
        };
        let rest = len - self.part.len();
        let held = self.held();
        if buf.len() < rest + 2 {
            let arrived = rest.min(buf.len());
            if reserve(&mut self.part, arrived, rest, held, grant) {
                let arrived = self.take(buf, arrived);
                self.part.extend_from_slice(arrived);
            }
            return Ok(false);
        }
        if buf[rest..rest + 2] != *b"\r\n" {
            return Err(ProtocolError::InvalidCrlf);
        }
        // the place in the list first: after a refusal the argument is still in the buffer
        if !reserve(&mut self.argv, 1, self.missing, held, grant) {
            return Ok(false);
        }
        let held = self.held();
        let arg = if self.part.is_empty() {
            if !grant(held + block(len)) {
                return Ok(false);
            }
            Bytes::copy_from_slice(&self.take(buf, rest + 2)[..rest])
        } else {
            if !reserve(&mut self.part, rest, rest, held, grant) {
                return Ok(false);
            }
            let last = &self.take(buf, rest + 2)[..rest];
            self.part.extend_from_slice(last);
            std::mem::take(&mut self.part).into()
        };
        self.args += block(len);
        self.argv.push(arg);
        self.bulk = None;
        self.missing -= 1;
        Ok(true)
    }

    /// the number in the header line at the start of `buf`, None when it is none, and the length of
    /// that line; nothing while the line has no end
    fn header(
        &mut self,
        buf: &[u8],
        too_big: ProtocolError,
    ) -> Result<Option<(Option<i64>, usize)>, ProtocolError> {
        match find_from(&buf[1..], &mut self.seen, find_crlf) {
            Some(i) => Ok(Some((number(&buf[1..=i]), i + 3))),
            None if buf.len() - 1 > MAX_LINE => Err(too_big),
            None => Ok(None),
        }
    }
}

/// room for `more` items in a list that gets `rest` more in all. it grows by doubling and ends with
/// no room to spare. false when `grant` refuses it beside the `held` bytes of now, the old place among
/// them
fn reserve<T>(
    list: &mut Vec<T>,
    more: usize,
    rest: usize,
    held: usize,
    grant: &mut dyn FnMut(usize) -> bool,
) -> bool {
    if list.capacity() - list.len() < more {
        let room = more.max(list.len()).max(16).min(rest);
        if !grant(held + block((list.len() + room) * size_of::<T>())) {
            return false;
        }
        list.reserve_exact(room);
    }
    true
}

/// what glibc takes for an allocation of `bytes`: a header of 8, steps of 16 and at least 32. a block of
/// 128 KiB or more can be pages of its own, and then it is up to 4 KiB larger than this (decisions B4)
pub const fn block(bytes: usize) -> usize {
    match (bytes + 8).next_multiple_of(16) {
        _ if bytes == 0 => 0,
        16 => 32,
        chunk => chunk,
    }
}

/// the arguments of an inline line that has `count` of them, each in a place of its own length
fn split_args(line: &[u8], count: usize) -> Result<Vec<Bytes>, ProtocolError> {
    let mut argv = Vec::with_capacity(count);
    let mut rest = line;
    let mut ahead = line;
    while let Some(len) = next_len(&mut ahead)? {
        let mut arg = Vec::with_capacity(len);
        next_arg(&mut rest, &mut |c| arg.push(c))?;
        argv.push(Bytes::from(arg));
    }
    Ok(argv)
}

/// the length of the next argument of `line`, None at the end. `line` goes on behind it
fn next_len(line: &mut &[u8]) -> Result<Option<usize>, ProtocolError> {
    let mut len = 0;
    let found = next_arg(line, &mut |_| len += 1)?;
    Ok(found.then_some(len))
}

/// gives the bytes of the next argument of `line` to `out`, false at the end. `line` goes on behind it.
/// valkey 9.2.2 sdsnsplitargs: blanks (C isspace) separate arguments; double quotes decode
/// \xHH and \n \r \t \b \a (any other escaped byte stands for itself), single quotes only \';
/// an escape that would reach the end of the line is taken literally; a closing quote does not
/// end the argument; space, tab, CR and LF end an unquoted argument. valkey reads a literal byte
/// as a signed char and drops one that reads as -1, so a raw 0xff byte is dropped as on the
/// pinned amd64 image (an unsigned-char build such as arm64 keeps it); the \xff escape yields 255.
/// a port from sds.c of 9.2.2 (BSD-3-Clause, LICENSE-VALKEY)
fn next_arg<F: FnMut(u8)>(line: &mut &[u8], out: &mut F) -> Result<bool, ProtocolError> {
    #[derive(PartialEq)]
    enum Quote {
        None,
        Double,
        Single,
    }
    let blank = |c: u8| c.is_ascii_whitespace() || c == 0x0b;
    let hex = |c: u8| (c as char).to_digit(16);
    let mut p = 0;
    while p < line.len() && blank(line[p]) {
        p += 1;
    }
    if p == line.len() {
        return Ok(false);
    }
    let literal = |out: &mut F, c: u8| {
        if c != 0xff {
            out(c);
        }
    };
    let mut quote = Quote::None;
    while p < line.len() {
        let c = line[p];
        let rest = line.len() - p;
        match quote {
            Quote::Double if c == b'\\' && rest > 4 && line[p + 1] == b'x' => {
                match (hex(line[p + 2]), hex(line[p + 3])) {
                    (Some(h), Some(l)) => {
                        out((h * 16 + l) as u8);
                        p += 4;
                    }
                    _ => {
                        out(b'x');
                        p += 2;
                    }
                }
            }
            Quote::Double if c == b'\\' && rest > 2 => {
                literal(
                    out,
                    match line[p + 1] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 0x08,
                        b'a' => 0x07,
                        other => other,
                    },
                );
                p += 2;
            }
            Quote::Single if c == b'\\' && rest > 2 && line[p + 1] == b'\'' => {
                out(b'\'');
                p += 2;
            }
            Quote::Double if c == b'"' => {
                quote = Quote::None;
                p += 1;
            }
            Quote::Single if c == b'\'' => {
                quote = Quote::None;
                p += 1;
            }
            Quote::Double | Quote::Single => {
                literal(out, c);
                p += 1;
            }
            Quote::None => {
                p += 1;
                match c {
                    b' ' | b'\n' | b'\r' | b'\t' => break,
                    b'"' => quote = Quote::Double,
                    b'\'' => quote = Quote::Single,
                    _ => literal(out, c),
                }
            }
        }
    }
    if quote != Quote::None {
        return Err(ProtocolError::UnbalancedQuotes);
    }
    *line = &line[p..];
    Ok(true)
}

fn number(digits: &[u8]) -> Option<i64> {
    std::str::from_utf8(digits).ok()?.parse().ok()
}

#[cfg(test)]
mod growing;

#[cfg(test)]
mod tests {
    use super::*;

    fn req(buf: &[u8]) -> Result<Option<(Vec<Bytes>, usize)>, ProtocolError> {
        parse_request(buf)
    }

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn argv(items: &[&str]) -> Vec<Bytes> {
        items
            .iter()
            .map(|s| Bytes::copy_from_slice(s.as_bytes()))
            .collect()
    }

    #[test]
    fn multibulk_full_and_every_prefix() {
        let wire = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\nv\r\nx\r\n";
        assert_eq!(
            req(wire).unwrap(),
            Some((argv(&["SET", "k", "v\r\nx"]), wire.len()))
        );
        for cut in 0..wire.len() {
            assert_eq!(req(&wire[..cut]).unwrap(), None, "prefix {cut}");
        }
    }

    #[test]
    fn pipelined_requests_report_consumed() {
        let wire = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";
        let (a, used) = req(wire).unwrap().unwrap();
        assert_eq!((a, used), (argv(&["PING"]), 14));
    }

    #[test]
    fn binary_and_empty_bulk() {
        let wire = b"*2\r\n$0\r\n\r\n$2\r\n\x00\xff\r\n";
        let (a, _) = req(wire).unwrap().unwrap();
        assert_eq!(a, vec![Bytes::new(), Bytes::from_static(b"\x00\xff")]);
    }

    #[test]
    fn inline_split() {
        assert_eq!(
            req(b"SET  k\tv\r\n").unwrap(),
            Some((argv(&["SET", "k", "v"]), 10))
        );
        assert_eq!(req(b"PING\n").unwrap(), Some((argv(&["PING"]), 5)));
        assert_eq!(req(b"PIN").unwrap(), None);
        assert_eq!(req(b"\r\n").unwrap(), Some((vec![], 2)));
    }

    /// valkey 9.2.2 sdsnsplitargs (probed on the image): quotes group, escapes decode
    #[test]
    fn inline_quotes_and_escapes() {
        let split = |line: &[u8]| req(line).unwrap().unwrap().0;
        assert_eq!(
            split(b"DEL \"customer active records\"\r\n"),
            argv(&["DEL", "customer active records"])
        );
        assert_eq!(split(b"RPUSH l \"\" a\r\n"), argv(&["RPUSH", "l", "", "a"]));
        // \v and \f are skipped between arguments but do not end one
        assert_eq!(
            split(b"SET \x0b\x0c k a\x0bb\n"),
            argv(&["SET", "k", "a\x0bb"])
        );
        assert_eq!(split(b"SET k a\"b c\"\n"), argv(&["SET", "k", "ab c"]));
        assert_eq!(
            split(b"SET k \"\\x41\\n\\t\\q\\\\\\\"\\xzz\\xAf\\x4\"\n"),
            [b("SET"), b("k"), Bytes::from_static(b"A\n\tq\\\"xzz\xafx4")]
        );
        assert_eq!(
            split(b"SET 'it\\'s' 'a\\nb'\n"),
            argv(&["SET", "it's", "a\\nb"])
        );
        assert_eq!(
            split(b"SET k \"\\r\\b\\a\"\n"),
            argv(&["SET", "k", "\r\x08\x07"])
        );
        // a closing quote does not end the argument (9.2.2 keeps parsing the same token)
        assert_eq!(split(b"SET \"a\"b 'c'd\n"), argv(&["SET", "ab", "cd"]));
        assert_eq!(
            split(b"SET \"v\\\"\"x 'v\\''\n"),
            argv(&["SET", "v\"x", "v'"])
        );
        // an escape that would reach the end of the line is literal: the quote still closes
        assert_eq!(split(b"SET k \"a\\\"\n"), argv(&["SET", "k", "a\\"]));
        // one CR before the LF belongs to the line ending, another one ends the argument
        assert_eq!(req(b"GET x\r\r\n").unwrap(), Some((argv(&["GET", "x"]), 8)));
        assert_eq!(split(b"GET \"x\r\"\r\n"), argv(&["GET", "x\r"]));
        // a raw 0xff byte reads as the char -1 on the amd64 image and is dropped wherever it is
        // taken literally; the \xff escape keeps it, other high bytes stay
        assert_eq!(
            split(b"SET a\xffb \"c\xffd\" \"e\\\xfff\" 'g\xffh' \xff \"\\xff\" \x80\xfe\n"),
            [
                b("SET"),
                b("ab"),
                b("cd"),
                b("ef"),
                b("gh"),
                Bytes::new(),
                Bytes::from_static(b"\xff"),
                Bytes::from_static(b"\x80\xfe"),
            ]
        );
    }

    #[test]
    fn inline_quote_and_nul_errors() {
        for line in [
            b"SET k \"v\n".as_slice(),
            b"SET k 'v\n",
            b"SET k v\"\n",
            b"SET k \"v\\\" x\n",
            b"SET k 'v\\' x\n",
        ] {
            assert_eq!(
                req(line).unwrap_err(),
                ProtocolError::UnbalancedQuotes,
                "{line:?}"
            );
        }
        assert_eq!(
            req(b"SET k \"v\n").unwrap_err().to_string(),
            "Protocol error: unbalanced quotes in request"
        );
        assert_eq!(
            req(b"SET k a\0b\r\n").unwrap_err(),
            ProtocolError::InlineNul
        );
        assert_eq!(
            req(b"SET k \"\\x00\"\n").unwrap().unwrap().0[2],
            b"\0".as_slice()
        );
    }

    #[test]
    fn null_and_empty_multibulk_are_consumed_empty() {
        assert_eq!(req(b"*0\r\n").unwrap(), Some((vec![], 4)));
        assert_eq!(req(b"*-1\r\n").unwrap(), Some((vec![], 5)));
    }

    #[test]
    fn protocol_errors() {
        assert_eq!(
            req(b"*x\r\n").unwrap_err(),
            ProtocolError::InvalidMultibulkLength
        );
        assert_eq!(
            req(b"*1048577\r\n").unwrap_err(),
            ProtocolError::InvalidMultibulkLength
        );
        assert_eq!(
            req(b"*1\r\n+a\r\n").unwrap_err(),
            ProtocolError::ExpectedDollar('+')
        );
        assert_eq!(
            req(b"*1\r\n$-1\r\n").unwrap_err(),
            ProtocolError::InvalidBulkLength
        );
        assert_eq!(
            req(b"*1\r\n$536870913\r\n").unwrap_err(),
            ProtocolError::InvalidBulkLength
        );
        assert_eq!(
            req(b"*1\r\n$abc\r\n").unwrap_err().to_string(),
            "Protocol error: invalid bulk length"
        );
        let long = vec![b'a'; MAX_LINE + 1];
        assert_eq!(req(&long).unwrap_err(), ProtocolError::TooBigInline);
        let mut mb = b"*".to_vec();
        mb.extend(vec![b'1'; MAX_LINE + 1]);
        assert_eq!(req(&mb).unwrap_err(), ProtocolError::TooBigMbulkCount);
    }

    #[test]
    fn bulk_must_end_with_crlf() {
        assert_eq!(
            req(b"*1\r\n$3\r\nabcXY").unwrap_err(),
            ProtocolError::InvalidCrlf
        );
        assert_eq!(
            req(b"*2\r\n$1\r\na\r\n$1\r\nb\n\r").unwrap_err(),
            ProtocolError::InvalidCrlf
        );
        assert_eq!(req(b"*1\r\n$3\r\nabc\r").unwrap(), None);
    }

    #[test]
    fn expected_dollar_text() {
        assert_eq!(
            req(b"*1\r\nx\r\n").unwrap_err().to_string(),
            "Protocol error: expected '$', got 'x'"
        );
    }
}
