//! reply frame scanner for RESP2/RESP3 and helpers to cut frames apart.

use memchr::memchr;

use crate::ProtocolError;

/// position of the first CRLF in `buf`
pub(crate) fn find_crlf(buf: &[u8]) -> Option<usize> {
    let mut from = 0;
    while let Some(i) = memchr(b'\r', &buf[from..]) {
        let p = from + i;
        match buf.get(p + 1) {
            Some(b'\n') => return Some(p),
            Some(_) => from = p + 1,
            None => return None,
        }
    }
    None
}

/// what `find` finds in `line`, of which the first `seen` bytes hold nothing. `seen` is kept for the
/// next call, when `line` has more bytes behind the same ones; a CR at its end is looked at again
pub(crate) fn find_from(
    line: &[u8],
    seen: &mut usize,
    find: impl Fn(&[u8]) -> Option<usize>,
) -> Option<usize> {
    let from = *seen;
    let found = find(&line[from..]).map(|i| from + i);
    *seen = match found {
        Some(_) => 0,
        None => line.len() - usize::from(line.ends_with(b"\r")),
    };
    #[cfg(test)]
    LOOKED.with(|n| n.set(n.get() + found.map_or(line.len(), |end| end + 1) - from));
    found
}

#[cfg(test)]
thread_local! {
    /// bytes that were searched for the end of a line
    pub(crate) static LOOKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn number(digits: &[u8]) -> Result<i64, ProtocolError> {
    std::str::from_utf8(digits)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(ProtocolError::BadFrame("bad length"))
}

/// element count of an aggregate header; -1 (null) is only legal where the caller allows it
fn count(digits: &[u8], null_ok: bool) -> Result<Option<u64>, ProtocolError> {
    match number(digits)? {
        -1 if null_ok => Ok(None),
        n if n >= 0 => Ok(Some(n as u64)),
        _ => Err(ProtocolError::BadFrame("negative length")),
    }
}

/// what a buffer holds of its first reply frame
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scan {
    /// all of it: its length
    Complete(usize),
    /// a part: the frame has at least this many bytes, more than the buffer holds
    Cut(usize),
}

/// length of the first complete reply frame in `buf`: `Ok(None)` when more bytes are needed
pub fn frame_len(buf: &[u8]) -> Result<Option<usize>, ProtocolError> {
    Ok(match FrameScan::default().scan(buf)? {
        Scan::Complete(len) => Some(len),
        Scan::Cut(_) => None,
    })
}

/// the search for the end of one reply frame. it goes on where it stopped once the buffer holds more
/// of the frame, so a frame that arrives in many parts is read once.
/// covers + - : $ * _ , # ! = ( % ~ > | including nested aggregates, null bulk/array and attributes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameScan {
    pos: usize,
    /// bytes of the line at `pos` that were searched for its end
    seen: usize,
    /// where the bulk at `pos` ends, once its header was read
    end: usize,
    /// frames still to read; aggregates add their elements instead of recursing
    need: u64,
}

impl Default for FrameScan {
    fn default() -> Self {
        Self {
            pos: 0,
            seen: 0,
            end: 0,
            need: 1,
        }
    }
}

impl FrameScan {
    /// `buf` starts at the frame: the same bytes as in the last call, with more behind them
    pub fn scan(&mut self, buf: &[u8]) -> Result<Scan, ProtocolError> {
        if buf.len() < self.end {
            return Ok(Scan::Cut(self.end));
        }
        while self.need > 0 {
            let Some(&t) = buf.get(self.pos) else {
                return Ok(Scan::Cut(self.pos + 1));
            };
            if !b"+-:_,#($=!*~>%|".contains(&t) {
                return Err(ProtocolError::BadFrame("unknown type byte"));
            }
            let Some(i) = find_from(&buf[self.pos..], &mut self.seen, find_crlf) else {
                return Ok(Scan::Cut(buf.len() + 1));
            };
            let arg = &buf[self.pos + 1..self.pos + i];
            let mut next = self.pos + i + 2;
            let need = self.need - 1;
            self.need = match t {
                b'$' | b'=' | b'!' => {
                    if let Some(n) = count(arg, t == b'$')? {
                        let end = usize::try_from(n)
                            .ok()
                            .and_then(|n| next.checked_add(n)?.checked_add(2))
                            .ok_or(ProtocolError::BadFrame("length overflow"))?;
                        if buf.len() < end {
                            self.end = end;
                            return Ok(Scan::Cut(end));
                        }
                        if &buf[end - 2..end] != b"\r\n" {
                            return Err(ProtocolError::ExpectedCrlf);
                        }
                        next = end;
                    }
                    need
                }
                b'*' | b'~' | b'>' => need + count(arg, t == b'*')?.unwrap_or(0),
                b'%' => need.saturating_add(count(arg, false)?.unwrap_or(0).saturating_mul(2)),
                // an attribute precedes the value it annotates and consumes no slot itself
                b'|' => self
                    .need
                    .saturating_add(count(arg, false)?.unwrap_or(0).saturating_mul(2)),
                _ => need,
            };
            self.pos = next;
        }
        Ok(Scan::Complete(self.pos))
    }
}

/// element frames of an array frame (`*n`), borrowed from `frame`; used to cut EXEC replies.
/// a null array (`*-1`) and non-array frames are `NotArray`.
pub fn split_array(frame: &[u8]) -> Result<Vec<&[u8]>, ProtocolError> {
    split(frame, b'*')
}

/// element frames of a RESP3 push (`>n`), borrowed from `frame`; any other frame is `NotArray`
pub fn split_push(frame: &[u8]) -> Result<Vec<&[u8]>, ProtocolError> {
    split(frame, b'>')
}

fn split(frame: &[u8], kind: u8) -> Result<Vec<&[u8]>, ProtocolError> {
    if frame.first() != Some(&kind) {
        return Err(ProtocolError::NotArray);
    }
    let i = find_crlf(frame).ok_or(ProtocolError::BadFrame("truncated frame"))?;
    let Some(n) = count(&frame[1..i], true)? else {
        return Err(ProtocolError::NotArray);
    };
    let mut pos = i + 2;
    let mut out = Vec::with_capacity((n as usize).min(1024));
    for _ in 0..n {
        let len = frame_len(&frame[pos..])?.ok_or(ProtocolError::BadFrame("truncated frame"))?;
        out.push(&frame[pos..pos + len]);
        pos += len;
    }
    if pos != frame.len() {
        return Err(ProtocolError::BadFrame("trailing bytes"));
    }
    Ok(out)
}

/// payload of a complete bulk string frame; `None` for a null bulk or any other frame
pub fn parse_bulk(frame: &[u8]) -> Option<&[u8]> {
    if frame.first() != Some(&b'$') {
        return None;
    }
    let i = find_crlf(frame)?;
    let n = usize::try_from(number(&frame[1..i]).ok()?).ok()?;
    let start = i + 2;
    let end = start.checked_add(n)?;
    (frame.get(end..end.checked_add(2)?)? == b"\r\n").then(|| &frame[start..end])
}

/// value of a complete integer frame (`:n`); `None` for any other frame
pub fn parse_int(frame: &[u8]) -> Option<i64> {
    let digits = frame.strip_prefix(b":")?.strip_suffix(b"\r\n")?;
    number(digits).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn len(buf: &[u8]) -> Option<usize> {
        frame_len(buf).unwrap()
    }

    #[test]
    fn scalar_types() {
        for f in [
            &b"+OK\r\n"[..],
            b"-ERR x\r\n",
            b":-12\r\n",
            b"$-1\r\n",
            b"$0\r\n\r\n",
            b"$5\r\nab\r\nc\r\n",
            b"_\r\n",
            b",3.14\r\n",
            b"#t\r\n",
            b"!5\r\nERR x\r\n",
            b"=8\r\ntxt:abcd\r\n",
            b"(12345678901234567890\r\n",
            b"*-1\r\n",
            b"*0\r\n",
        ] {
            assert_eq!(len(f), Some(f.len()), "{:?}", String::from_utf8_lossy(f));
            assert_eq!(len(&f[..f.len() - 1]), None);
        }
    }

    #[test]
    fn nested_and_trailing_bytes() {
        let f = b"*3\r\n*2\r\n:1\r\n$-1\r\n%1\r\n+k\r\n~2\r\n:1\r\n:2\r\n>1\r\n+p\r\n";
        assert_eq!(len(f), Some(f.len()));
        let mut more = f.to_vec();
        more.extend_from_slice(b"+extra\r\n");
        assert_eq!(len(&more), Some(f.len()));
    }

    #[test]
    fn attribute_precedes_value() {
        let f = b"|1\r\n+ttl\r\n:5\r\n+value\r\n";
        assert_eq!(len(f), Some(f.len()));
        assert_eq!(len(&f[..f.len() - 2]), None);
    }

    #[test]
    fn bad_frames() {
        assert!(frame_len(b"?x\r\n").is_err());
        assert!(frame_len(b"$-2\r\n").is_err());
        assert!(frame_len(b"*x\r\n").is_err());
        assert!(frame_len(b"%-1\r\n").is_err());
        assert_eq!(len(b"$9223372036854775807\r\n"), None);
        assert_eq!(len(b""), None);
    }

    /// a reader can allocate for a large payload as soon as it knows its length
    #[test]
    fn a_cut_frame_tells_how_much_is_missing() {
        for (cut, least) in [
            (&b""[..], 1),
            (b">3\r\n$7\r\nmess", 17),
            (b">3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$1000\r\n", 1033),
            (b"*2\r\n:1\r\n", 9),
            (b"*2\r\n:1", 7),
        ] {
            assert_eq!(
                FrameScan::default().scan(cut),
                Ok(Scan::Cut(least)),
                "{cut:?}"
            );
        }
        assert_eq!(
            FrameScan::default().scan(b":1\r\n+x"),
            Ok(Scan::Complete(4))
        );
    }

    /// a line that grows is searched once, and the rest of a frame is not searched again, nor is the
    /// length of a bulk while its payload arrives
    #[test]
    fn the_work_for_a_growing_frame_is_linear() {
        let line = format!("+{}\r\n", "x".repeat(60_000)).into_bytes();
        let elements = [b"*9000\r\n".to_vec(), b"$1\r\na\r\n".repeat(9_000)].concat();
        let payload = format!("*2\r\n$60000\r\n{}\r\n:1\r\n", "x".repeat(60_000)).into_bytes();
        for frame in [line, elements, payload] {
            let mut scan = FrameScan::default();
            LOOKED.with(|n| n.set(0));
            for cut in 0..frame.len() {
                assert!(matches!(scan.scan(&frame[..cut]), Ok(Scan::Cut(_))));
            }
            assert_eq!(scan.scan(&frame), Ok(Scan::Complete(frame.len())));
            let looked = LOOKED.with(|n| n.get());
            assert!(
                (1..=5 * frame.len()).contains(&looked),
                "{looked} of {}",
                frame.len()
            );
        }
    }

    #[test]
    fn push_elements() {
        assert_eq!(
            split_push(b">2\r\n$1\r\na\r\n:1\r\n").unwrap(),
            [&b"$1\r\na\r\n"[..], b":1\r\n"]
        );
        assert_eq!(split_push(b"*0\r\n"), Err(ProtocolError::NotArray));
    }

    #[test]
    fn split_exec_reply() {
        let f = b"*3\r\n+OK\r\n-ERR no\r\n*2\r\n:1\r\n$1\r\na\r\n";
        let parts = split_array(f).unwrap();
        assert_eq!(
            parts,
            vec![&b"+OK\r\n"[..], b"-ERR no\r\n", b"*2\r\n:1\r\n$1\r\na\r\n"]
        );
        assert_eq!(split_array(b"*0\r\n").unwrap(), Vec::<&[u8]>::new());
        assert_eq!(
            split_array(b"*-1\r\n").unwrap_err(),
            ProtocolError::NotArray
        );
        assert_eq!(split_array(b"_\r\n").unwrap_err(), ProtocolError::NotArray);
        assert_eq!(
            split_array(b"-EXECABORT x\r\n").unwrap_err(),
            ProtocolError::NotArray
        );
        assert!(split_array(b"*2\r\n:1\r\n").is_err());
        assert!(split_array(b"*1\r\n:1\r\n:2\r\n").is_err());
    }

    #[test]
    fn bulk_payload() {
        assert_eq!(parse_bulk(b"$3\r\nabc\r\n"), Some(&b"abc"[..]));
        assert_eq!(parse_bulk(b"$-1\r\n"), None);
        assert_eq!(parse_bulk(b"+OK\r\n"), None);
        assert_eq!(parse_bulk(b"$3\r\nab"), None);
        assert_eq!(parse_bulk(b"$3\r\nabc"), None);
        assert_eq!(parse_bulk(b"$3\r\nabcXY"), None);
    }

    #[test]
    fn bulk_frames_must_end_with_crlf() {
        for f in [
            &b"$3\r\nabcXY"[..],
            b"=4\r\ntxt:\n\r",
            b"!1\r\nxab",
            b"*1\r\n$1\r\na\r\r",
        ] {
            assert_eq!(frame_len(f), Err(ProtocolError::ExpectedCrlf), "{f:?}");
        }
        assert!(split_array(b"*1\r\n$1\r\naXY").is_err());
    }
}
