//! reply and command encoders appending to a `BytesMut`.

use bytes::{BufMut, BytesMut};

const CRLF: &[u8] = b"\r\n";

fn decimal(buf: &mut BytesMut, mut n: u64) {
    let mut tmp = [0u8; 20];
    let mut i = tmp.len();
    loop {
        i -= 1;
        tmp[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    buf.put_slice(&tmp[i..]);
}

fn line(buf: &mut BytesMut, prefix: u8, body: &[u8]) {
    buf.reserve(body.len() + 3);
    buf.put_u8(prefix);
    buf.put_slice(body);
    buf.put_slice(CRLF);
}

fn header(buf: &mut BytesMut, prefix: u8, n: usize) {
    buf.put_u8(prefix);
    decimal(buf, n as u64);
    buf.put_slice(CRLF);
}

/// `+s`; `s` must not contain CR or LF
pub fn simple(buf: &mut BytesMut, s: &[u8]) {
    line(buf, b'+', s);
}

/// `-msg`; `msg` carries its own error code, e.g. `ERR unknown command`
pub fn error(buf: &mut BytesMut, msg: &[u8]) {
    line(buf, b'-', msg);
}

pub fn integer(buf: &mut BytesMut, n: i64) {
    buf.put_u8(b':');
    if n < 0 {
        buf.put_u8(b'-');
    }
    decimal(buf, n.unsigned_abs());
    buf.put_slice(CRLF);
}

pub fn bulk(buf: &mut BytesMut, data: &[u8]) {
    buf.reserve(data.len() + 16);
    header(buf, b'$', data.len());
    buf.put_slice(data);
    buf.put_slice(CRLF);
}

/// null bulk: `$-1` in RESP2, `_` in RESP3
pub fn null(buf: &mut BytesMut, resp3: bool) {
    buf.put_slice(if resp3 { b"_\r\n" } else { b"$-1\r\n" });
}

pub fn array_header(buf: &mut BytesMut, n: usize) {
    header(buf, b'*', n);
}

/// header of a map with `pairs` entries: `%` in RESP3, a flattened array of 2 * pairs elements in RESP2.
/// the caller writes key and value elements alternately.
pub fn map_header(buf: &mut BytesMut, pairs: usize, resp3: bool) {
    if resp3 {
        header(buf, b'%', pairs);
    } else {
        header(buf, b'*', pairs * 2);
    }
}

/// verbatim string `=` with a 3-byte format such as `txt`; a plain bulk string in RESP2
pub fn verbatim(buf: &mut BytesMut, resp3: bool, fmt: &[u8; 3], data: &[u8]) {
    if !resp3 {
        return bulk(buf, data);
    }
    buf.reserve(data.len() + 16);
    header(buf, b'=', data.len() + 4);
    buf.put_slice(fmt);
    buf.put_u8(b':');
    buf.put_slice(data);
    buf.put_slice(CRLF);
}

/// a command as a multibulk request
pub fn command<A: AsRef<[u8]>>(buf: &mut BytesMut, args: &[A]) {
    array_header(buf, args.len());
    for a in args {
        bulk(buf, a.as_ref());
    }
}

/// the bytes that `command` appends for these arguments
pub fn command_len<A: AsRef<[u8]>>(args: &[A]) -> usize {
    let header = |n: usize| n.checked_ilog10().unwrap_or(0) as usize + 1 + 3;
    let bulk = |a: &A| header(a.as_ref().len()) + a.as_ref().len() + CRLF.len();
    header(args.len()) + args.iter().map(bulk).sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(f: impl FnOnce(&mut BytesMut)) -> Vec<u8> {
        let mut b = BytesMut::new();
        f(&mut b);
        b.to_vec()
    }

    #[test]
    fn scalars() {
        assert_eq!(enc(|b| simple(b, b"OK")), b"+OK\r\n");
        assert_eq!(enc(|b| error(b, b"ERR bad")), b"-ERR bad\r\n");
        assert_eq!(enc(|b| integer(b, 0)), b":0\r\n");
        assert_eq!(enc(|b| integer(b, -42)), b":-42\r\n");
        assert_eq!(
            enc(|b| integer(b, i64::MIN)),
            format!(":{}\r\n", i64::MIN).into_bytes()
        );
        assert_eq!(
            enc(|b| integer(b, i64::MAX)),
            format!(":{}\r\n", i64::MAX).into_bytes()
        );
        assert_eq!(enc(|b| bulk(b, b"hi")), b"$2\r\nhi\r\n");
        assert_eq!(enc(|b| bulk(b, b"")), b"$0\r\n\r\n");
    }

    #[test]
    fn nulls_and_maps() {
        assert_eq!(enc(|b| null(b, false)), b"$-1\r\n");
        assert_eq!(enc(|b| null(b, true)), b"_\r\n");
        assert_eq!(enc(|b| map_header(b, 2, true)), b"%2\r\n");
        assert_eq!(enc(|b| map_header(b, 2, false)), b"*4\r\n");
        assert_eq!(enc(|b| array_header(b, 0)), b"*0\r\n");
    }

    #[test]
    fn verbatim_and_command() {
        assert_eq!(
            enc(|b| verbatim(b, true, b"txt", b"abc")),
            b"=7\r\ntxt:abc\r\n"
        );
        assert_eq!(
            enc(|b| verbatim(b, false, b"txt", b"abc")),
            b"$3\r\nabc\r\n"
        );
        assert_eq!(
            enc(|b| command(b, &["GET", "k"])),
            b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"
        );
    }

    #[test]
    fn command_len_is_the_encoded_length() {
        for count in [0, 1, 9, 10, 100] {
            for len in [0, 1, 9, 10, 99, 100, 1000] {
                let args = vec![vec![b'x'; len]; count];
                assert_eq!(command_len(&args), enc(|b| command(b, &args)).len());
            }
        }
    }

    #[test]
    fn command_roundtrips_through_the_parser() {
        let args: [&[u8]; 3] = [b"SET", b"k", b"a\r\nb"];
        let wire = enc(|b| command(b, &args));
        let (argv, used) = crate::parse_request(&wire).unwrap().unwrap();
        assert_eq!(used, wire.len());
        assert_eq!(command_len(&args), wire.len());
        assert_eq!(argv.iter().map(|a| &a[..]).collect::<Vec<_>>(), args);
    }
}
