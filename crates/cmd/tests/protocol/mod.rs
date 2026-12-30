//! protocol errors of the request parser beside those of valkey 9.2.2, for a client that is signed in
//! and for one that is not: the same texts for the same bytes, and the places where the two differ.

use valkeyraft_resp::RequestParser;

use super::*;

/// the error that valkey sends for `wire`, after the replies to the requests before it; none when the
/// connection stays open
fn theirs(mut conn: Conn, wire: &[u8]) -> Option<String> {
    let stream = conn.0.get_mut();
    stream.write_all(wire).unwrap();
    // valkey answers what it has read before it sees this end: one that waits for more just closes
    let _ = stream.shutdown(std::net::Shutdown::Write);
    stream
        .set_read_timeout(Some(Duration::from_secs(50)))
        .unwrap();
    let mut reply = Vec::new();
    if let Err(error) = conn.0.read_to_end(&mut reply) {
        // a close with unread input resets the connection
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    }
    let reply = String::from_utf8_lossy(&reply).into_owned();
    let at = reply.find("Protocol error")?;
    Some(reply[at..].trim_end().to_string())
}

fn ours(mut wire: &[u8], signed_in: bool) -> Option<String> {
    let mut parser = RequestParser::default();
    loop {
        match parser.parse(&mut wire, signed_in) {
            Ok(Some(_)) => {}
            Ok(None) => return None,
            Err(error) => return Some(error.to_string()),
        }
    }
}

fn line(prefix: &str, len: usize, end: &str) -> Vec<u8> {
    format!("{prefix}{}{end}", "1".repeat(len)).into_bytes()
}

#[test]
#[ignore = "needs docker and valkey 9.2.2 (VR_VALKEY_TEST=1)"]
fn protocol_errors_match_valkey() {
    if !enabled() {
        return;
    }
    const MAX: usize = 64 * 1024;
    let open = Valkey::start();
    let closed = start_private(&["--enable-debug-command", "yes"]);
    let password = ["CONFIG", "SET", "requirepass", "fixture-protocol"];
    assert_eq!(
        connect(closed.addr()).call(&password),
        Reply::Status("OK".into())
    );
    let bulk = |len: usize| format!("*2\r\n$3\r\nGET\r\n${len}\r\n{}\r\n", "k".repeat(len));
    let header = |len: i64| format!("*2\r\n$3\r\nGET\r\n${len}\r\n").into_bytes();
    let args = |n: usize| format!("*{n}\r\n$4\r\nMGET\r\n{}", "$1\r\nk\r\n".repeat(n - 1));
    let same: Vec<Vec<u8>> = [
        &b"PING\r\n"[..],
        b"\r\n\n  \r\n*0\r\n*-1\r\n*-5\r\nPING\r\n",
        b"PING \0\r\n",
        b"PING \"a\r\n",
        b"*x\r\n",
        b"*\r\n",
        b"* 1\r\n",
        b"*1\r",
        b"*1\n",
        b"*9\r\n",
        b"*2147483648\r\n",
        b"*-9223372036854775809\r\n",
        b"*1\r\nx\r\n",
        b"*1\r\n+PING\r\n",
        b"*1\r\n$x\r\n",
        b"*1\r\n$\r\n",
        b"*1\r\n$-1\r\n",
        b"*1\r\n$4\r\nPINGXY",
        b"*1\r\n$4\r\nPINGX",
        b"*1\r\n$4\r\nPING\rX",
        b"*1\r\n$4\r\nPING\r\n*1\r\n$536870913\r\n",
    ]
    .into_iter()
    .map(<[u8]>::to_vec)
    .chain([
        line("", MAX, ""),
        line("", MAX + 1, ""),
        line("*", MAX - 1, ""),
        line("*", MAX + 1, ""),
        line("*1\r\n$", MAX - 1, ""),
        line("*1\r\n$", MAX + 1, ""),
        // within the limits before the sign-in and just above them
        args(10).into_bytes(),
        args(11).into_bytes(),
        b"*11\r\n".to_vec(),
        bulk(16384).into_bytes(),
        bulk(16385).into_bytes(),
        header(16385),
        header(536870912),
        header(-1),
        format!("MGET{}\r\n", " k".repeat(20)).into_bytes(),
    ])
    .collect();
    for wire in &same {
        let shown = String::from_utf8_lossy(&wire[..wire.len().min(60)]);
        assert_eq!(ours(wire, true), theirs(open.conn(), wire), "{shown:?}");
        assert_eq!(
            ours(wire, false),
            theirs(connect(closed.addr()), wire),
            "before the sign-in, {shown:?}"
        );
    }

    // older than this test: the parser is stricter or laxer here, or tells an error sooner or later
    const COUNT: &str = "Protocol error: invalid multibulk length";
    const LENGTH: &str = "Protocol error: invalid bulk length";
    const CRLF: &str = "Protocol error: invalid CRLF in request";
    const DOLLAR: &str = "Protocol error: expected '$', got 'x'";
    for (wire, our, their) in [
        // at most 1048576 arguments
        (b"*1048577\r\n".to_vec(), Some(COUNT), None),
        // numbers that valkey does not print itself
        (b"*+1\r\n$4\r\nPING\r\n".to_vec(), None, Some(COUNT)),
        (b"*01\r\n$4\r\nPING\r\n".to_vec(), None, Some(COUNT)),
        (b"*-0\r\n".to_vec(), None, Some(COUNT)),
        (b"*1\r\n$+4\r\nPING\r\n".to_vec(), None, Some(LENGTH)),
        (b"*1\r\n$04\r\nPING\r\n".to_vec(), None, Some(LENGTH)),
        (b"*1\r\n$-0\r\n\r\n".to_vec(), None, Some(LENGTH)),
        // a CR without LF in a header
        (b"*1\rx\r\n".to_vec(), Some(COUNT), Some(CRLF)),
        (b"*1\rx".to_vec(), None, Some(CRLF)),
        (b"*1\r\n$4\rx\r\n".to_vec(), Some(LENGTH), Some(CRLF)),
        // the type byte before the end of its line
        (b"*1\r\nxabc".to_vec(), Some(DOLLAR), None),
        // a line over 64 KiB: valkey counts the type byte, and takes one that a read completes
        (
            line("*", MAX, ""),
            None,
            Some("Protocol error: too big mbulk count string"),
        ),
        (
            line("*1\r\n$", MAX, ""),
            None,
            Some("Protocol error: too big bulk count string"),
        ),
        (
            line("", MAX + 1, "\n"),
            Some("Protocol error: too big inline request"),
            None,
        ),
    ] {
        let shown = String::from_utf8_lossy(&wire[..wire.len().min(60)]);
        assert_eq!(ours(&wire, true).as_deref(), our, "{shown:?}");
        assert_eq!(theirs(open.conn(), &wire).as_deref(), their, "{shown:?}");
    }
}
