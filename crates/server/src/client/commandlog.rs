//! SLOWLOG GET and COMMANDLOG GET (docs/decisions.md B6). the backend logs every command it runs:
//! the proxy's own ones on its reserved keys, and what a client named to ACL DRYRUN. valkey itself
//! hides the arguments of ACL SETUSER and AUTH only, so the origin hides the rest before a client sees
//! an entry: what `redact` hides, and every argument behind the first one that begins with `__vr:`,
//! whoever sent the command. every entry keeps its place, so counts and ids stay valkey's.

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use valkeyraft_cmd::{acl::REDACTED, redact};
use valkeyraft_resp::{encode, parse_bulk, parse_int, split_array};

use super::{Session, error};

/// the prefix of the keys and channels of the proxy on its backend
const RESERVED: &[u8] = b"__vr:";

/// SLOWLOG GET or COMMANDLOG GET
pub(super) fn shows(argv: &[Bytes]) -> bool {
    let is = |j: usize, name: &[u8]| argv.get(j).is_some_and(|a| a.eq_ignore_ascii_case(name));
    (is(0, b"slowlog") || is(0, b"commandlog")) && is(1, b"get")
}

impl Session {
    /// the log of the local backend without its secrets. it is read when the command arrives, also
    /// inside EXEC, and never on a pinned connection, whose replies pass unread
    pub(super) async fn command_log(&self, argv: Vec<Bytes>) -> Result<Bytes> {
        let reply = self.backend_read(argv, self.resp3).await?;
        if reply.first() == Some(&b'-') {
            return Ok(reply);
        }
        Ok(redacted(&reply).unwrap_or_else(|| error("ERR unreadable command log of the backend")))
    }
}

/// the reply with the arguments of each entry redacted; None for a reply that is not of valkey 9.2.2's
/// shape (commandlogGetReply)
fn redacted(reply: &[u8]) -> Option<Bytes> {
    let entries = split_array(reply).ok()?;
    let mut buf = BytesMut::new();
    encode::array_header(&mut buf, entries.len());
    for entry in entries {
        // id, time, duration or size, arguments, client address, client name
        let fields = split_array(entry).ok()?;
        let [id, time, value, args, address, name] = fields[..] else {
            return None;
        };
        let numbers = [id, time, value].map(parse_int);
        if numbers.contains(&None) || parse_bulk(address).is_none() || parse_bulk(name).is_none() {
            return None;
        }
        let args: Vec<Bytes> = split_array(args)
            .ok()?
            .into_iter()
            .map(|arg| parse_bulk(arg).map(Bytes::copy_from_slice))
            .collect::<Option<_>>()?;
        encode::array_header(&mut buf, fields.len());
        for field in [id, time, value] {
            buf.extend_from_slice(field);
        }
        encode::array_header(&mut buf, args.len());
        let reserved = args.iter().position(|arg| arg.starts_with(RESERVED));
        for (j, arg) in redact(&args).iter().enumerate() {
            let hide = reserved.is_some_and(|at| j > at);
            encode::bulk(&mut buf, if hide { REDACTED } else { arg });
        }
        buf.extend_from_slice(address);
        buf.extend_from_slice(name);
    }
    Some(buf.freeze())
}
