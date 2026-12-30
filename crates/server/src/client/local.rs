use bytes::{Bytes, BytesMut};
use valkeyraft_cmd::{ClientSub, LocalCmd};
use valkeyraft_resp::encode;

use super::auth::SessionAuth;
use super::pubsub::PubSub;
use super::{OK, Session, bulk, error, tracking};

const CLIENT_METADATA_MAX: usize = 16 * 1024;
const CLIENT_METADATA_TOO_LARGE: &str = "ERR client metadata exceeds 16 KiB";

fn metadata_size_error(len: usize) -> Option<&'static str> {
    (len > CLIENT_METADATA_MAX).then_some(CLIENT_METADATA_TOO_LARGE)
}

pub(super) fn client_name_error(name: &[u8]) -> Option<&'static str> {
    metadata_size_error(name.len()).or_else(|| {
        (!valid_ident(name))
            .then_some("ERR Client names cannot contain spaces, newlines or special characters.")
    })
}

impl Session {
    pub(super) fn local(&mut self, cmd: LocalCmd, argv: &[Bytes]) -> Bytes {
        match cmd {
            LocalCmd::Ping => match argv {
                [_] => Bytes::from_static(b"+PONG\r\n"),
                [_, message] => bulk(message),
                _ => error("ERR wrong number of arguments for 'ping' command"),
            },
            LocalCmd::Echo => bulk(&argv[1]),
            LocalCmd::Hello => self.hello(&argv[1..]),
            LocalCmd::Select(db) => {
                self.db = db;
                OK
            }
            LocalCmd::Client(cmd) => self.client(cmd, &argv[2..]),
            LocalCmd::Unwatch => {
                self.watch.clear();
                OK
            }
            // AUTH and ACL are the auth gate's, outside MULTI and at EXEC
            LocalCmd::Quit
            | LocalCmd::Reset
            | LocalCmd::Ring
            | LocalCmd::Watch
            | LocalCmd::Subscribe
            | LocalCmd::Acl(_)
            | LocalCmd::Auth
            | LocalCmd::Monitor => {
                unreachable!("handled in dispatch")
            }
        }
    }

    /// clears what the client set up. what belongs to the connection stays, so that a stop of the node and the
    /// end of its life still reach it. a new field has to be put on one of the two sides
    pub(super) fn reset(&mut self) {
        let Self {
            db,
            resp3,
            mode,
            name,
            txn,
            auth,
            watch,
            pubsub,
            admin,
            monitor,
            tracking,

            default_mode,
            clients: _,
            long_looks: _,
            memory: _,
            id: _,
            local_addr: _,
            peer: _,
            // as in valkey
            lib_name: _,
            lib_version: _,
            last_write: _,
            hints: _,
            scripts: _,
            output: _,
            stop: _,
            over: _,
            phase: _,
            // of the command in hand
            request_route: _,
        } = self;
        *db = 0;
        *resp3 = false;
        *mode = *default_mode;
        *name = Bytes::new();
        *txn = None;
        *auth = SessionAuth::new(auth.acl().clone());
        watch.clear();
        *pubsub = PubSub::default();
        admin.reset();
        *monitor = None;
        let cache_reset = tracking.cache_reset;
        *tracking = tracking::State::default();
        tracking.cache_reset = cache_reset;
    }

    fn hello(&mut self, args: &[Bytes]) -> Bytes {
        if let Some(version) = args.first() {
            let resp3 = match version.as_ref() {
                b"2" => false,
                b"3" => true,
                // valkey's string2ll: `+3` and `03` are no integers
                other => {
                    return if valkeyraft_cmd::parse_i64(other).is_some() {
                        error("NOPROTO unsupported protocol version")
                    } else {
                        error("ERR Protocol version is not an integer or out of range")
                    };
                }
            };
            // valkey's option loop; AUTH reaches here only when another option is invalid
            let mut name = None;
            let mut j = 1;
            while j < args.len() {
                let more = args.len() - 1 - j;
                let option = &args[j];
                if option.eq_ignore_ascii_case(b"auth") && more >= 2 {
                    j += 3;
                } else if option.eq_ignore_ascii_case(b"setname") && more >= 1 {
                    if let Some(text) = client_name_error(&args[j + 1]) {
                        return error(text);
                    }
                    name = Some(args[j + 1].clone());
                    j += 2;
                } else {
                    return error(&format!(
                        "ERR Syntax error in HELLO option '{}'",
                        String::from_utf8_lossy(&option[..option.len().min(128)])
                            .replace(['\r', '\n'], " ")
                    ));
                }
            }
            self.resp3 = resp3;
            if let Some(name) = name {
                self.name = name;
            }
        }
        let mut buf = BytesMut::new();
        encode::map_header(&mut buf, 7, self.resp3);
        for (key, value) in [
            (b"server".as_slice(), b"redis".as_slice()),
            (b"version", b"7.2.4"),
        ] {
            encode::bulk(&mut buf, key);
            encode::bulk(&mut buf, value);
        }
        encode::bulk(&mut buf, b"proto");
        encode::integer(&mut buf, if self.resp3 { 3 } else { 2 });
        encode::bulk(&mut buf, b"id");
        encode::integer(&mut buf, self.id);
        encode::bulk(&mut buf, b"mode");
        encode::bulk(&mut buf, b"standalone");
        encode::bulk(&mut buf, b"role");
        encode::bulk(&mut buf, b"master");
        encode::bulk(&mut buf, b"modules");
        encode::array_header(&mut buf, 0);
        buf.freeze()
    }

    pub(super) fn client(&mut self, cmd: ClientSub, args: &[Bytes]) -> Bytes {
        let mut buf = BytesMut::new();
        match cmd {
            ClientSub::SetName => {
                if let Some(text) = client_name_error(&args[0]) {
                    return error(text);
                }
                self.name = args[0].clone();
                return OK;
            }
            ClientSub::GetName if self.name.is_empty() => encode::null(&mut buf, self.resp3),
            ClientSub::GetName => return bulk(&self.name),
            ClientSub::Id => encode::integer(&mut buf, self.id),
            ClientSub::SetInfo => {
                let field = if args[0].eq_ignore_ascii_case(b"lib-name") {
                    &mut self.lib_name
                } else if args[0].eq_ignore_ascii_case(b"lib-ver") {
                    &mut self.lib_version
                } else {
                    return error("ERR syntax error");
                };
                if let Some(text) = metadata_size_error(args[1].len()) {
                    return error(text);
                }
                if !valid_ident(&args[1]) {
                    return error(
                        "ERR Library names and versions cannot contain spaces, newlines or special characters.",
                    );
                }
                *field = args[1].clone();
                return OK;
            }
            ClientSub::Capa | ClientSub::Info | ClientSub::Reply => {
                return self.client_admin(cmd, args);
            }
            ClientSub::List
            | ClientSub::Tracking
            | ClientSub::Caching
            | ClientSub::GetRedir
            | ClientSub::TrackingInfo => unreachable!("handled in dispatch"),
        }
        buf.freeze()
    }
}

pub(super) fn valid_ident(value: &[u8]) -> bool {
    value.iter().all(u8::is_ascii_graphic)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_allows_the_limit() {
        assert_eq!(metadata_size_error(16 * 1024), None);
        assert_eq!(
            metadata_size_error(16 * 1024 + 1),
            Some(CLIENT_METADATA_TOO_LARGE)
        );
    }
}
