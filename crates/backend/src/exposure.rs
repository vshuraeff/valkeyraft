//! whether somebody can reach the backend around the log (docs/decisions.md section 2). a write that
//! goes there directly is seen by no node. a password does not help: the applier creates the client users
//! on the backend, `vr:default` without a password when the node has none.

use std::net::IpAddr;

use valkeyraft_resp::{parse_bulk, split_array};

use crate::{Error, Result, conn::Conn};

/// its reply is for `check`. a valkey without TLS leaves tls-port out
pub(crate) const QUESTION: [&str; 8] = [
    "CONFIG",
    "GET",
    "port",
    "tls-port",
    "bind",
    "protected-mode",
    "unixsocket",
    "unixsocketperm",
];

/// on the connection that got `settings` as the reply to QUESTION
pub(crate) async fn check(conn: &mut Conn, settings: &[u8], allow_insecure: bool) -> Result<()> {
    let settings = split_array(settings)?;
    let setting = |name: &str| {
        let pair = settings
            .as_chunks::<2>()
            .0
            .iter()
            .find(|[key, _]| parse_bulk(key) == Some(name.as_bytes()))?;
        parse_bulk(pair[1]).map(|value| String::from_utf8_lossy(value).into_owned())
    };
    if setting("unixsocket").is_some_and(|path| !path.is_empty())
        && let Some(problem) = open_to_all(&setting("unixsocketperm").unwrap_or_default())
    {
        tracing::warn!(event = "backend_socket_open", "{problem}");
    }
    let listening = Listening {
        port: setting("port").unwrap_or_else(|| "<unset>".into()),
        tls_port: setting("tls-port").unwrap_or_else(|| "0".into()),
        bind: setting("bind").unwrap_or_else(|| "<unset>".into()),
    };
    // the question about the user can fail, so it is asked only when the answer matters
    let Some(beyond_host) = listening.beyond_host() else {
        return Ok(());
    };
    let guard = if setting("protected-mode").as_deref() == Some("yes") {
        Guard::of_default(conn).await?
    } else {
        Guard::Off
    };
    admit(guard.problem(&beyond_host), allow_insecure)
}

fn admit(exposed: Option<String>, allow_insecure: bool) -> Result<()> {
    if let Some(problem) = exposed
        && !allow_insecure
    {
        return Err(Error::Config(format!(
            "backend: {problem}, or set allow_insecure = [\"backend\"]"
        )));
    }
    Ok(())
}

/// who can open a TCP connection to the backend
struct Listening {
    port: String,
    tls_port: String,
    bind: String,
}

impl Listening {
    /// where it listens to other hosts, None when it does not
    fn beyond_host(&self) -> Option<String> {
        let ports: Vec<_> = [("port", &self.port), ("tls-port", &self.tls_port)]
            .into_iter()
            .filter(|(_, port)| *port != "0")
            .map(|(name, port)| format!("{name} {port}"))
            .collect();
        if ports.is_empty() || only_loopback(&self.bind) {
            return None;
        }
        Some(format!(
            "it listens on {} with bind {:?}, which is more than loopback addresses",
            ports.join(" and "),
            self.bind,
        ))
    }
}

/// what valkey does with a connection from another host
enum Guard {
    /// protected-mode is yes and the user `default` needs no password: valkey refuses it
    Refuses,
    /// protected-mode is not yes
    Off,
    /// `default` has a password, which turns the protected mode off
    Password,
    /// protected-mode is yes, and this is why `default` could not be read
    Unknown(String),
}

impl Guard {
    /// a refused question gives no proof of protection. a broken connection ends the open.
    async fn of_default(conn: &mut Conn) -> Result<Guard> {
        let user = match conn.call(&["ACL", "GETUSER", "default"]).await {
            Ok(user) => user,
            Err(Error::Backend(refusal)) => return Ok(Guard::Unknown(refusal)),
            Err(error) => return Err(error),
        };
        Ok(match has_nopass(&user) {
            Some(true) => Guard::Refuses,
            Some(false) => Guard::Password,
            None => Guard::Unknown("a reply without the flags of the user".into()),
        })
    }

    fn problem(&self, beyond_host: &str) -> Option<String> {
        let (what, mode) = match self {
            Guard::Refuses => return None,
            Guard::Off => ("others can write", "protected-mode is not yes".into()),
            Guard::Password => (
                "others can write",
                "its user default has a password, which turns protected-mode off".into(),
            ),
            Guard::Unknown(why) => (
                "it could not be checked whether others can write",
                format!(
                    "ACL GETUSER default does not say whether protected-mode keeps them out: {why}"
                ),
            ),
        };
        Some(format!(
            "{what} to the backend around the log: {beyond_host}, and {mode}. a password does not help. \
             use a unix socket with port 0 and tls-port 0, or bind to 127.0.0.1"
        ))
    }
}

/// a name can lead anywhere, and an empty value is no list of addresses. `-` before an address only lets
/// valkey start without it
fn only_loopback(bind: &str) -> bool {
    let mut addresses = bind.split_ascii_whitespace().peekable();
    addresses.peek().is_some()
        && addresses.all(|address| {
            let address = address.strip_prefix('-').unwrap_or(address);
            address.parse().is_ok_and(|ip: IpAddr| ip.is_loopback())
        })
}

/// `perm` as valkey gives it, in octal. 0 leaves the mode to the umask of valkey and says nothing
fn open_to_all(perm: &str) -> Option<String> {
    let mode = u32::from_str_radix(perm, 8).ok()?;
    (mode & 0o002 != 0).then(|| {
        format!(
            "unixsocketperm is {perm}: every user of this host can write to the backend around the log. \
             700 leaves its socket to the user of valkey and of the node"
        )
    })
}

/// the reply to ACL GETUSER in RESP2: names and values in turn. it holds hashes of passwords, so no
/// message shows a part of it. None for a reply without flags
fn has_nopass(user: &[u8]) -> Option<bool> {
    let fields = split_array(user).ok()?;
    let [_, flags] = fields
        .as_chunks::<2>()
        .0
        .iter()
        .find(|[name, _]| parse_bulk(name) == Some(b"flags"))?;
    let flags = split_array(flags).ok()?;
    Some(flags.iter().any(|flag| parse_bulk(flag) == Some(b"nopass")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPEN: [&str; 3] = ["6379", "0", "0.0.0.0"];

    fn exposed([port, tls_port, bind]: [&str; 3], protected: bool, nopass: bool) -> Option<String> {
        let listening = Listening {
            port: port.into(),
            tls_port: tls_port.into(),
            bind: bind.into(),
        };
        let guard = match (protected, nopass) {
            (false, _) => Guard::Off,
            (true, true) => Guard::Refuses,
            (true, false) => Guard::Password,
        };
        guard.problem(&listening.beyond_host()?)
    }

    /// each safe case by itself, with all that the two others look at as bad as it can be
    #[test]
    fn a_backend_that_only_this_host_reaches_is_safe() {
        assert_eq!(exposed(["0", "0", "0.0.0.0"], false, false), None);
        for bind in ["127.0.0.1", "127.0.0.1 -::1", "-::1", "127.8.9.10"] {
            assert_eq!(
                exposed(["6379", "6380", bind], false, false),
                None,
                "{bind}"
            );
        }
        assert_eq!(exposed(["6379", "6380", "0.0.0.0"], true, true), None);
    }

    #[test]
    fn each_way_around_the_log_is_named() {
        let told = |listening, protected, nopass, parts: &[&str]| {
            let problem = exposed(listening, protected, nopass).expect("exposed");
            for part in parts {
                assert!(problem.contains(part), "{part:?} is not in {problem:?}");
            }
        };
        let off = "protected-mode is not yes";
        told(
            OPEN,
            false,
            true,
            &["on port 6379 with bind \"0.0.0.0\"", off],
        );
        told(
            ["0", "6380", "0.0.0.0"],
            false,
            true,
            &["on tls-port 6380 with", off],
        );
        told(
            ["1", "2", "::"],
            false,
            true,
            &["on port 1 and tls-port 2 with", off],
        );
        told(
            OPEN,
            true,
            false,
            &["user default has a password, which turns protected-mode off"],
        );
        for bind in [
            "",
            "*",
            "localhost",
            "* -::*",
            "192.0.2.1",
            "-192.0.2.1",
            "127.0.0.1 192.0.2.1",
            "127.0.0.1 -::1 localhost",
            "::",
            "<unset>",
        ] {
            let bound = format!("with bind {bind:?}");
            told(["6379", "0", bind], false, true, &[&bound, off]);
        }
    }

    #[test]
    fn the_flag_is_read_from_the_user() {
        let user = |flag: &str| {
            let flags = format!("*2\r\n$2\r\non\r\n${}\r\n{flag}\r\n", flag.len());
            format!("*4\r\n$9\r\npasswords\r\n*1\r\n$6\r\nnopass\r\n$5\r\nflags\r\n{flags}")
        };
        let other = user("skip-sanitize-payload");
        assert_eq!(has_nopass(user("nopass").as_bytes()), Some(true));
        assert_eq!(has_nopass(other.as_bytes()), Some(false));
        for unclear in ["*0\r\n", "$-1\r\n", "*2\r\n$5\r\nflags\r\n:1\r\n"] {
            assert_eq!(has_nopass(unclear.as_bytes()), None, "{unclear:?}");
        }
    }

    #[test]
    fn a_socket_for_every_user_of_the_host_is_named() {
        for perm in ["777", "722", "2"] {
            let problem = open_to_all(perm).expect(perm);
            assert!(
                problem.starts_with(&format!("unixsocketperm is {perm}: ")),
                "{problem}"
            );
        }
        for perm in ["700", "770", "755", "0", ""] {
            assert_eq!(open_to_all(perm), None, "{perm}");
        }
    }
}
