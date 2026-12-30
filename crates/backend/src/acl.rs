//! client users in the backend ACL (docs/decisions.md B6): the restore that rebuilds them from the
//! initial users and the ACL log before the applier applies, and the dedicated connection that checks
//! client passwords.

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use valkeyraft_proto::{ACL_LOG_KEY, ACL_USER_PREFIX};
use valkeyraft_resp::{encode, parse_bulk, parse_request, split_array};

use crate::{
    Error, Result,
    applier::INFRA_ERRORS,
    conn::{Conn, check, describe, error_code},
};

const OK: &[u8] = b"+OK\r\n";
/// between two connections of one password check: a backend that closes each of them must not cost a
/// processor and the ports of the host
const AGAIN: Duration = Duration::from_millis(10);

/// deletes every `vr:` user and every role (ValkeyRaft defines none of its own, and a role can only be
/// held by client users), creates the initial users and replays the ACL log of db 16 in order, so
/// the client users and roles are a function of the config and the log (B6). a call that failed when it was
/// applied fails the same way again and changes nothing. it runs as one transaction, so a password
/// check on another connection never sees a half-restored ACL. a stale user or role the backend does
/// not remove fails the restore. `conn` is the applier's, in db 16
pub(crate) async fn restore(conn: &mut Conn, initial: &[Vec<Bytes>]) -> Result<u64> {
    let users = conn.call(&["ACL", "USERS"]).await?;
    let mut stale: Vec<Bytes> = vec![Bytes::from_static(b"ACL"), Bytes::from_static(b"DELUSER")];
    for user in split_array(&users)? {
        let name = parse_bulk(user).ok_or_else(|| Error::Backend(describe(&users)))?;
        if name.starts_with(ACL_USER_PREFIX) {
            stale.push(Bytes::copy_from_slice(name));
        }
    }
    let roles = conn.call(&["ACL", "ROLES"]).await?;
    let mut stale_roles = vec![Bytes::from_static(b"ACL"), Bytes::from_static(b"DELROLE")];
    for role in split_array(&roles)? {
        let name = parse_bulk(role).ok_or_else(|| Error::Backend(describe(&roles)))?;
        stale_roles.push(Bytes::copy_from_slice(name));
    }
    let log = match conn.call(&["LRANGE", ACL_LOG_KEY, "0", "-1"]).await {
        Err(Error::Backend(msg)) if msg.starts_with("-WRONGTYPE") => {
            return Err(Error::NeedsRebuild(format!("backend {ACL_LOG_KEY}: {msg}")));
        }
        reply => reply?,
    };
    let mut calls = Vec::new();
    for item in split_array(&log)? {
        calls.push(parse_bulk(item).and_then(logged_call).ok_or_else(|| {
            Error::NeedsRebuild(format!("backend {ACL_LOG_KEY} holds a malformed entry"))
        })?);
    }

    // users before roles: a role held by a user cannot be deleted
    let deletes: Vec<_> = [stale, stale_roles]
        .into_iter()
        .filter(|delete| delete.len() > 2)
        .collect();
    let mut tx = BytesMut::new();
    encode::command(&mut tx, &["MULTI"]);
    for delete in &deletes {
        encode::command(&mut tx, delete);
    }
    // every stale user and role must go: a refused or partial removal leaves names the log does not
    // define (a role held by a backend user outside `vr:`, say), and a rebuild would not remove them
    let removed: Vec<Bytes> = deletes
        .iter()
        .map(|delete| Bytes::from(format!(":{}\r\n", delete.len() - 2)))
        .collect();
    let deletes = deletes.len();
    for argv in initial.iter().chain(&calls) {
        encode::command(&mut tx, argv);
    }
    encode::command(&mut tx, &["EXEC"]);
    conn.write(&tx).await?;
    let steps = deletes + initial.len() + calls.len();
    let mut queued = Ok(());
    for _ in 0..=steps {
        let reply = conn.read_frame().await?;
        if queued.is_ok() && &reply[..] != OK && &reply[..] != b"+QUEUED\r\n" {
            queued = check(&reply).map(drop);
        }
    }
    let exec = conn.read_frame().await?;
    queued?;
    let results = split_array(&exec).map_err(|_| Error::Backend(describe(&exec)))?;
    if results.len() != steps {
        return Err(Error::Backend(describe(&exec)));
    }
    for (reply, want) in results.iter().zip(&removed) {
        if *reply != want.as_ref() {
            return Err(Error::Backend(format!(
                "the backend did not remove every stale client user or role: {}",
                describe(reply)
            )));
        }
    }
    for (i, reply) in results.iter().enumerate() {
        let initial_user = (deletes..deletes + initial.len()).contains(&i);
        // the reply can quote a password hash: it is not logged
        if initial_user && *reply != OK {
            return Err(Error::Config(
                "the backend refused an initial ACL user".into(),
            ));
        }
        // a deterministic refusal (ERR) is part of the log; anything else is the backend's state
        if error_code(reply).is_some_and(|c| INFRA_ERRORS.contains(&c)) {
            check(reply)?;
        }
    }
    tracing::debug!(replayed = calls.len(), "client ACL users restored");
    Ok(calls.len() as u64)
}

/// a logged call: ACL SETUSER or DELUSER on client users only, or ACL SETROLE or DELROLE, the only
/// calls the origin logs
fn logged_call(raw: &[u8]) -> Option<Vec<Bytes>> {
    let (argv, used) = parse_request(raw).ok()??;
    let users = match argv.as_slice() {
        [acl, sub, user, ..] if acl.as_ref() == b"ACL" && sub.as_ref() == b"SETUSER" => {
            std::slice::from_ref(user)
        }
        [acl, sub, users @ ..]
            if acl.as_ref() == b"ACL" && sub.as_ref() == b"DELUSER" && !users.is_empty() =>
        {
            users
        }
        [acl, sub, _, ..] if acl.as_ref() == b"ACL" && sub.as_ref() == b"SETROLE" => &[],
        [acl, sub, _, ..] if acl.as_ref() == b"ACL" && sub.as_ref() == b"DELROLE" => &[],
        _ => return None,
    };
    (used == raw.len() && users.iter().all(|n| n.starts_with(ACL_USER_PREFIX))).then_some(argv)
}

/// a backend connection used only to check client passwords (B6). AUTH switches its user freely and
/// a failed AUTH keeps the previous one (probe D4); valkey closes it when its current user is
/// deleted, so a check can lose it at any step and opens it again
pub struct AuthCheck {
    addr: String,
    /// with the run id of its process
    conn: Option<(Conn, String)>,
}

impl AuthCheck {
    pub fn new(addr: &str) -> AuthCheck {
        AuthCheck {
            addr: addr.to_string(),
            conn: None,
        }
    }

    /// whether the backend process with the run id `process` accepts `password` for the backend user
    /// `user` (on, password or nopass). None: another process answers at the address, and it did not
    /// get the password. a connection that closes without an answer is opened again for as long as the
    /// backend takes connections, so the caller bounds the check; one cancelled mid-flight leaves no
    /// connection behind
    pub async fn check(
        &mut self,
        process: &str,
        user: &[u8],
        password: &[u8],
    ) -> Result<Option<bool>> {
        loop {
            // a check cancelled mid-flight drops its connection with it
            let kept = self.conn.take().filter(|(_, reached)| reached == process);
            let opened = kept.is_none();
            let mut conn = match kept {
                Some((conn, _)) => conn,
                None => Conn::connect(&self.addr).await?,
            };
            let answer = async {
                if opened && conn.run_id().await? != process {
                    return Ok(None);
                }
                auth(&mut conn, user, password).await.map(Some)
            };
            match answer.await {
                Ok(Some(accepted)) => {
                    self.conn = Some((conn, process.to_string()));
                    return Ok(Some(accepted));
                }
                // closed before an answer: by a change of the ACL, or by the end of the process
                Err(Error::Io(_) | Error::Closed) => {}
                unjudged => return unjudged,
            }
            if opened {
                tokio::time::sleep(AGAIN).await;
            }
        }
    }
}

async fn auth(conn: &mut Conn, user: &[u8], password: &[u8]) -> Result<bool> {
    let mut buf = BytesMut::new();
    encode::command(&mut buf, &[b"AUTH".as_slice(), user, password]);
    conn.write(&buf).await?;
    let reply = conn.read_frame().await?;
    if &reply[..] == OK {
        Ok(true)
    } else if error_code(&reply) == Some(b"WRONGPASS") {
        Ok(false)
    } else {
        Err(Error::Backend(describe(&reply)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use bytes::Buf;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;

    /// a guard against a hang
    const GUARD: Duration = Duration::from_secs(50);
    /// all of a reply
    const WHOLE: usize = usize::MAX;

    /// one connection: the process it leads to, and the command after whose reply, or so many bytes of
    /// it, the backend closes it. an empty name: at once
    type Link = (&'static str, Option<(&'static str, usize)>);

    /// a backend whose connections follow the script, and the last one for all that come later. it
    /// takes the password `abc`. with it the processes that were asked for a password, in order
    async fn scripted(script: &'static [Link]) -> (AuthCheck, Arc<Mutex<Vec<&'static str>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let check = AuthCheck::new(&listener.local_addr().unwrap().to_string());
        let asked = Arc::new(Mutex::default());
        let seen = asked.clone();
        tokio::spawn(async move {
            for link in script
                .iter()
                .chain(std::iter::repeat(script.last().unwrap()))
            {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(serve(stream, *link, seen.clone()));
            }
        });
        (check, asked)
    }

    async fn serve(
        mut stream: tokio::net::TcpStream,
        (process, ends): Link,
        asked: Arc<Mutex<Vec<&'static str>>>,
    ) {
        let mut buf = BytesMut::new();
        while !matches!(ends, Some(("", _))) && stream.read_buf(&mut buf).await.is_ok_and(|n| n > 0)
        {
            while let Ok(Some((argv, used))) = parse_request(&buf) {
                buf.advance(used);
                let reply = match &argv[0][..] {
                    b"INFO" => format!("$12\r\nrun_id:{process}\r\n\r\n"),
                    b"AUTH" => {
                        asked.lock().unwrap().push(process);
                        if argv[2] == "abc" {
                            "+OK\r\n".into()
                        } else {
                            "-WRONGPASS invalid\r\n".into()
                        }
                    }
                    other => panic!("{other:?}"),
                };
                let cut = ends.filter(|(command, _)| argv[0] == command);
                let sent = cut.map_or(WHOLE, |(_, bytes)| bytes).min(reply.len());
                stream.write_all(&reply.as_bytes()[..sent]).await.unwrap();
                if cut.is_some() {
                    return;
                }
            }
        }
    }

    async fn checked(check: &mut AuthCheck, process: &str, password: &str) -> Result<Option<bool>> {
        let answer = check.check(process, b"vr:a", password.as_bytes());
        tokio::time::timeout(GUARD, answer).await.expect("a hang")
    }

    /// B6: the address leads to another live process before the first check, between two and in the
    /// middle of one. that process does not even get the password
    #[tokio::test]
    async fn another_process_is_not_asked_for_a_password() {
        const MOVED: Link = ("two", None);
        for password in ["abc", "abd"] {
            let right = Some(password == "abc");
            let (mut check, asked) = scripted(&[MOVED]).await;
            for _ in 0..2 {
                assert_eq!(checked(&mut check, "one", password).await.unwrap(), None);
            }
            assert!(asked.lock().unwrap().is_empty(), "before the first check");

            let (mut check, asked) = scripted(&[("one", Some(("AUTH", WHOLE))), MOVED]).await;
            assert_eq!(checked(&mut check, "one", password).await.unwrap(), right);
            assert_eq!(checked(&mut check, "one", password).await.unwrap(), None);
            assert_eq!(*asked.lock().unwrap(), ["one"], "between two checks");

            for ends in [("INFO", 0), ("INFO", WHOLE), ("AUTH", 0), ("AUTH", 3)] {
                let script = Box::leak(Box::new([("one", Some(ends)), MOVED]));
                let (mut check, asked) = scripted(script).await;
                assert_eq!(checked(&mut check, "one", password).await.unwrap(), None);
                assert!(!asked.lock().unwrap().contains(&"two"), "in one, {ends:?}");
            }
        }
    }

    /// the store went on to the other process, and the first one lives on behind the kept connection
    #[tokio::test]
    async fn a_kept_connection_to_an_earlier_process_is_not_used() {
        let (mut check, asked) = scripted(&[("one", None), ("two", None)]).await;
        for process in ["one", "one", "two", "two"] {
            let judged = checked(&mut check, process, "abc").await.unwrap();
            assert_eq!(judged, Some(true));
        }
        assert_eq!(*asked.lock().unwrap(), ["one", "one", "two", "two"]);
    }

    /// a change of the ACL can close each of several connections in a row
    #[tokio::test]
    async fn a_check_goes_on_until_valkey_has_answered() {
        for (ends, questions) in [
            (("", 0), 1),
            (("INFO", 0), 1),
            (("INFO", 15), 1),
            (("INFO", WHOLE), 1),
            (("AUTH", 0), 4),
            (("AUTH", 3), 4),
        ] {
            for password in ["abc", "abd"] {
                let closed = ("one", Some(ends));
                let script = Box::leak(Box::new([closed, closed, closed, ("one", None)]));
                let (mut check, asked) = scripted(script).await;
                let judged = checked(&mut check, "one", password).await.unwrap();
                assert_eq!(judged, Some(password == "abc"), "{ends:?}");
                assert_eq!(asked.lock().unwrap().len(), questions, "{ends:?}");
            }
        }
    }

    /// one question for each check, although the connection closes right behind each answer
    #[tokio::test]
    async fn a_judged_password_is_not_asked_again() {
        for password in ["abd", "abc"] {
            let (mut check, asked) = scripted(&[("one", Some(("AUTH", WHOLE)))]).await;
            for questions in 1..=3 {
                let judged = checked(&mut check, "one", password).await.unwrap();
                assert_eq!(judged, Some(password == "abc"));
                assert_eq!(asked.lock().unwrap().len(), questions);
            }
        }
    }

    /// nothing is at the address: no reason to try for the whole time of the caller
    #[tokio::test]
    async fn a_refused_connection_ends_a_check() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut check = AuthCheck::new(&listener.local_addr().unwrap().to_string());
        drop(listener);
        let refused = checked(&mut check, "one", "abc").await;
        assert!(matches!(refused, Err(Error::Io(_))), "{refused:?}");
    }

    fn encoded(args: &[&str]) -> Vec<u8> {
        let mut buf = BytesMut::new();
        encode::command(&mut buf, args);
        buf.to_vec()
    }

    #[test]
    fn only_client_user_calls_are_replayed() {
        for good in [
            &["ACL", "SETUSER", "vr:a", "on", "#00"][..],
            &["ACL", "SETUSER", "vr:"],
            &["ACL", "DELUSER", "vr:a", "vr:b"],
            &["ACL", "SETROLE", "reader", "+get"],
            &["ACL", "DELROLE", "reader", "writer"],
        ] {
            assert!(logged_call(&encoded(good)).is_some(), "{good:?}");
        }
        for bad in [
            &["ACL", "SETUSER", "default", "nopass"][..],
            &["ACL", "DELUSER", "vr:a", "default"],
            &["ACL", "DELUSER"],
            &["ACL", "SETUSER"],
            &["ACL", "DELROLE"],
            &["ACL", "SETROLE"],
            &["acl", "setuser", "vr:a"],
            &["FLUSHALL"],
            &["CONFIG", "SET", "requirepass", "x"],
        ] {
            assert!(logged_call(&encoded(bad)).is_none(), "{bad:?}");
        }
        let mut two = encoded(&["ACL", "DELUSER", "vr:a"]);
        two.extend(encoded(&["FLUSHALL"]));
        assert!(logged_call(&two).is_none(), "trailing bytes");
        assert!(logged_call(b"*3\r\n$3\r\nACL").is_none(), "truncated");
    }
}
