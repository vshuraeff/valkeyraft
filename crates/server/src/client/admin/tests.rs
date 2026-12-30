use std::time::Duration;

use valkeyraft_proto::Mode;
use valkeyraft_resp::{frame_len, parse_bulk};

use super::*;
use crate::api::Request;
use crate::auth::Acl;
use crate::testing::WAIT;

fn session(registry: &Registry, id: i64, peer: SocketAddr) -> Session {
    let mut session = Session::new(
        crate::api::clients(1).0,
        Mode::Quorum,
        id,
        "127.0.0.1:6379".parse().unwrap(),
        peer,
        Arc::new(Acl::open()),
        None,
        Arc::new(valkeyraft_backend::Hints::new("")),
    );
    session.admin.register(registry, id, 12);
    session.refresh_client_info();
    session
}

fn args(values: &[&str]) -> Vec<Bytes> {
    values
        .iter()
        .map(|value| Bytes::copy_from_slice(value.as_bytes()))
        .collect()
}

fn list_reply(caller: &Session, options: &[&str], limit: usize) -> Bytes {
    let filters = ListFilters::parse(&args(options)).expect("valid LIST options");
    caller.render_client_list(&filters, limit)
}

fn list_ids(caller: &mut Session, options: &[&str]) -> Vec<i64> {
    let reply = list_reply(caller, options, CLIENT_REPLY_BUDGET);
    let payload = parse_bulk(&reply).unwrap();
    std::str::from_utf8(payload)
        .unwrap()
        .lines()
        .map(|line| line.split_once(' ').unwrap().0[3..].parse().unwrap())
        .collect()
}

#[test]
fn list_combines_filters_and_returns_each_client_in_connection_order() {
    let registry = Registry::default();
    let mut reader = session(&registry, 1, "127.0.0.1:5001".parse().unwrap());
    let mut worker = session(&registry, 2, "127.0.0.1:5002".parse().unwrap());
    let mut other = session(&registry, 3, "[::1]:5003".parse().unwrap());
    worker.name = Bytes::from_static(b"worker");
    worker.lib_name = Bytes::from_static(b"widget-sdk");
    worker.lib_version = Bytes::from_static(b"1.0");
    worker.db = 2;
    worker.admin.redirect_capable = true;
    worker.admin.stats.created -= Duration::from_secs(5);
    worker.admin.stats.active -= Duration::from_secs(3);
    worker.refresh_client_info();
    other.txn = Some(super::super::Transaction::new(&other.memory));
    other.refresh_client_info();

    assert_eq!(
        list_ids(
            &mut reader,
            &["ID", "3", "2", "2", "TYPE", "normal", "ID", "1"]
        ),
        [1, 2, 3]
    );
    assert_eq!(
        list_ids(
            &mut reader,
            &["TYPE", "NORMAL", "NOT-ID", "3", "SKIPME", "YES"]
        ),
        [2]
    );
    assert_eq!(
        list_ids(
            &mut reader,
            &["USER", "default", "NAME", "worker", "CAPA", "r"]
        ),
        [2]
    );
    assert_eq!(
        list_ids(
            &mut reader,
            &[
                "ADDR",
                "127.0.0.1:5002",
                "LADDR",
                "127.0.0.1:6379",
                "DB",
                "2"
            ]
        ),
        [2]
    );
    assert_eq!(
        list_ids(
            &mut reader,
            &["IP", "::1", "FLAGS", "x", "NOT-NAME", "worker"]
        ),
        [3]
    );
    assert_eq!(
        list_ids(
            &mut reader,
            &[
                "MAXAGE",
                "4",
                "IDLE",
                "2",
                "LIB-NAME",
                "widget-sdk",
                "LIB-VER",
                "1.0"
            ]
        ),
        [2]
    );
    assert_eq!(
        list_ids(&mut reader, &["NOT-DB", "2", "NOT-FLAGS", "x"]),
        [1]
    );
    assert_eq!(
        list_ids(
            &mut reader,
            &["NOT-TYPE", "primary", "NOT-LIB-NAME", "widget-sdk"]
        ),
        [1, 3]
    );
    assert!(list_ids(&mut reader, &["NAME", ""]).is_empty());
    assert!(list_ids(&mut reader, &["TYPE", "primary"]).is_empty());
    assert_eq!(
        list_ids(&mut reader, &["TYPE", "primary", "TYPE", "normal"]),
        [1, 2, 3],
    );
}

#[test]
fn list_reports_parse_errors() {
    for (options, expected) in [
        (&["ID"][..], "ERR syntax error"),
        (&["ID", "0"], "ERR client-id should be greater than 0"),
        (&["ID", "2", "bogus"], "ERR syntax error"),
        (&["TYPE", "bogus"], "ERR Unknown client type 'bogus'"),
        (
            &["FLAGS", "X"],
            "ERR Unknown flags found in the provided filter: X",
        ),
        (
            &["CAPA", "R"],
            "ERR Unknown capa found in the provided filter: R",
        ),
        (&["IDLE", "0"], "ERR idle should be greater than 0"),
        (
            &["MAXAGE", "many"],
            "ERR maxage is not an integer or out of range",
        ),
    ] {
        assert_eq!(
            ListFilters::parse(&args(options)).err().unwrap(),
            error(expected),
        );
    }
}

#[test]
fn list_and_info_preflight_the_encoded_frame() {
    let registry = Registry::default();
    let mut reader = session(&registry, 1, "127.0.0.1:5001".parse().unwrap());
    reader.name = Bytes::from_static(b"ordinary-client-with-a-descriptive-name");
    reader.auth.user = Bytes::from_static(b"local\xffuser");
    for resp3 in [false, true] {
        reader.resp3 = resp3;
        let expected = reader.client_admin(ClientSub::Info, &[]);
        assert_eq!(frame_len(&expected).unwrap(), Some(expected.len()));
        let list = list_reply(&reader, &[], expected.len());
        assert_eq!(list, expected);
        let info = reader.client_info_reply(expected.len() - 1);
        assert_eq!(info, LOCAL_REPLY_TOO_LARGE);
    }
    assert_eq!(
        list_reply(&reader, &["SKIPME", "YES"], 6),
        LOCAL_REPLY_TOO_LARGE,
    );
}

#[test]
fn reset_preserves_redirect_capability_in_list() {
    let registry = Registry::default();
    let mut reader = session(&registry, 1, "127.0.0.1:5001".parse().unwrap());
    assert_eq!(
        reader.client_admin(ClientSub::Capa, &args(&["redirect"])),
        OK
    );
    reader.reset();
    assert_eq!(list_ids(&mut reader, &["CAPA", "r"]), [1]);
}

/// a client can ask for as many names as it likes
#[tokio::test]
async fn a_name_that_is_no_user_is_not_kept() {
    let (send, mut requests) = crate::api::clients(1);
    let acl = Arc::new(Acl::open());
    let addr = "127.0.0.1:6379".parse().unwrap();
    let hints = Arc::new(valkeyraft_backend::Hints::new(""));
    let mut reader = Session::new(send, Mode::Quorum, 1, addr, addr, acl.clone(), None, hints);
    let actor = async {
        while let Some(request) = requests.recv().await {
            let Request::AclRead { reply, .. } = request else {
                panic!("expected ACL GETUSER");
            };
            reply.send(Bytes::from_static(b"$-1\r\n")).unwrap();
        }
    };
    let client = async {
        for n in 0..100 {
            let name = format!("nobody-{n}");
            let asked = reader.prepare_client_list(&args(&["USER", &name])).await;
            assert!(asked.unwrap().is_err());
            assert_eq!(
                acl.cached(acl.generation(), name.as_bytes()),
                None,
                "{name}"
            );
        }
    };
    tokio::select! {
        () = actor => panic!("the client left"),
        () = client => {}
    }
}

#[tokio::test]
async fn list_user_validation_checks_the_acl_with_no_active_sessions() {
    let (send, mut requests) = crate::api::clients(1);
    let mut reader = Session::new(
        send,
        Mode::Quorum,
        1,
        "127.0.0.1:6379".parse().unwrap(),
        "127.0.0.1:5001".parse().unwrap(),
        Arc::new(Acl::open()),
        None,
        Arc::new(valkeyraft_backend::Hints::new("")),
    );
    let actor = async {
        for (name, answer) in [
            (
                b"vr:offline".as_slice(),
                b"*14\r\n$5\r\nflags\r\n*1\r\n$3\r\noff\r\n\
                  $8\r\ncommands\r\n$5\r\n-@all\r\n$4\r\nkeys\r\n$0\r\n\r\n\
                  $8\r\nchannels\r\n$0\r\n\r\n$9\r\ndatabases\r\n$6\r\nalldbs\r\n\
                  $9\r\nselectors\r\n*0\r\n$5\r\nroles\r\n*0\r\n"
                    .as_slice(),
            ),
            (b"vr:missing".as_slice(), b"$-1\r\n".as_slice()),
        ] {
            let Request::AclRead {
                argv,
                sign_in,
                reply,
                ..
            } = tokio::time::timeout(WAIT, requests.recv())
                .await
                .unwrap()
                .unwrap()
            else {
                panic!("expected ACL GETUSER");
            };
            assert!(!sign_in);
            assert_eq!(argv, [b"ACL".as_slice(), b"GETUSER", name]);
            reply.send(Bytes::from_static(answer)).unwrap();
        }
    };
    let client = async {
        let Ok(filters) = reader
            .prepare_client_list(&args(&["USER", "offline"]))
            .await
            .unwrap()
        else {
            panic!("existing user must be accepted without a connection");
        };
        assert_eq!(
            reader.render_client_list(&filters, CLIENT_REPLY_BUDGET),
            b"$0\r\n\r\n".as_slice()
        );
        assert_eq!(
            reader
                .prepare_client_list(&args(&["NOT-USER", "missing"]))
                .await
                .unwrap()
                .err(),
            Some(error("ERR No such user 'missing'")),
        );
    };
    tokio::join!(actor, client);
}
