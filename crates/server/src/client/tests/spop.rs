//! what a session asks its backend for a SPOP, and what it sends to the node

use std::sync::Mutex;

use valkeyraft_cmd::spop::List;

use super::*;

type Reads = Arc<Mutex<Vec<String>>>;

/// a backend that answers SRANDMEMBER with the members a, b and c, or with `broken`
async fn members_backend(broken: Option<&'static [u8]>) -> (String, Reads) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let reads = Reads::default();
    let seen = reads.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let seen = seen.clone();
            tokio::spawn(async move {
                let mut input = BytesMut::new();
                while stream.read_buf(&mut input).await.is_ok_and(|n| n > 0) {
                    while let Ok(Some((argv, used))) = valkeyraft_resp::parse_request(&input) {
                        input.advance(used);
                        let words: Vec<_> =
                            argv.iter().map(|a| String::from_utf8_lossy(a)).collect();
                        let reply = match &argv[0][..] {
                            b"SRANDMEMBER" => {
                                broken.unwrap_or(b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n")
                            }
                            b"INFO" => b"$10\r\nrun_id:run\r\n",
                            _ => b"+OK\r\n",
                        };
                        seen.lock().unwrap().push(words.join(" "));
                        if stream.write_all(reply).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    (addr, reads)
}

async fn signed_in(backend: &str) -> (Wire, crate::api::Requests) {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_at(Mode::Quorum, acl, backend).await;
    wire.sign_in(&mut requests).await;
    (wire, requests)
}

async fn submitted(
    requests: &mut crate::api::Requests,
    reply: &'static [u8],
) -> Vec<(usize, Vec<Bytes>)> {
    attempted(requests, reply, false).await
}

/// the candidates of the next entry by the place of their SPOP, sorted, whose client then gets `reply`,
/// or proposes it again when a script of the entry was `evicted`
async fn attempted(
    requests: &mut crate::api::Requests,
    reply: &'static [u8],
    evicted: bool,
) -> Vec<(usize, Vec<Bytes>)> {
    let request = match request(requests).await {
        Request::Prepared { request, .. } => *request,
        request => request,
    };
    let Request::Submit {
        candidates,
        reply: client,
        applied,
        retry_eval,
        ..
    } = request
    else {
        panic!("expected an entry");
    };
    if evicted {
        retry_eval.unwrap().store(true, Ordering::Relaxed);
    }
    client.send(Bytes::from_static(reply)).unwrap();
    applied.send(Some(0)).unwrap();
    let (lists, _) = candidates.fit(usize::MAX);
    let members = |list: List| {
        let command = list.command;
        let mut helper = vec![Bytes::new(); 6];
        list.join(&mut helper);
        let mut members = helper.split_off(6);
        members.sort();
        (command, members)
    };
    lists.into_iter().map(members).collect()
}

#[tokio::test]
async fn spop_takes_candidates_from_the_backend_in_its_database() {
    let (backend, reads) = members_backend(None).await;
    let (mut wire, mut requests) = signed_in(&backend).await;
    assert_eq!(wire.command(&mut requests, &["SELECT", "5"]).await, OK);
    let drawn = ["a", "b", "c"].map(Bytes::from).to_vec();
    wire.send(&["SPOP", "s"]).await;
    assert_eq!(
        submitted(&mut requests, b"$1\r\na\r\n").await,
        [(0, drawn.clone())]
    );
    assert_eq!(wire.response().await, b"$1\r\na\r\n".as_slice());
    assert_eq!(
        *reads.lock().unwrap(),
        [
            "INFO server",
            "CLIENT SETNAME valkeyraft-hints",
            "SELECT 5",
            "SRANDMEMBER s 4"
        ]
    );

    // a transaction: one round trip at EXEC, one read for each set, and the place of each SPOP
    reads.lock().unwrap().clear();
    wire.begin().await;
    let queue: [&[&str]; 4] = [
        &["SPOP", "s"],
        // it does not wait here, and reaches the node checked already
        &["BLPOP", "k", "1"],
        &["SPOP", "t", "2"],
        &["SPOP", "s"],
    ];
    for command in queue {
        wire.command(&mut requests, command).await;
    }
    assert!(
        reads.lock().unwrap().is_empty(),
        "nothing is read for the queue"
    );
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let lists = submitted(&mut requests, b"*0\r\n").await;
    // the set has three members: one for each pop of it, and a spare for the first
    let [(0, first), (3, last), (2, other)] = &lists[..] else {
        panic!("{lists:?}");
    };
    assert_eq!((first.len(), last.len()), (2, 1));
    assert!(!first.contains(&last[0]));
    assert_eq!(*other, drawn);
    assert_eq!(
        *reads.lock().unwrap(),
        ["SELECT 5", "SRANDMEMBER s 8", "SRANDMEMBER t 5"]
    );
}

/// a transaction that has to abort is ordered without candidates: nothing would pop them, and the log
/// would keep them
#[tokio::test]
async fn a_broken_watch_gets_no_candidates() {
    let (backend, reads) = members_backend(None).await;
    let (mut wire, mut requests) = signed_in(&backend).await;
    for (broken, lists) in [(true, 0), (false, 1)] {
        wire.send(&["WATCH", "w"]).await;
        let Request::Watch { reply, .. } = request(&mut requests).await else {
            panic!("expected a watch observation");
        };
        let observed = Watch {
            db: 0,
            key: "w".into(),
            from: 7,
            seen_ms: 10,
            deadline: -1,
        };
        reply.send(Ok(vec![observed.clone()])).unwrap();
        assert_eq!(wire.response().await, OK);
        wire.begin().await;
        wire.command(&mut requests, &["SPOP", "s"]).await;
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        let Request::Broken { watch, reply } = request(&mut requests).await else {
            panic!("expected a question about the watch");
        };
        assert_eq!(watch, [observed]);
        reply.send(broken).unwrap();
        assert_eq!(submitted(&mut requests, b"*-1\r\n").await.len(), lists);
        assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
        let read = reads.lock().unwrap().iter().any(|r| r.starts_with("SRAND"));
        assert_eq!(read, !broken);
    }
}

/// a SPOP inside a script asks for no candidates and gets none, whatever stands beside it. a transaction
/// whose script lost its record is proposed again: the SPOP of the client then gets the members of that
/// moment, and the watch is asked about again
#[tokio::test]
async fn a_script_gets_no_candidates_and_a_second_attempt_reads_again() {
    let (backend, reads) = members_backend(None).await;
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_at(Mode::Quorum, acl.clone(), &backend).await;
    wire.sign_in(&mut requests).await;
    let body = "return redis.call('SPOP', KEYS[1])";
    let function = "function(...) return function() return nil end end";
    let code = valkeyraft_cmd::script::prepared_code(body.into(), function.into()).unwrap();
    let eval = ["EVAL", body, "1", "s"];
    let lookup = async |requests: &mut crate::api::Requests| {
        script_permission(requests).await;
        let Request::Read { reply, .. } = request(requests).await else {
            panic!("expected the registry lookup");
        };
        reply.send(known(&code)).unwrap();
    };
    wire.send(&eval).await;
    lookup(&mut requests).await;
    assert_eq!(submitted(&mut requests, b"$1\r\na\r\n").await, []);
    assert_eq!(wire.response().await, b"$1\r\na\r\n".as_slice());
    assert!(reads.lock().unwrap().is_empty(), "a script asks for none");

    let drawn = ["a", "b", "c"].map(Bytes::from).to_vec();
    for (place, broken) in [(0, [false; 2]), (1, [false; 2]), (0, [false, true])] {
        wire.send(&["WATCH", "w"]).await;
        let Request::Watch { reply, .. } = request(&mut requests).await else {
            panic!("expected a watch observation");
        };
        let watch = Watch {
            db: 0,
            key: "w".into(),
            from: 7,
            seen_ms: 10,
            deadline: -1,
        };
        reply.send(Ok(vec![watch])).unwrap();
        assert_eq!(wire.response().await, OK);
        wire.begin().await;
        let mut unlink = vec!["UNLINK"];
        unlink.resize(160, "other");
        wire.command(&mut requests, &unlink).await;
        for at in 0..2 {
            if at == place {
                wire.command(&mut requests, &["SPOP", "s"]).await;
            } else {
                wire.send(&eval).await;
                script_permission(&mut requests).await;
                check(&mut requests, &OK).await;
                assert_eq!(wire.response().await, b"+QUEUED\r\n".as_slice());
            }
        }
        wire.send(&["EXEC"]).await;
        check(&mut requests, &OK).await;
        for (evicted, broken) in [true, false].into_iter().zip(broken) {
            reads.lock().unwrap().clear();
            lookup(&mut requests).await;
            let Request::Broken { reply, .. } = request(&mut requests).await else {
                panic!("expected a question about the watch");
            };
            reply.send(broken).unwrap();
            let changed = evicted && place == 1;
            if changed {
                acl.changed();
            }
            let lists = attempted(&mut requests, b"*-1\r\n", evicted).await;
            let read = reads.lock().unwrap().iter().any(|r| r == "SRANDMEMBER s 4");
            assert_eq!(read, !broken, "evicted {evicted}");
            if broken {
                assert_eq!(lists, []);
            } else {
                assert_eq!(lists, [(place + 1, drawn.clone())], "evicted {evicted}");
            }
            if changed {
                let facts = getuser(&["on", "nopass"], "+@all", "~*");
                acl_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &facts).await;
            }
        }
        assert_eq!(wire.response().await, b"*-1\r\n".as_slice());
    }
}

/// the command goes on as it would without the read
#[tokio::test]
async fn a_failed_read_is_not_the_clients_business() {
    let errors: [&[u8]; 3] = [
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
        b"-LOADING Valkey is loading the dataset in memory\r\n",
        b"nonsense\r\n",
    ];
    let mut backends = vec![String::new()];
    for error in errors {
        backends.push(members_backend(Some(error)).await.0);
    }
    for backend in backends {
        let (mut wire, mut requests) = signed_in(&backend).await;
        wire.send(&["SPOP", "s"]).await;
        assert_eq!(submitted(&mut requests, b"$-1\r\n").await, []);
        assert_eq!(wire.response().await, b"$-1\r\n".as_slice());
    }
}

/// a user without the permission makes the proxy read nothing, and a command that asks for nothing
/// costs no round trip
#[tokio::test]
async fn permission_comes_before_the_read() {
    let (backend, reads) = members_backend(None).await;
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_at(Mode::Quorum, acl.clone(), &backend).await;
    let rules = getuser(&["on", "nopass"], "-@all +spop", "~a*");
    wire.send(&["SPOP", "k"]).await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &rules).await;
    let refusal = denied("User vr:default has no permissions to access the 'k' key");
    let dry_run = ["ACL", "DRYRUN", "vr:default", "SPOP", "k"];
    acl_read(&mut requests, &dry_run, &refusal).await;
    assert!(wire.response().await.starts_with(b"-NOPERM"));
    assert!(reads.lock().unwrap().is_empty());

    for (args, read) in [(&["SPOP", "a"][..], 4), (&["SPOP", "a", "0"], 4)] {
        wire.send(args).await;
        let dry_run = [&["ACL", "DRYRUN", "vr:default"], args].concat();
        acl_read(&mut requests, &dry_run, b"+OK\r\n").await;
        submitted(&mut requests, b"$-1\r\n").await;
        wire.response().await;
        // two commands that open the connection, SELECT and the read of the first one
        assert_eq!(reads.lock().unwrap().len(), read, "{args:?}");
    }
}
