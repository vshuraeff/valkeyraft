use super::*;

/// RESET clears what the client set up. the connection still hears of the stop
#[tokio::test]
async fn a_stop_ends_a_connection_after_its_reset() {
    let (mut idle, mut requests) = Wire::start(Mode::Quorum).await;
    let status = idle.status.clone();
    let mut writer = idle.another(&mut requests).await;
    for wire in [&mut idle, &mut writer] {
        wire.send(&["RESET"]).await;
        assert_eq!(wire.response().await, b"+RESET\r\n".as_slice());
        wire.sign_in(&mut requests).await;
    }
    writer.send(&["INCR", "n"]).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected a write");
    };

    status.drain.set(State::Closing);
    idle.ended().await;
    reply.send(Bytes::from_static(b":1\r\n")).unwrap();
    applied.send(Some(0)).unwrap();
    assert_eq!(writer.response().await, b":1\r\n".as_slice());
    writer.ended().await;
    let served = timeout(WAIT, &mut idle.listener).await.unwrap().unwrap();
    served.unwrap();
    assert_eq!(status.drain.clients_cut.load(Ordering::Acquire), 0);
}

/// what belongs to the connection is the same one after RESET
#[tokio::test]
async fn a_reset_keeps_what_belongs_to_the_connection() {
    let (clients, _requests) = crate::api::clients(1);
    let addr = ([127, 0, 0, 1], 1).into();
    let acl = Arc::new(Acl::open());
    let hints = Arc::new(Hints::new(""));
    let mut session = Session::new(
        clients,
        Mode::Quorum,
        1,
        addr,
        addr,
        acl.clone(),
        None,
        hints,
    );
    let (phase, stop, over) = (
        session.phase.clone(),
        session.stop.clone(),
        session.over.clone(),
    );
    acl.sessions_end();
    session.reset();
    assert!(Arc::ptr_eq(&session.phase, &phase), "what a cut goes by");
    assert!(session.stop.same_channel(&stop), "the stop");
    assert!(session.over.same_channel(&over), "the end of the service");
    assert!(session.clients.is_over(), "the life that it began in");
}

/// S2: who waits for nothing leaves at once, a command in hand gets its reply, a transaction may finish, and
/// the rest is cut when the time is over
#[tokio::test]
async fn a_stop_ends_each_connection_after_what_is_in_hand() {
    let (mut idle, mut requests) = Wire::start(Mode::Quorum).await;
    let status = idle.status.clone();
    let mut blocked = idle.another(&mut requests).await;
    let mut writer = idle.another(&mut requests).await;
    let mut finishes = idle.another(&mut requests).await;
    let mut in_multi = idle.another(&mut requests).await;
    let mut deaf = idle.another(&mut requests).await;

    blocked.send(&["BLPOP", "k", "0"]).await;
    check(&mut requests, &OK).await;
    let _registered = request(&mut requests).await;
    for wire in [&mut finishes, &mut in_multi] {
        wire.begin().await;
    }
    deaf.send(&["GET", "large"]).await;
    let Request::Read { reply, .. } = request(&mut requests).await else {
        panic!("expected a read");
    };
    // more than the buffers of both sockets hold
    let large = vec![b'x'; 32 << 20];
    reply
        .send([b"$33554432\r\n", &large[..], b"\r\n"].concat().into())
        .unwrap();
    writer.send(&["INCR", "n"]).await;
    // the second one is not in hand, and it is not served
    writer.send(&["INCR", "n"]).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected a write");
    };

    status.drain.set(State::Closing);
    idle.ended().await;
    blocked.ended().await;
    // the node forgets the waiter
    assert!(matches!(
        request(&mut requests).await,
        Request::Blocking(crate::api::BlockRequest::Remove(_))
    ));
    let addr = idle.stream.peer_addr().unwrap();
    assert!(TcpStream::connect(addr).await.is_err(), "it still listens");
    reply.send(Bytes::from_static(b":1\r\n")).unwrap();
    applied.send(Some(0)).unwrap();
    assert_eq!(writer.response().await, b":1\r\n".as_slice());
    writer.ended().await;
    assert_eq!(finishes.command(&mut requests, &["DISCARD"]).await, OK);
    finishes.ended().await;

    let gone = || status.drain.clients_gone.load(Ordering::Acquire);
    assert!(!gone());
    assert_eq!(
        in_multi.command(&mut requests, &["GET", "k"]).await,
        "+QUEUED\r\n"
    );
    status.drain.set(State::Settling);
    in_multi.ended().await;
    let served = timeout(WAIT, &mut idle.listener).await.unwrap().unwrap();
    served.unwrap();
    assert!(gone());
    assert_eq!(status.drain.clients_cut.load(Ordering::Acquire), 2);
}
