//! the memory that the clients of a node hold in requests that have not run (decisions B4).

use valkeyraft_resp::block;

use super::requests::{DEFAULT, accepted, command, fresh, mget, open_default, read};
use super::*;
use crate::client::input::FREE;

const REFUSED: &[u8] = b"-ERR max request memory reached\r\n";

/// the reading side of a connection in a node with `limit` bytes, and the client
pub(super) async fn reading(limit: usize) -> (Input, OwnedReadHalf, TcpStream, Arc<RequestMemory>) {
    let memory = RequestMemory::new(limit);
    let (input, stream, client) = reading_for(Account::new(memory.clone())).await;
    (input, stream, client, memory)
}

async fn reading_for(account: Arc<Account>) -> (Input, OwnedReadHalf, TcpStream) {
    let (listener, client) = loopback().await;
    let (server, _) = listener.accept().await.unwrap();
    // the writing half would end the stream for the client
    let (stream, output) = server.into_split();
    output.forget();
    (Input::new(account), stream, client)
}

/// a node with `limit` bytes and a client of it that is signed in
async fn node(limit: usize) -> (Wire, crate::api::Requests) {
    let acl = Arc::new(Acl::open());
    let (mut wire, mut requests) = Wire::start_within(Mode::Quorum, acl, "", limit).await;
    wire.sign_in(&mut requests).await;
    (wire, requests)
}

/// a SET of `size` bytes that lacks its last three
fn unfinished(size: usize) -> BytesMut {
    let mut request = command(&["SET", "k", &"v".repeat(size)]);
    request.truncate(request.len() - 3);
    request
}

pub(super) async fn until(memory: &RequestMemory, what: impl Fn(usize) -> bool) {
    let reached = async {
        while !what(memory.used()) {
            sleep(Duration::from_millis(1)).await;
        }
    };
    let reached = timeout(WAIT, reached).await;
    reached.unwrap_or_else(|_| panic!("{} bytes are used", memory.used()));
}

/// answers the next write
async fn write(requests: &mut crate::api::Requests) {
    let Request::Submit { reply, applied, .. } = request(requests).await else {
        panic!("expected a write");
    };
    reply.send(OK).unwrap();
    applied.send(Some(0)).unwrap();
}

/// the one that asks for more than is left gets the error and the end. the others keep what they have,
/// small commands are served meanwhile, and what a request gives back goes to the next one
#[tokio::test]
async fn the_requests_of_all_clients_share_one_total() {
    let (mut small, mut requests) = node(5 * MB).await;
    let mut held = Vec::new();
    for n in 1..=4 {
        let mut other = small.another(&mut requests).await;
        other.raw(&unfinished(MB)).await;
        until(&small.memory, |used| used > n * (MB - FREE)).await;
        held.push(other);
    }
    let mut last = small.another(&mut requests).await;
    // its end can come before all of it is sent
    let _ = last.stream.write_all(&unfinished(2 * MB)).await;
    assert_eq!(last.response().await, REFUSED);
    until(&small.memory, |used| used <= 4 * (MB + FREE)).await;

    let all = small.memory.used();
    assert!(small.memory.replace(0, 5 * MB - all));
    small.send(&["GET", "k"]).await;
    assert_eq!(read(&mut requests).await, ["GET", "k"]);
    assert_eq!(small.response().await, OK);
    small.send(&["SET", "k", "v"]).await;
    write(&mut requests).await;
    assert_eq!(small.response().await, OK);
    assert!(small.memory.replace(5 * MB - all, 0));

    for mut other in held {
        other.raw(b"v\r\n").await;
        write(&mut requests).await;
        assert_eq!(other.response().await, OK);
    }
    until(&small.memory, |used| used == 0).await;
    small
        .raw(&command(&["SET", "k", &"v".repeat(2 * MB)]))
        .await;
    write(&mut requests).await;
    assert_eq!(small.response().await, OK);
}

/// however a connection ends in the middle of a request, nothing of it counts after that
#[tokio::test]
async fn every_end_gives_the_bytes_back() {
    let memory = RequestMemory::new(4 * MB);
    let part = unfinished(MB);
    for end in ["client", "node", "frame", "stop", "panic", "finished"] {
        let (served, output, mut client, mut requests) = accepted(Acl::open(), &memory).await;
        let fault = Arc::new(tokio::sync::Notify::new());
        let at = fault.clone();
        let task = tokio::spawn(async move {
            tokio::select! {
                () = at.notified() => panic!("a fault in the task of the connection"),
                end = served => end,
            }
        });
        client.write_all(&command(&["PING"])).await.unwrap();
        let default = getuser(&["on", "nopass"], "+@all", "~*");
        sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &default).await;
        check(&mut requests, &OK).await;
        client.read_exact(&mut [0; 7]).await.unwrap();
        client.write_all(&part).await.unwrap();
        until(&memory, |used| used > MB - FREE).await;
        match end {
            "client" => drop(client),
            "node" => {
                output.close_origin();
            }
            "frame" => client.write_all(b"vXX").await.unwrap(),
            "stop" => task.abort(),
            "panic" => fault.notify_one(),
            _ => {
                client.write_all(b"v\r\n").await.unwrap();
                // while the command runs its arguments count
                let submitted = request(&mut requests).await;
                assert!(memory.used() > MB - FREE);
                let Request::Submit { reply, applied, .. } = submitted else {
                    panic!("expected a write");
                };
                reply.send(OK).unwrap();
                applied.send(Some(0)).unwrap();
                assert_eq!(client.read_exact(&mut [0; 5]).await.unwrap(), 5);
                until(&memory, |used| used == 0).await;
                continue;
            }
        }
        let ended = timeout(WAIT, task).await.unwrap();
        let panicked = ended.as_ref().is_err_and(|error| error.is_panic());
        assert_eq!(panicked, end == "panic", "{end}");
        assert_eq!(memory.used(), 0, "{end}");
    }
}

/// what a client may hold before it signs in counts, and is gone once it is refused. the limits of valkey
/// come first: a header beyond them is refused as before, though there is no room for the request either
#[tokio::test]
async fn a_client_that_is_not_signed_in_counts_too() {
    let acl = Arc::new(auth_backend().await);
    let (mut wire, mut requests) = Wire::start_within(Mode::Quorum, acl, "", MB).await;
    let closed = getuser(&["on"], "+@all", "~*");
    let long = "p".repeat(16384);
    let request = command(&["AUTH", "alice", &long]);
    wire.raw(&request[..request.len() - 1]).await;
    until(&wire.memory, |used| used > 0).await;
    wire.raw(b"\n").await;
    acl_read(&mut requests, &["ACL", "GETUSER", "vr:alice"], &closed).await;
    assert!(wire.response().await.starts_with(b"-WRONGPASS"));
    until(&wire.memory, |used| used == 0).await;

    let request = command(&["MGET", &long, &long, &long, &long]);
    wire.raw(&request[..request.len() - 1]).await;
    until(&wire.memory, |used| used > 3 * 16384).await;
    wire.raw(b"\n").await;
    sign_in_read(&mut requests, &["ACL", "GETUSER", "vr:default"], &closed).await;
    assert!(wire.response().await.starts_with(b"-NOAUTH"));
    until(&wire.memory, |used| used == 0).await;

    assert!(wire.memory.replace(0, MB));
    wire.raw(b"*11\r\n").await;
    let refused = b"-ERR Protocol error: unauthenticated multibulk length\r\n";
    assert_eq!(wire.response().await, refused.as_slice());
    wire.ended().await;
    assert_eq!(wire.memory.used(), MB);
}

/// the count is what the request takes in memory, not what it has on the wire: many tiny arguments, a
/// large one and one that comes byte by byte are refused before they hold more than the total
#[tokio::test]
async fn no_form_of_a_request_passes_the_count() {
    const LIMIT: usize = 200_000;
    let tiny = b"$1\r\nk\r\n".repeat(20_000);
    let large = [b"$1048576\r\n", &[b'v'; 400_000][..]].concat();
    for (name, body, step, place) in [
        // 32 bytes for each argument and 32 for its place
        ("tiny arguments", &tiny, READ, 64.0 / 7.0),
        ("tiny arguments in pieces", &tiny, 13, 64.0 / 7.0),
        ("a large one", &large, READ, 1.0),
        ("a large one byte by byte", &large, 1, 1.0),
    ] {
        let (mut input, mut stream, mut client, memory) = reading(LIMIT).await;
        client.write_all(b"*1048576\r\n").await.unwrap();
        let (mut arrived, mut most) = (0, 0);
        let end = 'read: {
            for piece in body.chunks(step) {
                client.write_all(piece).await.unwrap();
                let mut left = piece.len();
                while left > 0 {
                    let got = match input.read(&mut stream).await {
                        Ok(got) => got,
                        Err(end) => break 'read end,
                    };
                    // the header came in front of the first piece
                    let got = if arrived + got > 10 && arrived < 10 {
                        arrived + got - 10
                    } else {
                        got
                    };
                    arrived += got;
                    left = left.saturating_sub(got);
                    match input.parse(true) {
                        Ok(parsed) => assert!(parsed.is_none()),
                        Err(end) => break 'read end,
                    }
                    let held = (arrived as f64 * place) as usize;
                    assert!(
                        memory.used() + FREE + READ >= held,
                        "{name}: {held} are held"
                    );
                    most = most.max(memory.used());
                }
            }
            panic!("{name} is not refused");
        };
        assert!(matches!(end, End::NoMemory), "{name}: {end:?}");
        assert!(most <= LIMIT, "{name}: {most}");
        // the last step was a list that doubles
        assert!(most > LIMIT / 4, "{name}: {most}");
        drop(input);
        assert_eq!(memory.used(), 0, "{name}");
    }
}

/// with the smallest total that the configuration takes, one client gets the largest value and the most
/// arguments through
#[tokio::test]
async fn the_largest_requests_fit_into_the_smallest_total() {
    let (mut wire, mut requests) = node(64 * MB).await;
    let around = command(&["GET", &"k".repeat(MB)]).len() - MB;
    let key = "k".repeat(MAX_REQUEST_BYTES - around - 1);
    for request in [command(&["GET", &key]), mget(1_048_576)] {
        let (sent, argv) = tokio::join!(wire.stream.write_all(&request), read(&mut requests));
        sent.unwrap();
        assert_eq!(command(&argv), request);
        assert_eq!(wire.response().await, OK);
        until(&wire.memory, |used| used == 0).await;
    }
}

/// a client with small commands needs nothing of the total, however its pipeline is cut
#[tokio::test]
async fn small_commands_are_served_when_the_total_is_used_up() {
    let (mut input, mut stream, mut client, memory) = reading(MB).await;
    assert!(memory.replace(0, MB));
    let one = command(&["SET", "key", &"v".repeat(1000)]);
    let inline = b"SET key 12345\r\n";
    let pipeline = [&one[..], inline].concat().repeat(300);
    let sent = pipeline.clone();
    let writer = tokio::spawn(async move {
        for piece in sent.chunks(7919) {
            client.write_all(piece).await.unwrap();
        }
        client
    });
    let (mut taken, mut commands) = (0, 0);
    while taken < pipeline.len() {
        while let Some((_, used)) = input.parse(true).unwrap() {
            taken += used;
            commands += 1;
            input.command_done();
        }
        if taken < pipeline.len() {
            input.read(&mut stream).await.unwrap();
        }
    }
    assert_eq!((commands, memory.used()), (600, MB));
    drop(writer.await.unwrap());
}

/// sends `pieces`, each after the one before it was read and parsed, and counts the commands in them
async fn served(
    (input, stream, client): &mut (Input, OwnedReadHalf, TcpStream),
    pieces: &[&[u8]],
) -> Result<usize, End> {
    let mut commands = 0;
    for piece in pieces {
        client.write_all(piece).await.unwrap();
        let mut left = piece.len();
        while left > 0 {
            left -= input.read(stream).await?;
            while input.parse(true)?.is_some() {
                commands += 1;
                input.command_done();
            }
        }
    }
    Ok(commands)
}

/// with nothing left in the total a SET with a key of 24 bytes and a value of up to 1944 fits (B4): in
/// both forms, however it is cut, behind another command, and beside a queue of MULTI that is full
#[tokio::test]
async fn a_small_command_always_fits() {
    const MOST: usize = 1944;
    let key = "k".repeat(24);
    let set = |inline, size| match inline {
        true => format!("SET {key} {}\r\n", "v".repeat(size)).into_bytes(),
        false => command(&["SET", &key, &"v".repeat(size)]).to_vec(),
    };
    for (inline, multi) in [(false, false), (false, true), (true, false), (true, true)] {
        let account = Account::new(RequestMemory::new(0));
        let mut client = reading_for(account.clone()).await;
        client.2.set_nodelay(true).unwrap();
        let queue = Share::queue(account);
        if multi {
            // 8 bytes less than a queue may have
            let (input, stream, wire) = &mut client;
            wire.write_all(&set(false, 3784)).await.unwrap();
            while input.parse(true).unwrap().is_none() {
                input.read(stream).await.unwrap();
            }
            assert!(queue.take_request());
            input.command_done();
        }
        for size in 1..=MOST {
            let wire = [b"PING\r\n", &set(inline, size)[..]].concat();
            // the last byte of the value comes alone: the rest of it moves to a place of the whole size
            let mut cuts = vec![0, wire.len() - 3];
            match size {
                1 | 110 | 700 => cuts.extend(1..wire.len()),
                MOST => cuts.extend((1..wire.len()).step_by(7)),
                _ => {}
            }
            for cut in cuts {
                let (first, rest) = wire.split_at(cut);
                let commands = served(&mut client, &[first, rest]).await;
                assert!(
                    matches!(commands, Ok(2)),
                    "inline {inline}, MULTI {multi}, {size} bytes cut at {cut}: {commands:?}"
                );
            }
        }
        if multi && !inline {
            let wire = set(inline, MOST + 1);
            let (first, rest) = wire.split_at(wire.len() - 3);
            let refused = served(&mut client, &[first, rest]).await;
            assert!(matches!(refused, Err(End::NoMemory)), "{refused:?}");
        }
    }
}

/// what a long line made of the buffer is given back also when the total has no room for a second one
#[tokio::test]
async fn small_commands_fit_behind_a_long_line() {
    let line = [b"PING ", &[b'a'; 12_000][..], b"\r\n"].concat();
    let small = command(&["SET", "key", &"v".repeat(100)]).repeat(32);
    let wire = [line, small].concat();
    // the line leaves more than a quarter of 16 KiB behind it
    assert!((12_007 + 4096..=16384).contains(&wire.len()));
    let limit = 12_300;
    let (mut input, mut stream, mut client, memory) = reading(limit).await;
    client.write_all(&wire).await.unwrap();
    while input.bytes.len() < wire.len() {
        input.read(&mut stream).await.unwrap();
    }
    assert!(input.parse(true).unwrap().is_some());
    input.command_done();
    assert_eq!((input.bytes.capacity(), memory.used()), (READ, 0));
    assert!(memory.replace(0, limit));
    for _ in 0..32 {
        assert!(input.parse(true).unwrap().is_some());
        input.command_done();
    }
}

/// what has arrived of a request counts also while the node looks whether `default` may send the rest
#[tokio::test]
async fn a_request_counts_while_its_limits_are_asked_for() {
    let (mut wire, mut requests, _acl) = fresh().await;
    let (long, large) = ("k".repeat(16384), "k".repeat(16385));
    let whole = command(&["MGET", &long, &long, &long, &large]);
    let (part, rest) = whole.split_at(whole.len() - large.len() - 2);
    let (first, header) = part.split_at(part.len() - "$16385\r\n".len());
    let request = block(5 * size_of::<Bytes>()) + block(4) + 3 * block(16384);
    let held = request + block(READ) - FREE;
    wire.raw(first).await;
    until(&wire.memory, |used| used == held).await;
    // alone, so that nothing is allocated in the call that ends in the question
    wire.raw(header).await;
    let Request::AclRead { reply, .. } = super::request(&mut requests).await else {
        panic!("expected the facts of default");
    };
    assert_eq!(wire.memory.used(), held);
    reply.send(open_default().into()).unwrap();
    // the parser goes on and waits for the argument
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(wire.memory.used(), held);
    wire.raw(rest).await;
    sign_in_read(&mut requests, &DEFAULT, &open_default()).await;
    assert_eq!(command(&read(&mut requests).await), whole);
    assert_eq!(wire.response().await, OK);
    until(&wire.memory, |used| used == 0).await;
}

/// while the buffer of a long line moves, both places of it count, each as a block of the allocator
#[tokio::test]
async fn a_buffer_that_grows_counts_twice() {
    // from 32 KiB to 64
    let both = block(32768) + block(65536) - FREE;
    assert_eq!(both, 96 * 1024 + 32 - FREE);
    for (limit, fits) in [(both - 1, false), (both, true)] {
        let (mut input, mut stream, mut client, memory) = reading(limit).await;
        client.write_all(&[b'a'; 40_000]).await.unwrap();
        let end = loop {
            match input.read(&mut stream).await {
                Ok(_) if input.bytes.len() == 40_000 => break None,
                Ok(_) => {}
                Err(end) => break Some(end),
            }
        };
        assert_eq!(end.is_none(), fits, "{end:?}");
        // nothing was allocated for a refused read
        let size = if fits { 65536 } else { 32768 };
        assert_eq!(input.bytes.capacity(), size);
        assert_eq!(memory.used(), block(size) - FREE);
    }
}

/// a client that does not take its reply holds nothing of the total for the request
#[tokio::test]
async fn a_reply_that_nobody_reads_holds_no_request() {
    let (mut wire, mut requests) = node(4 * MB).await;
    wire.raw(&command(&["GET", &"k".repeat(MB)])).await;
    let Request::Read { reply, .. } = request(&mut requests).await else {
        panic!("expected a read");
    };
    assert!(wire.memory.used() > MB - FREE);
    reply.send(vec![b'v'; 32 * MB].into()).unwrap();
    until(&wire.memory, |used| used == 0).await;
}

/// what waits behind a blocking command counts. without room nothing more is read, the command keeps its
/// place and gets its reply, and only then the client is refused
#[tokio::test]
async fn a_pipeline_behind_a_blocking_command_counts() {
    let (mut wire, mut requests) = node(MB).await;
    wire.send(&["WAIT", "1", "0"]).await;
    check(&mut requests, &OK).await;
    let Request::Blocking(crate::api::BlockRequest::Replicas { reply, .. }) =
        request(&mut requests).await
    else {
        panic!("expected a replica count");
    };
    let behind = unfinished(3 * MB);
    let (mut from_node, mut to_node) = wire.stream.split();
    let mut reply = Some(reply);
    let refused = async {
        until(&wire.memory, |used| used > MB / 3).await;
        // it has read what fits and stays there
        sleep(Duration::from_millis(100)).await;
        assert!((MB / 3..=MB).contains(&wire.memory.used()));
        reply.take().unwrap().send(Ok(1)).unwrap();
        let mut last = Vec::new();
        from_node.read_to_end(&mut last).await.unwrap();
        last
    };
    // the rest of it is dropped after the end
    let (_, last) = tokio::join!(to_node.write_all(&behind), timeout(WAIT, refused));
    assert_eq!(last.unwrap(), [&b":1\r\n"[..], REFUSED].concat());
    until(&wire.memory, |used| used == 0).await;
}

/// a queued command counts once, from its first byte to the end of its transaction
#[tokio::test]
async fn a_queue_counts_until_its_transaction_ends() {
    // no room for the second command in both of its places
    let (mut wire, mut requests) = node(3 * MB - 2 * FREE).await;
    let queued = command(&["SET", "k", &"v".repeat(MB)]);
    let aborted = b"-EXECABORT Transaction discarded because of previous errors.\r\n".as_slice();
    for end in ["EXEC", "DISCARD", "RESET", "WATCH", "LOADING", "QUIT"] {
        wire.begin().await;
        for n in 1..=2 {
            wire.raw(&queued).await;
            check(&mut requests, &OK).await;
            assert_eq!(wire.response().await, b"+QUEUED\r\n".as_slice());
            let used = wire.memory.used();
            assert!(
                (n * MB - FREE..n * MB + FREE).contains(&used),
                "{end}: {used}"
            );
        }
        match end {
            "EXEC" => {
                wire.send(&["EXEC"]).await;
                check(&mut requests, &OK).await;
                let submitted = request(&mut requests).await;
                assert!(wire.memory.used() > 2 * MB - FREE);
                let Request::Submit { reply, applied, .. } = submitted else {
                    panic!("expected a transaction");
                };
                reply
                    .send(Bytes::from_static(b"*2\r\n+OK\r\n+OK\r\n"))
                    .unwrap();
                applied.send(Some(0)).unwrap();
                assert!(wire.response().await.starts_with(b"*2"));
            }
            "DISCARD" => assert_eq!(wire.command(&mut requests, &["DISCARD"]).await, OK),
            "RESET" => {
                wire.send(&["RESET"]).await;
                assert_eq!(wire.response().await, b"+RESET\r\n".as_slice());
                until(&wire.memory, |used| used == 0).await;
                wire.sign_in(&mut requests).await;
                // the connection still counts
                wire.raw(&queued[..queued.len() - 1]).await;
                until(&wire.memory, |used| used > MB - FREE).await;
                wire.raw(b"\n").await;
                write(&mut requests).await;
                assert_eq!(wire.response().await, OK);
            }
            "WATCH" => {
                let refused = wire.command(&mut requests, &["WATCH", "k"]).await;
                assert!(refused.starts_with(b"-ERR"), "{refused:?}");
                assert_eq!(wire.command(&mut requests, &["EXEC"]).await, aborted);
            }
            "LOADING" => {
                wire.send(&["EXEC"]).await;
                check(&mut requests, LOADING).await;
                assert_eq!(wire.response().await, LOADING);
            }
            _ => {
                wire.send(&["QUIT"]).await;
                assert_eq!(wire.response().await, OK);
                wire.ended().await;
            }
        }
        until(&wire.memory, |used| used == 0).await;
    }
}

/// without room for it a command is refused as one that makes the transaction too large: the client goes on
#[tokio::test]
async fn a_queue_without_room_ends_in_an_aborted_exec() {
    let (mut wire, mut requests) = node(MB).await;
    assert!(wire.memory.replace(0, MB));
    wire.begin().await;
    let mut refused = 0;
    for _ in 0..200 {
        let reply = wire.command(&mut requests, &["SET", "key", "value"]).await;
        match &reply[..] {
            b"+QUEUED\r\n" => assert_eq!(refused, 0, "queued after a refusal"),
            other => {
                assert_eq!(other, REFUSED);
                refused += 1;
            }
        }
    }
    assert!((100..200).contains(&refused), "{refused}");
    let reply = wire.command(&mut requests, &["EXEC"]).await;
    assert!(reply.starts_with(b"-EXECABORT"), "{reply:?}");
    assert_eq!(wire.memory.used(), MB);
    // a small transaction still runs
    wire.begin().await;
    let queued = wire.command(&mut requests, &["SET", "key", "value"]).await;
    assert_eq!(queued, b"+QUEUED\r\n".as_slice());
    wire.send(&["EXEC"]).await;
    check(&mut requests, &OK).await;
    let Request::Submit { reply, applied, .. } = request(&mut requests).await else {
        panic!("expected a transaction");
    };
    reply.send(Bytes::from_static(b"*1\r\n+OK\r\n")).unwrap();
    applied.send(Some(0)).unwrap();
    assert_eq!(wire.response().await, b"*1\r\n+OK\r\n".as_slice());
}
