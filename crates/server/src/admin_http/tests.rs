use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use super::*;
use crate::config::Config;
use crate::status::Reason;
use crate::status::tests::{status, turn};
use crate::testing::WAIT;

/// a listener with a status of its own, and its address
fn listener() -> (oneshot::Sender<()>, SocketAddr, Arc<Status>) {
    listener_with(sync_channel(1).0)
}

fn listener_with(
    troubles: SyncSender<io::Error>,
) -> (oneshot::Sender<()>, SocketAddr, Arc<Status>) {
    let status = status();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let admin = spawn(listener, status.clone(), troubles).unwrap();
    (admin, addr, status)
}

fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream
}

/// everything that the listener sends until it closes
fn send(addr: SocketAddr, request: &[u8]) -> String {
    let mut stream = connect(addr);
    stream.write_all(request).unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).unwrap();
    String::from_utf8(answer).unwrap()
}

fn get(addr: SocketAddr, path: &str) -> String {
    send(
        addr,
        format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes(),
    )
}

/// a closed connection, with or without a reset
fn closed(stream: &mut TcpStream) -> bool {
    matches!(stream.read(&mut [0]), Ok(0) | Err(_))
}

#[test]
fn each_path_answers_its_question() {
    let (_admin, addr, status) = listener();
    // a start is alive and not ready
    assert!(get(addr, "/livez").starts_with("HTTP/1.1 200 OK\r\n"));
    let starting = get(addr, "/readyz");
    assert!(starting.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
    assert!(starting.ends_with("\r\n\r\nstarting\n"), "{starting}");

    status.turn(turn(Some(Reason::NoQuorum)));
    assert!(get(addr, "/readyz").ends_with("\r\n\r\nno_quorum\n"));
    status.turn(turn(None));
    let ready = get(addr, "/readyz");
    assert!(ready.starts_with("HTTP/1.1 200 OK\r\n"));
    assert!(ready.contains("\r\nContent-Length: 6\r\n"));
    assert!(ready.contains("\r\nConnection: close\r\n"));
    assert!(ready.ends_with("\r\n\r\nready\n"));

    let no = get(addr, "/rollout");
    assert!(no.starts_with("HTTP/1.1 503 Service Unavailable\r\n"));
    let told = "\r\n\r\nthis node does not know the voters yet\n";
    assert!(no.contains(told), "{no}");
    let lists = get(addr, "/rollout?without=0,1");
    assert!(lists.contains("\nthis node is in the list"), "{lists}");
    for query in [
        "",
        "without=",
        "without=x",
        "without=0;2",
        "all=1",
        "without=\u{e9}",
    ] {
        let wrong = get(addr, &format!("/rollout?{query}"));
        assert!(wrong.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{query}");
    }

    let document = get(addr, "/status");
    assert!(document.contains("\r\nContent-Type: application/json\r\n"));
    let (_, body) = document.split_once("\r\n\r\n").unwrap();
    let body: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(body["state"], "running");
    // a scraper can send parameters
    let metrics = get(addr, "/metrics?x=1");
    assert!(metrics.contains("\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n"));
    assert!(metrics.contains("\n# TYPE valkeyraft_ready gauge\n"));
}

#[test]
fn a_wrong_request_gets_its_refusal_and_no_echo() {
    let (_admin, addr, _status) = listener();
    let long = [
        b"GET /livez HTTP/1.1\r\nX: ",
        &[b'x'; MAX_REQUEST][..],
        b"\r\n\r\n",
    ]
    .concat();
    let rows: [(&[u8], u16); 26] = [
        (
            b"POST /livez HTTP/1.1\r\nContent-Length: 6\r\n\r\nSECRET",
            405,
        ),
        (b"HEAD /livez HTTP/1.1\r\n\r\n", 405),
        (b"get /livez HTTP/1.1\r\n\r\n", 405),
        (b"GET / HTTP/1.1\r\n\r\n", 404),
        (b"GET /SECRET HTTP/1.1\r\n\r\n", 404),
        (b"GET /livez/ HTTP/1.1\r\n\r\n", 404),
        (b"GET /../livez HTTP/1.1\r\n\r\n", 404),
        (b"GET http://x/livez HTTP/1.1\r\n\r\n", 404),
        (b"GET \xff\xfe\x00 HTTP/1.1\r\n\r\n", 404),
        (
            b"GET /livez HTTP/1.1\r\ncontent-LENGTH: 6\r\n\r\nSECRET",
            400,
        ),
        (
            b"GET /livez HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n6\r\nSECRET",
            400,
        ),
        (b"GET /livez HTTP/1.1\r\nContent-Length: 0\r\n\r\n", 200),
        (b"GET /livez HTTP/1.1\r\nContent-Length: 000\r\n\r\n", 200),
        (b"GET /livez HTTP/1.1\r\nContent-Length: 0010\r\n\r\n", 400),
        (b"GET /livez HTTP/1.1\r\nContent-Length:\r\n\r\n", 400),
        (b"GET /livez HTTP/1.0\r\n\r\n", 200),
        (b"GET /livez HTTP/1.\r\n\r\n", 400),
        (b"GET /livez HTTP/1.x\r\n\r\n", 400),
        (b"GET /livez HTTP/1.11\r\n\r\n", 400),
        (b"GET /livez HTTP/\r\n\r\n", 400),
        (b"GET /livez HTTP/2\r\n\r\n", 400),
        (b"GET /livez\r\n\r\n", 400),
        (b"GET  /livez HTTP/1.1\r\n\r\n", 400),
        (b"\r\n\r\n", 400),
        (b"*1\r\n$4\r\nPING\r\n\r\n", 400),
        (&long, 431),
    ];
    for (request, code) in rows {
        let answer = send(addr, request);
        let row = String::from_utf8_lossy(&request[..request.len().min(60)]);
        assert!(
            answer.starts_with(&format!("HTTP/1.1 {code} ")),
            "{row}: {answer}"
        );
        assert!(!answer.contains("SECRET"), "{row}: {answer}");
        assert_eq!(answer.contains("Allow: GET"), code == 405, "{row}");
    }
}

/// the largest request that is served, and one byte more
#[test]
fn a_request_is_at_most_8_kib() {
    let (_admin, addr, _status) = listener();
    for (len, code) in [(MAX_REQUEST, 200), (MAX_REQUEST + 1, 431)] {
        let mut request = b"GET /livez HTTP/1.1\r\nX: ".to_vec();
        request.resize(len - HEAD_END.len(), b'x');
        request.extend(HEAD_END);
        assert!(
            send(addr, &request).starts_with(&format!("HTTP/1.1 {code} ")),
            "{len}"
        );
    }
}

/// a client that sends for ever is read for a bounded number of bytes and of seconds
#[test]
fn an_endless_request_ends() {
    let (_admin, addr, _status) = listener();
    let mut stream = connect(addr);
    let piece = vec![b'x'; MAX_REQUEST];
    let mut sent = 0usize;
    while stream.write_all(&piece).is_ok() {
        sent += piece.len();
        // what the buffers of two sockets can hold on top is no concern of the listener
        assert!(sent < 1 << 30, "it reads for ever");
    }
}

#[test]
fn a_slow_request_ends_and_holds_nobody_up() {
    let (_admin, addr, _status) = listener();
    let mut slow = connect(addr);
    slow.set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    let began = Instant::now();
    for byte in b"GET /livez HTTP/1.1".iter().cycle() {
        if slow.write_all(&[*byte]).is_err() {
            break;
        }
        match slow.read(&mut [0]) {
            Err(error) if matches!(error.kind(), io::ErrorKind::WouldBlock) => {}
            Ok(0) | Err(_) => break,
            Ok(_) => panic!("an answer to half a request"),
        }
        assert!(get(addr, "/livez").starts_with("HTTP/1.1 200 "));
        assert!(began.elapsed() < WAIT);
    }
    assert!(began.elapsed() >= TIME);
}

/// connections that say nothing, and those that keep their connection open after the answer: a new one
/// is served at once, and no more than the limit are open
#[test]
fn a_probe_passes_300_connections_that_do_nothing() {
    let (_admin, addr, _status) = listener();
    let mut config = Config::parse(
        "cluster_name = \"test\"\nnode_id = 0\nclient_addr = \"a:1\"\npeer_addr = \"a:1\"\nbackend_addr = \"a:1\"\nwal_dir = \"a\"\n\
         [[members]]\nid = 0\naddr = \"a:1\"\n\
         [[members]]\nid = 1\naddr = \"a:1\"\n[[members]]\nid = 2\naddr = \"a:1\"\n",
    )
    .unwrap();
    config.max_clients = 1024;
    crate::raise_open_files(&config).unwrap();
    for sent in ["", "GET /livez HTTP/1.1\r\n\r\n"] {
        let mut idle = Vec::new();
        for count in [100, 300] {
            while idle.len() < count {
                let mut stream = connect(addr);
                stream.write_all(sent.as_bytes()).unwrap();
                idle.push(stream);
            }
            assert!(get(addr, "/livez").starts_with("HTTP/1.1 200 "));
        }
        for old in &mut idle[..300 - MAX_CONNECTIONS] {
            let mut answer = Vec::new();
            // no reset may cut an answer off
            if sent.is_empty() {
                assert!(closed(old));
            } else {
                old.read_to_end(&mut answer).unwrap();
                assert!(answer.starts_with(b"HTTP/1.1 200 "));
            }
        }
    }
}

/// the test has the only worker of its runtime, and waits for the answer without giving it away
#[tokio::test(flavor = "current_thread")]
async fn it_answers_while_every_worker_of_the_node_is_blocked() {
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let _admin = start(Some(&addr.to_string()), status()).await.unwrap();
    let turns = Arc::new(AtomicU64::new(0));
    let counted = turns.clone();
    tokio::spawn(async move {
        loop {
            counted.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await;
        }
    });
    tokio::task::yield_now().await;
    let before = turns.load(Ordering::Relaxed);
    for _ in 0..20 {
        assert!(get(addr, "/livez").starts_with("HTTP/1.1 200 "));
        assert!(get(addr, "/metrics").starts_with("HTTP/1.1 200 "));
    }
    assert_eq!(turns.load(Ordering::Relaxed), before, "the runtime ran");
}

#[tokio::test]
async fn an_address_in_use_ends_the_start_by_the_name_of_the_setting() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let error = start(Some(&addr), status()).await.err().unwrap();
    let error = format!("{error:#}");
    assert!(error.starts_with("bind admin_addr: "), "{error}");
    assert!(!error.contains(&addr), "{error}");
}

#[test]
fn the_listener_ends_with_the_node() {
    let (admin, addr, _status) = listener();
    assert!(get(addr, "/livez").starts_with("HTTP/1.1 200 "));
    drop(admin);
    let began = Instant::now();
    while TcpStream::connect(addr).is_ok() {
        assert!(began.elapsed() < WAIT);
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// both threads let go of the status when they end
#[tokio::test]
async fn both_threads_end_with_the_node() {
    for addr in [None, Some("127.0.0.1:0")] {
        let status = status();
        let admin = start(addr, status.clone()).await.unwrap();
        assert_eq!(Arc::strong_count(&status), 2 + usize::from(addr.is_some()));
        drop(admin);
        let began = Instant::now();
        while Arc::strong_count(&status) > 1 {
            assert!(began.elapsed() < WAIT);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// a line of the log ends in here
struct Writer(std::sync::mpsc::Sender<()>, bool);

impl Write for Writer {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        self.0.send(()).unwrap();
        if self.1 {
            panic!("nobody can write here");
        }
        loop {
            std::thread::park();
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// a node that starts has a line to log. one writer waits for ever, the other one panics
#[test]
fn the_log_cannot_stop_the_answers() {
    // a second subscriber: with only one, tracing lets the first thread that reaches a line decide for all
    // whether anybody wants it
    let _second = tracing::Dispatch::new(tracing_subscriber::fmt().finish());
    for panics in [false, true] {
        let (troubles, heard) = sync_channel(1);
        let (_stop, addr, status) = listener_with(troubles.clone());
        let (wrote, written) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let writer = move || Writer(wrote.clone(), panics);
            let log = tracing_subscriber::fmt().with_writer(writer).finish();
            let _guard = tracing::subscriber::set_default(log);
            watch(&status, &heard, true);
        });
        written.recv_timeout(WAIT).expect("a line");
        // the accept loop has something to say too, and more than the channel holds
        for _ in 0..3 {
            let _ = troubles.try_send(io::Error::other("no more files"));
        }
        for path in ["/livez", "/metrics", "/status"] {
            assert!(get(addr, path).starts_with("HTTP/1.1 200 "), "{path}");
        }
        assert!(get(addr, "/readyz").ends_with("starting\n"));
        if panics {
            // the thread lives, and tries the next line
            written.recv_timeout(WAIT).expect("another line");
        }
    }
}

/// somebody else at the address of the node: an answer in small pieces, and one without an end
#[test]
fn a_probe_ends_whatever_answers_it() {
    // the first one would go on for minutes, and the time ends it. the second one ends at the most bytes for an answer
    let short = Duration::from_millis(300);
    for (piece, pause, time) in [(1, 20, short), (1 << 16, 0, WAIT)] {
        let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = other.local_addr().unwrap().to_string();
        std::thread::spawn(move || {
            let (mut stream, _) = other.accept().unwrap();
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\n\r\n");
            // a probe that waits for the end gets it here, and then it has an answer or no time left
            let began = Instant::now();
            while began.elapsed() < WAIT && stream.write_all(&vec![b'x'; piece]).is_ok() {
                std::thread::sleep(Duration::from_millis(pause));
            }
        });
        let began = Instant::now();
        let answer = ask_within(&addr, "/status", time);
        assert!(began.elapsed() < WAIT, "{:?}", began.elapsed());
        match answer {
            Ok((_, text)) => assert!(pause == 0 && text.len() < MAX_ANSWER as usize),
            Err(error) => assert!(pause > 0, "{error:#}"),
        }
    }
}

/// the question of the `probe` command, also to a listener on every address of the host
#[test]
fn asking_gives_the_verdict_and_the_text() {
    let (_admin, addr, status) = listener();
    let ask = |question| super::ask(&addr.to_string(), question, &[]).unwrap();
    assert_eq!(ask(Question::Live), (true, "alive".into()));
    assert_eq!(ask(Question::Ready), (false, "starting".into()));
    status.turn(turn(None));
    assert_eq!(ask(Question::Ready), (true, "ready".into()));
    let (yes, document) = ask(Question::Status);
    assert!(yes && document.contains("\"state\":\"running\""));

    let everywhere = super::ask(&format!("0.0.0.0:{}", addr.port()), Question::Live, &[]);
    assert_eq!(everywhere.unwrap(), (true, "alive".into()));
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed = silent.local_addr().unwrap().to_string();
    drop(silent);
    assert!(super::ask(&closed, Question::Live, &[]).is_err());
}
