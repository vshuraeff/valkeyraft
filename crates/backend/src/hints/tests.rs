use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use bytes::Buf;
use tokio::{
    net::{TcpListener, TcpStream},
    time::Instant,
};
use valkeyraft_resp::parse_request;

use super::*;

/// a guard against a hang
const GUARD: Duration = Duration::from_secs(50);

#[derive(Default)]
struct Seen {
    /// the process that accepts connections
    run_id: Mutex<&'static str>,
    accepted: AtomicUsize,
    open: AtomicUsize,
    commands: Mutex<Vec<String>>,
}

/// a backend that answers SRANDMEMBER with what its key says: `cut:` ends the connection after the
/// bytes that follow, `mute` gets no answer, `slow` gets AB late, `own` gets the name of the process,
/// `large:N:LEN` gets N members of LEN bytes, anything else is the answer itself. `open` was called for the
/// process `one`
async fn scripted() -> (Hints, Arc<Seen>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hints = Hints::new(&listener.local_addr().unwrap().to_string());
    hints.open("one");
    let seen = Arc::new(Seen::default());
    *seen.run_id.lock().unwrap() = "one";
    let server = seen.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            server.accepted.fetch_add(1, Ordering::SeqCst);
            server.open.fetch_add(1, Ordering::SeqCst);
            let seen = server.clone();
            let run_id = *seen.run_id.lock().unwrap();
            tokio::spawn(async move {
                serve(stream, run_id, &seen).await;
                seen.open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    (hints, seen)
}

async fn serve(mut stream: TcpStream, run_id: &str, seen: &Seen) {
    let mut buf = BytesMut::new();
    while stream.read_buf(&mut buf).await.is_ok_and(|n| n > 0) {
        while let Ok(Some((argv, used))) = parse_request(&buf) {
            buf.advance(used);
            let words: Vec<_> = argv.iter().map(|a| String::from_utf8_lossy(a)).collect();
            let shown = match &argv[0][..] {
                b"SRANDMEMBER" => format!("{} {}", words[0], words[2]),
                _ => words.join(" "),
            };
            seen.commands.lock().unwrap().push(shown);
            let large = argv.get(1).and_then(|key| key.strip_prefix(b"large:"));
            let answer = match &argv[0][..] {
                b"SRANDMEMBER" if let Some(large) = large => {
                    let large = std::str::from_utf8(large).unwrap().split_once(':').unwrap();
                    let (count, len): (usize, usize) =
                        (large.0.parse().unwrap(), large.1.parse().unwrap());
                    let member = format!("${len}\r\n{}\r\n", "m".repeat(len));
                    format!("*{count}\r\n{}", member.repeat(count)).into()
                }
                b"SRANDMEMBER" if argv[1] == "own" => format!("*1\r\n$3\r\n{run_id}\r\n").into(),
                b"SRANDMEMBER" => argv[1].clone(),
                b"INFO" => {
                    let info = format!("# Server\r\nrun_id:{run_id}\r\n");
                    format!("${}\r\n{info}\r\n", info.len()).into()
                }
                b"SELECT" if argv[1] == "9" => "-ERR DB index is out of range\r\n".into(),
                _ => Bytes::from_static(b"+OK\r\n"),
            };
            if answer == "mute" {
                continue;
            }
            let answer = if answer == "slow" {
                tokio::time::sleep(Duration::from_millis(200)).await;
                Bytes::from_static(AB.as_bytes())
            } else {
                answer
            };
            let cut = answer.strip_prefix(b"cut:");
            if stream.write_all(cut.unwrap_or(&answer)).await.is_err() || cut.is_some() {
                return;
            }
        }
    }
}

/// draws as many members as are given, and three spares, from each key in database `db`: the members of
/// each answer, sorted, and none for an answer that is missing or must not be used
async fn ask_in(db: u8, hints: &Hints, reads: &[(&str, usize)]) -> Vec<Vec<Bytes>> {
    let keys: Vec<_> = (reads.iter())
        .map(|(key, _)| Bytes::copy_from_slice(key.as_bytes()))
        .collect();
    let draw = |(key, read): (_, &(&str, usize))| Draw {
        key,
        needed: read.1,
        spares: 3,
    };
    let draws: Vec<_> = keys.iter().zip(reads).map(draw).collect();
    let take = |found: &mut Vec<_>, at: usize, mut drawn: Drawn| {
        drawn.members.sort();
        found.resize(at, Vec::new());
        found.push(drawn.members);
    };
    let draw = hints.draw(db, &draws, take);
    let mut found = timeout(GUARD, draw).await.unwrap();
    found.resize(reads.len(), Vec::new());
    found
}

async fn ask(hints: &Hints, reads: &[(&str, usize)]) -> Vec<Vec<Bytes>> {
    ask_in(3, hints, reads).await
}

async fn until(what: &str, reached: impl Fn() -> bool) {
    let deadline = Instant::now() + GUARD;
    while !reached() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

const AB: &str = "*2\r\n$1\r\na\r\n$1\r\nb\r\n";
const NONE: [Bytes; 0] = [];

#[tokio::test]
async fn one_round_trip_of_reads_on_a_named_connection_that_is_kept() {
    let (hints, seen) = scripted().await;
    let wrong = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    for _ in 0..3 {
        let found = ask(&hints, &[(AB, 1), (wrong, 2), ("*0\r\n", 1), (AB, 9)]).await;
        assert_eq!(found, [vec!["a", "b"], vec![], vec![], vec!["a", "b"]]);
    }
    assert_eq!(seen.accepted.load(Ordering::SeqCst), 1);
    let round = [
        "SELECT 3",
        "SRANDMEMBER 4",
        "SRANDMEMBER 5",
        "SRANDMEMBER 4",
        "SRANDMEMBER 12",
    ];
    let commands = seen.commands.lock().unwrap();
    let opened = ["INFO server", "CLIENT SETNAME valkeyraft-hints"];
    assert_eq!(commands[..2], opened);
    assert_eq!(commands[2..], [round, round, round].concat());
}

/// every way a read can fail leaves the members of its answer out, and of those behind it
#[tokio::test]
async fn a_failed_read_gives_fewer_members_and_costs_its_connection() {
    let (hints, seen) = scripted().await;
    for (n, answer) in [
        "-LOADING Valkey is loading the dataset in memory\r\n",
        "cut:*2\r\n$1\r\na\r\n$1\r\n",
        "cut:",
        "no reply at all\r\n",
        "*1\r\n:oops\r\n",
        // more than were asked for
        "*5\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n$1\r\ne\r\n",
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            ask(&hints, &[(AB, 1), (answer, 1)]).await,
            [&["a", "b"][..], &[]],
            "{n}"
        );
        assert_eq!(ask(&hints, &[(AB, 1)]).await[0], ["a", "b"], "after {n}");
    }
    until("cut connections", || seen.open.load(Ordering::SeqCst) == 1).await;

    let addr = valkeyraft_testbed::free_addr();
    let nobody = TcpListener::bind(&addr).await.unwrap();
    let hints = Hints::new(&addr);
    hints.open("one");
    drop(nobody);
    assert_eq!(ask(&hints, &[(AB, 1)]).await, [NONE]);
}

/// the log keeps every candidate, also one that is no member: nothing may come from a process that the
/// store did not verify, or that it gave up meanwhile, or from another database
#[tokio::test]
async fn only_the_verified_process_and_the_right_database_supply_members() {
    let (hints, seen) = scripted().await;
    assert_eq!(ask(&hints, &[("own", 1)]).await, [["one"]]);

    // another process at the address, which nobody has noticed
    hints.close();
    hints.open("one");
    *seen.run_id.lock().unwrap() = "two";
    assert_eq!(ask(&hints, &[("own", 1)]).await, [NONE]);
    hints.close();
    assert_eq!(ask(&hints, &[("own", 1)]).await, [NONE]);
    hints.open("two");
    assert_eq!(ask(&hints, &[("own", 1)]).await, [["two"]]);

    // the change comes while an answer is on its way, part of it read
    let before = seen.commands.lock().unwrap().len();
    let change = async {
        until("the read", || {
            seen.commands.lock().unwrap().len() >= before + 3
        })
        .await;
        hints.open("two");
    };
    let (found, ()) = tokio::join!(ask(&hints, &[("own", 1), ("slow", 1)]), change);
    assert_eq!(found, [NONE, NONE]);

    assert_eq!(ask_in(9, &hints, &[(AB, 1)]).await, [NONE]);
    assert_eq!(ask_in(0, &hints, &[(AB, 1)]).await, [["a", "b"]]);
}

/// the late answer of a read that was given up reaches nobody
#[tokio::test]
async fn a_silent_backend_is_waited_for_until_the_limit() {
    let (mut hints, seen) = scripted().await;
    assert_eq!(hints.limit, Duration::from_secs(5));
    hints.limit = Duration::from_millis(100);
    let start = Instant::now();
    assert_eq!(ask(&hints, &[(AB, 1), ("mute", 1)]).await[1], NONE);
    assert!(start.elapsed() >= hints.limit);
    hints.limit = GUARD;
    assert_eq!(ask(&hints, &[(AB, 1)]).await, [["a", "b"]]);
    assert_eq!(seen.accepted.load(Ordering::SeqCst), 2);
}

/// a draw gives the members that are needed whole, or none where they are too many bytes, and what it
/// leaves out costs neither the answers behind it nor the connection. spares never cost needed members
#[tokio::test]
async fn members_over_a_bound_are_left_out() {
    let (hints, seen) = scripted().await;
    for (reads, want) in [
        // spares over 1 MiB in one call
        (&[("large:4:1600000", 1)][..], &[1][..]),
        (&[("large:4:400000", 1), ("large:4:400000", 1)], &[3, 1]),
        // the longest member that a client can add
        (&[("large:4:16777216", 1), (AB, 1)], &[1, 2]),
        // 32 MiB for the needed members of one draw, not of the call
        (
            &[("large:20:1600000", 20), ("large:20:1600000", 20)],
            &[20, 20],
        ),
        (&[("large:21:1600000", 21), ("large:4:300000", 1)], &[0, 4]),
    ] {
        let found = ask(&hints, reads).await;
        assert_eq!(found.iter().map(Vec::len).collect::<Vec<_>>(), want);
    }
    assert_eq!(seen.accepted.load(Ordering::SeqCst), 1);
}

/// SRANDMEMBER answers in the order of its table. what is needed is a random choice from the answer
#[tokio::test]
async fn members_come_in_random_order() {
    const DRAWS: usize = 3000;
    let (hints, _) = scripted().await;
    let key = Bytes::from("*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
    let draw = Draw {
        key: &key,
        needed: 1,
        spares: 2,
    };
    let take = |first: &mut [usize; 3], _, drawn: Drawn| {
        assert_eq!((drawn.answered, drawn.members.len()), (3, 3));
        first[usize::from(drawn.members[0][0] - b'a')] += 1;
    };
    let first = hints.draw(0, &[draw; DRAWS], take).await;
    // 1000 each, with a standard deviation of 26
    assert_eq!(first.iter().sum::<usize>(), DRAWS);
    assert!(first.iter().all(|n| (800..1200).contains(n)), "{first:?}");
}

#[tokio::test]
async fn a_recovery_leaves_no_connection_open() {
    let (hints, seen) = scripted().await;
    ask(&hints, &[(AB, 1)]).await;
    hints.close();
    until("an idle connection", || {
        seen.open.load(Ordering::SeqCst) == 0
    })
    .await;
    hints.open("one");

    // one that is in use ends with its read
    let before = seen.commands.lock().unwrap().len();
    let close = async {
        until("the read", || {
            seen.commands.lock().unwrap().len() >= before + 4
        })
        .await;
        hints.close();
    };
    tokio::join!(ask(&hints, &[("slow", 1)]), close);
    until("a used connection", || {
        seen.open.load(Ordering::SeqCst) == 0
    })
    .await;
    assert_eq!(seen.accepted.load(Ordering::SeqCst), 2);
}

/// more callers than connections wait for one, and nobody goes without its members
#[tokio::test]
async fn callers_share_a_few_connections() {
    let (hints, seen) = scripted().await;
    let hints = Arc::new(hints);
    let calls: Vec<_> = (0..200)
        .map(|_| {
            let hints = hints.clone();
            tokio::spawn(async move { ask(&hints, &[(AB, 1)]).await })
        })
        .collect();
    for call in calls {
        assert_eq!(call.await.unwrap(), [["a", "b"]]);
    }
    assert!(seen.accepted.load(Ordering::SeqCst) <= CONNECTIONS);
}
