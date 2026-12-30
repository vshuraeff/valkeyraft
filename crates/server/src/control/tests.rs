use std::io::{BufRead, BufReader};
use std::os::unix::net::UnixListener as DeadListener;
use std::process::{Command as Process, Stdio};
use std::time::Instant;

use rustix::net::{AddressFamily, SocketAddrUnix, SocketType};
use valkeyraft_proto::Slot;

use super::*;
use crate::api::{FENCED, LEAVING, LOADING, LOG_FULL, REMOVED, behind};
use crate::node::REPLY_LOST;
use crate::testing::WAIT;

const NODE: u32 = 10_001;
const HASH: &str = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

fn control(uid: u32) -> (Control, crate::api::Requests) {
    let (clients, requests) = crate::api::clients(8);
    let control = Control {
        clients,
        acl: Arc::new(Acl::open()),
        status: crate::status::tests::status(),
        uid,
        source: "unix:/s".into(),
    };
    (control, requests)
}

/// one connection of this caller that sends `request` and its end; the answer
async fn asked(control: &Control, uid: u32, request: &[u8]) -> String {
    let (mut near, far) = tokio::io::duplex(4096);
    near.write_all(request).await.unwrap();
    near.shutdown().await.unwrap();
    let caller = Caller {
        uid,
        pid: Some(4711),
    };
    let talk = timeout(WAIT, control.converse(far, caller)).await;
    talk.expect("it waits for a request that the test did not expect");
    let mut answer = String::new();
    near.read_to_string(&mut answer).await.unwrap();
    answer
}

/// what this thread logs, as in the tests of the transport
fn capture_log() -> (tempfile::NamedTempFile, tracing::subscriber::DefaultGuard) {
    let log = tempfile::NamedTempFile::new().unwrap();
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(log.reopen().unwrap())
        .finish();
    (log, tracing::subscriber::set_default(subscriber))
}

fn lines(log: &tempfile::NamedTempFile, with: &str) -> Vec<String> {
    let log = fs::read_to_string(log.path()).unwrap();
    let lines = log.lines().filter(|line| line.contains(with));
    lines.map(Into::into).collect()
}

/// takes the next request, which has to be the check of the admission
async fn admit(requests: &mut crate::api::Requests, answer: &'static [u8]) {
    let Some(Request::Check(reply)) = requests.recv().await else {
        panic!("no check first");
    };
    reply.send(Bytes::from_static(answer)).unwrap();
}

#[tokio::test]
async fn only_the_user_of_the_node_and_root_are_heard() {
    let (log, _capture) = capture_log();
    let request = Password::None.request();
    let (control, mut requests) = control(NODE);
    for uid in [NODE + 1, 1, 501, u32::MAX] {
        let answer = asked(&control, uid, request.as_bytes()).await;
        assert_eq!(
            answer,
            "refused this user may not use control_socket; nothing was ordered\n"
        );
        let told = lines(&log, &format!("\"uid\":{uid},"));
        assert!(told.len() == 1 && told[0].contains("\"WARN\""), "{told:?}");
    }
    // it is not even asked whether the node could
    assert!(requests.try_recv().is_err());
    for uid in [NODE, 0] {
        let (answer, ()) = tokio::join!(
            asked(&control, uid, request.as_bytes()),
            admit(&mut requests, LOADING)
        );
        assert!(answer.starts_with("refused LOADING "), "{answer}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_request_that_is_too_long_too_slow_or_another_one_orders_nothing() {
    let (control, mut requests) = control(NODE);
    let whole = Password::Option(HASH.into()).request();
    let long = |bytes| " ".repeat(bytes);
    for (request, why) in [
        (long(1025), "the request has more than 1024 bytes"),
        (long(4000), "the request has more than 1024 bytes"),
        (long(1024), "not a request of this build"),
        (String::new(), "not a request of this build"),
        (
            whole[..whole.len() - 1].into(),
            "not a request of this build",
        ),
        (whole.replace("ad\n", "\n"), "not a request of this build"),
        (whole.replace("ad\n", "AD\n"), "not a request of this build"),
        (format!("{whole}{whole}"), "not a request of this build"),
        (
            whole.replace("option", "none"),
            "not a request of this build",
        ),
        (
            whole.replace("option ", "option nopass "),
            "not a request of this build",
        ),
        (
            "recover-access file -\n".into(),
            "not a request of this build",
        ),
    ] {
        let answer = asked(&control, NODE, request.as_bytes()).await;
        assert_eq!(answer, format!("refused {why}; nothing was ordered\n"));
    }

    // the end never comes: that of a whole request is waited for, and too long is too long at once
    for (request, seconds, why) in [
        (whole, 2, "refused no whole request within 2 s"),
        (
            long(1025),
            0,
            "refused the request has more than 1024 bytes",
        ),
    ] {
        let (mut near, far) = tokio::io::duplex(4096);
        near.write_all(request.as_bytes()).await.unwrap();
        let began = tokio::time::Instant::now();
        let (uid, pid) = (NODE, None);
        control.converse(far, Caller { uid, pid }).await;
        assert_eq!(began.elapsed().as_secs(), seconds, "{why}");
        let mut answer = String::new();
        near.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with(why), "{answer}");
    }
    assert!(requests.try_recv().is_err());
}

/// what the node answers to the check and to the write, and what the caller and the log then say
#[tokio::test]
async fn the_answer_says_whether_the_write_was_ordered() {
    const DONE: &[u8] = OK;
    const CLOCK: &[u8] = b"-ERR local clock is behind applied log time\r\n";
    const FAR: &[u8] = b"-CLUSTERDOWN this node is 20200 slots behind the cluster\r\n";
    const LOST: &[u8] = b"-CLUSTERDOWN ValkeyRaft write result unavailable\r\n";
    assert_eq!((FAR, LOST), (&behind(20_200)[..], &REPLY_LOST[..]));
    // valkey repeats the rule that it refuses
    const RULES: &[u8] = b"-ERR Error in ACL SETUSER modifier '#ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad': Syntax error\r\n";
    let refusal = |reply: &[u8]| refused(&text(reply));
    let unknown = || "unknown\n".to_owned();
    type Write = Option<(Option<&'static [u8]>, Option<Slot>)>;
    let cases: [(&[u8], Write, String, bool); 14] = [
        (LOADING, None, refusal(LOADING), false),
        (FENCED, None, refusal(FENCED), false),
        (OK, Some((Some(DONE), Some(7))), "done 7\n".into(), true),
        (OK, Some((Some(LOADING), None)), refusal(LOADING), false),
        (OK, Some((Some(CLOCK), None)), refusal(CLOCK), false),
        (OK, Some((Some(LOG_FULL), None)), refusal(LOG_FULL), false),
        (OK, Some((Some(FAR), None)), refusal(FAR), false),
        (OK, Some((Some(LEAVING), None)), refusal(LEAVING), false),
        (OK, Some((Some(REMOVED), None)), refusal(REMOVED), false),
        (
            OK,
            Some((Some(RULES), Some(7))),
            "refused the backend took the write and refused its rules\n".into(),
            false,
        ),
        // the quorum went away behind the proposal
        (OK, Some((Some(FENCED), None)), unknown(), true),
        (OK, Some((Some(FENCED), Some(7))), unknown(), true),
        (OK, Some((Some(LOST), None)), unknown(), true),
        // the node ended
        (OK, Some((None, None)), unknown(), true),
    ];
    for (check, write, wanted, ordered) in cases {
        let (log, _capture) = capture_log();
        let (control, mut requests) = control(NODE);
        let request = Password::Option(HASH.into()).request();
        let slot = write.and_then(|(_, slot)| slot);
        let node = async {
            admit(&mut requests, check).await;
            let Some((answer, slot)) = write else {
                return;
            };
            let Some(Request::Submit {
                db: 0,
                mode: Mode::Quorum,
                kind: EntryKind::Cmd,
                commands,
                reply,
                applied,
                ..
            }) = requests.recv().await
            else {
                panic!("the write is not proposed");
            };
            let [command] = &commands[..] else {
                panic!("one command");
            };
            assert_eq!(command.argv().unwrap(), recovery(Some(HASH)));
            applied.send(slot).unwrap();
            if let Some(answer) = answer {
                reply.send(Bytes::from_static(answer)).unwrap();
            }
        };
        let (answer, ()) = tokio::join!(asked(&control, NODE, request.as_bytes()), node);
        assert_eq!(answer, wanted);
        assert!(requests.try_recv().is_err(), "one write at most");
        assert_eq!(control.status.access_recoveries.get(), u64::from(ordered));
        let told = lines(&log, "\"event\":\"access_recovered\"");
        assert_eq!(told.len(), usize::from(ordered), "{told:?}");
        for line in told {
            for part in [
                "\"WARN\"",
                "\"uid\":10001",
                "\"pid\":4711",
                "\"password\":\"option\"",
            ] {
                assert!(line.contains(part), "no {part}: {line}");
            }
            assert_eq!(line.contains("\"slot\":7"), slot.is_some(), "{line}");
        }
        assert!(!answer.contains(&HASH[..8]) && lines(&log, &HASH[..8]).is_empty());
    }
}

/// over the real socket, with the real caller: the second one waits until the first has its answer
#[tokio::test]
async fn two_callers_come_one_after_the_other() {
    let (log, _capture) = capture_log();
    let (dir, uid) = stand();
    let place = place(&dir.path().join("own/c"), "127.0.0.1:1", uid).unwrap();
    let listener = listen(&place).unwrap();
    let (control, mut requests) = control(uid);
    let served = tokio::spawn(control.serve(listener));
    let socket = place.socket.clone();
    let first = Password::File(HASH.into());
    let first = tokio::task::spawn_blocking(move || recover_within(&socket, &first, WAIT));
    admit(&mut requests, OK).await;
    let Some(Request::Submit { reply, applied, .. }) = requests.recv().await else {
        panic!("the write is not proposed");
    };
    // connected, with its request in the socket
    let mut second = UnixStream::connect(&place.socket).unwrap();
    second
        .write_all(Password::None.request().as_bytes())
        .unwrap();
    second.shutdown(Shutdown::Write).unwrap();
    assert!(
        timeout(Duration::from_millis(50), requests.recv())
            .await
            .is_err(),
        "two at once"
    );
    applied.send(Some(7)).unwrap();
    reply.send(Bytes::from_static(OK)).unwrap();
    assert_eq!(first.await.unwrap().unwrap(), "7");
    admit(&mut requests, FENCED).await;
    let answer = tokio::task::spawn_blocking(move || {
        let mut answer = String::new();
        second.read_to_string(&mut answer).map(|_| answer)
    });
    let answer = answer.await.unwrap().unwrap();
    assert_eq!(answer, refused("CLUSTERDOWN ValkeyRaft has no quorum"));
    let told = lines(&log, "\"event\":\"access_recovered\"");
    let pid = format!("\"pid\":{},", std::process::id());
    assert!(told.len() == 1 && told[0].contains(&pid), "{told:?}");
    served.abort();
}

#[test]
fn the_command_says_what_it_knows() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("s");
    let recover = || {
        format!(
            "{:#}",
            recover_within(&socket, &Password::None, WAIT).unwrap_err()
        )
    };
    assert!(recover().starts_with("nothing was ordered: no way to control_socket"));
    let node = DeadListener::bind(&socket).unwrap();
    for (answer, said) in [
        (
            "refused LOADING x; nothing was ordered\n",
            "the node refused: LOADING x; nothing was ordered",
        ),
        ("refused \x1b[2J\n", "the node refused: ?[2J"),
        ("unknown\n", "the result is unknown"),
        ("", "the result is unknown"),
        ("done 7", "the result is unknown"),
    ] {
        let heard = std::thread::scope(|threads| {
            let heard = threads.spawn(recover);
            let (mut caller, _) = node.accept().unwrap();
            // up to the end of the line and not of the stream. that the command ends its side too shows in the test
            // above, where the node asks for it
            let mut request = [0; 22];
            caller.read_exact(&mut request).unwrap();
            assert_eq!(&request, b"recover-access none -\n");
            let told = caller.write_all(answer.as_bytes());
            told.unwrap_or_else(|error| panic!("the command did not wait for {answer:?}: {error}"));
            drop(caller);
            heard.join().unwrap()
        });
        assert!(heard.starts_with(said), "{answer:?}: {heard}");
        assert_eq!(
            heard.contains("run the same command again"),
            said.ends_with("unknown")
        );
    }
}

#[test]
fn a_node_file_without_a_password_needs_an_option() {
    let dir = tempfile::tempdir().unwrap();
    let (own, other) = (dir.path().join("own"), dir.path().join("other"));
    fs::write(&own, "fixture-own\n").unwrap();
    fs::write(&other, "fixture-other\n").unwrap();
    let config = |password: &str| {
        let members = "[[members]]\nid = 0\naddr = \"a:4\"\n\
                     [[members]]\nid = 1\naddr = \"a:1\"\n[[members]]\nid = 2\naddr = \"a:2\"\n";
        Config::parse(&format!(
            "node_id = 0\ncluster_name = \"c\"\nclient_addr = \"a:3\"\npeer_addr = \"a:4\"\n\
             backend_addr = \"a:5\"\nwal_dir = \"w\"\n{password}\n{members}"
        ))
        .unwrap()
    };
    let hash = |password: &[u8]| valkeyraft_cmd::acl::password_hash(password);
    let open = config("");
    let closed = config(&format!("password_file = {:?}", own.display().to_string()));
    let choose = Password::choose;

    let refusal = choose(&open, None, false).err().expect("an open default");
    let refusal = refusal.to_string();
    assert!(refusal.contains("--password-file") && refusal.contains("--nopass"));
    assert!(choose(&closed, None, false).unwrap() == Password::File(hash(b"fixture-own")));
    for config in [&open, &closed] {
        let option = choose(config, Some(&other), false).unwrap();
        assert!(option == Password::Option(hash(b"fixture-other")));
        assert!(choose(config, None, true).unwrap() == Password::None);
        // a bad file is no reason to take the other password
        fs::write(dir.path().join("empty"), "\n").unwrap();
        for bad in ["empty", "absent"] {
            assert!(choose(config, Some(&dir.path().join(bad)), false).is_err());
        }
    }
}

fn mkdir(path: &Path, mode: u32) {
    fs::create_dir(path).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
}

/// the directory `own` for the control socket and `shared` for the one of the backend; the uid of both
fn stand() -> (tempfile::TempDir, u32) {
    let dir = tempfile::tempdir().unwrap();
    for name in ["own", "shared", "shared/below"] {
        mkdir(&dir.path().join(name), 0o700);
    }
    (dir, rustix::process::geteuid().as_raw())
}

/// what stands in the directory: names, kinds and modes
fn listing(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let file = path.symlink_metadata().unwrap();
        found.push(format!("{} {:o}", path.display(), file.mode()));
        if file.is_dir() {
            found.extend(listing(&path));
        }
    }
    found.sort();
    found
}

#[test]
fn the_socket_stands_in_a_private_directory_that_the_backend_does_not_share() {
    let (dir, uid) = stand();
    let at = |name: &str| dir.path().join(name);
    mkdir(&at("open"), 0o750);
    mkdir(&at("shared-control"), 0o700);
    // as a directory below one whose group its files take
    mkdir(&at("setgid"), 0o2700);
    let links = [
        ("to-shared", "shared"),
        ("to-below", "shared/below"),
        ("to-own", "own"),
        ("to-nothing", "later"),
    ];
    for (link, target) in links {
        std::os::unix::fs::symlink(at(target), at(link)).unwrap();
    }
    fs::write(at("own/file"), "x").unwrap();
    std::os::unix::fs::symlink(at("own/nothing"), at("own/link")).unwrap();
    let before = listing(dir.path());
    let backend = |name: &str| format!("{UNIX_PREFIX}{}", at(name).display());
    let shared = backend("shared/v.sock");

    for good in [
        "own/c",
        "shared-control/c",
        "to-own/c",
        "setgid/c",
        "new/c",
        "to-own/new/c",
    ] {
        let found = place(&at(good), &shared, uid).unwrap_or_else(|e| panic!("{good}: {e:#}"));
        assert_eq!(found.missing, good.contains("new"), "{good}");
        assert!(!found.socket.to_str().unwrap().contains("to-own"), "{good}");
    }
    // a backend with a port has no directory
    assert!(place(&at("shared/c"), "127.0.0.1:6379", uid).is_ok());

    let sharing = "control_socket must not stand in the directory of the backend socket";
    let private = "the directory of control_socket must belong to the user of the node";
    let file = "control_socket names a file that is no socket";
    for (name, addr, why) in [
        ("shared/c", &shared, sharing),
        ("shared/below/c", &shared, sharing),
        ("shared/new/c", &shared, sharing),
        ("to-shared/c", &shared, sharing),
        ("to-below/c", &shared, sharing),
        ("own/../shared/c", &shared, sharing),
        ("shared/c", &backend("to-shared/v.sock"), sharing),
        // the start would make the directory that valkey then takes too
        ("new/c", &backend("new/v.sock"), sharing),
        ("open/c", &shared, private),
        ("own/file/c", &shared, "the directory of control_socket"),
        (
            "new/two/c",
            &shared,
            "the directory of control_socket does not exist",
        ),
        ("to-nothing/c", &shared, "the directory of control_socket"),
        (
            "own/c",
            &backend("to-nothing/v.sock"),
            "the socket of backend_addr",
        ),
        ("own/file", &shared, file),
        ("own/link", &shared, file),
    ] {
        let error = place(&at(name), addr, uid).expect_err(name);
        assert!(format!("{error:#}").starts_with(why), "{name}: {error:#}");
    }
    let error = place(&at("own/c"), &shared, uid + 1).expect_err("another owner");
    assert!(error.to_string().starts_with(private), "{error:#}");
    let long = format!("own/{}", "s".repeat(SOCKET_PATH));
    assert!(place(&at(&long), &shared, uid).is_err());
    assert_eq!(listing(dir.path()), before, "a check changes nothing");
}

#[tokio::test]
async fn a_start_makes_one_directory_and_replaces_a_dead_socket_only() {
    let (dir, uid) = stand();
    let at = |name: &str| dir.path().join(name);
    let at_start = |name: &str| place(&at(name), "127.0.0.1:1", uid).and_then(start_at_once);
    let mode = |name: &str| at(name).symlink_metadata().unwrap().mode() & 0o7777;

    let living = at_start("new/c").unwrap();
    assert_eq!((mode("new") & 0o777, mode("new/c")), (0o700, 0o600));
    assert_eq!(mode("new/c.lock"), 0o600);
    for flags in [
        rustix::io::fcntl_getfd(&living.listener).unwrap(),
        rustix::io::fcntl_getfd(&living._lock).unwrap(),
    ] {
        assert!(flags.contains(rustix::io::FdFlags::CLOEXEC));
    }
    let inode = |name: &str| at(name).symlink_metadata().unwrap().ino();
    let held = inode("new/c");
    let error = at_start("new/c").expect_err("two nodes").to_string();
    assert!(error.starts_with("another node holds control_socket /") && error.ends_with("/new/c"));
    assert_eq!(inode("new/c"), held);
    drop(living);
    assert!(at("new/c").exists(), "as after a kill");
    // a process that another test starts holds the lock too, from its fork to its exec
    let began = Instant::now();
    let _living = loop {
        match at_start("new/c") {
            Ok(listener) => break listener,
            Err(error) => assert!(began.elapsed() < WAIT, "{error:#}"),
        }
    };
    UnixStream::connect(at("new/c")).unwrap();

    // what changed after the check is seen at the start
    let looked = place(&at("own/c"), "127.0.0.1:1", uid).unwrap();
    fs::write(at("own/c"), "x").unwrap();
    assert!(listen(&looked).is_err());
    assert_eq!(fs::read(at("own/c")).unwrap(), b"x");
    fs::remove_file(at("own/c")).unwrap();
    fs::set_permissions(at("own"), fs::Permissions::from_mode(0o755)).unwrap();
    assert!(listen(&looked).is_err());
    assert_eq!(mode("own"), 0o755);
}

/// a start on a thread of its own: one that waits for the owner does not come back
fn start_at_once(place: Place) -> Result<Socket> {
    let (done, ended) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let _runtime = runtime.enter();
        done.send(listen(&place))
    });
    ended
        .recv_timeout(WAIT)
        .expect("the start waits for the owner")
}

/// connects until the queue of the listener is full, which looks like a dead one on macos
fn fill(socket: &Path) -> Vec<rustix::fd::OwnedFd> {
    let address = SocketAddrUnix::new(socket).unwrap();
    let mut callers = Vec::new();
    loop {
        let caller = rustix::net::socket(AddressFamily::UNIX, SocketType::STREAM, None).unwrap();
        rustix::io::ioctl_fionbio(&caller, true).unwrap();
        match rustix::net::connect(&caller, &address) {
            Ok(()) => callers.push(caller),
            Err(Errno::CONNREFUSED | Errno::AGAIN) => return callers,
            Err(error) => panic!("{error}"),
        }
        assert!(callers.len() < 100, "no end of the queue");
    }
}

#[tokio::test]
async fn an_owner_with_a_full_queue_keeps_its_name() {
    let (dir, uid) = stand();
    let place = |name: &str| place(&dir.path().join(name), "127.0.0.1:1", uid).unwrap();
    let owner = listen(&place("own/a")).unwrap();
    // another name in the same directory is free
    let other = start_at_once(place("own/b")).unwrap();
    rustix::net::listen(&owner.listener, 1).unwrap();
    let callers = fill(&place("own/a").socket);
    assert!(!callers.is_empty());
    let before = listing(dir.path());
    for name in ["own/a", "own/b"] {
        let place = place(name);
        let named = format!(
            "another node holds control_socket {}",
            place.socket.display()
        );
        let error = start_at_once(place).expect_err(name);
        assert_eq!(error.to_string(), named);
    }
    assert_eq!(listing(dir.path()), before);
    // both still stand behind their names
    drop(callers);
    while timeout(Duration::from_millis(50), owner.listener.accept())
        .await
        .is_ok()
    {}
    for (name, socket) in [("own/a", &owner), ("own/b", &other)] {
        let _caller = UnixStream::connect(place(name).socket).unwrap();
        timeout(WAIT, socket.listener.accept())
            .await
            .expect(name)
            .unwrap();
    }
}

/// the test runs itself in another process, which is the first owner
#[tokio::test]
async fn a_start_works_as_soon_as_the_owner_was_killed() {
    const OWNED: &str = "VR_TEST_CONTROL_SOCKET";
    const HOLDS: &str = "the socket is open";
    let uid = rustix::process::geteuid().as_raw();
    if let Some(socket) = std::env::var_os(OWNED) {
        let _owner = listen(&place(Path::new(&socket), "127.0.0.1:1", uid).unwrap()).unwrap();
        println!("{HOLDS}");
        std::thread::sleep(WAIT);
        return;
    }
    let (dir, _) = stand();
    let socket = dir.path().join("own/c");
    let place = || place(&socket, "127.0.0.1:1", uid).unwrap();
    let mut owner = Process::new(std::env::current_exe().unwrap())
        .args(["--exact", "--nocapture"])
        .arg("control::tests::a_start_works_as_soon_as_the_owner_was_killed")
        .env(OWNED, &socket)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut said = BufReader::new(owner.stdout.take().unwrap()).lines();
    let holds = said.any(|line| line.unwrap().contains(HOLDS));
    let refused = start_at_once(place());
    // SIGKILL
    owner.kill().unwrap();
    owner.wait().unwrap();
    assert!(holds, "the owner did not start");
    let refused = refused.expect_err("two owners").to_string();
    assert!(refused.starts_with("another node holds"), "{refused}");
    assert!(socket.exists(), "a killed owner leaves its socket");
    let next = start_at_once(place()).unwrap();
    let _caller = UnixStream::connect(&socket).unwrap();
    timeout(WAIT, next.listener.accept())
        .await
        .unwrap()
        .unwrap();
}

/// check-config refuses it, and so does a start that has looked before it came there
#[tokio::test]
async fn only_a_plain_file_is_the_lock() {
    let (dir, uid) = stand();
    let at = |name: &str| dir.path().join(name);
    let look = || place(&at("own/c"), "127.0.0.1:1", uid);
    let lock = at("own/c.lock");
    fs::write(at("own/file"), "x").unwrap();
    let link = |target: &str| std::os::unix::fs::symlink(at(target), &lock).unwrap();
    let kinds: [&dyn Fn(); 4] = [
        &|| link("own/file"),
        &|| link("own/nothing"),
        &|| mkdir(&lock, 0o700),
        &|| drop(DeadListener::bind(&lock).unwrap()),
    ];
    for make in kinds {
        let looked = look().unwrap();
        make();
        let before = listing(dir.path());
        assert_eq!(look().unwrap_err().to_string(), NO_LOCK);
        assert!(listen(&looked).is_err(), "{before:?}");
        assert_eq!(listing(dir.path()), before);
        if fs::remove_file(&lock).is_err() {
            fs::remove_dir(&lock).unwrap();
        }
    }
}
