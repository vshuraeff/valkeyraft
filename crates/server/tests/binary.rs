//! the command line, the exit codes and the log of the node binary

use std::fs::{self, File, Permissions};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};

use rustix::fs::{FlockOperation, flock};
use rustix::process::{Pid, Signal, kill_process};
use valkeyraft_server::config::{MEMBER_SETTINGS, Rule, SETTINGS, Setting};

const BIN: &str = env!("CARGO_BIN_EXE_valkeyraft");

/// for what comes at once unless something hangs. it is no promise about time: a busy host can hold a test up for
/// seconds, so where a node must not wait for a limit of its own, the test gives it a limit far beyond this
const WAIT: Duration = Duration::from_secs(50);
/// the longest time of a stop: one that waits for it does not end within WAIT
const LONG_STOP: &str = "drain_timeout_ms = 600000";

/// `stop` tells how long its node took to end, which has to be less than this. a busy host can hold a try up, and not
/// each one: a node that waits for something takes that long every time
fn ends_within(limit: Duration, mut stop: impl FnMut() -> Duration) {
    let began = Instant::now();
    loop {
        let took = stop();
        if took < limit {
            return;
        }
        assert!(began.elapsed() < WAIT, "each end takes too long: {took:?}");
    }
}
const AT_ONCE: Duration = Duration::from_secs(1);

/// a node file in `dir` with these lines more
fn node_file(dir: &Path, client_addr: &str, extra: &str) -> PathBuf {
    let path = dir.join("node.toml");
    let text = format!(
        "node_id = 0\nclient_addr = \"{client_addr}\"\npeer_addr = \"127.0.0.1:7100\"\n\
         backend_addr = \"127.0.0.1:6380\"\nwal_dir = {:?}\n{extra}\ncluster_name = \"test\"\n\
         [[members]]\nid = 1\naddr = \"127.0.0.1:7101\"\nrole = \"member\"\n\
         [[members]]\nid = 2\naddr = \"127.0.0.1:7102\"\n\
         [[members]]\nid = 0\naddr = \"127.0.0.1:7100\"\n",
        dir.join("wal")
    );
    fs::write(&path, text).unwrap();
    path
}

/// change the first member for id, addr and role
fn set(file: &Path, name: &str, value: &str) {
    let text = fs::read_to_string(file).unwrap();
    let old = text
        .lines()
        .find(|line| line.starts_with(&format!("{name} = ")));
    let new = format!("{name} = {value}");
    let text = match old {
        Some(old) => text.replacen(old, &new, 1),
        None => format!("{new}\n{text}"),
    };
    fs::write(file, text).unwrap();
}

/// in the directory of the file, for a path that is not absolute
fn start(file: &Path) -> Command {
    let mut command = Command::new(BIN);
    command
        .arg("--config")
        .arg(file)
        .current_dir(file.parent().unwrap());
    command
}

/// an address for a listener of the node. its port is below those that the system hands out by itself, so no
/// other test gets it before the node does
fn free_addr() -> String {
    loop {
        let addr = free_port().local_addr().unwrap();
        // a process that another test starts just then has a copy of the listener until its exec
        if TcpStream::connect(addr).is_err() {
            return addr.to_string();
        }
    }
}

/// the same, held
fn free_port() -> TcpListener {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    // clear of the lanes of the scenarios too, from 17000 on
    let first = 20_000 + (std::process::id() % 100) as u16 * 100;
    loop {
        let port = first + NEXT.fetch_add(1, Ordering::Relaxed) % 100;
        if let Ok(listener) = TcpListener::bind(("127.0.0.1", port)) {
            return listener;
        }
    }
}

fn check_config(file: &Path) -> Output {
    let mut command = Command::new(BIN);
    command.args(["check-config", "--config"]).arg(file);
    command.output().unwrap()
}

fn stderr(output: &Output) -> &str {
    std::str::from_utf8(&output.stderr).unwrap()
}

#[test]
fn the_version_names_the_build_and_the_protocol() {
    let output = Command::new(BIN).arg("--version").output().unwrap();
    assert_eq!(output.status.code(), Some(0));
    // a test of version() compares it with the constants
    let version = format!("valkeyraft {}\n", valkeyraft_server::version());
    assert_eq!(String::from_utf8(output.stdout).unwrap(), version);
}

#[test]
fn peer_tls_protects_a_public_peer_address_and_checks_the_files_before_start() {
    let dir = tempfile::tempdir().unwrap();
    let keys = dir.path().join("keys");
    let made = Command::new("bash")
        .args(["../../deploy/make-certs.sh", "test", "2"])
        .arg(&keys)
        .output()
        .unwrap();
    assert!(made.status.success(), "{}", stderr(&made));
    for name in ["ca.key", "node-0.key", "node-1.key"] {
        assert_eq!(
            fs::metadata(keys.join(name)).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let file = node_file(dir.path(), "127.0.0.1:7000", "");
    set(&file, "peer_addr", "\"0.0.0.0:7100\"");
    let choose = |cert, key| {
        set(
            &file,
            "peer_tls",
            &format!(
                "{{ cert = {:?}, key = {:?}, ca = {:?} }}",
                keys.join(cert),
                keys.join(key),
                keys.join("ca.pem")
            ),
        );
    };
    let reject = |rule: &str| {
        let check = |result: Output| {
            let why = stderr(&result);
            assert_eq!(result.status.code(), Some(2));
            assert!(why.contains(rule) && why.contains("node-0."), "{rule}");
            assert!(!why.contains("PRIVATE KEY") && !why.contains("fixture-data"));
        };
        check(check_config(&file));
        check(start(&file).output().unwrap());
        assert!(!dir.path().join("wal").exists());
    };
    choose("node-1.pem", "node-1.key");
    reject("serverAuth");
    choose("node-0.pem", "node-1.key");
    reject("matching");
    choose("node-0.pem", "node-0.key");
    let good = check_config(&file);
    assert!(good.status.success(), "{}", stderr(&good));
    let ca = keys.join("ca.pem");
    let saved = fs::read(&ca).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(&ca)
        .unwrap()
        .write_all(b"-----BEGIN CERTIFICATE-----\n")
        .unwrap();
    let error = check_config(&file);
    assert_eq!(error.status.code(), Some(2));
    assert!(stderr(&error).contains("ca.pem"));
    fs::write(ca, saved).unwrap();
    fs::write(keys.join("node-0.key"), "fixture-data").unwrap();
    reject("peer_tls.key");
}

#[test]
fn only_the_named_part_can_start_without_protection() {
    let dir = tempfile::tempdir().unwrap();
    for (key, value, part) in [
        ("peer_addr", r#""0.0.0.0:7100""#, "peers"),
        ("addr", r#""localhost:7101""#, "peers"),
        ("peer_addrs", r#"{1 = "host:7101"}"#, "peers"),
        ("client_addr", r#""[::]:7000""#, "clients"),
        ("client_addr", r#""localhost:7000""#, "clients"),
    ] {
        let file = node_file(dir.path(), "[::1]:7000", "allow_insecure = [\"backend\"]");
        set(&file, key, value);
        for output in [check_config(&file), start(&file).output().unwrap()] {
            let why = stderr(&output);
            assert_eq!(output.status.code(), Some(2), "{why}");
            assert!(
                why.contains(part) && why.contains("allow_insecure"),
                "{why}"
            );
            if part == "peers" {
                assert!(why.contains("all nodes must be stopped together"), "{why}");
            }
        }
        set(&file, "allow_insecure", &format!("[{part:?}]"));
        let allowed = check_config(&file);
        assert!(allowed.status.success(), "{}", stderr(&allowed));
        assert_eq!(stderr(&allowed).matches("allow_insecure").count(), 1);
    }
    let password = dir.path().join("password");
    fs::write(&password, "fixture-pw").unwrap();
    let file = node_file(
        dir.path(),
        "0.0.0.0:7000",
        &format!("password_file = {password:?}"),
    );
    set(&file, "peer_addr", r#""[::1]:7100""#);
    set(&file, "addr", r#""host:7101""#);
    set(&file, "peer_addrs", r#"{1 = "127.1.2.3:7101"}"#);
    let allowed = check_config(&file);
    assert!(allowed.status.success(), "{}", stderr(&allowed));
    assert!(stderr(&allowed).contains("clear text"));
}

#[test]
fn check_config_runs_the_checks_of_a_start_and_leaves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let password = dir.path().join("password");
    fs::write(&password, "fixture-pw\n").unwrap();
    let with_password = format!("password_file = {password:?}");
    let checked = |mode, extra: &str| {
        fs::set_permissions(&password, Permissions::from_mode(mode)).unwrap();
        check_config(&node_file(dir.path(), "127.0.0.1:7000", extra))
    };

    let good = checked(0o600, &with_password);
    assert_eq!((good.status.code(), stderr(&good)), (Some(0), ""));
    let readable = checked(0o644, &with_password);
    assert_eq!(readable.status.code(), Some(0));
    assert!(
        stderr(&readable)
            .starts_with("warning: every user of this host can read the file of password_file")
    );

    for (extra, named) in [
        ("max_client = 5", "line 6: unknown field `max_client`"),
        ("lease_ms = 100", "suspect_ms <= lease_ms does not hold"),
        (
            "password_file = \"/nonexistent/pw\"",
            "read the file of password_file",
        ),
    ] {
        let file = node_file(dir.path(), "127.0.0.1:7000", extra);
        for output in [check_config(&file), start(&file).output().unwrap()] {
            assert_eq!(output.status.code(), Some(2), "{extra}");
            assert!(stderr(&output).contains(named), "{}", stderr(&output));
        }
    }
    let missing = check_config(&dir.path().join("missing.toml"));
    assert_eq!(missing.status.code(), Some(2));
    assert_eq!(Command::new(BIN).output().unwrap().status.code(), Some(2));
    assert!(!dir.path().join("wal").exists());
}

/// each place that a start refuses for its control socket is refused by check-config too, in the same words
#[test]
fn check_config_and_the_start_have_the_same_rules_for_the_control_socket() {
    let dir = tempfile::tempdir().unwrap();
    // without the links of the platform, for the comparison with what stands in the file
    let root = dir.path().canonicalize().unwrap();
    for (name, mode) in [("own", 0o700), ("open", 0o755), ("shared", 0o700)] {
        fs::create_dir(root.join(name)).unwrap();
        fs::set_permissions(root.join(name), Permissions::from_mode(mode)).unwrap();
    }
    std::os::unix::fs::symlink(root.join("shared"), root.join("link")).unwrap();
    let node = |control: &str| {
        let extra = format!("control_socket = {:?}", root.join(control));
        let file = node_file(&root, "127.0.0.1:7000", &extra);
        let backend = format!("unix:{}", root.join("shared/v.sock").display());
        set(&file, "backend_addr", &format!("{backend:?}"));
        file
    };
    let shared = "control_socket must not stand in the directory of the backend socket";
    for (control, named) in [
        ("shared/c", shared),
        ("shared/below/c", shared),
        ("link/c", shared),
        ("open/c", "have the mode 0700"),
        ("new/two/c", "creates one level only"),
    ] {
        let file = node(control);
        for output in [check_config(&file), start(&file).output().unwrap()] {
            assert_eq!(output.status.code(), Some(2), "{control}");
            assert!(stderr(&output).contains(named), "{}", stderr(&output));
        }
    }
    for control in ["own/c", "new/c"] {
        let good = check_config(&node(control));
        assert_eq!((good.status.code(), stderr(&good)), (Some(0), ""));
    }
    assert!(!root.join("new").exists() && !root.join("own/c").exists());
}

/// what stops the command before it asks a node, and a node that is not there
#[test]
fn recover_access_ends_with_2_for_a_wrong_call_and_with_1_without_a_node() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("password"), "fixture-pw\n").unwrap();
    let password = dir.path().join("password").display().to_string();
    let control = format!("control_socket = {:?}", dir.path().join("c"));
    let closed = format!("{control}\npassword_file = {password:?}");
    let both = ["--nopass", "--password-file", &password];
    for (extra, options, code, named) in [
        ("", &["--nopass"][..], 2, "control_socket is not set"),
        (&control, &[], 2, "--password-file, or say --nopass"),
        (&control, &both, 2, "cannot be used with"),
        (
            &control,
            &["--password-file", "absent"],
            2,
            "read the file of --password-file",
        ),
        (&control, &["--nopass"], 1, "nothing was ordered"),
        (
            &control,
            &["--password-file", &password],
            1,
            "nothing was ordered",
        ),
        (&closed, &[], 1, "nothing was ordered"),
    ] {
        let mut command = Command::new(BIN);
        command.args(["recover-access", "--config"]);
        command.arg(node_file(dir.path(), "127.0.0.1:7000", extra));
        let output = command.args(options).output().unwrap();
        let shown = stderr(&output);
        assert_eq!(output.status.code(), Some(code), "{options:?}: {shown}");
        assert!(shown.contains(named), "{options:?}: {shown}");
        assert!(output.stdout.is_empty() && !shown.contains("fixture-pw"));
    }
}

#[test]
fn a_node_with_too_few_open_files_does_not_start() {
    let dir = tempfile::tempdir().unwrap();
    let checked = |limits: &str, extra| {
        let file = node_file(dir.path(), "127.0.0.1:7000", extra);
        let script = format!("{limits} && exec \"$0\" check-config --config \"$1\"");
        let mut shell = Command::new("sh");
        shell.args(["-c", &script, BIN]).arg(file).output().unwrap()
    };
    let few = checked("ulimit -n 600", "");
    assert_eq!(few.status.code(), Some(2));
    let text = stderr(&few);
    // 1024, 16 and 463 are 1503: over the limit, and with 100 clients not
    let named = "the node needs max_clients + 2 * read_pool + 463 open files";
    assert!(text.contains(named), "{text}");
    // the admin listener has its own on top, and only when there is one
    let admin = checked("ulimit -n 600", "admin_addr = \"127.0.0.1:7200\"");
    let named = "the node needs max_clients + 2 * read_pool + 720 open files";
    assert!(stderr(&admin).contains(named), "{}", stderr(&admin));
    // the limit is the reason, and a soft one below it is raised
    for (limits, extra) in [
        ("ulimit -n 600", "max_clients = 100"),
        ("ulimit -Sn 100 && ulimit -Hn 1600", ""),
    ] {
        let enough = checked(limits, extra);
        assert_eq!(enough.status.code(), Some(0), "{}", stderr(&enough));
    }
}

/// a start that fails at the client port, which the test holds
#[test]
fn a_log_file_has_no_colours_and_each_line_of_json_is_an_object() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    for format in ["text", "json"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("log");
        let file = node_file(dir.path(), &addr, &format!("log_format = {format:?}"));
        let status = start(&file)
            .env("RUST_LOG", "debug,refused=marker")
            .stderr(File::create(&path).unwrap())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(1));
        let log = fs::read_to_string(&path).unwrap();
        assert!(!log.contains('\u{1b}'), "{log}");
        let events = match format {
            "json" => {
                for line in log.lines() {
                    assert!(line.starts_with('{') && line.ends_with('}'), "{line}");
                }
                ["\"event\":\"start\"", "\"event\":\"fatal\""]
            }
            _ => ["event=\"start\"", "event=\"fatal\""],
        };
        for event in events {
            assert!(log.contains(event), "no {event}: {log}");
        }
        assert!(log.contains("RUST_LOG has parts that"), "{log}");
        assert!(!log.contains("marker"), "{log}");
        // the start line shows the address, which was good, and the failed bind does not
        assert!(log.contains("bind client_addr"), "{log}");
        assert_eq!(log.matches(&addr).count(), 1, "{log}");
    }
}

#[test]
fn wal_identity_precedes_listeners_and_backend() {
    let dir = tempfile::tempdir().unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let file = node_file(dir.path(), &taken.local_addr().unwrap().to_string(), "");
    let backend = TcpListener::bind("127.0.0.1:0").unwrap();
    backend.set_nonblocking(true).unwrap();
    set(
        &file,
        "backend_addr",
        &format!("{:?}", backend.local_addr().unwrap().to_string()),
    );
    // the original start makes an identified wal, then finds the occupied client port
    assert!(stderr(&start(&file).output().unwrap()).contains("bind client_addr"));
    set(&file, "cluster_name", "\"other\"");
    let failed = start(&file).output().unwrap();
    let log = stderr(&failed);
    assert_eq!(failed.status.code(), Some(1));
    assert!(
        log.contains("WAL Identity") && log.contains("other") && log.contains("test"),
        "{log}"
    );
    assert!(!log.contains("bind client_addr"), "{log}");
    assert_eq!(
        backend.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

/// puts the record at the end of the log of a node that does not run
fn append(dir: &Path, record: &valkeyraft_core::WalRecord) {
    use valkeyraft_server::{config::Fsync, wal::Wal};
    let mut wal = Wal::open(&dir.join("wal"), Fsync::Always, |_| Ok(())).unwrap();
    wal.append_group(&[framed(record)]).unwrap();
    drop(wal);
    // a process that another test starts just then holds the lock too, until its exec
    let lock = File::open(dir.join("wal/log/lock")).unwrap();
    let began = Instant::now();
    while let Err(error) = flock(&lock, FlockOperation::NonBlockingLockExclusive) {
        assert!(began.elapsed() < WAIT, "{error}");
        std::thread::sleep(Duration::from_millis(1));
    }
    // by name: such a process can have a copy of this descriptor as well
    flock(&lock, FlockOperation::Unlock).unwrap();
}

/// variant zero of the envelope is Record::Core
fn framed(record: &valkeyraft_core::WalRecord) -> Vec<u8> {
    [vec![0], postcard::to_allocvec(record).unwrap()].concat()
}

fn wal_info(wal_dir: &Path) -> (i32, String) {
    let output = Command::new(BIN).arg("wal-info").arg(wal_dir).output();
    let output = output.unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    (output.status.code().unwrap(), text)
}

/// a file that cannot be checked gives 1, and the command leaves it and makes nothing beside it
#[test]
fn backup_verify_gives_1_for_what_is_no_whole_file() {
    let dir = tempfile::tempdir().unwrap();
    let cut = dir.path().join("cut.vrbackup");
    fs::write(&cut, "VRBASE1\0").unwrap();
    for path in [cut.clone(), dir.path().join("none"), dir.path().to_owned()] {
        let output = Command::new(BIN).arg("backup-verify").arg(&path).output();
        let output = output.unwrap();
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        let said = String::from_utf8_lossy(&output.stdout);
        assert!(said.starts_with(&format!("{}: ", path.display())), "{said}");
    }
    assert_eq!(fs::read(&cut).unwrap(), b"VRBASE1\0");
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

/// a second segment names an accept of slot 0 at round 0. the first one has it, has nothing, or has a round 0
/// of another node than the owner
#[test]
fn wal_info_gives_1_for_a_log_with_a_lost_or_a_wrong_vote() {
    use valkeyraft_core::{Ballot, WalRecord};
    use valkeyraft_server::{config::Fsync, wal::Wal};
    let name = WalRecord::Named {
        slot: 0,
        ballot: Ballot::implicit(0),
        own: true,
    };
    for (source, names, code, said) in [
        (Some(0), true, 0, "can_open: yes"),
        (
            None,
            true,
            1,
            "can_open: no, segment 0000000000000001, record 5 at byte B: the group names an accept of slot 0 \
             with ballot 0.0, and no segment before it holds that",
        ),
        (
            Some(1),
            false,
            1,
            "can_open: no, segment 0000000000000000, record 6 at byte B: a vote from slot 0 on has ballot 0.1, \
             and node 1 is not the owner",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        first_log(dir.path(), "");
        let wal_dir = dir.path().join("wal");
        let log = |dir: &Path, seq| dir.join(format!("log/{seq:016x}.seg"));
        // each part is written in a directory of its own: a child that another test starts can hold the lock
        // of a closed log for an instant
        let first = tempfile::tempdir().unwrap();
        for made in ["log", "bases"] {
            fs::create_dir(first.path().join(made)).unwrap();
        }
        fs::copy(log(&wal_dir, 0), log(first.path(), 0)).unwrap();
        let mut group = Vec::new();
        let wal = Wal::open(first.path(), Fsync::Always, |frame| {
            group.push(frame.to_vec());
            Ok(())
        });
        let mut wal = wal.unwrap();
        if let Some(node) = source {
            let vote = WalRecord::Accept {
                ballot: Ballot::implicit(node),
                owner: 0,
                from: 0,
                to: 1,
                values: vec![],
            };
            wal.append_group(&[framed(&vote)]).unwrap();
            fs::copy(log(first.path(), 0), log(&wal_dir, 0)).unwrap();
        }
        if names {
            // Format, Identity, Segment, Configs and SegmentEnd. the last one counts one open slot now
            let [_, _, segment, _, end] = &mut group[..] else {
                panic!("{} records", group.len());
            };
            assert_eq!(&end[..], [10, 1, 0]);
            // seq, incarnation, last_issued and votes, then the head
            type Start = (u8, u64, u64, u64, u64);
            let (start, head) = postcard::take_from_bytes::<Start>(segment).unwrap();
            assert_eq!((start.0, start.1, start.4), (7, 0, 0));
            let start = (7_u8, 1_u64, start.2, start.3, u64::from(source.is_some()));
            *segment = [postcard::to_allocvec(&start).unwrap(), head.to_vec()].concat();
            end[2] = 1;
            let mut open = vec![9, 1];
            open.extend(postcard::to_allocvec(&name).unwrap());
            group.insert(4, open);
            let next = tempfile::tempdir().unwrap();
            let mut wal = Wal::open(next.path(), Fsync::Always, |_| Ok(())).unwrap();
            wal.append_group(&group).unwrap();
            fs::copy(log(next.path(), 0), log(&wal_dir, 1)).unwrap();
        }
        let (got, text) = wal_info(&wal_dir);
        assert_eq!(got, code, "{text}");
        let told = text.lines().find(|line| line.starts_with("can_open: "));
        let told = told.unwrap();
        // the place without its byte
        let told = match told.split_once(" at byte ") {
            Some((head, rest)) => {
                let digits = rest.trim_start_matches(|c: char| c.is_ascii_digit());
                format!("{head} at byte B{digits}")
            }
            None => told.to_owned(),
        };
        assert_eq!(told, said);
    }
}

/// a node file of node 0 with these lines more, then the entries of `members`
fn members_file(dir: &Path, client_addr: &str, extra: &str, members: &str) -> PathBuf {
    let path = node_file(dir, client_addr, "");
    let text = fs::read_to_string(&path).unwrap();
    let head = text.split_once("[[members]]").unwrap().0;
    fs::write(&path, format!("{head}{extra}\n{members}")).unwrap();
    path
}

/// the entries of nodes 0 to `nodes` - 1 with this address for each
fn members(nodes: u16, addr: &str) -> String {
    let entry = |id| format!("[[members]]\nid = {id}\naddr = {addr:?}\n");
    (0..nodes).map(entry).collect()
}

/// the same ids in a different order and at other addresses must open the same wal
#[test]
fn only_a_different_membership_changes_the_genesis_digest() {
    let dir = tempfile::tempdir().unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let started = |file: PathBuf| start(&file).output().unwrap();
    // each start ends at the client port, which the test holds, after it has opened the wal
    let today = started(node_file(dir.path(), &addr, ""));
    assert!(stderr(&today).contains("bind client_addr"));
    let same = members_file(dir.path(), &addr, "", &members(3, "127.0.0.1:7101"));
    let same = started(same);
    assert!(
        stderr(&same).contains("bind client_addr"),
        "{}",
        stderr(&same)
    );
    let more = members_file(dir.path(), &addr, "", &members(5, "127.0.0.1:7101"));
    let more = started(more);
    let log = stderr(&more);
    assert!(
        log.contains("WAL Identity")
            && log.contains("node 3 is only in the node file, node 4 is only in the node file")
            && !log.contains("bind client_addr"),
        "{log}"
    );
}

/// check-config knows no log, so it warns, and the start judges it. with a third member the same directory starts
#[test]
fn a_new_cluster_of_two_does_not_start() {
    let dir = tempfile::tempdir().unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let file = |nodes| members_file(dir.path(), &addr, "", &members(nodes, "127.0.0.1:7101"));
    let named = "members: two voters survive no loss. name three members";
    let two = file(2);
    let warned = check_config(&two);
    assert_eq!(warned.status.code(), Some(0));
    assert!(stderr(&warned).starts_with(&format!("warning: {named}")));
    for _ in 0..2 {
        let refused = start(&two).output().unwrap();
        let log = stderr(&refused);
        assert_eq!(refused.status.code(), Some(1), "{log}");
        assert!(
            log.contains(&format!("Error: {named}")) && !log.contains("panicked"),
            "{log}"
        );
    }
    let three = start(&file(3)).output().unwrap();
    assert!(stderr(&three).contains("bind client_addr"));
}

/// the marker is in a key of the member list, or in an address of a file that is refused for another
/// reason. the error names the key, and nothing shows the marker
#[test]
fn no_output_shows_a_value_of_the_member_list() {
    const TEXT: &str = "VR-marker-7391";
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let dir = tempfile::tempdir().unwrap();
    let quoted = format!("{TEXT:?}");
    // a good address, so only another key of the file can refuse it
    let good = format!("{TEXT}:1");
    let three = members(3, &good);
    let entry = |keys: &str| format!("{}[[members]]\n{keys}\n", members(2, &good));
    let last = |role: &str| entry(&format!("id = 2\naddr = {good:?}\nrole = {role:?}"));
    for (extra, list, named) in [
        (format!("role = {quoted}"), three.clone(), "role must be"),
        (format!("join = {quoted}"), three.clone(), "join must be"),
        (
            format!("members = {quoted}"),
            String::new(),
            "members must be tables",
        ),
        (
            format!("peers = {quoted}"),
            String::new(),
            "peers is no longer supported. Use [[members]]",
        ),
        (
            String::new(),
            entry(&format!("id = {quoted}\naddr = {good:?}")),
            "members.id must be",
        ),
        (
            String::new(),
            entry(&format!("id = 2\naddr = {quoted}")),
            "members.addr must be",
        ),
        (String::new(), last(TEXT), "members.role must be"),
        (
            String::new(),
            entry(&format!("id = 1\naddr = {good:?}")),
            "members.id is there twice",
        ),
        (
            format!("seeds = {quoted}"),
            three.clone(),
            "seeds must be a list",
        ),
        (
            format!("seeds = [{quoted}]"),
            three.clone(),
            "each of seeds must be",
        ),
        (
            format!("peer_addrs = {quoted}"),
            three.clone(),
            "peer_addrs must be a table",
        ),
        (
            format!("peer_addrs = {{ {quoted} = {good:?} }}"),
            three.clone(),
            "a key of peer_addrs",
        ),
        (
            format!("peer_addrs = {{ 1 = {quoted} }}"),
            three.clone(),
            "each of peer_addrs",
        ),
    ] {
        let file = members_file(dir.path(), &addr, &extra, &list);
        for output in [check_config(&file), start(&file).output().unwrap()] {
            let shown = format!(
                "{}{}",
                stderr(&output),
                String::from_utf8_lossy(&output.stdout)
            );
            assert_eq!(output.status.code(), Some(2), "{named}: {shown}");
            assert!(shown.contains(named), "{named}: {shown}");
            assert!(!shown.contains(TEXT), "{named}: {shown}");
        }
    }
    assert!(!dir.path().join("wal").exists());
}

#[test]
fn a_delivered_unknown_control_is_fatal_on_each_replay() {
    use valkeyraft_core::WalRecord;
    use valkeyraft_proto::Value;
    for (kind, body, message) in [
        (7, 1, "unknown control kind 7 at slot 0"),
        (1, 2, "control level 2 exceeds build maximum 1 at slot 0"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let taken = TcpListener::bind("127.0.0.1:0").unwrap();
        let file = node_file(
            dir.path(),
            &taken.local_addr().unwrap().to_string(),
            "log_format = \"json\"",
        );
        assert!(stderr(&start(&file).output().unwrap()).contains("bind client_addr"));
        set(&file, "client_addr", &format!("{:?}", free_addr()));
        set(&file, "peer_addr", &format!("{:?}", free_addr()));
        let control = Value::Control {
            kind,
            body: vec![body].into(),
        };
        let values = vec![(0, control), (1, Value::Noop)];
        append(dir.path(), &WalRecord::Decided { values });
        for _ in 0..2 {
            let failed = start(&file).env("RUST_LOG", "error").output().unwrap();
            assert_eq!(failed.status.code(), Some(1));
            let log = stderr(&failed);
            assert!(
                log.lines()
                    .any(|line| line.contains("\"event\":\"fatal\"") && line.contains(message)),
                "{log}"
            );
        }
    }
}

#[test]
fn every_setting_of_the_log_lifecycle_has_an_effect() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let dir = tempfile::tempdir().unwrap();
    for format in ["text", "json"] {
        let extra = format!(
            "log_format = {format:?}\nbase_every_slots = 100\ntransfer_hold_s = 7\n\
             transfer_part_keep_s = 9\nfeed_listen = \"0.0.0.0:0\""
        );
        let file = node_file(dir.path(), &addr, &extra);
        let checked = check_config(&file);
        assert_eq!(checked.status.code(), Some(0), "{}", stderr(&checked));
        // it ends at the client port, which the test holds
        let started = start(&file).output().unwrap();
        assert_eq!(started.status.code(), Some(1), "{}", stderr(&started));
        for shown in [stderr(&checked), stderr(&started)] {
            assert!(!shown.contains("has no effect"), "{shown}");
        }
    }
}

/// one marker at a time in the place of each setting, as somebody does who puts a password there. the
/// refused settings are named with their line, and nothing shows the marker
#[test]
fn no_output_shows_a_value_that_was_refused() {
    const TEXT: &str = "VR-marker-7391";
    // more than each limit, and a number of toml
    const DIGITS: &str = "739173917391739173";
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    for format in ["text", "json"] {
        for (name, _, rule) in SETTINGS.iter().chain(MEMBER_SETTINGS) {
            // wal_dir and base_dir must never share the same files
            let dir = tempfile::tempdir().unwrap();
            let quoted = format!("{TEXT:?}");
            let mut values = vec![(quoted.as_str(), true), (TEXT, false)];
            let (list, table) = (format!("[{quoted}]"), format!("{{ {name} = {quoted} }}"));
            values.extend([(list.as_str(), true), (&table, true)]);
            if matches!(rule, Rule::Number(..) | Rule::Decimal(..)) {
                values.push((DIGITS, true));
            }
            for (value, is_toml) in values {
                let file = node_file(dir.path(), &addr, &format!("log_format = {format:?}"));
                set(&file, name, value);
                let written = fs::read_to_string(&file).unwrap();
                let line = written
                    .lines()
                    .position(|line| line.contains(value))
                    .unwrap()
                    + 1;
                let named = match name {
                    // any text is a path or a name until it is opened
                    &"wal_dir" | &"base_dir" | &"feed_advertise" if value == quoted => None,
                    &"backup_dir" if value == quoted => {
                        Some("backup_dir must be an existing directory that can be written".into())
                    }
                    &"password_file" if value == quoted => {
                        Some("read the file of password_file".into())
                    }
                    &"password_env" if value == quoted => {
                        Some("the environment variable that password_env names is not set".into())
                    }
                    _ if !is_toml => Some(format!("line {line}: not TOML")),
                    &"id" | &"addr" | &"role" => {
                        Some(format!("line {line}: members.{name} must be "))
                    }
                    _ => Some(format!("line {line}: {name} must be ")),
                };
                let checked = check_config(&file);
                let started = start(&file).output().unwrap();
                for output in [&checked, &started] {
                    let shown = format!(
                        "{}{}",
                        stderr(output),
                        String::from_utf8_lossy(&output.stdout)
                    );
                    let place = format!("{name} = {value}: {shown}");
                    assert!(!shown.contains(TEXT) && !shown.contains(DIGITS), "{place}");
                    if let Some(named) = &named {
                        assert_eq!(output.status.code(), Some(2), "{place}");
                        assert!(shown.contains(named), "{place}");
                    }
                }
                if named.is_none() {
                    // it ends at the client port, which the test holds
                    assert_eq!(
                        (checked.status.code(), started.status.code()),
                        (Some(0), Some(1))
                    );
                }
            }
        }

        // a path that is good until the log is opened in it
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(TEXT), "a file").unwrap();
        let file = node_file(
            dir.path(),
            &free_addr(),
            &format!("log_format = {format:?}"),
        );
        set(&file, "wal_dir", &format!("{TEXT:?}"));
        let output = start(&file).output().unwrap();
        let shown = stderr(&output);
        assert_eq!(output.status.code(), Some(1), "{shown}");
        assert!(shown.contains("open the WAL in wal_dir"), "{shown}");
        assert!(!shown.contains(TEXT), "{shown}");
    }
}

/// an arbiter alone may have the other ones
fn of_a_member(setting: &&Setting) -> bool {
    !setting.0.starts_with("arbiter_")
}

/// what a number setting needs from others, so that only its own rule can refuse it
fn others(name: &str) -> &'static [(&'static str, &'static str)] {
    match name {
        "heartbeat_ms" => &[("suspect_ms", "3600000"), ("lease_ms", "3600000")],
        "suspect_ms" => &[("heartbeat_ms", "1"), ("lease_ms", "3600000")],
        "lease_ms" => &[("heartbeat_ms", "1"), ("suspect_ms", "3")],
        "give_way_ms" | "give_way_budget" => &[("give_way", "true")],
        _ => &[],
    }
}

#[test]
fn a_number_at_its_limit_starts_and_one_beyond_is_named() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let settings = SETTINGS.iter().filter(of_a_member);
    for (name, _, rule) in settings.chain(MEMBER_SETTINGS) {
        let values: Vec<(String, bool)> = match *rule {
            Rule::Number(first, last) => [0, 1, last, last + 1, i64::MAX as u64, u64::MAX]
                .into_iter()
                .map(|value| {
                    let good = (first..=last).contains(&value)
                        && match *name {
                            // heartbeat_ms * 3 <= suspect_ms <= lease_ms
                            "suspect_ms" | "lease_ms" => value >= 3,
                            // this node must be listed and each id must be unique
                            "node_id" => value < 3,
                            "id" => value != 0,
                            _ => true,
                        };
                    (value.to_string(), good)
                })
                .collect(),
            Rule::Decimal(first, last) => [first - 0.5, first, last, last + 0.5]
                .into_iter()
                .map(|value| (format!("{value:?}"), (first..=last).contains(&value)))
                .collect(),
            _ => continue,
        };
        for (value, good) in values {
            let dir = tempfile::tempdir().unwrap();
            let file = node_file(dir.path(), &addr, "");
            for (other, value) in others(name) {
                set(&file, other, value);
            }
            set(&file, name, &value);
            // a good one ends at the client port, which the test holds
            for (output, code) in [
                (check_config(&file), 0),
                (start(&file).output().unwrap(), 1),
            ] {
                let shown = stderr(&output);
                let code = if good { code } else { 2 };
                assert_eq!(
                    output.status.code(),
                    Some(code),
                    "{name} = {value}: {shown}"
                );
                assert!(good || shown.contains(name), "{name} = {value}: {shown}");
                assert!(!shown.contains("panicked"), "{name} = {value}: {shown}");
            }
        }
    }
}

/// a backend that loads its dataset for ever, so a node with it runs and waits
fn loading_backend() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let info = "loading:1\r\nrun_id:fixture\r\n";
            std::thread::spawn(move || {
                while stream.read(&mut [0; 1024]).is_ok_and(|read| read > 0)
                    && write!(stream, "${}\r\n{info}\r\n", info.len()).is_ok()
                {}
            });
        }
    });
    addr
}

/// the sums that the running node makes with its settings hold at both ends
#[test]
fn a_node_runs_with_every_number_at_its_limit() {
    for at_last in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let addr = free_addr();
        let file = node_file(dir.path(), &addr, "");
        set(&file, "peer_addr", &format!("{:?}", free_addr()));
        set(&file, "backend_addr", &format!("{:?}", loading_backend()));
        for (name, _, rule) in SETTINGS.iter().filter(of_a_member) {
            match *rule {
                Rule::Number(first, last) if *name != "node_id" => {
                    set(&file, name, &if at_last { last } else { first }.to_string());
                }
                Rule::Decimal(first, last) => {
                    set(
                        &file,
                        name,
                        &format!("{:?}", if at_last { last } else { first }),
                    );
                }
                _ => {}
            }
        }
        // two of the numbers need it
        set(&file, "give_way", "true");
        if !at_last {
            set(&file, "suspect_ms", "3");
            set(&file, "lease_ms", "3");
        }
        let path = dir.path().join("log");
        let mut node = start(&file)
            .stdout(Stdio::null())
            .stderr(File::create(&path).unwrap())
            .spawn()
            .unwrap();
        // the node actor answers, more than once: it ticks between two of them
        let started = Instant::now();
        let answers = || {
            let mut client = TcpStream::connect(&addr)?;
            client.set_read_timeout(Some(WAIT))?;
            for _ in 0..100 {
                client.write_all(b"RING INFO\r\n")?;
                let read = client.read(&mut [0; 4096])?;
                assert!(read > 0, "the node closed the connection");
            }
            std::io::Result::Ok(())
        };
        let answered = loop {
            let log = fs::read_to_string(&path).unwrap();
            assert_eq!(node.try_wait().unwrap(), None, "{log}");
            match answers() {
                Err(_) if started.elapsed() < WAIT => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                result => break result,
            }
        };
        let ended = node.try_wait().unwrap();
        node.kill().unwrap();
        node.wait().unwrap();
        let log = fs::read_to_string(&path).unwrap();
        answered.unwrap_or_else(|error| panic!("{error}: {log}"));
        assert!(ended.is_none() && !log.contains("panicked"), "{log}");
    }
}

/// a node whose log goes to a file beside its settings, and ends with the test
struct Running {
    node: Child,
    log: PathBuf,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.node.kill();
        let _ = self.node.wait();
    }
}

impl Running {
    fn start(file: &Path) -> Self {
        let log = file.with_file_name("log");
        let node = start(file)
            .stdout(Stdio::null())
            .stderr(File::create(&log).unwrap())
            .spawn()
            .unwrap();
        Self { node, log }
    }

    fn log(&self) -> String {
        fs::read_to_string(&self.log).unwrap()
    }

    fn until(&self, line: &str) {
        let began = Instant::now();
        while !self.log().contains(line) {
            assert!(began.elapsed() < WAIT, "{}", self.log());
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// waits until /readyz gives this reason. a node that does not get there shows why
    fn until_ready_says(&mut self, file: &Path, reason: &str) {
        let began = Instant::now();
        loop {
            let said = probe("ready", file);
            if said.stdout == format!("{reason}\n").as_bytes() {
                return;
            }
            let ended = self.node.try_wait().unwrap();
            assert!(
                ended.is_none() && began.elapsed() < WAIT,
                "wanted {reason}, got {said:?}, ended {ended:?}\n{}",
                fs::read_to_string(&self.log).unwrap_or_default()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn signal(&self, signal: Signal) {
        kill_process(Pid::from_child(&self.node), signal).unwrap();
    }

    /// the exit code, and how long the end took
    fn ends(&mut self) -> (Option<i32>, Duration) {
        let began = Instant::now();
        loop {
            if let Some(status) = self.node.try_wait().unwrap() {
                return (status.code(), began.elapsed());
            }
            assert!(began.elapsed() < WAIT, "{}", self.log());
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// the line of the end
    fn stopped(&self) -> String {
        let log = self.log();
        let line = log.lines().find(|line| line.contains("event=\"stopped\""));
        line.unwrap_or_else(|| panic!("{log}")).to_owned()
    }
}

/// a node file whose backend is at this address
fn runs(dir: &Path, backend: &str, extra: &str) -> PathBuf {
    let file = node_file(dir, &free_addr(), extra);
    set(&file, "peer_addr", &format!("{:?}", free_addr()));
    set(&file, "backend_addr", &format!("{backend:?}"));
    file
}

#[test]
fn node_files_are_private_under_both_masks() {
    // umask belongs to the process. change it only in a copy that runs this test alone.
    const CHILD: &str = "VR_TEST_PRIVATE_FILES";
    if std::env::var_os(CHILD).is_none() {
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "node_files_are_private_under_both_masks"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return;
    }
    let mode = |path: &Path| path.metadata().unwrap().permissions().mode() & 0o777;
    for mask in [0, 0o077] {
        rustix::process::umask(rustix::fs::Mode::from_raw_mode(mask));
        let root = tempfile::tempdir().unwrap();
        let file = runs(root.path(), &loading_backend(), "");
        let run = || {
            let mut node = Running::start(&file);
            node.until("the backend loads its dataset");
            node.signal(Signal::TERM);
            assert_eq!(node.ends().0, Some(0), "{}", node.log());
            node.log()
        };
        let wal = root.path().join("wal");
        let log = wal.join("log");
        let segment = log.join("0000000000000000.seg");
        assert!(!run().contains("permits group or other access"));
        assert_eq!(mode(&wal), 0o700);
        assert_eq!(mode(&log), 0o700);
        assert_eq!(mode(&log.join("lock")), 0o600);
        assert_eq!(mode(&segment), 0o600);

        fs::set_permissions(&segment, Permissions::from_mode(0o644)).unwrap();
        assert!(run().contains("wal_dir/log or a file in it permits group or other access"));
        assert_eq!(mode(&segment), 0o644);
    }
}

#[test]
fn a_node_that_waits_for_a_loading_backend_stops_at_once() {
    for signal in [Signal::TERM, Signal::INT] {
        ends_within(AT_ONCE, || {
            let dir = tempfile::tempdir().unwrap();
            let file = runs(dir.path(), &loading_backend(), LONG_STOP);
            let mut node = Running::start(&file);
            node.until("the backend loads its dataset");
            node.signal(signal);
            let (code, took) = node.ends();
            assert_eq!(code, Some(0), "{}", node.log());
            let line = node.stopped();
            for part in [
                "forced=false",
                "state=\"exit\"",
                "clients_cut=0",
                "open_slots=[]",
                "lost_writes=0",
                "batch_in_hand=false",
            ] {
                assert!(line.contains(part), "no {part}: {line}");
            }
            took
        });
    }
}

/// the first open of the backend waits five seconds for an answer, and a stop drops it
#[test]
fn a_silent_backend_does_not_hold_the_stop() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = silent.local_addr().unwrap().to_string();
    ends_within(AT_ONCE, || {
        let dir = tempfile::tempdir().unwrap();
        let mut node = Running::start(&runs(dir.path(), &addr, LONG_STOP));
        let _connected = silent.accept().unwrap();
        node.signal(Signal::TERM);
        let (code, took) = node.ends();
        assert_eq!(code, Some(0), "{}", node.log());
        let line = node.stopped();
        for part in ["forced=false", "state=\"exit\"", "batch_in_hand=false"] {
            assert!(line.contains(part), "no {part}: {line}");
        }
        took
    });
}

/// the file of a node that made its log and does not run
fn first_log(dir: &Path, extra: &str) -> PathBuf {
    let file = runs(dir, &loading_backend(), extra);
    // this start makes the log and ends at the client port, which the test holds
    let taken = free_port();
    let addr = taken.local_addr().unwrap().to_string();
    set(&file, "client_addr", &format!("{addr:?}"));
    assert!(stderr(&start(&file).output().unwrap()).contains("bind client_addr"));
    set(&file, "client_addr", &format!("{:?}", free_addr()));
    file
}

/// a node whose earlier life left its slot 0 open, and which has no majority to decide it
fn with_an_open_slot(dir: &Path, extra: &str) -> PathBuf {
    use valkeyraft_core::{Ballot, WalRecord};
    use valkeyraft_proto::Value;
    let file = first_log(dir, extra);
    let level = Value::Control {
        kind: 1,
        body: vec![1].into(),
    };
    let proposed = WalRecord::Accept {
        ballot: Ballot::implicit(0),
        owner: 0,
        from: 0,
        to: 1,
        values: vec![(0, level)],
    };
    append(dir, &proposed);
    file
}

#[test]
fn an_open_slot_forces_the_stop_and_a_second_signal_ends_it() {
    ends_within(Duration::from_secs(5), || {
        let dir = tempfile::tempdir().unwrap();
        let mut node = Running::start(&with_an_open_slot(dir.path(), "drain_timeout_ms = 4000"));
        node.until("the backend loads its dataset");
        node.signal(Signal::TERM);
        let (code, took) = node.ends();
        assert_eq!(code, Some(3), "{}", node.log());
        assert!(took >= Duration::from_secs(3), "{took:?}");
        let line = node.stopped();
        for part in ["forced=true", "state=\"settling\"", "open_slots=[0]"] {
            assert!(line.contains(part), "no {part}: {line}");
        }
        took
    });

    for (second, exit) in [(Signal::TERM, 143), (Signal::INT, 130)] {
        ends_within(AT_ONCE, || {
            let dir = tempfile::tempdir().unwrap();
            let file = with_an_open_slot(dir.path(), LONG_STOP);
            let mut node = Running::start(&file);
            node.until("the backend loads its dataset");
            node.signal(Signal::TERM);
            node.until("state=\"settling\"");
            node.signal(second);
            let (code, took) = node.ends();
            assert_eq!(code, Some(exit), "{}", node.log());
            took
        });
    }
}

/// a node that stands still gets both, so they are a first and a second one, and it is open which is which
#[test]
fn two_signals_that_wait_together_end_the_node_at_once() {
    for signals in [[Signal::INT, Signal::TERM], [Signal::TERM, Signal::INT]] {
        ends_within(AT_ONCE, || {
            let dir = tempfile::tempdir().unwrap();
            let file = with_an_open_slot(dir.path(), LONG_STOP);
            let mut node = Running::start(&file);
            node.until("the backend loads its dataset");
            node.signal(Signal::STOP);
            for signal in signals {
                node.signal(signal);
            }
            node.signal(Signal::CONT);
            let (code, took) = node.ends();
            assert!(matches!(code, Some(130 | 143)), "{code:?}: {}", node.log());
            took
        });
    }
}

/// the end of the log is a hole that takes minutes to look through
fn a_long_log(dir: &Path) {
    for made in ["wal/log", "wal/bases"] {
        fs::create_dir_all(dir.join(made)).unwrap();
    }
    let segment = File::create(dir.join("wal/log/0000000000000000.seg")).unwrap();
    segment.set_len(1 << 40).unwrap();
}

/// a start that is ended in its replay does not know yet what an earlier life left open
#[test]
fn a_signal_during_the_replay_forces_the_stop() {
    ends_within(AT_ONCE, || {
        let dir = tempfile::tempdir().unwrap();
        let extra = format!("fsync = \"never\"\n{LONG_STOP}");
        let file = runs(dir.path(), &loading_backend(), &extra);
        set(&file, "admin_addr", &format!("{:?}", free_addr()));
        a_long_log(dir.path());
        let mut node = Running::start(&file);
        // the replay has begun, and the handler comes before it
        let began = Instant::now();
        while !String::from_utf8_lossy(&probe("status", &file).stdout).contains("1099511627776") {
            assert!(began.elapsed() < WAIT, "{}", node.log());
            std::thread::sleep(Duration::from_millis(5));
        }
        node.signal(Signal::TERM);
        let (code, took) = node.ends();
        assert_eq!(code, Some(3), "{}", node.log());
        let line = node.stopped();
        assert!(line.contains("forced=true state=\"opening\""), "{line}");
        took
    });
}

/// nobody reads the log and the pipe is full, so the last line of the stop waits. a second signal ends the
/// process also then, here in a stop during the replay
#[test]
fn a_second_signal_ends_a_stop_that_waits_for_its_last_line() {
    // nothing outside says that the first one was taken, so on a busy host the two can wait together, and it is open
    // which is which. a stop that does not hear the second one ends with 3
    for second in [Signal::INT, Signal::TERM] {
        let dir = tempfile::tempdir().unwrap();
        let file = runs(dir.path(), &loading_backend(), "fsync = \"never\"");
        set(&file, "admin_addr", &format!("{:?}", free_addr()));
        a_long_log(dir.path());
        let (_unread, mut log) = std::io::pipe().unwrap();
        let mut node = start(&file)
            .stdout(Stdio::null())
            .stderr(log.try_clone().unwrap())
            .spawn()
            .unwrap();
        let began = Instant::now();
        while !String::from_utf8_lossy(&probe("status", &file).stdout).contains("1099511627776") {
            assert!(began.elapsed() < WAIT);
            std::thread::sleep(Duration::from_millis(5));
        }
        // more than a pipe holds. it ends when the test drops the reader
        std::thread::spawn(move || log.write_all(&vec![b'\n'; 1 << 20]));
        std::thread::sleep(Duration::from_millis(100));
        let pid = Pid::from_child(&node);
        kill_process(pid, Signal::TERM).unwrap();
        let status = loop {
            std::thread::sleep(Duration::from_millis(10));
            if let Some(status) = node.try_wait().unwrap() {
                break status;
            }
            kill_process(pid, second).unwrap();
        };
        assert!(
            matches!(status.code(), Some(130 | 143)),
            "{second:?}: {status}"
        );
    }
}

/// the last sync of the log fails in S6: 1 is the exit code, whoever ends the process, also when nobody reads the
/// log and when an open slot has forced the stop already. S6 begins then a second before the time of the stop is
/// over, and the wait for the log takes a second too
#[test]
fn a_failed_last_sync_is_the_exit_code_of_the_stop() {
    for (reads, forced) in [(true, false), (false, false), (true, true), (false, true)] {
        let case = format!("reads {reads}, forced {forced}");
        // the time of the stop, and two seconds
        ends_within(Duration::from_secs(4 + 2), || {
            let dir = tempfile::tempdir().unwrap();
            let extra = "debug_faults = true\ndrain_timeout_ms = 4000";
            let file = match forced {
                true => with_an_open_slot(dir.path(), extra),
                false => runs(dir.path(), &loading_backend(), extra),
            };
            set(&file, "admin_addr", &format!("{:?}", free_addr()));
            let log = dir.path().join("log");
            let (_unread, full) = valkeyraft_testbed::full_pipe().unwrap();
            let stderr: Stdio = match reads {
                true => File::create(&log).unwrap().into(),
                false => full.into(),
            };
            let mut command = start(&file);
            command.env("VR_FAILPOINT", "fail-last-sync");
            let node = command.stdout(Stdio::null()).stderr(stderr);
            let node = node.spawn().unwrap();
            let mut node = Running { node, log };
            node.until_ready_says(&file, "backend_down");
            node.signal(Signal::TERM);
            let (code, took) = node.ends();
            assert_eq!(code, Some(1), "{case}");
            assert!(
                !forced || took >= Duration::from_secs(3),
                "{case}: {took:?}"
            );
            if reads {
                let log = node.log();
                assert!(log.contains("event=\"fatal\""), "{case}: {log}");
                assert!(log.contains("sync the log at the stop"), "{case}: {log}");
            }
            took
        });
    }
}

/// real processes: it is ready beside two masters whose backends load for ever, needs neither a client port nor a
/// backend, and stops and starts like another node
#[test]
fn an_arbiter_is_a_node_of_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let addrs = [(); 3].map(|()| free_addr());
    let list: String = (addrs
        .iter()
        .zip(["member", "member", "arbiter"])
        .enumerate())
    .map(|(id, (addr, role))| format!("[[members]]\nid = {id}\naddr = {addr:?}\nrole = {role:?}\n"))
    .collect();
    let admin = free_addr();
    let backend = loading_backend();
    let node = |id: usize| {
        let place = dir.path().join(id.to_string());
        fs::create_dir(&place).unwrap();
        let own = match id {
            2 => format!("role = \"arbiter\"\nadmin_addr = {admin:?}"),
            _ => format!(
                "client_addr = {:?}\nbackend_addr = {backend:?}",
                free_addr()
            ),
        };
        let file = place.join("node.toml");
        let (addr, wal) = (&addrs[id], place.join("wal"));
        let text = format!(
            "node_id = {id}\ncluster_name = \"test\"\npeer_addr = {addr:?}\nwal_dir = {wal:?}\n{own}\n{list}"
        );
        fs::write(&file, text).unwrap();
        file
    };
    let files = [0, 1, 2].map(node);
    let checked = check_config(&files[2]);
    assert_eq!((checked.status.code(), stderr(&checked)), (Some(0), ""));
    let mut masters = [Running::start(&files[0]), Running::start(&files[1])];
    for _ in 0..2 {
        let mut arbiter = Running::start(&files[2]);
        arbiter.until_ready_says(&files[2], "ready");
        let mut metrics = TcpStream::connect(&admin).unwrap();
        write!(
            metrics,
            "GET /metrics HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut text = String::new();
        metrics.read_to_string(&mut text).unwrap();
        assert!(
            text.contains("\nvalkeyraft_ready{role=\"arbiter\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("\nvalkeyraft_arbiter_limit_bytes 1073741824\n"),
            "{text}"
        );
        assert!(!text.contains("valkeyraft_backend_"), "{text}");
        arbiter.signal(Signal::TERM);
        assert_eq!(arbiter.ends().0, Some(0), "{}", arbiter.log());
        assert!(arbiter.stopped().contains("forced=false"));
    }
    for command in [
        &["recover-one", "--recovery-id", "x"][..],
        &["recover-access"],
    ] {
        let mut refused = Command::new(BIN);
        refused.args(command).arg("--config").arg(&files[2]);
        let refused = refused.output().unwrap();
        assert_eq!(refused.status.code(), Some(2));
        assert!(
            stderr(&refused).contains("an arbiter holds no data"),
            "{refused:?}"
        );
    }
    for master in &masters {
        master.signal(Signal::TERM);
    }
    for master in &mut masters {
        master.ends();
    }
    // wal-info has no node file
    for file in &files {
        let (code, info) = wal_info(&file.with_file_name("wal"));
        assert_eq!(code, 0, "{info}");
        let named = "\nfirst members: 0, 1, 2 (arbiter)\n";
        assert!(info.contains(named), "{info}");
    }
}

/// the question to the node of the file, as an operator or a platform asks it
fn probe(question: &str, file: &Path) -> Output {
    let mut command = Command::new(BIN);
    command.args(["probe", question, "--config"]).arg(file);
    command.output().unwrap()
}

/// the same question, until somebody has answered it: on a busy host an answer can come later than the command waits
fn answered(question: &[&str], file: &Path) -> Output {
    let began = Instant::now();
    loop {
        let mut command = Command::new(BIN);
        command
            .arg("probe")
            .args(question)
            .arg("--config")
            .arg(file);
        let output = command.output().unwrap();
        if !stderr(&output).contains("answer at admin_addr") || began.elapsed() > WAIT {
            return output;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn a_log_that_nobody_reads_does_not_stop_the_answers() {
    use std::io::{BufRead, BufReader};
    let (_unread, log) = valkeyraft_testbed::full_pipe().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let [addr, peer, admin] = [(); 3].map(|_| free_addr());
    let file = node_file(dir.path(), &addr, "");
    set(&file, "peer_addr", &format!("{peer:?}"));
    set(&file, "admin_addr", &format!("{admin:?}"));
    set(&file, "backend_addr", &format!("{:?}", loading_backend()));
    set(&file, "heartbeat_ms", "50");
    set(&file, "suspect_ms", "200");
    set(&file, "lease_ms", "300");
    let mut cmd = start(&file);
    cmd.stdout(Stdio::null()).stderr(log);
    let mut node = cmd.spawn().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let began = Instant::now();
        while probe("ready", &file).stdout != b"backend_down\n" {
            assert!(began.elapsed() < WAIT, "wanted backend_down");
            std::thread::sleep(Duration::from_millis(10));
        }
        let client = TcpStream::connect(&addr).unwrap();
        client.set_read_timeout(Some(WAIT)).unwrap();
        let mut client = BufReader::new(client);
        for _ in 0..10 {
            client.get_mut().write_all(b"SET key value\r\n").unwrap();
            let mut line = String::new();
            client.read_line(&mut line).unwrap();
            assert!(line.starts_with("-LOADING"), "{line}");
        }
        assert!(probe("live", &file).status.success());
        assert_eq!(probe("ready", &file).stdout, b"backend_down\n");
    }));
    node.kill().unwrap();
    node.wait().unwrap();
    if let Err(error) = result {
        std::panic::resume_unwind(error);
    }
}

/// 0 for a yes, 1 for a no and for no answer, 2 for a file that says nowhere to ask
#[test]
fn the_probe_command_answers_by_its_exit_code() {
    let dir = tempfile::tempdir().unwrap();
    let addr = free_addr();
    let file = node_file(dir.path(), &addr, "");
    set(&file, "peer_addr", &format!("{:?}", free_addr()));
    set(&file, "backend_addr", &format!("{:?}", loading_backend()));
    // the setting is absent, so nothing listens and nobody can ask
    let absent = probe("live", &file);
    assert_eq!(absent.status.code(), Some(2));
    // a list belongs to one question, and holds ids
    for (question, list) in [("ready", "1"), ("rollout", "1,x"), ("rollout", "")] {
        let mut command = Command::new(BIN);
        command.args(["probe", question, "--without", list, "--config"]);
        let wrong = command.arg(&file).output().unwrap();
        assert_eq!(wrong.status.code(), Some(2), "{question} {list}");
        assert!(stderr(&wrong).contains("--without"), "{}", stderr(&wrong));
    }
    assert!(stderr(&absent).contains("admin_addr is not set"));
    assert_eq!(
        probe("live", Path::new("/nonexistent")).status.code(),
        Some(2)
    );

    let admin = free_addr();
    set(&file, "admin_addr", &format!("{admin:?}"));
    assert_eq!(probe("else", &file).status.code(), Some(2));
    let nobody = probe("live", &file);
    assert_eq!(nobody.status.code(), Some(1));
    assert!(stderr(&nobody).contains("no answer at admin_addr"));

    // somebody else at that address does not write to the terminal
    let other = free_port();
    let there = other.local_addr().unwrap().to_string();
    set(&file, "admin_addr", &format!("{there:?}"));
    std::thread::spawn(move || {
        for mut stream in other.incoming().map(Result::unwrap) {
            let _ = stream.read(&mut [0; 1024]);
            let _ = stream.write_all("HTTP/1.1 200 OK\r\n\r\na\u{1b}[2J\r\u{9b}b\nc\n".as_bytes());
        }
    });
    let shown = answered(&["status"], &file);
    assert_eq!(String::from_utf8(shown.stdout).unwrap(), "a?[2J??b\nc\n");
    set(&file, "admin_addr", &format!("{admin:?}"));

    let path = dir.path().join("log");
    let mut node = start(&file)
        .stdout(Stdio::null())
        .stderr(File::create(&path).unwrap())
        .spawn()
        .unwrap();
    // it hears no peer, and its backend loads for ever
    let started = Instant::now();
    let answers = loop {
        let answers = ["live", "ready", "status"].map(|question| {
            let output = answered(&[question], &file);
            let text = String::from_utf8(output.stdout).unwrap();
            (output.status.code().unwrap(), text)
        });
        if (answers[1].1 != "starting\n" && answers[2].1.contains("\"error_class\":\"loading\""))
            || started.elapsed() > WAIT
        {
            break answers;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let rollout = answered(&["rollout"], &file);
    let without = answered(&["rollout", "--without", "1,2"], &file);
    let wal_dir = dir.path().join("wal");
    let running = wal_info(&wal_dir);
    node.kill().unwrap();
    node.wait().unwrap();
    let log = fs::read_to_string(&path).unwrap();
    for (answer, lines) in [
        (
            &rollout,
            &["node 1 is without a link", "node 2 is without a link"][..],
        ),
        (
            &without,
            &["1 voters would be left of 3, and a majority is 2"],
        ),
    ] {
        assert_eq!(answer.status.code(), Some(1), "{log}");
        let told = std::str::from_utf8(&answer.stdout).unwrap();
        for line in ["this node is not ready: backend_down"].iter().chain(lines) {
            assert!(
                told.lines().any(|told| told.starts_with(line)),
                "{answer:?}"
            );
        }
    }
    assert_eq!(running.0, 0, "{}", running.1);
    assert!(
        running.1.starts_with("node: runs and writes this log\n"),
        "{}",
        running.1
    );
    let (code, stopped) = wal_info(&wal_dir);
    assert_eq!(code, 0, "{stopped}");
    for line in ["node: none runs here", "born: no", "can_open: yes"] {
        assert!(stopped.lines().any(|told| told == line), "{stopped}");
    }
    assert_eq!(wal_info(dir.path()).0, 1);
    let nothing = Command::new(BIN).arg("wal-info").output().unwrap();
    assert_eq!(nothing.status.code(), Some(2));
    let mut again = Command::new(BIN);
    again.args(["wal-info", "--begin-again"]);
    assert_eq!(again.output().unwrap().status.code(), Some(2));
    let refused = again.arg(&wal_dir).arg(dir.path()).output().unwrap();
    assert_eq!(refused.status.code(), Some(1));
    assert!(refused.stdout.starts_with(b"begin_again: no"));
    let [live, ready, status] = answers;
    assert_eq!(live, (0, "alive\n".into()), "{log}");
    assert_eq!(ready, (1, "backend_down\n".into()), "{log}");
    assert_eq!(status.0, 0, "{log}");
    assert!(
        status.1.contains("\"reason\":\"backend_down\""),
        "{status:?}"
    );
    assert!(log.contains("reason=\"backend_down\""), "{log}");
}
