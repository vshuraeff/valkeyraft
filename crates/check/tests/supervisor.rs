//! what a node may do when the harness, its supervisor or itself is gone. the lane is a file with a lock,
//! and the nodes are shells that write down their number

use std::{
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use rustix::{
    fs::{FlockOperation, flock},
    process::{Pid, getpid, kill_process, test_kill_process},
};
use valkeyraft_check::supervisor::{Signal, Supervised};

/// for the process that this test starts and kills: what it does, and where
const DIES: &str = "VR_TEST_DIES";
const DIR: &str = "VR_TEST_DIR";
const SLOW: &str = "trap '' TERM; echo $$ >> pids; exec sleep 600";

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir = std::env::temp_dir().join(format!("vr-supervisor-{name}-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        Dir(dir)
    }

    /// of the nodes that have started
    fn pids(&self) -> Vec<Pid> {
        let text = std::fs::read_to_string(self.0.join("pids")).unwrap_or_default();
        let whole = text.split_inclusive('\n').filter(|l| l.ends_with('\n'));
        whole
            .map(|l| Pid::from_raw(l.trim().parse().unwrap()).unwrap())
            .collect()
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// none while somebody has it
fn lane(dir: &Path) -> Option<File> {
    let path = dir.join("lane");
    let file = OpenOptions::new().create(true).append(true).open(path);
    let file = file.unwrap();
    let locked = flock(&file, FlockOperation::NonBlockingLockExclusive);
    locked.is_ok().then_some(file)
}

fn node(dir: &Path, script: &str, lane: &File) -> Supervised {
    let mut command = Supervised::command(Path::new("/bin/sh")).unwrap();
    command.args(["-c", script]).current_dir(dir);
    command.stdout(Stdio::null()).stderr(Stdio::null());
    Supervised::start(command, &[lane]).unwrap()
}

fn until<T>(what: &str, mut found: impl FnMut() -> Option<T>) -> T {
    let started = Instant::now();
    loop {
        if let Some(found) = found() {
            return found;
        }
        assert!(started.elapsed() < Duration::from_secs(30), "{what}");
        sleep(Duration::from_millis(1));
    }
}

fn gone(pid: Pid) -> bool {
    test_kill_process(pid).is_err()
}

/// the harness of the tests below. passes at once when none of them has started it
#[test]
fn a_harness_that_dies() {
    let (Ok(dies), Ok(dir)) = (std::env::var(DIES), std::env::var(DIR)) else {
        return;
    };
    let dir = Dir(dir.into());
    let lane = lane(&dir.0).expect("a free lane");
    if let Ok(ms) = dies.parse() {
        let _node = node(&dir.0, SLOW, &lane);
        sleep(Duration::from_millis(ms));
        kill_process(getpid(), Signal::KILL).unwrap();
    }
    let mut ended = node(&dir.0, "echo $$ >> pids", &lane);
    let mut slow = node(&dir.0, SLOW, &lane);
    ended.wait().unwrap();
    until("the slow node", || (dir.pids().len() == 2).then_some(()));
    slow.signal(Signal::TERM).unwrap();
    std::fs::write(dir.0.join("waits"), "").unwrap();
    slow.wait().unwrap();
}

/// killed at the end of the test at the latest
struct Harness(Child);

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start_harness(dir: &Dir, dies: &str) -> Harness {
    let harness = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "a_harness_that_dies"])
        .env(DIES, dies)
        .env(DIR, &dir.0)
        .stdout(Stdio::null())
        .spawn();
    Harness(harness.unwrap())
}

/// at the first moment at which the lane is free, no node lives
fn assert_gone_before_the_lane_is_free(dir: &Dir) {
    let _lane = until("the lane stays locked", || lane(&dir.0));
    for pid in dir.pids() {
        assert!(gone(pid), "node {pid:?} lives in a free lane");
    }
}

#[test]
fn a_killed_harness_leaves_no_node_while_one_has_ended_and_one_is_slow() {
    let dir = Dir::new("slow");
    let harness = start_harness(&dir, "in the middle");
    until("the harness does not get to the slow node", || {
        dir.0.join("waits").exists().then_some(())
    });
    let pids = dir.pids();
    let ended = pids.iter().filter(|&&pid| gone(pid)).count();
    assert_eq!((pids.len(), ended), (2, 1));
    assert!(lane(&dir.0).is_none());
    drop(harness);
    assert_gone_before_the_lane_is_free(&dir);
}

#[test]
fn a_harness_killed_right_after_a_start_leaves_no_node() {
    let mut started = 0;
    // from before the supervisor runs to after the node has begun
    for ms in 0..30 {
        let dir = Dir::new("start");
        let status = start_harness(&dir, &ms.to_string()).0.wait().unwrap();
        assert!(!status.success(), "{status}");
        assert_gone_before_the_lane_is_free(&dir);
        started += dir.pids().len();
    }
    println!("{started} of 30 nodes had begun");
}

/// nobody is left to end the node, so nobody gets its lane either
#[test]
fn a_node_without_its_supervisor_keeps_the_lane() {
    let dir = Dir::new("orphan");
    let own = lane(&dir.0).unwrap();
    let node = node(&dir.0, SLOW, &own);
    drop(own);
    let pid = until("the node", || dir.pids().first().copied());
    let ps = Command::new("ps")
        .args(["-o", "ppid=", "-p", &pid.as_raw_nonzero().to_string()])
        .output()
        .unwrap();
    let parent = String::from_utf8(ps.stdout).unwrap().trim().parse();
    kill_process(Pid::from_raw(parent.unwrap()).unwrap(), Signal::KILL).unwrap();
    drop(node);
    let taken = lane(&dir.0).is_none();
    // it sleeps for minutes and nobody else ends it, so the number is still its own
    kill_process(pid, Signal::KILL).unwrap();
    assert!(taken, "a node lives in a free lane");
    until("the lane stays locked", || lane(&dir.0));
}

#[test]
fn the_status_and_the_signals_are_those_of_the_node() {
    let dir = Dir::new("status");
    let lane = lane(&dir.0).unwrap();
    let mut failed = node(&dir.0, "exit 7", &lane);
    assert_eq!(failed.wait().unwrap().code(), Some(7));
    assert!(failed.signal(Signal::TERM).is_err());

    // without an exec, during which macos can lose a SIGSTOP
    let mut slow = node(&dir.0, "echo $$ >> pids; while :; do :; done", &lane);
    let pid = until("the node", || dir.pids().first().copied());
    let stopped = || {
        let pid = pid.as_raw_nonzero().to_string();
        let ps = Command::new("ps")
            .args(["-o", "stat=", "-p", &pid])
            .output();
        ps.unwrap().stdout.starts_with(b"T")
    };
    slow.signal(Signal::STOP).unwrap();
    until("not stopped", || stopped().then_some(()));
    assert!(slow.try_wait().unwrap().is_none());
    slow.signal(Signal::CONT).unwrap();
    until("still stopped", || (!stopped()).then_some(()));
    slow.signal(Signal::KILL).unwrap();
    assert_eq!(slow.wait().unwrap().code(), Some(128 + 9));
    assert!(gone(pid));
}
