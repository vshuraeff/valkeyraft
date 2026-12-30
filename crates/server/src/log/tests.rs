use super::*;
use std::io::Read;
use std::sync::{Arc, mpsc};
use std::thread;

use crate::testing::WAIT;

fn enqueue(output: &Output, line: &[u8]) {
    output.enqueue(line.into(), 0);
}

fn last(output: &Output) -> String {
    let queue = output.queue.lock().unwrap();
    String::from_utf8(queue.lines.back().unwrap().bytes.clone()).unwrap()
}

/// an INFO line, and nobody reads the log. the ordinary lines and the text of two panics fill it
#[test]
fn a_full_log_has_a_place_for_the_line_of_the_end() {
    let output: &'static Output = Box::leak(Box::default());
    let log = tracing_subscriber::fmt()
        .with_writer(output)
        .with_ansi(false);
    let line = tracing::subscriber::with_default(log.finish(), || {
        for _ in 0..=CAPACITY {
            tracing::info!("a line");
        }
        line(|| tracing::info!(event = "stopped"))
    });
    for _ in 0..=URGENT {
        output.tell(b"a panic\n", false);
    }
    assert_eq!(output.dropped.load(Relaxed), 2);
    let outcome = crate::Outcome::new();
    outcome.tells_to(|line, verdict| output.tell(line, verdict), 0, || line);
    output.finish(None, Duration::ZERO);
    assert_eq!(output.dropped.load(Relaxed), 2);
    assert!(last(output).ends_with("event=\"stopped\"\n"));
}

/// the end of a stop comes while an error settles the code. it gets the code of the error, and can close the
/// log only behind the line of the error
#[test]
fn two_ends_leave_the_line_of_the_one_that_counts() {
    let (output, outcome) = (&Output::default(), &crate::Outcome::new());
    for _ in 0..CAPACITY + URGENT {
        output.enqueue(b"a line\n"[..].into(), URGENT);
    }
    let (began, begins) = mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(move || {
            let why = || {
                began.send(()).unwrap();
                // the other end has the time to do all that it can
                thread::sleep(Duration::from_millis(100));
                b"why\n".to_vec()
            };
            outcome.tells_to(|line, verdict| output.tell(line, verdict), 1, why);
        });
        begins.recv().unwrap();
        let stopped = || b"stopped\n".to_vec();
        outcome.tells_to(|line, verdict| output.tell(line, verdict), 0, stopped);
        assert_eq!(outcome.settle(0), 1);
        output.finish(None, Duration::ZERO);
    });
    assert_eq!(last(output), "why\n");
}

#[test]
fn an_unread_pipe_never_holds_the_caller_and_counts_each_drop() {
    let (reader, writer) = io::pipe().unwrap();
    let output = Arc::new(Output::default());
    let worker = output.clone();
    let handle = thread::spawn(move || worker.run(writer));
    // the first line cannot fit. wait until the writer has taken it
    enqueue(&output, &vec![b'x'; 1 << 20]);
    let start = Instant::now();
    while !output.queue.lock().unwrap().lines.is_empty() {
        assert!(start.elapsed() < WAIT, "the writer takes no line");
        thread::yield_now();
    }
    let caller = output.clone();
    let (sent, received) = mpsc::channel();
    thread::spawn(move || {
        for _ in 0..10_000 {
            enqueue(&caller, b"line\n");
        }
        sent.send(()).unwrap();
    });
    received.recv_timeout(WAIT).expect("blocked caller");
    assert_eq!(output.queue.lock().unwrap().lines.len(), CAPACITY);
    assert_eq!(output.dropped.load(Relaxed), 10_000 - CAPACITY as u64);

    // nobody waits for this thread, or one that hangs would hang the test too
    let (sent, ended) = mpsc::channel();
    let end = output.clone();
    thread::spawn(move || {
        let start = Instant::now();
        end.finish(None, DRAIN);
        sent.send(start.elapsed()).unwrap();
    });
    let took = ended.recv_timeout(WAIT);
    drop(reader);
    // nobody read, so only the deadline ended it
    assert!(took.expect("the end waits for a reader") >= DRAIN);
    handle.join().unwrap();
    assert_eq!(output.dropped.load(Relaxed), 10_001);
}

#[test]
fn a_closed_pipe_counts_each_error_and_keeps_reading_the_queue() {
    let (reader, writer) = io::pipe().unwrap();
    drop(reader);
    let output = Output::default();
    thread::scope(|scope| {
        scope.spawn(|| output.run(writer));
        enqueue(&output, b"first\n");
        output.finish(Some("last\n".into()), DRAIN);
        assert_eq!(output.dropped.load(Relaxed), 2);
    });
}

#[test]
fn a_full_queue_reaches_a_slow_reader_before_the_fatal_message_and_exit() {
    let (mut reader, writer) = io::pipe().unwrap();
    let output = Output::default();
    let mut expected = String::new();
    for i in 0..CAPACITY {
        let line = format!("{i:0200}\n");
        enqueue(&output, line.as_bytes());
        expected.push_str(&line);
    }
    output.tell(b"fatal\n", true);
    expected.push_str("fatal\nError: stopped\n");
    thread::scope(|scope| {
        scope.spawn(|| output.run(writer));
        let read = scope.spawn(move || {
            thread::sleep(Duration::from_millis(50));
            let mut text = String::new();
            reader.read_to_string(&mut text).unwrap();
            text
        });
        output.finish(Some("Error: stopped\n".into()), DRAIN);
        assert!(output.queue.lock().unwrap().done);
        assert_eq!(read.join().unwrap(), expected);
    });
}

#[test]
fn panic_text_follows_the_queue() {
    // the hook belongs to the process. give this test one of its own
    const CHILD: &str = "VR_LOG_PANIC_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let output = start();
        for i in 0..CAPACITY {
            enqueue(output, format!("before {i}\n").as_bytes());
        }
        assert!(std::panic::catch_unwind(|| panic!("caught panic")).is_err());
        enqueue(output, b"still running\n");
        panic!("last line");
    }
    let run = |backtrace| {
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .env(CHILD, "1")
            .env_remove("RUST_LIB_BACKTRACE")
            .env("RUST_BACKTRACE", backtrace)
            .args([
                "--exact",
                "log::tests::panic_text_follows_the_queue",
                "--nocapture",
            ])
            .output()
            .unwrap();
        assert!(!child.status.success());
        String::from_utf8(child.stderr).unwrap()
    };
    let text = run("0");
    let mut lines = text.lines();
    for i in 0..CAPACITY {
        assert_eq!(lines.next().unwrap(), format!("before {i}"));
    }
    assert!(text.contains("caught panic\nstill running\n"));
    assert!(text.contains("panicked at") && text.ends_with("last line\n"));
    let text = run("1");
    let (caught, last) = text.split_once("still running\n").unwrap();
    assert!(caught.contains("caught panic\nstack backtrace:\n"));
    assert!(last.contains("last line\nstack backtrace:\n"));
    assert!(
        !last
            .split_once("stack backtrace:\n")
            .unwrap()
            .1
            .trim()
            .is_empty()
    );
}

/// the end of the node waits for the line of its panic, so the panic itself does not
#[test]
fn a_panic_that_ends_the_node_is_settled_and_waits_for_nothing() {
    const CHILD: &str = "VR_LOG_WORKER_PANIC_CHILD";
    if std::env::var_os(CHILD).is_some() {
        start();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let settled = || crate::OUTCOME.0.get().copied();
        // the line of this one waits for its whole second
        let task = runtime.spawn(async { panic!("the task of a client") });
        assert!(runtime.block_on(task).unwrap_err().is_panic());
        assert_eq!(settled(), None);
        let began = Instant::now();
        let panics = async { panic!("the actor") };
        let task = runtime.spawn(crate::ENDS_THE_NODE.scope((), panics));
        assert!(runtime.block_on(task).unwrap_err().is_panic());
        let waited = began.elapsed() >= DRAIN;
        assert_eq!(settled(), Some(crate::FAILED));
        std::process::exit(if waited { 8 } else { 7 });
    }
    // one that waits takes its whole second in each process, and a busy host does not hold each one up
    let started = Instant::now();
    loop {
        let (_unread, log) = valkeyraft_testbed::full_pipe().unwrap();
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .env(CHILD, "1")
            .args([
                "--exact",
                "log::tests::a_panic_that_ends_the_node_is_settled_and_waits_for_nothing",
                "--nocapture",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(log)
            .status()
            .unwrap();
        if child.code() == Some(8) && started.elapsed() < WAIT {
            continue;
        }
        assert_eq!(child.code(), Some(7), "8: it waits for its line");
        break;
    }
}

#[tokio::test(start_paused = true)]
async fn each_site_and_peer_has_ten_seconds_and_its_own_count() {
    let a = Rate::default();
    let b = Rate::default();
    assert_eq!(a.allow(Some(0)), Some(0));
    assert_eq!(a.allow(Some(0)), None);
    assert_eq!(a.allow(Some(1)), Some(0));
    assert_eq!(b.allow(Some(0)), Some(0));
    tokio::time::advance(Duration::from_millis(9999)).await;
    assert_eq!(a.allow(Some(0)), None);
    assert_eq!(b.allow(Some(0)), None);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(a.allow(Some(0)), Some(2));
    assert_eq!(a.allow(Some(1)), Some(0));
    assert_eq!(b.allow(Some(0)), Some(1));
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(a.allow(Some(0)), Some(0));
}
