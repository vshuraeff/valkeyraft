//! one process, one writer. only the writer touches stderr after startup.
use std::backtrace::{Backtrace, BacktraceStatus};
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Condvar, Mutex, Once, OnceLock};
use std::time::{Duration, Instant};

use tracing_subscriber::fmt::MakeWriter;
use valkeyraft_proto::NodeId;

const CAPACITY: usize = 1024;
/// places above the capacity: for the text of a panic, and for the line of an end that comes second
const URGENT: usize = 2;
/// and for the one line of `Outcome::tells`: nothing else gets so high, so its place is always free
const VERDICT: usize = URGENT + 1;
const DRAIN: Duration = Duration::from_secs(1);
static OUTPUT: OnceLock<Output> = OnceLock::new();
static LIMITED: AtomicU64 = AtomicU64::new(0);

thread_local! {
    /// the events of this thread go in here while `line` runs
    static APART: RefCell<Option<Vec<u8>>> = const { RefCell::new(None) };
}

struct Record {
    bytes: Vec<u8>,
    written: Option<std::sync::mpsc::Sender<()>>,
}

impl From<&[u8]> for Record {
    fn from(line: &[u8]) -> Self {
        Self {
            bytes: line.to_vec(),
            written: None,
        }
    }
}

#[derive(Default)]
struct Queue {
    lines: VecDeque<Record>,
    /// when the wait for the writer ends
    closing: Option<Instant>,
    done: bool,
}

#[derive(Default)]
pub struct Output {
    queue: Mutex<Queue>,
    wake: Condvar,
    dropped: AtomicU64,
}

pub fn start() -> &'static Output {
    static START: Once = Once::new();
    let output = OUTPUT.get_or_init(Output::default);
    START.call_once(|| {
        std::thread::spawn(move || output.run(io::stderr()));
        std::panic::set_hook(Box::new(move |info| {
            let line = || {
                let thread = std::thread::current();
                let name = thread.name().unwrap_or("<unnamed>");
                let trace = Backtrace::capture();
                let mut line = format!("thread '{name}' {info}\n");
                if trace.status() == BacktraceStatus::Captured {
                    line.push_str("stack backtrace:\n");
                    line.push_str(&trace.to_string());
                }
                line.into_bytes()
            };
            if crate::ENDS_THE_NODE.try_with(|()| ()).is_ok() {
                // the drain must not end the node as a good one meanwhile. the end of the node waits for the
                // line, and that wait is the only one
                crate::OUTCOME.tells(crate::FAILED, line);
            } else {
                output.panic_line(line());
            }
        }));
    });
    output
}

pub(crate) fn abort(message: String) -> ! {
    if let Some(output) = OUTPUT.get() {
        // for the drain, which can end the process while the message waits
        crate::OUTCOME.tells(crate::FAILED, || message.into_bytes());
        output.finish(None, DRAIN);
    } else {
        // a library user without a logger must still abort on a closed pipe
        drop(io::stderr().write_all(message.as_bytes()));
    }
    std::process::abort()
}

/// writes out what waits for the log, for a process that ends
pub(crate) fn finish(last: Option<String>, within: Duration) {
    if let Some(output) = OUTPUT.get() {
        output.finish(last, within);
    }
}

/// the line of this event, for `Outcome::tells`. empty when RUST_LOG drops it
pub(crate) fn line(event: impl FnOnce()) -> Vec<u8> {
    APART.set(Some(Vec::new()));
    event();
    APART.take().unwrap_or_default()
}

/// a line of an end of the process. nothing without a logger
pub(crate) fn tell(line: &[u8], verdict: bool) {
    if let Some(output) = OUTPUT.get() {
        output.tell(line, verdict);
    }
}

pub(crate) fn counts() -> (u64, u64) {
    (
        LIMITED.load(Relaxed),
        OUTPUT.get().map_or(0, |o| o.dropped.load(Relaxed)),
    )
}

impl Output {
    fn run(&self, mut sink: impl Write) {
        loop {
            let mut queue = self.queue.lock().unwrap();
            while queue.lines.is_empty() {
                if queue.closing.is_some() {
                    queue.done = true;
                    self.wake.notify_all();
                    return;
                }
                queue = self.wake.wait(queue).unwrap();
            }
            let line = queue.lines.pop_front().unwrap();
            drop(queue);
            if sink.write_all(&line.bytes).is_err() {
                self.dropped.fetch_add(1, Relaxed);
            }
            if let Some(written) = line.written {
                let _ = written.send(()); // the caller can have timed out
            }
        }
    }

    fn enqueue(&self, line: Record, above: usize) {
        let mut queue = self.queue.lock().unwrap();
        if queue.closing.is_some() || queue.lines.len() >= CAPACITY + above {
            self.dropped.fetch_add(1, Relaxed);
        } else {
            queue.lines.push_back(line);
            self.wake.notify_one();
        }
    }

    pub(crate) fn tell(&self, line: &[u8], verdict: bool) {
        if !line.is_empty() {
            self.enqueue(line.into(), if verdict { VERDICT } else { URGENT });
        }
    }

    // a task can catch the panic. it waits for this line without closing the writer
    fn panic_line(&self, line: Vec<u8>) {
        let (written, done) = std::sync::mpsc::channel();
        let written = Some(written);
        self.enqueue(
            Record {
                bytes: line,
                written,
            },
            URGENT,
        );
        // never hold a panic past the deadline. a line that found no place holds it for no time
        let _ = done.recv_timeout(DRAIN);
    }

    /// the last line has its own place. all callers share the earliest deadline, a second at most
    fn finish(&self, last: Option<String>, within: Duration) {
        let mut queue = self.queue.lock().unwrap();
        let until = Instant::now() + within.min(DRAIN);
        if queue.closing.is_none() {
            queue.closing = Some(until);
            if let Some(line) = last {
                queue.lines.push_back(line.as_bytes().into());
            }
            self.wake.notify_all();
        }
        let until = until.min(queue.closing.unwrap());
        queue.closing = Some(until);
        let left = until.saturating_duration_since(Instant::now());
        drop(
            self.wake
                .wait_timeout_while(queue, left, |q| !q.done)
                .unwrap(),
        );
    }
}

// tracing-subscriber gives write_all one complete event at a time
pub struct Line<'a>(&'a Output);

impl<'a> MakeWriter<'a> for &'static Output {
    type Writer = Line<'a>;

    fn make_writer(&'a self) -> Line<'a> {
        Line(self)
    }
}

impl Write for Line<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let apart = APART.with_borrow_mut(|line| line.as_mut().map(|l| l.extend(bytes)));
        if apart.is_none() {
            self.0.enqueue(bytes.into(), 0);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

type Key = (Option<NodeId>, Option<&'static str>);

#[derive(Default)]
pub(crate) struct Rate(Mutex<BTreeMap<Key, (tokio::time::Instant, u64)>>);

impl Rate {
    pub(crate) fn allow(&self, peer: Option<NodeId>) -> Option<u64> {
        self.allow_key((peer, None))
    }

    pub(crate) fn refusal(&self, peer: NodeId, reason: &'static str) -> Option<u64> {
        self.allow_key((Some(peer), Some(reason)))
    }

    fn allow_key(&self, key: Key) -> Option<u64> {
        use std::collections::btree_map::Entry;
        let mut times = self.0.lock().unwrap();
        let now = tokio::time::Instant::now();
        match times.entry(key) {
            Entry::Vacant(slot) => {
                slot.insert((now, 0));
                Some(0)
            }
            Entry::Occupied(mut slot) => {
                let (at, count) = slot.get_mut();
                let seconds = if key.1.is_some() { 60 } else { 10 };
                if now.duration_since(*at) < Duration::from_secs(seconds) {
                    *count += 1;
                    LIMITED.fetch_add(1, Relaxed);
                    None
                } else {
                    *at = now;
                    Some(std::mem::take(count))
                }
            }
        }
    }
}

macro_rules! limited {
    ($level:ident, $peer:expr, $($fields:tt)*) => {{
        static RATE: std::sync::LazyLock<$crate::log::Rate> = std::sync::LazyLock::new(Default::default);
        if let Some(suppressed) = RATE.allow($peer) {
            tracing::$level!(suppressed, $($fields)*);
        }
    }};
}
pub(crate) use limited;

#[cfg(test)]
mod tests;
