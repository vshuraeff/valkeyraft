//! for the tests of this crate; tests/scaffold.rs includes it by its path.

use std::time::Duration;

/// for what comes at once unless something hangs. it is no promise about time: a busy host can hold a test
/// up for seconds, so a test whose node would go on after a timer of its own must show that in another way.
/// shorter than WRITE_STALL and SOFT_TIME: what only one of those ends still comes too late
pub(crate) const WAIT: Duration = Duration::from_secs(50);

/// runs `work` while the clock stands still, so no timer of the node helps it on, however long the host
/// takes. the timers of `work` do not run either
pub(crate) async fn without_timers<T>(work: impl Future<Output = T>) -> T {
    tokio::time::pause();
    // a paused clock does not jump to the next timer while a blocking task runs
    let (done, held) = std::sync::mpsc::channel::<()>();
    let hangs = tokio::task::spawn_blocking(move || held.recv_timeout(WAIT));
    let out = tokio::select! {
        biased;
        _ = hangs => panic!("it waits for a timer, or hangs"),
        out = work => out,
    };
    drop(done);
    tokio::time::resume();
    out
}
