//! base files between nodes, as the store sees them: a cut while a peer takes one, a take for a peer, and the install
//! of a file of a peer (decisions C8, C11, C12). a `Taker` has the slots 0 to 2 applied

use super::cut::{FAR, taker, taker_in};
use super::files::TestFile;
use super::take::Taker;
use super::*;
use crate::api::{Fit, Stand};
use crate::status::NoCut;

/// files at 4 to 7 and a transfer that needs the slots from 5 on: the cut goes to 5, and when
/// a byte of that file is wrong, to 4. once the transfer is over, the next cut goes where it would have gone
#[tokio::test]
async fn a_transfer_holds_the_cut_at_an_older_file() {
    for (damaged, base, left) in [(None, 5, vec![5, 6, 7]), (Some(5), 4, vec![4, 6, 7])] {
        let mut taker = taker().await;
        taker.core.refuses(Some(NoCut::NotApplied));
        for next in 4..=6 {
            taker.took_at(next).await;
        }
        taker.core.refuses(None);
        if let Some(damaged) = damaged {
            taker.flip(damaged, 20);
        }
        let donor = taker.node.status.donor.clone();
        donor.sent(1, 5, 5);
        taker.took_at(7).await;
        assert_eq!((taker.files().0, taker.base()), (left, base));
        donor.forget(1);
        taker.took_at(8).await;
        assert_eq!((taker.files().0, taker.base()), (vec![7, 8], 7));
        taker.server.abort();
    }
}

/// the peer has the file at 4 and is at 5: it needs slot 5, which a cut to 6 takes away. it passes that with its
/// next heartbeat
#[tokio::test]
async fn a_file_that_was_sent_holds_the_slots_that_its_peer_lacks() {
    let mut taker = taker().await;
    for next in [4, 6] {
        taker.took_at(next).await;
    }
    assert_eq!(taker.base(), 4);
    let donor = taker.node.status.donor.clone();
    donor.sent(1, 4, 5);
    taker.took_at(8).await;
    assert_eq!((taker.files().0, taker.base()), (vec![4, 6, 8], 4));
    assert_eq!(taker.known().1, Some(NoCut::Held));
    donor.heard(1, 8, Instant::now());
    taker.took_at(9).await;
    assert_eq!((taker.files().0, taker.base()), (vec![8, 9], 8));
    taker.server.abort();
}

/// a transfer failed on the own side, so the newest file can be gone: the next offer names what is there
#[tokio::test]
async fn a_failed_send_looks_at_the_files_again() {
    let mut taker = taker().await;
    for next in [4, 6] {
        taker.took_at(next).await;
    }
    std::fs::remove_file(taker.path(6)).unwrap();
    assert_eq!(taker.known().0, Some(6));
    taker.node.send.send(StoreRequest::LookAtFiles).unwrap();
    taker
        .until(|taker| (taker.known().0 == Some(4)).then_some(()))
        .await;
    taker.server.abort();
}

/// C8, *Peer*: one take for all who ask
#[tokio::test]
async fn a_peer_gets_a_take_when_this_log_has_what_it_lacks() {
    let mut taker = taker().await;
    let ask = async |taker: &Taker, lowest| {
        let (reply, begins) = oneshot::channel();
        let ask = StoreRequest::TakeForPeer { lowest, reply };
        taker.node.send.send(ask).unwrap();
        timeout(WAIT, begins).await.unwrap().unwrap()
    };
    assert!(!ask(&taker, 4).await, "the peer is not behind this log");
    assert!(taker.names().is_empty());
    assert!(ask(&taker, 3).await && ask(&taker, 3).await);
    taker
        .until(|taker| (taker.files().0 == [3]).then_some(()))
        .await;
    taker
        .until(|taker| (taker.ended()[0] == 1).then_some(()))
        .await;
    taker.server.abort();
}

async fn installs(taker: &Taker, file: basefile::BaseFile) -> oneshot::Receiver<bool> {
    uses(taker, file, Fit::Above)
}

/// whether the log begins at the file, or it is a kept one
fn uses(taker: &Taker, file: basefile::BaseFile, fit: Fit) -> oneshot::Receiver<bool> {
    let (reply, answer) = oneshot::channel();
    let used = asks_to_use(taker, file, fit);
    tokio::spawn(async move { reply.send(matches!(used.await, Ok(Used::Yes))) });
    answer
}

fn asks_to_use(taker: &Taker, file: basefile::BaseFile, fit: Fit) -> oneshot::Receiver<Used> {
    let (reply, answer) = oneshot::channel();
    let file = Box::new(file);
    let request = StoreRequest::Install { file, fit, reply };
    taker.node.send.send(request).unwrap();
    answer
}

/// the probe ends each flush at once
async fn recovers(taker: &mut Taker) {
    assert!(matches!(taker.node.event().await, StoreEvent::Recovering));
    let probe = taker.probe.clone();
    let flushes = async {
        loop {
            probe.rebuild_started.notified().await;
            probe.finish_rebuild.notify_one();
        }
    };
    tokio::select! {
        _ = taker.node.recovered() => {}
        () = flushes => {}
    }
}

/// the backend still has the marker of slot 2, just below the recovery cursor
async fn recovered_taker() -> Taker {
    let taker = taker().await;
    let prior = basefile::Prior {
        lineage: [2; 16],
        cursor: 3,
        next: 3,
    };
    taker.core.after_recovery(&taker.config, prior);
    let dir = &taker.config.wal_dir;
    let mut record = Record::load(dir).unwrap().unwrap();
    record.lineage = Some(prior.lineage);
    record.write(dir).unwrap();
    taker
}

/// C12: one flush of a backend that this node knows as its own, the file, and then the log from its slot on
#[tokio::test]
async fn a_base_file_of_a_peer_takes_the_place_of_log_and_backend() {
    let mut taker = recovered_taker().await;
    let file = TestFile {
        needed_from: Some(7),
        ..TestFile::counted(10, (9, 500), 10)
    };
    let answer = installs(&taker, file.publish(&taker.config)).await;
    recovers(&mut taker).await;
    assert!(timeout(WAIT, answer).await.unwrap().unwrap());
    assert_eq!((taker.base(), taker.probe.flushes()), (10, 1));
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 10]);
    let recorded = Record::load(&taker.config.wal_dir).unwrap().unwrap();
    // A9b: the dataset is that of the file
    assert_eq!((recorded.rebuild, recorded.needed_from), (false, Some(7)));
    assert_eq!(recorded.lineage, Some(files::LINEAGE));
    taker.took_at(12).await;
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 12]);
    // the next open begins with it like with a file of this node
    taker.probe.replace(1, None);
    taker.node.reopen(&taker.probe).await;
    taker.node.recovered().await;
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 12]);
    taker.server.abort();
}

/// ends the sessions at the place of the install where the actor does it, and asks for something behind that
async fn installs_with<T>(taker: &mut Taker, behind: impl FnOnce() -> T) -> T {
    let (probe, acl) = (taker.probe.clone(), taker.node.acl.clone());
    let send = taker.node.send.clone();
    let actor = async {
        probe.rebuild_started.notified().await;
        acl.sessions_end();
        send.send(StoreRequest::SessionsEnded).unwrap();
        probe.finish_rebuild.notify_one();
        behind()
    };
    tokio::join!(taker.node.recovered(), actor).1
}

/// C14: a backup that runs, and one that waits behind the install, end with a word and without a file. the next one
/// is of the new data
#[tokio::test]
async fn a_backup_does_not_outlive_an_install() {
    let mut taker = Taker::with(|_| {}).await;
    let dir = taker.config.wal_dir.join("backups");
    std::fs::create_dir(&dir).unwrap();
    let running = taker.ask_for(to_backup(&dir, "runs"));
    taker.reaches("PSYNC").await;
    let file = TestFile::counted(10, (9, 500), 10).publish(&taker.config);
    let answer = installs(&taker, file).await;
    let waiting = taker.ask_for(to_backup(&dir, "waits"));
    taker.open(0);
    assert!(matches!(taker.node.event().await, StoreEvent::Recovering));
    *taker.probe.gates.lock().unwrap() = None;
    let (reply, mut later) = oneshot::channel();
    let take = StoreRequest::Take(to_backup(&dir, "later"), reply);
    let send = taker.node.send.clone();
    installs_with(&mut taker, || send.send(take).unwrap()).await;
    assert!(timeout(WAIT, answer).await.unwrap().unwrap());
    for ended in [running, waiting] {
        let told = timeout(WAIT, ended).await.unwrap().unwrap();
        assert_eq!(told, crate::node::error_reply(crate::api::GIVEN_UP));
    }

    let told = taker.until(|_| later.try_recv().ok()).await;
    assert!(
        String::from_utf8_lossy(&told).contains("slot:10"),
        "{told:?}"
    );
    let files = std::fs::read_dir(&dir).unwrap().flatten();
    let files: Vec<_> = files.map(|file| file.file_name()).collect();
    assert_eq!(files, ["test-10-later.vrbackup"]);
    taker.server.abort();
}

/// a request that lies in the queue behind the install is of a session that has ended. it runs nothing on the new
/// data, where a script read would load its script, and the next session gets its answer
#[tokio::test]
async fn what_waits_behind_an_install_runs_nothing() {
    let mut taker = taker().await;
    let send = taker.node.send.clone();
    let asks = || {
        let (reply, fence) = oneshot::channel();
        let script = Some((Bytes::from_static(b"a-script"), Bytes::new()));
        let request = StoreRequest::Fence {
            open: None,
            script,
            read_generation: 0,
            reply,
        };
        send.send(request).unwrap();
        fence
    };
    let file = TestFile::counted(10, (9, 500), 10).publish(&taker.config);
    let answer = installs(&taker, file).await;
    let before = asks();
    assert!(matches!(taker.node.event().await, StoreEvent::Recovering));
    let after = installs_with(&mut taker, asks).await;
    assert!(timeout(WAIT, answer).await.unwrap().unwrap());
    let lookups = || {
        let commands = taker.probe.commands.lock().unwrap();
        commands.iter().filter(|c| c.ends_with(" a-script")).count()
    };
    assert!(timeout(WAIT, before).await.unwrap().is_err());
    let looked_up = lookups();
    // answered in its turn, whatever the backend of this test says to the script
    assert!(timeout(WAIT, after).await.unwrap().is_ok());
    assert_eq!((looked_up, lookups()), (0, 1));
    taker.server.abort();
}

/// the dataset has another marker than the file says: the log begins at the file by then, so nothing is left to build
/// from. the node keeps an empty backend and serves nothing (no_base_file)
#[tokio::test]
async fn a_marker_that_fails_after_the_base_leaves_a_node_that_waits() {
    let mut taker = recovered_taker().await;
    let state = format!("{MARKER_KEY},4 4,{VERIFIED_KEY},4 4");
    let file = TestFile {
        rdb: rdb_of("", [0, 10], &state),
        ..TestFile::counted(10, (9, 500), 10)
    };
    let answer = installs(&taker, file.publish(&taker.config)).await;
    assert!(matches!(taker.node.event().await, StoreEvent::Recovering));
    let waits = async { while !matches!(taker.node.event().await, StoreEvent::Waiting) {} };
    let probe = taker.probe.clone();
    tokio::join!(waits, async {
        for _ in 0..2 {
            probe.rebuild_started.notified().await;
            probe.finish_rebuild.notify_one();
        }
    });
    assert!(!timeout(WAIT, answer).await.unwrap().unwrap());
    assert_eq!((taker.base(), taker.files()), (10, (vec![], vec![10])));
    let record = Record::load(&taker.config.wal_dir).unwrap().unwrap();
    assert!(record.rebuild);
    assert_eq!(record.lineage, Some([2; 16]));
    assert_eq!(
        taker.node.status.held().backend,
        status::Backend::NoBaseFile
    );
    assert_eq!(read_counts(&taker.node.send).await.unwrap(), LOADING);
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 0]);
    taker.server.abort();
}

/// nothing is flushed for a file that is not whole. when the core does not take the file, the old log fills the
/// backend that is empty by then
#[tokio::test]
async fn an_install_that_fails_leaves_the_old_log() {
    for (damaged, flushes) in [(true, 0), (false, 1)] {
        let mut taker = taker().await;
        let file = TestFile::counted(10, (9, 500), 10).publish(&taker.config);
        if damaged {
            taker.flip(10, 20);
        } else {
            taker.core.refuses(Some(NoCut::NotApplied));
        }
        let answer = installs(&taker, file).await;
        recovers(&mut taker).await;
        assert!(!timeout(WAIT, answer).await.unwrap().unwrap());
        assert_eq!((taker.base(), taker.probe.flushes()), (0, flushes));
        assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 3]);
        taker.server.abort();
    }
}

/// what this backend is to the node now
fn stands(taker: &Taker) -> status::Backend {
    taker.node.status.held().backend
}

impl Taker {
    /// another process answers at the address, or the same one with another marker, and the store has judged it
    async fn meets(&mut self, run: usize, marker: Option<&'static str>, stands: status::Backend) {
        self.probe.replace(run, marker);
        self.node.reopen(&self.probe).await;
        self.stands(stands).await;
    }

    async fn stands(&mut self, wanted: status::Backend) {
        self.until(|taker| (stands(taker) == wanted).then_some(()))
            .await;
    }

    async fn stand(&mut self) -> Stand {
        let (reply, mut answer) = oneshot::channel();
        self.node.send.send(StoreRequest::Stands(reply)).unwrap();
        self.until(|_| answer.try_recv().ok()).await
    }

    /// a file of the log at this slot, as every node takes it
    fn file_at(&self, next: Slot) -> basefile::BaseFile {
        let mut file = TestFile::counted(next, (next - 1, 99 + next), next as usize);
        file.touches = super::take::touched_below(next);
        file.publish(&self.config)
    }

    async fn offered(&mut self, file: basefile::BaseFile, fit: Fit) -> Used {
        let mut answer = asks_to_use(self, file, fit);
        self.until(|_| answer.try_recv().ok()).await
    }

    async fn used(&mut self, mut answer: oneshot::Receiver<bool>) -> bool {
        let used = self.until(|_| answer.try_recv().ok()).await;
        self.node.send.send(StoreRequest::SessionsEnded).unwrap();
        used
    }

    /// a read by a script, as a session asks for it. an error when it was dropped
    fn reads(&self) -> oneshot::Receiver<Result<Fence, Bytes>> {
        let (reply, fence) = oneshot::channel();
        let request = StoreRequest::Fence {
            open: None,
            script: Some((Bytes::from_static(b"a-script"), Bytes::new())),
            read_generation: 0,
            reply,
        };
        self.node.send.send(request).unwrap();
        fence
    }
}

/// C12, log only: the backend of a store that waits gets no command before the table of C9 permits it by the new
/// base. a marker that is the one of the file is a proof, another one below the file is none
#[tokio::test]
async fn an_install_for_a_store_that_waits_moves_the_log_only() {
    use status::Backend::{Foreign, KeptAhead, KeptUnproved, Open};
    for (marker, before, after) in [
        ("pending", Foreign, Foreign),
        ("20 900", KeptAhead, KeptAhead),
        ("8 400", KeptAhead, KeptUnproved),
        ("9 500", KeptAhead, Open),
    ] {
        let mut taker = taker().await;
        taker.core.moves_alone(taker.node.acl.clone());
        taker.probe.finish_rebuild.notify_one();
        taker.meets(1, Some(marker), before).await;
        let changed = taker.probe.changes().len();
        let file = TestFile::counted(10, (9, 500), 10).publish(&taker.config);
        let answer = installs(&taker, file).await;
        assert!(taker.used(answer).await, "{marker}");
        assert_eq!((taker.base(), taker.known().0), (10, Some(10)), "{marker}");
        taker.stands(after).await;
        let built = after == Open;
        assert_eq!(taker.probe.flushes(), usize::from(built), "{marker}");
        match built {
            true => taker.took_at(12).await,
            false => assert_eq!(taker.probe.changes(), Vec::<String>::new(), "{changed}"),
        }
        taker.server.abort();
    }
}

/// the file is damaged after the node has checked it: nothing is flushed for it, though its marker is the one of the
/// backend
#[tokio::test]
async fn a_damaged_file_flushes_no_backend_that_waits() {
    let mut taker = taker().await;
    taker.core.moves_alone(taker.node.acl.clone());
    taker
        .meets(1, Some("9 500"), status::Backend::KeptAhead)
        .await;
    let file = TestFile::counted(10, (9, 500), 10).publish(&taker.config);
    taker.flip(10, 20);
    let answer = installs(&taker, file).await;
    assert!(taker.used(answer).await);
    taker.stands(status::Backend::NoBaseFile).await;
    assert_eq!((taker.base(), taker.probe.flushes()), (10, 0));
    taker.server.abort();
}

/// an own backend whose marker the log has not reached runs unconfirmed. its log begins at the file, and the slots up
/// to the marker confirm it: nothing is flushed, though the node lost a part of its log and all logs begin above it
#[tokio::test]
async fn an_own_backend_above_the_log_outlives_an_install() {
    for (marker, lives) in [("12 112", true), ("8 400", false)] {
        let mut taker = taker().await;
        taker.core.moves_alone(taker.node.acl.clone());
        taker.probe.set_marker(marker);
        taker.node.reopen(&taker.probe).await;
        let confirmed = |taker: &Taker| {
            let confirmed = &taker.node.status.backend_confirmed;
            confirmed.load(Ordering::Acquire)
        };
        taker.until(|taker| (!confirmed(taker)).then_some(())).await;
        let file = TestFile::counted(10, (9, 100), 10).publish(&taker.config);
        let answer = installs(&taker, file).await;
        let mut of_before = taker.reads();
        assert!(taker.used(answer).await, "{marker}");
        // all sessions end with the move of the log
        let mut of_after = taker.reads();
        let dropped = |read: &mut oneshot::Receiver<Result<Fence, Bytes>>| match read.try_recv() {
            Err(oneshot::error::TryRecvError::Empty) => None,
            read => Some(read.is_err()),
        };
        assert!(taker.until(|_| dropped(&mut of_before)).await);
        assert!(!taker.until(|_| dropped(&mut of_after)).await);
        assert_eq!((taker.base(), taker.probe.flushes()), (10, 0));
        if lives {
            taker.deliver(10..14);
            taker.until(|taker| confirmed(taker).then_some(())).await;
            // the one slot above the marker
            taker.reaches("INCR b").await;
        } else {
            taker.stands(status::Backend::KeptUnproved).await;
        }
        assert_eq!(taker.probe.flushes(), 0, "{marker}");
        taker.server.abort();
    }
}

/// C12, adopt: the log of a store that waits is cut by the files of a peer, and its backend gets no command. once an
/// operator has emptied that, the newest file fills it
#[tokio::test]
async fn a_store_that_waits_cuts_its_log_by_the_files_of_a_peer() {
    let mut taker = taker().await;
    taker.took_at(4).await;
    taker
        .meets(1, Some("pending"), status::Backend::Foreign)
        .await;
    taker.probe.changes();
    for (next, base) in [(6, 4), (8, 6), (10, 8)] {
        taker.deliver(next - 2..next);
        let answer = uses(&taker, taker.file_at(next), Fit::Within);
        assert!(taker.used(answer).await);
        assert_eq!((taker.base(), taker.known().0), (base, Some(next)));
        assert_eq!(taker.files().0, [base, next]);
        // the bytes of the log count from here on, and not from the first segment
        assert!(taker.node.status.bases.read().written.is_some());
    }
    assert_eq!(taker.probe.changes(), Vec::<String>::new());
    taker.probe.replace(2, None);
    taker.probe.finish_rebuild.notify_one();
    taker.took_at(12).await;
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 12]);
    taker.server.abort();
}

/// a node whose takes fail: a file of a peer cuts the log of the node and of the store, and the takes that failed
/// still count
#[tokio::test]
async fn a_store_that_runs_adopts_a_file_and_still_counts_its_failures() {
    let mut taker = taker().await;
    taker.took_at(4).await;
    taker.deliver(4..6);
    taker.node.status.bases.change(|known| known.failed = 3);
    taker
        .until(|taker| (*taker.probe.counts.lock().unwrap() == [0, 6]).then_some(()))
        .await;
    let answer = uses(&taker, taker.file_at(6), Fit::Within);
    assert!(taker.used(answer).await);
    taker
        .until(|taker| (taker.base() == 4 && taker.known().1.is_none()).then_some(()))
        .await;
    let (newest, _, failed, _) = taker.known();
    assert_eq!((newest, failed, taker.ended()[0]), (Some(6), 3, 1));
    // the log of the store begins there: an own process that comes back empty is built from that file
    taker.probe.replace(1, None);
    taker.node.reopen(&taker.probe).await;
    taker.node.recovered().await;
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 6]);
    taker.took_at(8).await;
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 8]);
    assert_eq!((taker.base(), taker.known().2), (6, 0));
    taker.server.abort();
}

/// C13: the fetch began while takes failed, and an own take ended before it. a connection that breaks makes the store
/// fold its log again from the table at its start: a transaction that watched a key below that start aborts here as on
/// every other node. the file of the own take can be lost by then, and the late one counts in its place
#[tokio::test]
async fn a_late_file_moves_nothing_back() {
    for lost in [false, true] {
        let mut taker = taker().await;
        taker.took_at(4).await;
        taker.took_at(8).await;
        if lost {
            std::fs::remove_file(taker.path(8)).unwrap();
            taker.node.send.send(StoreRequest::LookAtFiles).unwrap();
            taker
                .until(|taker| (taker.known().0 == Some(4)).then_some(()))
                .await;
        }
        let newest = if lost { 6 } else { 8 };
        let late = taker.file_at(6);
        let used = taker.offered(late, Fit::Within).await;
        // an adoption goes on behind its answer
        while taker.stand().await == Stand::Takes {}
        taker
            .until(|taker| (taker.known().0 == Some(newest)).then_some(()))
            .await;

        taker.node.reopen(&taker.probe).await;
        taker.node.recovered().await;
        taker.deliver_watching(8, 7, 6);
        taker.deliver_watching(9, 5, 6);
        taker.node.applied(8..10).await;
        assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 9]);
        assert!(matches!(used, Used::Passed));
        taker.took_at(12).await;
        assert_eq!(taker.files().0, [newest, 12]);

        // it was above the log when the node judged it
        let flushes = taker.probe.flushes();
        let passed = taker.file_at(12);
        let passed = taker.offered(passed, Fit::Above).await;
        assert!(matches!(passed, Used::Passed));
        assert_eq!(taker.probe.flushes(), flushes);
        taker.server.abort();
    }
}

/// C11, LL5: a take can begin while a file comes, and the backend can be behind it. the file waits for both, and then it
/// cuts the log
#[tokio::test]
async fn a_file_waits_for_a_take_and_for_its_slot() {
    let mut taker = Taker::with(|_| {}).await;
    let [mut file, ahead] = [5, 9].map(|next| taker.file_at(next));
    assert_eq!(taker.stand().await, Stand::Runs);
    let ahead = taker.offered(ahead, Fit::Within).await;
    assert!(matches!(ahead, Used::Later(_)));
    let take = taker.ask_for(TakeTo::Keep);
    taker.reaches("PSYNC").await;
    taker.open(0);
    taker.deliver(3..5);
    taker.node.applied(3..5).await;
    assert_eq!(taker.stand().await, Stand::Takes);
    let Used::Later(later) = taker.offered(file, Fit::Within).await else {
        panic!("a take is under way")
    };
    file = *later;
    taker.open(1);
    assert_eq!(taker.told(take).await, ":3\r\n");
    // the take has found the file beside its own, and only an adoption makes the log of the store begin at it
    assert_eq!((taker.base(), taker.known().0), (3, Some(5)));
    let older = taker.file_at(4);
    let older = taker.offered(older, Fit::Within).await;
    assert!(matches!(older, Used::Passed));
    let answer = uses(&taker, file, Fit::Within);
    assert!(taker.used(answer).await);
    while taker.stand().await == Stand::Takes {}
    let again = taker.file_at(5);
    let again = taker.offered(again, Fit::Within).await;
    assert!(matches!(again, Used::Passed));
    assert_eq!((taker.base(), taker.ended()[0]), (4, 1));
    taker.server.abort();
}

/// LL2, C10: the proof of the feed is for the backend of this node. one that it did not build, whatever is in it, keeps
/// no log of it. beside its own one it cuts nothing without the proof, and one that gives no answer can be its own
#[tokio::test]
async fn a_store_that_waits_beside_a_backend_of_others_cuts_without_a_proof() {
    use status::Backend::{Foreign, KeptAhead, KeptOther};
    for (run, marker, before, recorded, answers, cuts) in [
        (1, "pending", Foreign, true, true, true),
        (1, "20 900", KeptAhead, true, true, true),
        (0, "2 900", KeptOther, true, true, false),
        (1, "pending", Foreign, true, false, true),
        (1, "20 900", KeptAhead, true, false, false),
        (1, "20 900", KeptAhead, false, false, true),
    ] {
        let timing = if answers { TEST_TIMING } else { SILENT };
        let mut taker = taker_in(timing, FAR, 0).await;
        taker.took_at(4).await;
        taker.meets(run, Some(marker), before).await;
        let wal_dir = &taker.config.wal_dir;
        std::fs::remove_file(wal_dir.join("feed.proof")).unwrap();
        if !recorded {
            std::fs::remove_file(wal_dir.join("backend.run_id")).unwrap();
        }
        taker.probe.changes();
        taker.probe.silent.store(!answers, Ordering::Relaxed);
        let mut kept = vec![4];
        for next in [6, 8, 10, 12] {
            taker.deliver(next - 2..next);
            let answer = uses(&taker, taker.file_at(next), Fit::Within);
            assert!(taker.used(answer).await);
            kept.push(next);
            let (base, why) = match cuts {
                true => {
                    kept = kept.split_off(kept.len() - 2);
                    (next - 2, None)
                }
                false => (0, Some(NoCut::NoFeedProof)),
            };
            let case = format!("{marker} {recorded} {answers}");
            assert_eq!((taker.base(), taker.known().1), (base, why), "{case}");
            assert_eq!(taker.files().0, kept, "{case}");
        }
        assert_eq!(taker.probe.changes(), Vec::<String>::new(), "{marker}");
        assert!(!answers || stands(&taker) == before);
        taker.server.abort();
    }
}

/// the process ended between the flush and the new base, and the old files are lost. no file of the log can fill the
/// backend, so the log moves to the recorded one, and that fills it without another flush
#[tokio::test]
async fn a_stop_behind_the_flush_with_no_old_file_goes_on_from_the_new_one() {
    let mut taker = taker().await;
    taker.took_at(3).await;
    taker.took_at(4).await;
    taker.took_at(5).await;
    assert_eq!(taker.base(), 4);
    for next in [4, 5] {
        std::fs::remove_file(taker.path(next)).unwrap();
    }
    taker.core.moves_alone(taker.node.acl.clone());
    taker.meets(1, None, status::Backend::NoBaseFile).await;
    let file = TestFile::counted(10, (9, 500), 10).publish(&taker.config);
    let answer = installs(&taker, file).await;
    assert!(taker.used(answer).await);
    taker.took_at(12).await;
    assert_eq!((taker.base(), taker.probe.flushes()), (10, 0));
    assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 12]);
    taker.server.abort();
}
