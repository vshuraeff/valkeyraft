//! the cut of the log to a base file, the room for one, and the takes that a store begins by itself (decisions
//! C8). entry s of the log has the t_eff 100 + s, and the core of the tests ends one that is cut with another

use super::take::Taker;
use super::*;
use crate::basefile::BaseFile;
use crate::status::NoCut;

/// takes nothing by itself in a test
pub(super) const FAR: u64 = 1 << 30;
/// the checksum of the meta in the tail, for `Taker::flip`: a look at the names shows this damage already, and at
/// other places only a reading of all bytes does
const SHOWN_BY_THE_TAIL: i64 = -33;

pub(super) async fn taker() -> Taker {
    taker_with(FAR, 0).await
}

async fn taker_with(every_slots: u64, min_interval_s: u64) -> Taker {
    taker_in(TEST_TIMING, every_slots, min_interval_s).await
}

pub(super) async fn taker_in(timing: Timing, every_slots: u64, min_interval_s: u64) -> Taker {
    let taker = Taker::with_timing(timing, |config| {
        config.lifecycle.base_every_slots = every_slots;
        config.lifecycle.base_max_slots = every_slots;
        config.lifecycle.base_min_interval_s = min_interval_s;
    });
    let taker = taker.await;
    std::fs::create_dir(taker.config.wal_dir.join("backups")).unwrap();
    *taker.probe.gates.lock().unwrap() = None;
    taker
}

impl Taker {
    /// the node goes on, its log is synced when the store asks, until this is so
    pub(super) async fn until<T>(&mut self, mut done: impl FnMut(&Self) -> Option<T>) -> T {
        let deadline = Instant::now() + WAIT;
        loop {
            if let Some(done) = done(self) {
                return done;
            }
            assert!(Instant::now() < deadline, "it does not come");
            let event = timeout(Duration::from_millis(5), self.node.events.recv()).await;
            if let Ok(Some(StoreEvent::SyncLog(synced))) = event {
                synced.send(()).unwrap();
            }
        }
    }

    async fn reaches_slot(&mut self, next: Slot) {
        let from = self.core.look(&[]).cursor;
        if from == next {
            return;
        }
        self.deliver(from..next);
        loop {
            match self.node.event().await {
                StoreEvent::Applied { slot, .. } if slot + 1 == next => return,
                StoreEvent::SyncLog(synced) => synced.send(()).unwrap(),
                StoreEvent::Applied { .. } => {}
                _ => panic!("an event that is not of a store that runs"),
            }
        }
    }

    pub(super) async fn told(&mut self, mut take: oneshot::Receiver<Bytes>) -> String {
        let told = self.until(|_| take.try_recv().ok()).await;
        String::from_utf8(told.to_vec()).unwrap()
    }

    /// the log reaches this slot, and a file of it is taken
    async fn takes_at(&mut self, next: Slot) -> String {
        self.reaches_slot(next).await;
        let take = self.ask_for(TakeTo::Keep);
        self.told(take).await
    }

    pub(super) async fn took_at(&mut self, next: Slot) {
        assert_eq!(self.takes_at(next).await, format!(":{next}\r\n"));
    }

    pub(super) fn base(&self) -> Slot {
        self.core.look(&[]).base
    }

    /// slots of the kept files, and of the bad one
    pub(super) fn files(&self) -> (Vec<Slot>, Vec<Slot>) {
        let mut names = self.names();
        names.sort();
        let slots = |end: &str| {
            let stems = names.iter().filter_map(|name| name.strip_suffix(end));
            stems.map(|stem| stem.parse().unwrap()).collect()
        };
        (slots(".vrbase"), slots(".bad"))
    }

    pub(super) fn path(&self, next: Slot) -> std::path::PathBuf {
        self.config.base_dir().join(format!("{next:020}.vrbase"))
    }

    /// one bit of this byte is another one, counted from the end below 0
    pub(super) fn flip(&self, next: Slot, at: i64) {
        let mut bytes = std::fs::read(self.path(next)).unwrap();
        let at = at.rem_euclid(bytes.len() as i64) as usize;
        bytes[at] ^= 1;
        std::fs::write(self.path(next), bytes).unwrap();
    }

    /// `base_dir` is a volume of so many bytes
    fn has_room(&self, bytes: u64) {
        let bases = &self.node.status.bases;
        bases.change(|known| known.volume = Some(bytes));
    }

    pub(super) fn known(&self) -> (Option<Slot>, Option<NoCut>, u32, u64) {
        let known = self.node.status.bases.read();
        let newest = known.newest.map(|file| file.next);
        (newest, known.no_cut, known.failed, known.tight)
    }
}

/// with the base at 4, a good file at 4, one at 5 with a wrong byte in its RDB, and a new one at
/// 6, the file at 5 goes, the one at 4 stays and so does the base. with the next good file the base goes on. the
/// same for damage that a listing sees already
#[tokio::test]
async fn the_log_is_cut_to_the_older_of_two_files_that_were_read() {
    for damaged in [20, SHOWN_BY_THE_TAIL] {
        let mut taker = taker().await;
        taker.took_at(4).await;
        assert_eq!(taker.known(), (Some(4), Some(NoCut::OneFile), 0, 0));
        assert!(taker.core.cuts().is_empty());
        taker.took_at(5).await;
        assert_eq!((taker.base(), taker.known().1), (4, None));

        taker.flip(5, damaged);
        taker.took_at(6).await;
        assert_eq!((taker.files(), taker.base()), ((vec![4, 6], vec![5]), 4));
        taker.took_at(8).await;
        assert_eq!((taker.files(), taker.base()), ((vec![6, 8], vec![5]), 6));
        // each one with the t_eff of its file
        assert_eq!(taker.core.cuts(), [(4, 103), (4, 103), (6, 105)]);
        assert_eq!(taker.node.status.bases.read().set_aside, 1);

        // the backend can be built from what is left
        taker.probe.replace(1, None);
        taker.probe.commands.lock().unwrap().clear();
        taker.node.reopen(&taker.probe).await;
        taker.node.recovered().await;
        assert_eq!(*taker.probe.counts.lock().unwrap(), [0, 8]);
        taker.server.abort();
    }
}

/// a file of another history is no second one, whatever its bytes say, and no file with its value comes back
#[tokio::test]
async fn a_file_with_another_t_eff_than_the_log_counts_for_nothing() {
    let mut taker = taker().await;
    taker.took_at(4).await;
    files::TestFile::counted(5, (4, 900), 5).publish(&taker.config);
    taker.took_at(6).await;
    assert_eq!((taker.files(), taker.base()), ((vec![4, 6], vec![5]), 4));
    let (dir, _) = taker.core.look(&[]).bases.unwrap();
    assert_eq!(dir.refused().unwrap().len(), 1);
    taker.server.abort();
}

/// nothing goes while the log keeps its slots, neither below the new file nor below the one beside it
#[tokio::test]
async fn without_the_cut_every_file_stays() {
    for why in [NoCut::NoFeedProof, NoCut::OtherHistory, NoCut::NotApplied] {
        let mut taker = taker().await;
        taker.took_at(4).await;
        taker.took_at(5).await;
        taker.reaches_slot(7).await;
        let take = taker.ask_for(TakeTo::Keep);
        if why == NoCut::NoFeedProof {
            // the take has begun with it
            let done = timeout(WAIT, taker.node.sync_request()).await.unwrap();
            std::fs::remove_file(taker.config.wal_dir.join("feed.proof")).unwrap();
            done.send(()).unwrap();
        } else {
            taker.core.refuses(Some(why));
        }
        assert_eq!(taker.told(take).await, ":7\r\n");
        assert_eq!((taker.files(), taker.base()), ((vec![4, 5, 7], vec![]), 4));
        assert_eq!(taker.known(), (Some(7), Some(why), 0, 0));
        taker.server.abort();
    }
}

/// a recovery ends the wait for the cut. the file is there, who asked for it hears so, and the next one brings
/// the cut
#[tokio::test]
async fn a_recovery_leaves_the_cut_to_the_next_file() {
    let mut taker = taker().await;
    taker.took_at(4).await;
    taker.reaches_slot(5).await;
    taker.core.hangs(true);
    let take = taker.ask_for(TakeTo::Keep);
    taker
        .until(|taker| (!taker.core.cuts().is_empty()).then_some(()))
        .await;
    taker.node.reopen(&taker.probe).await;
    taker.node.recovered().await;
    assert_eq!(taker.told(take).await, ":5\r\n");
    assert_eq!((taker.files(), taker.base()), ((vec![4, 5], vec![]), 0));
    assert_eq!(taker.ended(), [2, 0, 0]);
    taker.core.hangs(false);
    taker.took_at(6).await;
    assert_eq!((taker.files(), taker.base()), ((vec![5, 6], vec![]), 5));
    taker.server.abort();
}

/// C8, Room: the older one of two files goes for the third, after a cut to the newest one
#[tokio::test]
async fn without_room_the_older_file_goes_first() {
    let mut taker = taker().await;
    taker.took_at(4).await;
    let size = std::fs::metadata(taker.path(4)).unwrap().len();
    // for two files and a half
    taker.has_room(size * 5 / 2);
    taker.took_at(5).await;
    assert_eq!(taker.known().3, 0);
    taker.took_at(6).await;
    assert_eq!((taker.files(), taker.base()), ((vec![5, 6], vec![]), 5));
    // once for the room, once beside the new file
    assert_eq!(taker.core.cuts(), [(4, 103), (5, 104), (5, 104)]);
    assert_eq!(taker.known(), (Some(6), None, 0, 1));

    // a stop between the cut and the removal: the log begins at 6, and the file at 5 is still there
    taker.core.cut(6, Some(105));
    taker.took_at(7).await;
    assert_eq!((taker.files(), taker.base()), ((vec![6, 7], vec![]), 6));
    assert_eq!(taker.core.cuts().len(), 4, "that needs no cut of its own");
    assert_eq!(taker.known().3, 2);

    // the actor keeps the log, so the file stays and the take fails
    taker.core.refuses(Some(NoCut::OtherHistory));
    let told = taker.takes_at(8).await;
    assert!(
        told.contains("the log cannot be cut for it: other_history"),
        "{told}"
    );
    assert_eq!((taker.files(), taker.base()), ((vec![6, 7], vec![]), 6));
    taker.core.refuses(None);

    // the newest one is damaged: the other one is the only way back
    taker.flip(7, 20);
    let told = taker.takes_at(8).await;
    assert!(
        told.contains("the newest base file, of slot 7, is damaged"),
        "{told}"
    );
    assert_eq!((taker.files(), taker.base()), ((vec![6], vec![7]), 6));
    assert_eq!(taker.known(), (Some(6), Some(NoCut::OtherHistory), 2, 2));
    taker.server.abort();
}

/// C8, Room: a stop behind the name of the third file leaves three of them, and the newest one is damaged after that.
/// the attempt that finds it takes nothing away, however it finds it: by all bytes, or by the tail as it looks for
/// the files. the next one has another newest file
#[tokio::test]
async fn without_room_a_damaged_newest_file_ends_the_attempt() {
    for damaged in [20, SHOWN_BY_THE_TAIL] {
        let mut taker = taker().await;
        taker.took_at(4).await;
        taker.took_at(5).await;
        taker.core.refuses(Some(NoCut::NotApplied));
        taker.took_at(6).await;
        taker.core.refuses(None);
        assert_eq!((taker.files(), taker.base()), ((vec![4, 5, 6], vec![]), 4));
        // what a new process knows of them it has from its open
        let bases = &taker.node.status.bases;
        bases.change(|known| known.newest_is(None));
        taker.node.reopen(&taker.probe).await;
        taker.node.recovered().await;
        let cuts = taker.core.cuts();
        let size = std::fs::metadata(taker.path(6)).unwrap().len();
        taker.has_room(size * 7 / 2);

        taker.flip(6, damaged);
        let told = taker.takes_at(8).await;
        assert!(told.contains("of slot 6, is damaged"), "{told}");
        assert_eq!((taker.files(), taker.base()), ((vec![4, 5], vec![6]), 4));
        assert_eq!(taker.core.cuts(), cuts);
        assert_eq!((taker.known().0, taker.known().2), (Some(5), 1));

        taker.took_at(8).await;
        assert_eq!((taker.files(), taker.base()), ((vec![5, 8], vec![6]), 5));
        taker.server.abort();
    }
}

/// one file is never given up for the next one
#[tokio::test]
async fn with_room_for_one_file_the_takes_fail() {
    let mut taker = taker().await;
    taker.took_at(4).await;
    let size = std::fs::metadata(taker.path(4)).unwrap().len();
    taker.has_room(size * 3 / 2);
    for failed in 1..=3 {
        let told = taker.takes_at(5).await;
        assert!(told.starts_with("-ERR no base file: no room: "), "{told}");
        assert_eq!(taker.known(), (Some(4), Some(NoCut::OneFile), failed, 0));
    }
    assert_eq!((taker.files(), taker.base()), ((vec![4], vec![]), 0));
    taker.server.abort();
}

/// C14: the file of an operator leaves the kept files and the log as they were, unless a take of the schedule was
/// due when its hold began
#[tokio::test]
async fn a_backup_does_not_move_the_cut() {
    let mut taker = taker_with(6, 3600).await;
    taker.took_at(4).await;
    taker.took_at(5).await;
    let backups = taker.config.wal_dir.join("backups");
    let backup = |label: &str| to_backup(&backups, label);
    let mut made = Vec::new();
    for (next, label) in [(6, "a"), (7, "b")] {
        taker.reaches_slot(next).await;
        let take = taker.ask_for(backup(label));
        let told = taker.told(take).await;
        assert!(told.contains(&format!("\r\nslot:{next}\r\n")), "{told}");
        assert_eq!((taker.files(), taker.base()), ((vec![4, 5], vec![]), 4));
        made.push(format!("test-{next}-{label}.vrbackup"));
    }
    assert_eq!(taker.core.cuts().len(), 1);
    for (name, next) in made.iter().zip([6, 7]) {
        let file = BaseFile::open(&backups.join(name)).unwrap();
        assert_eq!(file.meta().next, next);
    }
    // the same label at the same slot
    let take = taker.ask_for(backup("b"));
    let told = taker.told(take).await;
    assert!(
        told.contains("test-7-b.vrbackup is there already"),
        "{told}"
    );
    // nor does it make room for itself in base_dir
    let size = std::fs::metadata(taker.path(5)).unwrap().len();
    taker.has_room(size * 5 / 2);
    let empty = taker.config.wal_dir.join("empty");
    std::fs::create_dir(&empty).unwrap();
    let take = taker.ask_for(to_backup(&empty, "c"));
    let told = taker.told(take).await;
    assert!(told.starts_with("-ERR no backup: no room: "), "{told}");
    // the key and no path
    assert!(told.contains(" base_dir, "), "{told}");
    assert!(!told.contains('/'), "{told}");
    assert_eq!((taker.files(), taker.base()), ((vec![4, 5], vec![]), 4));
    assert_eq!((taker.core.cuts().len(), taker.known().2), (1, 0));
    made.sort();
    let mut there: Vec<_> = std::fs::read_dir(&backups).unwrap().flatten().collect();
    there.sort_by_key(std::fs::DirEntry::file_name);
    assert!(
        there
            .iter()
            .map(|file| file.file_name().into_string().unwrap())
            .eq(made)
    );
    taker.server.abort();

    // the first try finds a moved offset. the log grows behind it, and the second one takes a file that is due
    let mut taker = taker_with(6, 0).await;
    taker.took_at(4).await;
    taker.took_at(5).await;
    // the last take ran so long
    let took = taker.node.status.bases.read().took.unwrap();
    sleep(took).await;
    taker.probe.commands.lock().unwrap().clear();
    taker.probe.pings.store(1, Ordering::Relaxed);
    let dir = taker.config.wal_dir.join("backups");
    let take = taker.ask_for(to_backup(&dir, "due"));
    taker.reaches("PSYNC").await;
    taker.deliver(5..12);
    let told = taker.told(take).await;
    assert!(told.contains("\r\nslot:12\r\n"), "{told}");
    assert_eq!((taker.files(), taker.base()), ((vec![5, 12], vec![]), 5));
    assert!(dir.join("test-12-due.vrbackup").exists());
    taker.server.abort();
}

/// C14: in the pause after a failed take no take of the threshold is due, so a backup in it leaves the kept files and
/// the log. it shows that a take works again, and the schedule takes its own file behind it
#[tokio::test]
async fn a_backup_in_the_pause_after_a_failed_take_is_no_kept_file() {
    let timing = Timing {
        take_pause: Duration::from_secs(3600),
        ..TEST_TIMING
    };
    let mut taker = taker_in(timing, 6, 0).await;
    taker.took_at(4).await;
    taker.took_at(5).await;
    let size = std::fs::metadata(taker.path(5)).unwrap().len();
    taker.has_room(size * 5 / 2);
    taker.core.refuses(Some(NoCut::NotApplied));
    taker.reaches_slot(11).await;
    taker
        .until(|taker| (taker.known().2 == 1).then_some(()))
        .await;
    taker.has_room(size * 9);
    taker.core.refuses(None);

    let backups = taker.config.wal_dir.join("backups");
    let backup = taker.ask_for(to_backup(&backups, "paused"));
    let told = taker.told(backup).await;
    assert!(told.contains("\r\nslot:11\r\n"), "{told}");
    // the two files, the backup, and the one of the schedule: a backup that is a kept file leaves none due
    taker
        .until(|taker| (taker.ended()[0] == 4 && taker.files().0 == [5, 11]).then_some(()))
        .await;
    assert_eq!((taker.base(), taker.known().2), (5, 0));
    taker.server.abort();
}

/// C8, When: at the threshold and not below it, on a node without `debug_faults`. never twice in an interval
#[tokio::test]
async fn a_store_takes_a_file_when_so_many_slots_lie_above_the_last_one() {
    let mut taker = taker_with(10, 0).await;
    assert!(!taker.config.debug_faults);
    taker.reaches_slot(9).await;
    sleep(Duration::from_millis(50)).await;
    assert!(taker.names().is_empty());
    for next in [10, 20, 30, 40] {
        taker.reaches_slot(next).await;
        taker
            .until(|taker| (taker.ended()[0] == next / 10).then_some(()))
            .await;
        assert_eq!(taker.known().0, Some(next));
    }
    taker
        .until(|taker| (taker.files() == (vec![30, 40], vec![])).then_some(()))
        .await;
    assert_eq!(taker.base(), 30);
    taker.server.abort();

    let mut taker = taker_with(10, 3600).await;
    taker.reaches_slot(10).await;
    taker
        .until(|taker| (taker.ended()[0] == 1).then_some(()))
        .await;
    taker.reaches_slot(60).await;
    sleep(Duration::from_millis(100)).await;
    assert_eq!(taker.ended(), [1, 0, 0]);
    taker.server.abort();
}

/// the bytes of the WAL count beside the slots
#[tokio::test]
async fn a_store_takes_a_file_when_so_many_bytes_of_wal_lie_above_the_last_one() {
    let taker = Taker::with(|config| {
        config.lifecycle.base_every_bytes = 1 << 20;
        config.lifecycle.base_min_interval_s = 0;
    });
    let mut taker = taker.await;
    *taker.probe.gates.lock().unwrap() = None;
    taker.reaches_slot(4).await;
    let written = &taker.node.status.clone().wal_written;
    written.add((1 << 20) - 4096);
    taker.reaches_slot(5).await;
    sleep(Duration::from_millis(50)).await;
    assert!(taker.names().is_empty());
    written.add(4096);
    taker.reaches_slot(6).await;
    taker
        .until(|taker| (taker.ended()[0] == 1).then_some(()))
        .await;
    // what lay below the hold is below the file
    taker.reaches_slot(7).await;
    sleep(Duration::from_millis(50)).await;
    assert_eq!(taker.ended(), [1, 0, 0]);
    taker.server.abort();
}

/// C8, step 7: the pause after a failed take doubles, and the first take that works ends the row
#[tokio::test]
async fn a_failed_take_is_tried_again_after_a_pause_that_doubles() {
    let mut taker = taker_with(10, 0).await;
    let used = &taker.probe.clone().used_memory;
    let before = used.swap(1 << 60, Ordering::Relaxed);
    let begun = Instant::now();
    taker.reaches_slot(10).await;
    taker
        .until(|taker| (taker.known().2 >= 4).then_some(()))
        .await;
    // 20 + 40 + 80 ms lie between the first four
    assert!(
        begun.elapsed() >= Duration::from_millis(140),
        "{:?}",
        begun.elapsed()
    );
    assert!(taker.names().is_empty());
    used.store(before, Ordering::Relaxed);
    taker.until(|taker| taker.known().1).await;
    assert_eq!(taker.known(), (Some(10), Some(NoCut::OneFile), 0, 0));
    taker.server.abort();
}

/// C8, No file: a log that begins above slot 0 and no good file is no state to wait in, whatever the thresholds
#[tokio::test]
async fn a_missing_file_is_taken_at_once() {
    let mut taker = taker_with(FAR, 3600).await;
    taker.took_at(4).await;
    let size = std::fs::metadata(taker.path(4)).unwrap().len();
    taker.took_at(5).await;
    assert_eq!(taker.base(), 4);
    // both are damaged, and only a use finds it: without room the newest one is read first
    taker.has_room(size * 5 / 2);
    taker.node.status.bases.change(|known| known.first_slot = 4);
    for next in [4, 5] {
        taker.flip(next, 20);
    }
    let told = taker.takes_at(6).await;
    assert!(told.contains("is damaged"), "{told}");
    assert_eq!(taker.files(), (vec![4], vec![5]));
    taker.has_room(size * 9);
    // beside the file at 6 the one at 4 is read. now one good file is there, and none is missing
    taker.took_at(6).await;
    assert_eq!(taker.files(), (vec![6], vec![4]));
    assert_eq!(taker.base(), 4);
    std::fs::remove_file(taker.path(6)).unwrap();
    // an open finds that nothing is there. the store goes on in its backend, whose log it has
    taker
        .node
        .status
        .bases
        .change(|known| known.newest_is(None));
    taker.reaches_slot(7).await;
    taker
        .until(|taker| (taker.files().0 == [7]).then_some(()))
        .await;
    taker.server.abort();
}
