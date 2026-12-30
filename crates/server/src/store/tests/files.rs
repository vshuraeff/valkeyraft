//! the core and the base files beside a store that has no node, and what an open does with them

use valkeyraft_core::config::ConfigBase;
use valkeyraft_proto::Lineage;

use super::*;
use crate::basefile::{BaseMeta, Origin, WalState};
use crate::status::NoCut;

pub(super) const LINEAGE: Lineage = [7; 16];

struct Decided {
    base: Slot,
    base_t_eff: Option<u64>,
    /// the slot of the first value
    first: Slot,
    values: Vec<(Value, Option<bool>)>,
    /// decided after the last answer about the log and before the store has a start
    late: Vec<Delivery>,
    /// the store takes slots
    serves: bool,
    /// the cuts that the store asked for
    cuts: Vec<(Slot, u64)>,
    /// the answer to the next ones
    refuses: Option<NoCut>,
    /// they get none before a recovery
    hangs: bool,
    /// an install moves this log, ends these sessions, and the store has emptied nothing for it
    alone: Option<Arc<Acl>>,
    bases: Option<Arc<BaseDir>>,
}

/// the decided log, which answers a store as the node does
#[derive(Clone)]
pub(super) struct Core(Arc<Mutex<Decided>>);

/// a log that begins at this slot, with these items. nothing below it was an entry
pub(super) fn log_of(start: Slot, deliveries: impl IntoIterator<Item = Delivery>) -> Core {
    let core = Core(Arc::new(Mutex::new(Decided {
        base: start,
        base_t_eff: Some(0),
        first: start,
        values: Vec::new(),
        late: Vec::new(),
        serves: false,
        cuts: Vec::new(),
        refuses: None,
        hangs: false,
        alone: None,
        bases: None,
    })));
    for delivery in deliveries {
        core.0.lock().unwrap().learn(&delivery);
    }
    core
}

impl Decided {
    fn cursor(&self) -> Slot {
        self.first + self.values.len() as Slot
    }

    fn learn(&mut self, delivery: &Delivery) {
        if delivery.slot == self.cursor() {
            let value = (delivery.value.clone(), delivery.reply_resp3);
            self.values.push(value);
        }
    }

    /// from this slot on
    fn deliveries(&self, from: Slot) -> Vec<Delivery> {
        let slots = (self.first..)
            .zip(&self.values)
            .skip_while(|(slot, _)| *slot < from);
        let deliveries = slots.map(|(slot, (value, reply_resp3))| Delivery {
            slot,
            value: value.clone(),
            reply_resp3: *reply_resp3,
            boundary: None,
            registration: None,
        });
        deliveries.collect()
    }
}

impl Core {
    pub(super) fn after_recovery(&self, config: &Config, prior: basefile::Prior) {
        let mut dir = BaseDir::open(&config.base_dir(), WalState::WithLineage).unwrap();
        dir.prior.push(prior);
        self.0.lock().unwrap().bases = Some(Arc::new(dir));
    }

    /// the base moves, with the t_eff below it
    pub(super) fn cut(&self, base: Slot, t_eff: Option<u64>) {
        let mut decided = self.0.lock().unwrap();
        assert!((decided.first..=decided.cursor()).contains(&base));
        (decided.base, decided.base_t_eff) = (base, t_eff);
    }

    pub(super) fn cuts(&self) -> Vec<(Slot, u64)> {
        self.0.lock().unwrap().cuts.clone()
    }

    pub(super) fn refuses(&self, why: Option<NoCut>) {
        self.0.lock().unwrap().refuses = why;
    }

    pub(super) fn hangs(&self, hangs: bool) {
        self.0.lock().unwrap().hangs = hangs;
    }

    pub(super) fn moves_alone(&self, acl: Arc<Acl>) {
        self.0.lock().unwrap().alone = Some(acl);
    }

    /// the next start finds these slots in the log, and no answer before it has them
    pub(super) fn decides_late(&self, deliveries: impl IntoIterator<Item = Delivery>) {
        self.0.lock().unwrap().late.extend(deliveries);
    }

    pub(super) fn look(&self, slots: &[Slot]) -> CoreLog {
        let decided = self.0.lock().unwrap();
        let mut latest = 0;
        let mut at = BTreeMap::new();
        for delivery in decided.deliveries(decided.base) {
            let entry = matches!(delivery.value, Value::Entry(_));
            if let Value::Entry(entry) = &delivery.value {
                latest = latest.max(entry.ts_ms);
            }
            if slots.contains(&delivery.slot) {
                at.insert(delivery.slot, (entry, latest));
            }
        }
        CoreLog {
            base: decided.base,
            base_t_eff: decided.base_t_eff,
            cursor: decided.cursor(),
            at,
            bases: decided.bases.clone().map(|dir| (dir, LINEAGE)),
        }
    }

    /// the slots come to the store only when it has a start
    pub(super) fn takes(&self, deliveries: Vec<Delivery>) -> Vec<Delivery> {
        let mut decided = self.0.lock().unwrap();
        deliveries.iter().for_each(|d| decided.learn(d));
        if decided.serves {
            return deliveries;
        }
        for registration in deliveries.into_iter().filter_map(|d| d.registration) {
            registration.fail();
        }
        Vec::new()
    }

    /// answers what the store asks of the core, and passes the rest on
    pub(super) fn answers(
        &self,
        config: &Config,
        events: mpsc::UnboundedSender<StoreEvent>,
    ) -> mpsc::UnboundedSender<StoreEvent> {
        let (store, mut said) = mpsc::unbounded_channel();
        let core = self.clone();
        let (dir, wal_dir) = (config.base_dir(), config.wal_dir.clone());
        tokio::spawn(async move {
            let mut unanswered = Vec::new();
            loop {
                // an actor that has left hears and answers nothing
                let event = tokio::select! {
                    biased;
                    () = events.closed() => break,
                    event = said.recv() => event,
                };
                let Some(event) = event else { break };
                let event = match event {
                    StoreEvent::Look { slots, reply } => {
                        if dir.exists() && core.0.lock().unwrap().bases.is_none() {
                            let bases = BaseDir::open(&dir, WalState::WithLineage).unwrap();
                            core.0.lock().unwrap().bases = Some(Arc::new(bases));
                        }
                        let _ = reply.send(core.look(&slots));
                        continue;
                    }
                    StoreEvent::Started { next, log, .. } => {
                        let mut decided = core.0.lock().unwrap();
                        let late = std::mem::take(&mut decided.late);
                        late.iter().for_each(|delivery| decided.learn(delivery));
                        assert!((decided.base..=decided.cursor()).contains(&next));
                        decided.serves = true;
                        let _ = log.send(decided.deliveries(next));
                        continue;
                    }
                    StoreEvent::ConfigAt { slot, reply } => {
                        let _ = reply.send(config_at(slot));
                        continue;
                    }
                    StoreEvent::Cut {
                        config,
                        t_eff,
                        reply,
                    } => {
                        let to = config.at;
                        assert_eq!(*config, config_at(to));
                        // none: the base is there already
                        let known = core.look(&[to - 1]).logged(to - 1);
                        let mut decided = core.0.lock().unwrap();
                        decided.cuts.push((to, t_eff));
                        if decided.hangs {
                            unanswered.push(reply);
                            continue;
                        }
                        let answer = match decided.refuses {
                            Some(why) => Err(why),
                            None => {
                                let ours = known.map_or(decided.base_t_eff, |logged| logged.t_eff);
                                assert!(to >= decided.base && ours == Some(t_eff), "{to}");
                                (decided.base, decided.base_t_eff) = (to, Some(t_eff));
                                Ok(())
                            }
                        };
                        let _ = reply.send(answer);
                        continue;
                    }
                    StoreEvent::Install {
                        config,
                        t_eff,
                        reply,
                    } => {
                        let record = Record::load(&wal_dir).unwrap().unwrap();
                        let mut decided = core.0.lock().unwrap();
                        assert_eq!(record.rebuild, decided.alone.is_none(), "emptied");
                        assert!(config.at > decided.cursor() && *config == config_at(config.at));
                        let takes = decided.refuses.is_none();
                        if takes {
                            (decided.base, decided.base_t_eff) = (config.at, Some(t_eff));
                            decided.first = config.at;
                            decided.values.clear();
                            if let Some(acl) = &decided.alone {
                                acl.sessions_end();
                            }
                        }
                        let _ = reply.send(takes);
                        continue;
                    }
                    StoreEvent::Waiting => {
                        core.0.lock().unwrap().serves = false;
                        event
                    }
                    event => event,
                };
                if events.send(event).is_err() {
                    break;
                }
            }
        });
        store
    }

    /// stands between a store and a test that plays its node
    pub(super) fn beside(
        &self,
        config: &Config,
        mut requests: mpsc::UnboundedReceiver<StoreRequest>,
        events: mpsc::UnboundedSender<StoreEvent>,
    ) -> (
        mpsc::UnboundedReceiver<StoreRequest>,
        mpsc::UnboundedSender<StoreEvent>,
    ) {
        let (store, passed) = mpsc::unbounded_channel();
        let core = self.clone();
        tokio::spawn(async move {
            while let Some(request) = requests.recv().await {
                let request = match request {
                    StoreRequest::Apply(slots) => StoreRequest::Apply(core.takes(slots)),
                    request => request,
                };
                if store.send(request).is_err() {
                    break;
                }
            }
        });
        (passed, self.answers(config, events))
    }
}

/// one open by a node whose log can be synced
pub(super) async fn open_beside(
    config: &Config,
    core: &Core,
    rebuild: bool,
) -> valkeyraft_backend::Result<Local> {
    let (events, _other) = mpsc::unbounded_channel();
    let events = core.answers(config, synced(events));
    let (acl, status, mut patient) = (Acl::open(), Status::new(config), false);
    let open = Local::open(
        config,
        &mut patient,
        rebuild,
        None,
        &acl,
        None,
        &events,
        TIMING,
        &status,
    );
    timeout(WAIT, open).await.expect("an open that ends")
}

/// the configuration that this core gives for a slot
pub(super) fn config_at(at: Slot) -> ConfigBase {
    ConfigBase {
        at,
        ..ConfigBase::genesis(3)
    }
}

/// a base file as a take of this node leaves it
#[derive(Clone)]
pub(super) struct TestFile {
    pub(super) next: Slot,
    pub(super) marker: Option<(Slot, u64)>,
    pub(super) touches: TouchTable,
    pub(super) needed_from: Option<Slot>,
    pub(super) rdb: Vec<u8>,
}

impl TestFile {
    /// nothing below it was an entry
    pub(super) fn empty(next: Slot) -> Self {
        Self {
            next,
            marker: None,
            touches: TouchTable::default(),
            needed_from: None,
            rdb: rdb_of("", [0, 0], ""),
        }
    }

    /// the dataset of a probe that took so many INCR b, the last one at this marker
    pub(super) fn counted(next: Slot, marker: (Slot, u64), count: usize) -> Self {
        let (slot, t_eff) = marker;
        let state = format!("{MARKER_KEY},{slot} {t_eff},{VERIFIED_KEY},{slot} {t_eff}");
        Self {
            marker: Some(marker),
            rdb: rdb_of("", [0, count], &state),
            ..Self::empty(next)
        }
    }

    pub(super) fn publish(self, config: &Config) -> basefile::BaseFile {
        let wal = match config.base_dir().exists() {
            true => WalState::WithLineage,
            false => WalState::New,
        };
        let dir = BaseDir::open(&config.base_dir(), wal).unwrap();
        let mut take = dir.take().unwrap();
        take.write(&self.rdb).unwrap();
        let meta = BaseMeta {
            version: BaseMeta::VERSION,
            cluster_name: config.cluster_name.clone(),
            lineage: LINEAGE,
            level: 1,
            profile: valkeyraft_backend::PROFILE.into(),
            backend_version: "9.2.2".into(),
            rdb_version: 81,
            next: self.next,
            marker: self.marker,
            t_eff: self.marker.map_or(0, |(_, t_eff)| t_eff),
            needed_from: self.needed_from,
            config: config_at(self.next),
            taken_by: 0,
            taken_ms: 0,
            origin: Origin::Take,
            source: None,
        };
        let ready = take.finish(&self.touches, &meta, |_| Ok(())).unwrap();
        dir.publish(ready, &expected(config, LINEAGE)).unwrap()
    }
}

/// what an open does with a backend
#[derive(Clone, Copy, Debug, PartialEq)]
enum Does {
    /// one flush, and the dataset of this file
    Builds(Slot),
    /// begins at this file
    Resumes(Slot),
    Keeps(Why),
}

/// a file of the test, and what became of it before the open
#[derive(Clone, Copy, Debug, PartialEq)]
enum FileState {
    Good,
    /// one byte of its RDB is another one, which only a look at every byte shows
    Damaged,
    /// its value is refused, and the node stopped before it took the name away
    Refused,
}

fn put(config: &Config, file: TestFile, state: FileState) {
    let file = file.publish(config);
    let mut bytes = std::fs::read(file.path()).unwrap();
    match state {
        FileState::Good => return,
        FileState::Damaged => bytes[20] ^= 1,
        FileState::Refused => {
            let bases = BaseDir::open(&config.base_dir(), WalState::WithLineage).unwrap();
            bases.reject(&file).unwrap();
        }
    }
    std::fs::write(file.path(), bytes).unwrap();
}

#[tokio::test]
async fn the_heartbeat_names_no_file_of_a_prior_lineage() {
    let probe = Arc::new(Probe::default());
    let (config, server) = start_probe(probe).await;
    let file = TestFile::empty(3).publish(&config);
    let status = Status::new(&config);
    let dir = BaseDir::open(&config.base_dir(), WalState::WithLineage).unwrap();
    let mut sources = Sources {
        core: CoreLog::default(),
        bases: Some((Arc::new(dir), expected(&config, LINEAGE))),
        files: vec![(open::BaseFile::from(file.meta()), file)],
        checked: Vec::new(),
    };
    for lineage in [LINEAGE, [2; 16]] {
        sources.bases.as_mut().unwrap().1.lineage = lineage;
        sources.tell(&status);
        let known = status.bases.read();
        assert_eq!(known.newest.unwrap().next, 3);
        assert_eq!(known.have(2), None);
        assert_eq!(known.have(3), (lineage == LINEAGE).then_some(3));
    }
    server.abort();
}

/// a look runs beside everything. what it read before a take named its file is not told after it
#[tokio::test]
async fn a_look_that_ends_late_tells_nothing() {
    let probe = Arc::new(Probe::default());
    let (config, server) = start_probe(probe).await;
    let file = TestFile::empty(3).publish(&config);
    let status = Status::new(&config);
    let dir = BaseDir::open(&config.base_dir(), WalState::WithLineage).unwrap();
    let sources = Sources {
        core: CoreLog::default(),
        bases: Some((Arc::new(dir), expected(&config, LINEAGE))),
        files: vec![(open::BaseFile::from(file.meta()), file)],
        checked: Vec::new(),
    };
    let taken = status::File {
        next: 8,
        bytes: 1,
        local_only: false,
    };
    status.bases.change(|known| known.newest = Some(taken));
    for (before, newest) in [(None, 8), (Some(taken), 3)] {
        sources.tell_after(&status, before);
        assert_eq!(status.bases.read().newest.unwrap().next, newest);
    }
    server.abort();
}

#[tokio::test]
async fn recovery_rebuilds_the_recorded_backend_when_its_matching_marker_hides_an_old_write() {
    let probe = Arc::new(Probe::default());
    // the old backend applied incr a at 10 and incr b at 12, both at time 7.
    *probe.counts.lock().unwrap() = [1, 1];
    probe.set_marker("12 7");
    let (config, server) = start_probe(probe.clone()).await;
    record(0, false).write(&config.wal_dir).unwrap();
    let mut dir = BaseDir::open(&config.base_dir(), WalState::New).unwrap();
    dir.prior.push(basefile::Prior {
        lineage: [2; 16],
        cursor: 10,
        next: 14,
    });
    let new = log_of(
        0,
        (0..14).map(|slot| {
            let mut delivery = increment(slot, 7, b"b");
            if slot != 12 {
                delivery.value = Value::Noop;
            }
            delivery
        }),
    );
    new.0.lock().unwrap().bases = Some(Arc::new(dir));
    // stop after the load and before the completed identity gets its name.
    let feed = config.wal_dir.join("feed.proof");
    std::fs::create_dir(&feed).unwrap();
    assert!(opened(&config, &probe, false, &new).await.0.is_err());
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(record(0, true))
    );
    assert_eq!(probe.flushes(), 1);
    assert_eq!(*probe.counts.lock().unwrap(), [0, 0]);
    std::fs::remove_dir(feed).unwrap();
    let (local, _) = opened(&config, &probe, false, &new).await;
    assert!(matches!(local.unwrap(), Local::Online(_)));
    assert_eq!(
        Record::load(&config.wal_dir).unwrap().unwrap().lineage,
        Some(LINEAGE)
    );
    server.abort();
}

#[tokio::test]
async fn a_waiting_backend_after_recovery_needs_the_record_of_its_process() {
    timeout(WAIT, async {
        for own in [true, false] {
            let probe = Arc::new(Probe::default());
            probe.set_marker("20 20");
            let (config, server) = start_probe(probe.clone()).await;
            let saved = Record {
                lineage: Some(LINEAGE),
                ..record(usize::from(!own), true)
            };
            saved.write(&config.wal_dir).unwrap();
            BaseDir::open(&config.base_dir(), WalState::New).unwrap();
            let core = log_of(0, (0..15).map(|s| increment(s, s, b"b")));
            let prior = basefile::Prior {
                lineage: [2; 16],
                cursor: 10,
                next: 14,
            };
            core.after_recovery(&config, prior);
            let points = Arc::new(Failpoints::new(false));
            let mut node = Node::start_at(&config, points, core, TEST_TIMING);
            node.assert_waiting().await;
            probe.checked().await;
            node.assert_waiting().await;
            let why = if own {
                status::Backend::KeptAhead
            } else {
                status::Backend::Foreign
            };
            assert_eq!(node.status.held().backend, why);
            assert_eq!(probe.flushes(), 0);
            probe.finish_rebuild.notify_one();
            node.deliver(15..21);
            if own {
                node.applied(0..21).await;
                assert_eq!(node.online().await, Some(20));
                assert_eq!(probe.flushes(), 1);
            } else {
                probe.checked().await;
                node.assert_waiting().await;
                assert_eq!(node.status.held().backend, status::Backend::Foreign);
                assert_eq!(probe.flushes(), 0);
                assert_eq!(Record::load(&config.wal_dir).unwrap(), Some(saved));
            }
            server.abort();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn two_recoveries_before_open_use_the_cursor_of_the_recorded_lineage() {
    let a = [1; 16];
    let b = [2; 16];
    for (saved, marker, own, builds) in [
        (Some(a), "9 9", true, false),
        (Some(a), "10 10", true, true),
        (Some(a), "20 20", true, true),
        (None, "21 21", true, true),
        (Some(b), "12 12", true, false),
        (Some(b), "16 16", true, true),
        (Some(b), "16 16", false, false),
        (Some(LINEAGE), "20 20", true, false),
    ] {
        let probe = Arc::new(Probe::default());
        probe.set_marker(marker);
        let (config, server) = start_probe(probe.clone()).await;
        let saved = Record {
            lineage: saved,
            ..record(usize::from(!own), false)
        };
        saved.write(&config.wal_dir).unwrap();
        let mut dir = BaseDir::open(&config.base_dir(), WalState::New).unwrap();
        dir.prior = vec![
            basefile::Prior {
                lineage: a,
                cursor: 10,
                next: 14,
            },
            basefile::Prior {
                lineage: b,
                cursor: 16,
                next: 20,
            },
        ];
        let core = log_of(0, (0..21).map(|s| increment(s, s, b"b")));
        core.0.lock().unwrap().bases = Some(Arc::new(dir));
        let (opened_first, _) = opened(&config, &probe, false, &core).await;
        assert_eq!(probe.flushes(), usize::from(builds), "{saved:?} {marker}");
        if own {
            assert!(matches!(opened_first.unwrap(), Local::Online(_)));
            assert_eq!(
                Record::load(&config.wal_dir).unwrap().unwrap().lineage,
                Some(LINEAGE)
            );
            probe.set_marker("20 20");
            assert!(matches!(
                opened(&config, &probe, false, &core).await.0.unwrap(),
                Local::Online(_)
            ));
            assert_eq!(probe.flushes(), usize::from(builds));
        } else {
            assert!(matches!(opened_first.unwrap(), Local::Foreign(_)));
            assert_eq!(Record::load(&config.wal_dir).unwrap(), Some(saved));
        }
        server.abort();
    }
}

/// c9: B is 100, slot 100 has ts_ms 90 and slot 101 has 120. a flush needs a proof from durable values
/// and a source that passed its whole check. what is missing keeps the backend, after another start too
#[tokio::test]
async fn only_a_proof_and_a_whole_file_let_an_open_flush() {
    use {Does::*, FileState::*, Why::*};
    let (known, none) = (Some(100), None);
    let newer = (102, (101, 120));
    let older = (100, (98, 100));
    let same = (100, (99, 100));
    let above = (103, (102, 130));
    let other = (102, (101, 130));
    let keyless = "";
    type File = ((Slot, (Slot, u64)), FileState);
    type Row<'a> = (&'static str, bool, Option<u64>, &'a [File], Does);
    let rows: &[Row] = &[
        // another process at slot 100: the runs differ in the t_eff below the base
        (
            "100 100",
            false,
            known,
            &[(older, Damaged), (newer, Good)],
            Builds(102),
        ),
        (
            "100 100",
            false,
            Some(110),
            &[(older, Damaged), (newer, Good)],
            Keeps(Contradicted),
        ),
        (
            "100 100",
            false,
            none,
            &[(older, Damaged), (newer, Good)],
            Keeps(NoBaseTEff),
        ),
        // a file does not take the place of the value of the WAL
        (
            "100 100",
            false,
            none,
            &[(older, Good), (newer, Good)],
            Keeps(NoBaseTEff),
        ),
        // the own process: no file lies at or below its marker
        ("100 100", true, known, &[(newer, Good)], Builds(102)),
        (
            "100 100",
            true,
            Some(110),
            &[(newer, Good)],
            Keeps(Contradicted),
        ),
        ("100 100", true, none, &[(newer, Good)], Keeps(NoBaseTEff)),
        // here one does, unless its bytes are others
        (
            "100 100",
            true,
            known,
            &[(older, Good), (newer, Good)],
            Resumes(100),
        ),
        (
            "100 100",
            true,
            known,
            &[(older, Damaged), (newer, Good)],
            Builds(102),
        ),
        (
            "101 120",
            true,
            known,
            &[(older, Good), (newer, Damaged)],
            Resumes(100),
        ),
        // the check finds the byte before the flush, and the older file is the source
        (
            "101 120",
            false,
            known,
            &[(older, Good), (newer, Damaged)],
            Builds(100),
        ),
        (
            "101 120",
            false,
            known,
            &[(older, Damaged), (newer, Damaged)],
            Keeps(NoBaseFile),
        ),
        (
            "101 120",
            true,
            known,
            &[(older, Damaged), (newer, Damaged)],
            Keeps(NoBaseFile),
        ),
        // the marker of a file proves a backend that loaded it by itself, but no file whose value is refused
        (
            "99 100",
            false,
            known,
            &[(same, Good), (newer, Good)],
            Builds(102),
        ),
        (
            "99 100",
            false,
            known,
            &[(same, Refused), (newer, Good)],
            Keeps(BelowBase),
        ),
        // and none that is damaged: every byte of it is read before it is a proof
        (
            "99 100",
            false,
            known,
            &[(same, Damaged), (newer, Good)],
            Keeps(BelowBase),
        ),
        (
            "99 100",
            false,
            known,
            &[(same, Good), (newer, Damaged)],
            Builds(100),
        ),
        (
            "101 120",
            false,
            none,
            &[(older, Good), (newer, Good)],
            Builds(102),
        ),
        (
            "101 120",
            false,
            none,
            &[(older, Good), (newer, Damaged)],
            Keeps(NoBaseTEff),
        ),
        // the log gives 120 at slot 101: the file comes from another history
        (
            "101 130",
            false,
            known,
            &[(other, Good), (older, Good)],
            Keeps(Contradicted),
        ),
        (
            "99 100",
            false,
            known,
            &[(other, Good), (older, Good)],
            Keeps(BelowBase),
        ),
        // unless its bytes are others: then its value is not refused
        (
            "101 130",
            false,
            known,
            &[(other, Damaged), (older, Good)],
            Keeps(Contradicted),
        ),
        // a file above the cursor waits
        (
            "101 120",
            false,
            known,
            &[(older, Good), (above, Good)],
            Builds(100),
        ),
        ("101 120", false, known, &[(above, Good)], Keeps(NoBaseFile)),
        // without a file no backend is flushed, whatever it holds
        (keyless, false, known, &[], Keeps(NoBaseFile)),
        ("pending", true, known, &[], Keeps(NoBaseFile)),
        ("99 100", false, known, &[], Keeps(NoBaseFile)),
        ("100 100", true, known, &[], Keeps(NoBaseFile)),
        ("100 100", false, known, &[], Keeps(NoBaseFile)),
        ("150 150", false, known, &[], Keeps(NotReached)),
        ("150 150", true, known, &[], Keeps(NoBaseFile)),
    ];
    for (at, &(marker, ours, base_t_eff, files, does)) in rows.iter().enumerate() {
        let name = format!("row {at}: {marker:?}, ours {ours}, {base_t_eff:?}, {files:?}");
        let probe = Arc::new(Probe::default());
        if marker != keyless {
            *probe.counts.lock().unwrap() = [0, 9];
            probe.set_marker(marker);
        }
        let (config, server) = start_probe(probe.clone()).await;
        let saved = Record {
            needed_from: Some(40),
            ..record(usize::from(!ours), false)
        };
        saved.write(&config.wal_dir).unwrap();
        for &((next, marker), state) in files {
            let file = TestFile {
                needed_from: Some(next - 10),
                // more than any log here has, so the count names the source
                ..TestFile::counted(next, marker, next as usize)
            };
            put(&config, file, state);
        }
        let core = log_of(100, [increment(100, 90, b"b"), increment(101, 120, b"b")]);
        core.cut(100, base_t_eff);

        for again in [false, true] {
            let name = format!("{name}, again {again}");
            let held = probe.state.lock().unwrap().clone();
            let (local, status) = opened(&config, &probe, false, &core).await;
            let (local, changes) = (local.expect(&name), probe.changes());
            let flushes = changes.iter().filter(|c| c.starts_with("FLUSHALL")).count();
            let (does, record) = match (does, Record::load(&config.wal_dir).unwrap().unwrap()) {
                (Builds(next), record) if again => (Resumes(next), record),
                known => known,
            };
            let start = |local| match local {
                Local::Online(backend) => backend.start.map(|start| start.next),
                _ => panic!("{name}: kept"),
            };
            match does {
                Builds(next) => {
                    assert_eq!((start(local), flushes), (Some(next), 1), "{name}");
                    assert_eq!(probe.counts.lock().unwrap()[1], next as usize, "{name}");
                    let ((_, (slot, t_eff)), _) = files.iter().find(|f| f.0.0 == next).unwrap();
                    assert_eq!(
                        probe.has_marker(),
                        Some(format!("{slot} {t_eff}")),
                        "{name}"
                    );
                    let needed_from = Some(next - 10);
                    let built = Record {
                        needed_from,
                        lineage: Some(LINEAGE),
                        ..super::record(0, false)
                    };
                    assert_eq!(record, built, "{name}");
                }
                Resumes(next) => {
                    assert_eq!(start(local), Some(next), "{name}");
                    assert_eq!(changes, RESTORE, "{name}");
                    assert_eq!(*probe.state.lock().unwrap(), held, "{name}");
                }
                Keeps(why) => {
                    assert!(
                        matches!(local, Local::Waiting(kept) if kept.why == why),
                        "{name}"
                    );
                    assert_eq!(changes, [""; 0], "{name}");
                    assert_eq!(*probe.state.lock().unwrap(), held, "{name}");
                    assert_eq!(record, saved, "{name}");
                    let noted = config.wal_dir.join("backend.verdict").exists();
                    assert_eq!(noted, why == Contradicted, "{name}");
                    let missing = status.held().backend == status::Backend::NoBaseFile;
                    assert_eq!(missing, why == NoBaseFile, "{name}");
                }
            }
        }
        let has = |name: String| config.base_dir().join(name).exists();
        for (file @ (next, _), state) in files {
            // the damaged file at 100 is not read while there is a newer one, unless it is the proof
            let read = *next == 102 || (*file, marker) == (same, "99 100");
            let gone = *state == Refused || *file == other || (*state == Damaged && read);
            if gone || *state == Good {
                assert_eq!(has(format!("{next:020}.vrbase")), !gone, "{name}: {next}");
            }
            if *file == other {
                assert_eq!(has("refused".into()), *state == Good, "{name}");
            }
        }
        server.abort();
    }
}

/// C9: a file at slot 0 is one of G, and the log from slot 0 takes its place only while G is empty. the marker
/// of this process lies below that of the file at slot 4
#[tokio::test]
async fn a_file_at_slot_zero_is_read_like_another() {
    use {Does::*, FileState::*};
    for (ours, files, does) in [
        (true, [Some(Good), Some(Good)], Resumes(0)),
        // row 3: no file of G has a marker at or below that of the backend
        (true, [Some(Damaged), Some(Good)], Builds(4)),
        (true, [Some(Damaged), None], Resumes(0)),
        (true, [None, None], Resumes(0)),
        (false, [Some(Good), Some(Damaged)], Builds(0)),
        (false, [Some(Damaged), Some(Damaged)], Builds(0)),
    ] {
        let name = format!("ours {ours}, {files:?}");
        let logs = Logs::default();
        let _guard = logs.capture();
        let probe = Arc::new(Probe::default());
        *probe.counts.lock().unwrap() = [0, 9];
        probe.set_marker("1 1");
        let (config, server) = start_probe(probe.clone()).await;
        record(usize::from(!ours), false)
            .write(&config.wal_dir)
            .unwrap();
        let takes = [TestFile::empty(0), TestFile::counted(4, (3, 3), 4)];
        for (file, state) in takes.into_iter().zip(files) {
            if let Some(state) = state {
                put(&config, file, state);
            }
        }
        let (local, _) = opened(&config, &probe, false, &five()).await;
        let Ok(Local::Online(backend)) = local else {
            panic!("{name}: kept");
        };
        let start = backend.start.unwrap().next;
        let flushed = match does {
            Builds(next) => (start == next).then_some(next as usize),
            Resumes(next) => (start == next).then_some(9),
            Keeps(_) => unreachable!(),
        };
        assert_eq!(Some(probe.counts.lock().unwrap()[1]), flushed, "{name}");
        let built = matches!(does, Builds(_));
        assert_eq!(probe.flushes(), usize::from(built), "{name}");
        // the bytes of the file that is used, and no other good one, were read
        let used = files[usize::from(start == 4)] == Some(Good);
        let checked = logs.lines("base file checked");
        assert_eq!(checked.len(), usize::from(used), "{name}: {checked:?}");
        let has = |next| {
            config
                .base_dir()
                .join(format!("{next:020}.vrbase"))
                .exists()
        };
        assert_eq!(
            [has(0), has(4)],
            files.map(|state| state == Some(Good)),
            "{name}"
        );
        server.abort();
    }
}

/// row 2 reads the file at 100, where the store would begin. then the ACL log is no list, and the file that
/// the build prefers is damaged: the build takes the first one, which is not read again
#[tokio::test]
async fn a_file_that_was_read_stays_so_when_the_verdict_changes() {
    let logs = Logs::default();
    let _guard = logs.capture();
    let probe = Arc::new(Probe {
        bad_acl_log: AtomicBool::new(true),
        ..Default::default()
    });
    probe.set_marker("99 100");
    let (config, server) = start_probe(probe.clone()).await;
    record(0, false).write(&config.wal_dir).unwrap();
    TestFile::counted(100, (99, 100), 100).publish(&config);
    put(
        &config,
        TestFile::counted(102, (101, 120), 102),
        FileState::Damaged,
    );
    let core = log_of(100, [increment(100, 90, b"b"), increment(101, 120, b"b")]);
    core.cut(100, Some(100));
    let Ok(Local::Online(backend)) = opened(&config, &probe, false, &core).await.0 else {
        panic!("not built");
    };
    assert_eq!(backend.start.unwrap().next, 100);
    assert_eq!(probe.flushes(), 1);
    assert_eq!(*probe.counts.lock().unwrap(), [0, 100]);
    assert!(config.base_dir().join("00000000000000000102.bad").exists());
    assert_eq!(logs.lines("base file checked").len(), 1);
    server.abort();
}

/// step 8 of C10: a dataset that is not that of the file is flushed again, with its libraries, and no open
/// takes the file any more
#[tokio::test]
async fn a_file_with_another_marker_leaves_an_empty_backend() {
    for [applied, verified] in [["1 1", "1 1"], ["2 2", "1 1"], ["1 1", "2 2"]] {
        let name = format!("{applied}, {verified}");
        let probe = Arc::new(Probe::default());
        probe.set_marker("4 4");
        let (config, server) = start_probe(probe.clone()).await;
        let state = format!("{MARKER_KEY},{applied},{VERIFIED_KEY},{verified}");
        let file = TestFile {
            rdb: rdb_of("oldlib", [0, 3], &state),
            ..TestFile::counted(3, (2, 2), 3)
        };
        let sha256 = file.publish(&config).sha256();
        let core = log_of(3, [increment(3, 3, b"b"), increment(4, 4, b"b")]);
        core.cut(3, Some(2));

        // the second flush
        let again = async {
            while probe.flushes() < 1 {
                sleep(Duration::from_millis(2)).await;
            }
            probe.finish_rebuild.notify_one();
        };
        let ((failed, _), ()) = tokio::join!(opened(&config, &probe, false, &core), again);
        let error = failed.err().expect(&name).to_string();
        assert!(error.contains("load of the base file of slot 3"), "{error}");
        assert_eq!(probe.flushes(), 2, "{name}");
        assert_eq!(probe.library_names(), [""; 0], "{name}");
        assert_eq!(*probe.counts.lock().unwrap(), [0, 0], "{name}");
        assert!(probe.state.lock().unwrap().is_empty(), "{name}");
        assert_eq!(
            Record::load(&config.wal_dir).unwrap(),
            Some(record(0, true))
        );
        let bases = BaseDir::open(&config.base_dir(), WalState::WithLineage).unwrap();
        assert_eq!(bases.refused().unwrap(), [sha256], "{name}");
        assert!(config.base_dir().join("00000000000000000003.bad").exists());

        probe.changes();
        let (local, _) = opened(&config, &probe, false, &core).await;
        assert!(matches!(local, Ok(Local::Waiting(kept)) if kept.why == Why::NoBaseFile));
        assert_eq!(probe.changes(), [""; 0], "{name}");
        server.abort();
    }
}

/// the backend dies while it loads a file: the record has the process that is gone, and the next open builds
#[tokio::test]
async fn a_backend_that_dies_in_a_load_is_built_again() {
    let probe = Arc::new(Probe::default());
    probe.set_marker("4 4");
    let (config, server) = start_probe(probe.clone()).await;
    TestFile::counted(3, (2, 2), 3).publish(&config);
    let loads = "REPLICAOF NO ONE";
    *probe.mute.lock().unwrap() = Some(loads);
    let dies = async {
        while !probe.commands.lock().unwrap().iter().any(|c| c == loads) {
            sleep(Duration::from_millis(2)).await;
        }
        probe.replace(1, None);
    };
    let core = five();
    let ((failed, _), ()) = tokio::join!(opened(&config, &probe, false, &core), dies);
    assert!(failed.is_err());
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(record(0, true))
    );
    *probe.mute.lock().unwrap() = None;
    let Ok(Local::Online(backend)) = opened(&config, &probe, false, &core).await.0 else {
        panic!("not built");
    };
    assert_eq!(backend.start.unwrap().next, 3);
    assert_eq!(*probe.counts.lock().unwrap(), [0, 3]);
    assert_eq!(
        Record::load(&config.wal_dir).unwrap(),
        Some(Record {
            lineage: Some(LINEAGE),
            ..record(1, false)
        })
    );
    server.abort();
}

/// LL6: the log begins at slot 100 and nothing has the slots below it. the node sends nothing that changes the
/// backend, answers LOADING and says why, until a file has its name
#[tokio::test]
async fn a_node_without_a_base_file_waits_for_one() {
    for (ours, marker, flushes) in [
        (true, None, 0),
        (true, Some("pending"), 1),
        // it goes on, with slot 100 in its count
        (true, Some("100 100"), 0),
        (false, None, 0),
        (false, Some("99 100"), 1),
        (false, Some("100 100"), 1),
        // ahead of the log. it goes on too, and nothing is applied before the log has the marker
        (true, Some("150 150"), 0),
    ] {
        let ahead = marker == Some("150 150");
        let logs = Logs::default();
        let _guard = logs.capture();
        let test = async {
            let probe = Arc::new(Probe::default());
            if let Some(marker) = marker {
                *probe.counts.lock().unwrap() = [0, 101];
                probe.set_marker(marker);
            }
            let (config, server) = start_probe(probe.clone()).await;
            let saved = record(usize::from(!ours), false);
            saved.write(&config.wal_dir).unwrap();
            BaseDir::open(&config.base_dir(), WalState::New).unwrap();
            let core = log_of(100, [increment(100, 90, b"b"), increment(101, 120, b"b")]);
            core.cut(100, Some(100));
            let points = Arc::new(Failpoints::new(false));
            let mut node = Node::start_at(&config, points, core, TEST_TIMING);
            node.assert_waiting().await;
            node.deliver(102..103);
            for _ in 0..2 {
                probe.checked().await;
                node.assert_waiting().await;
            }
            assert_eq!(probe.changes(), [""; 0]);
            assert_eq!(Record::load(&config.wal_dir).unwrap(), Some(saved));
            assert_eq!(node.status.held().backend, status::Backend::NoBaseFile);
            assert_eq!(logs.lines("(no_base_file)").len(), 1);

            probe.finish_rebuild.notify_one();
            TestFile::counted(100, (99, 100), 100).publish(&config);
            if ahead {
                while logs.lines("the store begins next=100").is_empty() {
                    sleep(Duration::from_millis(2)).await;
                }
                assert_eq!(read_counts(&node.send).await.unwrap(), LOADING);
                node.deliver(103..150);
                assert_eq!(read_counts(&node.send).await.unwrap(), LOADING);
                assert_eq!(probe.changes(), RESTORE);
                assert_eq!(probe.has_marker(), marker.map(Into::into));
                node.deliver(150..152);
                node.built(100..152).await;
            } else {
                node.built(100..103).await;
            }
            let (count, last) = match ahead {
                true => (102, "151 151"),
                false => (103, "102 120"),
            };
            assert_eq!(*probe.counts.lock().unwrap(), [0, count]);
            assert_eq!(probe.has_marker().as_deref(), Some(last));
            assert_eq!(probe.flushes(), flushes);
            node.crash().await;
            server.abort();
        };
        let ended = timeout(WAIT, test).await;
        assert!(ended.is_ok(), "ours {ours}, {marker:?}");
    }
}
