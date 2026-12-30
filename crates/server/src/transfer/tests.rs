use std::fs;

use anyhow::Context;
use tempfile::{TempDir, tempdir};
use tokio::io::{DuplexStream, duplex};
use valkeyraft_core::config::{ConfigBase, First};

use super::*;
use crate::basefile::{Origin, TouchTable, WalState};
use crate::tls::Duplex;
use crate::transport::tests::certificates::{load, trial};

const NEED: Need = Need {
    lowest: 10,
    reason: Reason::Behind,
};

fn expected() -> Expected {
    Expected {
        cluster_name: "test".into(),
        lineage: [7; 16],
        levels: 1..=2,
        profile: "profile".into(),
    }
}

fn meta(next: Slot) -> BaseMeta {
    let node = expected();
    BaseMeta {
        version: BaseMeta::VERSION,
        cluster_name: node.cluster_name,
        lineage: node.lineage,
        profile: node.profile,
        level: 2,
        backend_version: "9.2.2".into(),
        rdb_version: 81,
        next,
        marker: None,
        t_eff: 0,
        needed_from: None,
        config: ConfigBase {
            at: next,
            ..ConfigBase::genesis(3)
        },
        taken_by: 1,
        taken_ms: 6000,
        origin: Origin::Take,
        source: None,
    }
}

fn requester(dir: Arc<BaseDir>, expected: Option<Expected>) -> Requester {
    let points = Arc::new(Failpoints::new(false));
    Requester::new(dir, expected, Arc::default(), points)
}

async fn no_take(_: Slot) -> bool {
    panic!("a take that nothing calls for")
}

struct Files {
    root: TempDir,
    dir: Arc<BaseDir>,
}

impl Files {
    fn new() -> Self {
        let root = tempdir().unwrap();
        let dir = Arc::new(BaseDir::open(root.path(), WalState::New).unwrap());
        Self { root, dir }
    }

    fn supply(&self) -> Supply {
        Supply {
            dir: self.dir.clone(),
            expected: expected(),
            base: 0,
            cursor: 100,
            applied_next: 100,
        }
    }

    fn requester(&self) -> Requester {
        requester(self.dir.clone(), Some(expected()))
    }

    fn publish(&self, next: Slot, body: usize) -> BaseFile {
        self.publish_of(expected(), next, body)
    }

    fn publish_of(&self, of: Expected, next: Slot, body: usize) -> BaseFile {
        let meta = BaseMeta {
            lineage: of.lineage,
            ..meta(next)
        };
        self.publish_meta(of, &meta, body)
    }

    fn publish_meta(&self, of: Expected, meta: &BaseMeta, body: usize) -> BaseFile {
        let mut bytes = b"VALKEY081".to_vec();
        bytes.resize(bytes.len() + body, b'x');
        bytes.push(0xff);
        bytes.extend_from_slice(&valkeyraft_backend::rdb_crc64(0, &bytes).to_le_bytes());
        let mut take = self.dir.take().unwrap();
        take.write(&bytes).unwrap();
        let ready = take
            .finish(&TouchTable::default(), meta, |_| Ok(()))
            .unwrap();
        self.dir.publish(ready, &of).unwrap()
    }

    fn empty(&self) -> bool {
        self.root.path().read_dir().unwrap().next().is_none()
    }

    async fn fetch(
        &self,
        donor: &Donor,
        supply: Supply,
        take: impl FnOnce(Slot) -> bool,
    ) -> Outcome {
        let (a, b) = duplex(4096);
        let requester = self.requester();
        let (sent, got) = tokio::join!(
            donor.serve(a, 2, Some(supply), |slot| std::future::ready(take(slot))),
            requester.fetch(b, NEED, 9, Some(1))
        );
        sent.unwrap();
        got.unwrap()
    }
}

#[test]
fn a_prior_file_is_usable_here_and_never_offered() {
    let mut files = Files::new();
    let old = files.publish(10, 8);
    let later = files.publish(11, 8);
    let prior = expected().lineage;
    Arc::get_mut(&mut files.dir)
        .unwrap()
        .prior
        .push(crate::basefile::Prior {
            lineage: prior,
            cursor: 10,
            next: 11,
        });
    let mut supply = files.supply();
    supply.expected.lineage = [8; 16];
    assert!(supply.expected.check(old.meta()).is_err());
    assert!(files.dir.verify(old, &supply.expected).is_ok());
    assert!(files.dir.verify(later, &supply.expected).is_err());
    let request = BaseGet {
        lowest: 10,
        reason: Reason::Behind,
        refused: vec![],
    };
    assert!(supply.select(request).unwrap().is_none());
}

/// C14: a restored file has the origin of the restore for its lineage. it is good on its own node alone, and a file of
/// the new history at the same slot takes its name
#[test]
fn a_restored_file_is_usable_here_and_gives_way_to_one_of_a_peer() {
    let mut files = Files::new();
    let mut meta = meta(10);
    (meta.lineage, meta.origin) = ([9; 16], Origin::Restore);
    (meta.config.current.epoch, meta.config.current.start) = (1, 10);
    let of = Expected {
        lineage: meta.lineage,
        ..expected()
    };
    files.publish_meta(of, &meta, 8);
    let first = First::of(&meta.config.current, Some(meta.lineage));
    let dir = Arc::get_mut(&mut files.dir).unwrap();
    assert!(dir.candidates(&expected()).unwrap().is_empty());
    let dir = Arc::get_mut(&mut files.dir).unwrap();
    dir.restored = Some(first);
    let candidates = || files.dir.candidates(&expected()).unwrap();
    let kept = candidates().pop().unwrap();
    assert_eq!(kept.meta(), &meta);
    assert!(files.dir.verify(kept, &expected()).is_ok());
    let select = || {
        let request = BaseGet {
            lowest: 10,
            reason: Reason::NoFile,
            refused: vec![],
        };
        files.supply().select(request).unwrap()
    };
    assert!(select().is_none());

    let (lineage, origin) = (expected().lineage, Origin::Take);
    let taken = BaseMeta {
        lineage,
        origin,
        ..meta
    };
    files.publish_meta(expected(), &taken, 8);
    assert_eq!(candidates().len(), 1);
    assert_eq!(select().unwrap().0.meta(), &taken);
}

#[test]
fn each_reason_needs_its_own_evidence() {
    let peers = [Peer {
        id: 1,
        have: Some(12),
        cursor: 15,
    }];
    let mut demand = Demand {
        cursor: 9,
        base: 5,
        due: true,
        ..Demand::default()
    };
    assert_eq!(demand.need(&peers), None);
    demand.cannot_make_missing_file = true;
    assert_eq!(
        demand.need(&[]),
        Some(Need {
            lowest: 5,
            reason: Reason::NoFile
        })
    );
    demand.newest = Some(11);
    demand.failed_takes = 2;
    assert_eq!(demand.need(&peers), None);
    demand.failed_takes = 3;
    let need = Some(Need {
        lowest: 12,
        reason: Reason::CannotTake,
    });
    assert_eq!(demand.need(&peers), need);
    assert_eq!(demand.need(&[]), None);
    demand.taking = true;
    assert_eq!(demand.need(&peers), None);
    demand.operator_needed = true;
    assert_eq!(demand.need(&peers), need);
    demand.due = false;
    assert_eq!(demand.need(&peers), None);
    demand.awaiting_marker = true;
    demand.due = true;
    assert_eq!(demand.need(&peers), None);
    demand.behind = true;
    assert_eq!(demand.need(&peers), Some(NEED));
    demand.replaying_or_loading = true;
    assert_eq!(demand.need(&peers), None);
}

#[test]
fn choose_by_file_then_cursor_and_come_back_after_a_failure() {
    let peers = [
        Peer {
            id: 4,
            have: Some(12),
            cursor: 15,
        },
        Peer {
            id: 3,
            have: Some(9),
            cursor: 18,
        },
        Peer {
            id: 1,
            have: None,
            cursor: 19,
        },
        Peer {
            id: 2,
            have: Some(12),
            cursor: 14,
        },
    ];
    let mut attempts = Attempts::default();
    assert_eq!(attempts.next(&[], NEED), None);
    for (peer, seconds) in [
        (2, 0),
        (4, 1),
        (1, 2),
        (3, 4),
        (2, 8),
        (4, 16),
        (1, 30),
        (3, 30),
    ] {
        assert_eq!(
            attempts.next(&peers, NEED),
            Some((peer, Duration::from_secs(seconds)))
        );
    }
}

/// the donors A, B and C are 1, 2 and 3. each has a file of its slot, and 0 is none
#[test]
fn each_donor_has_its_turn_while_the_files_change() {
    let asks = |rounds: &[&[Slot]]| {
        let mut attempts = Attempts::default();
        let next = |have: &&[Slot]| {
            let peers = (1..).zip(*have).map(|(id, have)| Peer {
                id,
                have: Some(*have).filter(|have| *have > 0),
                cursor: 200,
            });
            let peers: Vec<_> = peers.collect();
            attempts.next(&peers, NEED).expect("a peer").0
        };
        rounds.iter().map(next).collect::<Vec<_>>()
    };
    // the two that fail take turns with the newest file. each round begins with the best one again
    let swaps: [&[Slot]; 6] = [
        &[100, 90, 80],
        &[100, 90, 80],
        &[100, 110, 80],
        &[120, 110, 80],
        &[120, 130, 80],
        &[140, 130, 80],
    ];
    assert_eq!(asks(&swaps), [1, 2, 3, 1, 2, 3]);
    // node 4 comes in the middle of a round
    let comes: [&[Slot]; 4] = [
        &[100, 90],
        &[100, 90],
        &[110, 90, 0, 80],
        &[110, 120, 0, 80],
    ];
    assert_eq!(asks(&comes), [1, 2, 4, 3]);
    // node 1 took a file when it was asked, and node 2 takes the next one while it waits
    let takes: [&[Slot]; 4] = [&[0, 0, 0], &[50, 0, 0], &[50, 60, 0], &[70, 60, 0]];
    assert_eq!(asks(&takes), [1, 1, 2, 3]);
}

#[tokio::test]
async fn a_refusal_stays_local_and_a_new_take_at_the_same_slot_helps() {
    let donor = Donor::new(&Lifecycle::default());
    let x = Files::new();
    let y = Files::new();
    let mut short = x.supply();
    short.applied_next = 9;
    assert!(matches!(
        y.fetch(&donor, short, |_| panic!()).await,
        Outcome::None(BaseNone::None)
    ));
    let old = x.publish(15, 17);
    let rejected = y.publish(15, 17);
    let verified = y.dir.verify(rejected, &expected()).unwrap();
    y.dir.reject(verified.file()).unwrap();
    let mut taking = None;
    assert!(matches!(
        y.fetch(&donor, x.supply(), |slot| {
            taking = Some(slot);
            true
        })
        .await,
        Outcome::None(BaseNone::Later)
    ));
    assert_eq!(taking, Some(10));
    assert!(x.dir.refused().unwrap().is_empty());
    assert!(x.dir.verify(old, &expected()).is_ok());
    let other = x.publish(15, 25);
    let Outcome::Ready(ready) = y.fetch(&donor, x.supply(), |_| panic!()).await else {
        panic!()
    };
    assert_eq!(ready.file().sha256(), other.sha256());
    assert_eq!(y.dir.refused().unwrap(), vec![verified.file().sha256()]);
}

#[tokio::test]
async fn newest_file_resumes_across_frames_and_waits_for_install() {
    let donor = Donor::new(&Lifecycle {
        transfer_rate_mb_s: 4,
        ..Lifecycle::default()
    });
    let x = Files::new();
    let y = Files::new();
    x.publish(12, 5);
    let file = x.publish(14, MAX_FRAME + 200);
    let bytes = fs::read(file.path()).unwrap();
    let mut part = y.dir.download(14, file.file_len(), file.sha256()).unwrap();
    part.write(&bytes[..101]).unwrap();
    drop(part);
    let start = Instant::now();
    let Outcome::Ready(ready) = y.fetch(&donor, x.supply(), |_| panic!()).await else {
        panic!()
    };
    assert!(start.elapsed() >= Duration::from_millis(250));
    assert_eq!(ready.file().path().extension().unwrap(), "part");
    assert_eq!(fs::read(ready.file().path()).unwrap(), bytes);
    assert_eq!(donor.limits(Instant::now(), 18, 17).limit, 14);
    assert!(donor.limits(Instant::now(), 19, 17).keep.is_empty());
}

/// what one node writes waits in `room` bytes for the other one, and under TLS also in the buffer of rustls
async fn pipe(tls: bool, room: usize) -> (Box<dyn Duplex>, Box<dyn Duplex>) {
    let (a, b) = duplex(room);
    if !tls {
        return (Box::new(a), Box::new(b));
    }
    let dir = trial();
    let (here, there) = (load(&dir, 0), load(&dir, 1));
    let (a, b) = tokio::join!(
        here.acceptor.accept(a),
        there.connector.connect(here.name(0), b)
    );
    (Box::new(a.unwrap()), Box::new(b.unwrap()))
}

#[tokio::test(start_paused = true)]
async fn a_slow_reader_gets_the_whole_file_and_its_end() {
    let x = Files::new();
    let bytes = fs::read(x.publish(20, 300_000).path()).unwrap();
    for (tls, room) in [(false, 4096), (true, 4096), (true, 64)] {
        let donor = Donor::new(&Lifecycle::default());
        let (a, mut b) = pipe(tls, room).await;
        let (sent, got) = tokio::join!(donor.serve(a, 2, Some(x.supply()), no_take), async {
            let len = ask(&mut b).await.len as usize;
            control(&mut b, &BaseAccept { offset: 0 }).await?;
            let mut got = vec![];
            while got.len() < len {
                let part = receive(&mut b, (len - got.len()) as u64, vec![]).await;
                got.extend(part.with_context(|| format!("after {} of {len} bytes", got.len()))?);
            }
            let End::BaseEnd = decode(&receive(&mut b, 1, vec![]).await?)?;
            // a TLS stream that is only dropped ends with an error
            ensure!(b.read(&mut [0]).await? == 0, "bytes after the end");
            Ok(got)
        });
        let got = got.unwrap_or_else(|error| panic!("tls {tls}, room {room}: {error:#}"));
        assert!(got == bytes, "tls {tls}, room {room}");
        sent.unwrap();
    }
}

/// over a real socket: a link ends after 3 s of silence, and a transfer has the limit of C11 on both sides
#[tokio::test]
async fn a_silent_peer_of_a_transfer_has_thirty_seconds() {
    let silent = Duration::from_secs(4);
    let [(_asker, dialed), (_donor, came)] = crate::transport::tests::transfer().await;
    // the sockets are read at each look, so the clock can run ahead
    tokio::time::pause();
    let donor = came.with(|mut stream| async move {
        sleep(silent).await;
        send(&mut stream, &[1]).await?;
        let said = receive(&mut stream, 1, vec![]).await;
        Ok((said.context("the donor waits")?, stream))
    });
    let requester = dialed.with(|mut stream| async move {
        let said = receive(&mut stream, 1, vec![]).await;
        said.context("the requester waits")?;
        sleep(silent).await;
        send(&mut stream, &[2]).await?;
        let now = Instant::now();
        assert!(receive(&mut stream, 1, vec![]).await.is_err());
        Ok(now.elapsed())
    });
    let (donor, requester) = tokio::join!(donor, requester);
    assert!(requester.unwrap() >= IDLE);
    assert_eq!(donor.unwrap().0, [2]);
}

/// the last bytes fit into the buffer of rustls, so every write of them succeeds
#[tokio::test(start_paused = true)]
async fn a_file_whose_end_nobody_reads_is_not_sent() {
    let donor = Donor::new(&Lifecycle::default());
    let x = Files::new();
    x.publish(20, 20_000);
    let (a, mut b) = pipe(true, 4096).await;
    let start = Instant::now();
    let (sent, _open) = tokio::join!(donor.serve(a, 2, Some(x.supply()), no_take), async {
        ask(&mut b).await;
        control(&mut b, &BaseAccept { offset: 0 }).await.unwrap();
        b
    });
    assert!(sent.is_err());
    assert_eq!(start.elapsed(), IDLE);
    let now = Instant::now();
    donor.heard(2, 24, now);
    assert_eq!(donor.limits(now, 30, 30).limit, 20);
}

async fn ask(peer: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> BaseOffer {
    control(
        peer,
        &BaseGet {
            lowest: 10,
            reason: Reason::Behind,
            refused: vec![],
        },
    )
    .await
    .unwrap();
    let Answer::Offer(offer) =
        decode(&receive(peer, MAX_FRAME as u64, vec![]).await.unwrap()).unwrap()
    else {
        panic!()
    };
    *offer
}

#[tokio::test]
async fn a_stalled_transfer_blocks_a_second_transfer_and_allows_a_heartbeat() {
    let donor = Donor::new(&Lifecycle::default());
    let x = Files::new();
    let y = Files::new();
    x.publish(20, MAX_FRAME);
    let (a, mut b) = duplex(128);
    let (sent, ()) = tokio::join!(donor.serve(a, 2, Some(x.supply()), no_take), async {
        ask(&mut b).await;
        control(&mut b, &BaseAccept { offset: 0 }).await.unwrap();
        assert_eq!(b.read_u32().await.unwrap() as usize, MAX_FRAME);
        assert!(matches!(
            y.fetch(&donor, x.supply(), |_| panic!()).await,
            Outcome::None(BaseNone::Busy)
        ));
        let delay = timeout(
            crate::testing::WAIT,
            crate::transport::tests::heartbeat_delay(),
        )
        .await
        .unwrap();
        eprintln!("heartbeat during a stalled base transfer: {delay:?}");
        let now = Instant::now();
        donor.heard(2, 25, now);
        let limits = donor.limits(now + Duration::from_secs(70), 30, 30);
        assert_eq!(limits.limit, 20);
        assert_eq!(limits.keep, [20]);
        drop(b);
    });
    assert!(sent.is_err());
    // A heartbeat after the connection closed starts a new interval of silence.
    let now = Instant::now() + Duration::from_secs(10);
    donor.heard(2, 27, now);
    assert_eq!(
        donor.limits(now + Duration::from_secs(59), 30, 30).limit,
        20
    );
    assert!(
        donor
            .limits(now + Duration::from_secs(60), 30, 30)
            .keep
            .is_empty()
    );
}

#[tokio::test]
async fn one_file_at_the_base_holds_two_configured_intervals() {
    let donor = Donor::new(&Lifecycle {
        base_every_slots: 7,
        ..Lifecycle::default()
    });
    let x = Files::new();
    let y = Files::new();
    x.publish(20, 10);
    let mut supply = x.supply();
    supply.base = 20;
    supply.cursor = 30;
    assert!(matches!(
        y.fetch(&donor, supply, |_| panic!()).await,
        Outcome::Ready(_)
    ));
    let now = Instant::now();
    assert_eq!(donor.limits(now, 34, 30).keep, [20]);
    assert!(donor.limits(now, 35, 30).keep.is_empty());
}

#[tokio::test]
async fn the_offer_and_all_bytes_go_before_a_slow_check_ends() {
    let mut donor = Donor::new(&Lifecycle::default());
    let gate = Arc::new(tokio::sync::Notify::new());
    donor.check_gate = Some(gate.clone());
    let x = Files::new();
    let y = Files::new();
    let file = x.publish(20, 123);
    let (a, b) = duplex(128);
    let sent = donor.serve(a, 2, Some(x.supply()), no_take);
    tokio::pin!(sent);
    let requester = y.requester();
    let got = tokio::select! {
        result = &mut sent => panic!("the check ended early: {result:?}"),
        got = timeout(crate::testing::WAIT, requester.fetch(b, NEED, 9, None)) => got.unwrap().unwrap(),
    };
    let Outcome::Ready(ready) = got else { panic!() };
    assert_eq!(ready.file().sha256(), file.sha256());
    tokio::time::pause();
    tokio::time::advance(IDLE + Duration::from_secs(1)).await;
    assert_eq!(donor.serving.available_permits(), 0);
    let now = Instant::now();
    donor.heard(2, 24, now);
    assert_eq!(donor.limits(now, 30, 30).limit, 24);
    gate.notify_one();
    sent.await.unwrap();
}

fn damaged(x: &Files) -> BaseFile {
    let file = x.publish(20, 1024);
    let bytes = fs::OpenOptions::new().write(true).open(file.path());
    bytes.unwrap().write_all_at(b"!", 100).unwrap();
    file
}

fn is_set_aside(file: &BaseFile) -> bool {
    file.path().with_extension("bad").exists() && !file.path().exists()
}

#[tokio::test]
async fn a_requester_refuses_a_damaged_body_before_the_donor_has_checked_it() {
    let mut donor = Donor::new(&Lifecycle::default());
    let gate = Arc::new(tokio::sync::Notify::new());
    donor.check_gate = Some(gate.clone());
    let x = Files::new();
    let y = Files::new();
    let file = damaged(&x);
    let (a, b) = duplex(4096);
    let sent = donor.serve(a, 2, Some(x.supply()), no_take);
    tokio::pin!(sent);
    let requester = y.requester();
    let got = tokio::select! {
        result = &mut sent => panic!("the check ended early: {result:?}"),
        got = timeout(crate::testing::WAIT, requester.fetch(b, NEED, 9, None)) => got.unwrap(),
    };
    assert!(got.is_err());
    assert!(y.empty());
    gate.notify_one();
    assert!(sent.await.is_err());
    assert!(is_set_aside(&file));
}

#[tokio::test]
async fn a_damaged_body_found_first_ends_the_transfer_and_the_next_one_works() {
    let mut donor = Donor::new(&Lifecycle::default());
    // the first bytes would leave after a quarter of an hour
    donor.rate = 1;
    let x = Files::new();
    let y = Files::new();
    let file = damaged(&x);
    let (a, b) = duplex(4096);
    let requester = y.requester();
    let (sent, got) = tokio::join!(
        donor.serve(a, 2, Some(x.supply()), no_take),
        requester.fetch(b, NEED, 9, None)
    );
    assert!(sent.is_err());
    assert!(got.is_err());
    assert!(is_set_aside(&file));
    // the unfinished file can stay (C11), and no other one is there
    let left = y.root.path().read_dir().unwrap();
    assert!(
        left.map(|f| f.unwrap().path())
            .all(|f| f.extension().unwrap() == "part")
    );
    donor.rate = 0;
    x.publish(20, 1024);
    assert!(matches!(
        y.fetch(&donor, x.supply(), |_| panic!()).await,
        Outcome::Ready(_)
    ));
}

#[tokio::test]
async fn after_base_end_a_heartbeat_moves_the_limit_and_can_end_the_hold() {
    let donor = Donor::new(&Lifecycle::default());
    let x = Files::new();
    let y = Files::new();
    x.publish(20, 10);
    assert!(matches!(
        y.fetch(&donor, x.supply(), |_| panic!()).await,
        Outcome::Ready(_)
    ));
    let now = Instant::now();
    donor.heard(3, 50, now);
    assert_eq!(donor.limits(now, 30, 30).limit, 20);
    donor.heard(2, 24, now);
    assert_eq!(donor.limits(now, 30, 30).limit, 24);
    donor.heard(2, 30, now);
    assert!(donor.limits(now, 30, 30).keep.is_empty());
}

#[tokio::test(start_paused = true)]
async fn silent_reads_and_blocked_writes_end_after_thirty_seconds() {
    let (mut a, _b) = duplex(1);
    let now = Instant::now();
    assert!(receive(&mut a, 1, vec![]).await.is_err());
    assert_eq!(now.elapsed(), IDLE);
    assert!(send(&mut a, &[0]).await.is_err());
    assert_eq!(now.elapsed(), 2 * IDLE);
}

async fn offer(b: &mut DuplexStream, file: BaseOffer) {
    let _: BaseGet = decode(&receive(b, MAX_FRAME as u64, vec![]).await.unwrap()).unwrap();
    control(b, &Answer::Offer(Box::new(file))).await.unwrap();
}

fn offered() -> BaseOffer {
    BaseOffer {
        meta: meta(10),
        len: 512,
        sha256: [4; 32],
    }
}

#[tokio::test]
async fn the_wal_and_the_active_level_are_checked_before_accept() {
    let y = Files::new();
    let (a, mut b) = duplex(4096);
    let missing = requester(y.dir.clone(), None);
    assert!(missing.fetch(a, NEED, 10, None).await.is_err());
    assert_eq!(b.read(&mut [0]).await.unwrap(), 0);
    let requester = y.requester();
    for (file, level) in [
        (
            BaseOffer {
                meta: BaseMeta {
                    lineage: [1; 16],
                    ..meta(10)
                },
                ..offered()
            },
            None,
        ),
        (
            BaseOffer {
                meta: meta(9),
                ..offered()
            },
            None,
        ),
        (
            BaseOffer {
                len: u64::MAX,
                ..offered()
            },
            None,
        ),
        (
            BaseOffer {
                len: 1,
                ..offered()
            },
            None,
        ),
        (offered(), Some(1)),
    ] {
        let (a, mut b) = duplex(4096);
        let (got, ()) = tokio::join!(requester.fetch(a, NEED, 10, level), offer(&mut b, file));
        assert!(got.is_err());
        assert_eq!(b.read(&mut [0]).await.unwrap(), 0);
        assert!(y.empty());
    }
}

#[tokio::test]
async fn not_enough_room_prevents_accept() {
    let y = Files::new();
    let requester = y.requester();
    let (a, mut b) = duplex(4096);
    let file = BaseOffer {
        len: 1 << 55,
        ..offered()
    };
    let (got, ()) = tokio::join!(requester.fetch(a, NEED, 10, None), offer(&mut b, file));
    let Outcome::NoRoom(text) = got.unwrap() else {
        panic!()
    };
    assert!(text.contains("base_dir"));
    assert_eq!(b.read(&mut [0]).await.unwrap(), 0);
}

#[tokio::test]
async fn the_accepted_offset_is_the_length_here_and_no_frame_can_exceed_the_remainder() {
    let y = Files::new();
    let requester = y.requester();
    for size in [0, MAX_FRAME as u32 + 1, 412] {
        let mut part = y.dir.download(10, 512, [4; 32]).unwrap();
        if part.offset() == 0 {
            part.write(&[0; 101]).unwrap();
        }
        drop(part);
        let (a, mut b) = duplex(4096);
        let (got, ()) = tokio::join!(requester.fetch(a, NEED, 10, None), async {
            offer(&mut b, offered()).await;
            let accept: BaseAccept = decode(&receive(&mut b, 10, vec![]).await.unwrap()).unwrap();
            assert_eq!(accept.offset, 101);
            b.write_u32(size).await.unwrap();
        });
        assert!(got.is_err());
        assert_eq!(y.dir.download(10, 512, [4; 32]).unwrap().offset(), 101);
    }
}

#[tokio::test]
async fn a_complete_checked_file_needs_no_base_end() {
    let x = Files::new();
    let y = Files::new();
    let requester = y.requester();
    let file = x.publish(10, 19);
    let (a, mut b) = duplex(4096);
    let (got, ()) = tokio::join!(requester.fetch(a, NEED, 10, None), async {
        offer(
            &mut b,
            BaseOffer {
                meta: meta(10),
                len: file.file_len(),
                sha256: file.sha256(),
            },
        )
        .await;
        let accept: BaseAccept = decode(&receive(&mut b, 10, vec![]).await.unwrap()).unwrap();
        assert_eq!(accept.offset, 0);
        send(&mut b, &fs::read(file.path()).unwrap()).await.unwrap();
        drop(b);
    });
    let Outcome::Ready(ready) = got.unwrap() else {
        panic!()
    };
    assert_eq!(ready.file().sha256(), file.sha256());
}

#[tokio::test]
async fn wrong_sha_or_metadata_removes_the_new_download() {
    let x = Files::new();
    let y = Files::new();
    let requester = y.requester();
    let file = x.publish(10, 19);
    for (wrong_sha, end) in [(true, true), (true, false), (false, true)] {
        let (a, mut b) = duplex(4096);
        let mut claim = BaseOffer {
            meta: meta(10),
            len: file.file_len(),
            sha256: file.sha256(),
        };
        if wrong_sha {
            claim.sha256[0] ^= 1;
        } else {
            claim.meta.taken_ms += 1;
        }
        let (got, ()) = tokio::join!(requester.fetch(a, NEED, 10, None), async {
            offer(&mut b, claim).await;
            let accept: BaseAccept = decode(&receive(&mut b, 10, vec![]).await.unwrap()).unwrap();
            assert_eq!(accept.offset, 0);
            send(&mut b, &fs::read(file.path()).unwrap()).await.unwrap();
            if end {
                control(&mut b, &End::BaseEnd).await.unwrap();
            }
            drop(b);
        });
        assert!(got.is_err());
        assert!(y.empty());
    }
}

#[tokio::test]
async fn the_donor_checks_the_count_and_the_offset() {
    let donor = Donor::new(&Lifecycle::default());
    let x = Files::new();
    x.publish(10, 7);
    let (a, mut b) = duplex(4096);
    control(&mut b, &(10u64, Reason::Behind, MAX_REFUSED + 1))
        .await
        .unwrap();
    let error = donor
        .serve(a, 2, Some(x.supply()), no_take)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("too many"));
    let (a, mut b) = duplex(4096);
    let (sent, ()) = tokio::join!(donor.serve(a, 2, Some(x.supply()), no_take), async {
        let file = ask(&mut b).await;
        control(
            &mut b,
            &BaseAccept {
                offset: file.len + 1,
            },
        )
        .await
        .unwrap();
    });
    assert!(sent.unwrap_err().to_string().contains("offset"));
}

/// the limit of a hold belongs to the file: a peer that takes the same one again before each cut, while the files of
/// the donor lie further and further apart, does not move it. a file that the log was cut past is offered no more
#[tokio::test]
async fn a_peer_that_comes_back_again_and_again_moves_no_limit() {
    // twice the distance at the first offer
    for (hold_slots, limit) in [(50, 50), (0, 40)] {
        let donor = Donor::new(&Lifecycle {
            transfer_hold_slots: hold_slots,
            ..Lifecycle::default()
        });
        for newest in (30..=100).step_by(10) {
            let again = donor.offers(2, 10, newest - 10);
            assert_eq!(again.is_ok(), newest <= 10 + limit, "{newest}");
            drop(again);
            for cursor in [newest, newest + 9] {
                let held = !donor.permits(Instant::now(), cursor, newest - 10);
                assert_eq!(held, cursor <= 10 + limit, "{hold_slots}: {cursor}");
            }
        }
        // nor does one that takes each newest file: the oldest of its holds ends in time
        for newest in (110..=300).step_by(10) {
            assert!(donor.offers(2, newest, 10).is_ok());
            let cursor = newest + 9;
            let base = donor.limits(Instant::now(), cursor, newest - 10).limit;
            assert!(cursor - base <= limit, "{hold_slots}: {cursor}");
            assert!(donor.permits(Instant::now(), cursor, base));
        }
    }
}

/// an offer and a cut are two steps under one lock. the donor chooses a file before its offer, and the log can be cut
/// past it meanwhile: then the peer asks again. until the offer it holds nothing, however long it says nothing
#[tokio::test]
async fn a_file_below_a_permitted_cut_is_not_offered() {
    let donor = Donor::new(&Lifecycle::default());
    let (x, y) = (Files::new(), Files::new());
    x.publish(20, 10);
    let (a, _silent) = duplex(4096);
    let waits = donor.serve(a, 3, Some(x.supply()), no_take);
    tokio::pin!(waits);
    assert!(timeout(Duration::ZERO, &mut waits).await.is_err());
    for (to, offered) in [(20, true), (21, false)] {
        donor.forget(2);
        assert!(donor.permits(Instant::now(), 30, to));
        let got = y.fetch(&donor, x.supply(), |_| panic!()).await;
        assert_eq!(matches!(got, Outcome::Ready(_)), offered);
        assert_eq!(matches!(got, Outcome::None(BaseNone::Later)), !offered);
    }
}

/// a file of an older lineage is for the store of this node alone. it stays, and the peer gets a new one. a
/// learner after an offline recovery asks from the first slot of the new history on, and this log still begins at 0:
/// that is no reason to give it nothing
#[tokio::test]
async fn only_a_file_of_this_lineage_from_the_wanted_slot_on_is_offered() {
    let donor = Donor::new(&Lifecycle::default());
    let (x, y) = (Files::new(), Files::new());
    let older = Expected {
        lineage: [3; 16],
        ..expected()
    };
    let file = x.publish_of(older.clone(), 20, 10);
    x.publish(NEED.lowest - 1, 10);
    assert_eq!(x.supply().base, 0);
    let mut asked = None;
    let got = y.fetch(&donor, x.supply(), |slot| asked.replace(slot).is_none());
    assert!(matches!(got.await, Outcome::None(BaseNone::Later)));
    assert_eq!(asked, Some(10));
    assert!(x.dir.verify(file, &older).is_ok());
    x.publish(21, 10);
    let got = y.fetch(&donor, x.supply(), |_| panic!()).await;
    assert!(matches!(got, Outcome::Ready(ready) if ready.file().meta().next == 21));
}

#[tokio::test]
async fn a_node_without_a_supply_says_that_it_has_no_file() {
    let donor = Donor::new(&Lifecycle::default());
    let y = Files::new();
    let (a, b) = duplex(4096);
    let requester = y.requester();
    let (sent, got) = tokio::join!(
        donor.serve(a, 2, None, no_take),
        requester.fetch(b, NEED, 9, None)
    );
    sent.unwrap();
    assert!(matches!(got.unwrap(), Outcome::None(BaseNone::None)));
}
