use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};
use valkeyraft_resp::{encode, parse_request};

use super::output::{MAX_PENDING, SOFT_PENDING, SOFT_TIME};
use super::*;
use crate::testing::WAIT;

const MB: usize = 1024 * 1024;
/// what a pinned connection holds from its start
pub(crate) const FIXED: usize = 2 * READ_BUFFER;

/// the backend side of one pinned connection: it confirms SUBSCRIBE and the shard forms as valkey
/// does, answers PING, and sends what the test injects. dropping it closes the connection
pub(crate) struct Fake {
    pub(crate) inject: mpsc::UnboundedSender<Bytes>,
    /// no PING is answered while this is set, so no barrier is reached
    pub(crate) mute: Arc<AtomicBool>,
    pub(crate) registrations: Arc<Mutex<VecDeque<Bytes>>>,
    pub(crate) registration_count: Arc<std::sync::atomic::AtomicUsize>,
    slots: Arc<Semaphore>,
    generation: watch::Sender<u64>,
}

async fn answer(
    mut stream: TcpStream,
    mut injected: mpsc::UnboundedReceiver<Bytes>,
    mute: Arc<AtomicBool>,
    registrations: Arc<Mutex<VecDeque<Bytes>>>,
    registration_count: Arc<std::sync::atomic::AtomicUsize>,
) -> std::io::Result<()> {
    let mut input = BytesMut::new();
    let mut shards = Vec::<Bytes>::new();
    let mut resp3 = false;
    loop {
        tokio::select! {
            bytes = injected.recv() => {
                let Some(bytes) = bytes else { return Ok(()) };
                stream.write_all(&bytes).await?;
            }
            read = stream.read_buf(&mut input) => {
                if read? == 0 {
                    return Ok(());
                }
                let mut output = BytesMut::new();
                while let Ok(Some((argv, used))) = parse_request(&input) {
                    input.advance(used);
                    let mut confirm = |kind, name: Option<&Bytes>, count: usize| {
                        let at = output.len();
                        output.extend_from_slice(&confirmation(kind, name, count));
                        if !resp3 {
                            output[at] = b'*';
                        }
                    };
                    match &argv[0].to_ascii_uppercase()[..] {
                        b"INFO" => encode::bulk(&mut output, b"run_id:1\r\n"),
                        b"CLIENT" if argv[1].eq_ignore_ascii_case(b"id") => {
                            encode::integer(&mut output, 1)
                        }
                        b"CLIENT" if argv[1].eq_ignore_ascii_case(b"trackinginfo") => {
                            output.extend_from_slice(if resp3 {
                                b"%3\r\n$5\r\nflags\r\n~1\r\n$2\r\non\r\n$8\r\nredirect\r\n:0\r\n$8\r\nprefixes\r\n*0\r\n"
                            } else {
                                b"*6\r\n$5\r\nflags\r\n*1\r\n$2\r\non\r\n$8\r\nredirect\r\n:0\r\n$8\r\nprefixes\r\n*0\r\n"
                            });
                        }
                        b"HELLO" => {
                            resp3 = argv[1] == "3";
                            output.extend_from_slice(if resp3 { b"%0\r\n" } else { b"*0\r\n" });
                        }
                        b"RESET" => {
                            resp3 = false;
                            shards.clear();
                            output.extend_from_slice(b"+RESET\r\n");
                        }
                        b"PING" if mute.load(Ordering::Relaxed) => {}
                        b"PING" => encode::bulk(&mut output, argv.get(1).map_or(b"PONG", |t| t)),
                        b"GET" => encode::bulk(&mut output, b"cache-value"),
                        b"EVALSHA_RO" => encode::bulk(&mut output, &argv[1]),
                        b"EXISTS" | b"XREAD" => {
                            registration_count.fetch_add(1, Ordering::Relaxed);
                            let next = registrations.lock().unwrap().pop_front();
                            let default = if argv[0].eq_ignore_ascii_case(b"EXISTS") { b":1\r\n".as_slice() } else { b"*-1\r\n" };
                            output.extend_from_slice(next.as_deref().unwrap_or(default));
                        }
                        b"SUBSCRIBE" => confirm("subscribe", argv.get(1), 1),
                        b"PSUBSCRIBE" => confirm("psubscribe", argv.get(1), 1),
                        b"UNSUBSCRIBE" => confirm("unsubscribe", argv.get(1), 0),
                        b"PUNSUBSCRIBE" => confirm("punsubscribe", argv.get(1), 0),
                        b"SSUBSCRIBE" => argv[1..].iter().for_each(|name| {
                            if !shards.contains(name) {
                                shards.push(name.clone());
                            }
                            confirm("ssubscribe", Some(name), shards.len());
                        }),
                        b"SUNSUBSCRIBE" => {
                            let all = std::mem::take(&mut shards);
                            let names = if argv.len() > 1 { &argv[1..] } else { &all[..] };
                            shards = all.clone();
                            for name in names {
                                shards.retain(|held| held != name);
                                confirm("sunsubscribe", Some(name), shards.len());
                            }
                            if names.is_empty() {
                                confirm("sunsubscribe", None, 0);
                            }
                        }
                        // any other command runs, as a write would
                        _ => output.extend_from_slice(b"+OK\r\n"),
                    }
                }
                stream.write_all(&output).await?;
            }
        }
    }
}

pub(crate) const CONFIRMED: &[u8] = b">3\r\n$9\r\nsubscribe\r\n$1\r\nc\r\n:1\r\n";

fn confirmation(kind: &str, name: Option<&Bytes>, count: usize) -> Bytes {
    let mut buf = BytesMut::from(&b">3\r\n"[..]);
    encode::bulk(&mut buf, kind.as_bytes());
    match name {
        Some(name) => encode::bulk(&mut buf, name),
        None => encode::null(&mut buf, true),
    }
    encode::integer(&mut buf, count as i64);
    buf.freeze()
}

impl Fake {
    /// a RESP3 pinned connection to a new fake backend
    pub(crate) async fn start(subscribers: &Arc<Subscribers>) -> (Fake, Pin) {
        Self::start_with_output(subscribers, None).await
    }

    pub(crate) async fn start_with_output(
        subscribers: &Arc<Subscribers>,
        output: Option<Arc<Subscription>>,
    ) -> (Fake, Pin) {
        Self::start_with_protocol(subscribers, output, true).await
    }

    pub(crate) async fn start_with_protocol(
        subscribers: &Arc<Subscribers>,
        output: Option<Arc<Subscription>>,
        resp3: bool,
    ) -> (Fake, Pin) {
        let (fake, conn, changes, slot) = Self::connect(false).await;
        let conn = conn.with_guard(pinnable);
        let pin = Pin::start(conn, changes, slot, resp3, subscribers.clone(), output);
        pin.quiet_barrier().await.unwrap();
        (fake, pin)
    }

    async fn connect(resp3: bool) -> (Self, Pinned, watch::Receiver<u64>, OwnedSemaphorePermit) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (inject, injected) = mpsc::unbounded_channel();
        let mute = Arc::new(AtomicBool::new(false));
        let muted = mute.clone();
        let registrations = Arc::new(Mutex::new(VecDeque::new()));
        let registration_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let scripted = registrations.clone();
        let registered = registration_count.clone();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            // the test judges what the pinned side saw; a reset by it is part of a test
            let _ = answer(stream, injected, muted, scripted, registered).await;
        });
        let conn = Pinned::connect_with_protocol(&addr, resp3).await.unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let slot = slots.clone().try_acquire_owned().unwrap();
        let (generation, changes) = watch::channel(0);
        let fake = Fake {
            inject,
            mute,
            registrations,
            registration_count,
            slots,
            generation,
        };
        (fake, conn, changes, slot)
    }

    pub(crate) async fn redirect(
        subscribers: Arc<Subscribers>,
        target: Arc<Subscription>,
    ) -> (Self, Arc<RedirectSink>) {
        let (fake, conn, changes, slot) = Self::connect(true).await;
        let sink = RedirectSink::start(conn, changes, slot, target.clone(), subscribers);
        target.attach_redirect(&sink);
        (fake, sink)
    }

    async fn alone() -> (Fake, Pin) {
        Fake::start(&Arc::new(Subscribers::new(0))).await
    }

    pub(crate) fn send(&self, frame: Bytes) {
        self.inject.send(frame).unwrap();
    }

    pub(crate) fn available_slots(&self) -> usize {
        self.slots.available_permits()
    }

    /// the connection ended, its slot is free and it holds no memory, though nobody reads its output
    async fn released(&self, pin: &Pin) {
        timeout(WAIT, async {
            pin.subscription.output.closed().await;
            drop(self.slots.acquire().await.unwrap());
        })
        .await
        .expect("the slot is released");
        holds(pin, 0).await;
    }
}

pub(crate) fn message(len: usize) -> Bytes {
    let mut buf = BytesMut::from(&b">3\r\n$7\r\nmessage\r\n$1\r\nc\r\n"[..]);
    encode::bulk(&mut buf, &vec![b'x'; len]);
    buf.freeze()
}

fn smessage(channel: &[u8], payload: &[u8]) -> Bytes {
    let mut buf = BytesMut::from(&b">3\r\n$8\r\nsmessage\r\n"[..]);
    encode::bulk(&mut buf, channel);
    encode::bulk(&mut buf, payload);
    buf.freeze()
}

fn argv(words: &[&str]) -> Vec<Bytes> {
    words.iter().map(|w| Bytes::from(w.to_string())).collect()
}

/// the client that `origin` redirects its invalidations to, and another tracker that names it too
pub(crate) struct Recipient {
    target: Arc<Subscription>,
    survivor: Arc<Subscription>,
    route: Weak<RedirectSink>,
}

impl Recipient {
    pub(crate) fn of(origin: &Arc<Subscription>) -> Recipient {
        let all = Subscribers::new(0);
        let (target, survivor) = (all.add(0), all.add(2));
        let sink = RedirectSink::fake(4);
        target.attach_redirect(&sink);
        let route = Arc::downgrade(&sink);
        origin.set_tracking(&all, true, Some(Redirect::new(3, &target, sink.clone())));
        survivor.set_tracking(&all, true, Some(Redirect::new(3, &target, sink)));
        Recipient {
            target,
            survivor,
            route,
        }
    }

    /// `origin` has ended: the target goes on with one reset of its cache, and the other tracker with
    /// its route (B5)
    pub(crate) fn settled(&self) {
        assert!(self.target.output.is_open(), "the recipient goes on");
        assert_eq!(self.target.output.queued(), 1);
        assert!(self.survivor.output.is_open() && self.survivor.cache_recipient().is_some());
        let route = self.target.incoming_redirect().expect("the shared route");
        assert!(self.route.ptr_eq(&Arc::downgrade(&route)));
    }
}

/// the one client that has a pinned connection
pub(crate) fn only(all: &Subscribers) -> Arc<Subscription> {
    let live: Vec<_> = all.live().collect();
    assert_eq!(live.len(), 1);
    live[0].clone()
}

/// waits until `pin` holds `bytes`. a frame that needs a buffer of its own is counted before it is read:
/// this shows what is counted, and only a barrier shows that the last one is queued
async fn holds(pin: &Pin, bytes: usize) {
    let account = &pin.subscription.account;
    let reached = timeout(WAIT, async {
        while account.held() != bytes {
            sleep(Duration::from_millis(1)).await;
        }
    });
    let reached = reached.await;
    assert!(reached.is_ok(), "{} of {bytes}", account.held());
}

/// the queue up to a mark, as text
async fn until_mark(pin: &Pin) -> Vec<String> {
    let mut frames = Vec::new();
    let mark = async {
        while let Some(Item::Frame(frame, _)) = pin.subscription.output.next().await {
            frames.push(String::from_utf8_lossy(&frame).into_owned());
        }
    };
    timeout(WAIT, mark).await.expect("a mark");
    frames
}

fn text(frames: &[Bytes]) -> Vec<String> {
    let text = |frame: &Bytes| String::from_utf8_lossy(frame).into_owned();
    frames.iter().map(text).collect()
}

/// what the proxy holds for a client that does not read is bounded and counted as
/// it is allocated, and at the bound the slot and the memory are free without the client's help
#[tokio::test]
async fn an_unread_backlog_closes_at_the_bound() {
    let (fake, pin) = Fake::alone().await;
    let held = |count: usize| FIXED + count * (message(MB).len() + FRAME_COST);
    let most = (1..).find(|n| held(*n) > MAX_PENDING).unwrap() - 1;
    for _ in 0..most {
        fake.send(message(MB));
    }
    holds(&pin, held(most)).await;
    assert!(pin.subscription.output.is_open());
    fake.send(message(MB));
    fake.released(&pin).await;
    assert!(pin.subscription.output.next().await.is_none());
}

/// small frames are held apart from the buffer they were read into, so a few that wait do
/// not keep the memory of the many that do not
#[tokio::test]
async fn small_frames_cost_their_own_size() {
    let (fake, pin) = Fake::alone().await;
    let lens = [10, 9_000, 100, 16_000, 0];
    for _ in 0..50 {
        lens.iter().for_each(|len| fake.send(message(*len)));
    }
    let round: usize = lens.iter().map(|l| message(*l).len() + FRAME_COST).sum();
    holds(&pin, FIXED + 50 * round).await;
    for _ in 0..49 * lens.len() {
        let item = pin.subscription.output.next().await;
        let Some(Item::Frame(frame, _)) = item else {
            panic!("a frame");
        };
        // nothing else refers to its memory, which is what the relay needs to change it in place
        assert!(frame.try_into_mut().is_ok());
    }
    holds(&pin, FIXED + round).await;
}

#[tokio::test]
async fn giving_up_the_pin_keeps_the_live_monitor_output_chargeable() {
    let subscribers = Arc::new(Subscribers::new(2 * FIXED));
    let (_fake, pin) = Fake::start(&subscribers).await;
    let monitor = subscribers.monitor(Some(pin.subscription().clone()), &"default".into());
    pin.leave(true).await;
    assert!(monitor.output.is_open());

    subscribers.monitor_line(0, "127.0.0.1:7000", &["PING".into()]);
    let item = timeout(WAIT, monitor.output.next()).await;
    let Ok(Some(Item::Monitor(batch, charge))) = item else {
        panic!("expected a charged MONITOR line");
    };
    let frame = batch.frame(0).unwrap();
    assert!(frame.ends_with(b" [0 127.0.0.1:7000] \"PING\"\r\n"));
    assert_eq!(monitor.account.held(), charge.bytes);
    assert_eq!(subscribers.budget.used(), charge.bytes);
    drop(charge);
    assert_eq!(monitor.account.held(), 0);
    assert_eq!(subscribers.budget.used(), 0);
}

#[tokio::test]
async fn paused_monitor_keeps_already_admitted_output_and_its_identity() {
    let all = Subscribers::new(0);
    let user = Bytes::from_static(b"observer");
    let monitor = all.monitor(None, &user);
    all.monitor_line(0, "test", &["PING".into(), "before-pause".into()]);
    monitor.pause_monitoring();
    assert!(!all.has_monitors());
    assert!(monitor.has_pinned_output() && monitor.monitor_user_is(&user));
    all.monitor_line(0, "test", &["PING".into(), "while-paused".into()]);
    assert_eq!(monitor.output.queued(), 1);
    assert!(matches!(
        monitor.output.next().await,
        Some(Item::Monitor(batch, _))
            if batch.frame(0).is_some_and(|frame| frame.ends_with(b" \"PING\" \"before-pause\"\r\n"))
    ));
    monitor.stop_monitoring();
    assert!(!monitor.has_pinned_output());
    assert!(monitor.output.is_open());
}

#[tokio::test]
async fn monitor_targets_share_one_encoded_frame() {
    let all = Subscribers::new(0);
    let first = all.monitor(None, &"first".into());
    let second = all.monitor(None, &"second".into());
    let commands = [
        [Bytes::from_static(b"PING")],
        [Bytes::from_static(b"DBSIZE")],
    ];
    all.monitor_lines(
        "127.0.0.1:7000",
        commands.iter().map(|argv| (0, argv.as_slice())),
    );
    let item = |monitor: Arc<Subscription>| async move {
        assert_eq!(monitor.output.queued(), 1);
        let Some(Item::Monitor(batch, charge)) = monitor.output.next().await else {
            panic!("expected a MONITOR batch");
        };
        assert_eq!(charge.bytes, batch.charge + FRAME_COST);
        assert_eq!(monitor.account.held(), charge.bytes);
        [batch.frame(0).unwrap(), batch.frame(1).unwrap()]
    };
    let first = timeout(WAIT, item(first)).await.unwrap();
    let second = timeout(WAIT, item(second)).await.unwrap();
    assert!(first[0].ends_with(b" \"PING\"\r\n"));
    assert!(first[1].ends_with(b" \"DBSIZE\"\r\n"));
    for (first, second) in first.iter().zip(&second) {
        assert_eq!(first.as_ptr(), second.as_ptr());
    }
}

#[tokio::test]
#[ignore = "measure batched MONITOR admission and rendering in release"]
async fn monitor_release_batch_cost() {
    const LINES: usize = 4_000;
    let commands: Vec<_> = (0..LINES)
        .map(|index| {
            [
                Bytes::from_static(b"SET"),
                format!("model:{index}").into(),
                "value".into(),
            ]
        })
        .collect();
    for count in [0, 32, 250] {
        let all = Subscribers::new(1024 * MB);
        let monitors: Vec<_> = (0..count)
            .map(|_| all.monitor(None, &"viewer".into()))
            .collect();
        let started = std::time::Instant::now();
        all.monitor_lines(
            "127.0.0.1:7000",
            commands.iter().map(|argv| (0, argv.as_slice())),
        );
        let admission = started.elapsed();
        let mut first_render = std::time::Duration::ZERO;
        let mut remaining = std::time::Duration::ZERO;
        let mut charged = 0;
        for (index, monitor) in monitors.iter().enumerate() {
            assert_eq!(monitor.output.queued(), 1);
            let Some(Item::Monitor(batch, charge)) = monitor.output.next().await else {
                panic!("expected one batch");
            };
            let started = std::time::Instant::now();
            for line in 0..LINES {
                std::hint::black_box(batch.frame(line).unwrap());
            }
            if index == 0 {
                first_render = started.elapsed();
            } else {
                remaining += started.elapsed();
            }
            charged += charge.bytes;
        }
        println!(
            "{count} recipients: admission {admission:?}, first render {first_render:?}, remaining reads {remaining:?}, {charged} total bytes charged"
        );
    }
}

#[tokio::test]
async fn an_exec_tracking_snapshot_keeps_its_charge_until_reply_construction() {
    let (_fake, pin) = Fake::alone().await;
    let mut registration = pin.registration(0, Vec::new(), false);
    let snapshot = registration.collect_info();
    registration
        .before_apply(Instant::now() + WAIT)
        .await
        .unwrap();
    let frame = &snapshot.get().unwrap().frame;
    assert!(frame.starts_with(b"%3\r\n"));
    let size = frame.len() + FRAME_COST;
    drop(registration);
    assert_eq!(pin.subscription.account.held(), FIXED + size);
    drop(snapshot);
    assert_eq!(pin.subscription.account.held(), FIXED);
}

#[tokio::test]
async fn tracking_reset_is_shared_and_failed_registration_keeps_the_recipient_open() {
    let all = Arc::new(Subscribers::new(0));
    let first = all.add(11);
    let second = all.add(12);
    let recipient = all.add(0);
    let sink = RedirectSink::fake(13);
    let (_fake, pin) = Fake::start_with_output(&all, Some(first.clone())).await;
    first.set_tracking(&all, true, Some(Redirect::new(5, &recipient, sink.clone())));
    second.set_tracking(&all, true, Some(Redirect::new(5, &recipient, sink)));

    all.quorum_lost();
    assert_eq!(recipient.output.queued(), 1);
    assert!(matches!(
        recipient.output.next().await,
        Some(Item::Invalidate {
            redirected: true,
            ..
        })
    ));
    assert!(first.output.is_open() && second.output.is_open());

    let registration = pin.registration(0, vec![Bytes::from_static(b"key")], false);
    registration.fail();
    assert!(registration.failed() && first.output.is_closed());
    assert!(recipient.output.is_open() && second.output.is_open());
    assert!(matches!(
        recipient.output.next().await,
        Some(Item::Invalidate {
            redirected: true,
            ..
        })
    ));
}

#[tokio::test]
async fn tracking_recipient_lifetime_by_origin_exit_and_target_kind() {
    #[derive(Clone, Copy, Debug)]
    enum Exit {
        Socket,
        SocketDuringExec,
        Quit,
        Reset,
        TrackingOff,
        DeletedUser,
        RevokedChannels,
        LostMonitor,
        RevokedMonitor,
        OutputLimit,
        NodeLimit,
        LargestHolder,
        WriterDeadline,
        BackendRecovery,
        NodeShutdown,
    }

    #[derive(Clone, Copy, Debug)]
    enum Target {
        Resp2Subscribed,
        Resp2Bare,
        Resp3,
        Own,
    }

    use Exit::*;
    use Target::*;
    for exit in [
        Socket,
        SocketDuringExec,
        Quit,
        Reset,
        TrackingOff,
        DeletedUser,
        RevokedChannels,
        LostMonitor,
        RevokedMonitor,
        OutputLimit,
        NodeLimit,
        LargestHolder,
        WriterDeadline,
        BackendRecovery,
        NodeShutdown,
    ] {
        for kind in [Resp2Subscribed, Resp2Bare, Resp3, Own] {
            let case = format!("{exit:?}, {kind:?}");
            let all = Subscribers::new(MB);
            let origin = all.add(1);
            let survivor = all.add(2);
            let own = matches!(kind, Own);
            let target = if own { origin.clone() } else { all.add(0) };
            let shared = if own {
                origin.set_tracking(&all, true, Some(Redirect::on_pin(1, &origin, 1)));
                None
            } else {
                if matches!(kind, Resp2Subscribed) {
                    target.record(&argv(&["SUBSCRIBE", "__redis__:invalidate"]));
                }
                let sink = RedirectSink::fake(4);
                target.attach_redirect(&sink);
                origin.set_tracking(&all, true, Some(Redirect::new(3, &target, sink.clone())));
                let identity = Arc::downgrade(&sink);
                survivor.set_tracking(&all, true, Some(Redirect::new(3, &target, sink)));
                Some(identity)
            };
            match exit {
                Socket | SocketDuringExec => {
                    let in_flight =
                        matches!(exit, SocketDuringExec).then(|| OutputUnit::start(origin.clone()));
                    origin.client_left();
                    drop(in_flight);
                    origin.close();
                }
                Quit | Reset | TrackingOff => {
                    origin.set_tracking(&all, false, None);
                    if matches!(exit, Quit) {
                        origin.close();
                    }
                }
                DeletedUser | WriterDeadline => {
                    assert_eq!(origin.close_origin(), 1);
                }
                RevokedChannels => {
                    origin.set_user(&"gone".into());
                    origin.record(&argv(&["SUBSCRIBE", "c"]));
                    assert_eq!(all.revoke(&"gone".into(), &BTreeSet::new()), [1]);
                }
                LostMonitor => all
                    .monitor(Some(origin.clone()), &"gone".into())
                    .end_monitor(),
                RevokedMonitor => {
                    all.monitor(Some(origin.clone()), &"gone".into());
                    assert_eq!(all.revoke_monitors(&["gone".into()].into()), [1]);
                }
                OutputLimit => {
                    assert!(all.reserve(&origin, MAX_PENDING + 1, 0).is_err());
                }
                NodeLimit => assert!(all.reserve(&origin, MB + 1, 0).is_err()),
                LargestHolder => {
                    let _held = all.reserve(&origin, MB, 0).unwrap();
                    assert!(all.reserve(&survivor, 1, 0).is_ok());
                }
                BackendRecovery => all.close_all(),
                NodeShutdown => {
                    origin.close();
                    survivor.close();
                    target.close();
                }
            }
            assert!(origin.cache_recipient().is_none(), "{case}");
            assert_eq!(
                survivor.output.is_closed(),
                matches!(exit, BackendRecovery | NodeShutdown),
                "{case}"
            );
            let open = if own {
                matches!(exit, Reset | TrackingOff)
            } else {
                !matches!(exit, BackendRecovery | NodeShutdown)
            };
            assert_eq!(target.output.is_open(), open, "{case}");
            assert_eq!(target.output.queued(), usize::from(open && !own), "{case}");
            if open && let Some(identity) = shared {
                assert!(
                    Arc::downgrade(&target.incoming_redirect().unwrap()).ptr_eq(&identity),
                    "{case}"
                );
                assert!(survivor.cache_recipient().is_some(), "{case}");
                assert!(
                    matches!(
                        target.output.next().await,
                        Some(Item::Invalidate {
                            redirected: true,
                            ineligible: Ineligible::Defer,
                            ..
                        })
                    ),
                    "{case}"
                );
            }
        }
    }
}

#[tokio::test]
async fn target_loss_closes_the_recipient_and_origin_loss_does_not_mask_recovery() {
    for order in [
        "target eviction",
        "target revocation",
        "origin first",
        "recovery first",
    ] {
        let all = Subscribers::new(0);
        let origin = all.add(10);
        let other = all.add(11);
        let target = all.add(12);
        let unrelated = all.add(0);
        let sink = RedirectSink::fake(20);
        target.attach_redirect(&sink);
        origin.set_tracking(&all, true, Some(Redirect::new(2, &target, sink.clone())));
        other.set_tracking(&all, true, Some(Redirect::new(2, &target, sink)));
        match order {
            "target eviction" => {
                assert!(all.reserve(&target, MAX_PENDING + 1, 0).is_err());
            }
            "target revocation" => {
                target.set_user(&"target".into());
                target.record(&argv(&["SUBSCRIBE", "c"]));
                assert_eq!(all.revoke(&"target".into(), &BTreeSet::new()), [12]);
            }
            "origin first" => {
                origin.close_origin();
                assert!(target.output.is_open());
                assert_eq!(target.output.queued(), 1);
                all.close_all();
            }
            _ => {
                all.close_all();
                origin.close_origin();
            }
        }
        assert!(target.output.is_closed(), "{order}");
        assert_eq!(target.output.queued(), 0, "{order}");
        assert!(unrelated.output.is_open(), "{order}");
        if order.ends_with("first") {
            assert!(
                origin.output.is_closed() && other.output.is_closed(),
                "{order}"
            );
        }
    }
}

#[tokio::test]
async fn a_resp3_array_starting_with_a_pubsub_tag_is_a_reply() {
    let (fake, pin) = Fake::alone().await;
    assert!(
        pin.subscription
            .record(&["SUBSCRIBE".into(), "channel".into()])
    );
    let reply = Bytes::from_static(b"*3\r\n$7\r\nmessage\r\n$7\r\nchannel\r\n$1\r\nv\r\n");
    fake.send(reply.clone());
    let item = timeout(WAIT, pin.subscription.output.next()).await;
    assert!(matches!(item, Ok(Some(Item::Reply(frame, _))) if frame == reply));
}

/// a reply of many elements does not tell its size and is read into buffers of growing size: one
/// within the bound arrives, and a larger one closes
#[tokio::test]
async fn a_large_reply_of_many_elements_is_read_up_to_the_bound() {
    let element = [b"$1024\r\n", &[b'x'; 1024][..], b"\r\n"].concat();
    let reply = |elements: usize| {
        let mut buf = BytesMut::new();
        encode::array_header(&mut buf, elements);
        (0..elements).for_each(|_| buf.extend_from_slice(&element));
        buf.freeze()
    };
    let most = (MAX_PENDING - FIXED - FRAME_COST) / element.len() - 1;
    for elements in [17 * 1024, most] {
        let (fake, pin) = Fake::alone().await;
        let sent = reply(elements);
        fake.send(sent.clone());
        let item = timeout(WAIT, pin.subscription.output.next()).await;
        let Ok(Some(Item::Reply(frame, _charge))) = item else {
            panic!("{elements} elements");
        };
        assert!(frame == sent);
        let held = pin.subscription.account.held();
        assert_eq!(held, FIXED + sent.len() + FRAME_COST, "only what it takes");
    }
    let (fake, pin) = Fake::alone().await;
    fake.send(reply(most + 2));
    fake.released(&pin).await;
}

/// a single frame larger than the bound closes before it is buffered whole
#[tokio::test]
async fn a_frame_larger_than_the_bound_closes() {
    let (fake, pin) = Fake::alone().await;
    fake.send(message(2 * MAX_PENDING).slice(..MAX_PENDING + 4096));
    fake.released(&pin).await;
}

/// probe F2: the backend side closes under a client that does not read
#[tokio::test]
async fn a_closed_backend_side_releases_the_slot() {
    let (mut fake, pin) = Fake::alone().await;
    fake.send(message(10));
    fake.inject = mpsc::unbounded_channel().0;
    fake.released(&pin).await;
}

/// more than the soft limit for its time on end closes; less in between starts it again
#[tokio::test]
async fn a_backlog_above_the_soft_limit_closes_in_time() {
    let (fake, pin) = Fake::alone().await;
    let recipient = Recipient::of(&pin.subscription);
    let output = &pin.subscription.output;
    let frame = message(MB).len() + FRAME_COST;
    let above = SOFT_PENDING / MB + 1;
    (0..above).for_each(|_| fake.send(message(MB)));
    holds(&pin, FIXED + above * frame).await;
    // what the host may take between a frame and the stopped clock
    let margin = Duration::from_secs(10);
    tokio::time::pause();
    sleep(SOFT_TIME - margin).await;
    assert!(output.is_open());
    // below the limit for a moment
    for _ in 0..2 {
        assert!(matches!(output.next().await, Some(Item::Frame(..))));
    }
    tokio::time::resume();
    (0..2).for_each(|_| fake.send(message(MB)));
    holds(&pin, FIXED + above * frame).await;
    tokio::time::pause();
    sleep(SOFT_TIME - margin).await;
    assert!(output.is_open(), "the time starts again");
    sleep(2 * margin).await;
    tokio::time::resume();
    fake.released(&pin).await;
    recipient.settled();
}

/// a recipient that holds too much is closed, and can be a tracker itself
#[tokio::test]
async fn a_full_redirect_recipient_settles_its_own_route() {
    let all = Arc::new(Subscribers::new(0));
    let full = all.add(1);
    let next = Recipient::of(&full);
    let (fake, _sink) = Fake::redirect(all, full.clone()).await;
    let _held = full.account.owe(MAX_PENDING);
    fake.send(Bytes::from_static(
        b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n",
    ));
    timeout(WAIT, full.output.closed()).await.unwrap();
    next.settled();
}

/// while the node holds too much for its subscribers the one that holds most is closed, also
/// one that has given up its pinned connection; the others go on and the total is never passed
#[tokio::test]
async fn the_largest_holder_makes_room() {
    let total = 20 * MB;
    let all = Arc::new(Subscribers::new(total));
    let mut small = Vec::new();
    for _ in 0..2 {
        small.push(Fake::start(&all).await);
    }
    let (fake, mut large) = Fake::start(&all).await;
    let (other, mut left) = Fake::start(&all).await;
    let frame = message(MB).len() + FRAME_COST;
    (0..9).for_each(|_| other.send(message(MB)));
    holds(&left, FIXED + 9 * frame).await;
    // the last one is counted before it is read to its end
    left.barrier().await.unwrap();
    let left_subscription = left.subscription.clone();
    left.leave(false).await;
    assert_eq!(left_subscription.account.held(), 9 * frame);
    (0..7).for_each(|_| fake.send(message(MB)));
    holds(&large, FIXED + 7 * frame).await;

    // 16 MiB are held: the small ones take 3 each, which first the largest, that has left, then the
    // next largest makes room for
    for (n, (fake, pin)) in small.iter().enumerate() {
        (0..3).for_each(|_| fake.send(message(MB)));
        holds(pin, FIXED + 3 * frame).await;
        assert!(all.budget.used() <= total);
        assert_eq!(left_subscription.output.is_closed(), n == 1);
    }
    assert!(large.subscription.output.is_open());
    (0..5).for_each(|_| fake.send(message(MB)));
    holds(&large, FIXED + 12 * frame).await;
    (0..4).for_each(|_| small[0].0.send(message(MB)));
    fake.released(&large).await;
    assert!(large.barrier().await.is_err());
    holds(&small[0].1, FIXED + 7 * frame).await;
    assert!(all.budget.used() <= total);

    // the one that holds most asks for more itself
    (0..12).for_each(|_| small[0].0.send(message(MB)));
    small[0].0.released(&small[0].1).await;
    assert!(small[1].1.subscription.output.is_open());
    assert_eq!(all.budget.used(), FIXED + 3 * frame);
}

/// a client that takes more than the node has for one frame, while nobody holds more, is the
/// one that is closed. the buffer of a frame counts from before it is read
#[tokio::test]
async fn only_a_larger_holder_makes_room() {
    let all = Arc::new(Subscribers::new(20 * MB));
    let mut others = Vec::new();
    for _ in 0..3 {
        let (fake, pin) = Fake::start(&all).await;
        fake.send(message(MB));
        holds(&pin, FIXED + message(MB).len() + FRAME_COST).await;
        others.push((fake, pin));
    }
    let (fake, mut pin) = Fake::start(&all).await;
    pin.barrier().await.unwrap();
    assert!(until_mark(&pin).await.is_empty());
    let large = message(16 * MB);
    fake.send(large.slice(..MB));
    holds(&pin, FIXED + large.len() + FRAME_COST).await;
    fake.send(large.slice(MB..));
    pin.subscription.output.next().await;
    holds(&pin, FIXED).await;
    fake.send(message(18 * MB));
    fake.released(&pin).await;
    for (_, pin) in &others {
        assert!(pin.subscription.output.is_open());
    }
}

/// what a closed client still holds, a reply that it reads slowly, closes nobody else: the
/// total is that of the clients which are not closed
#[tokio::test]
async fn the_memory_of_a_closed_client_closes_no_other() {
    let all = Arc::new(Subscribers::new(20 * MB));
    let (_backend, slow) = Fake::start(&all).await;
    let reply = slow.subscription.account.owe(30 * MB);
    let mut others = Vec::new();
    let frame = message(MB).len() + FRAME_COST;
    for _ in 0..4 {
        // the first message closes the one that holds most
        let (fake, pin) = Fake::start(&all).await;
        (0..4).for_each(|_| fake.send(message(MB)));
        holds(&pin, FIXED + 4 * frame).await;
        assert!(slow.subscription.output.is_closed());
        others.push((fake, pin));
    }
    holds(&slow, 30 * MB).await;
    for (_, pin) in &others {
        assert!(pin.subscription.output.is_open());
    }
    assert_eq!(all.budget.used(), 4 * (FIXED + 4 * frame));
    // when room is needed again, it still holds most and is passed over
    let (_backend, large) = Fake::start(&all).await;
    let more = large.subscription.account.owe(8 * MB);
    others[0].0.send(message(MB));
    holds(&others[0].1, FIXED + 5 * frame).await;
    assert!(large.subscription.output.is_closed());
    assert!(all.budget.used() > 16 * MB);
    drop(more);
    others[0].1.subscription.output.next().await;
    // one that gave its connection up is not closed: its queue counts
    let (_fake, mut left) = others.pop().unwrap();
    left.barrier().await.unwrap();
    let left_subscription = left.subscription.clone();
    left.leave(false).await;
    assert_eq!(all.budget.used(), 3 * FIXED + 16 * frame);
    drop(reply);
    assert_eq!(all.budget.used(), 3 * FIXED + 16 * frame);
    assert_eq!(left_subscription.account.held(), 4 * frame);
}

/// a recovery closes every connection before its task notices, but takes nothing from a
/// client that gave its own up
#[tokio::test]
async fn a_recovery_closes_all_but_those_given_up() {
    let all = Arc::new(Subscribers::new(0));
    let open = all.add(101);
    let monitor = all.monitor(None, &"default".into());
    let (fake, mut left) = Fake::start(&all).await;
    fake.send(message(MB));
    holds(&left, FIXED + message(MB).len() + FRAME_COST).await;
    left.barrier().await.unwrap();
    let left_subscription = left.subscription.clone();
    left.leave(false).await;
    all.close_all();
    assert!(open.output.is_closed());
    assert!(open.pin.lock().unwrap().is_none());
    assert!(monitor.output.is_closed());
    let queued = left_subscription.output.next().await;
    assert!(matches!(queued, Some(Item::Frame(frame, _)) if frame == message(MB)));
}

/// what a client holds is freed on a thread of its own, whoever lets go of it last or closes it: the
/// store does both in its turns, and a million names take a long time
#[tokio::test]
async fn no_task_waits_until_what_a_client_held_is_freed() {
    struct Traced(std::sync::mpsc::Sender<std::thread::ThreadId>);
    impl AsRef<[u8]> for Traced {
        fn as_ref(&self) -> &[u8] {
            b"x"
        }
    }
    impl Drop for Traced {
        fn drop(&mut self) {
            let _ = self.0.send(std::thread::current().id());
        }
    }
    let (freed, at) = std::sync::mpsc::channel();
    let traced = || Bytes::from_owner(Traced(freed.clone()));
    let elsewhere = |count: usize| {
        for _ in 0..count {
            let thread = at.recv_timeout(WAIT).expect("freed");
            assert_ne!(thread, std::thread::current().id());
        }
        assert!(at.try_recv().is_err());
    };
    let all = Subscribers::new(0);
    let one = all.add(1);
    for name in ["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE"] {
        one.record(&[Bytes::from(name), traced()]);
    }
    let queue = || {
        let charge = one.account.charge(1, 0).unwrap();
        one.output.push(Item::Frame(traced(), charge))
    };
    assert!(queue());
    one.output.close();
    elsewhere(1);
    // a scan of the store that outlives the client
    let scan = all.holders();
    drop(one);
    assert!(at.try_recv().is_err());
    drop(scan);
    elsewhere(3);
    let left = all.add(2);
    let charge = left.account.charge(1, 0).unwrap();
    assert!(left.output.push(Item::Frame(traced(), charge)));
    left.output.leave();
    drop(left);
    elsewhere(1);
}

#[tokio::test]
async fn blocking_read_marks_the_entries_before_the_next_invalidation() {
    let (fake, pin) = Fake::alone().await;
    let output = &pin.subscription.output;
    let unit = OutputUnit::start(pin.subscription.clone());
    let marked = Arc::new(AtomicBool::new(false));
    let read = pin.blocking_read(0, None, None, marked.clone());
    let entries = b"*1\r\n*2\r\n$1\r\ns\r\n*0\r\n";
    let invalidation = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\ns\r\n";
    fake.registrations
        .lock()
        .unwrap()
        .push_back([entries.as_slice(), invalidation].concat().into());
    let argv = ["XREAD", "STREAMS", "s", "0"].map(Bytes::from);
    assert_eq!(
        read.read(0, argv.to_vec()).await.unwrap(),
        entries.as_slice()
    );
    assert!(marked.load(Ordering::Acquire));
    assert!(
        matches!(timeout(WAIT, output.next()).await.unwrap(), Some(Item::Mark(id)) if id == unit.id())
    );
    assert!(
        matches!(timeout(WAIT, output.next()).await.unwrap(), Some(Item::Frame(frame, _)) if frame == invalidation.as_slice())
    );
}

#[tokio::test]
async fn recovery_closes_bare_redirect_targets_after_the_sink_stops() {
    let all = Subscribers::new(0);
    let first = all.add(10);
    let target = all.add(0);
    let second = all.add(11);
    let unrelated = all.add(0);
    let sink = RedirectSink::fake(20);
    target.attach_redirect(&sink);
    first.set_tracking(&all, true, Some(Redirect::new(5, &target, sink.clone())));
    second.set_tracking(&all, true, Some(Redirect::new(5, &target, sink.clone())));
    let mut stopped = sink.closed();
    sink.stop();
    assert!(timeout(WAIT, stopped.changed()).await.unwrap().is_err());
    assert!(target.output.is_open());
    assert!(!target.has_pinned_output());

    all.close_all();

    assert!(first.output.is_closed());
    assert!(second.output.is_closed());
    assert!(target.output.is_closed());
    assert!(unrelated.output.is_open());
}

#[tokio::test]
async fn losing_a_redirect_sink_resets_the_recipient_and_notifies_the_origin() {
    let all = Arc::new(Subscribers::new(0));
    let origin = all.add(10);
    let target = all.add(0);
    let (fake, sink) = Fake::redirect(all.clone(), target.clone()).await;
    origin.set_tracking(&all, true, Some(Redirect::new(20, &target, sink.clone())));
    let mut ended = sink.closed();
    drop(fake.inject);
    assert!(timeout(WAIT, ended.changed()).await.unwrap().is_err());

    assert!(origin.output.is_open() && target.output.is_open());
    assert!(origin.cache_recipient().is_none());
    assert_eq!(target.output.queued(), 1);
    assert!(matches!(
        target.output.next().await,
        Some(Item::Invalidate {
            redirected: true,
            ineligible: Ineligible::Close,
            ..
        })
    ));
    assert!(origin.redirect_broken());
    assert!(all.reuse("1").is_none());
    assert_eq!(origin.output.queued(), 1);
    assert!(matches!(
        origin.output.next().await,
        Some(Item::Frame(frame, _)) if frame == b">2\r\n$21\r\ntracking-redir-broken\r\n:20\r\n"[..]
    ));
}

/// a node whose memory for subscribers is full: `holder` has all of it
fn full_node() -> (Arc<Subscribers>, Arc<Subscription>, Charge) {
    let all = Arc::new(Subscribers::new(MB));
    let holder = all.add(1);
    let held = holder.account.owe(MB);
    (all, holder, held)
}

#[tokio::test]
async fn a_redirected_invalidation_closes_the_largest_holder_and_not_its_recipient() {
    let (all, holder, _held) = full_node();
    let target = all.add(0);
    let (fake, _sink) = Fake::redirect(all.clone(), target.clone()).await;
    fake.send(Bytes::from_static(
        b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n",
    ));
    assert!(matches!(
        timeout(WAIT, target.output.next()).await.unwrap(),
        Some(Item::Redirected(..))
    ));
    assert!(target.output.is_open() && holder.output.is_closed());
}

#[tokio::test]
async fn the_notice_of_a_broken_redirect_closes_the_largest_holder_and_not_the_tracker() {
    let (all, holder, _held) = full_node();
    let (origin, target) = (all.add(10), all.add(0));
    let sink = RedirectSink::fake(4);
    origin.set_tracking(&all, true, Some(Redirect::new(20, &target, sink)));
    all.end_redirects(4, 0);
    assert!(origin.output.is_open() && holder.output.is_closed());
    assert!(matches!(
        origin.output.next().await,
        Some(Item::Frame(frame, _)) if frame.starts_with(redirect::REDIRECT_BROKEN)
    ));
}

#[tokio::test]
async fn changing_a_tracking_route_resets_the_previous_recipient() {
    let all = Subscribers::new(0);
    let origin = all.add(10);
    let old = all.add(0);
    let new = all.add(0);
    origin.set_tracking(
        &all,
        true,
        Some(Redirect::new(20, &old, RedirectSink::fake(1))),
    );
    origin.set_tracking(
        &all,
        true,
        Some(Redirect::new(21, &new, RedirectSink::fake(2))),
    );

    assert!(old.output.is_open() && new.output.is_open());
    assert_eq!(old.output.queued(), 1);
    assert!(matches!(
        old.output.next().await,
        Some(Item::Invalidate {
            redirected: true,
            ineligible: Ineligible::Defer,
            ..
        })
    ));
    assert_eq!(new.output.queued(), 0);
    let recipient = origin.cache_recipient().unwrap();
    assert!(Arc::ptr_eq(&recipient.output, &new));
}

#[tokio::test]
async fn the_cut_follows_the_retired_pins_last_admitted_frame() {
    for resp3 in [false, true] {
        for subscribe in ["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE"] {
            let all = Arc::new(Subscribers::new(0));
            let output = all.add(1);
            output.record(&argv(&[subscribe, "c"]));
            let unit = OutputUnit::start(output.clone());
            let mut encoded = BytesMut::from(message(1).as_ref());
            encoded[0] = if resp3 { b'>' } else { b'*' };
            let frame = encoded.freeze();
            let identity = output.pin.lock().unwrap().unwrap();
            let (running, started) = oneshot::channel();
            let (release, ready) = std::sync::mpsc::channel();
            let producer = output.clone();
            let admitted = frame.clone();
            let charge = output.account.charge(frame.len() + FRAME_COST, 0).unwrap();
            // model a worker already admitting a frame when retirement starts
            let task = tokio::task::spawn_blocking(move || {
                running.send(()).unwrap();
                ready.recv_timeout(WAIT).unwrap();
                assert!(producer.output.push(Item::Frame(admitted, charge)));
                assert!(producer.end_pin(identity));
            });
            let (asks, _) = mpsc::unbounded_channel();
            let pin = Pin {
                identity,
                asks,
                subscription: output.clone(),
                subscribers: all,
                task,
                retire: None,
                channel: None,
                db: Arc::default(),
                detached: Arc::default(),
            };
            timeout(WAIT, started).await.unwrap().unwrap();
            let retire = pin.retire(Vec::new());
            tokio::pin!(retire);
            tokio::select! {
                biased;
                () = &mut retire => panic!("retirement completed before the worker exited"),
                () = std::future::ready(()) => {}
            }
            release.send(()).unwrap();
            timeout(WAIT, retire).await.unwrap();

            assert_eq!(output.output.queued(), 2);
            assert!(
                matches!(output.output.next().await, Some(Item::Frame(found, _)) if found == frame),
                "the retirement mark passed the final frame for RESP3={resp3}, {subscribe}"
            );
            assert!(matches!(output.output.next().await, Some(Item::Mark(id)) if id == unit.id()));
            drop(unit);
            assert!(output.output.is_open());
            assert_eq!(output.account.held(), 0);
        }
    }
}

#[tokio::test]
async fn retiring_a_pin_clears_every_subscription_on_the_stable_output() {
    let (_fake, pin) = Fake::alone().await;
    let output = pin.subscription.clone();
    for subscribe in ["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE"] {
        output.record(&argv(&[subscribe, "c"]));
    }
    assert_eq!(output.counts(), (1, 1, 1));
    pin.retire(Vec::new()).await;
    assert!(output.output.is_open());
    assert_eq!(output.counts(), (0, 0, 0));
}

#[tokio::test]
async fn recycling_keeps_pubsub_pins_and_excludes_pins_that_have_tracked() {
    for tracked in [false, true] {
        let all = Arc::new(Subscribers::new(0));
        let (_fake, pin) = Fake::start(&all).await;
        let identity = pin.backend_id();
        if tracked {
            let deadline = Instant::now() + WAIT;
            for setting in ["ON", "OFF"] {
                let reply = pin
                    .control(argv(&["CLIENT", "TRACKING", setting]), true, deadline)
                    .await
                    .unwrap();
                assert_eq!(reply, b"+OK\r\n"[..]);
            }
        }
        pin.retire(Vec::new()).await;
        let _settled = timeout(
            WAIT,
            all.resets.clone().acquire_many_owned(MAX_PINNED as u32),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            all.reuse("1").map(|native| native.client_id()),
            (!tracked).then_some(identity),
        );
    }
}

#[tokio::test]
async fn only_the_current_unit_can_place_one_boundary() {
    let all = Subscribers::new(0);
    let output = all.add(0);
    let first = OutputUnit::start(output.clone());
    let previous = first.id();
    assert!(output.output.place(Some(previous)));
    assert!(!output.output.place(Some(previous)));
    assert!(matches!(output.output.next().await, Some(Item::Mark(id)) if id == previous));
    drop(first);
    let next = OutputUnit::start(output.clone());
    assert!(!output.output.place(Some(previous)));
    drop(next);
    assert!(output.output.is_closed());
}

#[tokio::test]
async fn canceling_between_the_pin_exit_and_boundary_closes_the_output() {
    let (fake, pin) = Fake::alone().await;
    let output = pin.subscription.clone();
    let unit = OutputUnit::start(output.clone());
    pin.leave(true).await;
    assert_eq!(fake.available_slots(), 1);
    assert!(output.output.is_open());
    drop(unit);
    assert!(output.output.is_closed());
}

#[test]
fn end_of_an_old_pin_cannot_retire_a_reused_native_id() {
    let all = Subscribers::new(0);
    let output = all.add(7);
    let previous = output.pin.lock().unwrap().unwrap();
    let replacement = PinIdentity {
        generation: 1,
        ..previous
    };
    *output.pin.lock().unwrap() = Some(replacement);
    assert!(!output.end_pin(previous));
    assert!(output.has_pinned_output());
    assert!(output.end_pin(replacement));
    assert!(output.output.is_open());
}

/// a client in a total that also holds 7 bytes of another one
fn in_total(budget: &Arc<Budget>) -> (Output, Arc<Account>) {
    let account = Account::new(budget.clone());
    (Output::new(account.clone()), account)
}

/// whatever closes a client takes what it holds out of the total, once. what it is given or
/// gives back later does not touch the total, and its own limit counts on
#[test]
fn a_closed_client_leaves_the_total_once() {
    let budget = Arc::new(Budget::new(100 * MB));
    let _other = Account::new(budget.clone()).owe(7);
    let ways: [fn(&Output); 4] = [
        |output| {
            output.close();
        },
        |output| {
            output.evict();
        },
        |output| {
            output.leave();
            output.evict();
        },
        |output| {
            output.close();
            output.close();
            output.evict();
        },
    ];
    for close in ways {
        let (output, account) = in_total(&budget);
        let mut in_hand = account.charge(2 * MB, 0).unwrap();
        let queued = account.charge(MB, 0).unwrap();
        assert!(output.push(Item::Frame(Bytes::new(), queued)));
        assert_eq!(budget.used(), 7 + 3 * MB);
        close(&output);
        assert_eq!((budget.used(), account.held()), (7, 2 * MB));
        let owed = account.owe(20 * MB);
        let late = account.charge(MB, 0).unwrap();
        in_hand.shrink(MB);
        assert_eq!((budget.used(), account.held()), (7, 22 * MB));
        assert_eq!(account.charge(11 * MB, 0).err(), Some(Full::Client));
        assert!(!output.push(Item::Frame(Bytes::new(), late)));
        drop((in_hand, owed));
        assert_eq!((budget.used(), account.held()), (7, 0));
    }
    // giving the connection up is no close, and no close follows it
    let (output, account) = in_total(&budget);
    let in_hand = account.charge(MB, 0).unwrap();
    output.leave();
    output.close();
    assert_eq!(budget.used(), 7 + MB);
    drop(in_hand);
    assert_eq!(budget.used(), 7);
}

/// a close at the same time as charges are taken and given back
#[test]
fn a_close_that_races_with_charges_keeps_the_total_right() {
    let budget = Arc::new(Budget::new(100 * MB));
    let _other = Account::new(budget.clone()).owe(7);
    for _ in 0..2000 {
        let (output, account) = in_total(&budget);
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                let mut held = VecDeque::new();
                start.wait();
                for bytes in 1..100 {
                    held.push_back(account.charge(bytes, 0).unwrap());
                    held.push_back(account.owe(bytes));
                    if held.len() > 6 {
                        held.pop_front();
                    }
                }
            });
            start.wait();
            output.close();
        });
        assert_eq!((budget.used(), account.held()), (7, 0));
    }
}

/// a client that gives its connection up frees the slot before it has its reply, and still gets what
/// was queued (comparison N4)
#[tokio::test]
async fn a_slot_is_free_when_the_client_has_left() {
    let (fake, mut pin) = Fake::alone().await;
    fake.send(message(1));
    pin.barrier().await.unwrap();
    let subscription = pin.subscription.clone();
    pin.leave(false).await;
    assert_eq!(fake.slots.available_permits(), 1);
    assert!(matches!(
        subscription.output.next().await,
        Some(Item::Frame(..))
    ));
    assert!(matches!(
        subscription.output.next().await,
        Some(Item::Mark(_))
    ));
    assert!(subscription.output.next().await.is_none());
}

/// decisions B4: a connection whose client gave it up or is gone is kept for the next client. one that
/// the node or the backend closed is not, and neither is one to another backend process
#[tokio::test]
async fn a_connection_is_used_again_once_its_client_has_left() {
    let all = Arc::new(Subscribers::new(0));
    let kept = || all.idle.lock().unwrap().len();
    // one that is not kept gets a moment to show up all the same
    let settled = async |keeps: usize| {
        let idle = async {
            while keeps == 0 || kept() != keeps {
                sleep(Duration::from_millis(1)).await;
            }
        };
        let span = if keeps == 0 {
            Duration::from_millis(100)
        } else {
            WAIT
        };
        let _ = timeout(span, idle).await;
    };
    for (how, keeps) in [("leaves", 1), ("is gone", 1), ("is closed", 0)] {
        let (fake, pin) = Fake::start(&all).await;
        match how {
            "leaves" => pin.leave(false).await,
            "is gone" => pin.subscription().client_left(),
            _ => {
                pin.subscription.output.close();
            }
        }
        drop(fake.slots.acquire().await.unwrap());
        settled(keeps).await;
        assert_eq!(kept(), keeps, "the client {how}");
        assert_eq!(all.reuse("1").is_some(), keeps == 1, "the client {how}");
    }
    for lost in ["backend", "process", "slot", "generation"] {
        let (fake, pin) = Fake::start(&all).await;
        let taken = (lost == "slot").then(|| fake.slots.clone());
        pin.leave(false).await;
        let _taken = taken.map(|slots| slots.try_acquire_owned().unwrap());
        if lost == "generation" {
            // the node recovers while the connection is being reset: nothing has run since `leave`
            fake.generation.send_modify(|g| *g += 1);
            all.close_all();
            all.clear_idle_pins();
        }
        let keeps = usize::from(!matches!(lost, "slot" | "generation"));
        settled(keeps).await;
        assert_eq!(kept(), keeps, "no {lost}");
        if lost == "backend" {
            drop(fake);
            let seen = async {
                while all.idle.lock().unwrap().iter().any(Pinned::is_idle) {
                    sleep(Duration::from_millis(1)).await;
                }
            };
            timeout(WAIT, seen).await.expect("its end is seen");
        }
        let run_id = if lost == "process" { "2" } else { "1" };
        assert!(all.reuse(run_id).is_none(), "no {lost}");
        assert_eq!(kept(), 0);
    }
}

/// decisions B4: a connection that waits for the answer to its RESET has one of a fixed number of places,
/// and gives it back when it is idle. without a free place it is closed and not reset
#[tokio::test]
async fn resets_in_flight_are_bounded() {
    let all = Arc::new(Subscribers::new(0));
    let free = || all.resets.available_permits();
    assert_eq!(free(), MAX_PINNED);

    let (fake, pin) = Fake::start(&all).await;
    fake.mute.store(true, Ordering::Relaxed);
    pin.leave(false).await;
    drop(fake.slots.acquire().await.unwrap());
    assert_eq!(
        free(),
        MAX_PINNED - 1,
        "the slot is free, the reset is not done"
    );

    let others = all.resets.clone();
    let others = others.try_acquire_many_owned(free() as u32).unwrap();
    let (second, pin) = Fake::start(&all).await;
    pin.leave(false).await;
    timeout(WAIT, second.inject.closed()).await.expect("closed");
    assert!(all.idle.lock().unwrap().is_empty());

    drop(others);
    let (_third, pin) = Fake::start(&all).await;
    pin.leave(false).await;
    timeout(WAIT, async {
        while all.idle.lock().unwrap().is_empty() || free() < MAX_PINNED - 1 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("idle, and its place is free");
}

/// decisions B6: every subscription has to be covered. a channel and a shard channel match a pattern; a
/// subscribed pattern has to be one literally, as far as valkey's strcmp reads it
#[test]
fn a_subscriber_is_covered_only_as_a_whole() {
    let allowed: BTreeSet<Bytes> = ["c*", "lit?", "[a-é]"].map(Bytes::from).into();
    let set = |names: &[&'static str]| names.iter().map(|n| Bytes::from(*n)).collect();
    for (channels, shards, patterns, covered) in [
        ([].as_slice(), [].as_slice(), [].as_slice(), true),
        (&["c", "c1", "lit1"], &["c2", "litx"], &["c*", "lit?"], true),
        (&["c1", "x"], &[], &[], false),
        (&["c1"], &["x"], &[], false),
        (&["lit"], &[], &[], false),
        (&[], &[], &["c1*"], false),
        (&[], &[], &["c*\0x"], true),
        (&["c*\0x"], &["lit\0"], &[], true),
        (&[], &[], &["\0"], false),
        // the first byte of é is above 127: signed, the range ends at a, and unsigned it begins there
        (&["a"], &["a"], &["[a-é]"], true),
        (&["b"], &[], &[], false),
        (&[], &["A"], &[], false),
    ] {
        let holder = Holder {
            user: Bytes::new(),
            channels: set(channels),
            patterns: set(patterns),
            shards: set(shards),
        };
        assert_eq!(
            holder.is_covered(&allowed),
            covered,
            "{channels:?} {shards:?} {patterns:?}"
        );
    }
}

/// what comes after a revocation is not queued, though the connection's task has not run yet
#[tokio::test]
async fn a_revoked_subscription_queues_nothing_more() {
    let (fake, mut pin) = Fake::alone().await;
    let subscription = pin.subscription.clone();
    subscription.set_user(&Bytes::from_static(b"u"));
    subscription.record(&argv(&["SUBSCRIBE", "c"]));
    fake.send(message(1));
    pin.barrier().await.unwrap();
    pin.subscribers.revoke(&"u".into(), &BTreeSet::new());
    // no await since: the connection's task still runs
    assert!(!pin.task.is_finished());
    let charge = subscription.account.owe(1);
    assert!(!subscription.output.push(Item::Frame(message(1), charge)));
    assert!(subscription.output.next().await.is_none());
    fake.released(&pin).await;
}

/// the mark that the store sends for an entry is one mark in the queue, at its place; the
/// client side takes part in neither. a client that has its reply already is sent none, and a mark
/// that reached no connection closes this one
#[tokio::test]
async fn a_mark_is_placed_by_the_backend() {
    let (fake, mut pin) = Fake::alone().await;
    pin.barrier().await.unwrap();
    assert!(until_mark(&pin).await.is_empty());
    let boundary = pin.boundary().unwrap();
    assert!(boundary.claim());
    assert!(boundary.placed());
    let mark = &boundary.mark;
    fake.send(message(1));
    fake.send(smessage(&mark.channel, b"no mark"));
    fake.send(smessage(&mark.channel, &mark.message));
    fake.send(message(2));
    assert_eq!(until_mark(&pin).await, text(&[message(1)]));
    pin.barrier().await.unwrap();
    assert_eq!(until_mark(&pin).await, text(&[message(2)]));

    let early = pin.boundary().unwrap();
    assert!(!early.placed());
    assert!(!early.claim(), "nobody waits for it");

    assert!(pin.subscription.output.is_open());
    pin.boundary().unwrap().lost();
    fake.released(&pin).await;
}

/// the private channel is the backend's business only: the client's confirmations are valkey's without
/// it, also when the client leaves every shard channel or names the private one
#[tokio::test]
async fn the_private_channel_stays_out_of_the_subscriptions() {
    let (fake, mut pin) = Fake::alone().await;
    let until = Instant::now() + WAIT;
    let on = |name: &str, n| confirmation("ssubscribe", Some(&Bytes::from(name.to_string())), n);
    let off = |name: &str, n| confirmation("sunsubscribe", Some(&Bytes::from(name.to_string())), n);
    let private = String::from_utf8(pin.channel.clone().unwrap().to_vec()).unwrap();

    let words = argv(&["SSUBSCRIBE", "a", "b", "a"]);
    pin.subscribe(words, false, until).await.unwrap();
    let want = [on("a", 1), on("b", 2), on("a", 2)];
    assert_eq!(until_mark(&pin).await, text(&want));
    pin.subscribe(argv(&["SUNSUBSCRIBE"]), false, until)
        .await
        .unwrap();
    assert_eq!(until_mark(&pin).await, text(&[off("a", 1), off("b", 0)]));
    // the private one was left with them and taken again
    let mark = pin.boundary().unwrap().mark;
    fake.send(smessage(&mark.channel, &mark.message));
    assert!(until_mark(&pin).await.is_empty());

    // the client's from now on, and the marks come on another one
    let words = argv(&["ssubscribe", "a", &private]);
    pin.subscribe(words, false, until).await.unwrap();
    assert_eq!(until_mark(&pin).await, text(&[on("a", 1), on(&private, 2)]));
    let moved = pin.boundary().unwrap().mark;
    assert_ne!(moved.channel, private);
    fake.send(smessage(private.as_bytes(), b"m"));
    fake.send(smessage(&moved.channel, &moved.message));
    let theirs = smessage(private.as_bytes(), b"m");
    assert_eq!(until_mark(&pin).await, text(&[theirs]));
    pin.subscribe(argv(&["SUNSUBSCRIBE"]), false, until)
        .await
        .unwrap();
    let want = [off("a", 1), off(&private, 0)];
    assert_eq!(until_mark(&pin).await, text(&want));

    // RESP2 has no private channel
    pin.switch_to_resp2(false).await.unwrap();
    assert_eq!(pin.subscription.output.queued(), 0);
    assert!(pin.boundary().is_none());
    pin.subscribe(argv(&["SUNSUBSCRIBE"]), false, until)
        .await
        .unwrap();
    assert_eq!(
        until_mark(&pin).await,
        ["*3\r\n$12\r\nsunsubscribe\r\n_\r\n:0\r\n"]
    );
}

/// a command that the routing must never send here is refused before the wire (the fake
/// backend would run it), also in a release build
#[tokio::test]
async fn a_write_never_reaches_the_unflagged_connection() {
    let (fake, mut pin) = Fake::alone().await;
    let until = Instant::now() + WAIT;
    let error = pin.run(vec![argv(&["SET", "k", "v"])], until).await;
    assert!(error.is_err());
    fake.released(&pin).await;
}
