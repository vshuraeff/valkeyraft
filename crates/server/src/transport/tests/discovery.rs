use super::*;
use crate::config::Config;
use valkeyraft_core::config::{ConfigState, First};
use valkeyraft_core::{Core, CoreConfig, WalRecord};
use valkeyraft_proto::{ChangeId, ConfigChange, Op};

#[tokio::test]
async fn a_candidate_takes_the_voters_links_in_either_order() {
    use valkeyraft_core::peers::Life;

    // promotions, n=2 seed 72. both ids have an empty second process, and that can have the history of the cluster too
    for (empty_first, history) in [(true, false), (true, true), (false, false), (false, true)] {
        timeout(WAIT, async {
            let (listener, addr) = listening(2).await;
            let mut transport = PeerTransport::start(listener, local(2), &[], false).unwrap();
            transport.replace_routes(&[], Some(0));
            let mut core = Core::new(CoreConfig::candidate(2, 2));
            let dial = async |id, run, empty: bool| {
                let mut head = fixture::head(id, 2);
                head.link.as_mut().unwrap().run = run;
                head.uid = run;
                head.joined = !empty;
                head.born = !empty;
                head.lineage = (history || !empty).then_some([1; 16]);
                let mut socket = TcpStream::connect(&addr.addr).await.unwrap();
                hello::write(&mut socket, &Hello::Hello(head))
                    .await
                    .unwrap();
                match hello::read(&mut socket).await.unwrap() {
                    Hello::Welcome { .. } => {
                        hello::write(&mut socket, &Hello::Confirm).await.unwrap();
                        Some(socket)
                    }
                    Hello::Refused { reason, .. } if reason == "duplicate_id" => None,
                    other => panic!("unexpected answer {other:?}"),
                }
            };
            let mut open = Vec::new();
            for id in [0, 1] {
                let socket = dial(id, 11, empty_first).await.unwrap();
                let link = next_link(&mut transport, id).await;
                let head = link.head();
                let life = Life {
                    uid: head.uid,
                    joined: head.joined,
                    born: head.born,
                    first: head.first,
                    lineage: head.lineage,
                };
                core.on_hello(0, id, life).unwrap();
                assert!(dial(id, 12, !empty_first).await.is_none());
                open.push((id, socket, link));
            }
            core.tick(10_000);
            let mut voters = Vec::new();
            for (id, mut socket, link) in open {
                transport.give_way(&link, core.gives_way(id));
                assert!(dial(id, 13, true).await.is_none());
                let other = dial(id, 14, false).await;
                if !empty_first {
                    assert!(other.is_none());
                    link.check_connected().unwrap();
                    continue;
                }
                let replacement = other.unwrap();
                assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
                assert!(matches!(
                    transport.next_event().await,
                    Some(PeerEvent::LinkDown { peer, .. }) if peer == id
                ));
                let voter = next_link(&mut transport, id).await;
                assert_eq!(voter.head().uid, 14);
                transport.give_way(&link, true);
                assert!(dial(id, 15, false).await.is_none());
                voter.check_connected().unwrap();
                voters.push((replacement, voter));
            }
        })
        .await
        .unwrap();
    }
}

/// the rule for a second hello stands twice. the walks of the simulator run `Links::judge`, and this one the server
#[tokio::test]
async fn a_second_hello_gets_the_verdict_of_the_core() {
    use valkeyraft_core::peers::{Dial, Life, Links, Side};

    const PEER: NodeId = 5;
    let life = |joined, lineage| Life {
        uid: 7,
        joined,
        born: joined,
        first: None,
        lineage,
    };
    let mut taken = 0;
    for bits in 0..128_u32 {
        let has = |bit: u32| bits & (1 << bit) != 0;
        let (open, lower, gives_way) = (has(0), has(1), has(2));
        // a node dials only while it has no link
        let dialing = has(3) && !open;
        let came = life(has(4), has(5).then_some([1; 16]));
        for dial in [4, 5, 6] {
            let run = if has(6) { 10 } else { 11 };
            let me = if lower { 1 } else { 9 };
            let mut links = Links::new(me);
            let mut fault = Fault::default();
            if open {
                let (run, dial, votes) = (10, 5, 0);
                links.opened(PEER, life(false, None), Dial { run, dial, votes });
                fault.remote = Some(hello::Link { run, dial, votes });
                fault.gives_way = gives_way;
            }
            if dialing {
                links.dialing(PEER);
                fault.dialing = true;
            }
            let votes = 0;
            let stamp = Dial { run, dial, votes };
            let core = links.judge(PEER, Side::Accepted, came, stamp, gives_way);
            let route = AcceptPeer {
                faults: watch::Sender::new(fault),
                serial: Default::default(),
            };
            let stamp = hello::Link { run, dial, votes };
            let server = route.lock(stamp, me < PEER, came.joined).await;
            let row = format!("{open} {lower} {gives_way} {dialing} {came:?} {run} {dial}");
            assert_eq!(server.map(|_| ()), core.map(|_| ()), "{row}");
            taken += usize::from(open && run != 10 && core.is_ok());
        }
    }
    // the row of `gives_way` was there: with one that has joined, for each lineage, side, dial and bit without a use
    assert_eq!(taken, 2 * 2 * 3 * 2);
}

fn settings(tls: Option<Arc<tls::PeerTls>>) -> LinkSettings {
    LinkSettings {
        tls: tls.map(|t| watch::channel(t).1),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_first_empty_list_and_a_stale_address_both_find_a_seed() {
    let dir = certificates::trial();
    for secure in [false, true] {
        let tls = |id| secure.then(|| certificates::load(&dir, id));
        for empty in [false, true] {
            timeout(WAIT, async {
                let (left, _) = listening(0).await;
                let (right, addr) = listening(1).await;
                let (other, redirect) = listening(2).await;
                let mut reply = fixture::head(1, 1);
                // The address in the reply is just text. Only the seed is dialed.
                reply.build = redirect.addr;
                let mut b = PeerTransport::open(
                    Some(right),
                    watch::channel(reply).1,
                    &[Peer {
                        id: 0,
                        addr: String::new(),
                    }],
                    false,
                    settings(tls(1)),
                    Default::default(),
                )
                .unwrap();
                let mut a = PeerTransport::open(
                    Some(left),
                    local(0),
                    &[],
                    false,
                    settings(tls(0)),
                    Default::default(),
                )
                .unwrap();
                let config = Config::parse(&format!(
                    r#"node_id = 0
                    cluster_name = "transport-test"
                    client_addr = "127.0.0.1:7000"
                    peer_addr = "127.0.0.1:7100"
                    backend_addr = "127.0.0.1:6380"
                    wal_dir = "w"
                    members = [{{id=0,addr="a:1"}}, {{id=1,addr="b:2"}}, {{id=2,addr="c:3"}}]
                    seeds = ["{}"]"#,
                    addr.addr
                ))
                .unwrap();
                let (core, peers) = if empty {
                    (CoreConfig::candidate(0, 0), vec![])
                } else {
                    (CoreConfig::new(0, 3), vec![(1, "127.0.0.1:1".into())])
                };
                let list = Participants::new(1, &Core::new(core), stay(&peers));
                a.set_participants(list, &config);
                let link = next_link(&mut a, 1).await;
                let reverse = next_link(&mut b, 0).await;
                a.set_quorum(true);
                a.stop_dialing();
                assert!(timeout(RETRY_MIN * 3, other.accept()).await.is_err());
                link.check_connected().unwrap();
                reverse.check_connected().unwrap();
                assert!(a.try_next_event().is_none());
            })
            .await
            .unwrap();
        }
    }
}

/// RING ADD: only a node without a table that has the id says that it is new. the question makes no route, and the answer
/// is a word of this build whatever stands there
#[tokio::test]
async fn a_probe_finds_only_a_new_node_with_its_id() {
    let dir = certificates::trial();
    for secure in [false, true] {
        let tls = |id| secure.then(|| certificates::load(&dir, id));
        let node = async |head: Head, peers: &[Peer]| {
            let (listener, addr) = listening(head.from).await;
            let from = head.from;
            let head = watch::channel(head).1;
            let tls = settings(tls(from));
            let node =
                PeerTransport::open(Some(listener), head, &[], false, tls, Default::default());
            let mut node = node.unwrap();
            node.replace_routes(peers, Some(0));
            (node, addr.addr)
        };
        let (asker, own) = node(fixture::head(0, 0), &[]).await;
        let asks_for = async |id, kind, addr: &str| {
            timeout(WAIT, asker.probe(id, kind, addr.into()))
                .await
                .unwrap()
        };
        let asks = async |id, addr: &str| asks_for(id, Kind::Data, addr).await;
        let new = fixture::head(2, 2);
        let (mut there, addr) = node(new.clone(), &[]).await;
        assert_eq!(asks(2, &addr).await, None);
        assert!(there.members.routes.lock().peers.is_empty() && there.try_next_event().is_none());
        let wrong_id = if secure { probe::TLS } else { "wrong_target" };
        assert_eq!(asks(1, &addr).await, Some(wrong_id));

        let mut other = new.clone();
        other.cluster_name = "other".into();
        let mut old = new.clone();
        old.profile = "older".into();
        let mut member = new.clone();
        member.first = Some(First::of(&ConfigState::genesis(3), None));
        let zero = [Peer { id: 0, addr: own }];
        for (head, peers, word) in [
            // it refuses a stranger without a reason, and tells nothing of its cluster
            (other, &[][..], "unknown_id"),
            (old, &[], "profile"),
            (member.clone(), &[], "unknown_id"),
            (member, &zero, "members"),
        ] {
            let (_there, addr) = node(head, peers).await;
            assert_eq!(asks(2, &addr).await, Some(word));
        }
        // the role is the word of the file there, and who does not fit without users is no arbiter
        let mut arbiter = new.clone();
        arbiter.role = "arbiter".into();
        let mut with_users = new.clone();
        with_users.initial_users = Some([1; 32]);
        for (kind, head, word) in [
            (Kind::Arbiter, &arbiter, None),
            (Kind::Data, &arbiter, Some("role")),
            (Kind::Arbiter, &new, Some("role")),
            (Kind::Arbiter, &with_users, Some("initial_users")),
        ] {
            let (_there, addr) = node(head.clone(), &[]).await;
            assert_eq!(asks_for(2, kind, &addr).await, word);
        }
        // a new node never says it, so whoever does has a table
        let role = Hello::Refused {
            reason: "role".into(),
            detail: String::new(),
            facts: hello::Facts::None,
        };
        let role = hello::encode(&role).unwrap();
        for (says, word) in [
            (&b"VRP1"[..], "protocol"),
            (b"HTTP", probe::NOBODY),
            (&role, "members"),
        ] {
            if secure {
                continue;
            }
            let (listener, addr) = listening(2).await;
            let answer = async {
                let (mut tcp, _) = listener.accept().await.unwrap();
                tcp.write_all(says).await.unwrap();
                // it goes behind the answer: a close with the hello unread is a reset
                let _ = tcp.read_to_end(&mut Vec::new()).await;
            };
            let began = Instant::now();
            let (found, ()) = tokio::join!(asks(2, &addr.addr), answer);
            assert_eq!(found, Some(word));
            // the caller learns no more from the time than from the word
            assert_eq!(began.elapsed().as_secs() >= 5, word == probe::NOBODY);
        }
        let (_silent, addr) = listening(2).await;
        tokio::time::pause();
        let began = Instant::now();
        // which of the two limits is first does not matter: the caller hears the same
        assert!([probe::NOBODY, probe::TLS].contains(&asks(2, &addr.addr).await.unwrap()));
        assert_eq!(began.elapsed().as_secs(), 5);
        tokio::time::resume();
    }
}

#[tokio::test]
async fn seed_search_cancels_a_check_on_quorum_and_stops_on_removal() {
    timeout(WAIT, async {
        let (left, own) = listening(0).await;
        let (seed, addr) = listening(1).await;
        let mut a = PeerTransport::start(left, local(0), &[], false).unwrap();
        a.replace_routes(&[], Some(0));
        a.start_seeds(&[own.addr, addr.addr]);
        for stop in [false, true] {
            let (mut tcp, _) = seed.accept().await.unwrap();
            let Hello::Hello(request) = hello::read(&mut tcp).await.unwrap() else {
                panic!()
            };
            assert_eq!(request.to, NO_NODE);
            assert_eq!(request.channel, hello::CHECK);
            assert!(request.link.is_none());
            if stop {
                a.stop_dialing();
            } else {
                a.set_quorum(true);
            }
            assert_eq!(tcp.read(&mut [0]).await.unwrap(), 0);
            a.set_quorum(false);
        }
        assert!(timeout(RETRY_MAX * 2, seed.accept()).await.is_err());
        assert!(a.try_next_event().is_none());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn quorum_cancels_a_seed_dial_before_the_welcome() {
    timeout(WAIT, async {
        let (left, _) = listening(0).await;
        let (seed, addr) = listening(1).await;
        let mut a = PeerTransport::start(left, local(0), &[], false).unwrap();
        a.replace_routes(&[], Some(0));
        a.start_seeds(&[addr.addr]);
        let (mut check, _) = seed.accept().await.unwrap();
        assert!(matches!(
            hello::read(&mut check).await.unwrap(),
            Hello::Hello(_)
        ));
        let mut head = fixture::head(1, 0);
        head.channel = hello::CHECK.into();
        head.link = None;
        send_welcome(&mut check, head, &fixture::head(0, 1))
            .await
            .ok()
            .unwrap();
        let (mut dial, _) = seed.accept().await.unwrap();
        let Hello::Hello(head) = hello::read(&mut dial).await.unwrap() else {
            panic!()
        };
        assert_eq!(head.channel, hello::LINK);
        assert_eq!(head.to, 1);
        a.set_quorum(true);
        assert_eq!(dial.read(&mut [0]).await.unwrap(), 0);
        assert!(a.try_next_event().is_none());
    })
    .await
    .unwrap();
}

/// this node after a start, whose table names node 1 so, or not at all. `gone`: node 1 is removed, and the others have
/// not said yet that they can do without it
fn names(me: NodeId, kind: Option<Kind>, gone: bool) -> Core {
    let Some(kind) = kind else {
        return Core::new(CoreConfig::candidate(me, 0));
    };
    let mut cfg = CoreConfig::new(me, 3);
    cfg.lead_override = Some(8);
    cfg.base.current.members[1].kind = kind;
    let id = ChangeId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    let (expects, op) = (0, Op::Remove { id: 1 });
    let removal = Value::Config(ConfigChange { id, expects, op });
    let values = if gone {
        let rest = (1..99).map(|slot| (slot, Value::Noop));
        [(0, removal)].into_iter().chain(rest).collect()
    } else {
        vec![(0, Value::Noop)]
    };
    let records = [
        WalRecord::joined(0, 0),
        WalRecord::Born,
        WalRecord::Decided { values },
    ];
    let core = Core::recover(cfg, None, records);
    let (now, next) = core.table();
    assert_eq!(now.members.iter().all(|m| m.id != 1), gone);
    assert!(next.is_none() && core.participants().iter().any(|(id, _)| *id == 1));
    core
}

/// the users of an arbiter are not compared, and it does not get those of others. the table says who is one, also after
/// its removal. the word of the peer counts only while no table here names it and a certificate proves its id, and
/// whoever dials, it is the same
#[tokio::test]
async fn the_table_says_who_is_an_arbiter() {
    let dir = certificates::trial();
    for secure in [false, true] {
        says_who_is_an_arbiter(secure.then_some(&dir)).await;
    }
}

async fn says_who_is_an_arbiter(dir: Option<&tempfile::TempDir>) {
    let tls = |id| dir.map(|dir| certificates::load(dir, id));
    let users = Some([1; 32]);
    let (data, voter) = (Some(Kind::Data), Some(Kind::Arbiter));
    let mut config = Config::parse(
        r#"node_id = 0
        cluster_name = "test"
        client_addr = "127.0.0.1:7000"
        peer_addr = "127.0.0.1:7100"
        backend_addr = "127.0.0.1:6380"
        wal_dir = "w"
        members = [{id=0,addr="127.0.0.1:1"}, {id=1,addr="127.0.0.1:2"}, {id=2,addr="127.0.0.1:3"}]"#,
    )
    .unwrap();
    // the node knows only the addresses that a case gives it
    config.peers.clear();
    for (named, gone, says, theirs, refusal) in [
        (voter, false, "arbiter", None, None),
        (voter, true, "arbiter", None, None),
        (voter, false, "member", users, Some("role")),
        (voter, false, "member", None, Some("role")),
        (data, false, "arbiter", None, Some("role")),
        (data, false, "arbiter", users, Some("role")),
        (data, false, "member", users, None),
        (data, false, "member", Some([2; 32]), Some("initial_users")),
        (
            None,
            false,
            "arbiter",
            None,
            dir.is_none().then_some("role"),
        ),
        (None, false, "member", users, None),
        (None, false, "member", None, Some("initial_users")),
    ] {
        for dials in [true, false] {
            let case = (dir.is_some(), named, gone, says, theirs, dials);
            // the lower id dials at once
            let me = if dials { 0 } else { 2 };
            let (left, own) = listening(me).await;
            let (right, addr) = listening(1).await;
            let (mut master, mut other) = (fixture::head(me, 1), fixture::head(1, me));
            (master.initial_users, other.initial_users) = (users, theirs);
            other.role = says.into();
            let open = |listener, head: &Head, peers: &[Peer]| {
                let tls = settings(tls(head.from));
                let head = watch::channel(head.clone()).1;
                PeerTransport::open(Some(listener), head, peers, false, tls, Default::default())
                    .unwrap()
            };
            let quiet = Peer {
                addr: String::new(),
                ..own.clone()
            };
            let mut a = open(left, &master, &[]);
            let at = if dials { addr.addr } else { String::new() };
            let list = Participants::new(1, &names(me, named, gone), stay(&[(1, at)]));
            a.set_participants(list, &config);
            let mut b = open(right, &other, &[if dials { quiet } else { own.clone() }]);
            let up = |event: Option<PeerEvent>| match event {
                Some(PeerEvent::LinkUp { link, .. }) => link,
                _ => panic!("{case:?}: no link"),
            };
            timeout(WAIT, async {
                let Some(mut word) = refusal else {
                    let _here = up(a.next_event().await);
                    let there = up(b.next_event().await);
                    let told = there.head().initial_users;
                    // whoever dials an unknown node does not know yet that it is an arbiter
                    if says == "arbiter" && !(dials && named.is_none()) {
                        assert_eq!(told, None, "{case:?}");
                    }
                    return;
                };
                if named == voter && dials && theirs.is_some() {
                    // it was told no users, and speaks first
                    word = "initial_users";
                }
                loop {
                    let words = [a.refused(), b.refused()].concat();
                    if words.iter().any(|(_, said)| *said == word) {
                        break;
                    }
                    assert!(words.is_empty(), "{case:?}: {words:?}");
                    sleep(Duration::from_millis(5)).await;
                }
                assert!(a.try_next_event().is_none(), "{case:?}");
            })
            .await
            .unwrap_or_else(|_| panic!("{case:?}"));
            if named == voter && says == "arbiter" {
                assert!(a.dial_transfer(1).is_none());
                let tls = tls(1);
                let (channel, tls) = (hello::TRANSFER, tls.as_deref());
                let asked = transfer::ask(&own, data, &mut other, channel, tls).await;
                assert!(matches!(asked, Err(HandshakeError::Refused("role", _))));
            }
        }
    }
}

async fn check_seed(
    seed: &TcpListener,
    id: NodeId,
    client: Option<&tls::PeerTls>,
    server: Option<&tls::PeerTls>,
) -> Result<NodeId, HandshakeError> {
    let addr = seed.local_addr().unwrap().to_string();
    let (refusals, _told) = Refusals::new(Default::default());
    let check = seeds::discover(&addr, fixture::head(0, 0), client, &refusals);
    let reply = async {
        let (tcp, _) = seed.accept().await.unwrap();
        let (mut stream, _, _) = tls::open(tcp, server, None).await.ok().unwrap();
        assert!(matches!(
            hello::read(&mut stream).await.unwrap(),
            Hello::Hello(_)
        ));
        let mut head = fixture::head(id, 0);
        head.channel = hello::CHECK.into();
        head.link = None;
        send_welcome(&mut stream, head, &fixture::head(0, id))
            .await
            .ok()
            .unwrap();
    };
    let (result, ()) = timeout(WAIT, async { tokio::join!(check, reply) })
        .await
        .unwrap();
    result
}

#[tokio::test]
async fn only_a_seed_with_peer_tls_can_report_a_refusal() {
    let dir = certificates::trial();
    for secure in [false, true] {
        let client = secure.then(|| certificates::load(&dir, 0));
        let server = secure.then(|| certificates::load(&dir, 1));
        let (seed, addr) = listening(1).await;
        let (left, _) = listening(0).await;
        let mut a = PeerTransport::start(left, local(0), &[], false).unwrap();
        a.replace_routes(&[], Some(0));
        let found = check_seed(&seed, 1, client.as_deref(), server.as_deref()).await;
        let Ok(id) = found else { panic!() };
        assert_eq!(id, 1);
        for word in ["lost_log", "rolled_back", "removed"] {
            let reply = async {
                let (tcp, _) = seed.accept().await.unwrap();
                let (mut stream, _, _) =
                    tls::open(tcp, server.as_deref(), None).await.ok().unwrap();
                let Hello::Hello(head) = hello::read(&mut stream).await.unwrap() else {
                    panic!()
                };
                assert_eq!(head.to, 1);
                let had = head.link.unwrap().votes;
                let refusal = match word {
                    "lost_log" => LinkRefusal::LostLog {
                        named: head.uid + 1,
                        born: head.lineage,
                    },
                    "rolled_back" => LinkRefusal::RolledBack(Why::Votes { had, seen: had + 1 }),
                    _ => return refuse(&mut stream, "removed", "removed").await,
                };
                refuse_link(&mut stream, refusal).await
            };
            let (_on, enabled) = watch::channel(true);
            let dial = run_peer(
                local(0),
                id,
                seeds::Target::Seed(addr.addr.clone(), enabled),
                a.members.routes.lock().seed_route(id).unwrap(),
                mpsc::channel(1).0,
                a.refusals.clone(),
                settings(client.clone()),
            );
            timeout(WAIT, async { tokio::join!(dial, reply) })
                .await
                .unwrap();
            assert_eq!(!a.take_removed().is_empty(), secure && word == "removed");
            if secure && word != "removed" {
                let Some(PeerEvent::Refused { peer: 1, refusal }) = a.try_next_event() else {
                    panic!("missing {word}")
                };
                assert_eq!(refusal.word(), word);
            }
            assert!(a.try_next_event().is_none());
            if !secure {
                assert!(a.refused().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn a_welcome_cannot_point_back_to_us_or_to_a_removed_id() {
    let dir = certificates::trial();
    for secure in [false, true] {
        let client = secure.then(|| certificates::load(&dir, 0));
        let server = secure.then(|| certificates::load(&dir, 1));
        let (seed, _) = listening(1).await;
        let (left, _) = listening(0).await;
        let mut a = PeerTransport::start(left, local(0), &[], false).unwrap();
        a.replace_routes(&[], Some(2));
        for id in [0, NO_NODE, 1] {
            let result = check_seed(&seed, id, client.as_deref(), server.as_deref()).await;
            if id == 1 {
                assert!(matches!(result, Ok(1)));
                assert!(a.members.routes.lock().seed_route(id).is_none());
            } else {
                assert!(matches!(
                    result,
                    Err(HandshakeError::Refused("unknown_id", _))
                ));
            }
        }
        assert!(a.members.routes.lock().peers.is_empty());
        assert!(a.take_removed().is_empty());
    }
}
