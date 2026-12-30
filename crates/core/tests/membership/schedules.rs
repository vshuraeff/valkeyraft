use super::*;
use valkeyraft_core::{Ballot, CoreConfig, Heartbeat, Msg, WalRecord};
use valkeyraft_proto::Op;

#[test]
fn fixed_red_seeds() {
    run_seed_with_lead(613, 3, 8).expect("n=3 seed 613 lead 8");
    for (n, seeds) in [
        (2, &[1, 17, 613][..]),
        (
            3,
            &[
                1, 17, 62, 613, 1168, 1326, 2515, 4354, 5085, 5195, 6453, 7735,
            ],
        ),
        (4, &[17, 506, 613, 1179, 1989]),
        (
            5,
            &[1, 17, 613, 1019, 2226, 2846, 4083, 6009, 6287, 8294, 8837],
        ),
        (6, &[17, 41, 613, 620, 1410]),
        (7, &[1, 17, 130, 613, 1067]),
    ] {
        for &seed in seeds {
            let result = std::panic::catch_unwind(|| run_seed(seed, n));
            match result {
                Ok(Ok(_)) => (),
                Ok(Err(error)) => panic!("n={n} seed {seed} failed: {error}"),
                Err(_) => panic!("n={n} seed {seed} panicked"),
            }
        }
    }
}

// the durable peer decisions advanced the cursor before the owner could propose at 30.
// recovery must fill the owner's implicit skips as that prefix opens successive windows.
#[test]
fn recovered_claim_follows_the_window_before_revocation() {
    let mut cfg = CoreConfig::new(0, 3);
    cfg.lead_override = Some(8);
    let proposed = 30;
    let accepted = Value::Entry(
        entry(EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        })
        .into(),
    );
    let wal = [
        WalRecord::joined(0, 0),
        WalRecord::Born,
        WalRecord::Decided {
            values: (0..proposed)
                .filter(|s| s % 3 != 0)
                .map(|s| (s, Value::Noop))
                .collect(),
        },
        WalRecord::NextOwnSlot(proposed),
        WalRecord::Accept {
            ballot: Ballot::implicit(0),
            owner: 0,
            from: proposed,
            to: proposed + 1,
            values: vec![(proposed, accepted)],
        },
        WalRecord::Reserved(37),
    ];
    let core = valkeyraft_core::Core::recover(cfg, None, wal);
    assert_eq!(
        core.cursor(),
        proposed,
        "O7: a recovered own skip is open before the undecided proposal"
    );
}

// with the peer slots still open at recovery, the cursor reaches the next own
// hole only later. drive a real peer through both ballot phases to close it.
#[test]
fn recovery_with_open_peer_slots_revokes_the_later_hole() {
    let mut cfg = CoreConfig::new(0, 3);
    cfg.lead_override = Some(8);
    let id = EntryId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    let mut owner = valkeyraft_core::Core::recover(
        cfg.clone(),
        None,
        [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            WalRecord::Accept {
                ballot: Ballot::implicit(0),
                owner: 0,
                from: 30,
                to: 31,
                values: vec![(30, Value::Entry(entry(id).into()))],
            },
            WalRecord::Reserved(37),
        ],
    );
    cfg.me = 1;
    let mut peer =
        valkeyraft_core::Core::recover(cfg, None, [WalRecord::joined(0, 0), WalRecord::Born]);
    let decisions = Msg::Entries {
        entries: (0..30)
            .filter(|s| s % 3 != 0)
            .map(|s| (s, Value::Noop))
            .collect(),
        noops: vec![],
    };
    owner.on_message(0, 1, decisions.clone());
    peer.on_message(0, 0, decisions);
    let hole = owner.cursor();
    assert_eq!(hole, 9);
    let mut revoked = false;
    for now in (0..10_000).step_by(5) {
        owner.tick(now);
        peer.tick(now);
        for out in owner.drain() {
            if let Output::Send { to: 1, msg, .. } = out {
                revoked |= matches!(&msg, Msg::Prepare {owner: 0, from, to, ..} if *from <= hole && hole < *to);
                peer.on_message(now, 0, msg);
            }
        }
        owner.synced();
        for out in peer.drain() {
            if let Output::Send { to: 0, msg, .. } = out {
                owner.on_message(now, 1, msg);
            }
        }
        peer.synced();
        if owner.cursor() > 30 {
            break;
        }
    }
    assert!(revoked, "slot {hole} got no revocation");
    assert!(
        owner.cursor() > 30,
        "delivery stopped at {}",
        owner.cursor()
    );
    assert_eq!(
        owner.decided(30).next(),
        Some((30, &Value::Entry(entry(id).into())))
    );
}

#[test]
fn repeated_link_ups_deliver_a_heartbeat_in_the_first_message() {
    let mut s = ring(3, 64);
    s.run_for(200);
    s.partition(&[0]);
    for _ in 0..3 {
        s.propose(0).unwrap();
    }
    let now = s.now;
    let core = s.nodes[0].core.as_mut().unwrap();
    for attempt in 0..4 {
        core.on_link_up(now + attempt, 1);
        let to_peer: Vec<_> = core
            .drain()
            .into_iter()
            .filter_map(|out| match out {
                Output::Send { to: 1, msg, .. } => Some(msg),
                _ => None,
            })
            .collect();
        assert!(
            to_peer.iter().any(|m| matches!(m, Msg::Propose { .. })),
            "no pending value on link up"
        );
        // each new connection carries just its first frame and then closes.
        assert!(
            matches!(to_peer.first(), Some(Msg::Heartbeat(_))),
            "reconnect {attempt} lost its heartbeat behind a value"
        );
    }
}
#[test]
fn recovered_claim_at_each_wal_cut() {
    for pass in [false, true] {
        let mut s = Sim::cluster(42, 3, |c| c.revoke_window = Some(3));
        s.run_for(500);
        s.propose(0);
        s.run_for(200);
        s.lost = if pass {
            Some(|from, to, msg| {
                from == 0 && to == 2 && matches!(msg, Msg::Propose { slot: 3, .. })
            })
        } else {
            Some(|from, _, msg| from == 0 && matches!(msg, Msg::Propose { slot: 3, .. }))
        };
        s.nodes[0].power_armed = true;
        let id = s.propose(0).unwrap();
        assert!(!s.is_up(0));
        s.nodes[0].down_until = u64::MAX;
        let before = s.nodes[0].wal.len();
        s.run_for(20);
        for (i, node) in s.nodes.iter().enumerate().skip(1) {
            assert_eq!(
                pass && i == 1,
                node.wal
                    .iter()
                    .any(|r| matches!(r, WalRecord::Accept { from: 3, .. }))
            );
        }
        s.lost = None;
        s.restart(0);
        s.run_for(2000);
        match &s.ledger.decided[&3] {
            Value::Entry(e) => {
                assert!(pass);
                assert_eq!(id, e.id);
            }
            Value::Noop => assert!(!pass),
            _ => unreachable!(),
        }
        let wal = &s.nodes[0].wal;
        let mut covers = vec![];
        let mut learned = None;
        let mut next = None;
        for k in before..=wal.len() {
            if k > before {
                match &wal[k - 1] {
                    WalRecord::NextOwnSlot(n) if *n > 3 => {
                        next.get_or_insert(k);
                    }
                    WalRecord::Decided { values } if values.iter().any(|(slot, _)| *slot == 3) => {
                        learned.get_or_insert(k);
                    }
                    _ => (),
                }
            }
            let mut c =
                valkeyraft_core::Core::recover(s.cfgs[0].clone(), None, wal[..k].iter().cloned());
            c.on_link_up(s.now, 1);
            let mut beat = false;
            for o in c.drain() {
                if let Output::Send { msg, .. } = o {
                    let (lo, hi) = match msg {
                        Msg::Heartbeat(h) => {
                            beat = true;
                            (h.skip.from, h.skip.to)
                        }
                        Msg::Accepted { skip, .. } => (skip.from, skip.to),
                        Msg::Propose {
                            skip_from, slot, ..
                        } => (skip_from, slot),
                        _ => continue,
                    };
                    if lo <= 3 && 3 < hi {
                        covers.push(k);
                        assert!(!pass, "claim [{lo},{hi}) covers entry at cut {k}");
                    }
                }
            }
            assert!(beat);
        }
        println!(
            "entry={pass} checked {} prefixes from {before} through {}. first learned={learned:?} first NextOwnSlot above 3={next:?} first claim covering 3={:?}",
            wal.len() + 1 - before,
            wal.len(),
            covers.first()
        );
        if pass {
            assert!(learned.unwrap() < next.unwrap())
        } else {
            assert!(!covers.is_empty())
        }
    }
}

fn ring(n: u8, lead: u64) -> Sim {
    Sim::cluster(17, n, |c| {
        c.lead_override = Some(lead);
        c.revoke_window = None;
    })
}

#[test]
#[should_panic(expected = "after writing its own skip")]
fn private_entry_cannot_replace_a_recovered_written_skip() {
    let mut s = Sim::cluster(91, 3, |_| {});
    s.power_loss(1, u64::MAX);
    s.nodes[1].tail.extend([
        WalRecord::joined(0, 0),
        WalRecord::Born,
        WalRecord::NextOwnSlot(4),
    ]);
    s.sync_tail(1);
    assert!(!s.ledger.decided.contains_key(&1));
    // only the recovering core sees this wrong value. slot zero still holds up delivery.
    s.nodes[1].wal.push(WalRecord::Decided {
        values: vec![(
            1,
            Value::Entry(
                entry(EntryId {
                    origin: 1,
                    incarnation: 1,
                    seq: 1,
                })
                .into(),
            ),
        )],
    });
    s.restart(1);
    s.power_loss(1, u64::MAX);
}

// every voter in this schedule has previously joined. the records belong to a legal
// prefix even when the other nodes have not yet learned its decisions.
fn recover(sim: &mut Sim, node: NodeId, wal: Vec<WalRecord>) {
    stop_with(sim, node, wal);
    sim.restart(node);
}

/// a node that is down, with this log. a new link to it carries the hello of the log
fn stop_with(sim: &mut Sim, node: NodeId, wal: Vec<WalRecord>) {
    sim.power_loss(node, u64::MAX);
    sim.nodes[node as usize].tail.extend(wal);
    sim.sync_tail(node);
}

#[test]
fn live_input_gets_a_reply_before_settle() {
    let mut s = ring(3, 16_384);
    s.run_for(200);
    s.propose(0).expect("running core took the input");
    s.quiesce(2000).unwrap();
}

#[test]
fn sparse_genesis_delivers_and_recovers() {
    let ids = [2, 9, 37, 71, 250];
    let mut cfgs = Vec::new();
    for id in ids {
        let mut c = CoreConfig::new(id, ids.len() as u8);
        for (m, member_id) in c.base.current.members.iter_mut().zip(ids) {
            m.id = member_id;
        }
        c.base.current.next_id = 251;
        c.lead_override = Some(64);
        cfgs.push(c);
    }
    let mut s = Sim::new(9, cfgs);
    s.run_for(300);
    for node in 0..ids.len() as NodeId {
        let id = s.propose(node).unwrap();
        s.run_for(100);
        assert!(
            s.chosen.contains_key(&id),
            "O8: sparse voter {id:?} cannot choose"
        );
    }
    s.crash(2, 50);
    s.run_for(300);
    s.quiesce(10_000).unwrap();
}

#[test]
fn a12_old_proposal_cannot_outlive_its_link() {
    let mut s = ring(3, 64);
    s.run_for(200);
    s.slow.insert((0, 1), 1000);
    s.effect(
        0,
        Output::Send {
            to: 1,
            early: false,
            msg: Msg::Propose {
                slot: 30,
                skip_from: 30,
                value: Value::Entry(
                    entry(EntryId {
                        origin: 0,
                        incarnation: 1,
                        seq: 1,
                    })
                    .into(),
                ),
                ring: 0,
            },
        },
    );
    s.slow.clear();
    s.power_loss(0, u64::MAX);
    s.restart(0);
    s.run_for(1500);
    assert!(s.core(1).max_seen().is_none_or(|seen| seen < 30));
}

#[test]
fn s12_lowest_voter_far_behind_a_dead_owner() {
    let mut s = ring(5, 8);
    s.run_for(200);
    s.partition(&[0]);
    s.run_for(600);
    for _ in 0..16 {
        s.propose(4);
        s.run_for(100);
    }
    let head = s.nodes[4].fresh.len();
    assert!(
        head > s.nodes[0].fresh.len() + 8,
        "S12 did not put node 0 behind"
    );
    // keep its heartbeats visible but delay its fetch replies
    s.hold_entries.insert(0);
    s.clear_cut();
    s.power_loss(1, u64::MAX);
    s.run_for(600);
    let id = s.propose(4).unwrap();
    s.run_for(2000);
    assert!(
        s.nodes[4].delivered_ids.contains(&id),
        "O8: S12 stuck behind voter 0"
    );
    assert!(s.nodes[0].fresh.len() + 8 < s.nodes[4].fresh.len());
    s.hold_entries.clear();
    s.heal();
    s.quiesce(10_000).unwrap();
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn s21_staggered_first_start_0() {
    staggered_first_start(0);
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn s21_staggered_first_start_1() {
    staggered_first_start(1);
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn s21_staggered_first_start_2() {
    staggered_first_start(2);
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn s21_staggered_first_start_3() {
    staggered_first_start(3);
}

// each focus has its own seed. part 3 has only one focus at N = 7, so it
// also takes the small rings and the shuffles of all links
fn staggered_first_start(part: NodeId) {
    let first = if part == 3 { 2 } else { 4 };
    for n in first..=7 {
        let links: Vec<_> = (0..n)
            .flat_map(|a| (a + 1..n).map(move |b| (a, b)))
            .collect();
        if n <= 3 {
            permutations(&mut links.clone(), 0, &mut |order| {
                for restart in [false, true] {
                    start_in_order(ring(n as u8, 64), order, restart);
                    // the arbiter is each of the three nodes
                    for place in (0..3).filter(|_| n == 3) {
                        let dual = Sim::cluster(place, DUAL, |c| {
                            c.lead_override = Some(64);
                            c.revoke_window = None;
                        });
                        start_in_order(dual, order, restart);
                    }
                }
            });
            continue;
        }
        // keep the incoming-report order and interleave the other links by seed
        for focus in (part..n).step_by(4) {
            let touches_focus = |&(a, b): &(NodeId, NodeId)| a == focus || b == focus;
            let mut incoming: Vec<_> = links.iter().copied().filter(touches_focus).collect();
            let mut rng = common::Rng::new(u64::from(focus));
            permutations(&mut incoming, 0, &mut |order| {
                let mut schedule = links.clone();
                shuffle(&mut schedule, &mut rng);
                for (link, next) in schedule.iter_mut().filter(|e| touches_focus(e)).zip(order) {
                    *link = *next;
                }
                for restart in [false, true] {
                    start_in_order(ring(n as u8, 64), &schedule, restart);
                }
            });
        }
        if part != 3 {
            continue;
        }
        let mut shuffled = links;
        for seed in 0..32 {
            let mut rng = common::Rng::new(seed);
            shuffle(&mut shuffled, &mut rng);
            start_in_order(ring(n as u8, 64), &shuffled, seed % 2 == 0);
        }
    }
}

fn shuffle<T>(items: &mut [T], rng: &mut common::Rng) {
    for j in (1..items.len()).rev() {
        let k = rng.below(j as u64 + 1) as usize;
        items.swap(j, k);
    }
}

fn permutations<T>(items: &mut [T], at: usize, visit: &mut impl FnMut(&[T])) {
    if at == items.len() {
        visit(items);
        return;
    }
    for j in at..items.len() {
        items.swap(at, j);
        permutations(items, at + 1, visit);
        items.swap(at, j);
    }
}

fn start_in_order(mut s: Sim, links: &[(NodeId, NodeId)], restart: bool) {
    let n = s.n() as NodeId;
    for &(a, b) in links {
        s.cut_pair(a, b);
    }
    if restart {
        // stop before any heartbeat arrives, even at size two
        s.power_loss(links[0].1, 1);
        s.run_for(5);
    }
    // the last link opens at the one-second backoff. earlier reports arrive before
    // the next link opens (one millisecond per hop).
    for (j, &(a, b)) in links.iter().enumerate() {
        s.run_for(if j + 1 == links.len() {
            1000 - s.now
        } else {
            2
        });
        s.cut.remove(&(a, b));
        s.cut.remove(&(b, a));
        s.reset_link(a, b);
    }
    s.run_for(100);
    assert!(
        s.nodes
            .iter()
            .all(|node| node.wal.iter().any(|r| matches!(r, WalRecord::Born))),
        "O8: S21 missing birth; n={n} links={links:?}"
    );
    let masters: Vec<_> = (0..n).filter(|id| !s.arbiter(*id)).collect();
    let ids: Vec<_> = masters.iter().map(|id| s.propose(*id).unwrap()).collect();
    s.run_for(150);
    assert!(
        ids.iter()
            .all(|id| s.nodes.iter().all(|node| node.delivered_ids.contains(id))),
        "O8: S21 missing delivery; n={n} links={links:?}"
    );
}

#[test]
#[cfg_attr(debug_assertions, ignore = "runs in the release sim stage")]
fn s22_seal_five_thousand_own_slots() {
    for n in [3, 5] {
        // the removed voter is dead and has claimed none of its slots below the new ring
        let lead = 5000 * u64::from(n);
        let mut s = Sim::changing(7, n, lead);
        s.run_for(200);
        let last = NodeId::from(n - 1);
        s.power_loss(last, u64::MAX);
        s.run_for(500);
        s.change(0, Op::Remove { id: last }).unwrap();
        let id = s.propose(0).unwrap();
        // 20 bursts at 256 ranges. each takes two round trips at 1 ms per link;
        // allow a heartbeat for the start and one to publish the last claims.
        s.run_for(20 * 4 + 2 * 50 + 10);
        assert!(
            (0..last).all(|i| s.core(i).cursor() >= lead),
            "O8: S22 {}",
            s.describe("seal exceeded budget")
        );
        assert!(s.chosen.contains_key(&id));
    }
}

#[test]
fn link_evidence_reset_preserves_the_write_lease() {
    let mut s = ring(3, 16_384);
    s.run_for(100);
    for a in 0..3 {
        for b in a + 1..3 {
            s.reset_link(a, b);
        }
    }
    // every peer is on a new connection. its first heartbeat is still in flight.
    for i in 0..3 {
        let id = s.propose(i).unwrap();
        assert!(
            s.proposed.contains_key(&id),
            "O14: reset interrupted the lease on {i}"
        );
    }
    s.quiesce(2000).unwrap();
}

#[test]
fn link_evidence_first_prepare_needs_a_heartbeat_on_the_new_link() {
    let mut s = ring(3, 64);
    s.prepared = Some(Vec::new());
    // only the reports supplied below arrive. node 1 must be up to send its hello.
    s.lost = Some(|_, _, _| true);
    for id in 0..3 {
        stop_with(&mut s, id, vec![WalRecord::joined(0, 0), WalRecord::Born]);
    }
    s.restart(1);
    s.restart(0);
    let report = Msg::Heartbeat(Heartbeat {
        joined: true,
        born: true,
        fence: Some(0),
        max_seen: Some(8),
        ..Default::default()
    });
    s.receive(1, 0, report.clone(), Some((0, Some(0))));
    s.reset_link(0, 1);
    let step = s.cfgs[0].heartbeat_ms;
    while s.now <= s.cfgs[0].suspect_ms + step {
        s.receive(1, 0, Msg::Fetch { from: 0 }, None);
        s.run_for(step);
    }
    assert!(
        s.prepared.as_ref().unwrap().is_empty(),
        "O15: old-link votes started a ballot"
    );
    s.receive(1, 0, report, Some((0, Some(0))));
    s.run_for(step);
    assert!(
        s.prepared
            .as_ref()
            .unwrap()
            .iter()
            .any(|p| p.sender == 0 && p.owner == 2),
        "schedule did not start the eligible ballot"
    );
}

/// node a sees the end of its link to b, and no new one comes
fn end_link(sim: &mut Sim, a: NodeId, b: NodeId) {
    let core = sim.nodes[a as usize].core.as_mut().expect("running");
    core.on_link_down(b);
}

/// the same in a ring that ran, with real heartbeats: the owners that stopped first leave the
/// view while the last peer is still in it, but its link has ended
#[test]
fn link_evidence_of_a_stopped_peer_starts_no_ballot() {
    for n in [3, 5] {
        let mut s = ring(n, 64);
        s.run_for(200);
        let heard = NodeId::from(n / 2);
        let stop = |s: &mut Sim, peers: std::ops::RangeInclusive<NodeId>| {
            for peer in peers.clone() {
                s.crash(peer, u64::MAX);
            }
            // what is under way arrives before the end of the link
            s.run_for(20);
            for peer in peers {
                for a in 0..n.into() {
                    if s.is_up(a) {
                        end_link(s, a, peer);
                    }
                }
            }
        };
        stop(&mut s, heard + 1..=NodeId::from(n) - 1);
        s.run_for(s.cfgs[0].suspect_ms - s.cfgs[0].heartbeat_ms);
        s.prepared = Some(Vec::new());
        stop(&mut s, 1..=heard);
        s.propose(0).expect("running");
        s.run_for(2 * s.cfgs[0].heartbeat_ms);
        let view = s.core(0).view();
        assert!(view.contains(&heard) && !view.contains(&(heard + 1)));
        let prepared = s.prepared.as_ref().unwrap();
        assert!(prepared.is_empty(), "O15: {n} nodes, {}", prepared.len());
    }
}

/// a link ends and no other one comes. what was heard on it starts no ballot, while the lease stands on it
/// until its end and the peers leave the view suspect_ms after their last sign, not after the end
#[test]
fn link_evidence_ends_with_the_link() {
    for n in [2, 3, 5] {
        let mut s = ring(n, 64);
        for peer in 1..n.into() {
            stop_with(&mut s, peer, vec![WalRecord::joined(0, 0), WalRecord::Born]);
        }
        // its own slots of an earlier life wait for a majority
        let wal = vec![
            WalRecord::joined(0, 0),
            WalRecord::Born,
            WalRecord::Reserved(9),
        ];
        recover(&mut s, 0, wal);
        s.prepared = Some(Vec::new());
        let report = Msg::Heartbeat(Heartbeat {
            joined: true,
            born: true,
            fence: Some(0),
            ..Default::default()
        });
        // with node 0 a bare majority
        let heard: Vec<NodeId> = (1..=NodeId::from(n / 2)).collect();
        let step = s.cfgs[0].heartbeat_ms;
        let (suspect, lease) = (s.cfgs[0].suspect_ms, s.cfgs[0].lease_ms);
        s.run_for(suspect / 2);
        for &peer in &heard {
            s.receive(peer, 0, report.clone(), Some((0, Some(0))));
            end_link(&mut s, 0, peer);
        }
        let at = s.now;
        while s.now <= at + suspect.max(lease) + step {
            let silent = s.now - at;
            assert_eq!(s.core(0).has_quorum(s.now), silent <= lease, "{n} {silent}");
            let view = s.core(0).view();
            let seen = heard.iter().all(|peer| view.contains(peer));
            // the view is the one of the last tick
            if silent.abs_diff(suspect) > 10 {
                assert_eq!(seen, silent < suspect, "{n} {silent}");
            }
            assert!(
                s.prepared.as_ref().unwrap().is_empty(),
                "O15: {n} nodes, the report of an ended link started a ballot"
            );
            s.run_for(step);
        }
        for &peer in &heard {
            s.reset_link(0, peer);
            s.receive(peer, 0, report.clone(), Some((0, Some(0))));
        }
        s.run_for(step);
        let prepared = s.prepared.as_ref().unwrap();
        assert!(prepared.iter().any(|p| p.sender == 0 && p.owner == 0));
    }
}

#[test]
fn link_evidence_other_messages_do_not_extend_the_lease() {
    let mut s = ring(3, 16_384);
    s.run_for(100);
    s.cut.extend([(1, 0), (2, 0)]);
    // the last in-flight heartbeat arrives within one ms. fetches keep both
    // peers in the view throughout the rest of the lease.
    let end = s.now + 1 + s.cfgs[0].lease_ms;
    while s.now <= end {
        for p in [1, 2] {
            s.receive(p, 0, Msg::Fetch { from: 0 }, None);
        }
        s.run_for(50);
    }
    assert_eq!(s.core(0).view().len(), 3);
    let id = s.propose(0).unwrap();
    assert!(
        !s.proposed.contains_key(&id),
        "O14: traffic renewed an expired heartbeat"
    );
}

/// r15 b: the hello of the new link is a report too. an owner that is not born claims nothing
#[test]
fn link_evidence_of_an_owner_that_is_not_born_is_its_hello() {
    let mut s = ring(5, 64);
    s.lost = Some(|_, _, _| true);
    for id in 0..5 {
        let born = (id != 1).then_some(WalRecord::Born);
        let records = std::iter::once(WalRecord::joined(0, 0)).chain(born);
        stop_with(&mut s, id, records.collect());
    }
    s.restart(1);
    s.restart(0);
    s.prepared = Some(Vec::new());
    for _ in 0..24 {
        s.receive(1, 0, Msg::Fetch { from: 0 }, None);
        for peer in [2, 3] {
            let beat = Heartbeat {
                joined: true,
                born: true,
                fence: Some(0),
                max_seen: Some(5),
                ..Default::default()
            };
            s.receive(peer, 0, Msg::Heartbeat(beat), Some((0, Some(0))));
        }
        s.run_for(50);
    }
    let mut prepared = s.prepared.as_ref().unwrap().iter();
    assert!(prepared.any(|p| p.owner == 1 && p.from <= 1 && p.to > 1));
}

#[test]
fn lease_needs_voters_at_the_counted_slot() {
    // node 2 is absent. node 1 either never joined, or has a fence above the cursor.
    for peer_fence in [None, Some(9)] {
        let mut s = ring(3, 16_384);
        s.power_loss(1, u64::MAX);
        s.power_loss(2, u64::MAX);
        recover(&mut s, 0, vec![WalRecord::joined(0, 0), WalRecord::Born]);
        let beat = Heartbeat {
            fence: peer_fence,
            joined: peer_fence.is_some(),
            born: peer_fence.is_some(),
            max_seen: Some(6),
            hears: vec![(0, 3)],
            ..Default::default()
        };
        s.receive(1, 0, Msg::Heartbeat(beat), Some((0, peer_fence)));
        s.propose(0);
        assert!(s.proposed.is_empty(), "O14: counted a voter without votes");
    }
}

#[test]
fn first_ballot_needs_voters_at_the_counted_slot() {
    for peer_fence in [None, Some(9)] {
        let mut s = ring(3, 64);
        s.power_loss(1, u64::MAX);
        s.power_loss(2, u64::MAX);
        recover(&mut s, 0, vec![WalRecord::joined(0, 0), WalRecord::Born]);
        for _ in 0..14 {
            let beat = Heartbeat {
                joined: peer_fence.is_some(),
                born: peer_fence.is_some(),
                fence: peer_fence,
                max_seen: Some(6),
                ..Default::default()
            };
            s.receive(1, 0, Msg::Heartbeat(beat), Some((0, peer_fence)));
            s.run_for(50);
        }
    }
}

#[test]
fn first_ballot_excludes_a_voter_outside_the_view() {
    let mut s = ring(3, 64);
    s.run_for(200);
    s.partition(&[0]);
    // the last report leaves a hole that will need a revocation after suspicion.
    let beat = Heartbeat {
        joined: true,
        born: true,
        fence: Some(0),
        max_seen: Some(9),
        ..Default::default()
    };
    s.receive(1, 0, Msg::Heartbeat(beat), Some((0, Some(0))));
    s.run_for(600);
    // the peers' last heartbeats still fall within the lease but both left the view.
    assert!(s.core(0).view().len() == 1);
    s.propose(0);
    s.run_for(500);
}

#[test]
fn retry_after_nack_needs_a_new_majority() {
    let mut s = ring(3, 64);
    s.prepared = Some(Vec::new());
    s.power_loss(1, u64::MAX);
    s.power_loss(2, u64::MAX);
    recover(&mut s, 0, vec![WalRecord::joined(0, 0), WalRecord::Born]);
    let report = |s: &mut Sim, fence: Option<u64>| {
        s.receive(
            1,
            0,
            Msg::Heartbeat(Heartbeat {
                fence,
                joined: fence.is_some(),
                born: fence.is_some(),
                max_seen: Some(8),
                ..Default::default()
            }),
            Some((0, fence)),
        );
    };
    for _ in 0..16 {
        report(&mut s, Some(0));
        s.run_for(50);
        if !s.prepared.as_ref().unwrap().is_empty() {
            break;
        }
    }
    let &common::SentPrepare {
        owner,
        from,
        to,
        ballot,
        ..
    } = s.prepared.as_ref().unwrap().first().expect("first ballot");
    // a wipe removed the second vote. repeats with the old ballot remain legal.
    report(&mut s, None);
    s.run_for(250);
    s.receive(
        1,
        0,
        Msg::Nack {
            owner,
            from,
            to,
            ballot,
            promised: Ballot {
                round: ballot.round + 1,
                node: 1,
            },
            revoked_to: to,
        },
        None,
    );
    for _ in 0..40 {
        report(&mut s, None);
        s.run_for(50);
    }
    for _ in 0..40 {
        report(&mut s, Some(0));
        s.run_for(50);
    }
    assert!(
        s.prepared
            .as_ref()
            .unwrap()
            .iter()
            .any(|p| p.owner == owner && p.from == from && p.ballot > ballot),
        "no new ballot after majority returned"
    );
}

#[test]
fn wide_claim_expands_only_inside_the_receivers_window() {
    let mut s = ring(3, 8);
    recover(&mut s, 0, vec![WalRecord::joined(0, 0), WalRecord::Born]);
    let beat = Heartbeat {
        skip: valkeyraft_core::Skip::new(0, 4096),
        joined: true,
        born: true,
        fence: Some(0),
        ..Default::default()
    };
    s.receive(1, 0, Msg::Heartbeat(beat), Some((0, Some(0))));
    assert!(
        s.nodes[0]
            .wal
            .iter()
            .chain(&s.nodes[0].tail)
            .any(|r| matches!(r, WalRecord::Noops { owner: 1, .. })),
        "claim had no effect"
    );
}

#[test]
fn queued_proposals_wait_at_the_window_edge() {
    let mut s = ring(3, 8);
    s.run_for(200);
    s.partition(&[0]);
    for _ in 0..10 {
        s.propose(0);
    }
    assert!(!s.proposed.is_empty(), "window test admitted no entry");
    s.heal();
    s.quiesce(2000).unwrap();
    assert_eq!(s.chosen.len(), 10, "O8: missing queued entry");
}

#[test]
fn down_or_cut_peers_cannot_supply_a_hello() {
    let mut s = ring(3, 8);
    s.run_for(200);
    s.power_loss(1, u64::MAX);
    s.reset_link(0, 1);
    s.run_for(100);
    assert!(s.core(0).progress(1).is_none());
    s.cut_pair(0, 1);
    s.restart(1);
    s.run_for(100);
    assert!(s.core(0).progress(1).is_none());
    s.clear_cut();
    s.run_for(5);
    let uid = s.core(0).progress(1).map(|p| p.uid);
    assert_eq!(uid, Some(s.cfgs[1].uid));
}

#[test]
fn hello_only_owner_at_either_end_does_not_hold_other_writes() {
    for (n, empty, dead) in [(3, 0, None), (3, 2, None), (5, 0, Some(2)), (5, 4, Some(2))] {
        let mut s = ring(n, 8);
        s.run_for(500);
        if let Some(dead) = dead {
            s.power_loss(dead, u64::MAX);
        }
        let live: Vec<_> = (0..u16::from(n))
            .filter(|i| *i != empty && Some(*i) != dead)
            .collect();
        let mut writes = Vec::new();
        for round in 0..12 {
            s.power_loss(empty, u64::MAX);
            s.restart(empty);
            // the hello arrived, but the process dies before any heartbeat gets through.
            s.power_loss(empty, u64::MAX);
            for &peer in &live {
                s.reset_link(empty, peer);
            }
            writes.push(s.propose(live[round % live.len()]).unwrap());
            s.run_for(s.cfgs[0].suspect_ms / 2);
        }
        for peer in live {
            assert!(
                writes
                    .iter()
                    .all(|id| s.nodes[peer as usize].delivered_ids.contains(id)),
                "hello-only owner {empty}, dead owner {dead:?}, live peer {peer}"
            );
        }
    }
}

#[test]
fn a_link_end_without_a_new_hello_removes_the_old_vote_for_first_prepare() {
    let mut s = ring(3, 64);
    s.run_for(200);
    s.power_loss(2, u64::MAX);
    s.reset_link(0, 2);
    s.reset_link(1, 2);
    // the report of 1 stays fresh until after the owner 2 becomes silent.
    s.run_for(s.cfgs[0].suspect_ms - s.cfgs[0].heartbeat_ms);
    s.power_loss(1, u64::MAX);
    s.reset_link(0, 1);
    s.prepared = Some(Vec::new());
    s.propose(0);
    s.run_for(s.cfgs[0].heartbeat_ms * 2);
    assert!(s.prepared.unwrap().is_empty());
}
