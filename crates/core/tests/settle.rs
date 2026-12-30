//! several nodes settle the same slots over links whose round trip is far above the timers.
//! with a fixed rest after a nack each new ballot ended the attempt of another node without end,
//! from 300..700 ms one way on

mod common;

use common::Sim;
use valkeyraft_core::{Ballot, Core, CoreConfig, Heartbeat, Msg, Output};
use valkeyraft_proto::{NodeId, Slot};

/// all three nodes restart with reserved slots: how long until every reserved slot is decided on them and an entry of node 0 is delivered there; none when
/// it takes longer than limit
fn settle_time(seed: u64, (min_delay, max_delay): (u64, u64), limit: u64) -> Option<u64> {
    // one owner slot in a range, as the server sets it
    let mut s = Sim::cluster(seed, 3, |c| c.revoke_window = Some(3));
    s.faults.fifo = true;
    s.faults.max_delay = 3;
    s.run_for(300);
    for i in 0..36 {
        s.propose(i % 3);
        s.run_for(20);
    }
    s.run_for(300);
    s.crash(1, u64::MAX);
    s.crash(2, u64::MAX);
    s.crash(0, u64::MAX);
    s.restart(0);
    s.run_for(2_000);
    s.faults.min_delay = min_delay;
    s.faults.max_delay = max_delay;
    s.restart(1);
    s.restart(2);
    // the reservations that the two owners recovered, as own slots that may have been proposed
    let reserved: Vec<Slot> = (0..3)
        .flat_map(|i| {
            let (lo, hi) = s.nodes[i].uncertain.expect("a reservation");
            (lo..hi).filter(move |slot| *slot % 3 == i as Slot)
        })
        .collect();
    assert!(reserved.len() > 100, "{} reserved slots", reserved.len());
    let from = s.now;
    let mut barrier = None;
    while s.now - from < limit {
        s.run_for(50);
        if barrier.is_some_and(|id| s.delivered_at.contains_key(&(0, id)))
            && s.nodes
                .iter()
                .all(|node| reserved.iter().all(|slot| node.durable.contains(slot)))
        {
            return Some(s.now - from);
        }
        if barrier.is_none_or(|id| s.rejected.contains(&id)) {
            barrier = s.propose(0);
        }
    }
    None
}

/// the bound is that of the slowest seeds: an owner settles its own slots in up to 5 bursts (STUCK_BURST), each
/// after suspect_ms and with two round trips. 10 more ways are for the first heartbeats, for the
/// attempts that lose a duel and for the entry itself. so it is 2.5 s and 15 round trips
#[test]
fn settle_times() {
    for delay in [
        (1, 5),
        (150, 400),
        (200, 500),
        (300, 700),
        (400, 1000),
        (600, 1400),
        (1000, 2000),
        // the round trips of one duel differ by far
        (1, 3000),
    ] {
        let suspect_ms = CoreConfig::new(0, 3).suspect_ms;
        let bound = 5 * (suspect_ms + 4 * delay.1) + 10 * delay.1;
        let times: Vec<Option<u64>> = (0..8).map(|s| settle_time(s, delay, bound)).collect();
        assert!(
            times.iter().all(Option::is_some),
            "one way {delay:?} ms, bound {bound} ms, by seed: {times:?}"
        );
    }
}

const STARTS: [(u8, u64); 4] = [(3, 0), (3, 500), (5, 0), (5, 500)];

fn time_to_prefix(s: &mut Sim, target: Slot, start: u64, bound: u64) -> u64 {
    let peers = 0..s.nodes.len() as NodeId;
    while !peers
        .clone()
        .all(|peer| s.applied(peer) >= target && s.core(peer).has_quorum(s.now))
    {
        assert!(
            s.now - start < bound,
            "prefix {target} after {bound} ms: {}",
            s.describe("full restart")
        );
        s.run_for(1);
    }
    s.now - start
}

#[test]
fn full_restart_settles_with_a_lagging_reserved_owner() {
    const ONE_WAY_MS: u64 = 1;
    for (nodes, delay_ms) in STARTS {
        let peers = 0..NodeId::from(nodes);
        let mut s = Sim::cluster(0, nodes, |c| c.revoke_window = Some(Slot::from(nodes)));
        s.faults.fifo = true;
        s.faults.min_delay = ONE_WAY_MS;
        s.faults.max_delay = ONE_WAY_MS;
        s.run_for(300);
        for peer in peers.clone() {
            s.propose(peer).expect("initial write");
            s.run_for(5);
        }
        s.run_for(10);

        // the majority revokes the first unused slot of the isolated owner
        s.partition(&[0]);
        s.run_for(s.cfgs[0].suspect_ms + 100);
        let lagging = s.applied(0);
        let target = s.applied(1);
        assert_eq!(lagging + 1, target);
        assert!(peers.clone().skip(1).all(|i| s.applied(i) == target));
        s.expect_redelivery();
        for peer in peers.clone() {
            s.sync_tail(peer);
            s.power_loss(peer, u64::MAX);
        }
        s.clear_cut();

        let mut reserved_end = 0;
        for peer in peers.clone().skip(1).chain(std::iter::once(0)) {
            if peer == 0 && delay_ms != 0 {
                s.run_for(delay_ms);
            }
            s.restart(peer);
            assert!(s.core(peer).fence().is_some());
            let (lo, hi) = s.nodes[usize::from(peer)].uncertain.expect("a reservation");
            let mut slots = (lo..hi).filter(|slot| slot % Slot::from(nodes) == Slot::from(peer));
            assert_eq!(slots.clone().count(), 63, "node {peer}: {lo}..{hi}");
            reserved_end = reserved_end.max(slots.next_back().expect("a reserved slot") + 1);
        }
        assert_eq!(s.applied(0), lagging);

        // the other owners already have the startup prefix in their wals. on the first
        // tick a prepare from node 0 can learn its missing noop in one round trip.
        let last_start = s.now;
        let startup_bound = s.tick_every + 2 * ONE_WAY_MS;
        let startup_ms = time_to_prefix(&mut s, target, last_start, startup_bound);
        // a late owner needs a fetch for the other owners' slots after two heartbeats.
        let settle_bound = startup_bound + 2 * s.cfgs[0].heartbeat_ms + 2 * ONE_WAY_MS;
        let settled_ms = time_to_prefix(&mut s, reserved_end, last_start, settle_bound);
        eprintln!(
            "N={nodes}, delay={delay_ms} ms, prefix={lagging}/{target}, reserved_end={reserved_end}, startup={startup_ms} ms, settled={settled_ms} ms after last start"
        );
        s.check_final().expect("all chosen entries replayed");
    }
}

#[test]
fn full_restart_with_writes_in_flight() {
    for (nodes, delay_ms) in STARTS {
        let peers = 0..NodeId::from(nodes);
        let mut s = Sim::cluster(0, nodes, |c| c.revoke_window = Some(Slot::from(nodes)));
        s.faults.fifo = true;
        s.run_for(300);
        // each owner has written its accept. no other voter has seen the proposal.
        for peer in peers.clone() {
            s.propose(peer).expect("write");
            assert_eq!(s.core(peer).max_accepted(), Some(Slot::from(peer)));
            assert_eq!(s.applied(peer), 0);
        }
        for peer in peers.clone() {
            s.sync_tail(peer);
            s.power_loss(peer, u64::MAX);
        }
        for peer in peers.clone().skip(1) {
            s.restart(peer);
        }
        s.run_for(delay_ms);
        s.restart(0);
        let bound = s.tick_every + s.cfgs[0].heartbeat_ms + 4 * s.faults.max_delay;
        let start = s.now;
        let elapsed = time_to_prefix(&mut s, Slot::from(nodes), start, bound);
        eprintln!("N={nodes}, delay={delay_ms} ms, writes in flight, prefix in {elapsed} ms");
        s.check_final().expect("all chosen writes delivered");
    }
}

/// a restarted owner whose Prepare for its reserved slots gets no answer but the Nacks of the test. one
/// peer has votes, so there is a majority for each new ballot (r15)
struct Starter {
    core: Core,
    now: u64,
    owner: NodeId,
    from: Slot,
    to: Slot,
    ballot: Ballot,
}

impl Starter {
    /// the first Prepare leaves at `now`; the settings hold for the restarted core only
    fn new(me: NodeId, now: u64, set: impl Fn(&mut CoreConfig)) -> Starter {
        let mut sim = Sim::cluster(1, 3, |_| {});
        sim.run_for(300);
        sim.propose(me);
        sim.run_for(300);
        sim.crash(me, u64::MAX);
        let mut cfg = sim.cfgs[me as usize].clone();
        set(&mut cfg);
        let core = Core::recover(cfg, None, sim.nodes[me as usize].wal.clone());
        let mut starter = Starter {
            now,
            owner: me,
            from: core.max_seen().expect("proposed") + 1,
            to: 0,
            ballot: Ballot::default(),
            core,
        };
        assert!(starter.tick(now), "settles its reserved slots");
        starter
    }

    /// whether a new ballot leaves at this time. the timer runs with the heartbeat round, so only a
    /// tick that comes heartbeat_ms after the one before it says something about the rest
    fn tick(&mut self, now: u64) -> bool {
        self.now = now;
        let beat = Heartbeat {
            joined: true,
            born: true,
            fence: Some(0),
            ..Heartbeat::default()
        };
        self.core
            .on_message(now, (self.owner + 1) % 3, Msg::Heartbeat(beat));
        self.core.tick(now);
        let old = self.ballot;
        for out in self.core.drain() {
            if let Output::Send {
                msg:
                    Msg::Prepare {
                        ballot,
                        owner,
                        from,
                        to,
                        ..
                    },
                ..
            } = out
                && (owner, from) == (self.owner, self.from)
            {
                (self.ballot, self.to) = (ballot, to);
            }
        }
        self.core.synced();
        assert!(self.ballot >= old);
        self.ballot != old
    }

    fn nack(&mut self, now: u64) {
        self.now = now;
        let nack = Msg::Nack {
            ballot: self.ballot,
            promised: Ballot {
                round: self.ballot.round + 1,
                node: (self.owner + 1) % 3,
            },
            owner: self.owner,
            from: self.from,
            to: self.to,
            revoked_to: 0,
        };
        self.core.on_message(now, (self.owner + 1) % 3, nack);
    }
}

/// r6: a beaten starter rests for its turn, (id + 1) x heartbeat_ms, and for a quiet time, the age
/// of its ballot up to a limit: 4 x heartbeat_ms, twice as much for each further ballot, never
/// more than 8 x lease_ms. then for as long again as Nacks have come
#[test]
fn a_beaten_starter_rests_for_the_round_trip_that_its_nacks_show() {
    let mut starter = Starter::new(1, 0, |_| {});
    // age of the ballot at the first nack, how long nacks come, the rest after the last one
    for row @ (age, nacks_ms, rest) in [
        // a partition that ends: the age says nothing about the round trip
        (20_000, 0, 100 + 200),
        // a long round trip: each repetition gets its nack
        (1000, 900, 100 + 400 + 900),
        (20_000, 100, 100 + 800 + 100),
        // a short one: nothing was repeated, so one nack
        (30, 0, 100 + 30),
        (20_000, 0, 100 + 3200),
        (20_000, 0, 100 + 6400),
        // 8 x lease_ms from here on
        (20_000, 0, 100 + 12_000),
        (20_000, 0, 100 + 12_000),
    ] {
        let first = starter.now + age;
        let last = first + nacks_ms;
        // the timer runs with the heartbeat round
        let deadline = last + rest + 50;
        while !starter.tick(starter.now + 10) {
            let now = starter.now;
            assert!(
                now < deadline,
                "(age, nacks, rest) {row:?}: no new ballot {} ms after the last nack",
                now - last
            );
            if (first..=last).contains(&now) && (now - first).is_multiple_of(100) {
                starter.nack(now);
            }
        }
        assert!(
            starter.now >= last + rest,
            "(age, nacks, rest) {row:?}: a new ballot {} ms after the first nack",
            starter.now as i64 - first as i64
        );
    }
}

/// the settings of a core have no upper limit of their own, so no rest may wrap to a short one
#[test]
fn a_rest_is_exact_for_any_setting() {
    // heartbeat_ms, lease_ms, ages of the ballots at their nack, rest after the last nack
    let cases: [(u64, u64, &[u64], u64); 8] = [
        // the first quiet time has the limit of 8 x lease_ms too
        (100, 40, &[500], 200 + 320),
        (100, 40, &[500, 500], 200 + 320),
        // 8 x lease_ms does not fit into 64 bits
        (50, 1 << 61, &[20_000], 100 + 200),
        (50, 1 << 61, &[20_000, 20_000], 100 + 400),
        (50, u64::MAX, &[20_000], 100 + 200),
        (50, u64::MAX, &[20_000, 20_000], 100 + 400),
        // neither does 4 x heartbeat_ms, and the turn just does
        (1 << 62, u64::MAX, &[20_000], (1 << 63) + 20_000),
        // nor twice 4 x heartbeat_ms at the second ballot
        (1 << 61, u64::MAX, &[20_000, 20_000], (1 << 62) + 20_000),
    ];
    for case @ (heartbeat_ms, lease_ms, ages, rest) in cases {
        let beaten = || {
            let mut starter = Starter::new(1, 0, |c| {
                c.heartbeat_ms = heartbeat_ms;
                c.lease_ms = lease_ms;
                c.suspect_ms = u64::MAX;
            });
            for (i, age) in ages.iter().enumerate() {
                if i > 0 {
                    // no rest of a ballot is longer than that of the last one
                    assert!(starter.tick(starter.now + rest), "{case:?}: no new ballot");
                }
                starter.nack(starter.now + age);
            }
            starter
        };
        let mut early = beaten();
        assert!(!early.tick(early.now + rest - 1), "{case:?}: too early");
        let mut due = beaten();
        assert!(due.tick(due.now + rest), "{case:?}: too late");
    }
}

/// at the end of the clock, or with a turn that does not fit, the rest ends with the clock
#[test]
fn a_rest_that_does_not_fit_lasts_until_the_end_of_the_clock() {
    let end = u64::MAX;
    for case @ (me, heartbeat_ms, start) in [
        (1, end, 0),
        (1, 1 << 63, 0),
        (2, end / 2, 0),
        (1, 50, end - 120),
        (2, end, end - 120),
    ] {
        let beaten = || {
            let mut starter = Starter::new(me, start, |c| {
                c.heartbeat_ms = heartbeat_ms;
                c.lease_ms = end;
                c.suspect_ms = end;
            });
            starter.nack(start + 20);
            starter.nack(start + 60);
            starter
        };
        assert!(!beaten().tick(end - 1), "{case:?}: too early");
        assert!(beaten().tick(end), "{case:?}: too late");
    }
}
