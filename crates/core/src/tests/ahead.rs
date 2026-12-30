//! r17: the steps of a claim ahead on one core. the schedules are in tests/ahead

use super::*;

const SET: Ahead = Ahead {
    span_ms: 800,
    budget_per_s: 10,
};

/// one of IDS gives way, and a majority hears it for as long as a test needs
fn giving(me: NodeId, wal: &[WalRecord], change: impl FnOnce(&mut CoreConfig)) -> Core {
    let mut core = member(me, 0, wal, |cfg| {
        cfg.ahead = Some(SET);
        cfg.lead_override = Some(1024);
        (cfg.suspect_ms, cfg.lease_ms) = (1 << 40, 1 << 40);
        change(cfg);
    });
    for id in IDS.into_iter().filter(|id| *id != me) {
        hear(&mut core, 0, id, beat(0, Some(0)));
    }
    core.drain();
    core
}

/// its owner proposes at this slot
fn proposed(core: &mut Core, now: u64, slot: Slot) -> Vec<Output> {
    let from = core.owner(slot);
    let propose = Msg::Propose {
        slot,
        value: Value::Entry(numbered(from, slot).into()),
        skip_from: slot,
        ring: 0,
    };
    core.on_message(now, from, propose);
    core.drain()
}

fn info(core: &Core) -> AheadInfo {
    core.claims_ahead().expect("it gives way")
}

/// the sum covers the whole span wherever a proposal stands in its step
#[test]
fn the_claim_is_as_long_as_the_proposals_of_the_span() {
    let mut core = giving(900, &[], |_| {});
    assert_eq!((info(&core).size, core.bound), (0, 0), "nobody proposed");
    for (now, slot, bound) in [(99, 0, 4), (150, 3, 10), (150, 3, 10)] {
        proposed(&mut core, now, slot);
        assert_eq!(core.bound, bound);
    }
    for (now, size) in [(899, 6), (900, 3), (9_000, 3)] {
        core.next_hb = now;
        core.tick(now);
        assert_eq!((info(&core).size, core.bound), (size, 10), "{now}");
    }
    let sums = (info(&core).claimed, info(&core).short);
    assert_eq!(sums, (9, 0), "3 above slot 0 and 6 above slot 3");
    // a new entry below the claim is no reason for a longer one, and the bound never falls
    proposed(&mut core, 9_001, 4);
    assert_eq!((info(&core).size, core.bound), (3, 10));
}

#[test]
fn the_window_and_the_tokens_limit_the_claim() {
    let mut core = giving(900, &[], |cfg| cfg.lead_override = Some(64));
    for slot in (0..=27).step_by(3) {
        proposed(&mut core, 1, slot);
    }
    assert_eq!((info(&core).size, core.bound), (16, 32), "half a window");
    core.next_hb = 2;
    core.tick(2);
    assert_eq!(info(&core).short, 1);
    for (tokens, size) in [(5, 5), (2, 0), (-1, 0)] {
        core.giving.as_mut().unwrap().tokens = tokens * 1000;
        core.claim_ahead(false);
        assert_eq!(info(&core).size, size, "no part of a period");
    }
}

/// it begins full, and what the others use and the time fill it. its own proposals do not, and count for no claim
#[test]
fn an_own_proposal_pays_for_the_slots_that_it_passes() {
    let mut core = giving(900, &[], |_| {});
    let most = 2 * (1024 / 4) + 64;
    proposed(&mut core, 1, 0);
    proposed(&mut core, 1, 3);
    assert_eq!((info(&core).tokens, info(&core).credit), (most, 4));
    core.propose(1, numbered(900, 1));
    assert_eq!(placed(&core.drain()), [(1, 11)]);
    // slot 4 is free, and one period costs nothing
    let left = most - (11 - 4 - 3);
    let now = info(&core);
    assert_eq!((now.tokens, now.passed, now.size), (left, 4, 6));
    assert_eq!(core.bound, 12 + 6);
    proposed(&mut core, 1, 12);
    assert_eq!((info(&core).tokens, info(&core).credit), (left + 1, 5));
    core.claim_ahead(false);
    core.enter(201);
    core.claim_ahead(false);
    assert_eq!(info(&core).tokens, left + 3, "10 in a second");
    core.enter(9_000);
    core.claim_ahead(false);
    assert_eq!(info(&core).tokens, most);
}

/// one core for each condition of a claim ahead that does not hold
fn without_a_claim() -> Vec<(&'static str, Core)> {
    type Case = (&'static str, fn(&mut Core));
    let cases: [Case; 8] = [
        ("nobody proposed", |core| core.max_seen = None),
        ("no budget", |core| {
            core.giving = Some(Giving::new(Ahead {
                budget_per_s: 0,
                ..SET
            }))
        }),
        ("not joined", |core| core.fence = None),
        ("before the first tick", |core| core.start = None),
        ("it leaves", |core| {
            let change = ConfigChange {
                id: ChangeId {
                    origin: 900,
                    incarnation: 1,
                    seq: 1,
                },
                expects: 0,
                op: Op::Remove { id: 900 },
            };
            core.leaving = Some(Leave {
                change,
                asker: None,
                slot: None,
            });
        }),
        ("uncertain slots", |core| core.uncertain = Some((5, 8))),
        ("a ring change", |core| {
            let mut next = state(&IDS, &[]);
            (next.epoch, next.start) = (1, 500);
            core.table.push(next);
        }),
        ("no majority hears it", |core| core.view.clear()),
    ];
    let mut cores = Vec::new();
    for (name, change) in cases {
        let mut core = giving(900, &[], |_| {});
        core.max_seen = Some(9);
        change(&mut core);
        cores.push((name, core));
    }
    cores.push(("a pair", of_table(state(&[70, 900], &[]))));
    cores.push(("a learner", of_table(state(&[1, 2, 70, 900], &[900]))));
    cores
}

/// node 900 gives way in this ring
fn of_table(table: ConfigState) -> Core {
    let mut cfg = config(900, table);
    cfg.ahead = Some(SET);
    let joined = [WalRecord::joined(0, 0), WalRecord::Born];
    let mut core = Core::rebuild(cfg, None, joined);
    core.tick(0);
    core.max_seen = Some(9);
    for id in [1, 2, 70, 200] {
        core.view.insert(id);
        hear(&mut core, 0, id, beat(0, Some(0)));
    }
    core
}

#[test]
fn each_condition_of_a_claim_ahead() {
    let mut core = giving(900, &[], |_| {});
    core.max_seen = Some(9);
    let mut dual = state(&IDS, &[]);
    dual.members[1].kind = Kind::Arbiter;
    for (name, mut core, size) in [
        ("three voters", core, 3),
        ("a master beside an arbiter", of_table(dual), 2),
    ] {
        core.claim_ahead(false);
        assert_eq!((core.bound, info(&core).size), (10 + size, size), "{name}");
    }
    for (name, mut core) in without_a_claim() {
        let old = core.bound;
        core.claim_ahead(false);
        assert_eq!((core.bound, info(&core).size), (old, 0), "{name}");
    }
}

/// the time without a claim can be long, and the proposals go on. then only those of the last span count
#[test]
fn the_count_has_a_bound_in_each_state() {
    for (name, mut core) in without_a_claim() {
        let owner = core.owner(0);
        let slots: Vec<Slot> = core.owner_slots(owner, 0, 200).take(50).collect();
        let mut now = 0;
        for slot in slots {
            now += SET.span_ms / 8;
            proposed(&mut core, now, slot);
            let counted = &core.giving.as_ref().unwrap().counted;
            assert!((1..=9).contains(&counted.len()), "{name}: {counted:?}");
        }
        // a proposal ends these
        let ends = [
            "nobody proposed",
            "before the first tick",
            "no majority hears it",
        ]
        .contains(&name);
        assert_eq!(info(&core).size > 0, ends, "{name}");
        let mut able = giving(900, &[], |_| {});
        able.giving.as_mut().unwrap().counted = core.giving.unwrap().counted;
        (able.max_seen, able.now) = (Some(9), now);
        able.claim_ahead(false);
        assert_eq!(info(&able).size, 9 * 3, "{name}");
    }
}

/// another node that gives way pays for its jump itself. else each jump of one would fill the bucket of the other
#[test]
fn a_proposal_of_another_node_is_worth_one_period() {
    let mut core = giving(900, &[], |_| {});
    for (slot, credit) in [(0, 1), (300, 4), (303, 7), (9, 7)] {
        proposed(&mut core, 1, slot);
        assert_eq!(info(&core).credit, credit, "{slot}");
    }
}

/// a proposal that this node does not keep comes again until it is decided. it makes no claim longer
#[test]
fn a_proposal_without_a_place_counts_once_it_is_kept() {
    type Case = (&'static str, fn(&mut Core, Slot));
    let cases: [Case; 2] = [
        ("no vote", |core, _| core.fence = Some(9_000)),
        ("a higher promise", |core, slot| {
            let ballot = Ballot {
                round: 1,
                node: 200,
            };
            core.slots.entry(slot).or_default().promised = ballot;
        }),
    ];
    for (name, change) in cases {
        let mut core = giving(900, &[], |_| {});
        let slot = 3_000;
        change(&mut core, slot);
        for now in 1..=5 {
            proposed(&mut core, now, slot);
            let giving = core.giving.as_ref().unwrap();
            assert_eq!(giving.counted.len(), 0, "{name}");
            assert_eq!((info(&core).size, info(&core).credit), (3, 0), "{name}");
        }
        // the window has the slot now
        core.cfg.lead_override = None;
        core.table.states[0].config.lead = 4_096;
        for now in 6..=8 {
            proposed(&mut core, now, slot);
            let giving = core.giving.as_ref().unwrap();
            assert_eq!(giving.counted, [(0, 1)], "{name}");
        }
    }
}

/// a node that settles the slot of another owner writes no proposal, and nobody else has told of the entry yet
#[test]
fn an_accept_of_a_revocation_raises_the_claim_at_once() {
    let mut core = giving(900, &[], |_| {});
    let value = Value::Entry(numbered(70, 1).into());
    let accept = Msg::Accept {
        ballot: Ballot {
            round: 1,
            node: 200,
        },
        owner: 70,
        from: 30,
        to: 33,
        values: vec![(30, value)],
        ring: 0,
    };
    core.on_message(1, 200, accept.clone());
    let out = core.drain();
    assert_eq!((core.max_seen, core.bound), (Some(30), 34));
    core.on_message(1, 200, accept);
    assert_eq!((core.bound, info(&core).claimed), (34, 3), "a copy");
    // a log tells what the last life has seen, and claims nothing by itself
    let core = giving(900, &written(&out), |_| {});
    assert_eq!((core.max_seen, info(&core).claimed), (Some(30), 0));
}

/// a11: the log has the bound before a vote names it, and the next life proposes above it
#[test]
fn the_record_of_a_claim_goes_before_its_message() {
    let mut core = giving(900, &[], |_| {});
    let out = proposed(&mut core, 1, 0);
    let record = Output::Persist(WalRecord::NextOwnSlot(4));
    let at = out.iter().position(|o| *o == record).expect("a record");
    let claims = |o: &Output| match o {
        Output::Send {
            msg: Msg::Accepted { skip, .. },
            ..
        } => Some(skip.to),
        _ => None,
    };
    let first = out.iter().position(|o| claims(o).is_some()).unwrap();
    assert!(at < first, "{out:?}");
    assert_eq!(claims(&out[first]), Some(4));
    // slot 2 is decided here too, by the claim alone
    assert_eq!(core.decided.get(&2), Some(&Value::Noop));
    let mut core = giving(900, &written(&out), |_| {});
    core.propose(1, numbered(900, 2));
    assert_eq!(placed(&core.drain()), [(2, 5)]);
}

#[test]
fn a_write_waits_for_the_owner_of_the_open_slot() {
    let mut core = member(70, 0, &[], |_| {});
    assert_eq!((core.waits_for(), core.claims_ahead()), (None, None));
    proposed(&mut core, 1, 4);
    // its own slots below are claimed
    assert_eq!((core.cursor(), core.waits_for()), (1, Some(200)));
}

/// the others leave the background work of the cluster to a node that does not say it
#[test]
fn a_heartbeat_says_whether_its_node_gives_way() {
    for ahead in [None, Some(SET)] {
        let mut core = member(900, 0, &[], |cfg| cfg.ahead = ahead);
        assert_eq!(core.beat().gives_way, ahead.is_some());
        let Msg::Heartbeat(beat) = core.heartbeat() else {
            panic!("no heartbeat")
        };
        assert_eq!(beat.gives_way, ahead.is_some());
    }
}

/// a node without a table hears of an entry before it knows who owns the slots
#[test]
fn a_node_without_owners_waits_for_nobody() {
    let mut core = Core::new(CoreConfig::new(7, 0));
    core.max_seen = Some(3);
    assert_eq!((core.cursor(), core.waits_for()), (0, None));
}
