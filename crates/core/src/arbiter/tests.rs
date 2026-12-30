#![allow(clippy::type_complexity, reason = "a row of a table")]

use super::*;
use crate::CoreConfig;
use crate::config::{LEAD, Member};

/// two masters, the arbiter and a third node
const A: NodeId = 0;
const B: NodeId = 1;
const T: NodeId = 2;
const C: NodeId = 3;

fn member(id: NodeId, kind: Kind, voting: bool) -> Member {
    let addr = String::new();
    Member {
        id,
        kind,
        voting,
        uid: None,
        addr,
    }
}

fn data(id: NodeId) -> Member {
    member(id, Kind::Data, true)
}

fn learner(id: NodeId) -> Member {
    member(id, Kind::Data, false)
}

fn arbiter(id: NodeId) -> Member {
    member(id, Kind::Arbiter, true)
}

fn state(members: &[Member]) -> ConfigState {
    let members = members.to_vec();
    ConfigState {
        members,
        ..ConfigState::genesis(0)
    }
}

fn dual() -> ConfigState {
    state(&[data(A), data(B), arbiter(T)])
}

/// a participant in the view with this report
fn up(id: NodeId, durable: impl Into<Option<Slot>>) -> Report<'static> {
    Report {
        id,
        in_view: true,
        durable: durable.into(),
        said: Some(Said {
            joined: true,
            ..Said::default()
        }),
    }
}

/// in the view before its first heartbeat
fn mute(id: NodeId, durable: impl Into<Option<Slot>>) -> Report<'static> {
    Report {
        said: None,
        ..up(id, durable)
    }
}

/// out of the view; the report is still known or not
fn gone(id: NodeId, durable: impl Into<Option<Slot>>) -> Report<'static> {
    Report {
        in_view: false,
        ..up(id, durable)
    }
}

fn based(id: NodeId, base: Slot) -> Report<'static> {
    Report {
        said: Some(Said {
            base,
            joined: true,
            ..Said::default()
        }),
        ..up(id, base)
    }
}

#[test]
fn the_base_of_an_arbiter() {
    let with_learner = state(&[data(A), data(B), arbiter(T), learner(C)]);
    let single = state(&[data(A), arbiter(T)]);
    let promoted = state(&[data(A), data(B), arbiter(T), data(C)]);
    let (ab, near) = ([up(A, 70), up(B, 80)], 20_000 - LEAD + 1);
    let masters = [up(A, 19_000), up(B, 19_000)];
    let and_c = |c: Report<'static>| [masters[0], masters[1], c];
    #[rustfmt::skip]
    let rows: &[(&str, &[&ConfigState], bool, (Slot, Slot), &[Report], Slot)] = &[
        ("both masters run: the lowest report", &[&dual()], false, (90, 90), &ab, 70),
        ("the arbiter is the least durable: its own", &[&dual()], false, (60, 90), &ab, 60),
        ("a master out of the view: its last report", &[&dual()], false, (90, 90), &[up(A, 70), gone(B, 40)], 40),
        ("a master without a report: slot 0", &[&dual()], false, (90, 90), &[up(A, 70), up(B, None)], 0),
        ("a master that nobody names: slot 0", &[&dual()], false, (90, 90), &[up(A, 70)], 0),
        ("a learner arbiter: a master out of view does not count", &[&dual()], true, (90, 90), &[up(A, 70), gone(B, 40)], 70),
        ("a learner arbiter: in view without a report: slot 0", &[&dual()], true, (90, 90), &[up(A, 70), up(B, None)], 0),
        ("a data learner in view without a report, cursor below LEAD: slot 0", &[&with_learner], false, (90, 90), &[up(A, 70), up(B, 80), up(C, None)], 0),
        ("a master that a pending change promotes counts", &[&with_learner, &promoted], false, (90, 90), &[up(A, 70), up(B, 80), gone(C, 40)], 40),
        ("a data learner less than LEAD behind the cursor counts", &[&with_learner], false, (19_500, 20_000), &and_c(up(C, near)), near),
        ("a data learner LEAD behind does not count", &[&with_learner], false, (19_500, 20_000), &and_c(up(C, near - 1)), 19_000),
        ("a data learner out of view does not count", &[&with_learner], false, (19_500, 20_000), &and_c(gone(C, near)), 19_000),
        ("a learner arbiter counts a near data learner too", &[&with_learner], true, (19_500, 20_000), &and_c(up(C, near)), near),
        ("a removed master of a ring that is still open counts", &[&dual(), &single], false, (90, 90), &[up(A, 70)], 0),
        ("the old ring is closed: the removed master is gone", &[&single], false, (90, 90), &[up(A, 70)], 70),
    ];
    for (name, rings, learner, (durable, cursor), reports, base) in rows {
        let got = arbiter_base(rings, *learner, *durable, *cursor, reports);
        assert_eq!(got, *base, "{name}");
    }
}

#[test]
fn a_report_of_no_known_wal_counts_for_nobody() {
    let mut core = Core::new(CoreConfig::new(A, 3));
    for (wal, durable) in [(None, None), (Some(7), Some(40))] {
        let peer = core.peers.get_mut(&B).unwrap();
        (peer.wal, peer.durable) = (wal, 40);
        let reports = core.reports();
        let of_b = reports.iter().find(|report| report.id == B).unwrap();
        assert_eq!(of_b.durable, durable);
    }
}

#[test]
fn whom_an_arbiter_behind_every_base_asks() {
    #[rustfmt::skip]
    let rows: &[(&str, &[Report], Jump)] = &[
        ("below the base of each master: asks the lowest", &[based(A, 300), based(B, 200)], Jump::Ask(B)),
        ("at the base of one master: stays", &[based(A, 300), based(B, 100)], Jump::Stay),
        ("a master out of view does not count", &[based(A, 300), gone(B, 0)], Jump::Ask(A)),
        ("no master in view: stays", &[gone(A, 300), gone(B, 300)], Jump::Stay),
        ("a master in view before its first heartbeat: nothing is proved", &[based(A, 300), mute(B, 300)], Jump::Stay),
        ("a master that says base 0: stays", &[based(A, 300), based(B, 0)], Jump::Stay),
        ("one that is no master does not count", &[based(A, 300), based(B, 200), based(C, 0)], Jump::Ask(B)),
    ];
    for (name, reports, jump) in rows {
        assert_eq!(jump_base(&dual(), None, 100, reports), *jump, "{name}");
    }
}

#[test]
fn whether_an_arbiter_installs_the_answer() {
    let ring = state(&[data(A), data(B), arbiter(T), data(C)]);
    let (at, both) = (200, [up(A, 200), up(B, 250)]);
    #[rustfmt::skip]
    let rows: &[(&str, &ConfigState, Slot, &[Report], Jump)] = &[
        ("each report at or above the base: installs", &dual(), at, &both, Jump::Install),
        ("a report below the base: waits", &dual(), at, &[up(A, 200), up(B, 199)], Jump::Wait),
        ("a report not known: waits", &dual(), at, &[up(A, 200), up(B, None)], Jump::Wait),
        ("a report of a master out of view counts", &dual(), at, &[up(A, 200), gone(B, 250)], Jump::Install),
        ("the base of the answer is not above the cursor: stays", &dual(), 100, &both, Jump::Stay),
        ("C is no master: it does not count", &dual(), at, &[both[0], both[1], based(C, 0)], Jump::Install),
        ("C is one and is below the base: waits", &ring, at, &[both[0], both[1], up(C, 150)], Jump::Wait),
        ("C is one and nobody knows of it: waits", &ring, at, &both, Jump::Wait),
    ];
    for (name, newest, at, reports, jump) in rows {
        assert_eq!(jump_base(newest, Some(*at), 100, reports), *jump, "{name}");
    }
}

/// section 3 of the plan: B is lost, and RING REMOVE of it on A; J is 200
#[test]
fn the_arbiter_and_a_lost_voter() {
    let next = state(&[data(A), arbiter(T)]);
    let remove = Op::Remove { id: B };
    // the state, the cursor of T, the report of B: the exception, and what the jump does
    #[rustfmt::skip]
    let rows: &[(&str, Slot, Option<Slot>, bool, Jump)] = &[
        ("at the head, also on hold: 8.3 passes by itself", 1000, Some(900), false, Jump::Stay),
        ("behind, and A holds its next slot: fetches, 8.3 refuses", 500, Some(150), false, Jump::Stay),
        ("behind every base, report of B at or above J: jumps", 100, Some(200), true, Jump::Install),
        ("behind every base, report of B below J: waits, REMOVE passes", 100, Some(199), true, Jump::Wait),
        ("behind every base, report of B not known: waits, REMOVE passes", 100, None, true, Jump::Wait),
    ];
    for (name, cursor, b, excepted, jump) in rows {
        let reports = [based(A, 200), gone(B, *b)];
        let got = alive_behind_base(&remove, &next, T, Some(*cursor), 200, &reports);
        assert_eq!(got, *excepted, "{name}");
        let got = match jump_base(&dual(), None, *cursor, &reports) {
            Jump::Ask(A) => jump_base(&dual(), Some(200), *cursor, &reports),
            other => other,
        };
        assert_eq!(got, *jump, "{name}");
    }
    let got = jump_base(&next, Some(200), 100, &[based(A, 200), gone(B, None)]);
    assert_eq!(got, Jump::Install, "REMOVE is delivered at A: T jumps");
}

#[test]
fn the_exception_for_a_remove() {
    let next = state(&[data(A), data(C), arbiter(T)]);
    let remove = Op::Remove { id: B };
    let promote = Op::Promote { id: C, uid: 1 };
    let all = [up(A, 200), up(C, 200)];
    #[rustfmt::skip]
    let rows: &[(&str, &Op, NodeId, Option<Slot>, &[Report], bool)] = &[
        ("behind the base, each data voter that stays holds it", &remove, T, Some(199), &all, true),
        ("not behind the base of the origin", &remove, T, Some(200), &all, false),
        ("the arbiter is not in the view", &remove, T, None, &all, false),
        ("a data voter that stays is below the base", &remove, T, Some(199), &[up(A, 200), up(C, 199)], false),
        ("a data voter that stays has no report", &remove, T, Some(199), &[up(A, 200)], false),
        ("a PROMOTE has no exception", &promote, T, Some(199), &all, false),
        ("a master has no exception", &remove, A, Some(199), &all, false),
    ];
    for (name, op, id, cursor, reports, excepted) in rows {
        let got = alive_behind_base(op, &next, *id, *cursor, 200, reports);
        assert_eq!(got, *excepted, "{name}");
    }
}

fn starts_above(base: Slot, member: NodeId, durable: Option<Slot>) -> PromoteRefusal {
    let arbiter = T;
    PromoteRefusal::StartsAbove {
        arbiter,
        base,
        member,
        durable,
    }
}

#[test]
fn what_a_promotion_asks() {
    let new_arbiter = state(&[data(A), data(B), member(T, Kind::Arbiter, false)]);
    let new_master = state(&[data(A), data(B), arbiter(T), learner(C)]);
    let no_arbiter = state(&[data(A), data(B), learner(C)]);
    let t = |base| [up(A, 500), up(B, 400), based(T, base)];
    let c = |durable| [based(T, 300), up(C, durable)];
    #[rustfmt::skip]
    let rows: &[(&str, &ConfigState, NodeId, Kind, &[Report], Result<(), PromoteRefusal>)] = &[
        ("an arbiter that starts at or below each report", &new_arbiter, T, Kind::Arbiter, &t(400), Ok(())),
        ("an arbiter that starts above a report", &new_arbiter, T, Kind::Arbiter, &t(401), Err(starts_above(401, B, Some(400)))),
        ("an arbiter, a master without a report, base 0", &new_arbiter, T, Kind::Arbiter, &[up(A, 500), based(T, 0)], Err(starts_above(0, B, None))),
        ("an arbiter that is not in the view", &new_arbiter, T, Kind::Arbiter, &[up(A, 500), up(B, 400), gone(T, 0)], Err(PromoteRefusal::NotHeard(T))),
        ("a master durable at the base of the arbiter", &new_master, C, Kind::Data, &c(Some(300)), Ok(())),
        ("a master below the base of the arbiter", &new_master, C, Kind::Data, &c(Some(299)), Err(starts_above(300, C, Some(299)))),
        ("a master without a report", &new_master, C, Kind::Data, &c(None), Err(starts_above(300, C, None))),
        ("a master while the arbiter is not in the view", &new_master, C, Kind::Data, &[gone(T, 0), up(C, 900)], Err(PromoteRefusal::NotHeard(T))),
        ("a master without an arbiter", &no_arbiter, C, Kind::Data, &[], Ok(())),
        ("an arbiter in view before its first heartbeat", &new_arbiter, T, Kind::Arbiter, &[up(A, 500), up(B, 400), mute(T, None)], Err(PromoteRefusal::NoBase(T))),
        ("an arbiter that says base 0, each report known", &new_arbiter, T, Kind::Arbiter, &t(0), Ok(())),
        ("a master, the arbiter before its first heartbeat", &new_master, C, Kind::Data, &[mute(T, None), up(C, 150)], Err(PromoteRefusal::NoBase(T))),
        ("a master, the arbiter says base 0", &new_master, C, Kind::Data, &[based(T, 0), up(C, 150)], Ok(())),
    ];
    for (name, state, id, kind, reports, result) in rows {
        let got = promote_allowed(&[state], *id, *kind, reports);
        assert_eq!(got, *result, "{name}");
    }
}

#[test]
fn when_a_promotion_is_answered() {
    use Uncovered::{Below, Logs, NotHeard, NotJoined, NotStarted};
    let above = |durable| Logs(starts_above(800, B, durable));
    let ring = state(&[data(A), data(B), arbiter(T), data(C)]);
    let plain = state(&[data(A), data(B), data(C)]);
    let base = |durable| Report {
        durable: Some(durable),
        ..based(T, 800)
    };
    let zero = Report {
        durable: Some(1000),
        ..based(T, 0)
    };
    let good = [up(A, 900), up(B, 900), base(1000), up(C, 900)];
    let with = |r: Report<'static>| good.map(|old| if old.id == r.id { r } else { old });
    let not_joined = Report {
        said: Some(Said::default()),
        ..up(C, 900)
    };
    #[rustfmt::skip]
    let rows: &[(&str, &ConfigState, NodeId, Kind, Slot, &[Report], Result<(), Uncovered>)] = &[
        ("a new master, all true", &ring, C, Kind::Data, 1000, &good, Ok(())),
        ("the cursor is below E", &ring, C, Kind::Data, 999, &good, Err(NotStarted)),
        ("the new voter has not said joined", &ring, C, Kind::Data, 1000, &with(not_joined), Err(NotJoined)),
        ("the new voter is not in view", &ring, C, Kind::Data, 1000, &with(gone(C, 900)), Err(NotHeard)),
        ("the base of the arbiter passed a report", &ring, C, Kind::Data, 1000, &with(up(B, 799)), Err(above(Some(799)))),
        ("a report is not known", &ring, C, Kind::Data, 1000, &with(up(B, None)), Err(above(None))),
        ("the arbiter is not in view", &ring, C, Kind::Data, 1000, &with(gone(T, 1000)), Err(Logs(PromoteRefusal::NotHeard(T)))),
        ("a new master without an arbiter", &plain, C, Kind::Data, 1000, &[up(C, None)], Ok(())),
        ("a new arbiter durable at E", &ring, T, Kind::Arbiter, 1000, &good, Ok(())),
        ("a new arbiter durable below E", &ring, T, Kind::Arbiter, 1000, &with(base(999)), Err(Below(Some(999)))),
        ("a new arbiter above the report of a master", &ring, T, Kind::Arbiter, 1000, &with(up(B, 799)), Err(above(Some(799)))),
        ("the arbiter is in view before its first heartbeat", &ring, C, Kind::Data, 1000, &with(mute(T, 1000)), Err(Logs(PromoteRefusal::NoBase(T)))),
        ("the arbiter says base 0", &ring, C, Kind::Data, 1000, &with(zero), Ok(())),
        ("the new voter is in view before its first heartbeat", &ring, C, Kind::Data, 1000, &with(mute(C, 900)), Err(NotHeard)),
    ];
    for (name, state, id, kind, cursor, reports, covered) in rows {
        let got = promote_covered(&[state], A, *id, *kind, 1000, *cursor, reports);
        assert_eq!(got, *covered, "{name}");
    }
}

#[test]
fn whose_disk_has_the_end_of_the_ring_before() {
    let begins = |members: &[Member]| ConfigState {
        ring_start: 1000,
        ..state(members)
    };
    let dual = begins(&[data(A), arbiter(T), data(C)]);
    let after_a_removal = begins(&[data(A), arbiter(T)]);
    let learns = begins(&[data(A), arbiter(T), learner(C)]);
    let masters = begins(&[data(A), data(B), data(C)]);
    // both are far enough for each other thing that a promotion asks
    let t = |durable| Report {
        durable: Some(durable),
        ..based(T, 800)
    };
    #[rustfmt::skip]
    let rows: &[(&str, &ConfigState, NodeId, &[Report], bool)] = &[
        ("the origin alone", &dual, A, &[up(A, 1000), t(999), up(C, 999)], false),
        ("the arbiter", &dual, A, &[up(A, 1000), t(1000), up(C, 999)], true),
        ("the new master", &dual, A, &[up(A, 1000), t(999), up(C, 1000)], true),
        ("nobody has a report", &dual, A, &[up(A, 1000)], false),
        ("a word of before the present link", &dual, A, &[up(A, 1000), t(999), mute(C, 1000)], false),
        ("a master that is away", &dual, A, &[up(A, 1000), t(999), gone(C, 1000)], false),
        ("a learner", &learns, A, &[up(A, 1000), t(999), up(C, 1000)], false),
        ("a node that is no voter any more", &after_a_removal, A, &[up(A, 1000), t(999), up(B, 1000)], false),
        ("three masters, and the origin alone", &masters, A, &[up(A, 1000), up(B, 999), up(C, 999)], false),
        ("three masters, and another one", &masters, A, &[up(A, 1000), up(B, 1000), up(C, 999)], true),
        ("the only voter that is left", &begins(&[data(A)]), A, &[up(A, 1000), up(B, 999)], true),
        ("the origin has removed itself", &begins(&[data(B)]), A, &[up(A, 1000), up(B, 999)], false),
    ];
    for (name, ring, me, reports, second) in rows {
        assert_eq!(second_log(ring, *me, reports), *second, "{name}");
    }

    // beside an arbiter a promotion asks for it, and what is missing before it comes first
    let covered =
        |reports: &[Report]| promote_covered(&[&dual], A, C, Kind::Data, 1000, 1000, reports);
    let one = [up(A, 1000), t(999), up(C, 999)];
    assert_eq!(covered(&one), Err(Uncovered::OnlyLog(A)));
    assert_eq!(covered(&[one[0], t(1000), one[2]]), Ok(()));
    let above = Uncovered::Logs(starts_above(800, C, Some(799)));
    assert_eq!(covered(&[one[0], one[1], up(C, 799)]), Err(above));
    // the ring at the cursor counts, and not the pending one
    let pending = ConfigState {
        ring_start: 2000,
        ..dual.clone()
    };
    let both = |reports: &[Report]| {
        promote_covered(&[&dual, &pending], A, C, Kind::Data, 1000, 1000, reports)
    };
    assert_eq!(both(&[one[0], t(1000), one[2]]), Ok(()));
    let plain = promote_covered(&[&masters], A, C, Kind::Data, 1000, 1000, &one);
    assert_eq!(plain, Ok(()), "without an arbiter +OK promises nothing");
}

#[test]
fn a_master_that_another_voter_hears() {
    let with_learner = state(&[data(A), data(B), arbiter(T), learner(C)]);
    let hears = |id, hears| Report {
        said: Some(Said {
            hears,
            ..Said::default()
        }),
        ..up(id, None)
    };
    let silent_t = Report {
        said: hears(T, &[(B, 0)]).said,
        ..gone(T, None)
    };
    let (b, t, none) = (&[(B, 0)][..], &[(T, 0)][..], &[][..]);
    let cut = [up(A, None), gone(B, None), hears(T, b)];
    // the state and what A knows: the removals it refuses, with the voter that hears, and who is apart
    #[rustfmt::skip]
    let rows: &[(&str, &[Report], NodeId, Option<NodeId>, &[NodeId])] = &[
        ("the link A-B is cut, T hears B", &cut, B, Some(T), &[B]),
        ("B is stopped: nobody hears it", &[up(A, None), gone(B, None), hears(T, none)], B, None, &[]),
        ("B is in the view", &[up(A, None), up(B, None), hears(T, b)], B, None, &[]),
        ("the node removes itself", &cut, A, None, &[B]),
        ("only a voter out of view says it hears B", &[gone(B, None), silent_t], B, None, &[]),
        ("only a learner says it hears B", &[gone(B, None), hears(C, b)], B, None, &[]),
        ("an arbiter that B hears is no data voter", &[up(A, None), hears(B, t), gone(T, None)], T, None, &[]),
        ("a learner that T hears is no data voter", &[up(B, None), hears(T, &[(C, 0)]), gone(C, None)], C, None, &[]),
        ("a voter in view before its first heartbeat hears nobody", &[up(A, None), gone(B, None), mute(T, None)], B, None, &[]),
        ("B is in view before its first heartbeat: in view all the same", &[up(A, None), mute(B, None), hears(T, b)], B, None, &[]),
    ];
    for (name, reports, target, refused, others) in rows {
        let got = remove_refused(&with_learner, *target, reports);
        assert_eq!(got, *refused, "{name}");
        assert_eq!(apart(&with_learner, reports), *others, "{name}");
    }
    let heard: Vec<_> = heard_by(&with_learner, B, &[hears(A, b), hears(T, b)]).collect();
    assert_eq!(heard, [A, T], "each voter of the view that says it");
}

#[test]
fn the_shape_of_a_state() {
    let new_arbiter = member(T, Kind::Arbiter, false);
    #[rustfmt::skip]
    let rows: &[(&str, &[Member], Shape)] = &[
        ("one master", &[data(A)], Shape::Single),
        ("one master and the arbiter", &[data(A), arbiter(T)], Shape::Single),
        ("two masters", &[data(A), data(B)], Shape::Pair),
        ("two masters and the arbiter", &[data(A), data(B), arbiter(T)], Shape::Dual),
        ("three masters", &[data(A), data(B), data(C)], Shape::Ring),
        ("three masters and the arbiter", &[data(A), data(B), arbiter(T), data(C)], Shape::Ring),
        ("a data learner is no master", &[data(A), data(B), learner(C)], Shape::Pair),
        ("an arbiter learner is no arbiter", &[data(A), data(B), new_arbiter], Shape::Pair),
    ];
    for (name, members, want) in rows {
        assert_eq!(shape(&state(members)), *want, "{name}");
    }
}
