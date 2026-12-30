//! runs of noops in the answer to a question and in a promise

use super::*;

const B1: Ballot = Ballot {
    round: 1,
    node: 200,
};

fn an_entry(seq: u64) -> Value {
    Value::Entry(numbered(200, seq).into())
}

/// the messages with values that go to node 900
fn to_900(core: &mut Core) -> Vec<Msg> {
    let sent = core.drain().into_iter().filter_map(|out| match out {
        Output::Send { to: 900, msg, .. } if value_bytes_of(&msg) > 0 => Some(msg),
        _ => None,
    });
    sent.collect()
}

fn accepted(owner: NodeId, (from, to): (Slot, Slot), values: Vec<(Slot, Value)>) -> WalRecord {
    WalRecord::Accept {
        ballot: B1,
        owner,
        from,
        to,
        values,
    }
}

#[test]
fn an_answer_has_a_run_for_neighbours_only_and_weighs_what_it_is() {
    let values = [(0, Value::Noop), (1, Value::Noop), (2, an_entry(1))];
    let values = values.into_iter().chain([
        (3, Value::Noop),
        // nobody here knows slot 4
        (5, Value::Noop),
    ]);
    let known = WalRecord::Decided {
        values: values.collect(),
    };
    let mut core = member(70, 0, &[known], |_| {});
    core.on_message(1, 900, Msg::Fetch { from: 0 });
    let answer = Msg::Entries {
        entries: vec![(2, an_entry(1))],
        noops: vec![(0, 2), (3, 4), (5, 6)],
    };
    let bytes = 3 * RUN_BYTES + value_bytes(&an_entry(1));
    assert_eq!(value_bytes_of(&answer), bytes);
    assert_eq!(to_900(&mut core), [answer]);
}

/// two answers bring 5,000 slots over a link that holds two values
#[test]
fn a_long_run_needs_no_room_for_each_slot() {
    let values = (0..5_000).map(|s| (s, Value::Noop)).collect();
    let mut core = member(70, 0, &[WalRecord::Decided { values }], |cfg| {
        cfg.link_bytes = 2 * VALUE_BYTES;
    });
    let mut peer = member(900, 0, &[], |_| {});
    let size = ANSWER_SLOTS as Slot;
    for (from, to) in [(0, size), (size, 5_000)] {
        core.on_message(1, 900, Msg::Fetch { from });
        let answer = to_900(&mut core).pop().expect("an answer");
        assert_eq!(
            answer,
            Msg::Entries {
                entries: vec![],
                noops: vec![(from, to)],
            }
        );
        let frame = postcard::to_allocvec(&answer).unwrap().len();
        assert!(frame <= value_bytes_of(&answer), "{frame}");
        peer.on_message(1, 70, answer);
        assert_eq!(peer.cursor(), to);
    }
}

/// only the entries count against the 512 values of an answer. where a run is cut, the next question begins behind the cut
#[test]
fn the_noops_between_the_entries_need_no_question_of_their_own() {
    let end = 20_000;
    let value = |s| match s {
        s if s < 4_000 && s % 2 == 0 => an_entry(s),
        _ => Value::Noop,
    };
    let values = (0..end).map(|s| (s, value(s))).collect();
    let mut core = member(70, 0, &[WalRecord::Decided { values }], |_| {});
    let mut peer = member(900, 0, &[], |_| {});
    let mut asked = Vec::new();
    for now in [50, 150] {
        hear(&mut peer, now, 70, beat(end, Some(0)));
        peer.tick(now);
    }
    while peer.cursor() < end {
        let from = peer.drain().into_iter().find_map(|out| match out {
            Output::Send {
                to: 70,
                msg: Msg::Fetch { from },
                ..
            } => Some(from),
            _ => None,
        });
        let from = from.expect("the next question");
        asked.push(from);
        core.on_message(150, 900, Msg::Fetch { from });
        peer.on_message(150, 70, to_900(&mut core).pop().expect("an answer"));
    }
    // 512 entries and the noops between them, then 4,096 slots
    let cuts = [0, 1_024, 2_048, 3_072, 7_168, 11_264, 15_360, 19_456];
    assert_eq!(asked, cuts);
}

/// one bad item refuses the whole answer, also what stands before it
#[test]
fn a_bad_answer_has_no_effect() {
    let size = ANSWER_SLOTS as Slot;
    let batch = FETCH_BATCH as Slot;
    let entry = |s| (s, an_entry(s));
    for (entries, noops, good) in [
        (vec![entry(0)], vec![(1, size)], true),
        (vec![entry(0)], vec![(1, size + 1)], false),
        (vec![], vec![(0, Slot::MAX), (0, Slot::MAX)], false),
        (vec![entry(0)], vec![(1, 2), (7, 7)], false),
        (vec![entry(0)], vec![(9, 3)], false),
        (vec![entry(0)], vec![(4, 6), (1, 2)], false),
        (vec![entry(0)], vec![(1, 4), (3, 6)], false),
        (vec![entry(0), entry(2)], vec![(1, 4)], false),
        (vec![entry(0), entry(0)], vec![], false),
        (vec![entry(1), entry(0)], vec![], false),
        ((0..=batch).map(entry).collect(), vec![], false),
        ((0..batch).map(entry).collect(), vec![(batch, size)], true),
        (
            (0..batch).map(entry).collect(),
            vec![(batch, size + 1)],
            false,
        ),
    ] {
        let mut core = member(70, 0, &[], |_| {});
        let what = format!("{} entries and {noops:?}", entries.len());
        core.on_message(1, 200, Msg::Entries { entries, noops });
        assert_eq!(!written(&core.drain()).is_empty(), good, "{what}");
        assert_eq!(core.cursor(), if good { size } else { 0 }, "{what}");
    }
}

/// a decided range that is longer than an answer: the reply to an accept has its first part
#[test]
fn the_reply_to_an_accept_is_an_answer() {
    let values = (0..3_000).map(|s| (s, Value::Noop)).collect();
    let mut core = member(70, 0, &[WalRecord::Decided { values }], |_| {});
    let accept = Msg::Accept {
        ballot: B1,
        owner: 200,
        from: 0,
        to: 3_000,
        values: vec![(1, an_entry(1))],
        ring: 0,
    };
    core.on_message(1, 900, accept);
    let answers = to_900(&mut core);
    let [Msg::Entries { entries, noops }] = &answers[..] else {
        panic!("{answers:?}");
    };
    let values = answered(entries.clone(), noops).expect("a good answer");
    assert_eq!(values.len(), FETCH_BATCH);
}

/// the queue counts no less than the bytes of the longest numbers
#[test]
fn a_run_weighs_its_longest_numbers() {
    let ballot = Ballot {
        round: u32::MAX,
        node: NodeId::MAX,
    };
    let size = |msg: &Msg| {
        (
            postcard::to_allocvec(msg).unwrap().len(),
            value_bytes_of(msg),
        )
    };
    let runs = |count| Msg::Entries {
        entries: vec![],
        noops: vec![(Slot::MAX, Slot::MAX); count],
    };
    let promised = |count| Msg::Promise {
        ballot,
        owner: 0,
        from: 0,
        to: 0,
        accepted: vec![],
        decided: vec![],
        noops: vec![(Slot::MAX, Slot::MAX, Some(ballot)); count],
    };
    for of in [&runs as &dyn Fn(usize) -> Msg, &promised] {
        let ((one, light), (ten, heavy)) = (size(&of(1)), size(&of(10)));
        assert_eq!(ten - one, heavy - light);
    }
}

/// slots 1 to 22 of node 200: a decided entry and noops, accepted ones at two ballots, and one that is not known
#[test]
fn a_promise_has_a_run_for_each_ballot_and_none_over_an_open_slot() {
    let decided = [(1, an_entry(1)), (4, Value::Noop), (7, Value::Noop)];
    let log = [
        WalRecord::Decided {
            values: decided.to_vec(),
        },
        accepted(200, (10, 17), vec![(16, an_entry(2))]),
        accepted(200, (22, 23), vec![]),
    ];
    let mut core = member(70, 0, &log, |_| {});
    let ballot = Ballot {
        round: 2,
        node: 900,
    };
    let prepare = Msg::Prepare {
        ballot,
        owner: 200,
        from: 0,
        to: 24,
        ring: 0,
    };
    core.on_message(1, 900, prepare);
    let promise = Msg::Promise {
        ballot,
        owner: 200,
        from: 0,
        to: 24,
        accepted: vec![(16, B1, an_entry(2))],
        decided: vec![(1, an_entry(1))],
        noops: vec![(4, 8, None), (10, 14, Some(B1)), (22, 23, Some(B1))],
    };
    assert_eq!(to_900(&mut core), [promise]);
}

/// node 70 has an entry in slot 2 of node 900, and asks for the slots below `window`
fn asking(window: u64) -> (Core, Ballot, Slot, Slot) {
    let vote = WalRecord::Accept {
        ballot: Ballot::implicit(900),
        owner: 900,
        from: 2,
        to: 3,
        values: vec![(2, an_entry(1))],
    };
    let mut core = member(70, 0, &[vote], |cfg| {
        cfg.revoke_window = Some(window);
    });
    hear(&mut core, 700, 200, without(900, beat(0, Some(0))));
    core.tick(1_300);
    hear(&mut core, 1_300, 200, without(900, beat(0, Some(0))));
    core.tick(1_350);
    let asked = asked(&core.drain());
    let (ballot, _, from, to) = *asked.iter().find(|r| r.1 == 900).expect("a range");
    (core, ballot, from, to)
}

/// it is no vote for the range, and says nothing of any slot
#[test]
fn a_bad_promise_is_no_vote() {
    let high = Ballot { round: 90, ..B1 };
    let run = |from, to| (from, to, Some(high));
    let (_, _, from, to) = asking(9);
    for (what, end, noops, values) in [
        ("good", to, vec![run(2, 3), run(5, 6)], &[8][..]),
        (
            "a short answer to a longer question",
            6,
            vec![run(2, 6)],
            &[],
        ),
        ("a longer answer", to + 3, vec![run(2, 6)], &[]),
        ("a run twice", to, vec![run(2, 6), run(2, 6)], &[]),
        ("runs out of order", to, vec![run(5, 6), run(2, 3)], &[]),
        ("a run over an entry", to, vec![run(2, 9)], &[5]),
        ("an entry twice", to, vec![run(8, 9)], &[2, 2]),
        ("entries out of order", to, vec![run(8, 9)], &[5, 2]),
        ("an entry of another owner", to, vec![run(8, 9)], &[3]),
        ("a run without a slot", to, vec![run(2, 2)], &[]),
        (
            "a run that begins at a slot of another owner",
            to,
            vec![run(1, 6)],
            &[],
        ),
        ("a run that ends at one", to, vec![run(2, 5)], &[]),
        ("a run past the range", to, vec![run(2, Slot::MAX)], &[]),
    ] {
        let (mut core, ballot, ..) = asking(9);
        let decided = values.iter().map(|s| (*s, an_entry(*s)));
        let promise = Msg::Promise {
            ballot,
            owner: 900,
            from,
            to: end,
            accepted: vec![],
            decided: decided.collect(),
            noops,
        };
        core.on_message(1_350, 200, promise);
        let good = what == "good";
        assert_eq!(!written(&core.drain()).is_empty(), good, "{what}");
        let phase = core.revocations[&(900, from)].phase;
        assert_eq!(phase == Phase::Accept, good, "{what}");
        assert_eq!(core.max_round >= 90, good, "{what}");
    }
}

/// node 70 asks for the slots of node 900. a run that the peer accepted at a higher ballot stands against an own
/// entry, and what the peer knows as decided is decided here
#[test]
fn the_runs_of_a_promise_count_slot_by_slot() {
    for (noops, value) in [
        (vec![(2, 9, Some(B1))], None),
        (vec![(5, 9, Some(B1))], Some(())),
        (vec![(2, 9, None)], None),
    ] {
        let (mut core, ballot, from, to) = asking(9);
        let decided = noops[0].2.is_none() && noops[0].0 == 2;
        let promise = Msg::Promise {
            ballot,
            owner: 900,
            from,
            to,
            accepted: vec![],
            decided: vec![],
            noops,
        };
        core.on_message(1_350, 200, promise);
        let listed = core.revocations.get(&(900, from)).map(|r| r.values.clone());
        let entry = value.map(|()| (2, an_entry(1)));
        assert_eq!(listed, Some(entry.into_iter().collect()));
        assert_eq!(core.settled(2), decided);
        assert!(!core.settled(11));
    }
}

/// node 200 votes, and then it learns an entry behind the slots of one answer. that answer is lost. the nack alone
/// brings the next ballot, and its promise the entry
#[test]
fn a_conflict_behind_the_cut_of_an_answer_comes_with_the_next_ballot() {
    let far = 2 + 3 * FETCH_BATCH as Slot;
    let (mut starter, ballot, from, to) = asking(far + 1);
    let mut voter = member(200, 0, &[], |_| {});
    let to_peer = |core: &mut Core| -> Vec<Msg> {
        let sent = core.drain().into_iter().filter_map(|out| match out {
            Output::Send {
                to: 70 | 200, msg, ..
            } => Some(msg),
            _ => None,
        });
        sent.collect()
    };
    let ask = |ballot| Msg::Prepare {
        ballot,
        owner: 900,
        from,
        to,
        ring: 0,
    };
    let promise = |voter: &mut Core, starter: &mut Core, now, ballot| {
        voter.on_message(now, 70, ask(ballot));
        for msg in to_peer(voter) {
            starter.on_message(now, 200, msg);
        }
        let sent = to_peer(starter);
        let accept = sent
            .into_iter()
            .find(|msg| matches!(msg, Msg::Accept { .. }));
        accept.expect("a majority has promised")
    };
    let accept = promise(&mut voter, &mut starter, 1_350, ballot);
    let entries = vec![(2, an_entry(1)), (far, an_entry(7))];
    let decide = Msg::Decide {
        owner: 900,
        from,
        to: far + 1,
        values: entries.clone(),
    };
    voter.on_message(1_350, 900, decide);
    to_peer(&mut voter);
    voter.on_message(1_350, 70, accept);
    let answers = to_peer(&mut voter);
    let [
        Msg::Entries {
            entries: known,
            noops,
        },
        nack,
    ] = &answers[..]
    else {
        panic!("not an answer and a nack: {answers:?}");
    };
    let known = answered(known.clone(), noops).expect("a good answer");
    assert_eq!(
        (known.len(), known.last().unwrap().0),
        (FETCH_BATCH, far - 3)
    );
    starter.on_message(1_350, 200, nack.clone());
    let next = (1_400..5_000).step_by(50).find_map(|now| {
        hear(&mut starter, now, 200, without(900, beat(0, Some(0))));
        starter.tick(now);
        let asked = asked(&starter.drain());
        Some((now, asked.iter().find(|r| r.1 == 900 && r.0 > ballot)?.0))
    });
    let (now, next) = next.expect("a higher ballot");
    let Msg::Accept { values, .. } = promise(&mut voter, &mut starter, now, next) else {
        unreachable!();
    };
    assert_eq!(values, entries);
}
