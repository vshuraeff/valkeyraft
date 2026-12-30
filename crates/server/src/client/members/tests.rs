use super::*;

fn done(unheard: &[NodeId]) -> ChangeEnd {
    ChangeEnd::Done {
        epoch: 5,
        start: 16_400,
        unheard: unheard.to_vec(),
        arbiter: None,
        uncovered: None,
    }
}

fn answer(end: ChangeEnd) -> (&'static str, String) {
    let (word, reply) = told("REMOVE", 3, end);
    (word, String::from_utf8(reply.to_vec()).unwrap())
}

/// +OK is for a change that is in effect here, and a refusal for one that never will be. everything else says so
#[test]
fn an_end_is_told_as_what_it_is() {
    let majority = NoMajority {
        alive: 1,
        voters: 2,
        needed: 2,
    };
    use ConfigRefusal::{Behind, Leave, Limit, NotConnected, NotLearner, Rejected};
    let refused = [
        (ChangeEnd::Wrong("id", "why".into()), "why"),
        (ChangeEnd::Refused(NotLearner), "3 is not a learner"),
        (ChangeEnd::Refused(NotConnected), "3 is not connected"),
        (ChangeEnd::Refused(Behind(8192)), "3 is 8192 slots behind"),
        (ChangeEnd::Refused(Limit), "limit: voters"),
        (
            ChangeEnd::Refused(ConfigRefusal::HeardBy { target: 3, by: 2 }),
            "3 is not connected here, but 2 hears it: repair the link, or order the removal on 3 itself. If 3 has just stopped, repeat the command",
        ),
        (
            ChangeEnd::Refused(ConfigRefusal::DeadMaster(1)),
            "beside an arbiter each other master must be alive, and 1 is not: remove it first with RING REMOVE 1, or repeat the command when it is back",
        ),
        (
            ChangeEnd::Unaware(majority, 2),
            "no majority: 1 of 2 voters would be alive, 2 are needed, arbiter 2 does not know the present ring",
        ),
        (
            ChangeEnd::OtherFirst(majority, 4),
            "no majority: 1 of 2 voters would be alive, 2 are needed. 4 is not alive here: if its log is lost for good, RING REMOVE 4 can pass now",
        ),
        (
            ChangeEnd::Refused(ConfigRefusal::NoMajority(majority)),
            "no majority: 1 of 2 voters would be alive, 2 are needed",
        ),
        (
            ChangeEnd::Refused(Leave(LeaveRefusal::NoQuorum)),
            "3 cannot leave: it has no quorum",
        ),
        (
            ChangeEnd::CannotLeave(LeaveRefusal::Leaving),
            "3 cannot leave: it leaves already by another order",
        ),
        (
            ChangeEnd::Void(Void::Superseded),
            "superseded by another change",
        ),
        (
            ChangeEnd::Void(Void::Revoked),
            "not decided, repeat the command",
        ),
    ];
    for (end, why) in refused {
        let (word, text) = answer(end);
        assert_eq!(text, format!("-ERR RING REMOVE: {why}\r\n"));
        assert!(crate::metrics::CHANGE_REFUSED.contains(&word), "{word}");
    }
    for (end, reply) in [
        (ChangeEnd::Closed(Bytes::from_static(LOADING)), LOADING),
        (ChangeEnd::Refused(Rejected(RejectReason::Fenced)), FENCED),
        (
            ChangeEnd::Refused(Rejected(RejectReason::Settling)),
            LOADING,
        ),
    ] {
        assert_eq!(told("ADD", 3, end), ("closed", Bytes::from_static(reply)));
    }

    for (end, with) in [
        (ChangeEnd::Unknown, "-CLUSTERDOWN "),
        (ChangeEnd::NoAnswer, "-ERR RING REMOVE: no result in 10 s"),
    ] {
        let (word, text) = answer(end);
        assert!(
            text.starts_with(with) && text.contains(" can still "),
            "{text}"
        );
        assert!(
            text.contains("RING MEMBERS") && !text.contains("cannot"),
            "{text}"
        );
        assert!(!crate::metrics::CHANGE_REFUSED.contains(&word));
    }

    // in effect, so neither a refusal nor an unknown end
    let logs = |durable| {
        Uncovered::Logs(PromoteRefusal::StartsAbove {
            arbiter: 2,
            base: 70,
            member: 1,
            durable,
        })
    };
    let unknown = "it is not known how far the disk of";
    #[rustfmt::skip]
    let rows: [(Uncovered, &str); 11] = [
        (Uncovered::NotStarted, "this node has not reached that slot"),
        (Uncovered::Leaves, "another change takes 3 away"),
        (Uncovered::NotHeard, "3 is not heard"),
        (Uncovered::NotJoined, "3 has not joined"),
        (Uncovered::Below(Some(60)), "the disk of arbiter 3 holds the log only below slot 60"),
        (Uncovered::Below(None), &format!("{unknown} arbiter 3 holds the log")),
        (Uncovered::Logs(PromoteRefusal::NotHeard(2)), "arbiter 2 is not heard"),
        (Uncovered::Logs(PromoteRefusal::NoBase(2)), "arbiter 2 is not heard"),
        (logs(Some(60)), "the log of arbiter 2 begins at slot 70, and the disk of 1 holds the log only below slot 60"),
        (logs(None), &format!("the log of arbiter 2 begins at slot 70, and {unknown} 1 holds the log")),
        (Uncovered::OnlyLog(0), "node 0 is the only one that is known to have the log below the start of the ring"),
    ];
    for (missing, why) in rows {
        let (word, reply) = told("PROMOTE", 3, ChangeEnd::NotCovered(16_400, missing));
        let text = format!(
            "-NOTCOVERED RING PROMOTE: in effect from slot 16400, but {why}. Stop no node until that is no longer so\r\n"
        );
        assert_eq!(str::from_utf8(&reply).unwrap(), text);
        assert_eq!(word, "not_covered");
        assert!(!crate::metrics::CHANGE_REFUSED.contains(&word));
    }

    let (word, text) = answer(done(&[]));
    assert_eq!(
        (word, text.as_str()),
        ("done", "+OK epoch 5 start 16400\r\n")
    );
    let (_, text) = answer(done(&[2, 4]));
    assert!(text.starts_with(
        "+OK epoch 5 start 16400, warning: voter 2 is not heard. RING REMOVE 2 first"
    ));
    assert!(
        text.contains("voter 4 is not heard") && text.ends_with(".\r\n"),
        "{text}"
    );
    for (heard, lags) in [(true, "has not reached epoch 5"), (false, "is not heard")] {
        let mut end = done(&[]);
        if let ChangeEnd::Done { arbiter, .. } = &mut end {
            *arbiter = Some((2, heard));
        }
        let next = "Do not take the next step before RING MEMBERS shows epoch=5 for it.";
        let text = format!("+OK epoch 5 start 16400, warning: arbiter 2 {lags}. {next}\r\n");
        assert_eq!(answer(end), ("done", text));
    }
    let mut end = done(&[]);
    if let ChangeEnd::Done { uncovered, .. } = &mut end {
        *uncovered = Some((0, logs(Some(60))));
    }
    let why = "the log of arbiter 2 begins at slot 70, and the disk of 1 holds the log only below slot 60";
    let text = format!(
        "+OK epoch 5 start 16400, warning: the loss of a node is not covered: {why}. Stop no node until that is no longer so.\r\n"
    );
    assert_eq!(answer(end), ("done", text));
}

#[test]
fn a_change_has_one_form() {
    let read = |line: &str| {
        let argv: Vec<_> = line
            .split(' ')
            .map(|word| Bytes::from(word.to_owned()))
            .collect();
        assert!(is_change(&argv[1]), "{line}");
        change(&argv)
    };
    let add = |kind| Op::Add {
        id: 3,
        addr: "a:1".into(),
        kind,
    };
    let addr = "a:1".to_owned();
    for (line, op) in [
        ("RING ADD 3 a:1", add(Kind::Data)),
        ("ring add 3 a:1 Arbiter", add(Kind::Arbiter)),
        ("RING PROMOTE 3", Op::Promote { id: 3, uid: 0 }),
        ("RING remove 3", Op::Remove { id: 3 }),
        ("RING ADDR 3 a:1", Op::SetAddr { id: 3, addr }),
    ] {
        assert_eq!(read(line), Some((3, op)), "{line}");
    }
    for line in [
        "RING ADD 3",
        "RING ADD 3 a:1 voter",
        "RING PROMOTE 3 4",
        "RING REMOVE -1",
        "RING REMOVE 65536",
        "RING ADDR 3 a:1 b:1",
    ] {
        assert_eq!(read(line), None, "{line}");
    }
    assert!(!is_change(b"members") && !is_change(b"added"));
}

#[test]
fn the_log_gets_an_address_and_nothing_else() {
    let parsed = |line: &str| {
        let argv: Vec<Bytes> = line.split(' ').map(|arg| arg.to_owned().into()).collect();
        change(&argv).expect("a change").1
    };
    assert_eq!(logged(&parsed("RING ADD 3 node-3:7100")), "node-3:7100");
    assert_eq!(logged(&parsed("RING ADDR 1 [::1]:7100")), "[::1]:7100");
    for wrong in [
        "RING ADD 3 hunter2",
        "RING ADDR 1 pass:word",
        "RING REMOVE 1",
    ] {
        assert_eq!(logged(&parsed(wrong)), "");
    }
}
