//! the bytes of the peer hello, and what a reader does with a longer, shorter or damaged one

use bytes::Bytes;
use valkeyraft_core::config::First;
use valkeyraft_core::peers::{Refusal, Why};
use valkeyraft_proto::NO_NODE;
use valkeyraft_server::hello::{Facts, Head, Hello, LINK, Link, Progress, Reap, decode, encode};

type Field = (u16, Bytes);

fn head() -> Head {
    Head {
        from: 1,
        to: 2,
        cluster_name: "c".into(),
        channel: LINK.into(),
        epoch: Some(3),
        digest: Some(4),
        role: "member".into(),
        uid: 5,
        joined: true,
        born: true,
        first: Some(First {
            epoch: 6,
            start: 7,
            digest: 8,
            origin: None,
        }),
        progress: Default::default(),
        link: Some(Link {
            run: 7,
            dial: 8,
            votes: 9,
        }),
        lineage: Some([10; 16]),
        profile: "p".into(),
        min_level: 11,
        max_level: 12,
        active_level: 13,
        wal_level: 14,
        initial_users: Some([15; 32]),
        reap: Reap {
            interval_ms: 16,
            batch: 17,
        },
        build: "b".into(),
    }
}

fn welcome() -> Hello {
    Hello::Welcome {
        head: head(),
        state: "candidate".into(),
    }
}

/// a hello to a seed, on a channel without votes, of a node that has nothing yet
fn check() -> Hello {
    Hello::Hello(Head {
        to: NO_NODE,
        channel: "check".into(),
        epoch: None,
        digest: None,
        joined: false,
        born: false,
        first: None,
        link: None,
        lineage: None,
        initial_users: None,
        ..head()
    })
}

fn refused() -> Hello {
    Hello::Refused {
        reason: "cluster".into(),
        detail: "x".into(),
        facts: Default::default(),
    }
}

/// a frame around these parts, each the postcard of one field of the message
fn frame(kind: u8, parts: &[Vec<u8>]) -> Vec<u8> {
    let body = [vec![kind], parts.concat()].concat();
    let length = (body.len() as u16).to_be_bytes();
    [&b"VRP8"[..], &length, &body].concat()
}

/// a hello (kind 0) or welcome (kind 1) with this channel and these fields
fn with_fields(kind: u8, channel: &str, fields: &[Field]) -> Vec<u8> {
    let head = postcard::to_allocvec(&(1u16, 2u16, "c", channel)).unwrap();
    frame(kind, &[head, postcard::to_allocvec(fields).unwrap()])
}

/// the fields of the encoded `welcome`, which has each number once
fn fields() -> Vec<Field> {
    let frame = encode(&welcome()).unwrap();
    type Parts = (u8, u16, u16, String, String, Vec<Field>);
    postcard::from_bytes::<Parts>(&frame[6..]).unwrap().5
}

fn error(frame: &[u8]) -> String {
    decode(frame).unwrap_err().to_string()
}

#[test]
fn each_type_keeps_its_bytes() {
    for (hello, bytes) in [
        (
            Hello::Hello(head()),
            "5652503800830001020163046c696e6b1301020103020201040407066d656d6265720501050601010701010801070901080a01090b11010a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0c0201700d010b0e010c0f010d10010e1121010f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f120210111302016214050106070800",
        ),
        (
            welcome(),
            "56525038008f0101020163046c696e6b140102010302020104030a0963616e6469646174650407066d656d6265720501050601010701010801070901080a01090b11010a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0c0201700d010b0e010c0f010d10010e1121010f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f120210111302016214050106070800",
        ),
        (
            check(),
            "5652503800470001ffff03016305636865636b100101000201000407066d656d6265720501050601000701000b01000c0201700d010b0e010c0f010d10010e1101001202101113020162140100",
        ),
        (Hello::Confirm, "5652503800020200"),
        (refused(), "56525038000c0307636c7573746572017800"),
        (
            Hello::Refused {
                reason: "rolled_back".into(),
                detail: String::new(),
                facts: Facts::RolledBack(Some(Why::Votes { had: 9, seen: 10 })),
            },
            "565250380014030b726f6c6c65645f6261636b0001180300090a",
        ),
        (
            Hello::Refused {
                reason: "lost_log".into(),
                detail: String::new(),
                facts: Facts::LostLog {
                    named: Some(6),
                    lineage: Some([10; 16]),
                },
            },
            "56525038002203086c6f73745f6c6f6700021701060b11010a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a",
        ),
    ] {
        let frame = encode(&hello).unwrap();
        let hex: String = frame.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex, bytes,
            "{hello:?}: these are the bytes of this release, which a node of another build reads. if \
             the change is meant: before 1.0.0 change the held bytes in the same commit, from 1.0.0 \
             on the message changes by new fields only, not in the bytes of those that it has \
             (docs/decisions.md section 11)"
        );
        assert_eq!(decode(&frame).unwrap(), hello);
    }
}

#[test]
fn no_bytes_make_a_reader_panic() {
    for hello in [
        Hello::Hello(head()),
        welcome(),
        check(),
        Hello::Confirm,
        refused(),
    ] {
        let frame = encode(&hello).unwrap();
        for at in 0..frame.len() {
            assert_eq!(error(&frame[..at]), "truncated peer hello");
            let mut changed = frame.clone();
            for byte in 0..=u8::MAX {
                changed[at] = byte;
                let _ = decode(&changed);
            }
        }
        for at in 6..frame.len() {
            // the frame ends here and says so
            let mut cut = frame[..at].to_vec();
            cut[4..6].copy_from_slice(&((at - 6) as u16).to_be_bytes());
            decode(&cut).unwrap_err();
            // a length that no memory holds: an allocation of it would end the process
            let mut body = frame[6..].to_vec();
            body.splice(at - 6..=at - 6, [&[0xff; 8][..], &[0x0f]].concat());
            let length = (body.len() as u16).to_be_bytes();
            let _ = decode(&[&frame[..4], &length, &body].concat());
        }
    }
}

#[test]
fn a_length_that_is_not_the_one_of_the_frame_is_refused() {
    let mut frame = encode(&welcome()).unwrap();
    frame.push(0);
    assert_eq!(error(&frame), "trailing bytes in peer hello");
    let length = (frame.len() - 6) as u16;
    // inside the length too
    frame[4..6].copy_from_slice(&length.to_be_bytes());
    assert_eq!(error(&frame), "trailing bytes in peer hello");
    frame[4..6].copy_from_slice(&(length + 1).to_be_bytes());
    assert_eq!(error(&frame), "truncated peer hello");
    frame[4..6].copy_from_slice(&u16::MAX.to_be_bytes());
    assert_eq!(error(&frame), "truncated peer hello");
}

/// each claims 2^60 of something and holds nothing of it
#[test]
fn a_length_inside_the_frame_is_checked_too() {
    let claim = [&[0x80; 8][..], &[0x10]].concat();
    let from_to = vec![1, 2];
    let (name, channel) = (b"\x01c".to_vec(), b"\x04link".to_vec());
    for (kind, parts) in [
        (0, vec![from_to.clone(), claim.clone()]),
        (0, vec![from_to.clone(), name.clone(), claim.clone()]),
        (
            1,
            vec![
                from_to.clone(),
                name.clone(),
                channel.clone(),
                claim.clone(),
            ],
        ),
        // one field, the first, with a value of that length
        (0, vec![from_to, name, channel, vec![1, 1], claim.clone()]),
        (2, vec![claim.clone()]),
        (3, vec![claim]),
    ] {
        let error = error(&frame(kind, &parts));
        assert!(error.starts_with("undecodable peer hello"), "{error}");
    }
}

#[test]
fn another_magic_is_refused_by_name() {
    let mut frame = encode(&welcome()).unwrap();
    for old in ["VRP5", "VRP7"] {
        frame[..4].copy_from_slice(old.as_bytes());
        let named = format!("peer protocol \"{old}\", this build speaks \"VRP8\"");
        assert_eq!(error(&frame), named);
    }
}

#[test]
fn an_unknown_field_is_skipped() {
    let mut more = fields();
    assert_eq!(more.len(), 20);
    for number in [0, 25, u16::MAX, 25] {
        more.insert(3, (number, Bytes::from_static(b"\xff")));
    }
    let decoded = decode(&with_fields(1, LINK, &more)).unwrap();
    assert_eq!(decoded, welcome());

    // a later build can put fields into the messages that have none now
    let unknown = postcard::to_allocvec(&vec![(1u16, "x")]).unwrap();
    assert_eq!(
        decode(&frame(2, std::slice::from_ref(&unknown))).unwrap(),
        Hello::Confirm
    );
    let words = postcard::to_allocvec(&("cluster", "x")).unwrap();
    assert_eq!(decode(&frame(3, &[words, unknown])).unwrap(), refused());
}

#[test]
fn a_missing_field_is_an_error_where_it_is_due() {
    let names = [
        "epoch",
        "digest",
        "state",
        "role",
        "uid",
        "joined",
        "born",
        "run",
        "dial",
        "votes",
        "lineage",
        "profile",
        "min_level",
        "max_level",
        "active_level",
        "wal_level",
        "initial_users",
        "reap",
        "build",
        "first",
    ];
    let all = fields();
    for (at, name) in names.into_iter().enumerate() {
        let mut fewer = all.clone();
        assert_eq!(usize::from(fewer.remove(at).0), at + 1);
        let missing = format!("peer hello without {name}");
        let of_link = ["run", "dial", "votes"].contains(&name);
        for (kind, channel, due) in [
            (1, LINK, true),
            (0, LINK, name != "state"),
            (1, "check", !of_link),
            (0, "transfer", name != "state" && !of_link),
        ] {
            let decoded = decode(&with_fields(kind, channel, &fewer));
            let error = decoded.err().map(|e| e.to_string());
            assert_eq!(error, due.then(|| missing.clone()), "{kind} {channel}");
        }
    }
}

#[test]
fn votes_count_on_the_channel_of_the_link_only() {
    let Hello::Hello(head) = decode(&with_fields(0, "check", &fields())).unwrap() else {
        panic!("a hello");
    };
    assert_eq!(head.link, None);
    for (channel, link) in [("check", head_link()), (LINK, None)] {
        let channel = channel.into();
        let head = Head {
            channel,
            link,
            ..head.clone()
        };
        encode(&Hello::Hello(head)).unwrap_err();
    }
}

fn head_link() -> Option<Link> {
    head().link
}

#[test]
fn a_repeated_or_damaged_field_is_refused() {
    let mut twice = fields();
    twice.push(twice[4].clone());
    let repeated = error(&with_fields(1, LINK, &twice));
    assert_eq!(repeated, "peer hello repeats uid");
    // also where a reader ignores the value
    for (at, name) in [(7, "run"), (8, "dial"), (9, "votes")] {
        let mut twice = fields();
        twice.push(twice[at].clone());
        for channel in [LINK, "check", "transfer"] {
            let repeated = error(&with_fields(0, channel, &twice));
            assert_eq!(repeated, format!("peer hello repeats {name}"), "{channel}");
        }
    }

    for value in [&b""[..], b"\x05\x00"] {
        let mut bad = fields();
        bad[4].1 = Bytes::from_static(value);
        let error = error(&with_fields(1, LINK, &bad));
        assert_eq!(error, "peer hello with a bad uid");
    }
}

#[test]
fn optional_progress_is_strict_on_heads_and_best_effort_on_refusals() {
    let mut extended = head();
    extended.progress = Progress {
        fence: Some(None),
        applied: Some(0),
    };
    for message in [
        Hello::Hello(extended.clone()),
        Hello::Welcome {
            head: extended,
            state: "member".into(),
        },
    ] {
        assert_eq!(decode(&encode(&message).unwrap()).unwrap(), message);
    }
    let bad = Bytes::from_static(&[0x80]);
    for number in 20..=22 {
        let mut list = fields();
        list.retain(|(n, _)| *n != number);
        list.push((number, bad.clone()));
        for kind in [0, 1] {
            assert!(error(&with_fields(kind, LINK, &list)).contains("bad"));
        }
    }
    let refusal = |fields: Vec<Field>| {
        frame(
            3,
            &[postcard::to_allocvec(&("lost_log", "x", fields)).unwrap()],
        )
    };
    let named = (23, Bytes::from_static(&[4]));
    let damaged = refusal(vec![named.clone(), (11, bad)]);
    let Hello::Refused { reason, facts, .. } = decode(&damaged).unwrap() else {
        panic!("missing refusal")
    };
    assert_eq!(reason, "lost_log");
    let kept = Facts::LostLog {
        named: Some(4),
        lineage: None,
    };
    assert_eq!(facts, kept);
    assert_eq!(
        error(&refusal(vec![named.clone(), named])),
        "peer hello repeats named"
    );
}

/// b9: a log ends on a word about it only, so each fact has to fit what this very hello said
#[test]
fn a_refusal_ends_a_log_when_it_fits_the_hello_that_it_answers() {
    let sent = head();
    let checked = Head {
        channel: "check".into(),
        link: None,
        ..head()
    };
    let not_born = Head {
        born: false,
        ..head()
    };
    let not_joined = Head {
        joined: false,
        ..not_born.clone()
    };
    let votes = |had, seen| Refusal::RolledBack(Why::Votes { had, seen });
    let said_less = Refusal::RolledBack(Why::SaidLess);
    let no_joined = Refusal::RolledBack(Why::NoJoined);
    let lost = |named, born| Refusal::LostLog { named, born };
    let lineage = Some([10; 16]);
    for (sent, refusal, counts) in [
        (&sent, votes(9, 10), true),
        (&sent, votes(8, 10), false),
        (&sent, votes(9, 9), false),
        (&sent, votes(9, 8), false),
        (&checked, votes(9, 10), false),
        (&sent, said_less, false),
        (&not_born, said_less, true),
        (&not_joined, said_less, true),
        (&checked, said_less, false),
        (&not_born, no_joined, false),
        (&not_joined, no_joined, true),
        (&sent, lost(6, lineage), true),
        // it is told too, and the core ends nothing on the word of a node that is not born
        (&sent, lost(6, None), true),
        (&sent, lost(5, lineage), false),
        (&checked, lost(6, lineage), false),
        (&sent, Refusal::Lineage, false),
        (&sent, Refusal::FirstState, false),
    ] {
        let read = decode(&encode(&Hello::refused(&refusal)).unwrap()).unwrap();
        let Hello::Refused { reason, facts, .. } = read else {
            panic!("a refusal")
        };
        assert_eq!(reason, refusal.word());
        let judged = sent.judged(&reason, &facts);
        assert_eq!(judged, counts.then_some(refusal), "{refusal:?}");
    }
    for (reason, facts) in [
        ("rolled_back", Facts::RolledBack(None)),
        ("rolled_back", Facts::None),
        ("lost_log", Facts::None),
        (
            "other",
            Facts::RolledBack(Some(Why::Votes { had: 9, seen: 10 })),
        ),
    ] {
        assert_eq!(sent.judged(reason, &facts), None, "{reason} {facts:?}");
    }
}

#[test]
fn a_hello_has_a_limit() {
    let with_build = |n| {
        let build = "b".repeat(n);
        Hello::Hello(Head { build, ..head() })
    };
    assert!(encode(&with_build(64)).is_ok());
    encode(&with_build(65)).unwrap_err();
    let mut long = fields();
    long[18].1 = postcard::to_allocvec(&"b".repeat(65)).unwrap().into();
    let named = "peer hello with a build that is too long";
    assert_eq!(error(&with_fields(0, LINK, &long)), named);

    let detail = "x".repeat(usize::from(u16::MAX));
    let reason = String::new();
    let long = encode(&Hello::Refused {
        reason,
        detail,
        facts: Default::default(),
    })
    .unwrap_err();
    assert_eq!(long.to_string(), "peer hello too long");
}
