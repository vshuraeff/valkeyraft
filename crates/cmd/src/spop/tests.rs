use std::collections::{BTreeMap, BTreeSet};

use sha2::{Digest, Sha256};
use valkeyraft_proto::APPLY_RECEIPTS_KEY;

use super::*;
use crate::redact;

fn argv(words: &str) -> Vec<Bytes> {
    words
        .split(' ')
        .map(|w| Bytes::copy_from_slice(w.as_bytes()))
        .collect()
}

/// what the commands ask for: key, members needed, spares, and the place of each SPOP
fn asked(commands: &[&str]) -> Vec<(String, usize, usize, Vec<usize>)> {
    let commands: Vec<_> = commands.iter().map(|c| argv(c)).collect();
    let shown = |ask: &Ask| {
        let key = String::from_utf8(ask.key.to_vec()).unwrap();
        let places = ask.pops.iter().map(|(command, _)| *command).collect();
        (key, ask.needed, ask.spares, places)
    };
    asks(&commands).iter().map(shown).collect()
}

/// `n` different members of `len` bytes
fn members(n: usize, len: usize) -> Vec<Bytes> {
    let member = |i: usize| {
        let number = i.to_string();
        (number.clone() + &"m".repeat(len - number.len())).into()
    };
    (0..n).map(member).collect()
}

/// the lists of an entry with `room` bytes, by the place of their commands, and what they take. every key
/// is a set of `members`, which the backend draws in this order
fn lists(commands: &[&str], members: &[Bytes], room: usize) -> (BTreeMap<usize, List>, usize) {
    let commands: Vec<_> = commands.iter().map(|c| argv(c)).collect();
    let mut candidates = Candidates::default();
    for ask in asks(&commands) {
        let answered = members.len().min(ask.needed + ask.spares);
        candidates.add(&ask, answered, members[..answered].to_vec());
    }
    let (lists, taken) = candidates.fit(room);
    let lists = lists.into_iter().map(|list| (list.command, list));
    (lists.collect(), taken)
}

/// how many candidates a command gets that is alone in its entry
fn kept(command: &str, n: usize, len: usize) -> usize {
    let (lists, _) = lists(&[command], &members(n, len), usize::MAX);
    lists.get(&0).map_or(0, |list| list.members.len())
}

/// a WAL holds the texts, and an applier knows a helper by its bytes: another text is another helper,
/// with a constant of its own beside these
#[test]
fn the_texts_of_the_helpers_never_change() {
    let digests = [LUA, LUA_1].map(|text| format!("{:x}", Sha256::digest(text)));
    assert_eq!(
        digests,
        [
            "869f6ef9632b385814383ef15c7f618b2d47f99209c7bb464916bec92297442b",
            "4da3be8df9f74101527d595400215dd85e72c98b7b7a7fc284f7babf4b744cf4",
        ]
    );
    assert!(LUA.starts_with(MARK));
}

/// a command that gets nothing out of candidates, or ends in an error, asks for none
#[test]
fn what_a_spop_asks_for() {
    for (command, want) in [
        ("spop s", Some((1, 3))),
        ("SPOP s 1", Some((1, 3))),
        ("spop s 2", Some((2, 3))),
        ("spop s 80", Some((80, 13))),
        ("spop s 10000", Some((10_000, 1253))),
        ("spop s 10001", None),
        ("spop s 9223372036854775807", None),
        ("spop s 0", None),
        ("spop s -1", None),
        ("spop s x", None),
        ("spop s 1 2", None),
        ("spop", None),
        ("srem s spop", None),
    ] {
        let want: Vec<_> = want
            .into_iter()
            .map(|(needed, spares)| ("s".to_string(), needed, spares, vec![0]))
            .collect();
        assert_eq!(asked(&[command]), want, "{command}");
    }
}

/// the pops of one set ask for their members together, and all sets of an entry have one bound, which
/// counts no spares
#[test]
fn a_transaction_asks_once_for_each_set_within_one_bound() {
    assert_eq!(
        asked(&["sadd s a", "spop s", "get k", "spop t 2", "SPOP s 16"]),
        [
            ("s".to_string(), 17, 8, vec![1, 4]),
            ("t".to_string(), 2, 3, vec![3])
        ]
    );
    let bound = asked(&[
        "spop s 10000",
        "spop t 9999",
        "spop s 2",
        "spop u",
        "spop u",
    ]);
    let counts: Vec<_> = bound.iter().map(|(key, n, ..)| (&key[..], *n)).collect();
    assert_eq!(counts, [("s", 10_000), ("t", 9999), ("u", 1)]);
    let singles = asked(&["spop s"; 4096]);
    assert_eq!((singles.len(), singles[0].1), (1, 4096));
}

#[test]
fn a_list_covers_the_count_or_is_left_out() {
    // a set that the count covers is taken whole by the helper, which never looks at the list
    for (n, want) in [(0, 0), (1, 0), (2, 2), (4, 4)] {
        assert_eq!(kept("spop s", n, 1), want, "{n}");
    }
    for (n, want) in [(4, 0), (5, 0), (6, 6), (8, 8)] {
        assert_eq!(kept("spop s 5", n, 1), want, "{n}");
    }
    // the third pop takes the last member of three, and nothing is left for the others
    let (some, _) = lists(&["spop s"; 5], &members(3, 1), usize::MAX);
    assert_eq!(some.into_keys().collect::<Vec<_>>(), [0, 1]);
    // what the count needs may be large, the spares only fill up to 64 KiB
    assert_eq!(kept("spop s", 4, 20_000), 3);
    assert_eq!(kept("spop s", 4, 70_000), 1);
    assert_eq!(kept("spop s 5", 8, 70_000), 5);
    assert_eq!(kept("spop s 2", 5, 16_000), 4);
    // a read that failed, or whose members were too many bytes
    let mut candidates = Candidates::default();
    candidates.add(&asks(&[argv("spop s 5")])[0], 8, Vec::new());
    assert!(candidates.fit(MAX_BYTES).0.is_empty());
}

/// many pops of one set in one entry: each has a member that no other one counts on, whatever the spares
/// would take, and the spares go round
#[test]
fn every_pop_of_an_entry_has_members_of_its_own() {
    for (pops, len) in [
        (26, 10_000),
        (40, 10_000),
        (90, 10_000),
        (104, 10_000),
        (1200, 200),
        (2000, 200),
        (4096, 200),
    ] {
        let set = members(20_000, len.min(200));
        let set: Vec<Bytes> = match len {
            200 => set,
            _ => members(500, len),
        };
        let (lists, taken) = lists(&vec!["spop s"; pops], &set, usize::MAX);
        assert_eq!(lists.len(), pops, "{pops} pops of {len} bytes");
        assert!(taken <= MAX_BYTES);
        let offered = lists.values().flat_map(|list| &list.members);
        let all = offered.clone().count();
        let once: BTreeSet<_> = offered.collect();
        assert_eq!(once.len(), all, "{pops} pops of {len} bytes");
        let spares = lists.values().map(|list| list.members.len());
        assert!(spares.clone().max().unwrap() - spares.min().unwrap() <= 1);
        assert!(lists.values().all(|list| set.contains(&list.members[0])));
    }
}

/// a small generator, so that a failure can be run again
fn random(state: &mut u64, below: usize) -> usize {
    *state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1);
    (*state >> 33) as usize % below
}

/// the rule of decisions.md over generated entries: a list has the members that its count needs, or
/// their names, and where all needed members of the entry fit into its room, every pop has its members
#[test]
fn spares_never_cost_the_members_that_are_needed() {
    let mut state = 7;
    let (mut whole, mut short, mut names) = (0, 0, 0);
    for round in 0..600 {
        let sizes = [[10, 200], [3, 5000], [40, 20_000]][round % 3];
        let small = members(400, sizes[0]);
        let large = |i: usize| Bytes::from(format!("{i}{}", "x".repeat(sizes[1])));
        let one = |(i, member)| match random(&mut state, 9) {
            0 => large(i),
            _ => member,
        };
        let set: Vec<Bytes> = small.into_iter().enumerate().map(one).collect();
        let count = |state: &mut u64| match random(state, 4) {
            0 => 1 + random(state, 60),
            _ => 1,
        };
        let pops: Vec<(char, usize)> = (0..1 + random(&mut state, 40))
            .map(|_| (['s', 't', 'u'][random(&mut state, 3)], count(&mut state)))
            .collect();
        let commands: Vec<_> = pops.iter().map(|(k, n)| format!("spop {k} {n}")).collect();
        let commands: Vec<_> = commands.iter().map(String::as_str).collect();
        let room = [MAX_BYTES, 50_000, 3000][random(&mut state, 3)];
        let (lists, taken) = lists(&commands, &set, room);
        assert!(taken <= room, "round {round}");

        // the backend answers with the same members in the same order for every key, so what each pop
        // gets is known: its share of the set, unless it or one before it empties the set
        let mut from = BTreeMap::new();
        let mut needed = Vec::new();
        for (command, (key, count)) in pops.iter().enumerate() {
            let from = from.entry(key).or_insert(0);
            if *from + count < set.len() {
                needed.push((command, &set[*from..*from + count]));
            }
            *from += count;
        }
        let bytes = |members: &[Bytes]| members.iter().map(|m| 5 + m.len()).sum::<usize>();
        let all: usize = needed.iter().map(|(_, members)| 15 + bytes(members)).sum();
        let mut used = 0;
        for (command, members) in &needed {
            let Some(list) = lists.get(command) else {
                assert!(all > room, "round {round}: {command} has no list");
                short += 1;
                continue;
            };
            used += 15 + bytes(&list.members);
            if list.members.starts_with(members) {
                whole += 1;
                continue;
            }
            assert!(all > room, "round {round}: {command} has names");
            let want: Vec<_> = members.iter().map(|m| name(&list.seed, m)).collect();
            assert_eq!(list.members, want, "round {round}");
            names += 1;
        }
        assert_eq!(used, taken, "round {round}");
        assert!(lists.len() <= needed.len(), "round {round}");
    }
    assert!(
        whole > 1000 && short > 100 && names > 100,
        "{whole} {short} {names}"
    );
}

/// a member that does not fit is popped as often as another: the entry says which one was drawn
#[test]
fn a_member_that_does_not_fit_is_named() {
    assert_eq!(
        name(b"a", b"bc"),
        "a9993e364706816aba3e25717850c26c9cd0d89d",
        "sha1 of abc"
    );
    let mut set = members(4, 20);
    set[2] = "x".repeat(1_100_000).into();
    for first in 0..4 {
        set.rotate_left(1);
        let (lists, _) = lists(&["spop s"], &set, usize::MAX);
        let list = &lists[&0];
        if set[0].len() == 20 {
            // the spare that is too large ends the list, or the one behind it would come in by its size
            let large = set.iter().position(|m| m.len() > 20).unwrap();
            assert_eq!(list.members, set[..large], "{first}");
        } else {
            assert_eq!(list.members, [name(&list.seed, &set[0])]);
        }
        let mut helper = helper(&argv("spop s"), 7).unwrap();
        list.clone().join(&mut helper);
        assert_eq!(helper[SEED_AT], list.seed);
        assert_eq!(helper[CANDIDATES_AT..], list.members);
    }
    // one large member makes a list too long: all of it is named
    let mut set = members(10, 20);
    set[1] = "x".repeat(1_100_000).into();
    let (some, taken) = lists(&["spop s 3"], &set, usize::MAX);
    let want: Vec<_> = set[..3].iter().map(|m| name(&some[&0].seed, m)).collect();
    assert_eq!((&some[&0].members, taken), (&want, 15 + 3 * 45));
}

/// the node cuts the lists again where the entry itself is long
#[test]
fn the_lists_keep_to_the_room_of_the_entry() {
    for (command, len, room, want) in [
        ("spop key", 10, 15 + 4 * 15, 4),
        ("spop key", 10, 15 + 4 * 15 - 1, 3),
        ("spop key", 10, 15 + 15, 1),
        ("spop key", 10, 15 + 14, 0),
        ("spop key 3", 10, 15 + 3 * 15, 3),
        ("spop key 3", 10, 15 + 3 * 15 - 1, 0),
        ("spop key 3", 10, 0, 0),
        // three names
        ("spop key 3", 100, 15 + 3 * 105 - 1, 3),
        ("spop key 3", 100, 15 + 3 * 45, 3),
        ("spop key 3", 100, 15 + 3 * 45 - 1, 0),
    ] {
        let set = members(6, len);
        let (lists, taken) = lists(&[command], &set, room);
        let list = lists.get(&0).map_or(&[][..], |list| &list.members);
        assert_eq!(list.len(), want, "{command} {len} {room}");
        assert!(taken <= room);
        let named = len == 100 && want > 0;
        assert_eq!(list.first().is_some_and(|m| !set.contains(m)), named);
    }
}

/// what MONITOR and the command logs may show of an entry, also where a log cut the script and the
/// arguments
#[test]
fn candidates_are_hidden_where_commands_are_shown() {
    let mut helper = helper(&argv("spop key 2"), 7).unwrap();
    assert_eq!(helper.len(), CANDIDATES_AT);
    let plain = helper.clone();
    assert_eq!(redact(&helper), plain);
    helper.extend(argv("secret1 secret2 secret3"));
    helper[1] = helper[1].slice(..MARK.len() + 5);
    let shown = redact(&helper);
    assert_eq!(shown[2..6], plain[2..6]);
    assert_eq!(shown[6..], [const { Bytes::from_static(b"(redacted)") }; 3]);
    let other = argv("eval script 1 key 8 2 argument");
    assert_eq!(redact(&other), other);
    // a script of a client that begins like the helper: the fourth key stands where the candidates do
    let keys = argv("eval --vrspop2\nreturn 4 k1 k2 k3 k4 a");
    assert_eq!(redact(&keys), keys);
}

/// without a receiver the applier puts its own text before the helper, one key behind the helper's and
/// two arguments behind the candidates. a log that cut the script shows no mark, and one that cut the
/// arguments does not show the last two. the key says what it is, whatever the text
#[test]
fn candidates_are_hidden_in_the_wrapped_helper() {
    let whole = format!("local k = KEYS[#KEYS]\nlocal function run() {LUA_NO_REPLY} end");
    for (script, tail) in [
        (whole.as_str(), &["9-4-1", "2"][..]),
        (
            "local k = KEYS[#KEYS]\nKEYS... (1500 more bytes)",
            &["... (9 more arguments)"],
        ),
    ] {
        let mut wrapped = vec![
            "EVAL",
            script,
            "2",
            "key",
            APPLY_RECEIPTS_KEY,
            "7",
            "",
            "secret",
        ];
        wrapped.extend(tail);
        let wrapped: Vec<_> = wrapped
            .iter()
            .map(|w| Bytes::copy_from_slice(w.as_bytes()))
            .collect();
        let shown = redact(&wrapped);
        assert_eq!(shown[..5], wrapped[..5]);
        assert!(
            shown[5..].iter().all(|arg| arg == "(redacted)"),
            "{shown:?}"
        );
    }
    // the name stands behind the keys here, and a key is never hidden
    let other = argv("eval script 1 key __vr:apply-evidence argument");
    assert_eq!(redact(&other), other);
}

/// the applier runs the forms without a reply. they are the logged texts up to the reply, which is the
/// last statement of each
#[test]
fn the_forms_without_a_reply_differ_in_the_last_statement_only() {
    let reply_1 = include_str!("../spop_legacy_reply.lua");
    for (text, reply, silent) in [
        (LUA, "return c~='' and o or o[1] or false\n", LUA_NO_REPLY),
        (LUA_1, reply_1, LUA_1_NO_REPLY),
    ] {
        let body = text.strip_suffix(reply).unwrap();
        assert_eq!(silent.strip_suffix("return 0\n").unwrap(), body);
    }
    assert_eq!((LUA.len(), LUA_1.len()), (893, 714));
}
