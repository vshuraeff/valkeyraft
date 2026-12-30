//! the SPOP helper on two backends that hold the same sets in a different order, with every kind of
//! hint (docs/decisions.md section 4)

use valkeyraft_cmd::spop::LUA;

use super::*;

/// what the helper has to remove and answer, worked out without SSCAN or a bound: the candidates that
/// are members, then those whose hash is a candidate, then the rest by the hash of seed and member
const MODEL: &str = "\
local left, out, named = {}, {}, {}
for _, m in ipairs(redis.call('SMEMBERS', KEYS[1])) do left[m] = true end
local want = math.min(tonumber(ARGV[2] == '' and 1 or ARGV[2]), redis.call('SCARD', KEYS[1]))
local all = want == redis.call('SCARD', KEYS[1])
for i = 3, #ARGV do
  named[ARGV[i]] = true
  if not all and #out < want and left[ARGV[i]] then
    out[#out + 1] = ARGV[i]
    left[ARGV[i]] = nil
  end
end
local rest = {}
for m in pairs(left) do
  local h = redis.sha1hex(ARGV[1] .. m)
  rest[#rest + 1] = (all and '' or named[h] and '-' or '=' .. h) .. m
end
table.sort(rest)
for i = 1, want - #out do
  local r = rest[i]
  out[#out + 1] = all and r or string.sub(r, string.sub(r, 1, 1) == '-' and 2 or 42)
end
return out
";

fn reply_of<'a>(
    c: &mut Conn,
    script: &str,
    key: &str,
    args: impl IntoIterator<Item = &'a Bytes>,
) -> Reply {
    let mut eval = vec![
        Bytes::from("EVAL"),
        Bytes::from(script.to_string()),
        "1".into(),
    ];
    eval.push(Bytes::from(key.to_string()));
    eval.extend(args.into_iter().cloned());
    c.call(&eval)
}

fn members(c: &mut Conn, read: &str) -> Vec<Bytes> {
    let reply = c.call(&argv(read));
    let bytes = |r: &Reply| match r {
        Reply::Bulk(Some(b)) => Bytes::from(b.clone()),
        other => panic!("{other:?}"),
    };
    reply.items().iter().map(bytes).collect()
}

fn add(c: &mut Conn, key: &str, members: &[Bytes]) {
    for some in members.chunks(1000) {
        let mut cmd = argv(&format!("SADD {key}"));
        cmd.extend_from_slice(some);
        assert_eq!(c.call(&cmd), Reply::Int(some.len() as i64));
    }
}

/// the hashes that the helper of an entry with this seed gives to the members
fn names(seed: u64, members: &[Bytes]) -> Vec<Bytes> {
    let seed = (seed % 2_147_483_646 + 1).to_string();
    let name = |m: &Bytes| sha1_smol::Sha1::from([seed.as_bytes(), &m[..]].concat()).digest();
    let text = |m| Bytes::from(name(m).to_string());
    members.iter().map(text).collect()
}

fn numbered(prefix: &str, n: usize) -> Vec<Bytes> {
    (0..n).map(|i| format!("{prefix}{i}").into()).collect()
}

/// two flagged connections to backends with hash seeds of their own
fn two_backends() -> [(Valkey, Conn); 2] {
    [(); 2].map(|()| {
        let valkey = Valkey::start();
        let mut c = valkey.conn();
        let ok = Reply::Status("OK".into());
        assert_eq!(c.call(&argv("CLIENT IMPORT-SOURCE ON")), ok);
        (valkey, c)
    })
}

/// normalizes `cmd`, gives its helper the candidates, applies it on both backends, and compares
/// replies, digests and the model
fn pop(nodes: &mut [(Valkey, Conn); 2], cmd: &str, seed: u64, hint: &[Bytes]) -> Reply {
    let mut n = normalize(&argv(cmd), 1_000, seed, 0).expect(cmd);
    n.cmds[0].extend_from_slice(hint);
    let key = cmd.split(' ').nth(1).unwrap();
    let want = reply_of(&mut nodes[0].1, MODEL, key, &n.cmds[0][4..]);
    let [a, b] = nodes.each_mut().map(|(_, c)| {
        let reply = apply(c, &n, 0).remove(0);
        (reply, digest(c))
    });
    assert_eq!(a, b, "{cmd} seed {seed}");
    if cmd.split(' ').count() == 3 {
        assert_eq!(a.0, want, "{cmd} seed {seed}");
    } else {
        let first = want.items().first().cloned();
        assert_eq!(a.0, first.unwrap_or(Reply::Bulk(None)), "{cmd} seed {seed}");
    }
    a.0
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn spop_is_the_same_everywhere_whatever_the_hint_is() {
    if !enabled() {
        return;
    }
    let mut nodes = two_backends();
    let binary: Vec<Bytes> = [
        &b""[..],
        b"\0",
        b"\0\0",
        b"\xff",
        b"\xff\0",
        b"a\r\nb",
        b"a",
        b"\xc3\xa9",
    ]
    .map(Bytes::from_static)
    .to_vec();
    let sets = [
        ("small", numbered("m", 20)),
        ("numbers", numbered("", 300)),
        ("binary", binary),
        ("table", numbered("member:", 3000)),
    ];
    for (key, mut members) in sets.clone() {
        add(&mut nodes[0].1, key, &members);
        members.reverse();
        add(&mut nodes[1].1, key, &members);
    }
    for (_, c) in &mut nodes {
        c.call(&argv("SET string x"));
    }
    let [table_a, table_b] = nodes.each_mut().map(|(_, c)| members(c, "SMEMBERS table"));
    assert_ne!(table_a, table_b, "the order should differ");

    let mut seed = 0;
    for (key, all) in &sets {
        for (cmd, most) in [(format!("spop {key}"), 1), (format!("spop {key} 3"), 3)] {
            let drawn = members(&mut nodes[0].1, &format!("SRANDMEMBER {key} {}", most + 3));
            let stale = numbered("gone:", most + 3);
            let twice = [
                &drawn[..1],
                &drawn[..1],
                &drawn[..1],
                &drawn[..1],
                &drawn[..1],
            ]
            .concat();
            let mixed = [&stale[..2], &drawn[..1], &stale[..2], &drawn[..]].concat();
            // members, and members by their names
            let hints: [(&[Bytes], &[Bytes]); 11] = [
                (&[], &[]),
                (&drawn, &[]),
                (&stale, &[]),
                (&twice, &[]),
                (&mixed, &[]),
                (&all[..1], &[]),
                (all, &[]),
                (&[], &drawn[..most.min(drawn.len())]),
                (&[], &stale),
                (&[], &mixed),
                (&drawn[..1], all),
            ];
            for (members, named) in hints {
                for (_, c) in &mut nodes {
                    let mut refill = argv(&format!("SADD {key}"));
                    refill.extend_from_slice(all);
                    c.call(&refill);
                }
                seed += 7919;
                let hint = [members, &names(seed, named)].concat();
                pop(&mut nodes, &cmd, seed, &hint);
            }
        }
    }
    // the count decides first: a hint neither shortens nor orders a whole set
    let left = members(&mut nodes[0].1, "SMEMBERS numbers");
    assert!(left.len() > 200);
    pop(&mut nodes, "spop numbers 150", 3, &left[..40]);
    let reply = pop(&mut nodes, "spop numbers 300", 4, &left[..40]);
    assert_eq!(reply.items().len(), left.len() - 150);
    for (cmd, want) in [
        ("spop table 0", Reply::Array(Some(vec![]))),
        ("spop numbers", Reply::Bulk(None)),
        ("spop numbers 2", Reply::Array(Some(vec![]))),
    ] {
        assert_eq!(pop(&mut nodes, cmd, 5, &table_a[..4]), want, "{cmd}");
    }
    let native = nodes[0].1.call(&argv("SPOP string"));
    for cmd in ["spop string", "spop string 2", "spop string 0"] {
        let mut n = normalize(&argv(cmd), 1_000, 6, 0).unwrap();
        n.cmds[0].extend_from_slice(&table_a[..4]);
        for (_, c) in &mut nodes {
            assert_eq!(apply(c, &n, 0)[0], native, "{cmd}");
        }
    }
}

/// SSCAN returns a member of a table that is being resized at least once, perhaps twice
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn spop_finds_every_member_of_a_set_that_is_being_resized() {
    if !enabled() {
        return;
    }
    let mut nodes = two_backends();
    let resizing = |c: &mut Conn, key: &str| {
        let stats = c.call(&argv(&format!("DEBUG HTSTATS-KEY {key} FULL")));
        stats.text().contains("rehashing target")
    };
    // the second backend holds the same members in a table at rest
    for (key, grow) in [("grown", true), ("shrunk", false)] {
        let all = numbered("member:", 40_000);
        let (kept, rest) = all.split_at(2_000);
        add(&mut nodes[0].1, key, if grow { kept } else { &all });
        if grow {
            for one in rest.chunks(1) {
                if resizing(&mut nodes[0].1, key) {
                    break;
                }
                add(&mut nodes[0].1, key, one);
            }
        } else {
            for some in rest.chunks(100) {
                if resizing(&mut nodes[0].1, key) {
                    break;
                }
                let mut cmd = argv(&format!("SREM {key}"));
                cmd.extend_from_slice(some);
                nodes[0].1.call(&cmd);
            }
        }
        let mut left = members(&mut nodes[0].1, &format!("SMEMBERS {key}"));
        assert!(
            resizing(&mut nodes[0].1, key),
            "{key} with {} members",
            left.len()
        );
        left.sort();
        // one command makes the table as large as it has to be
        let mut whole = argv(&format!("SADD {key}"));
        whole.extend_from_slice(&left);
        nodes[1].1.call(&whole);
        assert!(!resizing(&mut nodes[1].1, key), "{key}");

        // the passes of the first pops run while the table moves
        for (n, cmd) in ["spop KEY 5", "spop KEY", "spop KEY 700", "spop KEY 1"]
            .iter()
            .enumerate()
        {
            let cmd = cmd.replace("KEY", key);
            pop(&mut nodes, &cmd, 100 + n as u64, &left[..1]);
        }
        let want = members(&mut nodes[0].1, &format!("SMEMBERS {key}")).len() - 1;
        let reply = pop(&mut nodes, &format!("spop {key} {want}"), 9, &[]);
        assert_eq!(reply.items().len(), want);
        assert_eq!(
            nodes[0].1.call(&argv(&format!("SCARD {key}"))),
            Reply::Int(1)
        );
    }
}

/// the helper and the same text with whole names, over sizes, counts and candidates of every kind
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn spop_runs_as_the_readable_text_says() {
    if !enabled() {
        return;
    }
    let valkey = Valkey::start();
    let mut c = valkey.conn();
    c.call(&argv("SET string x"));
    let hints = ["", "m0 m0 gone m1", "m2 m4 m6 m8 m10 m12 m14 m16 m18"];
    let mut seed: u64 = 0;
    for size in [0, 1, 2, 20, 300, 3000] {
        for count in ["", "0", "1", "2", "7", "250", "2999", "5000"] {
            for hint in hints {
                seed += 7919;
                let mut args = vec![seed.to_string().into(), count.into()];
                args.extend(hint.split_whitespace().map(Bytes::from));
                // every other round has names too
                if seed % 2 == 1 {
                    args.extend(names(seed - 1, &numbered("m", 4)[1..]));
                }
                let [short, readable] = [LUA, include_str!("reference.lua")].map(|script| {
                    c.call(&argv("DEL s"));
                    add(&mut c, "s", &numbered("m", size));
                    let reply = reply_of(&mut c, script, "s", &args);
                    let wrong_type = reply_of(&mut c, script, "string", &args);
                    (reply, wrong_type, digest(&mut c))
                });
                assert_eq!(short, readable, "{size} members, count {count:?}, {hint:?}");
            }
        }
    }
}

/// the pass over the set alone: members whose hashes are given, in pages that repeat half of the page
/// before. the members with the lowest hashes are popped, as a sort of everything finds them, behind
/// those whose hashes are candidates, and the list that the helper keeps has its bound in the worst
/// order too, where each page is better than the one before
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn spop_takes_the_lowest_hashes_and_keeps_a_short_list() {
    if !enabled() {
        return;
    }
    const SIZE: usize = 4001;
    // ARGV[1] makes the hash of member i, 1 + i * ARGV[1] % SIZE; `table` sees how long the sorted lists are
    const GIVEN: &str = "\
local size, longest, sorts = 4001, 0, 0
local redis = setmetatable({
  sha1hex = function(text)
    local step, i = string.match(text, '^(%d+)m(%d+)$')
    return string.format('%040d', 1 + i * step % size)
  end,
  call = function(name, ...)
    if name ~= 'SSCAN' then return redis.call(name, ...) end
    local _, cursor = ...
    local page, from = {}, tonumber(cursor)
    for i = math.max(from - 50, 0), math.min(from + 99, size - 1) do page[#page + 1] = 'm' .. i end
    return {from + 100 >= size and '0' or tostring(from + 100), page}
  end
}, {__index = redis})
local table = {sort = function(list, before)
  longest, sorts = math.max(longest, #list), sorts + 1
  table.sort(list, before)
end}
";
    let valkey = Valkey::start();
    let mut c = valkey.conn();
    let all = numbered("m", SIZE);
    // the best members first, last, anywhere, and all of one hash
    for step in [1, SIZE - 1, 1789, 0] {
        for (count, named) in [1, 40, 600, 2001, SIZE - 1]
            .into_iter()
            .flat_map(|count| [(count, 0), (count, 1), (count, count.min(1500))])
        {
            // members from the end, the middle and the beginning of the pages
            let named: Vec<_> = (0..named).map(|i| (SIZE - 1 + i * 1999) % SIZE).collect();
            c.call(&argv("DEL s"));
            add(&mut c, "s", &all);
            let script = format!(
                "{GIVEN}local function spop()\n{LUA}end\nlocal popped = spop()\n\
                 return {{popped, longest, sorts}}"
            );
            let mut args = vec![step.to_string().into(), count.to_string().into()];
            args.extend((named.iter()).map(|i| format!("{:040}", 1 + i * step % SIZE).into()));
            let reply = reply_of(&mut c, &script, "s", &args);
            let [popped, Reply::Int(longest), Reply::Int(sorts)] = reply.items() else {
                panic!("{reply:?}");
            };
            // 0 for a hash that is a candidate: with the step 0 all are
            let hash = |i: usize| match named.iter().any(|n| (n * step) % SIZE == i * step % SIZE) {
                true => 0,
                false => 1 + i * step % SIZE,
            };
            let mut want: Vec<_> = (0..SIZE).map(|i| (hash(i), &all[i])).collect();
            want.sort();
            let want = want[..count].iter();
            let want = want.map(|(_, m)| Reply::Bulk(Some(m.to_vec()))).collect();
            assert_eq!(
                *popped,
                Reply::Array(Some(want)),
                "step {step} count {count}, {} names",
                named.len()
            );
            let bound = (2 * count).max(1000) as i64;
            assert!(*longest <= bound, "step {step} count {count}: {longest}");
            // nothing gets in after the best ones but their repeats
            assert!(
                step != 1 || !named.is_empty() || *sorts <= 2,
                "count {count}: {sorts} sorts"
            );
        }
    }
}

/// a chi-square of so many degrees of freedom is above it with a probability of e^-20 at most, 1 in
/// 480 million (Laurent and Massart 2000, lemma 1). a number of standard deviations is no such bound:
/// with two degrees one in 1100 fair runs is six deviations away
fn chi2_limit(free: f64) -> f64 {
    const X: f64 = 20.0;
    free + 2.0 * (free * X).sqrt() + 2.0 * X
}

/// the draws for the candidates have no fixed seed, so the limit decides how often a correct origin fails
#[test]
fn fair_draws_stay_below_the_limit() {
    for half in [1, 2, 5, 50, 350] {
        let x = chi2_limit(2.0 * f64::from(half)) / 2.0;
        // the tail for an even number of degrees: e^-x times the first terms of the series of e^x
        let mut term = (-x).exp();
        let mut tail = term;
        for i in 1..half {
            term *= x / f64::from(i);
            tail += term;
        }
        assert!(tail < 3e-9, "{} degrees: {tail:e}", 2 * half);
    }
}

/// no member is preferred by the pass over the set: single pops without candidates, each given back to
/// the set, with fixed seeds. the_first_candidate_is_any_member (tests of the backend crate) has the
/// same for the candidates
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn spop_prefers_no_member() {
    if !enabled() {
        return;
    }
    const MANY: &str = "\
local times = {}
for i = 1, tonumber(ARGV[1]) do
  local m = spop(KEYS, {tostring(i * 7919), ''})
  redis.call('SADD', KEYS[1], m)
  times[m] = (times[m] or 0) + 1
end
local out = {}
for m, n in pairs(times) do out[#out + 1] = n end
return out
";
    let script = format!("local function spop(KEYS, ARGV)\n{LUA}end\n{MANY}");
    let valkey = Valkey::start();
    let mut c = valkey.conn();
    // a listpack, and a table
    for (size, rounds) in [(3, 6_000), (10, 10_000), (100, 10_000), (700, 14_000)] {
        add(&mut c, "s", &numbered("member:", size));
        let reply = reply_of(&mut c, &script, "s", &[rounds.to_string().into()]);
        let times = reply.items().iter().map(|r| match r {
            Reply::Int(n) => *n as f64,
            other => panic!("{other:?}"),
        });
        let times: Vec<f64> = times.collect();
        assert_eq!(times.len(), size, "each member had its turn");
        let mean = rounds as f64 / size as f64;
        let chi2: f64 = times.iter().map(|n| (n - mean).powi(2) / mean).sum();
        let limit = chi2_limit(size as f64 - 1.0);
        assert!(chi2 < limit, "{size} members: {chi2} of {limit}");
        c.call(&argv("DEL s"));
    }
}
