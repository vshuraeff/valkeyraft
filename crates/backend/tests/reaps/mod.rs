//! the reaps that the applier leaves out (docs/decisions.md A9a and A9b): the modes `needed` and `audit`
//! against `always` on real backends. a log runs in each mode, and nothing but the commands may differ.
//!
//! the full fuzz, by name and outside of the gate:
//! VR_VALKEY_TEST=1 VR_REAP_FUZZ_SEEDS=40 cargo test -p valkeyraft-backend --test valkey reaps::fuzz -- --ignored

use valkeyraft_cmd::{DeadlineEffect, deadline_effect, normalize, script};
use valkeyraft_proto::Touch;
use valkeyraft_resp::parse_bulk;

use super::*;
use forms::{FORMS, HELPERS, SEED_COMMANDS, TS_MS};

#[path = "../../../cmd/tests/deadline/forms.rs"]
mod forms;
// script_deadlines keeps its own to itself
#[allow(clippy::duplicate_mod)]
#[path = "../../../cmd/tests/deadline/script_forms.rs"]
mod script_forms;

type Effect = fn(&[Bytes]) -> DeadlineEffect;

/// every key of the client databases with its deadline
const DEADLINES: &str = "local out={} for db=0,15 do redis.call('SELECT',db) \
    for _,k in ipairs(redis.call('KEYS','*')) do \
    out[#out+1]=db..' '..k..' '..redis.call('PEXPIRETIME',k) end end table.sort(out) return out";

/// a backend of its own, with a connection that sees each key until something deletes it
struct Node {
    backend: Backend,
    applier: Applier,
    raw: TcpStream,
}

/// what an operator or a client can see of a log that was applied
#[derive(Debug, PartialEq)]
struct Seen {
    replies: Vec<Vec<Bytes>>,
    digest: Bytes,
    deadlines: Bytes,
}

impl Node {
    async fn start(mode: &str) -> Node {
        let c = backend();
        let mut applier = rebuilt(&c.addr).await;
        applier.set_reaps(mode.parse().unwrap(), deadline_effect);
        let mut raw = dial(&c.addr).await.unwrap();
        let flagged = command(&mut raw, &["CLIENT", "IMPORT-SOURCE", "ON"]).await;
        assert_eq!(flagged, "+OK\r\n");
        Node {
            backend: c,
            applier,
            raw,
        }
    }

    async fn seen(&mut self, replies: Vec<Vec<Bytes>>) -> Seen {
        let digest = command(&mut self.raw, &["DEBUG", "DIGEST"]).await;
        let deadlines = command(&mut self.raw, &["EVAL", DEADLINES, "0"]).await;
        // the same error in each mode would compare equal
        for reply in [&digest, &deadlines] {
            assert!(!reply.starts_with(b"-"), "{reply:?}");
        }
        Seen {
            replies,
            digest,
            deadlines,
        }
    }

    /// the log from slot 0 in one window, or in two when some of it stands in front
    async fn window(&mut self, case: &Case) -> Seen {
        self.applier.rebuild_backend().await.unwrap();
        let mut items = unreceived(&case.log, 0);
        for item in &mut items {
            item.reply_resp3 = Some(false);
        }
        let (front, window) = items.split_at(case.front);
        let mut replies = Vec::new();
        for window in [front, window] {
            let out = self.applier.apply_batch(window).await.unwrap();
            replies.extend(out.into_iter().map(replies_of));
        }
        self.seen(replies).await
    }
}

/// a backend for each mode
struct Modes {
    always: Node,
    needed: Node,
    audit: Node,
}

impl Modes {
    async fn start() -> Modes {
        Modes {
            always: Node::start("always").await,
            needed: Node::start("needed").await,
            audit: Node::start("audit").await,
        }
    }

    /// another list of deadline effects for the modes that ask one
    fn list(&mut self, effect: Effect) {
        for (node, mode) in [(&mut self.needed, "needed"), (&mut self.audit, "audit")] {
            node.applier.set_reaps(mode.parse().unwrap(), effect);
        }
    }

    /// what each case leaves in `always`, `needed` and `audit`
    async fn windows(&mut self, cases: &[Case]) -> Vec<[Seen; 3]> {
        let mut seen = Vec::new();
        for case in cases {
            let (always, needed, audit) = tokio::join!(
                self.always.window(case),
                self.needed.window(case),
                self.audit.window(case)
            );
            seen.push([always, needed, audit]);
        }
        seen
    }
}

fn replies_of(out: ApplyOutcome) -> Vec<Bytes> {
    match out {
        ApplyOutcome::Applied { replies, .. } => replies,
        ApplyOutcome::Skipped { .. } => Vec::new(),
        other => panic!("{other:?}"),
    }
}

/// a transaction as an origin makes it of commands that are normalized already
fn transaction(
    ts: u64,
    db: u8,
    commands: impl IntoIterator<Item = valkeyraft_cmd::Normalized>,
) -> Value {
    let mut value = entry(EntryKind::Txn, 0, ts, db, &[], &[]);
    let Value::Entry(e) = &mut value else {
        unreachable!()
    };
    let e = &mut **e;
    for command in commands {
        if !e.cmds.is_empty() && !command.keys.is_empty() {
            e.boundaries.push(Boundary {
                at: e.cmds.len() as u32,
                keys: command.keys.clone(),
            });
        }
        e.keys.extend(command.keys);
        e.touches.extend(command.touches);
        e.cmds.extend(command.cmds);
    }
    e.keys.sort_unstable();
    e.keys.dedup();
    value
}

fn normalized(line: &str, ts: u64, db: u8) -> valkeyraft_cmd::Normalized {
    normalize(&forms::argv(line, &Bytes::new()), ts, 1, db)
        .unwrap_or_else(|error| panic!("{line}: {error}"))
}

#[derive(Clone)]
struct Case {
    name: String,
    /// the names of the backend commands of the form
    commands: Vec<String>,
    log: Vec<Value>,
    /// how many entries of the log stand in a window of their own in front of the rest
    front: usize,
}

impl Case {
    fn has(&self, name: &str) -> bool {
        self.commands.iter().any(|command| command == name)
    }
}

/// before the clock of the forms, and the deadline of the keys that are there before a form
const SEEDED: u64 = 1_000;
const NEAR: u64 = 15_000;
/// the clock of the origin and that of the log. nothing is due by the first one. by the second, what the
/// form set and what was there before is due for a reap at t_eff only, and by the third for each reap
const CLOCKS: [(u64, u64); 3] = [(TS_MS, TS_MS), (TS_MS, 3 * TS_MS), (3 * TS_MS, 3 * TS_MS)];

/// the clock of the readers in a window. nothing is due by the first one, by the second what was there
/// before the form, and by the third what it set too
const ENDS: [u64; 3] = [TS_MS, NEAR + 2_000, 3 * TS_MS];

/// where the readers of the keys of a form stand
#[derive(Clone, Copy, Debug, PartialEq)]
enum Readers {
    /// behind it in its transaction
    Transaction,
    /// in later entries of its window
    Window,
}

/// each form, and then EXISTS on each key that it names. in front of it both databases are filled, with
/// deadlines in none, one or both of them
async fn cases(raw: &mut TcpStream, readers: Readers) -> Vec<Case> {
    command(raw, &["SET", "s", "x"]).await;
    let dump = command(raw, &["DUMP", "s"]).await;
    let dump = Bytes::copy_from_slice(parse_bulk(&dump).unwrap());
    let filled = |mask: u8| {
        [0, 1].map(|db| {
            let mut lines: Vec<_> = SEED_COMMANDS.iter().map(ToString::to_string).collect();
            if db == 0 {
                lines.push("SET move x".into());
            }
            if mask & (1 << db) != 0 {
                let mut keys: Vec<_> = lines.iter().map(|l| l.split(' ').nth(1).unwrap()).collect();
                keys.dedup();
                let due: Vec<_> = keys
                    .iter()
                    .map(|key| format!("PEXPIREAT {key} {NEAR}"))
                    .collect();
                lines.extend(due);
            }
            let lines = lines.iter().map(|l| normalized(l, SEEDED, db));
            let mut filled = transaction(SEEDED, db, lines);
            if let Value::Entry(e) = &mut filled {
                // nothing is due yet, and these would take most of the time of the test
                e.boundaries.clear();
            }
            filled
        })
    };
    let filled = [0, 1, 2, 3].map(filled);
    let sent = FORMS.iter().map(|&(text, _)| (text, None));
    let logged = HELPERS.iter().map(|&(text, helper)| (text, Some(helper)));
    let mut cases = Vec::new();
    let exists = |key, ts| normalize(&["EXISTS".into(), key], ts, 1, 0).unwrap();
    for (text, helper) in sent.chain(logged) {
        for (mask, filled) in filled.iter().enumerate() {
            for (ts, t_eff) in match readers {
                Readers::Transaction => CLOCKS,
                Readers::Window => ENDS.map(|end| (TS_MS, end)),
            } {
                let line = forms::argv(helper.map_or(text, |_| "SPOP set"), &dump);
                let mut form = normalize(&line, ts, 1, 0).unwrap();
                if let Some(helper) = helper {
                    form.cmds = vec![argv(helper)];
                }
                let or_some = |names: Vec<Bytes>| match names.is_empty() {
                    true => argv(&["s", "list"]),
                    false => names,
                };
                let names = or_some(form.keys.clone());
                let commands: Vec<_> = form
                    .cmds
                    .iter()
                    .map(|c| String::from_utf8_lossy(&c[0]).to_ascii_uppercase())
                    .collect();
                let name = format!("{text}, deadlines {mask:02b}, clocks {ts} {t_eff}");
                if readers == Readers::Transaction {
                    let probes = names.into_iter().map(|key| exists(key, ts));
                    let mut log = filled.to_vec();
                    log.push(entry(EntryKind::Barrier, 0, t_eff, 0, &[], &[]));
                    log.push(transaction(ts, 0, std::iter::once(form).chain(probes)));
                    cases.push(Case {
                        name,
                        commands,
                        log,
                        front: 0,
                    });
                    continue;
                }
                // a form that writes into the other database has readers there too, in a window of their
                // own, because the look would find there what the form brings here
                let mut places = vec![(0, names)];
                if !form.touches.is_empty() {
                    let there = form.touches.iter().filter_map(|touch| match touch {
                        Touch::Key { db: 1, key } => Some(key.clone()),
                        _ => None,
                    });
                    places.push((1, or_some(there.collect())));
                }
                for (db, names) in places {
                    let mut log = filled.to_vec();
                    log.push(transaction(ts, 0, [normalized("INCR first", ts, 0)]));
                    log.push(transaction(ts, 0, [form.clone()]));
                    let probes = names.into_iter().map(|key| exists(key, t_eff));
                    log.extend(probes.map(|probe| transaction(t_eff, db, [probe])));
                    cases.push(Case {
                        name: format!("{name}, readers in {db}"),
                        commands: commands.clone(),
                        log,
                        front: 2,
                    });
                }
            }
        }
    }
    cases
}

/// decisions A9a: with the list as it is, each mode leaves the replies and the data of `always`
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn each_form_before_a_reader_of_its_keys_in_one_transaction() {
    each_form(Readers::Transaction).await;
}

/// the same with the readers in later entries of its window, which the look and the list have to see
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn each_form_before_a_reader_of_its_keys_in_one_window() {
    each_form(Readers::Window).await;
}

async fn each_form(readers: Readers) {
    let mut modes = Modes::start().await;
    let cases = cases(&mut modes.always.raw, readers).await;
    for (case, [want, needed, audit]) in cases.iter().zip(modes.windows(&cases).await) {
        assert_eq!(needed, want, "needed: {}", case.name);
        assert_eq!(audit, want, "audit: {}", case.name);
    }
    let [all, needed, audit] =
        [modes.always, modes.needed, modes.audit].map(|node| node.applier.reap_counts());
    println!("{} cases: {all:?}, {needed:?}, {audit:?}", cases.len());
    assert_eq!((all.left_out, all.audited), (0, 0));
    assert_eq!(needed.run + needed.left_out, all.run);
    assert_eq!((audit.run, audit.audited), (needed.run, needed.left_out));
    assert_eq!((audit.first, audit.findings), (needed.first, 0));
    assert!(needed.left_out > 5_000 && needed.run > cases.len() as u64);
    if readers == Readers::Window {
        let ends = [
            needed.windows_left_out,
            needed.windows_command,
            needed.windows_due,
        ];
        assert!(ends.iter().all(|&windows| windows > 300), "{needed:?}");
    }
}

/// decisions A9a: above 2^53 two instants can be one number for the script, so the reaps stay
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_deadline_that_the_script_cannot_tell_from_the_clock_keeps_its_reaps() {
    const TS: u64 = 1 << 53;
    let mut modes = Modes::start().await;
    let set = format!("SET k v PXAT {}", TS + 1);
    let lines = [set.as_str(), "EXISTS k"].map(|line| normalized(line, TS, 0));
    let case = Case {
        name: set.clone(),
        commands: Vec::new(),
        log: vec![transaction(TS, 0, lines)],
        front: 0,
    };
    for [want, needed, audit] in modes.windows(&[case]).await {
        assert_eq!(needed, want, "needed");
        assert_eq!(audit, want, "audit");
    }
    assert_eq!(modes.audit.applier.reap_counts().findings, 0);
}

macro_rules! no_deadline {
    ($name:literal) => {
        (
            $name,
            (|argv| match argv {
                [name, ..] if name.eq_ignore_ascii_case($name.as_bytes()) => DeadlineEffect::None,
                _ => deadline_effect(argv),
            }) as Effect,
        )
    };
}

/// decisions A9b: a wrong line for a command that sets a deadline stores wrong data in `needed`. this is
/// how the tests above find it. in `audit` it changes nothing and is found
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_wrong_line_is_red_in_needed_and_a_finding_in_audit() {
    each_wrong_line(Readers::Transaction).await;
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_wrong_line_is_red_for_a_later_entry_of_the_window() {
    each_wrong_line(Readers::Window).await;
}

async fn each_wrong_line(readers: Readers) {
    let mut modes = Modes::start().await;
    let cases = cases(&mut modes.always.raw, readers).await;
    for (name, wrong) in [
        no_deadline!("SET"),
        no_deadline!("GETEX"),
        no_deadline!("INCREX"),
        no_deadline!("MSETEX"),
        no_deadline!("PEXPIREAT"),
        no_deadline!("EXPIREAT"),
        no_deadline!("RESTORE"),
    ] {
        modes.list(wrong);
        let before = modes.audit.applier.reap_counts().findings;
        // a boundary reap that is missing shows in the reply of a reader, a last one only in the data
        let (mut replies, mut data) = (0, 0);
        let mine: Vec<_> = cases
            .iter()
            .filter(|case| case.has(name))
            .cloned()
            .collect();
        for (case, [want, needed, audit]) in mine.iter().zip(modes.windows(&mine).await) {
            assert_eq!(audit, want, "{name} in audit: {}", case.name);
            if needed.replies != want.replies {
                replies += 1;
            } else if needed != want {
                data += 1;
            }
        }
        let findings = modes.audit.applier.reap_counts().findings - before;
        println!(
            "{name}: {} cases, {replies} with other replies and {data} with other data only in needed, {findings} findings",
            mine.len()
        );
        assert!(replies > 0 && findings > 0, "{name}");
        // what a later entry of the window leaves, its reply shows too
        assert!(data > 0 || readers == Readers::Window, "{name}");
    }
}

/// D9: the list is not asked about a command that writes outside its declared keys
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_wrong_line_for_a_command_with_touches_has_no_effect() {
    each_wrong_line_with_touches(Readers::Transaction).await;
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_wrong_line_for_a_command_with_touches_has_no_effect_in_a_window() {
    each_wrong_line_with_touches(Readers::Window).await;
}

async fn each_wrong_line_with_touches(readers: Readers) {
    let mut modes = Modes::start().await;
    let cases = cases(&mut modes.always.raw, readers).await;
    // COPY without DB has no touches, and its line is right
    for (name, wrong) in [
        no_deadline!("SWAPDB"),
        no_deadline!("MOVE"),
        no_deadline!("COPY"),
        no_deadline!("FLUSHDB"),
    ] {
        modes.list(wrong);
        let mine: Vec<_> = cases
            .iter()
            .filter(|case| case.has(name))
            .cloned()
            .collect();
        assert!(!mine.is_empty());
        for (case, [want, needed, audit]) in mine.iter().zip(modes.windows(&mine).await) {
            assert_eq!(needed, want, "{name} in needed: {}", case.name);
            assert_eq!(audit, want, "{name} in audit: {}", case.name);
        }
    }
    assert_eq!(modes.audit.applier.reap_counts().findings, 0);
}

/// a script can make a key due, and no rule knows it: the reaps behind it run
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_script_keeps_the_reaps_behind_it() {
    let mut modes = Modes::start().await;
    let reads = ReadPool::connect(&modes.always.backend.addr, 1)
        .await
        .unwrap();
    let body = script_forms::BODY;
    let request = script::prepare_code(&Bytes::from_static(body.as_bytes())).unwrap();
    let function = reads.exec(0, false, &request).await.unwrap();
    let function = function.slice_ref(parse_bulk(&function).unwrap());
    let code = script::prepared_code(body.into(), function).unwrap();
    for (name, form, at) in script_forms::forms(&code) {
        // the deadline that the script sets has passed, for the origin or for the log only
        for (ts, t_eff) in [(-1, -1), (-1, 1), (1, 1)] {
            let [ts, t_eff] = [ts, t_eff].map(|n| at.unwrap_or(TS_MS as i64).strict_add(n) as u64);
            let install = script_forms::forms(&code).into_iter().next().unwrap().1;
            let db = script_forms::DB;
            let log = vec![
                transaction(SEEDED, db, [normalize(&install, SEEDED, 1, db).unwrap()]),
                entry(EntryKind::Barrier, 0, t_eff, 0, &[], &[]),
                transaction(
                    ts,
                    db,
                    [
                        normalized("SET target seed", ts, db),
                        normalized("SET other seed", ts, db),
                        normalize(&form, ts, 1, db).unwrap(),
                        normalized("EXISTS other", ts, db),
                        normalized("EXISTS target", ts, db),
                    ],
                ),
            ];
            let case = Case {
                name: name.into(),
                commands: Vec::new(),
                log,
                front: 0,
            };
            let before = modes.needed.applier.reap_counts();
            for [want, needed, audit] in modes.windows(&[case]).await {
                assert_eq!(needed, want, "{name} in needed");
                assert_eq!(audit, want, "{name} in audit");
            }
            let after = modes.needed.applier.reap_counts();
            // the boundaries in front of the script, which has one of its own when it declares a key, and no
            // other reap of its transaction
            let in_front = 1 + u64::from(at.is_some());
            assert_eq!(after.left_out - before.left_out, in_front, "{name}");
            assert_eq!(after.run - before.run, 4, "{name}");
        }
    }
    assert_eq!(modes.audit.applier.reap_counts().findings, 0);
}

/// the commands of transactions, each a database and its lines. `=` stands before a reap that stays and
/// `-` before one that the rules spare, in whose place stands `place`, or nothing
fn sent_for(transactions: &[(&str, &str)], place: &str) -> Vec<String> {
    let mut sent = Vec::new();
    for (db, lines) in transactions {
        sent.extend(["MULTI".into(), format!("SELECT {db}")]);
        for line in lines.split('|') {
            match (line.strip_prefix('='), line.strip_prefix('-')) {
                (Some(stays), _) => sent.push(format!("EVAL reap {stays}")),
                (_, Some(_)) if place.is_empty() => {}
                (_, Some(goes)) => sent.push(format!("{place}{goes}")),
                _ => sent.push(line.into()),
            }
        }
        sent.push("EXEC".into());
    }
    sent
}

/// the commands of one window in each mode: which reaps stay, which go, and what stands in their place
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_native_window_in_each_mode() {
    let c = backend();
    let txn = |ts, db, lines: &[&str]| {
        transaction(ts, db, lines.iter().map(|line| normalized(line, ts, db)))
    };
    let log = [
        txn(1001, 0, &["SET k v"]),
        // its clock is behind that of the log. nobody waits for the reply of GET, and its boundary stays
        txn(990, 1, &["SET a 1 PXAT 1001", "GET b", "INCR a"]),
        txn(1003, 0, &["PEXPIREAT k 1003", "GET b", "EXISTS k"]),
        txn(1004, 0, &["INCR n", "SWAPDB 0 1", "INCR n"]),
        txn(1005, 0, &["INCR n"]),
        entry(EntryKind::Reap, 0, 1006, 1, &["a"], &[]),
        entry(EntryKind::Barrier, 0, 1007, 0, &[], &[]),
    ];
    let transactions = [
        ("0", "=1 k 1001|SET k v|-1 k 1001"),
        (
            "1",
            "=2 a b 1001|SET a 1 PXAT 1001|-1 b 990|-1 a 990|INCR a|=2 a b 1001",
        ),
        (
            "0",
            "=2 b k 1003|PEXPIREAT k 1003|=1 b 1003|=1 k 1003|EXISTS k|=2 b k 1003",
        ),
        (
            "0",
            "=1 n 1004|INCR n|SWAPDB 0 1|=1 n 1004|INCR n|=1 n 1004",
        ),
    ];
    // of the third, its first boundary stands behind the PEXPIREAT and stays. in the fourth no reap of an
    // entry with touches goes. the fifth is a certified abort
    for (mode, place) in [
        ("always", "EVAL reap "),
        ("needed", ""),
        ("audit", "EVAL report "),
    ] {
        drop(rebuilt(&c.addr).await);
        let (watcher, sent) = record();
        let (addr, relay, _task) = Relay::start(&c.addr, Some(watcher)).await;
        let mut applier = Applier::connect(&addr, true).await.unwrap();
        applier.set_reaps(mode.parse().unwrap(), deadline_effect);
        let mut items = unreceived(&log, 0);
        for item in &mut items {
            item.reply_resp3 = (item.slot == 2 || item.slot == 3).then_some(false);
        }
        items[4].watch_aborted = true;
        sent.lock().unwrap().clear();
        let before = relay.data.load(Ordering::SeqCst);
        applier.apply_batch(&items).await.unwrap();
        assert_eq!(relay.data.load(Ordering::SeqCst) - before, 3, "{mode}");
        let sent = std::mem::take(&mut *sent.lock().unwrap());
        let mut want = vec!["SET __vr:applied pending".to_owned(), "SELECT 0".into()];
        want.extend(sent_for(&transactions, place));
        let tail = "MULTI|EXEC|MULTI|SELECT 1|EVAL reap 1 a 1006|EXEC|MULTI|EXEC|SELECT 16|\
                    MSET __vr:applied 6 1007 __vr:verified 6 1007";
        want.extend(tail.split('|').map(String::from));
        // the receiver of slot 2 waits for its GET too
        let at = want
            .iter()
            .rposition(|l| l == "EVAL reap 1 k 1003")
            .unwrap();
        want.insert(at, "GET b".into());
        assert_eq!(sent.join("\n"), want.join("\n"), "{mode}");
        let counts = applier.reap_counts();
        let gone = if mode == "always" { 0 } else { 3 };
        assert_eq!(
            (counts.run, counts.left_out, counts.audited),
            match mode {
                "audit" => (14 - gone, 0, gone),
                _ => (14 - gone, gone, 0),
            },
            "{mode}"
        );
    }
}

fn is_look(argv: &[Bytes]) -> bool {
    let reads = |script: &[u8]| {
        let script = String::from_utf8_lossy(script);
        script.contains("'PEXPIRETIME'") && !script.contains("'DEL'")
    };
    argv[0] == "EVAL" && reads(&argv[1])
}

/// one command as an entry of its own
fn line(line: &str, ts: u64, db: u8) -> Value {
    transaction(ts, db, [normalized(line, ts, db)])
}

/// decisions A9a: the look stands in the first exchange, one for each database, and the first reaps go
/// together when it names no key. `always` sends no look, and no mode has another exchange
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_window_asks_once_for_all_its_first_reaps() {
    let c = backend();
    let ready = [
        line("SET k v", 1001, 3),
        line("SET a 1 PXAT 1100", 990, 1),
        line("MSET c 1 k 2", 1003, 3),
        entry(EntryKind::Reap, 0, 1004, 1, &["x"], &[]),
        // a certified abort, whose key nobody asks for
        line("INCR z", 1005, 3),
        line("RENAME a b", 1006, 1),
        entry(EntryKind::Barrier, 0, 1007, 0, &[], &[]),
    ];
    // b is due by the end of this window, though not for the entry that has it
    let due = [line("INCR b", 1050, 1), line("INCR n", 1100, 3)];
    for (mode, place) in [
        ("always", "EVAL reap "),
        ("needed", ""),
        ("audit", "EVAL report "),
    ] {
        drop(rebuilt(&c.addr).await);
        let (mut known, sent) = record();
        let lines = sent.clone();
        let watcher: Watcher = Box::new(move |argv: &[Bytes]| {
            if !is_look(argv) {
                return known(argv);
            }
            let asked = argv[2..].join(&b" "[..]);
            let asked = String::from_utf8(asked).unwrap();
            lines.lock().unwrap().push(format!("EVAL look {asked}"));
            Meet::Pass
        });
        let (addr, relay, _task) = Relay::start(&c.addr, Some(watcher)).await;
        let mut applier = Applier::connect(&addr, true).await.unwrap();
        applier.set_reaps(mode.parse().unwrap(), deadline_effect);
        let mut window = async |values: &[Value], from| {
            let mut items = unreceived(values, from);
            for item in &mut items {
                item.reply_resp3 = (item.slot != 3).then_some(false);
                item.watch_aborted = item.slot == 4;
            }
            sent.lock().unwrap().clear();
            let before = relay.data.load(Ordering::SeqCst);
            applier.apply_batch(&items).await.unwrap();
            assert_eq!(relay.data.load(Ordering::SeqCst) - before, 3, "{mode}");
            let sent = std::mem::take(&mut *sent.lock().unwrap());
            (sent.join("\n"), applier.reap_counts())
        };
        let look = |looks: &str| {
            let looks = if mode == "always" { "" } else { looks };
            format!("SET __vr:applied pending|{looks}SELECT 0").replace('|', "\n")
        };

        let (sent, counts) = window(&ready, 0).await;
        let mut want = vec![look(
            "SELECT 1|EVAL look 2 a b 1007|SELECT 3|EVAL look 2 k c 1007|",
        )];
        want.extend(sent_for(
            &[
                ("3", "-1 k 1001|SET k v|-1 k 1001"),
                ("1", "-1 a 1001|SET a 1 PXAT 1100|-1 a 1001"),
                ("3", "-2 c k 1003|MSET c 1 k 2|-2 c k 1003"),
                ("1", "=1 x 1004"),
            ],
            place,
        ));
        want.extend(["MULTI".into(), "EXEC".into()]);
        want.extend(sent_for(
            &[("1", "-2 a b 1006|RENAME a b|-2 a b 1006")],
            place,
        ));
        let tail = "MULTI|EXEC|SELECT 16|MSET __vr:applied 6 1007 __vr:verified 6 1007";
        want.extend(tail.split('|').map(String::from));
        assert_eq!(sent, want.join("\n"), "{mode}");
        let gone = if mode == "always" { 0 } else { 4 };
        assert_eq!(
            (counts.first, counts.windows_left_out, counts.look_keys),
            (gone, gone / 4, gone),
            "{mode}"
        );
        assert_eq!(counts.run, if mode == "always" { 9 } else { 1 }, "{mode}");

        let (sent, counts) = window(&due, 7).await;
        let mut want = vec![look(
            "SELECT 1|EVAL look 1 b 1100|SELECT 3|EVAL look 1 n 1100|",
        )];
        want.extend(sent_for(
            &[
                ("1", "=1 b 1050|INCR b|-1 b 1050"),
                ("3", "=1 n 1100|INCR n|-1 n 1100"),
            ],
            place,
        ));
        let tail = "SELECT 16|MSET __vr:applied 8 1100 __vr:verified 8 1100";
        want.extend(tail.split('|').map(String::from));
        assert_eq!(sent, want.join("\n"), "{mode}");
        assert_eq!(
            (counts.first, counts.windows_due),
            (gone, gone / 4),
            "{mode}"
        );
    }
}

/// one entry in a window of its own, and a window behind it whose first reaps may not all go: each mode
/// leaves the replies and the data of `always`
async fn keeps_its_first_reaps(front: Value, window: impl IntoIterator<Item = Value>) -> Modes {
    let mut modes = Modes::start().await;
    let mut log = vec![front];
    log.extend(window);
    let case = Case {
        name: String::new(),
        commands: Vec::new(),
        log,
        front: 1,
    };
    let [want, needed, audit] = modes.windows(&[case]).await.pop().unwrap();
    assert_eq!(needed, want, "needed");
    assert_eq!(audit, want, "audit");
    for node in [&modes.needed, &modes.audit] {
        let counts = node.applier.reap_counts();
        assert_eq!((counts.first, counts.findings), (0, 0));
        assert_eq!(counts.windows_left_out, 0);
    }
    modes
}

/// rule R3: the look asks for the end of the window and not for its beginning
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_key_that_ends_inside_the_window_keeps_the_first_reaps() {
    let window = [line("INCR n", 1001, 0), line("INCR k", 1010, 0)];
    let modes = keeps_its_first_reaps(line("SET k 5 PXAT 1005", 1000, 0), window).await;
    assert_eq!(modes.needed.applier.reap_counts().windows_due, 1);
}

/// rule R3: one key that the look names is enough
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_key_that_the_look_names_keeps_the_first_reaps() {
    let window = [line("INCR n", 1010, 0), line("INCR k", 1010, 0)];
    let modes = keeps_its_first_reaps(line("SET k 5 PXAT 1005", 1000, 0), window).await;
    assert_eq!(modes.needed.applier.reap_counts().windows_due, 1);
}

/// rule R3: what a command of the window makes due by its end, no look can see
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_deadline_that_ends_inside_its_window_keeps_the_first_reaps() {
    let window = [line("SET k 5 PXAT 1005", 1001, 0), line("INCR k", 1010, 0)];
    let modes = keeps_its_first_reaps(line("INCR n", 1000, 0), window).await;
    assert_eq!(modes.needed.applier.reap_counts().windows_command, 1);
}

/// rule R3: SWAPDB brings a due key of a database that no look asks for
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn an_unknown_effect_keeps_the_first_reaps() {
    let window = [
        line("SWAPDB 0 1", 1001, 0),
        line("INCR n", 1010, 0),
        line("INCR k", 1010, 0),
    ];
    let modes = keeps_its_first_reaps(line("SET k 5 PXAT 1005", 1000, 1), window).await;
    assert_eq!(modes.needed.applier.reap_counts().windows_command, 1);
}

/// rule R3: a window that declares more keys than a look may ask for says nothing about them
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn too_many_keys_for_a_look_keep_the_first_reaps() {
    let mut many = String::from("DEL");
    for n in 0..4096 {
        many += &format!(" f{n}");
    }
    let window = [line(&many, 1010, 0), line("INCR k", 1010, 0)];
    let modes = keeps_its_first_reaps(line("SET k 5 PXAT 1005", 1000, 0), window).await;
    let counts = modes.needed.applier.reap_counts();
    // the entry in front is alone in its window
    assert_eq!((counts.windows_not_asked, counts.look_keys), (2, 0));
}

/// passes on what an applier sends to `target`, but a script that fails in the place of each look
async fn refusing_looks(target: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (mut requests, mut sink) = listener.accept().await.unwrap().0.into_split();
        let (mut replies, mut server) = dial(&target).await.unwrap().into_split();
        tokio::spawn(async move { tokio::io::copy(&mut replies, &mut sink).await });
        let mut fails = BytesMut::new();
        let script = "return redis.error_reply('ERR no look')";
        encode::command(&mut fails, &["EVAL", script, "0"]);
        let mut unread = BytesMut::new();
        while requests.read_buf(&mut unread).await.unwrap() != 0 {
            while let Some((argv, used)) = parse_request(&unread).unwrap() {
                let request = unread.split_to(used);
                let request = if is_look(&argv) { &fails } else { &request };
                server.write_all(request).await.unwrap();
            }
        }
    });
    socket::front(addr)
}

/// decisions A9a: a look that the backend refuses changed nothing, and says nothing about the keys
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_refused_look_keeps_the_first_reaps() {
    let case = Case {
        name: String::new(),
        commands: Vec::new(),
        log: vec![
            line("SET k 5 PXAT 1005", 1000, 0),
            line("INCR n", 1010, 0),
            line("INCR k", 1010, 0),
        ],
        front: 1,
    };
    let want = Node::start("always").await.window(&case).await;
    for mode in ["needed", "audit"] {
        let mut node = Node::start(mode).await;
        let relay = refusing_looks(node.backend.addr.clone()).await;
        node.applier = Applier::connect(&relay, true).await.unwrap();
        node.applier
            .set_reaps(mode.parse().unwrap(), deadline_effect);
        assert_eq!(node.window(&case).await, want, "{mode}");
        let counts = node.applier.reap_counts();
        assert_eq!((counts.look_errors, counts.look_keys), (1, 2), "{mode}");
        assert_eq!((counts.windows_not_asked, counts.first), (2, 0), "{mode}");
    }
}

/// decisions A9 and A9a: a window with a look that is cut leaves a pending marker or one that names the
/// data exactly, and the recovery leaves the data of `always`
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_window_with_a_look_that_is_cut_leaves_a_pending_or_a_right_marker() {
    let case = Case {
        name: String::new(),
        commands: Vec::new(),
        log: vec![
            line("SET k v PXAT 9000", 1000, 0),
            line("INCR n", 1001, 0),
            line("APPEND k x", 1002, 0),
            line("RPUSH l a", 1003, 3),
            line("INCR n", 1004, 0),
        ],
        front: 1,
    };
    let want = Node::start("always").await.window(&case).await.digest;
    for mode in ["needed", "audit"] {
        let mut node = Node::start(mode).await;
        let addr = node.backend.addr.clone();
        let mut control = state_db(&addr).await;
        // the nth request that begins so, and whether it still runs
        for (stage, begin, nth, after) in [
            ("inside exchange 1", "EVAL local d={}", 1, false),
            ("after exchange 1", "MULTI", 1, false),
            ("inside exchange 2", "EXEC", 2, true),
            ("before exchange 3", "MSET", 1, false),
            ("after exchange 3", "MSET", 1, true),
        ] {
            let items = unreceived(&case.log, 0);
            let mut front = rebuilt(&addr).await;
            front.apply_batch(&items[..1]).await.unwrap();
            let mut seen = 0;
            let watcher = move |argv: &[Bytes]| {
                seen += usize::from(argv.join(&b" "[..]).starts_with(begin.as_bytes()));
                if seen == nth {
                    Meet::Cut { after }
                } else {
                    Meet::Pass
                }
            };
            let (relay, _, task) = Relay::start(&addr, Some(Box::new(watcher))).await;
            let mut applier = Applier::connect(&relay, true).await.unwrap();
            applier.set_reaps(mode.parse().unwrap(), deadline_effect);
            let error = applier.apply_batch(&items[1..]).await.unwrap_err();
            drop(applier);
            task.await.unwrap();

            let what = format!("{mode}, {stage}: {error}");
            let unsent =
                matches!(error, Error::Retryable { ref applied, .. } if applied.is_empty());
            assert_eq!(unsent, stage == "inside exchange 1", "{what}");
            let published = stage == "after exchange 3";
            let marker = if published { "4 1004" } else { "pending" };
            assert_eq!(receipts(&mut control).await.0, bulk(marker), "{what}");
            if published {
                let digest = command(&mut control, &["DEBUG", "DIGEST"]).await;
                assert_eq!(digest, want, "{what}");
            }

            let (mut next, rebuild) = Applier::inspect(&addr, true).await.unwrap();
            assert_eq!(rebuild.is_some(), !published, "{what}");
            if rebuild.is_some() {
                next.rebuild_backend().await.unwrap();
            }
            next.set_reaps(mode.parse().unwrap(), deadline_effect);
            next.apply_batch(&items).await.unwrap();
            assert_eq!(next.reap_counts().windows_left_out, u64::from(!published));
            let digest = command(&mut control, &["DEBUG", "DIGEST"]).await;
            assert_eq!(digest, want, "{what}");
            node.applier = next;
        }
    }
}

/// decisions P3 and A9a: a window without an entry above the marker asks nothing either
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_window_without_an_entry_has_no_look() {
    let c = backend();
    let log = [
        Value::Noop,
        Value::Noop,
        line("INCR n", 1001, 0),
        line("INCR k", 1002, 3),
        Value::Noop,
        line("INCR k", 1003, 3),
        line("INCR n", 1004, 0),
    ];
    let mut control = state_db(&c.addr).await;
    let mut digests = Vec::new();
    for mode in ["always", "needed", "audit"] {
        drop(rebuilt(&c.addr).await);
        let (watcher, sent) = record();
        let (addr, _, _task) = Relay::start(&c.addr, Some(watcher)).await;
        let mut applier = Applier::connect(&addr, true).await.unwrap();
        applier.set_reaps(mode.parse().unwrap(), deadline_effect);
        for (window, runs) in [
            (0..2, false),
            (1..4, true),
            (2..4, false),
            (4..5, false),
            (2..7, true),
            (0..7, false),
        ] {
            sent.lock().unwrap().clear();
            let items = unreceived(&log[window.clone()], window.start as Slot);
            applier.apply_batch(&items).await.unwrap();
            let sent = std::mem::take(&mut *sent.lock().unwrap());
            assert_eq!(!sent.is_empty(), runs, "{mode} {window:?}: {sent:?}");
        }
        let looks = if mode == "always" { 0 } else { 2 };
        assert_eq!(applier.reap_counts().windows_left_out, looks, "{mode}");
        for db in 0..16 {
            command(&mut control, &["SELECT", &db.to_string()]).await;
            let exists = command(&mut control, &["EXISTS", MARKER_KEY, "__vr:verified"]).await;
            assert_eq!(exists, ":0\r\n", "{mode}, database {db}");
        }
        digests.push(command(&mut control, &["DEBUG", "DIGEST"]).await);
    }
    assert!(digests.iter().all(|digest| *digest == digests[0]));
}

/// decisions A9b: a finding of a first reap changes nothing, and the next window is audited again
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_finding_in_a_window_leaves_the_data_of_always() {
    let mut modes = Modes::start().await;
    modes.list(no_deadline!("GETEX").1);
    let log = [
        line("SET k 5", 1000, 0),
        line("GETEX k PXAT 1005", 1001, 0),
        line("INCR k", 1010, 0),
        line("INCR k", 1011, 0),
        line("INCR n", 1012, 0),
    ];
    let mut seen = Vec::new();
    for node in [&mut modes.always, &mut modes.audit] {
        let mut replies = Vec::new();
        for window in [0..3, 3..5] {
            let mut items = unreceived(&log[window.clone()], window.start as Slot);
            for item in &mut items {
                item.reply_resp3 = Some(false);
            }
            let out = node.applier.apply_batch(&items).await.unwrap();
            replies.extend(out.into_iter().map(replies_of));
        }
        assert_eq!(node.applier.marker(), Some((4, 1012)));
        seen.push(node.seen(replies).await);
    }
    assert_eq!(seen[1], seen[0]);
    let counts = modes.audit.applier.reap_counts();
    assert_eq!((counts.findings, counts.windows_left_out), (1, 2));
    assert_eq!((counts.run, counts.audited, counts.first), (0, 10, 5));
}

/// decisions A9a: a window of suppressed replies keeps each reap, also those of an entry with a receiver
/// inside it. its bytes are the same in each mode, but for the client id in the names of its receipts
#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn a_window_of_suppressed_replies_has_the_same_bytes_in_each_mode() {
    let c = backend();
    let ts = 1_000;
    let received = transaction(
        ts,
        0,
        ["SET s v PXAT 9000", "RPUSH l e", "GET s"].map(|line| normalized(line, ts, 0)),
    );
    let mut log = silent_log(ts);
    log.insert(3, received);
    let mut rounds = Vec::new();
    // the first applier of a backend process also seeds its error counters, whatever its mode
    for mode in ["always", "always", "needed", "audit"] {
        // the entry with a receiver by itself, in a native window: what the mode does with it there
        let mut applier = rebuilt(&c.addr).await;
        applier.set_reaps(mode.parse().unwrap(), deadline_effect);
        let mut alone = unreceived(&log[3..4], 0);
        alone[0].reply_resp3 = Some(false);
        applier.apply_batch(&alone).await.unwrap();
        let counts = applier.reap_counts();
        let reaps = [counts.run, counts.left_out, counts.audited];
        let want = match mode {
            "always" => [4, 0, 0],
            "needed" => [1, 3, 0],
            _ => [1, 0, 3],
        };
        assert_eq!(reaps, want, "{mode}");

        drop(rebuilt(&c.addr).await);
        let sent = Arc::new(Mutex::new(Vec::new()));
        let lines = sent.clone();
        let watcher: Watcher = Box::new(move |argv: &[Bytes]| {
            lines.lock().unwrap().push(argv.to_vec());
            Meet::Pass
        });
        let (addr, _, _task) = Relay::start(&c.addr, Some(watcher)).await;
        let mut applier = Applier::connect(&addr, true).await.unwrap();
        applier.set_reaps(mode.parse().unwrap(), deadline_effect);
        let id = applier_id(&mut state_db(&c.addr).await).await;
        applier
            .apply_batch(&unreceived(&log[..1], 0))
            .await
            .unwrap();
        let native = applier.reap_counts();
        sent.lock().unwrap().clear();
        let mut items = unreceived(&log[1..], 1);
        items[2].reply_resp3 = Some(false);
        let out = applier.apply_batch(&items).await.unwrap();
        assert!(windows(&out).iter().all(|&first| first == 1), "{out:?}");
        assert_eq!(applier.reap_counts(), native, "{mode}");
        let token = format!("{id}-");
        let sent: Vec<String> = std::mem::take(&mut *sent.lock().unwrap())
            .iter()
            .flatten()
            .map(|word| word.escape_ascii().to_string().replace(&token, "ID-"))
            .collect();
        let reaps = sent.iter().filter(|word| word.contains("PEXPIRETIME"));
        println!("{mode}: {} words, {} reaps", sent.len(), reaps.count());
        rounds.push(sent);
    }
    let [_, always, needed, audit] = &rounds[..] else {
        unreachable!()
    };
    assert!(always.iter().any(|word| word.starts_with("ID-")));
    assert!(needed == always, "needed: {needed:?}\nalways: {always:?}");
    assert!(audit == always, "audit: {audit:?}\nalways: {always:?}");
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Profile {
    /// every command in three databases
    Mixed,
    /// the same, with new deadlines in database 0 only
    Cross,
    /// few new deadlines, and many commands that carry one to another key
    Moves,
}

/// a deadline before, at or just behind the clock of its entry, or far from it
fn deadline(rng: &mut Rng, ts: u64) -> i64 {
    let ts = ts as i64;
    match rng.below(8) {
        0 => 0,
        1 => -(rng.below(6) as i64),
        2 => ts,
        3 => ts + 1,
        4 => ts + rng.below(20) as i64,
        5 => ts - rng.below(20) as i64,
        6 => ts + 30 + rng.below(60) as i64,
        _ => ts + 1000 * (1 + rng.below(50) as i64),
    }
}

fn random_line(rng: &mut Rng, profile: Profile, ts: u64, db: u8) -> String {
    let at = deadline(rng, ts);
    let mut key = || format!("k{}", rng.below(12));
    let (a, b) = (key(), key());
    if profile == Profile::Moves {
        return match rng.below(40) {
            0..=9 => format!("RENAMENX {a} {b}"),
            10..=14 => format!("RENAME {a} {b}"),
            15..=19 => format!("COPY {a} {b} REPLACE"),
            20 => format!("DEL {a}"),
            21..=23 => format!("SETNX {a} 7"),
            24 => format!("EXISTS {a}"),
            25 => format!("SET {a} 5 PXAT {}", at.max(1)),
            _ => format!("INCR {a}"),
        };
    }
    let n = rng.below(9);
    let (other, few) = (rng.below(3), rng.below(4));
    let with_deadlines = profile == Profile::Mixed || db == 0;
    match rng.below(if with_deadlines { 58 } else { 38 }) {
        0..=4 => format!("SET {a} {n}"),
        5 => format!("MSET {a} 1 {b} 2"),
        6..=8 => format!("INCR {a}"),
        9 => format!("APPEND {a} x"),
        10 => format!("DEL {a} {b}"),
        11 => format!("GET {a}"),
        12 => format!("RENAME {a} {b}"),
        13 => format!("RENAMENX {a} {b}"),
        14 => format!("COPY {a} {b} REPLACE"),
        15 => format!("COPY {a} {b}"),
        16 => format!("COPY {a} {b} DB {other} REPLACE"),
        17 => format!("MOVE {a} {other}"),
        18 => format!("LPUSH l{few} a b"),
        19 => format!("LMOVE l{few} l{other} LEFT RIGHT"),
        20 => format!("LPOP l{few}"),
        21 => format!("SADD s{few} {n}"),
        22 => format!("SUNIONSTORE {a} s0 s1"),
        23 => format!("ZADD z{few} {n} m{other}"),
        24 => format!("ZPOPMIN z{few}"),
        25 => format!("HSET h{few} f{n} 1"),
        26 => format!("PERSIST {a}"),
        27 => format!("SETNX {a} 7"),
        28 => format!("GETSET {a} 8"),
        29 => format!("SET {a} 9 KEEPTTL"),
        30 => format!("EXISTS {a} {b}"),
        31 if n < 2 => format!("SWAPDB {few} {other}").replace("SWAPDB 3", "SWAPDB 0"),
        32 if n < 2 => "FLUSHDB".into(),
        31 | 32 => "DBSIZE".into(),
        33 => format!("PEXPIRETIME {a}"),
        34 => format!("INCREX {a}"),
        35 => format!("GETDEL {a}"),
        36 => format!("SPOP s{few}"),
        37 => format!("INCREX {a} PERSIST"),
        38..=39 => format!("SET {a} 5 PXAT {}", at.max(1)),
        40 => format!("SET {a} 5 PX {} NX", 1 + n),
        41 => format!("SET {a} 5 EX {} GET", 1 + few),
        42..=44 => format!("PEXPIREAT {a} {at}"),
        45 => format!("PEXPIREAT {a} {at} GT"),
        46 => format!("PEXPIRE {a} {n}"),
        47 => format!("EXPIRE {a} {other}"),
        48 => format!("EXPIREAT {a} -{other}"),
        49..=50 => format!("GETEX {a} PXAT {}", at.max(1)),
        51 => format!("GETEX {a} PERSIST"),
        52 => format!("PEXPIREAT l{few} {at}"),
        53 => format!("INCREX {a} EX {}", 1 + few),
        54 => format!("INCREX {a} PXAT {} ENX", at.max(1)),
        55 => format!("INCREX {a} PXAT {}", at.max(1)),
        56 => format!("MSETEX 2 {a} 1 {b} 2 PXAT {}", at.max(1)),
        _ => format!("PEXPIREAT s{few} {at}"),
    }
}

fn random_log(rng: &mut Rng, profile: Profile, len: usize) -> Vec<Value> {
    let mut now = 1_000_000;
    (0..len)
        .map(|_| {
            if rng.below(3) == 0 {
                now += rng.below(12);
            }
            // the clocks of the origins differ
            let ts = now - if rng.below(5) == 0 { rng.below(10) } else { 0 };
            let db = (rng.below(4) == 0) as u8 * (1 + rng.below(2)) as u8;
            match rng.below(40) {
                0 => return Value::Noop,
                1 => return entry(EntryKind::Barrier, 0, ts, 0, &[], &[]),
                2 => {
                    let key = format!("k{}", rng.below(12));
                    return entry(EntryKind::Reap, 0, ts, db, &[&key], &[]);
                }
                _ => {}
            }
            let transactional = rng.below(4) == 0;
            let count = if transactional { 1 + rng.below(6) } else { 1 };
            let lines: Vec<_> = (0..count)
                .map(|_| random_line(rng, profile, ts, db))
                .collect();
            let mut value = transaction(ts, db, lines.iter().map(|line| normalized(line, ts, db)));
            if let Value::Entry(e) = &mut value
                && !transactional
            {
                e.kind = EntryKind::Cmd;
            }
            value
        })
        .collect()
}

/// random logs in the three modes: equal replies for each slot, and equal data and deadlines at the end.
/// it is no proof that a wrong line of the list is found; the tests of the forms are
async fn differential(profile: Profile) {
    const ENTRIES: usize = 1_500;
    let seeds: u64 = std::env::var("VR_REAP_FUZZ_SEEDS").map_or(10, |n| n.parse().unwrap());
    let mut modes = Modes::start().await;
    let begin = std::time::Instant::now();
    for seed in 1..=seeds {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let log = random_log(&mut rng, profile, ENTRIES);
        let mut batches = Vec::new();
        let (mut at, mut rest) = (0, unreceived(&log, 0));
        for item in &mut rest {
            item.reply_resp3 = Some(rng.below(8) == 0);
            item.watch_aborted = rng.below(50) == 0;
        }
        while at < ENTRIES {
            // many small ones, because in a large one some command nearly always keeps the first reaps
            let most = 1 << rng.below(7);
            let size = 1 + rng.below(most);
            let end = ENTRIES.min(at + size as usize);
            batches.push(&rest[at..end]);
            at = end;
        }
        let run = async |node: &mut Node| {
            node.applier.rebuild_backend().await.unwrap();
            let mut replies = Vec::new();
            for batch in &batches {
                let out = node.applier.apply_batch(batch).await.unwrap();
                replies.extend(out.into_iter().map(replies_of));
            }
            node.seen(replies).await
        };
        let (want, left, checked) = tokio::join!(
            run(&mut modes.always),
            run(&mut modes.needed),
            run(&mut modes.audit)
        );
        for (mode, got) in [("needed", left), ("audit", checked)] {
            for (slot, (got, want)) in got.replies.iter().zip(&want.replies).enumerate() {
                assert_eq!(
                    got, want,
                    "{mode}, seed {seed}, slot {slot}: {:?}",
                    log[slot]
                );
            }
            assert_eq!(got, want, "{mode}, seed {seed}");
        }
    }
    let [all, left, checked] =
        [modes.always, modes.needed, modes.audit].map(|node| node.applier.reap_counts());
    println!(
        "{profile:?}: {seeds} seeds of {ENTRIES} entries in {:?}. {} of {} reaps left out, {} of them first ones, {} findings; {left:?}",
        begin.elapsed(),
        left.left_out,
        all.run,
        left.first,
        checked.findings
    );
    assert_eq!(left.run + left.left_out, all.run);
    assert_eq!((checked.run, checked.audited), (left.run, left.left_out));
    assert_eq!(checked.findings, 0);
    // 1,000 boundary and last ones and 500 first ones for the 40 seeds of a full run
    assert!(left.left_out - left.first > 25 * seeds, "{left:?}");
    assert!(left.first >= 13 * seeds, "{left:?}");
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn fuzz_mixed() {
    differential(Profile::Mixed).await;
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn fuzz_cross() {
    differential(Profile::Cross).await;
}

#[tokio::test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -- --ignored"]
async fn fuzz_moves() {
    differential(Profile::Moves).await;
}
