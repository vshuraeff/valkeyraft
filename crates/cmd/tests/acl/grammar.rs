//! the grammar of ACL rules at the origin against valkey 9.2.2 (docs/decisions.md B6)

use bytes::Bytes;
use valkeyraft_cmd::{acl::REDACTED, normalize, redact};

use super::acl_cases::{Case, OPEN, ROLE, ROLE_NAMES, USER, USER_NAME, USER_NAMES, Want};
use super::{Conn, Reply, Valkey, apply, argv, connect, enabled, start_private};

/// the texts of the refusals that depend on the stored roles and users
const STORED: [&str; 2] = [
    "The specified ACL role does not exist",
    "The password you are trying to remove from the user does not exist",
];

fn line<A: AsRef<[u8]>>(sub: &'static str, name: &[u8], rules: &[A]) -> Vec<Bytes> {
    let head = [b"ACL", sub.as_bytes(), name];
    head.into_iter()
        .chain(rules.iter().map(AsRef::as_ref))
        .map(Bytes::copy_from_slice)
        .collect()
}

/// the origin's answer
fn origin(line: &[Bytes]) -> Result<(), String> {
    normalize(line, 1, 1, 0).map(drop).map_err(|e| e.0)
}

/// the words of the user's line in ACL LIST behind its name, split as ACL LOAD splits a line
fn printed(admin: &mut Conn, user: &str) -> Vec<Vec<u8>> {
    let head = format!("user {user} ");
    let list = admin.call(&["ACL", "LIST"]);
    let line = list
        .items()
        .iter()
        .find_map(|line| match line {
            Reply::Bulk(Some(line)) => line.strip_prefix(head.as_bytes()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no line of {user}"));
    line.split(|&c| c == b' ').map(<[u8]>::to_vec).collect()
}

/// the container with a role r, and what one line does there
struct Check {
    admin: Conn,
    taken: usize,
    valkeys: usize,
    forms: usize,
    stored: usize,
}

impl Check {
    fn new(vk: &Valkey) -> Self {
        let mut admin = vk.conn();
        assert_eq!(admin.call(&["ACL", "SETROLE", "r", "+ping"]), ok());
        Self {
            admin,
            taken: 0,
            valkeys: 0,
            forms: 0,
            stored: 0,
        }
    }

    /// the origin and valkey say the same: one text for a refusal, and a line that both accept is
    /// printed in words that the origin accepts and that give the same user. a line with a form that
    /// only the origin refuses is accepted by valkey, and not printed
    fn line(&mut self, sub: &'static str, rules: &[Vec<u8>]) -> (Result<(), String>, Reply) {
        let line = line(sub, b"g", rules);
        let seen = format!(
            "{sub} {:?}",
            rules
                .iter()
                .map(|r| r.escape_ascii().to_string())
                .collect::<Vec<_>>()
        );
        let native = self
            .admin
            .try_call(&line)
            .unwrap_or_else(|| panic!("{seen} ends valkey; the origin says {:?}", origin(&line)));
        let answers = (origin(&line), native);
        match &answers {
            (Err(ours), Reply::Error(theirs)) if ours == theirs => self.valkeys += 1,
            (Err(ours), native) if ours.ends_with(" is not supported by ValkeyRaft") => {
                // valkey names the first rule it refuses, also one that the origin cannot judge
                assert!(
                    *native == ok() || stored(native),
                    "{seen}: {ours} / {native:?}"
                );
                self.forms += 1;
            }
            (ours, native) if stored(native) => {
                assert!(
                    ours.is_ok() || rules.len() > 1,
                    "{seen}: {ours:?} / {native:?}"
                );
                self.stored += 1;
            }
            (Ok(()), native) if *native == ok() => {
                self.reads_back(sub, &seen);
                self.taken += 1;
            }
            (ours, native) => panic!("{seen}: origin {ours:?}, valkey {native:?}"),
        }
        let del = if sub == "SETUSER" {
            "DELUSER"
        } else {
            "DELROLE"
        };
        self.admin.call(&["ACL", del, "g", "h"]);
        answers
    }

    fn reads_back(&mut self, sub: &str, seen: &str) {
        if sub == "SETROLE" {
            self.admin.call(&["ACL", "GETROLE", "g"]).items();
            return;
        }
        let words = printed(&mut self.admin, "g");
        // %RW~* is printed as ~*, which beside another pattern reads back as allkeys or not at all
        // (known, B6)
        let bare = |w: &Vec<u8>| w.strip_prefix(b"(").unwrap_or(w).to_vec();
        if words.windows(2).any(|w| {
            let pair = [bare(&w[0]), bare(&w[1])];
            pair.iter().all(|w| matches!(w[..], [b'~' | b'%', ..]))
                && pair.iter().any(|w| w == b"~*")
        }) {
            return;
        }
        let again = line("SETUSER", b"h", &words);
        assert_eq!(origin(&again), Ok(()), "{seen} printed {again:?}");
        assert_eq!(self.admin.call(&again), ok(), "{seen} printed {again:?}");
        assert_eq!(printed(&mut self.admin, "h"), words, "{seen}");
        assert_eq!(
            self.admin.call(&["ACL", "GETUSER", "h"]),
            self.admin.call(&["ACL", "GETUSER", "g"]),
            "{seen}"
        );
    }
}

fn ok() -> Reply {
    Reply::Status("OK".into())
}

#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn default_user_writes_match_valkey() {
    if !enabled() {
        return;
    }
    let native = start_private(&[]);
    let mapped = Valkey::start();
    let (mut admin, mut backend) = (connect(native.addr()), mapped.conn());
    // a separate administrator can observe the result after default loses its permissions
    assert_eq!(
        admin.call(&["ACL", "SETUSER", "ops", "on", "nopass", "+@all", "~*"]),
        ok()
    );
    assert_eq!(admin.call(&["AUTH", "ops", ""]), ok());
    assert_eq!(
        backend.call(&valkeyraft_cmd::acl::initial_users(None)[0]),
        ok()
    );
    let refused = Reply::Error("ERR The 'default' user cannot be removed".into());
    for (command, want) in [
        ("ACL SETUSER bob on", ok()),
        ("ACL DELUSER default", refused.clone()),
        ("ACL DELUSER bob default", refused.clone()),
        ("ACL DELUSER default bob", refused.clone()),
        ("ACL DELUSER bob default\0x", refused.clone()),
        ("ACL DELUSER bob\0x", Reply::Int(0)),
        ("ACL DELUSER bob", Reply::Int(1)),
        ("ACL SETUSER DEFAULT on", ok()),
        ("ACL DELUSER DEFAULT", Reply::Int(1)),
        ("ACL DELUSER default\0x", refused.clone()),
        ("ACL SETROLE reader +get", ok()),
        ("ACL SETUSER default role=reader", ok()),
        ("ACL SETROLE reader +set", ok()),
        (
            "ACL DELROLE reader",
            Reply::Error(
                "ERR Role 'reader' is assigned to one or more users. Remove it from them first."
                    .into(),
            ),
        ),
        ("ACL SETUSER default -@all", ok()),
        ("ACL SETUSER default off", ok()),
        ("ACL SETUSER default reset", ok()),
        ("ACL DELROLE reader", Reply::Int(1)),
    ] {
        let args = argv(command);
        assert_eq!(admin.call(&args), want, "{command}");
        let mapped = match normalize(&args, 1, 1, 0) {
            Ok(n) => apply(&mut backend, &n, 0).remove(0),
            Err(e) => Reply::Error(e.0),
        };
        assert_eq!(mapped, want, "{command}");
    }
    assert_eq!(admin.call(&["MULTI"]), ok());
    assert_eq!(
        admin.call(&["ACL", "DELUSER", "default"]),
        Reply::Status("QUEUED".into())
    );
    assert_eq!(admin.call(&["EXEC"]).items(), &[refused]);
}

fn stored(reply: &Reply) -> bool {
    matches!(reply, Reply::Error(e) if STORED.iter().any(|s| e.ends_with(s)))
}

/// the lines of the unit tests, answered by valkey: each text, each line that it takes and the origin
/// does not, the names
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn the_lines_of_the_unit_tests_are_valkeys() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut check = Check::new(&vk);
    let mut of = |sub: &'static str, (rules, want): &Case| {
        let rules: Vec<Vec<u8>> = rules.iter().map(|r| r.to_vec()).collect();
        let (ours, native) = check.line(sub, &rules);
        let as_wanted = match want {
            Want::Taken => ours.is_ok() && native == ok(),
            Want::Valkey(why) => ours.is_err() && native.text().ends_with(why),
            Want::Form(form) => ours.is_err_and(|e| e.contains(form)) && native == ok(),
            Want::Stored => ours.is_ok() && stored(&native),
        };
        assert!(as_wanted, "{sub} {rules:?}: {native:?}");
    };
    USER.iter().for_each(|case| of("SETUSER", case));
    ROLE.iter().for_each(|case| of("SETROLE", case));
    for (rules, _) in OPEN {
        for sub in ["SETUSER", "SETROLE"] {
            let line = line(sub, b"g", rules);
            let Err(ours) = origin(&line) else {
                panic!("{rules:?}")
            };
            assert_eq!(check.admin.call(&line), Reply::Error(ours));
        }
    }
    for name in USER_NAMES {
        let line = line("SETUSER", name, &["secret"]);
        assert_eq!(check.admin.call(&line), Reply::Error(USER_NAME.into()));
    }
    for (name, text) in ROLE_NAMES {
        let line = line("SETROLE", name, &["secret"]);
        assert_eq!(check.admin.call(&line), Reply::Error((*text).into()));
    }
    let categories = check.admin.call(&["ACL", "CAT"]);
    assert_eq!(categories.items().len(), 22);
    for category in categories.items() {
        let rule = format!("+@{}", category.text());
        assert_eq!(origin(&line("SETUSER", b"g", &[&rule])), Ok(()), "{rule}");
    }
    // every byte in a name
    for c in 0..=u8::MAX {
        for (sub, del) in [("SETUSER", "DELUSER"), ("SETROLE", "DELROLE")] {
            let name = [b'n', c, b'n'];
            let native = check.admin.call(&line(sub, &name, &["+ping"]));
            let ours = origin(&line(sub, &name, &["+ping"]));
            assert_eq!(
                ours.map_or_else(Reply::Error, |()| ok()),
                native,
                "{sub} {c}"
            );
            check.admin.call(&[b"ACL", del.as_bytes(), &name]);
        }
    }
}

/// generated lines, most of them one slip away from a valid one: a byte put in, left out or doubled, two
/// rules in one argument, one rule in two, an argument cut
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn generated_lines_get_valkeys_answer() {
    if !enabled() {
        return;
    }
    const LINES: usize = 12_000;
    const OF_USER: &[&str] = &[
        "on",
        "off",
        "nopass",
        "resetpass",
        "reset",
        "resetroles",
        "sanitize-payload",
        "skip-sanitize-payload",
        ">pw",
        "<pw",
        ">p w",
        "#",
        "!",
        "role=r",
        "role=r,r",
        "role=q",
        "clearselectors",
    ];
    const RULES: &[&str] = &[
        "allkeys",
        "~*",
        "resetkeys",
        "~k*",
        "~a>b",
        "%R~k",
        "%W~k",
        "%RW~*",
        "%R",
        "~",
        "allchannels",
        "&*",
        "resetchannels",
        "&ch",
        "&a<b",
        "alldbs",
        "resetdbs",
        "db=1",
        "db=1,2",
        "db=2147483648",
        "db=-1",
        "allcommands",
        "nocommands",
        "+@all",
        "-@all",
        "+@read",
        "-@write",
        "+get",
        "-get",
        "+config",
        "+config|get",
        "-config|get",
        "+config|x",
        "+sort|a",
        "+sort|key",
        "+get|b",
        "+select|0",
        "+get|a|b",
        "+config|get|x",
        "-sort|a",
        "word",
    ];
    const BYTES: &[u8] =
        b"\0\0 \t\n\r\x0b\x0c\"\"''\\\\()((|,~%&+-@=><#!*aRWx019\x01\x7f\x80\xc3\xff\xff";

    let vk = Valkey::start();
    let mut check = Check::new(&vk);
    let mut state = 0x0ac1_7c15_9e37_79b9_u64;
    let mut random = |below: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 33) as usize % below
    };
    for n in 0..LINES {
        let role = random(6) == 0;
        let mut rules: Vec<Vec<u8>> = Vec::new();
        for _ in 0..=random(3) {
            let plain = RULES[random(RULES.len())].as_bytes().to_vec();
            rules.push(match random(10) {
                0..4 => plain,
                4 | 5 if !role || random(4) == 0 => {
                    let rule = OF_USER[random(OF_USER.len())];
                    match rule {
                        "#" | "!" => format!("{rule}{}", "0123456789abcdef".repeat(4)).into_bytes(),
                        rule => rule.as_bytes().to_vec(),
                    }
                }
                _ => {
                    // a selector, its tokens plain, quoted or with an escaped byte
                    let mut text = b"(".to_vec();
                    for i in 0..random(4) {
                        if i > 0 {
                            text.push(b' ');
                        }
                        let token = RULES[random(RULES.len())];
                        text.extend(match random(6) {
                            0 => format!("\"{token}\"").into_bytes(),
                            1 => format!("'{token}'").into_bytes(),
                            2 => format!("\"{token}\\x{:02x}\"", BYTES[random(BYTES.len())])
                                .into_bytes(),
                            _ => token.as_bytes().to_vec(),
                        });
                    }
                    text.push(b')');
                    text
                }
            });
        }
        for _ in 0..random(3) {
            let j = random(rules.len());
            let at = random(rules[j].len() + 1);
            match random(8) {
                0..4 => rules[j].insert(at, BYTES[random(BYTES.len())]),
                4 => rules[j].truncate(at),
                5 if at < rules[j].len() => drop(rules[j].remove(at)),
                6 => {
                    let rest = rules[j].split_off(at);
                    rules.insert(j + 1, rest);
                }
                _ if j > 0 => {
                    let rest = rules.remove(j);
                    rules[j - 1].push(b' ');
                    rules[j - 1].extend(rest);
                }
                _ => rules[j].make_ascii_uppercase(),
            }
        }
        let _ = check.line(if role { "SETROLE" } else { "SETUSER" }, &rules);
        assert!(n + 1 < LINES || check.admin.call(&["PING"]) == Reply::Status("PONG".into()));
    }
    // the generator reaches every kind of answer
    eprintln!(
        "{} taken, {} refused by valkey, {} refused by the origin only, {} by the stored state",
        check.taken, check.valkeys, check.forms, check.stored
    );
    assert!(check.taken > LINES / 5 && check.valkeys > LINES / 5 && check.forms > LINES / 100);
}

/// why the origin refuses them: a user with such a rule ends the server at the first command that
/// prints it, or the print is refused
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn valkey_cannot_print_what_the_origin_refuses() {
    if !enabled() {
        return;
    }
    for rule in [
        &b"+sort|a b"[..],
        b"+sort|\"",
        b"+sort|\xff",
        b"(\"+sort|a\\x27b\")",
    ] {
        let vk = Valkey::start();
        let mut admin = vk.conn();
        let line = line("SETUSER", b"g", &[rule]);
        assert!(origin(&line).is_err());
        assert_eq!(admin.call(&line), ok());
        let seen = rule.escape_ascii();
        assert_eq!(admin.try_call(&["ACL", "GETUSER", "g"]), None, "{seen}");
    }
    let vk = Valkey::start();
    let mut admin = vk.conn();
    for rule in [
        &b"+sort|a "[..],
        b"(~a) +get)",
        b"(\"~a\\x27b\" +get)",
        b"(\"~a\\xffb\" +get)",
    ] {
        let seen = rule.escape_ascii().to_string();
        assert!(origin(&line("SETUSER", b"g", &[rule])).is_err());
        assert_eq!(admin.call(&line("SETUSER", b"g", &[rule])), ok());
        let given = admin.call(&["ACL", "GETUSER", "g"]);
        let words = printed(&mut admin, "g");
        let again = admin.call(&line("SETUSER", b"h", &words));
        assert!(
            again != ok() || admin.call(&["ACL", "GETUSER", "h"]) != given,
            "{seen}"
        );
        admin.call(&["ACL", "DELUSER", "g", "h"]);
    }
    // what valkey does not read it does not print
    for rule in [&b"on\0x"[..], b"(+get \"x)", b"(+get\xff)"] {
        assert_eq!(admin.call(&line("SETUSER", b"g", &[rule])), ok());
    }
    let words = printed(&mut admin, "g").concat();
    assert!(!words.contains(&b'x') && !words.contains(&0xff));
}

/// the refusals that stay with the backend, because they depend on an earlier call
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn the_stored_state_is_valkeys() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut admin = vk.conn();
    assert_eq!(admin.call(&["ACL", "SETUSER", "vr:g", "~*", "&*"]), ok());
    for (rule, why) in [
        (
            "~a",
            "Try 'resetkeys' to start with an empty list of patterns",
        ),
        (
            "&a",
            "Try 'resetchannels' to start with an empty list of channels",
        ),
        ("role=nosuch", STORED[0]),
        ("<secret", STORED[1]),
    ] {
        // nothing in the ordered line is unknown to the grammar, and a password is only its hash
        let n = normalize(&line("SETUSER", b"g", &[rule]), 1, 1, 0).expect("ordered");
        assert!(
            !n.cmds[0]
                .iter()
                .any(|a| a.windows(6).any(|w| w == b"secret"))
        );
        let Reply::Error(e) = admin.call(&n.cmds[0]) else {
            panic!("{rule} was accepted")
        };
        assert!(e.ends_with(why), "{e}");
    }
}

/// the backend is asked ACL DRYRUN without the secrets of the checked command. valkey looks at an
/// argument when a first-argument rule, a key or a channel can decide: none of the masked ones is
/// such an argument. AUTH and HELLO need no right at all (CMD_NO_AUTH), a subcommand takes no
/// first-argument rule, and neither has a key or a channel; the sign-in of MIGRATE is behind its first
/// argument and is no key; a helper of the proxy has its keys in front of what is masked
#[test]
#[ignore = "needs docker: VR_VALKEY_TEST=1 cargo test -p valkeyraft-cmd -- --ignored"]
fn dryrun_answers_the_same_without_the_secrets() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut admin = vk.conn();
    let users: [&[&str]; 17] = [
        &["-@all"],
        &["+@all", "-auth", "-hello", "-acl"],
        &["+auth|label"],
        &["+auth|other"],
        &["+hello|3"],
        &["+hello|label"],
        &["+acl|setuser"],
        &["+acl|setrole", "+acl|dryrun"],
        &["+acl"],
        &["+@all", "~label", "&label"],
        &["+rpush|__vr:acl:log", "~*"],
        &["+rpush|label", "~*"],
        &["+rpush", "~__vr:acl:log"],
        &["+rpush", "~label", "resetdbs"],
        &["+migrate|h", "~label"],
        &["+config|set", "+command|getkeys", "~*"],
        &["+eval", "~label"],
    ];
    let asked: [&[&str]; 31] = [
        &["AUTH", "label"],
        &["AUTH", "other", "label"],
        &["AUTH", "other", "label", "more"],
        &["HELLO"],
        &["HELLO", "3"],
        &["HELLO", "3", "AUTH", "other", "label"],
        &["HELLO", "AUTH", "label", "label"],
        &["ACL", "SETUSER", "label"],
        &["ACL", "SETUSER", "label x", "label"],
        &["ACL", "SETUSER", "x>label", ">label", "label", "~k"],
        &["ACL", "SETROLE", "x", "(+get", "label"],
        &["ACL", "DRYRUN", "other", "AUTH", "label"],
        &["ACL", "DRYRUN", "other", "ACL", "SETUSER", "x", "label"],
        &[
            "ACL", "DRYRUN", "other", "ACL", "DRYRUN", "other", "AUTH", "label",
        ],
        &["RPUSH", "__vr:acl:log", "label"],
        &["RPUSH", "__vr:acl:log"],
        &["RPUSH", "label", "__vr:acl:log", "label"],
        &["ACL", "DELUSER", ">label", "x"],
        &["COMMAND", "GETKEYS", "AUTH", "label"],
        &["CONFIG", "SET", "maxmemory", "label", "dir", "label"],
        &["MIGRATE", "h", "1", "label", "0", "10"],
        &["MIGRATE", "h", "1", "label", "0", "10", "AUTH", "label"],
        &[
            "MIGRATE", "h", "1", "", "0", "10", "AUTH2", "x", "label", "KEYS", "label",
        ],
        // the password is no option, and a key after KEYS is no password
        &[
            "MIGRATE", "h", "1", "", "0", "10", "AUTH", "KEYS", "KEYS", "label",
        ],
        &[
            "MIGRATE", "h", "1", "", "0", "10", "AUTH", "x", "KEYS", "label", "AUTH", "k",
        ],
        // the helper of SPOP, which has one key and its candidates behind the count, and a client's
        // script that begins like it and has a key in their place
        &[
            "EVAL",
            "--vrspop2\nreturn 1",
            "1",
            "label",
            "7",
            "2",
            "label",
            "x",
        ],
        &[
            "EVAL",
            "--vrspop2\nreturn 1",
            "4",
            "label",
            "label",
            "label",
            "label",
        ],
        // a helper as the applier wraps it, with the key of its receipts behind the helper's
        &[
            "EVAL",
            "return 1",
            "2",
            "label",
            "__vr:apply-evidence",
            "label",
            "x",
        ],
        // valkey has no such command or subcommand
        &["label", "label"],
        &["CONFIG", "label", "label"],
        &["ACL", "DRYRUN", "other", "label", "label"],
    ];
    let mut answers = std::collections::BTreeSet::new();
    let mut masked = 0;
    for rules in users {
        let mut setuser = line("SETUSER", b"u", &["reset"]);
        setuser.extend(rules.iter().map(|r| Bytes::from(*r)));
        assert_eq!(admin.call(&setuser), ok(), "{rules:?}");
        for command in asked {
            let given = line("DRYRUN", b"u", command);
            let mut sent = redact(&given);
            masked += usize::from(sent.iter().any(|a| a.ends_with(REDACTED)));
            // the proxy sends the name of the checked command as it is, for the text of an error
            sent[3] = given[3].clone();
            let native = admin.call(&given);
            assert_eq!(admin.call(&sent), native, "{rules:?} {command:?}");
            answers.insert(native.text());
        }
    }
    assert_eq!(masked, 17 * 24);
    // allowed, refused for the command, the key and the database, a wrong number of arguments and an
    // unknown command
    for part in [
        "OK",
        "run the '",
        "' key",
        "access database",
        "wrong number",
        "Command 'label' not found",
        "Command 'CONFIG' not found",
    ] {
        assert!(
            answers.iter().any(|a| a.contains(part)),
            "{part}: {answers:?}"
        );
    }
    // the rows would show a difference: masked as a first argument or as a key, the answer changes
    for rules in [["+rpush|label", "~*"], ["+rpush", "~label"]] {
        admin.call(&line("SETUSER", b"u", &["reset", rules[0], rules[1]]));
        let mut asked = line("DRYRUN", b"u", &["RPUSH", "label", "x"]);
        assert_eq!(admin.call(&asked), ok());
        asked[4] = Bytes::from_static(REDACTED);
        assert_ne!(admin.call(&asked), ok(), "{rules:?}");
    }
}
