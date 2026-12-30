use valkeyraft_resp::parse_request;

use super::*;
use crate::{RejectKind, route_queued};

fn argv(s: &[&str]) -> Vec<Bytes> {
    s.iter()
        .map(|a| Bytes::copy_from_slice(a.as_bytes()))
        .collect()
}

fn words(s: &str) -> Vec<Bytes> {
    argv(&s.split(' ').collect::<Vec<_>>())
}

fn strs(v: &[Bytes]) -> Vec<String> {
    v.iter()
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .collect()
}

const EMPTY_HASH: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[test]
fn password_hash_is_sha256_lowercase_hex() {
    assert_eq!(password_hash(b""), EMPTY_HASH);
    assert_eq!(
        password_hash(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn the_entry_size_check_counts_the_hashed_rules_and_preserves_errors() {
    let mut args = words("ACL SETUSER fixture >first");
    assert!(!exceeds_entry_limit(&args, 256).unwrap());
    args.push(Bytes::from_static(b"<second"));
    assert!(exceeds_entry_limit(&args, 256).unwrap());
    args.push(Bytes::from_static(b"malformed"));
    assert_eq!(
        exceeds_entry_limit(&args, 256).unwrap_err(),
        crate::normalize(&args, 0, 0, 0).unwrap_err()
    );
}

#[test]
fn setuser_hashes_passwords_and_appends_to_the_log() {
    let (set, unset) = (format!("#{EMPTY_HASH}"), format!("!{EMPTY_HASH}"));
    let rules = [
        "ACL",
        "setuser",
        "alice",
        "reset",
        "on",
        ">pa ss",
        ">>x",
        "<old one",
        ">",
        &set,
        &unset,
        "~k*",
        "(~x* +set)",
        "+get",
    ];
    let n = crate::normalize(&argv(&rules), 1, 2, 5).unwrap();
    let cmd = strs(&n.cmds[0]);
    assert_eq!(
        cmd,
        [
            "ACL".to_string(),
            "SETUSER".into(),
            "vr:alice".into(),
            "reset".into(),
            "on".into(),
            format!("#{}", password_hash(b"pa ss")),
            format!("#{}", password_hash(b">x")),
            format!("!{}", password_hash(b"old one")),
            format!("#{EMPTY_HASH}"),
            set,
            unset,
            "~k*".into(),
            "(~x* +set)".into(),
            "+get".into(),
        ]
    );
    for plain in ["pa ss", ">x", "old one"] {
        assert!(
            n.cmds
                .iter()
                .flatten()
                .all(|a| !a.windows(plain.len()).any(|w| w == plain.as_bytes())),
            "a plaintext password reached the entry"
        );
    }
    assert_eq!(strs(&n.cmds[1]), ["SELECT", "16"]);
    assert_eq!(strs(&n.cmds[2])[..2], ["RPUSH", ACL_LOG_KEY]);
    let (logged, used) = parse_request(&n.cmds[2][2]).unwrap().unwrap();
    assert_eq!(used, n.cmds[2][2].len());
    assert_eq!(logged, n.cmds[0], "the log holds the backend command");
    assert_eq!(strs(&n.cmds[3]), ["SELECT", "5"]);
    assert_eq!(n.reply, ReplyPick::Index(0));
    assert!(n.keys.is_empty() && !n.blind_ok);
}

#[test]
fn deluser_maps_every_name() {
    let mut names = words("acl DELUSER DEFAULT bob");
    names.push(Bytes::from_static(b"DEFAULT\0\xff"));
    let n = crate::normalize(&names, 1, 2, 0).unwrap();
    assert_eq!(&n.cmds[0][..4], words("ACL DELUSER vr:DEFAULT vr:bob"));
    assert_eq!(&n.cmds[0][4][..], b"vr:DEFAULT\0\xff");
    let (logged, _) = parse_request(&n.cmds[2][2]).unwrap().unwrap();
    assert_eq!(logged, n.cmds[0]);
    assert_eq!(strs(&n.cmds[3]), ["SELECT", "0"]);
}

#[test]
fn acl_routes() {
    for s in [
        "acl setuser u on",
        "ACL SetUser u",
        "acl deluser u v",
        "acl setrole r +get",
        "acl delrole r",
    ] {
        assert_eq!(route(&words(s)), Route::Write, "{s}");
        assert_eq!(route_queued(&words(s)), Route::Write, "{s}");
    }
    for (s, sub) in [
        ("acl cat", AclSub::Cat),
        ("acl cat string", AclSub::Cat),
        ("acl dryrun u get k", AclSub::DryRun),
        ("acl genpass", AclSub::GenPass),
        ("acl getuser u", AclSub::GetUser),
        ("acl help", AclSub::Help),
        ("acl list", AclSub::List),
        ("acl log", AclSub::Log),
        ("acl log reset", AclSub::Log),
        ("acl users", AclSub::Users),
        ("acl whoami", AclSub::WhoAmI),
        ("acl getrole r", AclSub::GetRole),
        ("acl roles", AclSub::Roles),
        ("acl digest", AclSub::Digest),
    ] {
        assert_eq!(route(&words(s)), Route::Local(LocalCmd::Acl(sub)), "{s}");
    }
    assert_eq!(route(&words("auth p")), Route::Local(LocalCmd::Auth));
    assert_eq!(route(&words("auth u p")), Route::Local(LocalCmd::Auth));
    assert_eq!(
        route(&words("hello 3 auth u p setname n")),
        Route::Local(LocalCmd::Hello)
    );
    for s in ["acl load", "acl save"] {
        let Route::Reject(r) = route(&words(s)) else {
            panic!("{s}")
        };
        assert_eq!(r.reason, RejectKind::ByDesign, "{s}");
    }
    let Route::Reject(r) = route(&words("acl getuser")) else {
        panic!("arity")
    };
    assert_eq!(
        r.message,
        "ERR wrong number of arguments for 'acl|getuser' command"
    );
}

#[test]
fn backend_reads_are_the_mapped_acl_reads() {
    for s in [
        "acl getuser vr:u",
        "acl list",
        "acl users",
        "acl cat",
        "acl genpass 64",
        "acl dryrun vr:u set k v",
        "acl help",
        "get k",
    ] {
        assert!(backend_read(&words(s)), "{s}");
    }
    for s in [
        "acl whoami",
        "acl log",
        "acl setuser vr:u on",
        "acl deluser vr:u",
        "auth p",
        "set k v",
        "ping",
    ] {
        assert!(!backend_read(&words(s)), "{s}");
    }
}

#[test]
fn initial_user_is_default_with_all_permissions() {
    assert_eq!(
        strs(&initial_users(None)[0]),
        [
            "ACL",
            "SETUSER",
            "vr:default",
            "on",
            "nopass",
            "~*",
            "&*",
            "+@all"
        ]
    );
    assert_eq!(
        strs(&initial_users(Some(EMPTY_HASH))[0])[4],
        format!("#{EMPTY_HASH}")
    );
}

/// a client's command, which the origin takes: the entry holds the initial user behind a `reset`
#[test]
fn a_recovery_is_the_initial_user_behind_a_reset() {
    for hash in [None, Some(EMPTY_HASH)] {
        let entry = crate::normalize(&recovery(hash), 1, 2, 0).unwrap();
        let mut initial = initial_users(hash).remove(0);
        initial.insert(3, Bytes::from_static(b"reset"));
        assert_eq!(entry.cmds[0], initial);
        let shown = strs(&redact(&recovery(hash))).join(" ");
        assert_eq!(hash.is_some(), shown.contains("(redacted)"));
        assert!(!shown.contains(EMPTY_HASH));
    }
}

#[test]
fn user_names_map_both_ways() {
    assert_eq!(backend_user(b"alice"), "vr:alice");
    assert_eq!(client_user(b"vr:alice"), Some(b"alice".as_slice()));
    assert_eq!(client_user(b"vr:"), Some(b"".as_slice()));
    assert_eq!(client_user(b"default"), None);
}

#[test]
fn redaction() {
    let cases: &[(&[&str], &[&str])] = &[
        (&["AUTH", "pw"], &["AUTH", "(redacted)"]),
        (&["auth", "u", "pw"], &["auth", "(redacted)", "(redacted)"]),
        (
            &["auth", "u", "pw", "x"],
            &["auth", "(redacted)", "(redacted)", "(redacted)"],
        ),
        (
            &["HELLO", "3", "AUTH", "u", "pw", "SETNAME", "n"],
            &[
                "HELLO",
                "3",
                "AUTH",
                "(redacted)",
                "(redacted)",
                "SETNAME",
                "n",
            ],
        ),
        (
            &["hello", "3", "auth", "u"],
            &["hello", "3", "auth", "(redacted)"],
        ),
        (
            &["hello", "3", "setname", "n"],
            &["hello", "3", "setname", "n"],
        ),
        (
            &[
                "acl", "SETUSER", "u", "on", ">a b", "<c", "#h", "!h", "~k*", "+get",
            ],
            &[
                "acl",
                "SETUSER",
                "u",
                "on",
                "(redacted)",
                "(redacted)",
                "(redacted)",
                "(redacted)",
                "~k*",
                "+get",
            ],
        ),
        (
            &["ACL", "DRYRUN", "u", "auth", "x", "y"],
            &["ACL", "DRYRUN", "u", "auth", "(redacted)", "(redacted)"],
        ),
        (
            &["acl", "dryrun", "u", "acl", "setuser", "v", ">p"],
            &["acl", "dryrun", "u", "acl", "setuser", "v", "(redacted)"],
        ),
        (
            &["RPUSH", "__vr:acl:log", "*3..."],
            &["RPUSH", "__vr:acl:log", "(redacted)"],
        ),
        (&["acl", "deluser", "u"], &["acl", "deluser", "u"]),
        // a hash inside a selector, and a selector valkey cannot split
        (
            &[
                "acl",
                "setuser",
                "u",
                "(#h ~k*)",
                "(!h)",
                "(~a* \"!h\")",
                "(~a#b)",
            ],
            &[
                "acl",
                "setuser",
                "u",
                "(redacted)",
                "(redacted)",
                "(redacted)",
                "(~a#b)",
            ],
        ),
        (
            &[
                "acl",
                "setrole",
                "r",
                "(+get \"\\x3epw\")",
                "%R>pw",
                "(+get \">pw)",
            ],
            &[
                "acl",
                "setrole",
                "r",
                "(redacted)",
                "(redacted)",
                "(redacted)",
            ],
        ),
        (
            &[
                "ACL",
                "SETUSER",
                "u",
                "(+get >pw)",
                "on >pw",
                "on>pw",
                "~a>b",
            ],
            &[
                "ACL",
                "SETUSER",
                "u",
                "(redacted)",
                "(redacted)",
                "(redacted)",
                "~a>b",
            ],
        ),
        (
            &["acl", "setrole", "r", ">pw", "(~k* <pw)", "+get"],
            &["acl", "setrole", "r", "(redacted)", "(redacted)", "+get"],
        ),
        // a selector valkey merges over several arguments is judged whole, every
        // argument of a secret one hidden; an unclosed one hides everything from its start
        (
            &["acl", "setuser", "u", "on", "(+get", "\"\\x3epw\")", "~k*"],
            &[
                "acl",
                "setuser",
                "u",
                "on",
                "(redacted)",
                "(redacted)",
                "~k*",
            ],
        ),
        (
            &["acl", "setrole", "r", "(+get", "#h)", "(+set", "~k*)"],
            &[
                "acl",
                "setrole",
                "r",
                "(redacted)",
                "(redacted)",
                "(+set",
                "~k*)",
            ],
        ),
        (
            &["acl", "setuser", "u", "#h", "+get", "(~k*", "x"],
            &[
                "acl",
                "setuser",
                "u",
                "(redacted)",
                "+get",
                "(redacted)",
                "(redacted)",
            ],
        ),
        (
            &["acl", "setuser", "u", "(+get", "\"\\x3epw\"\0)", "+set"],
            &["acl", "setuser", "u", "(redacted)", "(redacted)", "+set"],
        ),
        (&["set", "k", ">v"], &["set", "k", ">v"]),
        (&["rpush", "l", "x"], &["rpush", "l", "x"]),
        (
            &["CONFIG", "SET", "option-one", "one", "option-two", "two"],
            &[
                "CONFIG",
                "SET",
                "option-one",
                "(redacted)",
                "option-two",
                "(redacted)",
            ],
        ),
        (
            &[
                "MIGRATE", "host", "9", "", "0", "10", "aUtH2", "user", "value", "KEYS", "AUTH",
                "key",
            ],
            &[
                "MIGRATE",
                "host",
                "9",
                "",
                "0",
                "10",
                "aUtH2",
                "(redacted)",
                "(redacted)",
                "KEYS",
                "AUTH",
                "key",
            ],
        ),
        (
            &[
                "MIGRATE", "host", "9", "key", "0", "10", "AUTH", "value", "REPLACE",
            ],
            &[
                "MIGRATE",
                "host",
                "9",
                "key",
                "0",
                "10",
                "AUTH",
                "(redacted)",
                "REPLACE",
            ],
        ),
        // a command that another one asks about, also one that valkey does not have
        (
            &["ACL", "DRYRUN", "u>pw", "GET", "k"],
            &["ACL", "DRYRUN", "u(redacted)", "GET", "k"],
        ),
        (
            &["ACL", "DRYRUN", "u", "ACL", "DRYRUN", ">pw"],
            &["ACL", "DRYRUN", "u", "ACL", "DRYRUN", "(redacted)"],
        ),
        (
            &["ACL", "DRYRUN", "u", "pw", "x"],
            &["ACL", "DRYRUN", "u", "(redacted)", "(redacted)"],
        ),
        (
            &["ACL", "DRYRUN", "u", "CLIENT", "pw"],
            &["ACL", "DRYRUN", "u", "(redacted)", "(redacted)"],
        ),
        (
            &["command", "GETKEYS", "auth", "pw"],
            &["command", "GETKEYS", "auth", "(redacted)"],
        ),
        (
            &["COMMAND", "getkeysandflags", "SCRIPT", "pw"],
            &["COMMAND", "getkeysandflags", "(redacted)", "(redacted)"],
        ),
        (
            &["acl", "dryrun", "u", "command", "getkeys", "auth", "pw"],
            &[
                "acl",
                "dryrun",
                "u",
                "command",
                "getkeys",
                "auth",
                "(redacted)",
            ],
        ),
    ];
    for (input, want) in cases {
        assert_eq!(strs(&redact(&argv(input))), *want, "{input:?}");
    }
    assert!(redact(&[]).is_empty());
    // the normalised entry of another node is redacted as well
    let n = crate::normalize(&words("acl setuser u >secret"), 1, 2, 0).unwrap();
    for cmd in &n.cmds {
        assert!(
            redact(cmd)
                .iter()
                .all(|a| !a.starts_with(b"#") && !a.starts_with(b"*")),
            "{:?}",
            strs(&redact(cmd))
        );
    }
}

/// a name can hold a password whose blank is missing: it is shown up to its first angle bracket, and
/// not at all when it begins like a hash or valkey refuses it. the ordered command keeps the name
#[test]
fn a_name_is_shown_up_to_an_angle_bracket() {
    for (sub, name, shown) in [
        ("setuser", "bob>label", "bob(redacted)"),
        ("SETUSER", "vr:bob<label>x", "vr:bob(redacted)"),
        ("setuser", ">label", "(redacted)"),
        ("setuser", "bob>label x", "(redacted)"),
        ("setuser", "bob", "bob"),
        ("setrole", "reader>label", "reader(redacted)"),
        ("setrole", "reader,>label", "(redacted)"),
        ("setuser", "#label", "(redacted)"),
        ("setuser", "vr:!label", "(redacted)"),
        ("deluser", "bob>label", "bob(redacted)"),
        ("GETUSER", "<label", "(redacted)"),
        ("getuser", "bob label", "(redacted)"),
        ("getuser", "reader,label", "reader,label"),
        ("DELROLE", "reader,label", "(redacted)"),
        ("getrole", "reader<label", "reader(redacted)"),
    ] {
        let line = argv(&["acl", sub, name, "+get"]);
        assert_eq!(strs(&redact(&line)), ["acl", sub, shown, "+get"]);
        let asked = [argv(&["ACL", "DRYRUN", "u"]), line].concat();
        assert_eq!(strs(&redact(&asked)[3..]), ["acl", sub, shown, "+get"]);
    }
    let n = crate::normalize(&argv(&["acl", "setuser", "bob>label", "on"]), 1, 2, 0).unwrap();
    assert_eq!(strs(&n.cmds[0])[2], "vr:bob>label");
}

/// the longest request a client can send (MAX_ARGS of crates/resp), in the shapes that invite a second
/// pass for each argument: the work grows with its length and the stack does not. the short line comes
/// first, because a call for each DRYRUN ends there, before it copies a million arguments each time
#[test]
fn the_longest_request_is_redacted_in_one_pass() {
    let lines: [(&[&str], &str, &[&str]); 5] = [
        (&[], "ACL DRYRUN u", &["AUTH", "label"]),
        (&["ACL", "SETUSER", "u"], "~k", &["label"]),
        (&["ACL", "SETUSER", "u", "(+get"], "~k", &["label"]),
        (&["ACL", "SETUSER", "u", "(+get"], "~k", &["label)"]),
        (&["HELLO", "3"], "AUTH", &["label"]),
    ];
    for args in [1 << 14, 1 << 20] {
        for (head, repeated, tail) in lines {
            let mut line = argv(head);
            let body = words(repeated);
            while line.len() + body.len() + tail.len() <= args {
                line.extend_from_slice(&body);
            }
            line.extend(argv(tail));
            let start = std::time::Instant::now();
            let shown = redact(&line);
            assert!(start.elapsed().as_secs() < 60, "{head:?} {repeated}");
            assert_eq!(shown.len(), line.len());
            assert_eq!(shown.last().unwrap(), REDACTED, "{head:?} {repeated}");
        }
    }
}

#[test]
fn dryrun_texts_become_noperm_texts() {
    let cases = [
        (
            "User vr:rest has no permissions to run the 'config|get' command",
            DenialReason::Command,
            "config|get",
            "NOPERM User rest has no permissions to run the 'config|get' command",
        ),
        (
            "User vr:rest has no permissions to access the 'x 1' key",
            DenialReason::Key,
            "x 1",
            "NOPERM No permissions to access a key",
        ),
        (
            "User vr:c has no permissions to access the 'zz' channel",
            DenialReason::Channel,
            "zz",
            "NOPERM No permissions to access a channel",
        ),
        // probe 9.2.2: an index for SELECT, MOVE, COPY DB and SWAPDB, the command for FLUSHALL,
        // and the ACL LOG object is that index or the lowercase command
        (
            "User vr:d has no permissions to access database 1",
            DenialReason::Database,
            "1",
            "NOPERM No permissions to access database",
        ),
        (
            "User vr:d has no permissions to access database FLUSHALL",
            DenialReason::Database,
            "flushall",
            "NOPERM No permissions to access database",
        ),
    ];
    for (text, reason, object, noperm_text) in cases {
        let d = dryrun_denial(text.as_bytes()).expect(text);
        assert_eq!((d.reason, d.object.as_ref()), (reason, object.as_bytes()));
        let user = if reason == DenialReason::Command {
            "rest"
        } else {
            "x"
        };
        assert_eq!(noperm(user.as_bytes(), &d), noperm_text);
    }
    for other in [
        "OK",
        "ERR User 'vr:x' not found",
        "User vr:x has no permissions to fly",
    ] {
        assert_eq!(dryrun_denial(other.as_bytes()), None, "{other}");
    }
}

#[test]
fn roles_are_ordered_writes_with_unmapped_names() {
    let n = crate::normalize(&words("acl SETROLE reader +get ~r*"), 1, 2, 4).unwrap();
    assert_eq!(
        strs(&n.cmds[0]),
        [
            "ACL".to_string(),
            "SETROLE".into(),
            "reader".into(),
            "+get".into(),
            "~r*".into(),
        ]
    );
    let (logged, _) = parse_request(&n.cmds[2][2]).unwrap().unwrap();
    assert_eq!(logged, n.cmds[0], "the log holds the backend command");
    assert_eq!(strs(&n.cmds[3]), ["SELECT", "4"]);
    let n = crate::normalize(&words("acl delrole a b"), 1, 2, 0).unwrap();
    assert_eq!(strs(&n.cmds[0]), ["ACL", "DELROLE", "a", "b"]);
    // a role is assigned with the role= rule of a user, unmapped (probe 9.2.2)
    let n = crate::normalize(&words("acl setuser u role=reader"), 1, 2, 0).unwrap();
    assert_eq!(strs(&n.cmds[0]), ["ACL", "SETUSER", "vr:u", "role=reader"]);
}

#[test]
fn exec_noperm_texts_are_valkeys() {
    let prefix = "NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: ";
    for (reason, why) in [
        (
            DenialReason::Command,
            "no permission to execute the command or subcommand",
        ),
        (
            DenialReason::Key,
            "no permission to touch the specified keys",
        ),
        (
            DenialReason::Channel,
            "no permission to access one of the channels used as arguments",
        ),
        (DenialReason::Database, "no permission"),
    ] {
        assert_eq!(exec_noperm(reason), format!("{prefix}{why}"));
    }
}

/// probe S1 on 9.2.2: SORT refuses a BY pattern with '*' and any GET for a user without full key
/// access, at the first such option
#[test]
fn sort_options_that_read_other_keys() {
    const BY: &str = "ERR BY option of SORT denied due to insufficient ACL permissions.";
    const GET: &str = "ERR GET option of SORT denied due to insufficient ACL permissions.";
    for (s, want) in [
        ("SORT alist BY nosort GET b*", Some(GET)),
        ("SORT alist GET b*", Some(GET)),
        ("sort_ro alist BY nosort GET b*", Some(GET)),
        ("SORT alist BY wb*", Some(BY)),
        ("SORT alist BY wb* GET #", Some(BY)),
        ("SORT alist BY nosort GET #", Some(GET)),
        ("SORT alist LIMIT 0 1 ALPHA DESC GET b*->f", Some(GET)),
        ("SORT alist STORE dst BY w*", Some(BY)),
        ("SORT alist", None),
        ("SORT alist BY nosort", None),
        ("SORT alist ALPHA LIMIT 0 2", None),
        ("SORT alist BOGUS GET b*", None),
        ("SORT_RO alist STORE dst GET b*", None),
        // probe 2: valkey reads LIMIT's integers (string2ll) before a later BY or GET
        ("SORT alist LIMIT x 1 GET b*", None),
        ("SORT alist LIMIT 0 +1 GET b*", None),
        ("SORT alist LIMIT 00 1 GET b*", None),
        ("SORT alist LIMIT -0 1 BY w*", None),
        ("SORT alist LIMIT -1 9223372036854775807 GET b*", Some(GET)),
        ("SORT alist GET b* LIMIT x 1", Some(GET)),
    ] {
        assert_eq!(sort_denial(&words(s)), want, "{s}");
    }
}

/// the rule behind SORT's BY and GET (ACLUserCheckCmdWithUnrestrictedKeyAccess): one selector allows
/// the db, the command, the source and the destination, and reads every key. the docker test
/// `sort_patterns_ask_one_selector_for_everything` compares it with 9.2.2
#[test]
fn one_selector_allows_the_sort_and_reads_every_key() {
    const READ: &str = "SORT src GET b*";
    const STORE: &str = "SORT src GET b* STORE dst";
    for (commands, keys, line, want) in [
        ("+@all", "~*", READ, true),
        ("+@all", "~*", STORE, true),
        ("-@all +sort", "%R~*", READ, true),
        ("-@all +sort", "~a* %R~*", READ, true),
        ("-@all +sort", "~src", READ, false),
        ("+@all", "%W~* %R~src", READ, false),
        ("+@all", "%R~**", READ, false),
        ("+@all", "", READ, false),
        // the pattern * does not match an empty key name
        ("+@all", "%R~*", "SORT  GET b*", false),
        // the destination is written, and no other key
        ("-@all +sort", "%R~*", STORE, false),
        ("-@all +sort", "%R~* %W~dst", STORE, true),
        ("-@all +sort", "%R~* %W~d?[r-t]", STORE, true),
        ("-@all +sort", "%R~* ~d*", STORE, true),
        ("-@all +sort", "%R~* %W~src", STORE, false),
        ("-@all +sort", "%R~dst %W~dst", STORE, false),
        // whose permission valkey asks for, wherever SORT stops to read the options
        (
            "+@all",
            "%R~* %W~dst",
            "SORT src STORE x GET # STORE dst",
            true,
        ),
        (
            "+@all",
            "%R~* %W~dst",
            "SORT src STORE dst GET # STORE x",
            false,
        ),
        (
            "+@all",
            "%R~* %W~dst",
            "SORT src GET # BOGUS STORE x",
            false,
        ),
        (
            "+@all",
            "%R~* %W~dst",
            "SORT src GET # LIMIT a b STORE x",
            false,
        ),
        ("+@all", "%R~* %W~dst", "SORT src GET STORE BY x", true),
        ("+@all", "%R~* %W~dst", "SORT src GET # STORE", true),
        ("+@all", "%R~*", "SORT src GET # STORE\0 x", false),
        ("+@all", "%R~*", "SORT_RO src GET # STORE x", true),
        // the command rules in their order
        ("-@all +sort_ro", "~*", READ, false),
        ("-@all +sort_ro", "~*", "SORT_RO src GET b*", true),
        ("-@all +@read", "~*", "sort_ro src GET b*", true),
        ("-@all +@read", "~*", READ, false),
        ("-@all +@write", "~*", "sort src GET b*", true),
        ("+@all -@dangerous", "~*", READ, false),
        ("+@all -@dangerous +sort", "~*", READ, true),
        ("+@all -sort", "~*", READ, false),
        ("-@all +sort|src", "~*", READ, true),
        ("-@all +sort|src", "~*", "SORT SRC GET b*", true),
        ("-@all +sort|src", "~*", "SORT other GET b*", false),
        ("-@all +sort|src", "~*", "SORT_RO src GET b*", false),
        ("-@all +sort|x +sort|src", "~*", READ, true),
        ("-@all +sort|src -@list", "~*", READ, false),
        ("-@all +sort|src -sort", "~*", READ, false),
        ("-@all +@list +sort|x", "~*", READ, true),
        ("-@all +get|src +get", "~*", READ, false),
        // no text of valkey
        ("allcommands", "~*", READ, false),
        ("+@all sort", "~*", READ, false),
        ("+@all -sort|src", "~*", READ, false),
        ("+@all", "*", READ, false),
    ] {
        for sole in [false, true] {
            assert_eq!(
                sorts_every_key(
                    commands.as_bytes(),
                    keys.as_bytes(),
                    b"alldbs",
                    0,
                    &words(line),
                    sole
                ),
                want,
                "{commands} | {keys} | {line:?} | {sole}"
            );
        }
    }
    for (databases, db, want) in [
        ("alldbs", 15, true),
        ("db=0,3", 3, true),
        ("db=0,3", 0, true),
        ("db=0,13", 3, false),
        ("", 0, false),
    ] {
        assert_eq!(
            sorts_every_key(
                b"+@all",
                b"~*",
                databases.as_bytes(),
                db,
                &words(READ),
                false
            ),
            want,
            "{databases} {db}"
        );
    }
}

/// valkey prints `~*` for two grants that differ. it counts for an empty key name in the sole
/// selector of a user, where ACL DRYRUN has judged it, and not beside another selector or a role. the
/// same right written in a clear form counts in both
#[test]
fn a_text_of_two_grants_counts_in_a_sole_selector_only() {
    const SOURCE: &str = "SORT  GET b*";
    const DESTINATION: &str = "SORT src GET b* STORE ";
    const BOTH: &str = "SORT  GET b* STORE ";
    const READ: &str = "SORT src GET b*";
    for (commands, keys, line, beside_others) in [
        // allkeys, or the pattern * that does not match an empty name
        ("+@all", "~*", SOURCE, false),
        ("+@all", "~*", DESTINATION, false),
        ("+@all", "~*", BOTH, false),
        // the empty pattern matches the empty name
        ("+@all", "~ ~*", SOURCE, true),
        ("+@all", "~ ~*", DESTINATION, true),
        ("+@all", "~ ~*", BOTH, true),
        // always two rules: no user can hold one for the key "src -get"
        ("-@all +sort|src -get", "~*", READ, true),
        ("-@all +sort|src +get|x", "~*", READ, true),
    ] {
        for (sole, want) in [(true, true), (false, beside_others)] {
            let (commands, keys) = (commands.as_bytes(), keys.as_bytes());
            assert_eq!(
                sorts_every_key(commands, keys, b"alldbs", 0, &words(line), sole),
                want,
                "{commands:?} | {keys:?} | {line:?} | {sole}"
            );
        }
    }
}

/// the ACL writes a transaction may hold alone
#[test]
fn acl_writes_are_recognised_in_any_case() {
    for s in [
        "acl setuser u",
        "ACL DelUser u",
        "acl SETROLE r +get",
        "acl delrole r",
    ] {
        assert!(acl_write(&words(s)), "{s}");
    }
    for s in [
        "acl getuser u",
        "acl",
        "set k v",
        "acl log reset",
        "aclx setuser u",
    ] {
        assert!(!acl_write(&words(s)), "{s}");
    }
}

#[test]
fn digest_is_sha256_of_the_lines() {
    assert_eq!(digest(&[]), EMPTY_HASH);
    assert_eq!(digest(&[b"abc".to_vec()]), password_hash(b"abc\n"));
    assert_eq!(
        digest(&[b"a".to_vec(), b"b".to_vec()]),
        password_hash(b"a\nb\n")
    );
}
