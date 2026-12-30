use super::*;
use crate::acl::REDACTED;

#[path = "../../../tests/acl/cases.rs"]
mod cases;
use cases::{OPEN, ROLE, ROLE_NAMES, USER, USER_NAME, USER_NAMES, Want};

fn args(rules: &[&[u8]]) -> Vec<Bytes> {
    rules.iter().map(|r| Bytes::copy_from_slice(r)).collect()
}

/// the whole command, as a client sends it
fn line(sub: &'static str, name: &[u8], rules: &[&[u8]]) -> Vec<Bytes> {
    let mut argv = vec![Bytes::from_static(b"acl"), Bytes::from(sub)];
    argv.push(Bytes::copy_from_slice(name));
    argv.extend(args(rules));
    argv
}

fn ordered(sub: &'static str, name: &[u8], rules: &[&[u8]]) -> Result<(), String> {
    crate::normalize(&line(sub, name, rules), 1, 2, 0)
        .map(drop)
        .map_err(|e| e.0)
}

#[test]
fn each_line_gets_its_answer() {
    for (sub, kind, lines) in [("setuser", "SETUSER", USER), ("setrole", "SETROLE", ROLE)] {
        for &(rules, want) in lines {
            let got = ordered(sub, b"x", rules);
            match want {
                Want::Taken | Want::Stored => assert_eq!(got, Ok(()), "{sub} {rules:?}"),
                Want::Valkey(why) => {
                    let e = got.expect_err("refused");
                    assert!(
                        e.starts_with(&format!("ERR Error in ACL {kind} modifier '"))
                            && e.ends_with(&format!("': {why}")),
                        "{sub} {rules:?}: {e}"
                    );
                }
                Want::Form(form) => assert_eq!(
                    got,
                    Err(format!(
                        "ERR ACL {kind}: {form} is not supported by ValkeyRaft"
                    )),
                    "{sub} {rules:?}"
                ),
            }
        }
    }
}

/// the rule of the error is valkey's: the merged one up to a NUL, with CR and LF as blanks
#[test]
fn an_error_shows_the_rule_as_valkey_does() {
    for (rules, shown) in [
        (&[&b"sec\r\nret"[..]][..], "sec  ret"),
        (&[b"\0on"], ""),
        (&[b"on", b"(+get", b")x", b"~a\0)"], "(+get )x ~a"),
        (&[b"s\xe9cret"], "s\u{fffd}cret"),
    ] {
        assert_eq!(
            ordered("SETUSER", b"x", rules),
            Err(format!(
                "ERR Error in ACL SETUSER modifier '{shown}': Syntax error"
            ))
        );
    }
}

#[test]
fn a_selector_that_nothing_closes_refuses_the_line() {
    for &(rules, at) in OPEN {
        let shown = quoted(c_string(rules[at]), usize::MAX);
        for (sub, what) in [
            ("setuser", "acl selector"),
            ("setrole", "selector definition"),
        ] {
            assert_eq!(
                ordered(sub, b"x", rules),
                Err(format!(
                    "ERR Unmatched parenthesis in {what} starting at '{shown}'."
                ))
            );
        }
    }
}

#[test]
fn names_are_valkeys() {
    for name in USER_NAMES {
        // the name comes before the rules
        assert_eq!(
            ordered("setuser", name, &[b"secret"]),
            Err(USER_NAME.into())
        );
    }
    for name in [
        &b""[..],
        b"a>b<c",
        b"z>secret",
        b"a'b\"\\,",
        b"\xc3\xa9\x01\x7f",
    ] {
        assert_eq!(ordered("setuser", name, &[b"on"]), Ok(()), "{name:?}");
    }
    for (name, text) in ROLE_NAMES {
        assert_eq!(ordered("setrole", name, &[b"secret"]), Err((*text).into()));
    }
    assert_eq!(ordered("setrole", b"a>b|c!~", &[b"+get"]), Ok(()));
}

/// every command of the route table but RING is a rule (the docker test route_table_covers_valkey holds
/// the table against the server)
#[test]
fn the_commands_are_those_of_the_route_table() {
    for cmd in table::COMMANDS {
        let known = find(cmd.name.as_bytes());
        assert_eq!(known.is_some(), cmd.name != "ring", "{}", cmd.name);
    }
    for (container, subs) in table::WHOLE_CONTAINERS {
        for (sub, _) in *subs {
            let rule = format!("+{container}|{sub}");
            assert_eq!(
                ordered("setuser", b"x", &[rule.as_bytes()]),
                Ok(()),
                "{rule}"
            );
        }
    }
}

/// what a feed or a log of commands shows of a line: no argument that is not a rule of the grammar, or
/// is a password. the forms that only the origin refuses are hidden as well
#[test]
fn only_known_rules_are_shown() {
    for (sub, lines) in [("setuser", USER), ("setrole", ROLE)] {
        for &(rules, want) in lines {
            let shown = crate::redact(&line(sub, b"x", rules));
            let hidden = shown[3..].iter().filter(|a| *a == REDACTED).count();
            match want {
                Want::Taken | Want::Stored => {
                    let secrets = rules
                        .iter()
                        .filter(|r| matches!(r.first(), Some(b'>' | b'<' | b'#' | b'!')))
                        .count();
                    assert_eq!(hidden, secrets, "{sub} {rules:?}");
                }
                _ => assert!(hidden > 0, "{sub} {rules:?}"),
            }
            assert!(
                !shown.iter().any(|a| a.windows(6).any(|w| w == b"secret")),
                "{sub} {rules:?}"
            );
        }
        for &(rules, at) in OPEN {
            let shown = crate::redact(&line(sub, b"x", rules));
            assert!(shown[3 + at..].iter().all(|a| a == REDACTED), "{rules:?}");
        }
    }
    for (sub, name) in [("SETUSER", &b"z secret"[..]), ("SETROLE", b"z,secret")] {
        assert_eq!(
            crate::redact(&line(sub, name, &[b"+get"]))[2..],
            [REDACTED, b"+get"]
        );
    }
}
