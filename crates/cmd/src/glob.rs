//! valkey's glob match (stringmatchlen in util.c of 9.2.2, case-sensitive), for the channel patterns
//! of a client user (decisions B6). a port of it, quirks included: `*` alone does not match an empty
//! name, an unclosed class ends with the pattern, and a pattern nested too deeply matches nothing.
//!
//! Copyright (c) 2024-present, Valkey contributors. Copyright (c) 2006-2020, Redis Ltd.
//! SPDX-License-Identifier: BSD-3-Clause. the full text is in licenses/LICENSE-VALKEY

/// valkey's protection against abusive patterns
const MAX_NESTING: u32 = 1000;

/// whether `pattern` covers `name` on every backend. only for a permission that a match grants: valkey
/// compares the ends of a range as C chars, which are signed on x86-64 and unsigned on 64-bit ARM under
/// linux, so `[a-\xff]` is all from \xff up to `a` on the first and all from `a` up on the second. where
/// the two disagree on the whole pattern, this says no, and one of the two backends says yes
pub fn covers(pattern: &[u8], name: &[u8]) -> bool {
    let read = |signed| matches(pattern, name, signed, &mut false, 0);
    // a range between two ascii bytes holds no byte above 127 in either reading
    let one_reading = pattern.is_ascii() || !pattern.contains(&b'[');
    read(true) && (one_reading || read(false))
}

/// where a byte stands in a range
fn order(byte: u8, signed: bool) -> i16 {
    if signed {
        i16::from(byte as i8)
    } else {
        i16::from(byte)
    }
}

/// `hopeless`: a `*` found no match for what follows it, so no earlier `*` has to try a longer one
fn matches(mut p: &[u8], mut s: &[u8], signed: bool, hopeless: &mut bool, nesting: u32) -> bool {
    if nesting > MAX_NESTING {
        return false;
    }
    while let (Some(&first), Some(&c)) = (p.first(), s.first()) {
        p = match first {
            b'*' => {
                while p.get(1) == Some(&b'*') {
                    p = &p[1..];
                }
                if p.len() == 1 {
                    return true;
                }
                while !s.is_empty() {
                    if matches(&p[1..], s, signed, hopeless, nesting + 1) {
                        return true;
                    }
                    if *hopeless {
                        return false;
                    }
                    s = &s[1..];
                }
                *hopeless = true;
                return false;
            }
            b'?' => &p[1..],
            b'[' => match class(&p[1..], c, signed) {
                Some(rest) => rest,
                None => return false,
            },
            b'\\' if p.len() > 1 && p[1] == c => &p[2..],
            b'\\' if p.len() > 1 => return false,
            _ if first == c => &p[1..],
            _ => return false,
        };
        s = &s[1..];
        if s.is_empty() {
            while p.first() == Some(&b'*') {
                p = &p[1..];
            }
        }
    }
    p.is_empty() && s.is_empty()
}

/// what follows a class, given what follows its `[`; None when the class does not hold `c`
fn class(mut p: &[u8], c: u8, signed: bool) -> Option<&[u8]> {
    let negated = p.first() == Some(&b'^');
    if negated {
        p = &p[1..];
    }
    let mut held = false;
    loop {
        p = match p {
            [b'\\', escaped, rest @ ..] => {
                held |= *escaped == c;
                rest
            }
            [] | [b']', ..] => break,
            [from, b'-', to, rest @ ..] => {
                let (from, to) = (order(*from, signed), order(*to, signed));
                held |= (from.min(to)..=from.max(to)).contains(&order(c, signed));
                rest
            }
            [one, rest @ ..] => {
                held |= *one == c;
                rest
            }
        };
    }
    (held != negated).then(|| p.get(1..).unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// the docker test `no_pattern_covers_what_valkey_refuses` compares generated patterns with 9.2.2
    #[test]
    fn patterns_cover_what_valkey_says() {
        for (pattern, name, want) in [
            ("c*", "c", true),
            ("c*", "channel", true),
            ("c*", "d", false),
            ("**", "a", true),
            ("*", "", false),
            ("", "", true),
            ("", "a", false),
            ("a?c", "abc", true),
            ("a?c", "ac", false),
            ("*a*b", "xaxbxb", true),
            ("*a*b", "xaxbxc", false),
            ("[a-c]x", "bx", true),
            ("[c-a]x", "bx", true),
            ("[^a-c]x", "bx", false),
            ("[^a-c]x", "dx", true),
            ("[ab", "b", true),
            ("[ab", "c", false),
            ("[", "[", false),
            ("[^", "x", true),
            ("[\\]]", "]", true),
            ("[]", "]", false),
            // a range from a to ], and a class that is never closed
            ("[a-]", "-", false),
            ("[a-]", "_", true),
            ("[[]", "[", true),
            ("\\*", "*", true),
            ("\\*", "a", false),
            ("a\\", "a\\", true),
            ("[a]", "[a]", false),
        ] {
            assert_eq!(
                covers(pattern.as_bytes(), name.as_bytes()),
                want,
                "{pattern} {name}"
            );
        }
    }

    /// decisions B6: a subscription stays only where a signed and an unsigned char agree on it
    #[test]
    fn a_range_covers_what_both_readings_of_a_byte_hold() {
        let cases: &[(&[u8], &[u8], bool, bool)] = &[
            (b"[\x7f-\xff]", b"\x7f", true, true),
            (b"[\x7f-\xff]", b"\xff", true, true),
            (b"[\x7f-\xff]", b"\x80", false, true),
            (b"[\x7f-\xff]", b"A", true, false),
            (b"[^\x01-\xff]", b"\x00", false, true),
            (b"[^\x01-\xff]", b"\x01", false, false),
            (b"[^\x01-\xff]", b"A", true, false),
            (b"[^\x01-\xff]", b"\x80", true, false),
            // the ends stand in order in one reading and swapped in the other
            (b"[a-\xff]", b"a", true, true),
            (b"[a-\xff]", b"A", true, false),
            (b"[a-\xff]", b"b", false, true),
            (b"[\x80-a]", b"\x80", true, true),
            (b"[\x80-a]", b"A", true, false),
            (b"[\x80-a]", b"b", false, true),
            // no difference: both ends above 127, or both in ascii
            (b"[\x80-\xff]", b"\xc3", true, true),
            (b"[\x80-\xff]", b"a", false, false),
            (b"[\x01-\x7f]", b"\x80", false, false),
            (b"[^\x01-\x7f]", b"\x80", true, true),
            (b"\xc3?", b"\xc3\xa9", true, true),
            (b"*[a-\xff]", b"xa", true, true),
            (b"*[a-\xff]", b"bA", true, false),
            (b"*[a-\xff]", b"Ab", false, true),
            // each reading finds a byte of its own
            (b"*[a-\xff]*", b"Ab", true, true),
            (b"*[a-\xff]*[^a-\xff]", b"Ab", true, false),
        ];
        for &(pattern, name, signed, unsigned) in cases {
            let read = |signed| matches(pattern, name, signed, &mut false, 0);
            let text = (pattern.escape_ascii(), name.escape_ascii());
            assert_eq!((read(true), read(false)), (signed, unsigned), "{text:?}");
            assert_eq!(covers(pattern, name), signed && unsigned, "{text:?}");
        }
    }

    #[test]
    fn a_hostile_pattern_ends() {
        let name = "a".repeat(10_000);
        assert!(!covers(
            ("a*".repeat(900) + "b").as_bytes(),
            name.as_bytes()
        ));
        assert!(
            !covers("a*".repeat(1500).as_bytes(), name.as_bytes()),
            "too deep"
        );
    }
}
