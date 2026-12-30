//! the closed grammar of the rules of ACL SETUSER and SETROLE (docs/decisions.md B6): a port of
//! ACLMergeSelectorArguments, ACLSetUser and ACLSetSelector of valkey 9.2.2 (acl.c). the origin
//! refuses a line that valkey would refuse, with valkey's text, before it is ordered, so a mistyped
//! password never reaches the log. it also refuses the lines that valkey accepts and then cannot
//! print, read back or load, or that mean something else than their text. what depends on the stored
//! user is left to the backend: a role that does not exist, a password to remove that the user does not
//! have, a pattern after the `~*` of an earlier call.
//!
//! `split_args` is a port of sdsnsplitargs (sds.c), and `name_error` of ACLRoleNameError (acl.c).
//!
//! Copyright (c) 2024-present, Valkey contributors. Copyright (c) 2006-2020, Redis Ltd.
//! SPDX-License-Identifier: BSD-3-Clause. the full text is in licenses/LICENSE-VALKEY

use bytes::Bytes;

use super::{ACL_USER_PREFIX, AclWrite, CmdError, REDACTED};
use crate::options::c_string;
use crate::{Class, eq, lookup, quoted, table};

/// why a rule is refused
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    /// valkey refuses it too, in these words
    Valkey(&'static str),
    /// valkey accepts it; the form of the rule, which is all that its error says
    Form(&'static str),
}

const SYNTAX: Refusal = Refusal::Valkey("Syntax error");
const UNKNOWN: Refusal = Refusal::Valkey("Unknown command or category name in ACL");
const SUBCOMMAND: Refusal = Refusal::Valkey("Allowing first-arg of a subcommand is not supported");
const AFTER_ALL_KEYS: Refusal = Refusal::Valkey(
    "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does not have any effect. Try 'resetkeys' to start with an empty list of patterns",
);
const AFTER_ALL_CHANNELS: Refusal = Refusal::Valkey(
    "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid and does not have any effect. Try 'resetchannels' to start with an empty list of channels",
);
const HASH: Refusal = Refusal::Valkey(
    "The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters",
);
const DB_RANGE: Refusal = Refusal::Valkey("The provided database ID is out of range");
const NO_ROLE: Refusal = Refusal::Valkey("The specified ACL role does not exist");

/// valkey splits its own command rules at every print: a blank or a quote in one ends the process
/// or gives the print two meanings, and so does a byte 0xff that it drops
const FIRST_ARGUMENT: Refusal =
    Refusal::Form("a first argument (+command|argument) with a blank, a quote or byte 0xff");
/// valkey reads a rule up to the NUL and forgets the rest, which the log would keep
const NUL: Refusal = Refusal::Form("a rule with a NUL byte");
/// valkey then makes a selector without any right
const OPEN_QUOTE: Refusal = Refusal::Form("a selector with an open quote");
/// valkey drops the byte where char is signed, and keeps it elsewhere
const RAW_BYTE: Refusal = Refusal::Form("a selector with byte 0xff");
/// valkey prints a selector without quoting, so neither SETUSER nor LOAD reads this one back
const PRINTS_OTHERWISE: Refusal = Refusal::Form(
    "a selector rule with a quote or byte 0xff, or with a ')' at its end before the last one, (write it outside the selector, or with ? for that byte)",
);

/// the ACL categories of valkey 9.2.2, and `all`
const CATEGORIES: [&str; 23] = [
    "all",
    "keyspace",
    "read",
    "write",
    "set",
    "sortedset",
    "list",
    "hash",
    "string",
    "bitmap",
    "hyperloglog",
    "geo",
    "stream",
    "pubsub",
    "admin",
    "fast",
    "slow",
    "blocking",
    "dangerous",
    "connection",
    "transaction",
    "scripting",
    "pathhash",
];

/// the rules that only a user has
const USER_WORDS: [&str; 8] = [
    "on",
    "off",
    "nopass",
    "resetpass",
    "reset",
    "resetroles",
    "sanitize-payload",
    "skip-sanitize-payload",
];

/// whether the origin may order ACL SETUSER (or SETROLE) `name` with these rules; Err with the reply
pub(super) fn check(kind: AclWrite, name: &[u8], args: &[Bytes]) -> Result<(), CmdError> {
    let role = kind == AclWrite::SetRole;
    if let Some(why) = name_error(role, name) {
        return Err(CmdError(format!("ERR {why}")));
    }
    let shown = |rule: &[u8]| quoted(c_string(rule), usize::MAX);
    let (rules, open) = merge(args);
    if let Some(open) = open {
        let what = if role {
            "selector definition"
        } else {
            "acl selector"
        };
        return Err(CmdError(format!(
            "ERR Unmatched parenthesis in {what} starting at '{}'.",
            shown(&args[open])
        )));
    }
    let mut root = Patterns::default();
    let mut form = None;
    for rule in &rules {
        valkey_first(rule.judge(role, &mut root), &mut form).map_err(|why| {
            CmdError(format!(
                "ERR Error in ACL {} modifier '{}': {why}",
                kind.name(),
                shown(&rule.text)
            ))
        })?;
    }
    form.map_or(Ok(()), |form| {
        Err(CmdError(format!(
            "ERR ACL {}: {form} is not supported by ValkeyRaft",
            kind.name()
        )))
    })
}

/// a line that valkey refuses at a later rule gets valkey's text: a form that only the origin refuses
/// waits in `form`, the first one counts
fn valkey_first(
    judged: Result<(), Refusal>,
    form: &mut Option<&'static str>,
) -> Result<(), &'static str> {
    match judged {
        Err(Refusal::Valkey(why)) => return Err(why),
        Err(Refusal::Form(name)) => {
            form.get_or_insert(name);
        }
        Ok(()) => {}
    }
    Ok(())
}

/// which rules of an ACL SETUSER or SETROLE a feed or a log of commands must not show: one that this
/// grammar does not know, which can be a mistyped password, and a password or a hash. a selector counts
/// whole
pub(super) fn hidden(role: bool, args: &[Bytes]) -> Vec<usize> {
    let mut hidden = Vec::new();
    let (rules, open) = merge(args);
    let mut root = Patterns::default();
    for rule in &rules {
        let password = matches!(rule.text.first(), Some(b'>' | b'<' | b'#' | b'!'));
        if rule.judge(role, &mut root).is_err() || password {
            hidden.extend(rule.args.clone());
        }
    }
    hidden.extend(open.unwrap_or(args.len())..args.len());
    hidden
}

/// the name of a user or a role in a feed or a log of commands. a password typed without the blank
/// before it (`bob>pw`) or without the name is a valid name: it is shown up to its first angle bracket,
/// and not at all when it begins like a hash or when valkey refuses it
pub(super) fn shown_name(role: bool, name: &Bytes) -> Bytes {
    let own = name.strip_prefix(ACL_USER_PREFIX).unwrap_or(name);
    if name_error(role, name).is_some() || matches!(own.first(), Some(b'#' | b'!')) {
        return Bytes::from_static(REDACTED);
    }
    match name.iter().position(|c| matches!(c, b'>' | b'<')) {
        Some(end) => [&name[..end], REDACTED].concat().into(),
        None => name.clone(),
    }
}

/// valkey's refusal of a user name (aclCommand) or a role name (ACLRoleNameError)
fn name_error(role: bool, name: &[u8]) -> Option<&'static str> {
    if !role {
        return name
            .iter()
            .any(blank)
            .then_some("Usernames can't contain spaces or null characters");
    }
    if name.is_empty() {
        return Some("Role names can't be empty");
    }
    name.iter().find_map(|c| match c {
        b',' => Some("Role names can't contain commas"),
        b'"' | b'\'' | b'\\' => Some("Role names can't contain quotes or backslashes"),
        c if c.is_ascii_graphic() => None,
        _ => Some("Role names can only contain printable ASCII characters"),
    })
}

/// a byte that C's isspace takes for a blank, or a NUL
fn blank(c: &u8) -> bool {
    matches!(c, 0 | b' ' | b'\t'..=b'\r')
}

/// one rule as valkey merges it from the arguments
struct Rule {
    text: Vec<u8>,
    /// the arguments it came from
    args: std::ops::Range<usize>,
    /// a later argument of a selector had text behind a NUL, which valkey leaves out
    cut: bool,
}

/// the rules in valkey's order, and the argument that opens a selector that nothing closes (its rule is
/// then left out). from an argument that starts with '(' and does not end with ')' through the next
/// one that ends with ')', the arguments form one rule joined with blanks, each later one read up to a
/// NUL
fn merge(args: &[Bytes]) -> (Vec<Rule>, Option<usize>) {
    let mut rules: Vec<Rule> = Vec::new();
    let mut open = None;
    for (j, arg) in args.iter().enumerate() {
        let closed = arg.last() == Some(&b')');
        match rules.last_mut().filter(|_| open.is_some()) {
            Some(selector) => {
                let read = c_string(arg);
                selector.text.push(b' ');
                selector.text.extend_from_slice(read);
                selector.args.end = j + 1;
                selector.cut |= read.len() < arg.len();
                if closed {
                    open = None;
                }
            }
            None => {
                rules.push(Rule {
                    text: arg.to_vec(),
                    args: j..j + 1,
                    cut: false,
                });
                open = (arg.first() == Some(&b'(') && !closed).then_some(j);
            }
        }
    }
    if open.is_some() {
        rules.pop();
    }
    (rules, open)
}

/// whether the rules before this one gave every key and every channel: valkey takes no pattern then
#[derive(Default)]
struct Patterns {
    all_keys: bool,
    all_channels: bool,
}

impl Rule {
    /// ACLSetUser: the rules of the user itself, then those of its root selector
    fn judge(&self, role: bool, root: &mut Patterns) -> Result<(), Refusal> {
        let rule = &self.text[..];
        let word = c_string(rule);
        let roles = rule
            .split_at_checked(5)
            .filter(|(start, _)| eq(start, "role="));
        let of_user = matches!(rule.first(), Some(b'>' | b'#' | b'<' | b'!'))
            || roles.is_some()
            || USER_WORDS.iter().any(|w| eq(word, w));
        if role && of_user {
            return Err(SYNTAX);
        }
        match rule {
            // a password may hold any byte; only its hash is ordered
            [] | [b'>' | b'<', ..] => return Ok(()),
            [b'#' | b'!', hash @ ..] => {
                let valid =
                    hash.len() == 64 && hash.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'));
                return if valid { Ok(()) } else { Err(HASH) };
            }
            [b'(', inner @ .., b')'] => {
                selector(inner)?;
                return if self.cut { Err(NUL) } else { Ok(()) };
            }
            _ => {}
        }
        if let Some((_, names)) = roles {
            return role_list(names);
        }
        if eq(word, "reset") {
            *root = Patterns::default();
        } else if !of_user && !eq(word, "clearselectors") {
            return root.set(rule);
        }
        whole(rule)
    }
}

/// nothing stands behind a NUL
fn whole(rule: &[u8]) -> Result<(), Refusal> {
    if rule.contains(&0) { Err(NUL) } else { Ok(()) }
}

/// the names of `role=a,b`. one that no role can have does not exist
fn role_list(names: &[u8]) -> Result<(), Refusal> {
    if names.ends_with(b",") {
        return Err(SYNTAX);
    }
    for name in names.split(|&c| c == b',') {
        if name.is_empty() {
            return Err(SYNTAX);
        }
        if name_error(true, name).is_some() {
            return Err(NO_ROLE);
        }
    }
    Ok(())
}

/// the contents of a selector (aclCreateSelectorFromOpSet), and whether its print reads back
fn selector(inner: &[u8]) -> Result<(), Refusal> {
    let split = split_args(inner).ok_or(OPEN_QUOTE)?;
    let mut patterns = Patterns::default();
    let mut form = None;
    for (i, token) in split.tokens.iter().enumerate() {
        valkey_first(patterns.set(token), &mut form).map_err(Refusal::Valkey)?;
        // printed as given: the patterns, and behind them the first arguments
        let last = match token.first() {
            Some(b'~' | b'%' | b'&') => false,
            Some(b'+') => i + 1 == split.tokens.len(),
            _ => continue,
        };
        if !reads_back(token) || (!last && token.ends_with(b")")) {
            valkey_first(Err(PRINTS_OTHERWISE), &mut form).map_err(Refusal::Valkey)?;
        }
    }
    if let Some(form) = form {
        return Err(Refusal::Form(form));
    }
    if split.dropped {
        return Err(RAW_BYTE);
    }
    whole(inner)
}

impl Patterns {
    /// ACLSetSelector: a rule of the root selector, or one token of another selector
    fn set(&mut self, rule: &[u8]) -> Result<(), Refusal> {
        let word = c_string(rule);
        match (&word.to_ascii_lowercase()[..], word) {
            (b"allkeys" | b"~*", _) => self.all_keys = true,
            (b"resetkeys", _) => self.all_keys = false,
            (b"allchannels" | b"&*", _) => self.all_channels = true,
            (b"resetchannels", _) => self.all_channels = false,
            (b"alldbs" | b"resetdbs" | b"allcommands" | b"nocommands", _) => {}
            ([b'd', b'b', b'=', list @ ..], _) => databases(list)?,
            (_, [b'~' | b'%', ..]) if self.all_keys => return Err(AFTER_ALL_KEYS),
            (_, [b'&', ..]) if self.all_channels => return Err(AFTER_ALL_CHANNELS),
            // a pattern is read with its length, and takes no NUL
            (_, [b'~' | b'%' | b'&', ..]) => {
                if pattern(rule).is_none_or(|p| p.iter().any(blank)) {
                    return Err(SYNTAX);
                }
            }
            (_, [b'+' | b'-', b'@', category @ ..]) => {
                if !CATEGORIES.iter().any(|c| eq(category, c)) {
                    return Err(UNKNOWN);
                }
            }
            (_, [b'+', command @ ..]) => {
                if allow(command)? && !reads_back(word) {
                    return Err(FIRST_ARGUMENT);
                }
            }
            (_, [b'-', command @ ..]) => {
                if find(command).is_none() {
                    return Err(UNKNOWN);
                }
            }
            _ => return Err(SYNTAX),
        }
        whole(rule)
    }
}

/// the pattern of `~p`, `&p` or `%RW~p`, where R and W stand once each and at least one of them. without
/// the ~ it is empty
fn pattern(rule: &[u8]) -> Option<&[u8]> {
    let [b'%', rest @ ..] = rule else {
        return rule.get(1..);
    };
    let end = rest.iter().position(|&c| c == b'~').unwrap_or(rest.len());
    let letters = rest[..end].to_ascii_uppercase();
    matches!(&letters[..], b"R" | b"W" | b"RW" | b"WR")
        .then(|| rest.get(end + 1..).unwrap_or_default())
}

/// the numbers of `db=1,2` as C's strtoll reads them, each an int and not negative
fn databases(list: &[u8]) -> Result<(), Refusal> {
    if list.ends_with(b",") {
        return Err(SYNTAX);
    }
    for id in list.split(|&c| c == b',') {
        let id = &id[id.iter().take_while(|c| blank(c)).count()..];
        let (negative, digits) = match id {
            [b'-', digits @ ..] => (true, digits),
            [b'+', digits @ ..] => (false, digits),
            digits => (false, digits),
        };
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return Err(SYNTAX);
        }
        let digits = &digits[digits.iter().take_while(|&&c| c == b'0').count()..];
        // an int has ten digits, so eleven are always out of range
        let id = digits
            .iter()
            .take(11)
            .fold(0, |n, &c| n * 10 + i64::from(c - b'0'));
        if id > i64::from(i32::MAX) || (negative && id > 0) {
            return Err(DB_RANGE);
        }
    }
    Ok(())
}

/// the command of `+command`, `+command|subcommand` or `+command|argument`; true for the last
fn allow(command: &[u8]) -> Result<bool, Refusal> {
    let Some(at) = command.iter().rposition(|&c| c == b'|') else {
        find(command).ok_or(UNKNOWN)?;
        return Ok(false);
    };
    match find(&command[..at]).ok_or(UNKNOWN)? {
        Found::Subcommand => Err(SUBCOMMAND),
        _ if at + 1 == command.len() => Err(SYNTAX),
        Found::Container => find(command).map(|_| false).ok_or(UNKNOWN),
        Found::Command => Ok(true),
    }
}

enum Found {
    Command,
    /// a command with subcommands
    Container,
    Subcommand,
}

/// `command` or `command|subcommand` in valkey's command table, which has no RING
fn find(name: &[u8]) -> Option<Found> {
    let mut parts = name.splitn(2, |&c| c == b'|');
    let cmd = lookup(table::COMMANDS, parts.next()?).filter(|c| c.name != "ring")?;
    let routed_whole = table::WHOLE_CONTAINERS
        .iter()
        .find_map(|(container, subs)| (*container == cmd.name).then_some(*subs));
    match (parts.next(), &cmd.class, routed_whole) {
        (None, Class::Sub(_), _) | (None, _, Some(_)) => Some(Found::Container),
        (None, ..) => Some(Found::Command),
        (Some(sub), Class::Sub(subs), _) => lookup(subs, sub).map(|_| Found::Subcommand),
        (Some(sub), _, Some(subs)) => subs
            .iter()
            .any(|(name, _)| eq(sub, name))
            .then_some(Found::Subcommand),
        (Some(_), _, None) => None,
    }
}

/// whether valkey, which splits its printed rules again, finds this very rule
fn reads_back(rule: &[u8]) -> bool {
    split_args(rule).is_some_and(|split| split.tokens == [rule])
}

struct Split {
    tokens: Vec<Vec<u8>>,
    /// a byte of the text is in no token
    dropped: bool,
}

/// valkey's sdsnsplitargs over the contents of a selector: blanks separate tokens, double quotes
/// decode \xHH and backslash escapes, single quotes decode \'. reading stops at a NUL byte as in C,
/// while the escapes look past it as valkey's bounds do. a byte 0xff that is not written as \xff equals
/// valkey's mark for `no character` where char is signed, and is dropped. None for a quote not closed
/// before the end or the NUL (valkey then reads an empty selector)
fn split_args(line: &[u8]) -> Option<Split> {
    let n = line.len();
    let hex = |c: u8| (c as char).to_digit(16);
    let mut tokens = Vec::new();
    let mut dropped = false;
    let mut add = |token: &mut Vec<u8>, c: u8| match c {
        0xff => dropped = true,
        c => token.push(c),
    };
    let mut i = 0;
    loop {
        // C isspace: the blanks between tokens include \v and \f
        while i < n && matches!(line[i], b' ' | b'\t'..=b'\r') {
            i += 1;
        }
        if i >= n || line[i] == 0 {
            return Some(Split { tokens, dropped });
        }
        let (mut token, mut inq, mut insq) = (Vec::new(), false, false);
        loop {
            let c = line[i];
            if (inq || insq) && c == 0 {
                return None;
            }
            if inq {
                if c == b'\\'
                    && i + 4 < n
                    && line[i + 1] == b'x'
                    && let (Some(hi), Some(lo)) = (hex(line[i + 2]), hex(line[i + 3]))
                {
                    token.push((hi * 16 + lo) as u8);
                    i += 4;
                } else if c == b'\\' && i + 2 < n && line[i + 1] != 0 {
                    let c = match line[i + 1] {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'b' => 0x08,
                        b'a' => 0x07,
                        other => other,
                    };
                    add(&mut token, c);
                    i += 2;
                } else {
                    inq = c != b'"';
                    if inq {
                        add(&mut token, c);
                    }
                    i += 1;
                }
            } else if insq {
                if c == b'\\' && i + 2 < n && line[i + 1] == b'\'' {
                    token.push(b'\'');
                    i += 2;
                } else {
                    insq = c != b'\'';
                    if insq {
                        add(&mut token, c);
                    }
                    i += 1;
                }
            } else if c == 0 {
                break;
            } else {
                i += 1;
                match c {
                    b' ' | b'\n' | b'\r' | b'\t' => break,
                    b'"' => inq = true,
                    b'\'' => insq = true,
                    _ => add(&mut token, c),
                }
            }
            if i >= n {
                if inq || insq {
                    return None;
                }
                break;
            }
        }
        tokens.push(token);
    }
}

#[cfg(test)]
mod tests;
