//! client users and authentication (docs/decisions.md B6): the `vr:` namespace of client users in
//! the backend ACL, the origin-side rewrite of ACL SETUSER and ACL DELUSER into ordered writes that
//! also append to the ACL log in db 16, valkey's authentication and permission texts, and the
//! redaction of secrets for MONITOR and the command logs.

use bytes::{Bytes, BytesMut};
use sha2::{Digest, Sha256};
use valkeyraft_proto::{ACL_LOG_KEY, ACL_USER_PREFIX, STATE_DB};
use valkeyraft_resp::encode;

use crate::options::c_string;
use crate::{CmdError, LocalCmd, Normalized, ReplyPick, Route, covers, eq, known, route, spop};

mod rules;

/// error texts without the leading '-', as valkey 9.2.2 sends them (research.md section 5)
pub const NOAUTH: &str = "NOAUTH Authentication required.";
pub const NOAUTH_HELLO: &str = "NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time";
pub const WRONGPASS: &str = "WRONGPASS invalid username-password pair or user is disabled.";
pub const AUTH_WITHOUT_PASSWORD: &str = "ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?";

/// what MONITOR shows in place of a secret
pub const REDACTED: &[u8] = b"(redacted)";

/// ACL subcommands the proxy answers itself (ACL WHOAMI, ACL LOG, ACL DIGEST over ACL LIST) or
/// from the backend ACL with the `vr:` prefix of user names mapped (the others). role names are not
/// mapped: ValkeyRaft defines no role of its own
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AclSub {
    Cat,
    Digest,
    DryRun,
    GenPass,
    GetRole,
    GetUser,
    Help,
    List,
    Log,
    Roles,
    Users,
    WhoAmI,
}

impl AclSub {
    /// sent as it is (names mapped) to the backend ACL
    pub fn reads_backend(self) -> bool {
        !matches!(self, AclSub::Log | AclSub::WhoAmI | AclSub::Digest)
    }
}

pub(crate) fn sub(name: &str) -> AclSub {
    match name {
        "cat" => AclSub::Cat,
        "digest" => AclSub::Digest,
        "dryrun" => AclSub::DryRun,
        "genpass" => AclSub::GenPass,
        "getrole" => AclSub::GetRole,
        "getuser" => AclSub::GetUser,
        "help" => AclSub::Help,
        "list" => AclSub::List,
        "log" => AclSub::Log,
        "roles" => AclSub::Roles,
        "users" => AclSub::Users,
        "whoami" => AclSub::WhoAmI,
        other => unreachable!("acl subcommand without an AclSub: {other}"),
    }
}

/// the ordered ACL writes (B6)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AclWrite {
    SetUser,
    DelUser,
    SetRole,
    DelRole,
}

impl AclWrite {
    pub(crate) fn of(name: &str) -> Option<AclWrite> {
        Some(match name {
            "setuser" => AclWrite::SetUser,
            "deluser" => AclWrite::DelUser,
            "setrole" => AclWrite::SetRole,
            "delrole" => AclWrite::DelRole,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            AclWrite::SetUser => "SETUSER",
            AclWrite::DelUser => "DELUSER",
            AclWrite::SetRole => "SETROLE",
            AclWrite::DelRole => "DELROLE",
        }
    }
}

/// ACL SETUSER, DELUSER, SETROLE or DELROLE in any letter case: a transaction may hold one of
/// them and nothing else
pub fn acl_write(argv: &[Bytes]) -> bool {
    argv.len() >= 2
        && eq(&argv[0], "acl")
        && std::str::from_utf8(&argv[1])
            .is_ok_and(|sub| AclWrite::of(&sub.to_ascii_lowercase()).is_some())
}

/// a command the proxy may send to the read pool; ACL reads must already use mapped user names
pub fn backend_read(argv: &[Bytes]) -> bool {
    match route(argv) {
        Route::Read => true,
        Route::Script(cmd) => cmd.on_read_pool(),
        Route::Local(LocalCmd::Acl(sub)) => sub.reads_backend(),
        _ => false,
    }
}

/// lowercase hex SHA-256 of a password: valkey's `#<hash>` form
pub fn password_hash(secret: &[u8]) -> String {
    format!("{:x}", Sha256::digest(secret))
}

/// the backend argv and its RESP log copy both carry every rule. reject an oversized,
/// valid update before computing any password digest.
pub fn exceeds_entry_limit(argv: &[Bytes], limit: usize) -> Result<bool, CmdError> {
    let [acl, sub, name, rules @ ..] = argv else {
        return Ok(false);
    };
    if !eq(acl, "acl") {
        return Ok(false);
    }
    let kind = if eq(sub, "setuser") {
        AclWrite::SetUser
    } else if eq(sub, "setrole") {
        AclWrite::SetRole
    } else {
        return Ok(false);
    };
    let mut size = 0;
    for rule in rules {
        let len = if matches!(rule.first(), Some(b'>' | b'<')) {
            65
        } else {
            rule.len()
        };
        // the postcard length takes at least one byte. RESP adds the length digits and five bytes.
        let digits = len.checked_ilog10().unwrap_or(0) as usize + 1;
        size += 2 * len + 6 + digits;
        if size > limit {
            rules::check(kind, name, rules)?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// the backend ACL name of a client user
pub fn backend_user(user: &[u8]) -> Bytes {
    let mut name = BytesMut::with_capacity(ACL_USER_PREFIX.len() + user.len());
    name.extend_from_slice(ACL_USER_PREFIX);
    name.extend_from_slice(user);
    name.freeze()
}

/// the client name of a backend ACL user; None for users outside the client namespace
pub fn client_user(backend: &[u8]) -> Option<&[u8]> {
    backend.strip_prefix(ACL_USER_PREFIX)
}

/// the initial users of the node config (B6): `vr:default` with all permissions, without a
/// password or with the hash of the configured one. backend argv, applied before the ACL log
pub fn initial_users(password_hash: Option<&str>) -> Vec<Vec<Bytes>> {
    let auth = match password_hash {
        Some(hash) => Bytes::from(format!("#{hash}")),
        None => Bytes::from_static(b"nopass"),
    };
    vec![vec![
        b("ACL"),
        b("SETUSER"),
        backend_user(b"default"),
        b("on"),
        auth,
        b("~*"),
        b("&*"),
        b("+@all"),
    ]]
}

/// what a client would send to give `default` the rights and the password of the initial user again,
/// whatever it is now (B6): every rule, password, selector and role that it had is gone
pub fn recovery(password_hash: Option<&str>) -> Vec<Bytes> {
    let mut argv = initial_users(password_hash).remove(0);
    argv.splice(2..3, [b("default"), b("reset")]);
    argv
}

/// a password rule never reaches the log: `>pw` becomes `#sha256(pw)`, `<pw` becomes `!sha256(pw)`
fn rewrite_rule(rule: &Bytes) -> Bytes {
    match rule.first() {
        Some(b'>') => Bytes::from(format!("#{}", password_hash(&rule[1..]))),
        Some(b'<') => Bytes::from(format!("!{}", password_hash(&rule[1..]))),
        _ => rule.clone(),
    }
}

/// ACL SETUSER user rule.. / DELUSER user.. / SETROLE role rule.. / DELROLE role..: the backend
/// command with user names on `vr:` and password rules hashed, then its RESP encoding appended to
/// the ACL log in db 16, then back to the client's db. the reply is the ACL command's. a name or a rule
/// outside the grammar (rules.rs) is refused here and never proposed; what depends on the stored user
/// fails at EXEC and stays in the log
pub(crate) fn write(argv: &[Bytes], db: u8, kind: AclWrite) -> Result<Normalized, CmdError> {
    let mut cmd = vec![b("ACL"), b(kind.name())];
    match kind {
        AclWrite::SetUser | AclWrite::SetRole => {
            rules::check(kind, &argv[2], &argv[3..])?;
            cmd.push(match kind {
                AclWrite::SetUser => backend_user(&argv[2]),
                _ => argv[2].clone(),
            });
            cmd.extend(argv[3..].iter().map(rewrite_rule));
        }
        AclWrite::DelUser => cmd.extend(argv[2..].iter().map(|user| backend_user(user))),
        AclWrite::DelRole => cmd.extend_from_slice(&argv[2..]),
    }
    let mut logged = BytesMut::new();
    encode::command(&mut logged, &cmd);
    Ok(Normalized {
        cmds: vec![
            cmd,
            vec![b("SELECT"), Bytes::from(STATE_DB.to_string())],
            vec![b("RPUSH"), b(ACL_LOG_KEY), logged.freeze()],
            vec![b("SELECT"), Bytes::from(db.to_string())],
        ],
        keys: Vec::new(),
        touches: Vec::new(),
        reply: ReplyPick::Index(0),
        blind_ok: false,
        writes: true,
    })
}

/// argv with every secret replaced by `(redacted)`, for the MONITOR feed and the command logs, which
/// have no list of their own: the arguments of AUTH, the user and password after each AUTH option of
/// HELLO, every password rule of ACL SETUSER and SETROLE (`>`, `<`, `#`, `!`), every rule that their
/// grammar (rules.rs) does not know, the names of the ACL subcommands as far as `shown_name` says, the
/// values of CONFIG SET, the sign-in of MIGRATE, the ACL log append of an applied entry and the members
/// that the origin read for SPOP. the command
/// that ACL DRYRUN or COMMAND GETKEYS asks about counts like one of its own, and all of it is hidden
/// when valkey has no such command. works on malformed commands too, redacting more rather than less.
/// but for the name of a command that does not exist, a masked argument is never one that valkey's
/// check of rights reads (a command, a key, a channel, a first argument), so ACL DRYRUN answers the
/// same for the result
pub fn redact(argv: &[Bytes]) -> Vec<Bytes> {
    let mut out = argv.to_vec();
    // inspect the innermost command without copying each suffix or growing the call stack
    let mut argv = argv;
    let mut redact = out.as_mut_slice();
    loop {
        let wrapper = match argv {
            [name, sub, user, ..] if eq(name, "acl") && eq(sub, "dryrun") => {
                redact[2] = rules::shown_name(false, user);
                3
            }
            [name, sub, ..]
                if eq(name, "command") && (eq(sub, "getkeys") || eq(sub, "getkeysandflags")) =>
            {
                2
            }
            _ => break,
        };
        argv = &argv[wrapper..];
        redact = &mut redact[wrapper..];
    }
    let hide = |a: &mut Bytes| *a = Bytes::from_static(REDACTED);
    let Some(name) = argv.first() else {
        return out;
    };
    let sub = |names: &[&str]| {
        eq(name, "acl")
            && argv
                .get(1)
                .is_some_and(|s| names.iter().any(|name| eq(s, name)))
    };
    let sets = sub(&["setuser", "setrole"]);
    let role = sub(&["setrole", "delrole", "getrole"]);
    if !known(argv) {
        redact.iter_mut().for_each(hide);
    } else if eq(name, "auth") {
        redact[1..].iter_mut().for_each(hide);
    } else if eq(name, "hello") {
        for j in 1..argv.len() {
            if eq(&argv[j], "auth") {
                redact[j + 1..argv.len().min(j + 3)]
                    .iter_mut()
                    .for_each(hide);
            }
        }
    } else if eq(name, "config") && argv.get(1).is_some_and(|sub| eq(sub, "set")) {
        // keep the option names for first-argument checks; every value can carry a credential
        redact.iter_mut().skip(3).step_by(2).for_each(hide);
    } else if eq(name, "migrate") {
        let mut index = 6;
        while let Some(option) = argv.get(index) {
            // valkey compares option names as C strings, including in its ACL key extraction
            let option = c_string(option);
            let operands = if eq(option, "auth") {
                1
            } else if eq(option, "auth2") {
                2
            } else if eq(option, "keys") {
                break;
            } else {
                0
            };
            let end = (index + 1 + operands).min(argv.len());
            redact[index + 1..end].iter_mut().for_each(hide);
            index = end;
        }
    } else if sets || role || sub(&["deluser", "getuser"]) {
        let names = if sets { argv.len().min(3) } else { argv.len() };
        for j in 2..names {
            redact[j] = rules::shown_name(role, &argv[j]);
        }
        if sets {
            // the grammar the origin checks the line with: what it does not know can be a secret
            for j in rules::hidden(role, &argv[names..]) {
                hide(&mut redact[names + j]);
            }
        }
    } else if eq(name, "rpush")
        && argv
            .get(1)
            .is_some_and(|k| k.as_ref() == ACL_LOG_KEY.as_bytes())
    {
        redact[2..].iter_mut().for_each(hide);
    } else if let Some(candidates) = spop::candidates_of(redact) {
        candidates.iter_mut().for_each(hide);
    }
    out
}

/// why ACL DRYRUN refused a command, in valkey's ACL LOG terms
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DenialReason {
    Command,
    Key,
    Channel,
    Database,
}

impl DenialReason {
    /// the `reason` field of an ACL LOG entry
    pub fn as_str(self) -> &'static str {
        match self {
            DenialReason::Command => "command",
            DenialReason::Key => "key",
            DenialReason::Channel => "channel",
            DenialReason::Database => "database",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Denial {
    pub reason: DenialReason,
    /// the command's full name, the key, the channel, or for a database the index or the lowercase
    /// command name (FLUSHALL), as valkey's ACL LOG shows them
    pub object: Bytes,
}

/// reads the reason text of a refusing ACL DRYRUN (verbose form, probe D3):
/// "User <u> has no permissions to run the '<cmd>' command", "... to access the '<k>' key",
/// "... to access the '<c>' channel" or "... to access database <x>", where x is an index or an
/// uppercase command name (FLUSHALL, probed on 9.2.2). None for any other text, which the caller
/// treats as a refused command (fail closed)
pub fn dryrun_denial(text: &[u8]) -> Option<Denial> {
    const MID: &[u8] = b" has no permissions to ";
    let at = text.windows(MID.len()).position(|w| w == MID)?;
    let tail = &text[at + MID.len()..];
    if let Some(db) = tail.strip_prefix(b"access database") {
        return Some(Denial {
            reason: DenialReason::Database,
            object: Bytes::from(db.trim_ascii().to_ascii_lowercase()),
        });
    }
    let quoted = |prefix: &[u8], suffix: &[u8]| {
        tail.strip_prefix(prefix)?
            .strip_suffix(suffix)
            .map(Bytes::copy_from_slice)
    };
    let (reason, object) = if let Some(o) = quoted(b"run the '", b"' command") {
        (DenialReason::Command, o)
    } else if let Some(o) = quoted(b"access the '", b"' key") {
        (DenialReason::Key, o)
    } else {
        (
            DenialReason::Channel,
            quoted(b"access the '", b"' channel")?,
        )
    };
    Some(Denial { reason, object })
}

/// valkey's NOPERM reply text (without the leading '-') for a client user and a denial
pub fn noperm(user: &[u8], denial: &Denial) -> String {
    match denial.reason {
        DenialReason::Command => format!(
            "NOPERM User {} has no permissions to run the '{}' command",
            String::from_utf8_lossy(user),
            String::from_utf8_lossy(&denial.object)
        ),
        DenialReason::Key => "NOPERM No permissions to access a key".into(),
        DenialReason::Channel => "NOPERM No permissions to access a channel".into(),
        DenialReason::Database => "NOPERM No permissions to access database".into(),
    }
}

/// valkey's per-element NOPERM of EXEC when a queued command is no longer allowed: the user's rules
/// changed after it was queued, or an AUTH of the same transaction switched the user
pub fn exec_noperm(reason: DenialReason) -> String {
    let why = match reason {
        DenialReason::Command => "no permission to execute the command or subcommand",
        DenialReason::Key => "no permission to touch the specified keys",
        DenialReason::Channel => "no permission to access one of the channels used as arguments",
        DenialReason::Database => "no permission",
    };
    format!(
        "NOPERM ACLs rules changed between the moment the transaction was accumulated and the EXEC call. This command is no longer allowed for the following reason: {why}"
    )
}

/// the error SORT and SORT_RO raise themselves for a user without read access to every key: a BY
/// pattern with '*' or any GET option, at the first such option of valkey's own option loop. ACL
/// DRYRUN does not see it (probe S1); a syntax error first, and a LIMIT that is not two integers
/// (valkey's string2ll), take precedence
pub fn sort_denial(argv: &[Bytes]) -> Option<&'static str> {
    crate::options::sort_options(argv, eq(&argv[0], "sort")).denial
}

/// valkey's check behind the BY and GET options of SORT and SORT_RO in one selector
/// (ACLUserCheckCmdWithUnrestrictedKeyAccess with CMD_KEY_ACCESS): the selector alone must allow
/// `db`, the command, a read of the source, a write of the STORE destination, and a read of every
/// key. the selector is given by its fields of ACL GETUSER or GETROLE; a form valkey does not print
/// fails closed. `sole`: the user has this selector and no other one, nor a role, and ACL DRYRUN has
/// allowed `argv`, so it is this selector that allows it. only then does `~*`, which valkey prints for
/// two different grants, count for an empty key name
pub fn sorts_every_key(
    commands: &[u8],
    keys: &[u8],
    databases: &[u8],
    db: u8,
    argv: &[Bytes],
    sole: bool,
) -> bool {
    let db_ok = match databases {
        b"alldbs" => true,
        dbs => dbs.strip_prefix(b"db=").is_some_and(|list| {
            list.split(|&c| c == b',')
                .any(|d| d == db.to_string().as_bytes())
        }),
    };
    if !db_ok || !runs_sort(commands, argv) {
        return false;
    }
    // valkey prints `~*` for allkeys and also for the pattern `%RW~*`, and only allkeys holds an empty
    // key name. unless the selector is the sole one, it is read as the pattern below
    if sole && keys == b"~*" {
        return true;
    }
    let rules = || keys.split(|&c| c == b' ').filter_map(key_rule);
    rules().any(|(read, _, pattern)| read && pattern == b"*")
        && rules().any(|(read, _, pattern)| read && covers(pattern, &argv[1]))
        && sort_destination(argv)
            .is_none_or(|key| rules().any(|(_, write, pattern)| write && covers(pattern, key)))
}

/// a key rule as valkey prints it (`~p`, `%R~p`, `%W~p`): whether it reads and writes, its pattern
fn key_rule(rule: &[u8]) -> Option<(bool, bool, &[u8])> {
    if let Some(pattern) = rule.strip_prefix(b"~") {
        return Some((true, true, pattern));
    }
    if let Some(pattern) = rule.strip_prefix(b"%R~") {
        return Some((true, false, pattern));
    }
    Some((false, true, rule.strip_prefix(b"%W~")?))
}

/// the destination whose permission valkey asks for (sortGetKeys in db.c): that of the last STORE,
/// found without a look at the other options, so also behind one that ends SORT's own option loop. a port
/// from 9.2.2 (BSD-3-Clause, LICENSE-VALKEY)
fn sort_destination(argv: &[Bytes]) -> Option<&Bytes> {
    if !eq(&argv[0], "sort") {
        return None;
    }
    let mut destination = None;
    let mut i = 2;
    while i < argv.len() {
        let option = c_string(&argv[i]);
        i += if eq(option, "limit") {
            3
        } else if eq(option, "get") || eq(option, "by") {
            2
        } else if eq(option, "store") && i + 1 < argv.len() {
            destination = Some(&argv[i + 1]);
            2
        } else {
            1
        };
    }
    destination
}

/// whether the command rules of a selector, replayed in their order as valkey does, allow this SORT
/// or SORT_RO: `+@all` or `-@all`, then +/- commands, categories and first-argument rules
/// (`+sort|key`, which allows that source key only). a blank ends a rule: the grammar of rules.rs lets
/// none into such an argument
fn runs_sort(rules: &[u8], argv: &[Bytes]) -> bool {
    let (command, categories) = if eq(&argv[0], "sort") {
        ("sort", &SORT_CATEGORIES)
    } else {
        ("sort_ro", &SORT_RO_CATEGORIES)
    };
    let mut rules = rules.split(|&c| c == b' ');
    let mut allowed = match rules.next() {
        Some(b"+@all") => true,
        Some(b"-@all") => false,
        _ => return false,
    };
    let mut first_argument = false;
    for rule in rules {
        let (allow, name) = match rule {
            [b'+', name @ ..] => (true, name),
            [b'-', name @ ..] => (false, name),
            _ => return false,
        };
        let (name, argument) = match name.iter().position(|&c| c == b'|') {
            Some(at) => (&name[..at], Some(&name[at + 1..])),
            None => (name, None),
        };
        let ours = match name.strip_prefix(b"@") {
            Some(category) => categories.iter().any(|c| eq(category, c)),
            None => eq(name, command),
        };
        match argument {
            _ if !ours => {}
            None => (allowed, first_argument) = (allow, false),
            Some(_) if !allow => return false,
            Some(argument) => {
                first_argument |= argument.eq_ignore_ascii_case(c_string(&argv[1]));
            }
        }
    }
    allowed || first_argument
}

/// valkey 9.2.2's ACL categories of SORT and SORT_RO (commands/sort.json, sort_ro.json)
pub const SORT_CATEGORIES: [&str; 6] = ["dangerous", "list", "set", "slow", "sortedset", "write"];
pub const SORT_RO_CATEGORIES: [&str; 6] = ["dangerous", "list", "read", "set", "slow", "sortedset"];

/// ACL DIGEST over the client view of ACL LIST: SHA-256 hex of its lines, each ended by
/// a newline. equal on every node with the same ACL and free of ValkeyRaft's names, but not the
/// value valkey would compute for the same rules
pub fn digest(lines: &[Vec<u8>]) -> String {
    let mut hasher = Sha256::new();
    for line in lines {
        hasher.update(line);
        hasher.update(b"\n");
    }
    hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn b(s: &'static str) -> Bytes {
    Bytes::from_static(s.as_bytes())
}

#[cfg(test)]
mod tests;
