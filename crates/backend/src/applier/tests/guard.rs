//! the guard of level 1: what every node of one level has to send to its
//! backend alike, a hash for each group, so that a failure names what changed

use valkeyraft_cmd::{acl, script::guard_preamble, spop};
use valkeyraft_proto::{SCRIPT_GUARD, script::Code, script::guard_id};

use super::*;
use crate::{profile, rdb, script};

const SCRIPTS: &str = "30b98862cd5fa953d97f4d3e731cb31b29e48f8a6cf801cb86093fef5fd34dcb";
const ACL: &str = "40140d6a9d41ed9dfb5a65abe3c5ba0e844b3445d9e63803874a31b141ee54cc";
const PROFILE: &str = "ca68b1da1962b2368832621ff034e1d1419d237ae6e830aaef36bee47894ddc8";

/// SHA-256 over the texts, each with its name and both with their lengths before them
fn hash(texts: &[(&str, &[u8])]) -> String {
    let mut framed = Vec::new();
    for part in texts
        .iter()
        .flat_map(|&(name, text)| [name.as_bytes(), text])
    {
        framed.extend_from_slice(&(part.len() as u64).to_be_bytes());
        framed.extend_from_slice(part);
    }
    acl::password_hash(&framed)
}

fn held(group: &str, texts: &[(&str, &[u8])], want: &str) {
    assert_eq!(
        hash(texts),
        want,
        "{group} changed, and two nodes of level 1 have to have the same. if the change is meant: \
         before 1.0.0 put the new hash (left) into the held value in the same commit, from 1.0.0 on \
         level 1 is fixed and the change needs a new level (see \
         docs/decisions.md section 11)"
    );
}

/// the scripts that the planner of a window writes out itself, around a text of the entry or not
fn rendered() -> Vec<(&'static str, BytesMut)> {
    let mut plan = SilentPlan {
        wire: BytesMut::new(),
        steps: 0,
        mark: false,
        switch: false,
        check_counters: false,
    };
    let argv = |words: &[&'static str]| -> Vec<Bytes> {
        words.iter().map(|&word| Bytes::from(word)).collect()
    };
    let mut out = Vec::new();
    plan.recorded("record()", &[], std::iter::empty(), "attempt");
    out.push(("record", plan.wire.split()));
    plan.reap(&argv(&["key"]), 1, "attempt");
    out.push(("reap", plan.wire.split()));
    let eval = argv(&["EVAL", "body", "0"]);
    for (name, expected) in [("checked status", OK), ("checked bulk", b"$1\r\n1\r\n")] {
        plan.script_exact(&eval, expected, "attempt").unwrap();
        out.push((name, plan.wire.split()));
    }
    let call = argv(&["EVAL", "of the helper", "1", "key", "argument"]);
    for (name, helper) in [
        ("spop helper", ReplyHelper::Spop),
        ("older spop helper", ReplyHelper::LegacySpop),
        ("xadd helper", ReplyHelper::Xadd),
    ] {
        plan.helper(helper, &call, "attempt").unwrap();
        out.push((name, plan.wire.split()));
    }
    out
}

/// every script that the applier sends in a transaction
#[test]
fn the_scripts_of_the_applier_are_those_of_level_1() {
    let guard = Bytes::from_static(SCRIPT_GUARD.as_bytes());
    let code = Code::new(
        guard_id(&guard).unwrap(),
        false,
        Bytes::from_static(b"source"),
        Bytes::from_static(b"function"),
    );
    let wrapper = code.unwrap().wrapper(&guard).unwrap();
    let rendered = rendered();
    let mut texts: Vec<(&str, &[u8])> = [
        ("REAP_LUA", REAP_LUA),
        ("REPORT_LUA", REPORT_LUA),
        // no level: equal data, it only answers which keys are due
        ("LOOK_LUA", LOOK_LUA),
        ("BEGIN_BUDGET", BEGIN_BUDGET),
        ("END_BUDGET", END_BUDGET),
        ("STATS_LUA", STATS_LUA),
        ("RUN_STATS_LUA", RUN_STATS_LUA),
        ("SELECT_STATS_LUA", SELECT_STATS_LUA),
        ("record.lua", RECORD_LUA),
        ("MARK_LUA", MARK_LUA),
        ("FLUSH_CLIENT_DBS_LUA", FLUSH_CLIENT_DBS_LUA),
        ("SEED_ERRORS_LUA", SEED_ERRORS_LUA),
        ("PREPARE_LUA", PREPARE_LUA),
        ("PUBLISH_LUA", PUBLISH_LUA),
        ("REGISTER", script::REGISTER),
        ("ALIAS", script::ALIAS),
        ("FLUSH", script::FLUSH),
        ("spop", spop::LUA),
        ("spop of the older build", spop::LUA_1),
        ("spop without a reply", ReplyHelper::Spop.source()),
        (
            "older spop without a reply",
            ReplyHelper::LegacySpop.source(),
        ),
        ("xadd", ReplyHelper::Xadd.source()),
        ("guard of scripts", guard_preamble()),
    ]
    .map(|(name, text)| (name, text.as_bytes()))
    .into();
    texts.push(("wrapper of a script", &wrapper));
    texts.extend(rendered.iter().map(|(name, wire)| (*name, &wire[..])));
    held("a script of the applier", &texts, SCRIPTS);
}

#[test]
fn the_initial_acl_commands_are_those_of_level_1() {
    let password = acl::password_hash(b"held password");
    let builds = [
        ("without a password", None),
        ("with one", Some(password.as_str())),
    ];
    let commands: Vec<(&str, Bytes)> = builds
        .into_iter()
        .flat_map(|(name, hash)| {
            let commands = acl::initial_users(hash).into_iter();
            // argc before the words of each command, which holds the border between two commands
            commands.flat_map(move |argv| {
                let argc = Bytes::from(argv.len().to_string());
                let parts = std::iter::once(argc).chain(argv);
                parts.map(move |part| (name, part))
            })
        })
        .collect();
    let texts: Vec<(&str, &[u8])> = commands.iter().map(|(n, word)| (*n, &word[..])).collect();
    held("an initial ACL command", &texts, ACL);
}

#[test]
fn the_execution_profile_is_that_of_level_1() {
    let bulk = profile::BACKEND_BULK_LEN.to_string();
    // the check of `databases` compares with this and not with the text of the setting
    let state_db = STATE_DB.to_string();
    let probe = profile::script();
    let mut texts = vec![
        ("profile", profile::PROFILE),
        ("image", profile::PROFILE_IMAGE),
        ("GLIBC_TUNABLES", profile::GLIBC_TUNABLES),
        ("probe", probe.as_str()),
        ("module", ALLOWED_MODULE),
        ("warned only", WARNED_ONLY),
        ("state db", state_db.as_str()),
    ];
    texts.extend(wanted_settings(&bulk));
    texts.extend(profile::PROFILE_MATH);
    let mut texts: Vec<(&str, &[u8])> = texts
        .iter()
        .map(|&(n, text)| (n, text.as_bytes()))
        .collect();
    texts.push(("RDB of a take", rdb::START));
    held("the execution profile", &texts, PROFILE);
}
