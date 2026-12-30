//! workspace tests for the origin command registry and the applier's accepted shapes

use bytes::Bytes;

use crate::{
    Class, ReplyHelper, Route, fullname, normalize,
    normalize::XADD_LUA,
    option_cases, resolve,
    spop::{Candidates, LUA_1, asks},
    table::COMMANDS,
};

pub fn arguments(line: &'static str) -> Vec<Bytes> {
    line.split_ascii_whitespace().map(Bytes::from).collect()
}

/// use proxy arity for pass-through commands, and valid options where the origin parses them
pub fn registered() -> impl Iterator<Item = (String, Route, Vec<Bytes>)> {
    COMMANDS.iter().flat_map(|top| {
        let (parent, commands) = match top.class {
            Class::Sub(subs) => (Some(top), subs),
            _ => (None, std::slice::from_ref(top)),
        };
        commands.iter().filter_map(move |cmd| {
            let expected = match cmd.class {
                Class::Block | Class::Write => Route::Write,
                Class::Read => Route::Read,
                Class::Script => Route::Script(crate::script::command(parent, cmd)),
                Class::Local | Class::Txn | Class::Design(_) | Class::Sub(_) => {
                    return None;
                }
            };
            let argv = match cmd.name {
                "blmove" => arguments("BLMOVE list dest LEFT RIGHT 1"),
                "blmpop" => arguments("BLMPOP 1 2 a b LEFT COUNT 2"),
                "bzmpop" => arguments("BZMPOP 1 2 a b MIN COUNT 2"),
                "msetex" => arguments("MSETEX 1 k v"),
                "xadd" => arguments("XADD stream 1-0 f v"),
                "xread" => arguments("XREAD STREAMS stream 0"),
                "xtrim" => arguments("XTRIM stream MAXLEN 5"),
                "eval" | "eval_ro" => [cmd.name, "return 1", "0"].map(Bytes::from).into(),
                "evalsha" | "evalsha_ro" => {
                    [cmd.name, "0000000000000000000000000000000000000000", "0"]
                        .map(Bytes::from)
                        .into()
                }
                _ => {
                    let mut argv: Vec<_> = parent
                        .iter()
                        .map(|p| p.name)
                        .chain(std::iter::once(cmd.name))
                        .map(Bytes::from)
                        .collect();
                    argv.resize(
                        usize::from(cmd.arity.unsigned_abs()),
                        Bytes::from_static(b"1"),
                    );
                    argv
                }
            };
            Some((fullname(parent, cmd), expected, argv))
        })
    })
}

pub fn option_forms() -> impl Iterator<Item = (&'static str, Vec<Bytes>)> {
    option_cases::CASES
        .iter()
        .map(|&(sample, _)| (sample, arguments(sample)))
}

/// a native data command in the registry, separate from generated helpers and internal control
pub fn registered_native(argv: &[Bytes]) -> bool {
    resolve(argv)
        .is_ok_and(|(_, cmd)| matches!(cmd.class, Class::Read | Class::Write | Class::Block))
}

/// the helper of a SPOP as the origin proposes it when its backend answered with `members`
pub fn spop_with_candidates(argv: &[Bytes], members: &[Bytes]) -> Vec<Bytes> {
    let commands = [argv.to_vec()];
    let ask = &asks(&commands)[0];
    let mut candidates = Candidates::default();
    candidates.add(ask, ask.needed + ask.spares, members.to_vec());
    let (mut lists, _) = candidates.fit(usize::MAX);
    let mut helper = normalize(argv, 1, 2, 0).unwrap().cmds.remove(0);
    lists.remove(0).join(&mut helper);
    helper
}

/// keep these fixtures after the origin stops emitting the pre-SP1 forms
pub fn historical_helpers() -> [(ReplyHelper, Vec<Bytes>); 2] {
    [
        (
            ReplyHelper::LegacySpop,
            ["EVAL", LUA_1, "1", "set", "2", "1"]
                .map(Bytes::from)
                .into(),
        ),
        (
            ReplyHelper::Xadd,
            ["EVAL", XADD_LUA, "1", "stream", "1000", "1", "*", "f", "v"]
                .map(Bytes::from)
                .into(),
        ),
    ]
}
