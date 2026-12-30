use bytes::Bytes;
use valkeyraft_cmd::script;
use valkeyraft_proto::script::{self as wire, Call, Code, Source};

pub const DB: u8 = 3;
pub const BODY: &str = "return redis.call('SET', KEYS[1], 'v', 'PXAT', ARGV[1])";

// the origin supplies these operations to the normalizer after it resolves the public command.
// the backend deadline test runs the same forms through the real script applier.
pub fn forms(code: &Code) -> [(&'static str, Vec<Bytes>, Option<i64>); 4] {
    let install = vec![
        wire::guard(Bytes::from_static(script::guard_preamble().as_bytes())).unwrap(),
        code.operation(false),
        wire::activate(&code.id),
    ];
    let call = |source, at: i64| {
        Call {
            id: &code.id,
            source,
            read_only: false,
            seed: 1,
            numkeys: 1,
            input: &[Bytes::from_static(b"target"), Bytes::from(at.to_string())],
        }
        .operation()
    };
    let eval_at = 4_102_444_800_001;
    let sha_at = 4_102_444_800_002;
    let mut eval = install.clone();
    eval.push(call(Source::Eval, eval_at));
    [
        ("SCRIPT LOAD", script::prepared_command(install), None),
        (
            "EVALSHA",
            script::prepared_command(vec![call(Source::Sha, sha_at)]),
            Some(sha_at),
        ),
        (
            "SCRIPT FLUSH",
            script::prepared_command(vec![wire::flush()]),
            None,
        ),
        ("EVAL", script::prepared_command(eval), Some(eval_at)),
    ]
}
