//! versioned scripting operations inside Entry::cmds

use bytes::{Bytes, BytesMut};
use sha2::{Digest, Sha256};

// stock Valkey rejects this unknown command while queuing MULTI
pub const OP: &[u8] = b"__vr:script";
const ABI: &[u8] = b"1";
pub const MAX_SOURCE: usize = 64 * 1024;
pub const MAX_FUNCTION: usize = 256 * 1024;
pub const MAX_GUARD: usize = 128 * 1024;
/// keys and arguments of all script calls of one entry. valkey interns them in Lua before the guard
/// runs, and values made to share one hash cost the square of their number
pub const MAX_INPUTS: usize = 16 * 1024;
pub const WORK_LIMIT: u64 = 1_000_000;
pub const MEMORY_LIMIT: u64 = 8 * 1024 * 1024;
pub const BUDGET: &str = "__vr:script:budget";
pub const ALIASES: &str = "__vr:script:aliases";
pub const CODE: &str = "__vr:script:code";
pub const GUARDS: &str = "__vr:script:guards";
pub const META: &str = "__vr:script:meta";
pub const FIFO: &str = "__vr:script:fifo";
pub const REJECTED: &str = "__vr:script:rejected";
pub const PRIVATE_KEYS: [&str; 7] = [ALIASES, CODE, GUARDS, META, FIFO, REJECTED, BUDGET];
pub const NOSCRIPT: &[u8] = b"-NOSCRIPT No matching script.\r\n";

pub fn in_value(value: &crate::Value) -> bool {
    matches!(value, crate::Value::Entry(entry) if entry.cmds.iter().any(|argv| {
        argv.first().is_some_and(|name| name.as_ref() == OP)
    }))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Code {
    pub id: Bytes,
    pub guard: Bytes,
    pub sha: Bytes,
    pub read_only: bool,
    pub source: Bytes,
    pub function: Bytes,
}

impl Code {
    pub fn new(guard: Bytes, read_only: bool, source: Bytes, function: Bytes) -> Option<Self> {
        if !hex(&guard, 64) || source.len() > MAX_SOURCE || function.len() > MAX_FUNCTION {
            return None;
        }
        let mut hash = Sha256::new();
        for field in [ABI, &guard, flag(read_only), &source, &function] {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        Some(Self {
            id: Bytes::from(format!("{:x}", hash.finalize())),
            sha: sha1(&source),
            guard,
            read_only,
            source,
            function,
        })
    }

    /// a record can be staged for the current entry without changing the registry
    pub fn operation(&self, persistent: bool) -> Vec<Bytes> {
        vec![
            b(OP),
            b(ABI),
            b(if persistent { b"register" } else { b"define" }),
            self.id.clone(),
            self.guard.clone(),
            self.sha.clone(),
            b(flag(self.read_only)),
            self.source.clone(),
            self.function.clone(),
        ]
    }

    /// the guard is shared storage and is charged separately
    pub fn registry_bytes(&self) -> usize {
        const BOOKKEEPING: usize = 512;
        BOOKKEEPING + self.source.len() + self.function.len()
    }

    /// the guard is an expression whose value is its entry function. the call follows on the same
    /// line, and the function that holds the client's body has no name of the guard in its scope
    pub fn wrapper(&self, guard: &[u8]) -> Option<Bytes> {
        if guard_id(guard)? != self.guard {
            return None;
        }
        let mut out = BytesMut::with_capacity(guard.len() + self.function.len() + 96);
        out.extend_from_slice(guard);
        out.extend_from_slice(b"('");
        out.extend_from_slice(&self.id);
        out.extend_from_slice(b"', ");
        out.extend_from_slice(&self.function);
        out.extend_from_slice(b")");
        Some(out.freeze())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Eval,
    Sha,
    Temporary,
}

impl Source {
    fn name(self) -> &'static [u8] {
        match self {
            Self::Eval => b"eval",
            Self::Sha => b"sha",
            Self::Temporary => b"temporary",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Call<'a> {
    pub id: &'a Bytes,
    pub source: Source,
    pub read_only: bool,
    pub seed: u32,
    pub numkeys: usize,
    pub input: &'a [Bytes],
}

impl Call<'_> {
    pub fn operation(&self) -> Vec<Bytes> {
        let mut out = vec![
            b(OP),
            b(ABI),
            b(b"call"),
            self.id.clone(),
            b(self.source.name()),
            b(flag(self.read_only)),
            Bytes::from(self.seed.to_string()),
            Bytes::from(self.numkeys.to_string()),
        ];
        out.extend_from_slice(self.input);
        out
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Operation<'a> {
    Guard { id: &'a Bytes, text: &'a Bytes },
    Record { code: Code, persistent: bool },
    Activate(&'a Bytes),
    Call(Call<'a>),
    Flush,
}

impl<'a> Operation<'a> {
    /// None is an ordinary native command. A marked command is either valid or an error.
    pub fn parse(argv: &'a [Bytes]) -> Result<Option<Self>, &'static str> {
        if argv.first().is_none_or(|name| name.as_ref() != OP) {
            return Ok(None);
        }
        let [_, abi, op, args @ ..] = argv else {
            return Err("invalid script operation");
        };
        if abi.as_ref() != ABI {
            return Err("unknown script ABI");
        }
        let parsed = match (op.as_ref(), args) {
            (b"guard", [id, text]) if guard_id(text).as_ref() == Some(id) => {
                Self::Guard { id, text }
            }
            (b"register" | b"define", [id, guard, sha, flag, source, function]) => {
                let read_only = read_flag(flag)?;
                let code = Code::new(guard.clone(), read_only, source.clone(), function.clone())
                    .filter(|code| code.id == id && code.sha == sha)
                    .ok_or("invalid script record")?;
                Self::Record {
                    code,
                    persistent: op.as_ref() == b"register",
                }
            }
            (b"activate", [id]) if hex(id, 64) => Self::Activate(id),
            (b"call", [id, source, read_only, seed, numkeys, input @ ..]) if hex(id, 64) => {
                let source = match source.as_ref() {
                    b"eval" => Source::Eval,
                    b"sha" => Source::Sha,
                    b"temporary" => Source::Temporary,
                    _ => return Err("invalid script call source"),
                };
                let read_only = read_flag(read_only)?;
                let seed = decimal::<u32>(seed)
                    .filter(|seed| (1..2_147_483_647).contains(seed))
                    .ok_or("invalid script seed")?;
                let numkeys = decimal::<usize>(numkeys)
                    .filter(|count| *count <= input.len())
                    .ok_or("invalid script keys")?;
                Self::Call(Call {
                    id,
                    source,
                    read_only,
                    seed,
                    numkeys,
                    input,
                })
            }
            (b"flush", []) => Self::Flush,
            _ => return Err("invalid script operation"),
        };
        Ok(Some(parsed))
    }
}

pub fn guard(text: Bytes) -> Option<Vec<Bytes>> {
    let id = guard_id(&text)?;
    Some(vec![b(OP), b(ABI), b(b"guard"), id, text])
}

pub fn flush() -> Vec<Bytes> {
    vec![b(OP), b(ABI), b(b"flush")]
}

pub fn activate(id: &Bytes) -> Vec<Bytes> {
    vec![b(OP), b(ABI), b(b"activate"), id.clone()]
}

pub fn guard_id(text: &[u8]) -> Option<Bytes> {
    (text.len() <= MAX_GUARD && text.starts_with(crate::SCRIPT_GUARD.as_bytes()))
        .then(|| Bytes::from(format!("{:x}", Sha256::digest(text))))
}

pub fn sha1(body: &[u8]) -> Bytes {
    Bytes::from(sha1_smol::Sha1::from(body).digest().to_string())
}

fn b(value: &'static [u8]) -> Bytes {
    Bytes::from_static(value)
}

fn flag(value: bool) -> &'static [u8] {
    if value { b"1" } else { b"0" }
}

fn read_flag(value: &[u8]) -> Result<bool, &'static str> {
    match value {
        b"0" => Ok(false),
        b"1" => Ok(true),
        _ => Err("invalid script flag"),
    }
}

fn hex(value: &[u8], len: usize) -> bool {
    value.len() == len && value.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

fn decimal<T: std::str::FromStr>(value: &[u8]) -> Option<T> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(value).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versioned_records_and_calls_round_trip() {
        let guard_text = Bytes::from_static(b"--[[valkeyraft:guard]] return (function() end)()");
        let code = Code::new(
            guard_id(&guard_text).unwrap(),
            false,
            b(b"return ARGV[1]"),
            b(b"function() return ARGV[1] end"),
        )
        .unwrap();
        let input = [b(b"k\0"), b(b"v\0")];
        let call = Call {
            id: &code.id,
            source: Source::Eval,
            read_only: true,
            seed: 42,
            numkeys: 1,
            input: &input,
        };
        assert_eq!(
            Operation::parse(&call.operation()),
            Ok(Some(Operation::Call(call)))
        );
        assert_eq!(
            Operation::parse(&code.operation(true)),
            Ok(Some(Operation::Record {
                code: code.clone(),
                persistent: true,
            }))
        );
        let expected = format!(
            "--[[valkeyraft:guard]] return (function() end)()('{}', function() return ARGV[1] end)",
            String::from_utf8_lossy(&code.id)
        );
        assert_eq!(code.wrapper(&guard_text).unwrap(), expected);
        assert!(code.wrapper(b"another guard").is_none());
        let mut invalid = code.operation(true);
        invalid[1] = b(b"2");
        assert_eq!(Operation::parse(&invalid), Err("unknown script ABI"));
        invalid[1] = b(ABI);
        invalid[8] = b(b"function() return 1 end");
        assert_eq!(Operation::parse(&invalid), Err("invalid script record"));
        assert_eq!(Operation::parse(&[b(b"SET")]), Ok(None));
    }
}
