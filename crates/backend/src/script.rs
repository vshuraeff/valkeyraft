//! registry state and preflight for one ordered entry

use std::collections::{HashMap, VecDeque};
use std::sync::OnceLock;

use bytes::{Bytes, BytesMut};
use valkeyraft_proto::script::{
    self as wire, ALIASES, CODE, Code, FIFO, GUARDS, META, Operation, Source,
};
use valkeyraft_resp::{encode, parse_bulk, split_array};

use crate::{Error, Result, conn::Conn};

const MAX_RECORDS: usize = 10_000;
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_ENTRY_WRAPPERS: usize = 1000;
const MAX_WRAPPER_BYTES: usize = 64 * 1024 * 1024;
const GUARD_OVERHEAD: usize = 256;

pub(crate) const REGISTER: &str = "redis.call('SELECT','16')
    for i=8,#ARGV,3 do
      if redis.call('LPOP',KEYS[1]) ~= ARGV[i] then error('invalid script FIFO') end
      redis.call('HDEL',KEYS[2],ARGV[i]); redis.call('HDEL',KEYS[3],ARGV[i]);
      redis.call('HDEL',KEYS[4],ARGV[i+1]);
      if ARGV[i+2] ~= '' then redis.call('HDEL',KEYS[5],ARGV[i+2]) end
    end
    redis.call('HSET',KEYS[2],ARGV[1],ARGV[2]);
    redis.call('HSET',KEYS[3],ARGV[1],ARGV[3]);
    redis.call('HSET',KEYS[4],ARGV[4],ARGV[7] .. ARGV[1]);
    redis.call('HSET',KEYS[5],ARGV[5],ARGV[6]);
    redis.call('RPUSH',KEYS[1],ARGV[1]);
    return ARGV[4]";
pub(crate) const ALIAS: &str = "redis.call('SELECT','16'); redis.call('HSET',KEYS[1],ARGV[1],ARGV[3] .. ARGV[2]); return ARGV[1]";
pub(crate) const FLUSH: &str =
    "redis.call('SELECT','16'); redis.call('DEL',KEYS[1]); return redis.status_reply('OK')";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    RetryEval,
    MissingSha,
    ConflictingBody,
    RegistryLimit,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Meta {
    id: Bytes,
    sha: Bytes,
    native: Bytes,
    guard: Bytes,
    read_only: bool,
    code_bytes: usize,
    guard_bytes: usize,
}

impl Meta {
    fn of(code: &Code, guard: &Bytes, wrapper: &[u8]) -> Self {
        Self {
            id: code.id.clone(),
            sha: code.sha.clone(),
            native: wire::sha1(wrapper),
            guard: code.guard.clone(),
            read_only: code.read_only,
            code_bytes: code.registry_bytes(),
            guard_bytes: guard.len() + GUARD_OVERHEAD,
        }
    }

    fn encode(&self) -> Bytes {
        packed(&[
            self.id.clone(),
            self.sha.clone(),
            self.native.clone(),
            self.guard.clone(),
            b(if self.read_only { "1" } else { "0" }),
            number(self.code_bytes),
            number(self.guard_bytes),
        ])
    }

    fn decode(raw: &[u8]) -> Option<Self> {
        let parts = split_array(raw).ok()?;
        let [id, sha, native, guard, read_only, code_bytes, guard_bytes] = parts.as_slice() else {
            return None;
        };
        let read_only = match parse_bulk(read_only)? {
            b"0" => false,
            b"1" => true,
            _ => return None,
        };
        Some(Self {
            id: parse_id(id, 64)?,
            sha: parse_id(sha, 40)?,
            native: parse_id(native, 40)?,
            guard: parse_id(guard, 64)?,
            read_only,
            code_bytes: parse_number(code_bytes, wire::MAX_SOURCE + wire::MAX_FUNCTION + 512)?,
            guard_bytes: parse_number(guard_bytes, wire::MAX_GUARD + GUARD_OVERHEAD)?,
        })
    }
}

#[derive(Clone, Default)]
pub struct Registry {
    order: VecDeque<Bytes>,
    records: HashMap<Bytes, Meta>,
    shas: HashMap<Bytes, Bytes>,
    guards: HashMap<Bytes, usize>,
    used: usize,
}

impl Registry {
    /// Decode ordered metadata captured in the same backend read as the origin's aliases.
    pub fn decode_snapshot(raw: &[u8]) -> Option<Self> {
        let rows = split_array(raw).ok()?;
        if rows.len() > MAX_RECORDS {
            return None;
        }
        let mut registry = Self::default();
        for row in rows {
            let meta = Meta::decode(parse_bulk(row)?)?;
            if !registry.insert_unique(meta) {
                return None;
            }
        }
        (registry.used <= MAX_BYTES).then_some(registry)
    }

    /// Simulate a client activation for later observations in the same EXEC.
    pub fn observe_activation(&mut self, code: &Code, guard: &[u8]) -> Option<Vec<(Bytes, Bytes)>> {
        if self.records.contains_key(&code.id) {
            return Some(Vec::new());
        }
        if self.shas.contains_key(&code.sha) {
            return None;
        }
        let guard = Bytes::copy_from_slice(guard);
        let wrapper = code.wrapper(&guard)?;
        let meta = Meta::of(code, &guard, &wrapper);
        Some(
            self.register(meta, MAX_RECORDS, MAX_BYTES)
                .into_iter()
                .map(|(removed, _)| (removed.sha, removed.id))
                .collect(),
        )
    }

    pub(crate) async fn read(conn: &mut Conn) -> Result<Self> {
        let fifo = conn
            .call(&["LRANGE", FIFO, "0", &MAX_RECORDS.to_string()])
            .await?;
        let ids = split_array(&fifo)?;
        if ids.len() > MAX_RECORDS {
            return Err(invalid("registry count"));
        }
        let mut state = Self::default();
        for chunk in ids.chunks(256) {
            let mut argv = vec![b("HMGET"), b(META)];
            for id in chunk {
                argv.push(parse_id(id, 64).ok_or_else(|| invalid("FIFO id"))?);
            }
            let metas = conn.call(&argv).await?;
            let metas = split_array(&metas)?;
            if metas.len() != chunk.len() {
                return Err(invalid("registry metadata count"));
            }
            for (expected, item) in argv[2..].iter().zip(metas) {
                let meta = parse_bulk(item)
                    .and_then(Meta::decode)
                    .filter(|meta| meta.id == expected)
                    .ok_or_else(|| invalid("registry metadata"))?;
                if !state.insert_unique(meta) {
                    return Err(invalid("duplicate registry record"));
                }
            }
        }
        if state.used > MAX_BYTES {
            return Err(invalid("registry bytes"));
        }
        Ok(state)
    }

    fn insert_unique(&mut self, meta: Meta) -> bool {
        if self.records.contains_key(&meta.id) || self.shas.contains_key(&meta.sha) {
            return false;
        }
        self.insert(meta);
        true
    }

    fn insert(&mut self, meta: Meta) {
        let guard = self.guards.entry(meta.guard.clone()).or_default();
        if *guard == 0 {
            self.used += meta.guard_bytes;
        }
        *guard += 1;
        self.used += meta.code_bytes;
        self.order.push_back(meta.id.clone());
        self.shas.insert(meta.sha.clone(), meta.id.clone());
        self.records.insert(meta.id.clone(), meta);
    }

    fn evict(&mut self) -> (Meta, bool) {
        let oldest = self
            .order
            .pop_front()
            .expect("registry capacity requires a record");
        let meta = self.records.remove(&oldest).expect("known FIFO record");
        self.shas.remove(&meta.sha);
        self.used -= meta.code_bytes;
        let count = self.guards.get_mut(&meta.guard).expect("live guard");
        *count -= 1;
        let last = *count == 0;
        if last {
            self.guards.remove(&meta.guard);
            self.used -= meta.guard_bytes;
        }
        (meta, last)
    }

    fn register(&mut self, meta: Meta, count: usize, bytes: usize) -> Vec<(Meta, bool)> {
        let mut removed = Vec::new();
        while self.order.len() == count
            || self.used
                + meta.code_bytes
                + if self.guards.contains_key(&meta.guard) {
                    0
                } else {
                    meta.guard_bytes
                }
                > bytes
        {
            removed.push(self.evict());
        }
        self.insert(meta);
        removed
    }
}

#[derive(Debug)]
pub(crate) enum Step {
    Native,
    Registry {
        argv: Vec<Bytes>,
        expected: Bytes,
    },
    Call {
        native: Bytes,
        identity: Bytes,
        read_only: bool,
        seed: u32,
        keys: usize,
        refresh: Option<(Vec<Bytes>, Bytes)>,
    },
}

struct Wrapper {
    id: Bytes,
    native: Bytes,
    bytes: usize,
    text: Option<Bytes>,
}

pub(crate) type LoadedWrappers = HashMap<Bytes, (Bytes, usize)>;

pub(super) fn required_calls(steps: &[Step]) -> usize {
    steps
        .iter()
        .rposition(|step| {
            matches!(
                step,
                Step::Call {
                    read_only: false,
                    ..
                }
            )
        })
        .map_or(0, |last| last + 1)
}

/// Only exact normalization helpers can reach a native script position outside a guarded call.
pub(super) fn unverified_native_script(entry: &valkeyraft_proto::Entry) -> Option<&[u8]> {
    entry.cmds.iter().find_map(|argv| {
        let name = argv.first()?;
        let uses_script = [
            b"eval".as_slice(),
            b"eval_ro",
            b"evalsha",
            b"evalsha_ro",
            b"fcall",
            b"fcall_ro",
            b"script",
            b"function",
        ]
        .into_iter()
        .any(|verb| name.eq_ignore_ascii_case(verb));
        (uses_script
            && !matches!(
                valkeyraft_cmd::unused_reply(argv),
                valkeyraft_cmd::UnusedReply::Helper(_) | valkeyraft_cmd::UnusedReply::Skip
            ))
        .then_some(name.as_ref())
    })
}

fn ordered_guard() -> &'static [u8] {
    valkeyraft_cmd::script::guard_preamble().as_bytes()
}

pub(crate) struct Plan {
    pub(crate) steps: Vec<Step>,
    registry: Option<Registry>,
    wrappers: HashMap<Bytes, Wrapper>,
    checked: Vec<Meta>,
}

impl Plan {
    pub(crate) fn prepare(
        entry: &valkeyraft_proto::Entry,
        registry: &Registry,
    ) -> Result<std::result::Result<Self, Rejection>> {
        // Every persisted guard in ABI 1 was generated by this compiler.
        for argv in &entry.cmds {
            if let [name, _, kind, _, text] = argv.as_slice()
                && name.as_ref() == wire::OP
                && kind.as_ref() == b"guard"
                && text.as_ref() != ordered_guard()
            {
                return Err(invalid("unknown script guard text"));
            }
        }
        plan(entry, registry, MAX_RECORDS, MAX_BYTES)
    }

    /// verify consulted metadata at the actual backend prefix, then ensure the native cache
    pub(crate) async fn load(
        &mut self,
        conn: &mut Conn,
        loaded: &mut LoadedWrappers,
    ) -> Result<()> {
        for records in self.checked.chunks(256) {
            let mut argv = vec![b("HMGET"), b(META)];
            argv.extend(records.iter().map(|meta| meta.id.clone()));
            let frame = conn.call(&argv).await?;
            let parts = split_array(&frame)?;
            if parts.len() != records.len() {
                return Err(invalid("script preflight replies"));
            }
            for (expected, part) in records.iter().zip(parts) {
                let valid = parse_bulk(part).and_then(Meta::decode).as_ref() == Some(expected);
                if !valid {
                    return Err(invalid("script preflight record"));
                }
            }
        }
        static GUARD_ID: OnceLock<Bytes> = OnceLock::new();
        let guard_id =
            GUARD_ID.get_or_init(|| wire::guard_id(ordered_guard()).expect("bounded guard"));
        for expected in &self.checked {
            let code = read_code(conn, &expected.id).await?;
            if code.sha != expected.sha
                || code.guard != expected.guard
                || code.guard != guard_id
                || code.read_only != expected.read_only
                || code.registry_bytes() != expected.code_bytes
            {
                return Err(invalid("script preflight code"));
            }
        }
        if self.wrappers.is_empty() {
            return Ok(());
        }
        let mut native = Vec::with_capacity(self.wrappers.len() + 2);
        native.extend([b("SCRIPT"), b("EXISTS")]);
        for wrapper in self.wrappers.values() {
            native.push(wrapper.native.clone());
        }
        let frame = conn.call(&native).await?;
        let presence = split_array(&frame)?;
        if presence.len() != self.wrappers.len() {
            return Err(invalid("native wrapper presence"));
        }
        let mut needed = Vec::new();
        let mut reset = false;
        let mut needed_bytes = 0;
        for (wrapper, present) in self.wrappers.values_mut().zip(presence) {
            let native = &wrapper.native;
            if !matches!(present, b":0\r\n" | b":1\r\n") {
                return Err(invalid("native wrapper presence"));
            }
            match loaded.get(native) {
                Some((id, _)) if id != &wrapper.id => return Err(invalid("wrapper hash conflict")),
                Some(_) if present == b":1\r\n" => continue,
                None if present == b":1\r\n" => reset = true,
                _ => {}
            }
            needed_bytes += wrapper.bytes;
            needed.push(wrapper);
        }
        let loaded_bytes = loaded.values().map(|(_, bytes)| *bytes).sum::<usize>();
        if reset
            || loaded.len() + needed.len() > MAX_ENTRY_WRAPPERS
            || loaded_bytes + needed_bytes > MAX_WRAPPER_BYTES
        {
            conn.expect(&["SCRIPT", "FLUSH", "SYNC"], b"+OK\r\n")
                .await?;
            loaded.clear();
            needed = self.wrappers.values_mut().collect();
        }
        for wrapper in needed {
            let text = match wrapper.text.take() {
                Some(text) => text,
                None => {
                    let code = read_code(conn, &wrapper.id).await?;
                    let guard = hget(conn, GUARDS, &code.guard)
                        .await?
                        .ok_or_else(|| invalid("missing script guard"))?;
                    if guard.as_ref() != ordered_guard() {
                        return Err(invalid("unknown stored script guard text"));
                    }
                    code.wrapper(&guard)
                        .ok_or_else(|| invalid("invalid script guard"))?
                }
            };
            if wire::sha1(&text) != wrapper.native {
                return Err(invalid("wrapper bytes changed"));
            }
            let reply = conn.call(&[b("SCRIPT"), b("LOAD"), text]).await?;
            if parse_bulk(&reply) != Some(wrapper.native.as_ref()) {
                return Err(invalid("loaded wrapper hash"));
            }
            loaded.insert(wrapper.native.clone(), (wrapper.id.clone(), wrapper.bytes));
        }
        Ok(())
    }

    pub(crate) async fn load_read(
        conn: &mut Conn,
        loaded: &mut LoadedWrappers,
        id: Bytes,
        text: Bytes,
    ) -> Result<Bytes> {
        if !text.starts_with(ordered_guard()) {
            return Err(invalid("unknown read script guard text"));
        }
        let native = wire::sha1(&text);
        let wrapper = Wrapper {
            id,
            native: native.clone(),
            bytes: text.len(),
            text: Some(text),
        };
        let mut plan = Self {
            steps: Vec::new(),
            registry: None,
            wrappers: HashMap::from([(native.clone(), wrapper)]),
            checked: Vec::new(),
        };
        plan.load(conn, loaded).await?;
        Ok(native)
    }

    pub(crate) fn commit(self, registry: &mut Registry) {
        if let Some(next) = self.registry {
            *registry = next;
        }
    }
}

fn plan(
    entry: &valkeyraft_proto::Entry,
    registry: &Registry,
    count: usize,
    bytes: usize,
) -> Result<std::result::Result<Plan, Rejection>> {
    let mut out = Plan {
        steps: Vec::with_capacity(entry.cmds.len()),
        registry: None,
        wrappers: HashMap::new(),
        checked: Vec::new(),
    };
    let mut guards = HashMap::new();
    let mut temporary = HashMap::new();
    let mut carried = HashMap::new();
    let mut definitions = HashMap::<Bytes, Code>::new();
    let mut required = HashMap::new();
    let mut missing_eval = false;
    let mut evicted = 0usize;
    for argv in &entry.cmds {
        let current = out.registry.as_ref().unwrap_or(registry);
        let operation = match Operation::parse(argv).map_err(invalid)? {
            Some(Operation::Activate(id)) => {
                if let Some(code) = definitions.get(id) {
                    Some(Operation::Record {
                        code: code.clone(),
                        persistent: true,
                    })
                } else {
                    // the origin saw this body registered and left its record out
                    let Some(meta) = current.records.get(id) else {
                        missing_eval = true;
                        continue;
                    };
                    if let Some(meta) = registry.records.get(id) {
                        required.insert(id.clone(), meta.clone());
                    }
                    let (argv, expected) = alias(&meta.sha, &meta.id, meta.read_only);
                    out.steps.push(Step::Registry { argv, expected });
                    continue;
                }
            }
            other => other,
        };
        let step = match operation {
            None => Step::Native,
            Some(Operation::Guard { id, text }) => {
                guards.insert(id.clone(), text.clone());
                Step::Registry {
                    argv: vec![b("ECHO"), b("OK")],
                    expected: b("$2\r\nOK\r\n"),
                }
            }
            Some(Operation::Record { code, persistent }) => {
                if persistent && current.records.contains_key(&code.id) {
                    if let Some(meta) = registry.records.get(&code.id) {
                        required.insert(code.id.clone(), meta.clone());
                    }
                    let (argv, expected) = alias(&code.sha, &code.id, code.read_only);
                    out.steps.push(Step::Registry { argv, expected });
                    continue;
                }
                if persistent && current.shas.contains_key(&code.sha) {
                    return Ok(Err(Rejection::ConflictingBody));
                }
                let guard = guards
                    .get(&code.guard)
                    .ok_or_else(|| invalid("absent carried guard"))?;
                let text = code
                    .wrapper(guard)
                    .ok_or_else(|| invalid("carried guard"))?;
                let meta = Meta::of(&code, guard, &text);
                if persistent {
                    if count == 0 || meta.code_bytes + meta.guard_bytes > bytes {
                        return Ok(Err(Rejection::RegistryLimit));
                    }
                    let mut argv = vec![
                        b("EVAL"),
                        b(REGISTER),
                        b("5"),
                        b(FIFO),
                        b(META),
                        b(CODE),
                        b(ALIASES),
                        b(GUARDS),
                        meta.id.clone(),
                        meta.encode(),
                        packed(&code.operation(true)),
                        meta.sha.clone(),
                        meta.guard.clone(),
                        guard.clone(),
                        b(if meta.read_only { "1" } else { "0" }),
                    ];
                    let state = out.registry.get_or_insert_with(|| registry.clone());
                    let removed_records = state.register(meta, count, bytes);
                    evicted += removed_records.len();
                    if evicted > MAX_RECORDS + MAX_ENTRY_WRAPPERS {
                        return Ok(Err(Rejection::RegistryLimit));
                    }
                    for (removed, last_guard) in removed_records {
                        argv.extend([
                            removed.id,
                            removed.sha,
                            if last_guard {
                                removed.guard
                            } else {
                                Bytes::new()
                            },
                        ]);
                    }
                    carried.insert(code.id, text);
                    Step::Registry {
                        argv,
                        expected: bulk(&code.sha),
                    }
                } else {
                    temporary.insert(code.id.clone(), meta);
                    carried.insert(code.id.clone(), text);
                    definitions.insert(code.id.clone(), code);
                    Step::Registry {
                        argv: vec![b("ECHO"), b("OK")],
                        expected: b("$2\r\nOK\r\n"),
                    }
                }
            }
            Some(Operation::Call(call)) => {
                let record = if call.source == Source::Temporary {
                    temporary.get(call.id)
                } else {
                    current.records.get(call.id)
                };
                let Some(meta) = record else {
                    if call.source == Source::Eval {
                        missing_eval = true;
                        continue;
                    }
                    if call.source == Source::Sha {
                        return Ok(Err(Rejection::MissingSha));
                    }
                    return Err(invalid("missing entry-local script"));
                };
                let source = carried.get(call.id).cloned();
                if call.source != Source::Temporary
                    && let Some(expected) = registry.records.get(call.id)
                {
                    required.insert(call.id.clone(), expected.clone());
                }
                let native = meta.native.clone();
                if let Some(wrapper) = out.wrappers.get(&native) {
                    if wrapper.id != meta.id {
                        return Err(invalid("wrapper hash conflict"));
                    }
                } else {
                    out.wrappers.insert(
                        native.clone(),
                        Wrapper {
                            id: meta.id.clone(),
                            native: native.clone(),
                            bytes: meta.code_bytes + meta.guard_bytes,
                            text: source,
                        },
                    );
                }
                Step::Call {
                    native,
                    identity: call.id.clone(),
                    read_only: call.read_only || meta.read_only,
                    seed: call.seed,
                    keys: call.numkeys,
                    refresh: (call.source == Source::Eval)
                        .then(|| alias(&meta.sha, &meta.id, meta.read_only)),
                }
            }
            Some(Operation::Flush) => Step::Registry {
                argv: vec![b("EVAL"), b(FLUSH), b("1"), b(ALIASES)],
                expected: b("+OK\r\n"),
            },
            Some(Operation::Activate(_)) => unreachable!("activation resolves to a record"),
        };
        out.steps.push(step);
    }
    if missing_eval {
        return Ok(Err(Rejection::RetryEval));
    }
    let wrapper_bytes = out
        .wrappers
        .values()
        .map(|wrapper| wrapper.bytes)
        .sum::<usize>();
    if out.wrappers.len() > MAX_ENTRY_WRAPPERS || wrapper_bytes > MAX_WRAPPER_BYTES {
        return Ok(Err(Rejection::RegistryLimit));
    }
    out.checked = required.into_values().collect();
    out.checked
        .sort_unstable_by(|left, right| left.id.cmp(&right.id));
    Ok(Ok(out))
}

fn alias(sha: &Bytes, id: &Bytes, read_only: bool) -> (Vec<Bytes>, Bytes) {
    (
        vec![
            b("EVAL"),
            b(ALIAS),
            b("1"),
            b(ALIASES),
            sha.clone(),
            id.clone(),
            b(if read_only { "1" } else { "0" }),
        ],
        bulk(sha),
    )
}

pub(crate) async fn hget(conn: &mut Conn, key: &str, field: &[u8]) -> Result<Option<Bytes>> {
    let reply = conn.call(&[b"HGET", key.as_bytes(), field]).await?;
    if reply.as_ref() == b"$-1\r\n" {
        return Ok(None);
    }
    let value = parse_bulk(&reply).ok_or_else(|| invalid("script registry reply"))?;
    Ok(Some(reply.slice_ref(value)))
}

pub(crate) async fn read_code(conn: &mut Conn, id: &[u8]) -> Result<Code> {
    lookup_code(conn, id)
        .await?
        .ok_or_else(|| invalid("missing script code"))
}

pub(crate) async fn lookup_code(conn: &mut Conn, id: &[u8]) -> Result<Option<Code>> {
    let Some(data) = hget(conn, CODE, id).await? else {
        return Ok(None);
    };
    let argv = split_array(&data)?
        .into_iter()
        .map(|part| parse_bulk(part).map(|value| data.slice_ref(value)))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid("script code record layout"))?;
    match Operation::parse(&argv).map_err(invalid)? {
        Some(Operation::Record {
            code,
            persistent: true,
        }) if code.id == id => Ok(Some(code)),
        _ => Err(invalid("script code record identity")),
    }
}

fn invalid(reason: &str) -> Error {
    Error::NeedsRebuild(format!("script registry: {reason}"))
}

fn packed(argv: &[Bytes]) -> Bytes {
    let mut out = BytesMut::new();
    encode::command(&mut out, argv);
    out.freeze()
}

fn bulk(value: &[u8]) -> Bytes {
    let mut out = BytesMut::new();
    encode::bulk(&mut out, value);
    out.freeze()
}

fn parse_id(frame: &[u8], len: usize) -> Option<Bytes> {
    let text = parse_bulk(frame)?;
    (text.len() == len && text.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| Bytes::copy_from_slice(text))
}

fn parse_number(frame: &[u8], max: usize) -> Option<usize> {
    let value = std::str::from_utf8(parse_bulk(frame)?).ok()?.parse().ok()?;
    (value <= max).then_some(value)
}

fn b(text: &str) -> Bytes {
    Bytes::copy_from_slice(text.as_bytes())
}

fn number(value: usize) -> Bytes {
    Bytes::from(value.to_string())
}

#[cfg(test)]
mod tests {
    use valkeyraft_proto::{Entry, EntryId, EntryKind, Mode};

    use super::*;

    fn entry(cmds: Vec<Vec<Bytes>>) -> Entry {
        Entry {
            id: EntryId {
                origin: 0,
                incarnation: 1,
                seq: 1,
            },
            ts_ms: 1000,
            seed: 1,
            db: 0,
            kind: EntryKind::Txn,
            mode: Mode::Quorum,
            keys: vec![],
            cmds,
            boundaries: vec![],
            watch: vec![],
            touches: vec![],
        }
    }

    fn code(guard: &Bytes, value: &'static str) -> Code {
        let body = Bytes::from(format!("return '{value}'"));
        let function = Bytes::from(format!(
            "function() return function() return '{value}' end end"
        ));
        Code::new(wire::guard_id(guard).unwrap(), false, body, function).unwrap()
    }

    fn call(code: &Code, source: Source) -> Vec<Bytes> {
        wire::Call {
            id: &code.id,
            source,
            read_only: false,
            seed: 1,
            numkeys: 0,
            input: &[],
        }
        .operation()
    }

    #[test]
    fn whole_entry_rejections_leave_the_registry_untouched() {
        let guard = b("--[[valkeyraft:guard]] local function run() end");
        let one = code(&guard, "one");
        let two = code(&guard, "two");
        let mut state = Registry::default();
        let first = entry(vec![
            wire::guard(guard.clone()).unwrap(),
            one.operation(false),
            wire::activate(&one.id),
        ]);
        plan(&first, &state, 1, 4096)
            .unwrap()
            .ok()
            .unwrap()
            .commit(&mut state);
        let second = entry(vec![
            vec![b("SET"), b("k"), b("ordinary")],
            wire::guard(guard).unwrap(),
            two.operation(false),
            wire::activate(&two.id),
            call(&one, Source::Sha),
        ]);
        assert_eq!(
            plan(&second, &state, 1, 4096).unwrap().err(),
            Some(Rejection::MissingSha)
        );
        assert_eq!(state.order.iter().collect::<Vec<_>>(), [&one.id]);
        let retryable = entry(vec![call(&two, Source::Eval)]);
        assert_eq!(
            plan(&retryable, &state, 1, 4096).unwrap().err(),
            Some(Rejection::RetryEval)
        );
    }

    #[test]
    fn a_registered_body_is_activated_without_its_record() {
        let guard = b("--[[valkeyraft:guard]] local function run() end");
        let one = code(&guard, "one");
        let mut state = Registry::default();
        let load = entry(vec![wire::flush(), wire::activate(&one.id)]);
        assert_eq!(
            plan(&load, &state, 1, 4096).unwrap().err(),
            Some(Rejection::RetryEval),
            "an eviction between the lookup and the apply asks for the record"
        );
        let carried = entry(vec![
            wire::guard(guard).unwrap(),
            one.operation(false),
            wire::activate(&one.id),
        ]);
        plan(&carried, &state, 1, 4096)
            .unwrap()
            .ok()
            .unwrap()
            .commit(&mut state);
        let plan = plan(&load, &state, 1, 4096).unwrap().ok().unwrap();
        let (argv, expected) = alias(&one.sha, &one.id, false);
        assert!(matches!(
            plan.steps.last(),
            Some(Step::Registry { argv: got, expected: reply }) if *got == argv && *reply == expected
        ));
        assert_eq!(plan.checked.len(), 1, "the stored record is verified first");
    }

    #[test]
    fn flush_hides_aliases_without_invalidating_resolved_code() {
        let guard = b("--[[valkeyraft:guard]] local function run() end");
        let one = code(&guard, "one");
        let mut state = Registry::default();
        let combined = entry(vec![
            wire::guard(guard).unwrap(),
            one.operation(false),
            wire::activate(&one.id),
            wire::flush(),
            call(&one, Source::Sha),
        ]);
        let plan = plan(&combined, &state, 1, 4096).unwrap().ok().unwrap();
        assert!(matches!(plan.steps.last(), Some(Step::Call { .. })));
        plan.commit(&mut state);
        assert!(state.records.contains_key(&one.id));
        assert_eq!(state.guards.values().sum::<usize>(), 1);
    }
}
