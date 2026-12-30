//! origin lookup, preparation and retry of guarded scripts

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use anyhow::Result;
use bytes::Bytes;
use valkeyraft_backend::ScriptRegistry;
use valkeyraft_cmd::{Route, ScriptCmd, route, script};
use valkeyraft_proto::EntryKind;
use valkeyraft_proto::script::{self as wire, Code, Source};
use valkeyraft_resp::{parse_bulk, split_array};

use super::auth::Gate;
use super::{Response, Session, error};
use crate::api::Request;
use crate::node::{MAX_ENTRY_LEN, wall_ms};

#[derive(Clone)]
struct Alias {
    id: Bytes,
    read_only: bool,
    code: Option<Code>,
}

#[derive(Default)]
struct Snapshot {
    aliases: HashMap<Bytes, Alias>,
    fifo: Option<ScriptRegistry>,
}

impl From<&Code> for Alias {
    fn from(code: &Code) -> Self {
        Self {
            id: code.id.clone(),
            read_only: code.read_only,
            code: Some(code.clone()),
        }
    }
}

#[derive(Default)]
pub(super) struct Prepared {
    // keyed by original transaction element so reauthorization does not change lookup identity
    observed: HashMap<usize, Vec<Bytes>>,
    compiled: HashMap<Bytes, Code>,
    bytes: usize,
}

/// memory for prepared functions that are not in the registry, such as those of EVAL_RO
const CACHE_BYTES: usize = 16 * 1024 * 1024;

/// functions this node prepared, by body, the oldest removed first. a function depends on its body
/// and on the guard of this build alone, so a hit needs no other check
#[derive(Default)]
pub(super) struct Cache {
    codes: HashMap<Bytes, Code>,
    order: VecDeque<Bytes>,
    bytes: usize,
}

impl Cache {
    fn insert(&mut self, code: &Code) {
        // the parts are slices of a whole request and of a whole reply
        let source = Bytes::copy_from_slice(&code.source);
        let code = Code {
            source: source.clone(),
            function: Bytes::copy_from_slice(&code.function),
            ..code.clone()
        };
        self.bytes += code.registry_bytes();
        if self.codes.insert(source.clone(), code.clone()).is_some() {
            self.bytes -= code.registry_bytes();
            return;
        }
        self.order.push_back(source);
        while self.bytes > CACHE_BYTES {
            let oldest = self.order.pop_front().expect("cached script");
            let removed = self.codes.remove(&oldest).expect("cached script");
            self.bytes -= removed.registry_bytes();
        }
    }
}

fn too_many_inputs(count: usize) -> Option<Bytes> {
    (count > wire::MAX_INPUTS).then(|| {
        error(&format!(
            "ERR script calls exceed {} keys and arguments",
            wire::MAX_INPUTS
        ))
    })
}

impl Session {
    pub(super) async fn script(&mut self, cmd: ScriptCmd, argv: Vec<Bytes>) -> Result<Response> {
        let readonly = match cmd {
            ScriptCmd::Eval => script::no_writes(&argv[1]),
            ScriptCmd::EvalRo | ScriptCmd::EvalShaRo => true,
            ScriptCmd::EvalSha => false,
            ScriptCmd::Exists | ScriptCmd::Show => {
                return self.script_lookup(cmd, &argv).await;
            }
            ScriptCmd::Help => {
                return Ok(Response::Reply(self.backend_read(argv, self.resp3).await?));
            }
            ScriptCmd::Load | ScriptCmd::Flush => false,
        };
        let mut prepared = Prepared::default();
        if readonly {
            self.request_route = super::RequestRoute::Read;
            return self.script_read(cmd, argv, &mut prepared).await;
        }
        if cmd == ScriptCmd::EvalSha {
            if let Err(invalid) = script::evalsha_check(&argv) {
                return Ok(Response::Reply(error(&invalid.0)));
            }
            let sha = lower(&argv[1]);
            let aliases = match self
                .script_snapshot(BTreeMap::from([(sha.clone(), false)]), false)
                .await?
            {
                Ok(snapshot) => snapshot.aliases,
                Err(reply) => return Ok(Response::Reply(reply)),
            };
            let Some(alias) = aliases.get(&sha) else {
                return Ok(Response::Reply(Bytes::from_static(wire::NOSCRIPT)));
            };
            if alias.read_only {
                self.request_route = super::RequestRoute::Read;
                return self.run_script_read(&alias.id, Bytes::new(), &argv).await;
            }
            prepared
                .observed
                .insert(0, invoke(&argv, alias, Source::Sha, false, Vec::new()));
        }
        let response = self
            .script_attempt(cmd, argv.clone(), &mut prepared, false)
            .await?;
        if let (response, false) = response {
            return Ok(response);
        }
        match self.authorize(argv).await? {
            Gate::Done(response) => Ok(response),
            Gate::Pass(argv) => Ok(self.script_attempt(cmd, argv, &mut prepared, true).await?.0),
        }
    }

    async fn script_attempt(
        &mut self,
        cmd: ScriptCmd,
        argv: Vec<Bytes>,
        prepared: &mut Prepared,
        retry: bool,
    ) -> Result<(Response, bool)> {
        let mut commands = vec![argv];
        if let Err(reply) = self
            .resolve_scripts(&mut commands, &[0], prepared, retry)
            .await?
        {
            return Ok((Response::Reply(reply), false));
        }
        if let Some(reply) = script::prepared_error_reply(&commands[0]) {
            return Ok((Response::Reply(reply), false));
        }
        self.submit_attempt(
            EntryKind::Cmd,
            self.mode,
            commands
                .into_iter()
                .map(valkeyraft_cmd::Command::Plain)
                .collect(),
            vec![],
            None,
            super::SubmitRetry {
                eval: !retry && matches!(cmd, ScriptCmd::Eval | ScriptCmd::Load),
                guard: None,
            },
        )
        .await
    }

    async fn script_snapshot(
        &self,
        requested: BTreeMap<Bytes, bool>,
        fifo: bool,
    ) -> Result<Result<Snapshot, Bytes>> {
        if requested.is_empty() {
            return Ok(Ok(Snapshot::default()));
        }
        if let Some(reply) = too_many_inputs(requested.len()) {
            return Ok(Err(reply));
        }
        let reply = self
            .backend_read(
                script::registry_snapshot(&requested, MAX_ENTRY_LEN, fifo),
                false,
            )
            .await?;
        if reply.starts_with(b"-") {
            return Ok(Err(reply));
        }
        Ok(decode_snapshot(&reply, requested, fifo)
            .ok_or_else(|| error("ERR invalid script registry reply")))
    }

    async fn script_lookup(&self, cmd: ScriptCmd, argv: &[Bytes]) -> Result<Response> {
        let shas = argv[2..]
            .iter()
            .map(lower)
            .map(|sha| (sha, cmd == ScriptCmd::Show))
            .collect();
        let aliases = match self.script_snapshot(shas, false).await? {
            Ok(snapshot) => snapshot.aliases,
            Err(reply) => return Ok(Response::Reply(reply)),
        };
        if cmd == ScriptCmd::Show {
            let reply = aliases
                .get(&lower(&argv[2]))
                .and_then(|alias| alias.code.as_ref())
                .map_or_else(
                    || Bytes::from_static(wire::NOSCRIPT),
                    |code| super::bulk(&code.source),
                );
            return Ok(Response::Reply(reply));
        }
        let mut frame = bytes::BytesMut::new();
        valkeyraft_resp::encode::array_header(&mut frame, argv.len() - 2);
        for sha in &argv[2..] {
            valkeyraft_resp::encode::integer(
                &mut frame,
                i64::from(aliases.contains_key(&lower(sha))),
            );
        }
        Ok(Response::Reply(frame.freeze()))
    }

    async fn script_read(
        &mut self,
        cmd: ScriptCmd,
        argv: Vec<Bytes>,
        prepared: &mut Prepared,
    ) -> Result<Response> {
        if let Some(reply) = too_many_inputs(argv.len().saturating_sub(3)) {
            return Ok(Response::Reply(reply));
        }
        if cmd == ScriptCmd::EvalShaRo {
            if let Err(invalid) = script::evalsha_check(&argv) {
                return Ok(Response::Reply(error(&invalid.0)));
            }
            let sha = lower(&argv[1]);
            return match self
                .script_snapshot(BTreeMap::from([(sha.clone(), false)]), false)
                .await?
            {
                Ok(snapshot) => match snapshot.aliases.get(&sha) {
                    Some(alias) => self.run_script_read(&alias.id, Bytes::new(), &argv).await,
                    None => Ok(Response::Reply(Bytes::from_static(wire::NOSCRIPT))),
                },
                Err(reply) => Ok(Response::Reply(reply)),
            };
        }
        if let Err(invalid) = script::numkeys(&argv) {
            return Ok(Response::Reply(error(&invalid.0)));
        }
        let code = match self.prepare_script(&argv[1], prepared).await? {
            Ok(code) => code,
            Err(reply) => return Ok(Response::Reply(reply)),
        };
        let Some(wrapper) = code.wrapper(script::guard_preamble().as_bytes()) else {
            return Ok(Response::Reply(error("ERR unknown script guard")));
        };
        self.run_script_read(&code.id, wrapper, &argv).await
    }

    async fn run_script_read(
        &mut self,
        id: &Bytes,
        wrapper: Bytes,
        argv: &[Bytes],
    ) -> Result<Response> {
        let ts = wall_ms();
        let seed = ((ts ^ (self.id as u64).rotate_left(32)) % 2_147_483_646 + 1).to_string();
        let trailer = [
            Bytes::from(self.db.to_string()),
            Bytes::from(seed),
            Bytes::from(ts.to_string()),
            Bytes::new(),
            b("1"),
            id.clone(),
        ];
        if self.pubsub.pin.is_some() {
            let fence = match self
                .request(|reply| Request::Fence {
                    open: None,
                    script: Some((id.clone(), wrapper)),
                    reply,
                })
                .await?
            {
                Ok(fence) => fence,
                Err(reply) => return Ok(Response::Reply(reply)),
            };
            if self
                .tracking
                .mode
                .is_some_and(|mode| mode.caches(self.tracking.caching))
                && !valkeyraft_cmd::read_keys(argv).is_empty()
            {
                self.track_reply(Some(fence.read_generation));
            }
            let mut command = vec![
                b("EVALSHA_RO"),
                fence.script_sha.clone().expect("loaded script"),
            ];
            command.extend_from_slice(&argv[2..]);
            command.extend(trailer);
            let pin = self.pubsub.pin.as_mut().expect("pinned client");
            pin.read(
                self.db,
                command,
                self.tracking.cache_command(),
                fence.deadline,
            )
            .await?;
            return Ok(Response::Reply(Bytes::new()));
        }
        let mut command = vec![
            Bytes::from_static(script::LOCAL_PREPARED),
            id.clone(),
            wrapper,
        ];
        command.extend_from_slice(&argv[2..]);
        command.extend(trailer);
        Ok(Response::Reply(
            self.backend_read(command, self.resp3).await?,
        ))
    }

    async fn prepare_script(
        &self,
        body: &Bytes,
        prepared: &mut Prepared,
    ) -> Result<Result<Code, Bytes>> {
        if let Some(code) = prepared.compiled.get(body) {
            return Ok(Ok(code.clone()));
        }
        let request = match script::prepare_code(body) {
            Ok(request) => request,
            Err(invalid) => return Ok(Err(error(&invalid.0))),
        };
        if prepared.bytes + body.len() > MAX_ENTRY_LEN {
            return Ok(Err(error(
                "ERR ordered command exceeds the entry size limit",
            )));
        }
        let cached = self.scripts.lock().unwrap().codes.get(body).cloned();
        let code = if let Some(code) = cached {
            code
        } else {
            let reply = self.backend_read(request, false).await?;
            if reply.starts_with(b"-") {
                return Ok(Err(reply));
            }
            let Some(code) = parse_bulk(&reply).and_then(|function| {
                script::prepared_code(body.clone(), reply.slice_ref(function))
            }) else {
                return Ok(Err(error("ERR invalid script preparation reply")));
            };
            self.scripts.lock().unwrap().insert(&code);
            code
        };
        prepared.bytes += code.source.len() + code.function.len();
        if prepared.bytes > MAX_ENTRY_LEN {
            return Ok(Err(error(
                "ERR ordered command exceeds the entry size limit",
            )));
        }
        prepared.compiled.insert(body.clone(), code.clone());
        Ok(Ok(code))
    }

    pub(super) async fn resolve_scripts(
        &self,
        commands: &mut [Vec<Bytes>],
        positions: &[usize],
        prepared: &mut Prepared,
        retry: bool,
    ) -> Result<Result<(), Bytes>> {
        let inputs = commands
            .iter()
            .filter(|argv| matches!(route(argv), Route::Script(cmd) if !cmd.is_subcommand()))
            .map(|argv| argv.len() - 3)
            .sum();
        if let Some(reply) = too_many_inputs(inputs) {
            return Ok(Err(reply));
        }
        let mut shas = BTreeMap::new();
        let mut inspect_fifo = false;
        for (argv, position) in commands.iter().zip(positions) {
            if prepared.observed.contains_key(position) {
                continue;
            }
            let mut add = |sha: Bytes, code| *shas.entry(sha).or_insert(false) |= code;
            match route(argv) {
                Route::Script(cmd @ (ScriptCmd::Eval | ScriptCmd::EvalRo))
                    if argv[1].len() <= wire::MAX_SOURCE =>
                {
                    add(wire::sha1(&argv[1]), true);
                    inspect_fifo |= cmd == ScriptCmd::Eval && !script::no_writes(&argv[1]);
                }
                Route::Script(ScriptCmd::Load) if argv[2].len() <= wire::MAX_SOURCE => {
                    add(wire::sha1(&argv[2]), true);
                    inspect_fifo = true;
                }
                Route::Script(ScriptCmd::EvalSha | ScriptCmd::EvalShaRo) => {
                    add(lower(&argv[1]), false)
                }
                Route::Script(ScriptCmd::Show) => add(lower(&argv[2]), true),
                Route::Script(ScriptCmd::Exists) => {
                    for sha in &argv[2..] {
                        add(lower(sha), false);
                    }
                }
                _ => {}
            }
        }
        let Snapshot {
            mut aliases,
            mut fifo,
        } = match self
            .script_snapshot(shas, inspect_fifo && commands.len() > 1)
            .await?
        {
            Ok(snapshot) => snapshot,
            Err(reply) => return Ok(Err(reply)),
        };
        let mut carried = HashSet::new();
        for (argv, position) in commands.iter_mut().zip(positions) {
            let Route::Script(cmd) = route(argv) else {
                continue;
            };
            if matches!(
                cmd,
                ScriptCmd::EvalSha | ScriptCmd::EvalShaRo | ScriptCmd::Show | ScriptCmd::Exists
            ) {
                if let Some(observed) = prepared.observed.get(position) {
                    *argv = observed.clone();
                    continue;
                }
                let resolved = match cmd {
                    ScriptCmd::Show => script::observe_show(
                        aliases
                            .get(&lower(&argv[2]))
                            .and_then(|alias| alias.code.as_ref())
                            .map(|code| code.source.clone()),
                    ),
                    ScriptCmd::Exists => script::observe_exists(
                        argv[2..]
                            .iter()
                            .map(|sha| aliases.contains_key(&lower(sha))),
                    ),
                    _ => match script::evalsha_check(argv) {
                        Err(invalid) => script::prepare_error(&invalid.0),
                        Ok(()) => match aliases.get(&lower(&argv[1])) {
                            Some(alias) => invoke(
                                argv,
                                alias,
                                Source::Sha,
                                cmd == ScriptCmd::EvalShaRo,
                                Vec::new(),
                            ),
                            None => script::prepare_error(script::NOSCRIPT),
                        },
                    },
                };
                prepared.observed.insert(*position, resolved.clone());
                *argv = resolved;
                continue;
            }
            if cmd == ScriptCmd::Flush {
                if !script::flush_ok(argv) {
                    *argv =
                        script::prepare_error("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
                } else {
                    aliases.clear();
                    *argv = script::prepared_command(vec![wire::flush()]);
                }
                continue;
            }
            if cmd == ScriptCmd::Help {
                continue;
            }
            let load = cmd == ScriptCmd::Load;
            if !load && let Err(invalid) = script::numkeys(argv) {
                *argv = script::prepare_error(&invalid.0);
                continue;
            }
            let body = &argv[if load { 2 } else { 1 }];
            let known = (body.len() <= wire::MAX_SOURCE)
                .then(|| aliases.get(&wire::sha1(body)))
                .flatten()
                .and_then(|alias| alias.code.as_ref());
            let code = if let Some(code) = known {
                if code.source != body {
                    *argv =
                        script::prepare_error("ERR different script source under the same SHA1");
                    continue;
                }
                code.clone()
            } else {
                match self.prepare_script(body, prepared).await? {
                    Ok(code) => code,
                    Err(reply) => {
                        let text =
                            String::from_utf8_lossy(reply.strip_prefix(b"-").unwrap_or(&reply));
                        *argv = script::prepare_error(text.trim_end());
                        continue;
                    }
                }
            };
            let read_only = !load && (cmd == ScriptCmd::EvalRo || code.read_only);
            let mut steps = Vec::new();
            // a registered body needs its identity alone. an eviction before the entry is applied
            // rejects the entry, and the retry carries the record
            let carry = retry || known.is_none();
            if carry {
                if carried.is_empty() {
                    let guard = Bytes::from_static(script::guard_preamble().as_bytes());
                    steps.push(wire::guard(guard).expect("bounded guard"));
                }
                if carried.insert(code.id.clone()) {
                    steps.push(code.operation(false));
                }
            }
            if !read_only && (load || carry) {
                steps.push(wire::activate(&code.id));
            }
            let alias = Alias::from(&code);
            if !read_only {
                if let Some(fifo) = &mut fifo {
                    let Some(evicted) =
                        fifo.observe_activation(&code, script::guard_preamble().as_bytes())
                    else {
                        return Ok(Err(error("ERR conflicting script registry identity")));
                    };
                    for (sha, id) in evicted {
                        if aliases.get(&sha).is_some_and(|alias| alias.id == id) {
                            aliases.remove(&sha);
                        }
                    }
                }
                aliases.insert(code.sha.clone(), alias.clone());
            }
            *argv = if load {
                script::prepared_command(steps)
            } else {
                invoke(
                    argv,
                    &alias,
                    if read_only && carry {
                        Source::Temporary
                    } else {
                        Source::Eval
                    },
                    read_only,
                    steps,
                )
            };
        }
        Ok(Ok(()))
    }
}

fn invoke(
    argv: &[Bytes],
    alias: &Alias,
    source: Source,
    read_only: bool,
    mut steps: Vec<Vec<Bytes>>,
) -> Vec<Bytes> {
    let numkeys = std::str::from_utf8(&argv[2])
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    steps.push(
        wire::Call {
            id: &alias.id,
            source,
            read_only: read_only || alias.read_only,
            seed: 1,
            numkeys,
            input: &argv[3..],
        }
        .operation(),
    );
    script::prepared_command(steps)
}

fn decode_snapshot(
    reply: &Bytes,
    requested: BTreeMap<Bytes, bool>,
    fifo: bool,
) -> Option<Snapshot> {
    let parts = split_array(reply).ok()?;
    let [rows, ordered] = parts.as_slice() else {
        return None;
    };
    let rows = split_array(rows).ok()?;
    if rows.len() != requested.len() {
        return None;
    }
    let mut aliases = HashMap::new();
    for ((sha, need_code), row) in requested.into_iter().zip(rows) {
        let parts = split_array(row).ok()?;
        let [name, source] = parts.as_slice() else {
            return None;
        };
        if *name == b"$-1\r\n" {
            continue;
        }
        let [flag, id @ ..] = parse_bulk(name)? else {
            return None;
        };
        if id.len() != 64 || !matches!(flag, b'0' | b'1') {
            return None;
        }
        let read_only = *flag == b'1';
        let code = if need_code {
            Some(
                script::decode_code(reply.slice_ref(parse_bulk(source)?)).filter(|code| {
                    code.id == id && code.sha == sha && code.read_only == read_only
                })?,
            )
        } else {
            None
        };
        aliases.insert(
            sha,
            Alias {
                id: reply.slice_ref(id),
                read_only,
                code,
            },
        );
    }
    let fifo = if fifo && *ordered != b"$-1\r\n" {
        Some(ScriptRegistry::decode_snapshot(ordered)?)
    } else {
        None
    };
    Some(Snapshot { aliases, fifo })
}

fn b(text: &'static str) -> Bytes {
    Bytes::from_static(text.as_bytes())
}

fn lower(value: &Bytes) -> Bytes {
    Bytes::from(value.to_ascii_lowercase())
}
