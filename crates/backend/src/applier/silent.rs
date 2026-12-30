//! Individual native EXECs with replies disabled. Database 16 holds their temporary receipts
//! while the apply marker is pending. A window publishes only after all receipts validate.

use std::time::Duration;

use valkeyraft_cmd::ReplyHelper;
use valkeyraft_proto::{ACL_LOG_KEY, APPLY_RECEIPTS_KEY};

use super::*;

const RECEIPT_FIELDS: [&str; 7] = [
    "attempt", "step", "before", "after", "marked", "select", "selected",
];
const MAX_WINDOW_ENTRIES: usize = 64;
const MAX_UNCONFIRMED_MOVES: usize = 16;
/// answers in a row that show the apply connection unchanged, 2 ms or more apart, before a wait for
/// it ends. a long command delays the answer instead of adding one, so it has no limit
const MAX_IDLE_ANSWERS: u32 = 3000;
const STATS_BYTES: usize = 32 * 1024;
const BOUNDED_WRITES: &[&[u8]] = &[
    b"SET",
    b"SETEX",
    b"PSETEX",
    b"SETNX",
    b"MSET",
    b"MSETNX",
    b"APPEND",
    b"LPUSH",
    b"RPUSH",
    b"LSET",
    b"LREM",
    b"LTRIM",
    b"INCR",
    b"INCRBY",
    b"DECR",
    b"DECRBY",
    b"HSET",
    b"HSETNX",
    b"HMSET",
    b"HINCRBY",
    b"HDEL",
    b"ZADD",
    b"ZINCRBY",
    b"ZREM",
    b"SADD",
    b"SREM",
    b"SMOVE",
    b"RENAME",
    b"MOVE",
    b"DEL",
    b"UNLINK",
    b"EXPIRE",
    b"EXPIREAT",
    b"PEXPIRE",
    b"PEXPIREAT",
    b"PERSIST",
];
const CAPTURED_NATIVE: &[&[u8]] = &[
    b"GETEX",
    b"HGETDEL",
    b"SET",
    b"LPOP",
    b"RPOP",
    b"LMPOP",
    b"LMOVE",
    b"RPOPLPUSH",
    b"ZPOPMIN",
    b"ZPOPMAX",
    b"ZMPOP",
];
const STATS_LUA: &str = "local s=redis.call('INFO','stats','errorstats') \
    if #s>32768 then error('apply errorstats capacity') end \
    record() redis.call('HSET',k,prefix..ARGV[1],s)";
const RUN_STATS_LUA: &str = "local s=redis.call('INFO','stats','errorstats') \
    if #s>32768 or redis.call('SELECT','16').ok~='OK' then error('apply run errorstats') end \
    local prefix=ARGV[1]..':' \
    if redis.call('HGET',KEYS[1],prefix..'attempt')~=ARGV[1] then error('apply run attempt') end \
    redis.call('HSET',KEYS[1],prefix..ARGV[2],s)";
const SELECT_STATS_LUA: &str = "local s=redis.call('INFO','stats') \
    local n=string.match(s,'\\r\\ntotal_error_replies:(%d+)\\r\\n') \
    if not n then error('apply SELECT errorstats') end \
    record() redis.call('HSET',k,prefix..ARGV[1],n)";
const RECORD_LUA: &str = include_str!("record.lua");
const MARK_LUA: &str = "local n=redis.call('SPUBLISH',ARGV[1],ARGV[2]) \
    if type(n)~='number' or n<0 or n~=math.floor(n) then error('apply mark count') end \
    record() redis.call('HSET',k,prefix..'marked',tostring(n))";
const FLUSH_CLIENT_DBS_LUA: &str = "for db=0,15 do \
    if redis.call('SELECT',tostring(db)).ok~='OK' or redis.call('FLUSHDB').ok~='OK' then \
    error('apply FLUSHALL expansion') end end record()";
const SEED_ERRORS_LUA: &str = "local e={} for i=1,#ARGV do \
    e[i]=redis.error_reply(ARGV[i]..' ValkeyRaft error counter') end return e";
const PREPARE_LUA: &str = "if redis.call('SET',KEYS[1],ARGV[1]).ok~='OK' then \
    error('apply pending marker') end for i=2,#ARGV do local prefix=ARGV[i]..':' \
    if redis.call('HSET',KEYS[2],prefix..'attempt',ARGV[i],prefix..'step','0')~=2 then \
    error('apply receipt initialization') end end return redis.status_reply('OK')";
const PUBLISH_LUA: &str = "local k=KEYS[1] local fields={} \
    local names={'attempt','step','before','after','marked','select','selected'} \
    for i=2,#ARGV,2 do local prefix=ARGV[i]..':' \
    if redis.call('HGET',k,prefix..'attempt')~=ARGV[i] or \
       redis.call('HGET',k,prefix..'step')~=ARGV[i+1] then error('apply receipt cleanup') end \
    for _,name in ipairs(names) do fields[#fields+1]=prefix..name end end \
    redis.call('HDEL',k,unpack(fields)) \
    return redis.call('MSET',KEYS[2],ARGV[1],KEYS[3],ARGV[1])";

pub(super) fn needs_silence(item: &ApplyItem<'_>) -> bool {
    !item.watch_aborted
        && item.reply_resp3.is_none()
        && matches!(item.value, Value::Entry(e) if matches!(e.kind, EntryKind::Cmd | EntryKind::Txn)
            && e.cmds.iter().any(|c| matches!(unused_reply(c), UnusedReply::Bulk | UnusedReply::Helper(ReplyHelper::Spop | ReplyHelper::LegacySpop))))
}

/// A whole native run whose discarded data replies each consume existing or logged data.
pub(super) fn consuming_run(items: &[ApplyItem<'_>], marker: Option<Slot>) -> bool {
    let mut discards_data = false;
    for item in items {
        let Value::Entry(entry) = item.value else {
            continue;
        };
        if item.watch_aborted || marker.is_some_and(|slot| item.slot <= slot) {
            continue;
        }
        match entry.kind {
            // an ACL write answers a status and adds its own arguments, out of a pop's reach
            EntryKind::Cmd | EntryKind::Txn if writes_acl(entry) => continue,
            EntryKind::Cmd | EntryKind::Txn => {}
            // nothing, and deletions that answer at most one deadline for each key of the entry
            EntryKind::Barrier | EntryKind::Reap => continue,
        }
        let captured = item.reply_resp3.is_some();
        for argv in &entry.cmds {
            match argv.as_slice() {
                [name, _]
                    if [
                        b"LPOP".as_slice(),
                        b"RPOP",
                        b"GETDEL",
                        b"ZPOPMIN",
                        b"ZPOPMAX",
                    ]
                    .iter()
                    .any(|verb| name.eq_ignore_ascii_case(verb)) =>
                {
                    discards_data |= !captured;
                }
                [name, _, _] if name.eq_ignore_ascii_case(b"GETSET") => discards_data |= !captured,
                [name, _, _, get]
                    if name.eq_ignore_ascii_case(b"SET") && get.eq_ignore_ascii_case(b"GET") =>
                {
                    discards_data |= !captured;
                }
                [name, ..] => {
                    let reply = unused_reply(argv);
                    // A requested reply was already mandatory. The remaining proof concerns
                    // what the command can add to stored data.
                    if reply == UnusedReply::Skip
                        || (reply == UnusedReply::Small
                            && BOUNDED_WRITES
                                .iter()
                                .any(|verb| name.eq_ignore_ascii_case(verb)))
                        || (captured
                            && CAPTURED_NATIVE
                                .iter()
                                .any(|verb| name.eq_ignore_ascii_case(verb)))
                    {
                        continue;
                    }
                    return false;
                }
                [] => return false,
            }
        }
    }
    discards_data
}

/// an ACL write as the origin logs it (valkeyraft-cmd, acl.rs), alone in its entry. its outcome is
/// read from its small reply, so it needs one with and without a receiver
fn writes_acl(entry: &Entry) -> bool {
    matches!(entry.cmds.as_slice(), [write, state, log, back]
        if write.first().is_some_and(|name| name.eq_ignore_ascii_case(b"ACL"))
            && matches!(state.as_slice(), [select, db] if select == "SELECT"
                && valkeyraft_cmd::parse_i64(db) == Some(i64::from(STATE_DB)))
            && matches!(log.as_slice(), [push, key, _] if push == "RPUSH" && key == ACL_LOG_KEY)
            && matches!(back.as_slice(), [select, _] if select == "SELECT"))
}

pub(super) struct Connection {
    observer: Conn,
    client_id: String,
    attempt: u64,
}

#[derive(PartialEq, Eq)]
struct ClientOutput {
    received: u64,
    sent: u64,
    witness: String,
    pending: bool,
}

/// a barrier or a certified abort: it reads and writes no key and has no reply
fn advances_only(item: &ApplyItem<'_>, entry: &Entry) -> bool {
    item.watch_aborted || entry.kind == EntryKind::Barrier
}

impl Connection {
    async fn connect_observer(addr: &str, data: &mut Conn) -> Result<(Conn, String)> {
        let mut observer = Conn::connect(addr).await?;
        if observer.run_id().await? != data.run_id().await? {
            return Err(Error::Backend(
                "apply observer reached another backend".into(),
            ));
        }
        let client_id = parse_int(&data.call(&["CLIENT", "ID"]).await?)
            .filter(|&id| id > 0)
            .ok_or_else(|| Error::Backend("missing apply client id".into()))?
            .to_string();
        Ok((observer, client_id))
    }

    async fn open(addr: &str, data: &mut Conn) -> Result<Self> {
        let (observer, client_id) = Self::connect_observer(addr, data).await?;
        initialize_errorstats(data).await?;
        Ok(Self {
            observer,
            client_id,
            attempt: 0,
        })
    }

    async fn output(&mut self) -> Result<ClientOutput> {
        let reply = self
            .observer
            .call(&["CLIENT", "LIST", "ID", &self.client_id])
            .await?;
        let text = parse_bulk(&reply)
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .ok_or_else(|| Error::Backend("missing apply client inspection".into()))?;
        let field = |name: &str| {
            text.split_ascii_whitespace()
                .filter_map(|pair| pair.split_once('='))
                .find_map(|(key, value)| (key == name).then_some(value))
                .ok_or_else(|| Error::Backend(format!("apply client inspection lacks {name}")))
        };
        let number = |name| {
            field(name)?
                .parse()
                .map_err(|_| Error::Backend(format!("invalid apply client counter {name}")))
        };
        let obl: u64 = number("obl")?;
        let oll: u64 = number("oll")?;
        if field("id")? != self.client_id {
            return Err(Error::Backend("apply client id changed".into()));
        }
        Ok(ClientOutput {
            received: number("tot-net-in")?,
            sent: number("tot-net-out")?,
            witness: field("lib-ver")?.to_owned(),
            pending: obl != 0 || oll != 0,
        })
    }

    /// the output count once every earlier reply is accounted for
    async fn check_observer(&mut self, addr: &str, data: &mut Conn) -> Result<u64> {
        match self.settled().await {
            Ok(sent) => return Ok(sent),
            Err(Error::Closed | Error::Io(_)) => {}
            Err(error) => return Err(error),
        }
        let (observer, id) = Self::connect_observer(addr, data).await?;
        if id != self.client_id {
            return Err(Error::Backend("apply client id changed".into()));
        }
        self.observer = observer;
        self.settled().await
    }

    async fn settled(&mut self) -> Result<u64> {
        self.await_output("earlier replies stay pending", |_| Ok(true))
            .await
    }

    #[cfg(test)]
    async fn turn_off(&mut self, data: &mut Conn, token: &str) -> Result<u64> {
        let before = self.settled().await?;
        let mut wire = BytesMut::new();
        Self::encode_off(&mut wire, token);
        data.write(&wire).await?;
        self.confirm_off(data, token, before).await?;
        Ok(before)
    }

    fn encode_off(wire: &mut BytesMut, token: &str) {
        encode::command(wire, &["CLIENT", "REPLY", "OFF"]);
        // successful SETINFO updates lib-ver and sends OK unless replies are disabled
        encode::command(wire, &["CLIENT", "SETINFO", "LIB-VER", token]);
    }

    async fn confirm_off(&mut self, data: &mut Conn, token: &str, sent: u64) -> Result<()> {
        tokio::select! {
            biased;
            reply = data.read_frame() => Err(Error::Backend(format!(
                "unexpected reply while disabling apply replies: {}",
                describe(&reply?)
            ))),
            result = self.await_off(token, Some(sent)) => result.map(|_| ()),
        }
    }

    async fn await_off(&mut self, token: &str, expected: Option<u64>) -> Result<u64> {
        self.await_output(
            "CLIENT SETINFO did not confirm that replies are off",
            |output| {
                if expected.is_some_and(|n| output.sent > n) {
                    return Err(Error::Backend("apply client still sends replies".into()));
                }
                Ok(output.witness == token && expected.is_none_or(|n| output.sent == n))
            },
        )
        .await
    }

    /// asks until nothing is pending and `ready` accepts, and returns the output count. valkey counts
    /// a reply as sent when it takes it off the pending ones. with io-threads both can come after the
    /// applier has read the reply, so neither a pending reply nor a low count is an error by itself
    async fn await_output(
        &mut self,
        failure: &str,
        ready: impl Fn(&ClientOutput) -> Result<bool>,
    ) -> Result<u64> {
        let mut last = None;
        let mut idle = 0;
        loop {
            let output = self.output().await?;
            if ready(&output)? && !output.pending {
                return Ok(output.sent);
            }
            if last.is_none() {
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            idle = if last.as_ref() == Some(&output) {
                idle + 1
            } else {
                0
            };
            if idle == MAX_IDLE_ANSWERS {
                return Err(Error::Backend(format!("apply client is idle: {failure}")));
            }
            last = Some(output);
        }
    }

    async fn captured_output(&mut self, conn: &mut Conn, token: &str) -> Result<u64> {
        let witness = self.await_off(token, None);
        tokio::pin!(witness);
        loop {
            tokio::select! {
                biased;
                output = &mut witness => return output,
                read = conn.read_more() => read?,
            }
        }
    }

    #[cfg(test)]
    async fn execute(&mut self, data: &mut Conn, token: &str, wire: &[u8]) -> Result<()> {
        self.turn_off(data, token).await?;
        data.write(wire).await?;
        data.expect(&["CLIENT", "REPLY", "ON"], OK).await
    }

    fn token(&mut self, slot: Slot) -> Result<String> {
        self.attempt = self
            .attempt
            .checked_add(1)
            .ok_or_else(|| Error::Backend("apply attempt counter overflow".into()))?;
        Ok(format!("{}-{slot}-{}", self.client_id, self.attempt))
    }
}

impl Applier {
    pub(super) async fn apply_silent(
        &mut self,
        items: &[ApplyItem<'_>],
        window_bytes: usize,
        scripting: Option<&[script::Step]>,
    ) -> Result<(usize, Vec<ApplyOutcome>)> {
        let result = self.apply_window(items, window_bytes, scripting).await;
        if result.is_err() {
            self.conn.stop_writing().await;
        }
        result
    }

    async fn apply_window(
        &mut self,
        items: &[ApplyItem<'_>],
        window_bytes: usize,
        scripting: Option<&[script::Step]>,
    ) -> Result<(usize, Vec<ApplyOutcome>)> {
        let undispatched = |error: Error| Error::Retryable {
            reason: error.to_string(),
            applied: Vec::new(),
            failed_slot: None,
            last_attempted_slot: None,
        };
        if self.silent.is_none() {
            self.silent = Some(
                Connection::open(&self.address, &mut self.conn)
                    .await
                    .map_err(undispatched)?,
            );
        }
        let quiet = self.silent.as_mut().expect("apply observer");
        let mut window = if let Some(steps) = scripting {
            let [item] = items else {
                unreachable!("a singleton script window")
            };
            Window::script(quiet, item, self.marker, steps)?
        } else {
            Window::plan(quiet, items, self.marker, MAX_WINDOW_ENTRIES, window_bytes)?
        };
        let before = quiet
            .check_observer(&self.address, &mut self.conn)
            .await
            .map_err(undispatched)?;
        let token = &window.entries[0].silent().token;
        window
            .prepare(&mut self.conn, token)
            .await
            .map_err(undispatched)?;
        // preparation's only replies are the pending-marker script and SELECT 0 acknowledgements
        let sent = before + (2 * OK.len()) as u64;
        quiet
            .confirm_off(&mut self.conn, token, sent)
            .await
            .map_err(undispatched)?;

        let (last_attempted_slot, t_eff) = window.marker;
        let uncertain = |error: Error, failed_slot: Option<Slot>| Error::UncertainApply {
            failed_slot,
            last_attempted_slot,
            reason: error.to_string(),
            applied: Vec::new(),
        };
        let mut captured = window
            .dispatch(&mut self.conn, quiet, sent)
            .await?
            .into_iter();
        window
            .request_receipts(&mut self.conn)
            .await
            .map_err(|err| uncertain(err, None))?;

        let mut outcomes = Vec::with_capacity(window.count);
        let mut entries = window.entries.iter().peekable();
        for item in &items[..window.count] {
            let Some(entry) = entries.next_if(|entry| entry.slot == item.slot) else {
                outcomes.push(ApplyOutcome::Skipped { slot: item.slot });
                continue;
            };
            let outcome = match &entry.execution {
                Execution::Silent(silent) => {
                    let reply = self
                        .conn
                        .read_frame()
                        .await
                        .map_err(|err| uncertain(err, None))?;
                    let marked = silent
                        .plan
                        .verify(&silent.token, &reply)
                        .map_err(|err| uncertain(err, window.precise.then_some(item.slot)))?;
                    ApplyOutcome::Applied {
                        slot: item.slot,
                        window: window.first,
                        replies: Vec::new(),
                        marked,
                        acl: None,
                        script_hashes: Vec::new(),
                    }
                }
                Execution::Captured { .. } => captured
                    .next()
                    .expect("successful dispatch has a reply for each captured entry"),
            };
            outcomes.push(outcome);
        }
        window
            .publish(&mut self.conn)
            .await
            .map_err(|err| uncertain(err, None))?;
        self.marker = Some((last_attempted_slot, t_eff));
        Ok((window.count, outcomes))
    }
}

struct SilentEntry {
    token: String,
    plan: SilentPlan,
}

enum Execution {
    Silent(SilentEntry),
    Captured {
        plan: Plan,
        off_witness: Option<String>,
    },
}

struct WindowEntry {
    slot: Slot,
    end: usize,
    execution: Execution,
}

impl WindowEntry {
    fn silent(&self) -> &SilentEntry {
        let Execution::Silent(entry) = &self.execution else {
            unreachable!("expected silent entry");
        };
        entry
    }
}

struct Window {
    /// the slot of the first item it was planned from, which can be one without an entry
    first: Slot,
    entries: Vec<WindowEntry>,
    wire: BytesMut,
    marker: (Slot, u64),
    count: usize,
    precise: bool,
    moves_only: bool,
}

impl Window {
    fn script(
        quiet: &mut Connection,
        item: &ApplyItem<'_>,
        marker: Option<(Slot, u64)>,
        steps: &[script::Step],
    ) -> Result<Self> {
        let Value::Entry(entry) = item.value else {
            unreachable!("a script entry")
        };
        if !matches!(entry.kind, EntryKind::Cmd | EntryKind::Txn) {
            return Err(PlanRejection::new(
                valkeyraft_proto::script::OP,
                "invalid script entry kind",
            )
            .at(item.slot));
        }
        let token = quiet.token(item.slot)?;
        let t_eff = marker.map_or(entry.ts_ms, |(_, ts)| ts.max(entry.ts_ms));
        let mut plan = SilentPlan::new(
            entry,
            item.mark,
            t_eff,
            &token,
            entry.db != 0,
            true,
            Some((item.slot, steps)),
        )
        .map_err(|rejected| rejected.at(item.slot))?;
        let wire = std::mem::take(&mut plan.wire);
        Ok(Self {
            first: item.slot,
            entries: vec![WindowEntry {
                slot: item.slot,
                end: wire.len(),
                execution: Execution::Silent(SilentEntry { token, plan }),
            }],
            wire,
            marker: (item.slot, t_eff),
            count: 1,
            precise: true,
            moves_only: false,
        })
    }

    fn plan(
        quiet: &mut Connection,
        items: &[ApplyItem<'_>],
        marker: Option<(Slot, u64)>,
        max_entries: usize,
        max_bytes: usize,
    ) -> Result<Self> {
        let mut out = Self {
            first: items[0].slot,
            entries: Vec::new(),
            wire: BytesMut::new(),
            marker: (items[0].slot, marker.map_or(0, |(_, t)| t)),
            count: 0,
            precise: items.len() == 1,
            moves_only: true,
        };
        let mut db = Some(0);
        let mut dispatch_bytes = 0usize;
        let mut pending_tail = None;
        for (index, item) in items.iter().enumerate() {
            if out.entries.len() == max_entries
                || (!out.entries.is_empty() && dispatch_bytes >= max_bytes)
            {
                break;
            }
            let Value::Entry(entry) = item.value else {
                continue;
            };
            let t_eff = out.marker.1.max(entry.ts_ms);
            let last = out
                .entries
                .last()
                .map(|last| matches!(last.execution, Execution::Captured { .. }));
            let captured = if advances_only(item, entry) {
                // no command and no reply, with a receiver too, so it needs no transition
                last == Some(true)
            } else {
                item.reply_resp3.is_some() || writes_acl(entry)
            };
            let changed_mode = last != Some(captured);
            let (execution, wire, new_tail) = if captured {
                // the captured native path also starts in a client DB, including on queue refusal
                if entry.db >= STATE_DB {
                    break;
                }
                let mut wire = BytesMut::new();
                let (off_witness, off_wire) = if changed_mode {
                    encode::command(&mut wire, &["CLIENT", "REPLY", "ON"]);
                    let token = quiet.token(item.slot)?;
                    let mut off_wire = BytesMut::new();
                    Connection::encode_off(&mut off_wire, &token);
                    (Some(token), Some(off_wire))
                } else {
                    (None, None)
                };
                let plan = encode_entry(&mut wire, entry, t_eff, item, None, false);
                db = None;
                (Execution::Captured { plan, off_witness }, wire, off_wire)
            } else {
                let token = quiet.token(item.slot)?;
                let run_start = !out.precise && changed_mode;
                let planned = if advances_only(item, entry) {
                    Ok(SilentPlan::empty(item.mark, &token))
                } else {
                    let switch = db != Some(entry.db);
                    SilentPlan::new(entry, item.mark, t_eff, &token, switch, out.precise, None)
                };
                let mut plan = match planned {
                    Ok(plan) => plan,
                    Err(rejected) if index == 0 => {
                        return Err(rejected.at(item.slot));
                    }
                    Err(_) => break,
                };
                if plan.switch {
                    db = Some(entry.db);
                }
                let mut wire = std::mem::take(&mut plan.wire);
                let tail = if run_start {
                    let mut before = BytesMut::new();
                    encode::command(
                        &mut before,
                        &[
                            "EVAL",
                            RUN_STATS_LUA,
                            "1",
                            APPLY_RECEIPTS_KEY,
                            &token,
                            "before",
                        ],
                    );
                    before.unsplit(wire);
                    wire = before;
                    let mut after = BytesMut::new();
                    encode::command(
                        &mut after,
                        &[
                            "EVAL",
                            RUN_STATS_LUA,
                            "1",
                            APPLY_RECEIPTS_KEY,
                            &token,
                            "after",
                        ],
                    );
                    Some(after)
                } else {
                    None
                };
                plan.check_counters = out.precise || run_start;
                (Execution::Silent(SilentEntry { token, plan }), wire, tail)
            };
            let size = wire.len() + new_tail.as_ref().map_or(0, BytesMut::len);
            if index == 0 {
                out.wire = wire;
            } else if size > max_bytes.saturating_sub(dispatch_bytes) {
                break;
            } else {
                if changed_mode {
                    out.end_run(&mut pending_tail);
                }
                out.wire.unsplit(wire);
            }
            if new_tail.is_some() {
                pending_tail = new_tail;
            }
            // the others answer less than a move if an OFF fails, but count as one
            if !captured && !advances_only(item, entry) && entry.kind != EntryKind::Reap {
                out.moves_only &= match entry.cmds.as_slice() {
                    [argv] => match argv.as_slice() {
                        [name, _, _, _, _] => name.eq_ignore_ascii_case(b"LMOVE"),
                        [name, _, _] => name.eq_ignore_ascii_case(b"RPOPLPUSH"),
                        _ => false,
                    },
                    _ => false,
                };
            }
            dispatch_bytes += size;
            out.entries.push(WindowEntry {
                slot: item.slot,
                end: out.wire.len(),
                execution,
            });
            out.marker = (item.slot, t_eff);
            out.count = index + 1;
        }
        out.end_run(&mut pending_tail);
        Ok(out)
    }

    fn end_run(&mut self, pending_tail: &mut Option<BytesMut>) {
        if let Some(tail) = pending_tail.take() {
            self.wire.unsplit(tail);
            self.entries.last_mut().expect("planned run").end = self.wire.len();
        }
    }

    async fn dispatch(
        &mut self,
        conn: &mut Conn,
        quiet: &mut Connection,
        mut sent: u64,
    ) -> Result<Vec<ApplyOutcome>> {
        let uncertain = |err: Error, attempted: Slot| Error::UncertainApply {
            failed_slot: None,
            last_attempted_slot: attempted,
            reason: err.to_string(),
            applied: Vec::new(),
        };
        // the dispatch buffer, including an oversized singleton, is dropped before receipt reads
        let wire = std::mem::take(&mut self.wire);
        let mut captured = Vec::new();
        let mut offset = 0;
        let mut entries = self.entries.as_slice();
        let mut runs = entries
            .chunk_by(|a, b| {
                std::mem::discriminant(&a.execution) == std::mem::discriminant(&b.execution)
            })
            .peekable();
        while let Some(silent) = runs.next() {
            let mut count = silent.len();
            let mut moves = count;
            let mut witness = None;
            while let Some(loud) = runs.next() {
                let Execution::Captured {
                    off_witness: Some(token),
                    ..
                } = &loud[0].execution
                else {
                    unreachable!("each captured run ends with its own OFF witness");
                };
                witness = Some(token);
                count += loud.len();
                let Some(next) = runs.peek().filter(|next| {
                    self.moves_only
                        && moves + next.len() <= MAX_UNCONFIRMED_MOVES
                        && next.last().expect("nonempty run").end < wire.len()
                }) else {
                    break;
                };
                // A later fresh witness covers these in-order transitions on the same socket.
                // Every skipped witness may allow a move to send at most one list element.
                moves += next.len();
                count += next.len();
                runs.next();
            }
            let (segment, rest) = entries.split_at(count);
            let last = segment.last().expect("nonempty dispatch");
            conn.write(&wire[offset..last.end])
                .await
                .map_err(|e| uncertain(e, last.slot))?;
            let Some(token) = witness else {
                debug_assert!(rest.is_empty());
                break;
            };
            let total = quiet
                .captured_output(conn, token)
                .await
                .map_err(|e| uncertain(e, last.slot))?;
            let mut available = total
                .checked_sub(sent)
                .and_then(|n| usize::try_from(n).ok())
                .ok_or_else(|| {
                    uncertain(
                        Error::Backend("invalid captured apply output counter".into()),
                        last.slot,
                    )
                })?;
            for entry in segment {
                let Execution::Captured { plan, off_witness } = &entry.execution else {
                    continue;
                };
                if off_witness.is_some() {
                    let on = conn
                        .read_frame_within(available)
                        .await
                        .map_err(|e| uncertain(e, last.slot))?;
                    if on != OK {
                        return Err(uncertain(Error::Backend(describe(&on)), last.slot));
                    }
                    available -= on.len();
                }
                let mut frames = Vec::with_capacity(plan.frames());
                for _ in 0..plan.frames() {
                    let raw = conn
                        .read_frame_within(available)
                        .await
                        .map_err(|e| uncertain(e, last.slot))?;
                    available -= raw.len();
                    frames.push(raw);
                }
                let outcome = match classify(plan, &frames) {
                    Tx::Committed {
                        replies,
                        marked,
                        acl,
                    } => ApplyOutcome::Applied {
                        slot: entry.slot,
                        window: self.first,
                        replies,
                        marked,
                        acl,
                        script_hashes: Vec::new(),
                    },
                    Tx::Aborted(reason) | Tx::Uncertain(reason) => {
                        // preceding silent receipts have not been verified
                        return Err(uncertain(Error::Backend(reason), last.slot));
                    }
                };
                captured.push(outcome);
            }
            // the fresh witness and exact output ledger precede any subsequent silent EXEC
            if available != 0 {
                return Err(uncertain(
                    Error::Backend("unexpected captured apply reply bytes".into()),
                    last.slot,
                ));
            }
            sent = total;
            offset = last.end;
            entries = rest;
        }
        Ok(captured)
    }

    async fn prepare(&self, conn: &mut Conn, token: &str) -> Result<()> {
        let mut argv = vec![
            "EVAL",
            PREPARE_LUA,
            "2",
            MARKER_KEY,
            APPLY_RECEIPTS_KEY,
            PENDING,
        ];
        argv.extend(self.receipts().map(|entry| entry.token.as_str()));
        let mut wire = BytesMut::new();
        encode::command(&mut wire, &argv);
        // even a failed in-EXEC SELECT can leave the connection only in a client DB
        encode::command(&mut wire, &["SELECT", "0"]);
        Connection::encode_off(&mut wire, token);
        conn.write(&wire).await?;
        expect_reply(conn, OK).await?;
        expect_reply(conn, OK).await
    }

    async fn request_receipts(&self, conn: &mut Conn) -> Result<()> {
        let mut wire = BytesMut::new();
        encode::command(&mut wire, &["CLIENT", "REPLY", "ON"]);
        encode::command(&mut wire, &["SELECT", &STATE_DB.to_string()]);
        conn.write(&wire).await?;
        expect_reply(conn, OK).await?;
        expect_reply(conn, OK).await?;
        wire.clear();
        for entry in self.receipts() {
            let fields = RECEIPT_FIELDS.map(|name| format!("{}:{name}", entry.token));
            let mut argv = vec!["HMGET", APPLY_RECEIPTS_KEY];
            argv.extend(fields.iter().map(String::as_str));
            encode::command(&mut wire, &argv);
        }
        conn.write(&wire).await
    }

    async fn publish(&self, conn: &mut Conn) -> Result<()> {
        let (slot, t_eff) = self.marker;
        let clean = format!("{slot} {t_eff}");
        let steps: Vec<_> = self
            .receipts()
            .map(|entry| entry.plan.steps.to_string())
            .collect();
        let mut argv = vec![
            "EVAL",
            PUBLISH_LUA,
            "3",
            APPLY_RECEIPTS_KEY,
            MARKER_KEY,
            VERIFIED_KEY,
            &clean,
        ];
        for (entry, step) in self.receipts().zip(&steps) {
            argv.extend([entry.token.as_str(), step.as_str()]);
        }
        conn.expect(&argv, OK).await
    }

    fn receipts(&self) -> impl Iterator<Item = &SilentEntry> {
        self.entries
            .iter()
            .filter_map(|entry| match &entry.execution {
                Execution::Silent(silent) => Some(silent),
                Execution::Captured { .. } => None,
            })
    }
}

async fn expect_reply(conn: &mut Conn, expected: &[u8]) -> Result<()> {
    let frame = conn.read_frame().await?;
    if frame == expected {
        Ok(())
    } else {
        Err(Error::Backend(describe(&frame)))
    }
}

struct SilentPlan {
    wire: BytesMut,
    steps: usize,
    mark: bool,
    switch: bool,
    check_counters: bool,
}

#[derive(Debug)]
pub(super) struct PlanRejection {
    command: String,
    reason: &'static str,
}

impl PlanRejection {
    pub(super) fn new(raw: &[u8], reason: &'static str) -> Self {
        let command = if raw.is_empty() {
            "<missing>".into()
        } else if raw.len() <= 32
            && raw
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'-'))
        {
            raw.iter()
                .map(|b| char::from(b.to_ascii_uppercase()))
                .collect()
        } else {
            "<invalid>".into()
        };
        Self { command, reason }
    }

    pub(super) fn at(self, slot: Slot) -> Error {
        Error::UnsupportedApply {
            slot,
            command: self.command,
            reason: self.reason,
            applied: Vec::new(),
        }
    }
}

impl SilentPlan {
    /// nothing but the mark and the receipt
    fn empty(mark: Option<&Mark>, attempt: &str) -> Self {
        let mut out = Self {
            wire: BytesMut::new(),
            steps: 0,
            mark: mark.is_some(),
            switch: false,
            check_counters: false,
        };
        encode::command(&mut out.wire, &["MULTI"]);
        match mark {
            Some(mark) => out.publish_mark(mark, attempt),
            None => out.recorded("record()", &[], std::iter::empty(), attempt),
        }
        encode::command(&mut out.wire, &["EXEC"]);
        out
    }

    fn new(
        e: &Entry,
        mark: Option<&Mark>,
        t_eff: u64,
        attempt: &str,
        switch: bool,
        precise: bool,
        scripting: Option<(Slot, &[script::Step])>,
    ) -> std::result::Result<Self, PlanRejection> {
        if e.db >= STATE_DB {
            return Err(PlanRejection::new(b"SELECT", "invalid client database"));
        }
        let mut out = Self {
            wire: BytesMut::new(),
            steps: 0,
            mark: mark.is_some(),
            switch,
            check_counters: precise,
        };
        let through = scripting.map_or(0, |(_, steps)| script::required_calls(steps));
        let account = scripting
            .filter(|_| through != 0)
            .map(|(slot, _)| slot.to_string());
        encode::command(&mut out.wire, &["MULTI"]);
        if switch {
            out.recorded(
                SELECT_STATS_LUA,
                &[],
                [b"select".as_slice()].into_iter(),
                attempt,
            );
            encode::command(&mut out.wire, &["SELECT", &e.db.to_string()]);
            out.recorded(
                SELECT_STATS_LUA,
                &[],
                [b"selected".as_slice()].into_iter(),
                attempt,
            );
        }
        if precise {
            out.recorded(STATS_LUA, &[], [b"before".as_slice()].into_iter(), attempt);
        }
        if let Some(mark) = mark {
            out.publish_mark(mark, attempt);
        }
        if let Some(account) = &account {
            out.script_exact(&begin_budget(account), OK, attempt)?;
        }
        if !e.keys.is_empty() {
            out.reap(&e.keys, t_eff, attempt);
        }
        let mut boundaries = e.boundaries.iter().peekable();
        let mut i = 0;
        while let Some(argv) = e.cmds.get(i) {
            if let Some(b) = boundaries.next_if(|b| b.at as usize == i) {
                out.reap(&b.keys, e.ts_ms, attempt);
            }
            match scripting.map(|(_, steps)| &steps[i]) {
                Some(script::Step::Registry { argv, expected }) => {
                    out.script_exact(argv, expected, attempt)?;
                    i += 1;
                    continue;
                }
                Some(step @ script::Step::Call { refresh, .. }) => {
                    if let Some((argv, expected)) = refresh {
                        out.script_exact(argv, expected, attempt)?;
                    }
                    if i < through {
                        encode_invocation(
                            &mut out.wire,
                            e,
                            &argv[8..],
                            account.as_deref().expect("script budget"),
                            step,
                        );
                    }
                    i += 1;
                    continue;
                }
                Some(script::Step::Native) | None => {}
            }
            if argv
                .first()
                .is_some_and(|name| name.eq_ignore_ascii_case(b"select"))
            {
                let width = usize::from(STATE_DB) * 2 + 1;
                let end = i + width;
                if !e
                    .cmds
                    .get(i..end)
                    .is_some_and(|cmds| is_flushall_expansion(cmds, e.db))
                    || boundaries.peek().is_some_and(|b| (b.at as usize) < end)
                {
                    return Err(PlanRejection::new(b"SELECT", "unverified SELECT sequence"));
                }
                out.recorded(FLUSH_CLIENT_DBS_LUA, &[], std::iter::empty(), attempt);
                i = end;
                continue;
            }
            match unused_reply(argv) {
                UnusedReply::Skip => {}
                UnusedReply::Helper(helper) => out
                    .helper(helper, argv, attempt)
                    .map_err(|reason| PlanRejection::new(b"EVAL", reason))?,
                UnusedReply::Bulk | UnusedReply::Small => {
                    if argv.first().is_none_or(|name| {
                        [
                            b"eval".as_slice(),
                            b"eval_ro",
                            b"evalsha",
                            b"evalsha_ro",
                            b"fcall",
                            b"fcall_ro",
                            b"flushall",
                            b"select",
                            b"acl",
                            b"client",
                        ]
                        .iter()
                        .any(|&unsafe_name| name.eq_ignore_ascii_case(unsafe_name))
                    }) {
                        return Err(PlanRejection::new(
                            argv.first().map_or(&[], Bytes::as_ref),
                            "unverified command or helper",
                        ));
                    }
                    encode::command(&mut out.wire, argv);
                }
            }
            i += 1;
        }
        if !e.keys.is_empty() && e.kind != EntryKind::Reap {
            out.reap(&e.keys, t_eff, attempt);
        } else if !precise {
            out.recorded("record()", &[], std::iter::empty(), attempt);
        }
        if let Some(account) = &account {
            out.script_exact(&end_budget(account), OK, attempt)?;
        }
        if precise {
            out.recorded(STATS_LUA, &[], [b"after".as_slice()].into_iter(), attempt);
        }
        encode::command(&mut out.wire, &["EXEC"]);
        Ok(out)
    }

    fn script_exact(
        &mut self,
        argv: &[Bytes],
        expected: &[u8],
        attempt: &str,
    ) -> std::result::Result<(), PlanRejection> {
        let invalid =
            || PlanRejection::new(valkeyraft_proto::script::OP, "invalid script receipt step");
        if let [name, value] = argv
            && name.as_ref() == b"ECHO"
            && parse_bulk(expected) == Some(value.as_ref())
        {
            return Ok(());
        }
        let [name, body, count, tail @ ..] = argv else {
            return Err(invalid());
        };
        if name.as_ref() != b"EVAL" {
            return Err(invalid());
        }
        let source = std::str::from_utf8(body).map_err(|_| invalid())?;
        let keys = valkeyraft_cmd::parse_i64(count)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n <= tail.len())
            .ok_or_else(invalid)?;
        let (keys, args) = tail.split_at(keys);
        let (expected, check) = if expected == OK {
            (b"OK".as_slice(), "type(r)=='table' and r.ok==expected")
        } else {
            (
                parse_bulk(expected).ok_or_else(invalid)?,
                "type(r)=='string' and r==expected",
            )
        };
        let checked = format!(
            "local expected=table.remove(ARGV) local function run() {source} end \
             local r=run() if not ({check}) then error('apply script receipt result') end record()"
        );
        let mut receipt_args: Vec<_> = args.iter().map(Bytes::as_ref).collect();
        receipt_args.push(expected);
        self.recorded(&checked, keys, receipt_args.into_iter(), attempt);
        Ok(())
    }

    fn recorded<'a>(
        &mut self,
        body: &str,
        keys: &[Bytes],
        args: impl ExactSizeIterator<Item = &'a [u8]>,
        attempt: &str,
    ) {
        let script = format!("{RECORD_LUA}{body}");
        let nkeys = (keys.len() + 1).to_string();
        let step = self.steps.to_string();
        self.steps += 1;
        encode::array_header(&mut self.wire, 6 + keys.len() + args.len());
        for part in [b"EVAL".as_slice(), script.as_bytes(), nkeys.as_bytes()] {
            encode::bulk(&mut self.wire, part);
        }
        for key in keys {
            encode::bulk(&mut self.wire, key);
        }
        encode::bulk(&mut self.wire, APPLY_RECEIPTS_KEY.as_bytes());
        for arg in args {
            encode::bulk(&mut self.wire, arg);
        }
        encode::bulk(&mut self.wire, attempt.as_bytes());
        encode::bulk(&mut self.wire, step.as_bytes());
    }

    fn publish_mark(&mut self, mark: &Mark, attempt: &str) {
        self.recorded(
            MARK_LUA,
            &[],
            [&mark.channel[..], &mark.message].into_iter(),
            attempt,
        );
    }

    fn reap(&mut self, keys: &[Bytes], at: u64, attempt: &str) {
        let body = format!(
            "local function run() {REAP_LUA} end \
            if run()~=0 then error('apply reap result') end record()"
        );
        self.recorded(
            &body,
            keys,
            [at.to_string().as_bytes()].into_iter(),
            attempt,
        );
    }

    fn helper(
        &mut self,
        helper: ReplyHelper,
        argv: &[Bytes],
        attempt: &str,
    ) -> std::result::Result<(), &'static str> {
        let [_, _, key_count, key, args @ ..] = argv else {
            return Err("missing arguments for apply helper");
        };
        if key_count.as_ref() != b"1" {
            return Err("unexpected apply helper key count");
        }
        let valid = match helper {
            ReplyHelper::Spop => "r==0",
            ReplyHelper::LegacySpop => "r==0 or r==false or (type(r)=='table' and next(r)==nil)",
            ReplyHelper::Xadd => {
                "r==false or (type(r)=='string' and #r<=41 and string.match(r,'^%d+%-%d+$'))"
            }
        };
        let ordinary = match helper {
            ReplyHelper::Spop | ReplyHelper::LegacySpop => "code=='WRONGTYPE'",
            ReplyHelper::Xadd => "code=='WRONGTYPE' or code=='ERR'",
        };
        let script = helper.source();
        let body = format!(
            "local function run() {script} end local r=run() \
            if type(r)=='table' and type(r.err)=='string' then \
            local code=string.match(r.err,'^%-?(%S+) ') if not ({ordinary}) then return r end \
            elseif not ({valid}) then error('apply helper result') end \
            r=nil collectgarbage('collect') record()"
        );
        self.recorded(
            &body,
            std::slice::from_ref(key),
            args.iter().map(Bytes::as_ref),
            attempt,
        );
        Ok(())
    }

    fn verify(&self, token: &str, raw: &[u8]) -> Result<i64> {
        let fields = split_array(raw)?;
        let [attempt, steps, before, after, marked, select, selected] = fields.as_slice() else {
            return Err(Error::Backend("wrong shape of apply receipt".into()));
        };
        if parse_bulk(attempt) != Some(token.as_bytes())
            || parse_bulk(steps) != Some(self.steps.to_string().as_bytes())
        {
            return Err(Error::Backend("missing or incomplete apply receipt".into()));
        }
        let stats = |frame: &[u8]| {
            parse_bulk(frame)
                .and_then(ErrorStats::parse)
                .ok_or_else(|| Error::Backend("incomplete apply errorstats".into()))
        };
        if self.switch {
            let select_count = |raw: &[u8]| {
                parse_bulk(raw)
                    .and_then(|n| std::str::from_utf8(n).ok())
                    .and_then(|n| n.parse::<u64>().ok())
            };
            let start = select_count(select);
            if start.is_none() || start != select_count(selected) {
                return Err(Error::Backend(
                    "unconfirmed SELECT during silent apply".into(),
                ));
            }
        }
        if self.check_counters && !stats(before)?.accepts(stats(after)?) {
            return Err(Error::Backend(
                "uncertain errorstats during silent apply".into(),
            ));
        }
        match (self.mark, parse_bulk(marked)) {
            (false, None) if *marked == NIL => Ok(0),
            (true, Some(raw)) => valkeyraft_cmd::parse_i64(raw)
                .filter(|&n| n >= 0)
                .ok_or_else(|| Error::Backend("invalid apply mark receipt".into())),
            _ => Err(Error::Backend("missing apply mark receipt".into())),
        }
    }
}

fn is_flushall_expansion(cmds: &[Vec<Bytes>], original_db: u8) -> bool {
    let Some((restore, body)) = cmds.split_last() else {
        return false;
    };
    let (pairs, rest) = body.as_chunks::<2>();
    let selects = |argv: &[Bytes], db| {
        matches!(argv, [cmd, n] if cmd.as_ref() == b"SELECT" &&
            valkeyraft_cmd::parse_i64(n) == Some(i64::from(db)))
    };
    rest.is_empty()
        && pairs.len() == usize::from(STATE_DB)
        && selects(restore, original_db)
        && pairs.iter().zip(0..STATE_DB).all(|(pair, db)| {
            selects(&pair[0], db) && pair[1].as_slice() == [b"FLUSHDB".as_slice()]
        })
}

const COUNTER_COUNT: usize = INFRA_ERRORS.len() + 1;

fn counter_codes() -> impl Iterator<Item = &'static [u8]> {
    INFRA_ERRORS.into_iter().chain([b"VRFAULT".as_slice()])
}

struct ErrorStats {
    total: u64,
    infrastructure: [u64; COUNTER_COUNT],
}

impl ErrorStats {
    fn parse(raw: &[u8]) -> Option<Self> {
        if raw.len() > STATS_BYTES {
            return None;
        }
        let text = std::str::from_utf8(raw).ok()?;
        let mut total = None;
        let mut sum = 0u64;
        let mut infrastructure = [None; COUNTER_COUNT];
        let mut codes = std::collections::BTreeSet::new();
        for line in text.lines() {
            if let Some(value) = line.strip_prefix("total_error_replies:") {
                if total.replace(value.parse().ok()?).is_some() {
                    return None;
                }
            } else if let Some(error) = line.strip_prefix("errorstat_") {
                let (code, raw) = error.split_once(":count=")?;
                // Valkey continues counting pre-seeded codes after the custom-code table fills.
                if !codes.insert(code) {
                    return None;
                }
                let count = raw.parse().ok()?;
                sum = sum.checked_add(count)?;
                if let Some(i) = counter_codes().position(|c| c == code.as_bytes()) {
                    infrastructure[i] = Some(count);
                }
            }
        }
        if Some(sum) != total || infrastructure.iter().any(Option::is_none) {
            return None;
        }
        Some(Self {
            total: sum,
            infrastructure: infrastructure.map(Option::unwrap_or_default),
        })
    }

    fn accepts(&self, after: Self) -> bool {
        after.total >= self.total && after.infrastructure == self.infrastructure
    }
}

/// counters that are complete already stay as they are: clients see them in INFO
async fn initialize_errorstats(conn: &mut Conn) -> Result<()> {
    if countable_errorstats(conn).await? {
        return Ok(());
    }
    let args: Vec<_> = [b"EVAL".as_slice(), SEED_ERRORS_LUA.as_bytes(), b"0"]
        .into_iter()
        .chain(counter_codes())
        .collect();
    for reset in [false, true] {
        if reset {
            conn.expect(&["CONFIG", "RESETSTAT"], OK).await?;
        }
        let raw = conn.call(&args).await?;
        let errors = split_array(&raw)?;
        if errors.len() != COUNTER_COUNT
            || errors
                .iter()
                .zip(counter_codes())
                .any(|(frame, expected)| error_code(frame) != Some(expected))
        {
            return Err(Error::Backend("could not seed apply errorstats".into()));
        }
        if countable_errorstats(conn).await? {
            return Ok(());
        }
    }
    Err(Error::Backend(
        "cannot establish complete apply errorstats".into(),
    ))
}

async fn countable_errorstats(conn: &mut Conn) -> Result<bool> {
    let stats = conn.call(&["INFO", "stats", "errorstats"]).await?;
    Ok(parse_bulk(&stats).and_then(ErrorStats::parse).is_some())
}

#[cfg(test)]
#[path = "tests/admission.rs"]
mod admission_tests;

#[cfg(test)]
#[path = "tests/guard.rs"]
mod guard_tests;

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };

    use super::*;

    /// a guard against a hang only
    const GUARD: Duration = Duration::from_secs(50);

    fn stats(oom: u64, ordinary: u64, omit_oom: bool) -> String {
        let mut total = ordinary;
        let mut body = format!("errorstat_ERR:count={ordinary}\r\n");
        for code in counter_codes() {
            if omit_oom && code == b"OOM" {
                continue;
            }
            let count = if code == b"OOM" { oom } else { 1 };
            total += count;
            let code = std::str::from_utf8(code).unwrap();
            body += &format!("errorstat_{code}:count={count}\r\n");
        }
        format!("total_error_replies:{total}\r\n{body}")
    }

    fn receipt(parts: [&str; 4], marked: Option<&str>, select: Option<[&str; 2]>) -> BytesMut {
        let mut reply = BytesMut::new();
        encode::array_header(&mut reply, 7);
        for part in parts {
            encode::bulk(&mut reply, part.as_bytes());
        }
        for field in [
            marked,
            select.map(|counts| counts[0]),
            select.map(|counts| counts[1]),
        ] {
            if let Some(field) = field {
                encode::bulk(&mut reply, field.as_bytes());
            } else {
                reply.extend_from_slice(NIL);
            }
        }
        reply
    }

    #[test]
    fn receipts_prove_attempt_steps_mark_and_native_infrastructure_codes() {
        let plan = SilentPlan {
            wire: BytesMut::new(),
            steps: 3,
            mark: true,
            switch: false,
            check_counters: true,
        };
        let start = stats(1, 0, false);
        let ordinary = stats(1, 2, false);
        let guard_fault = stats(1, 1, false)
            .replace("errorstat_VRFAULT:count=1", "errorstat_VRFAULT:count=2")
            .replace("errorstat_ERR:count=1", "errorstat_ERR:count=0");
        let complete = ["id-slot-attempt", "3", &start, &ordinary];
        assert_eq!(
            plan.verify(complete[0], &receipt(complete, Some("2"), None))
                .unwrap(),
            2
        );
        for bad in [
            receipt(complete, None, None),
            receipt(complete, Some("-1"), None),
            receipt(["stale", "3", &start, &ordinary], Some("2"), None),
            receipt(["id-slot-attempt", "2", &start, &ordinary], Some("2"), None),
            receipt(["id-slot-attempt", "3", &start, ""], Some("2"), None),
            receipt(
                ["id-slot-attempt", "3", &start, &guard_fault],
                Some("2"),
                None,
            ),
            receipt(
                ["id-slot-attempt", "3", &start, &stats(2, 0, false)],
                Some("2"),
                None,
            ),
        ] {
            assert!(plan.verify(complete[0], &bad).is_err());
        }
        let switched = SilentPlan {
            switch: true,
            ..plan
        };
        assert!(
            switched
                .verify(
                    complete[0],
                    &receipt(complete, Some("2"), Some(["11", "11"]))
                )
                .is_ok()
        );
        assert!(
            switched
                .verify(
                    complete[0],
                    &receipt(complete, Some("2"), Some(["11", "12"])),
                )
                .is_err()
        );
    }

    #[test]
    fn full_known_errorstats_are_usable_and_missing_codes_are_uncertain() {
        let before = stats(1, 1, false);
        let total = format!("total_error_replies:{}", COUNTER_COUNT + 1);
        let with_overflow = format!("total_error_replies:{}", COUNTER_COUNT + 2);
        let full =
            before.replace(&total, &with_overflow) + "errorstat_ERRORSTATS_OVERFLOW:count=1\r\n";
        let before = ErrorStats::parse(before.as_bytes()).unwrap();
        assert!(before.accepts(ErrorStats::parse(full.as_bytes()).unwrap()));
        assert!(!before.accepts(ErrorStats::parse(stats(1, 0, false).as_bytes()).unwrap()));
        assert!(ErrorStats::parse(stats(1, 0, true).as_bytes()).is_none());
        assert!(
            ErrorStats::parse(
                full.replace(&with_overflow, "total_error_replies:99")
                    .as_bytes()
            )
            .is_none()
        );
    }

    #[test]
    fn functions_stay_out_of_both_ordered_routes() {
        use valkeyraft_cmd::{RejectKind, Route, route, route_queued};
        for verb in ["FCALL", "FCALL_RO"] {
            let argv = [verb, "fixture", "0"].map(Bytes::from);
            for result in [route(&argv), route_queued(&argv)] {
                assert!(
                    matches!(result, Route::Reject(r) if r.reason == RejectKind::ByDesign),
                    "{verb}"
                );
            }
        }
    }

    #[test]
    fn aggregate_counters_cannot_distinguish_the_source_of_an_infrastructure_code() {
        // the captured verifier would see an ordinary array for a nested script error
        let entry = command_entry("INCR");
        let value = Value::Entry(entry.clone().into());
        let item = ApplyItem {
            slot: 1,
            value: &value,
            reply_resp3: Some(false),
            watch_aborted: false,
            mark: None,
        };
        let plan = encode_entry(&mut BytesMut::new(), &entry, 1, &item, None, false);
        let common = [
            Bytes::from_static(OK),
            Bytes::from_static(QUEUED),
            Bytes::from_static(QUEUED),
        ];
        let nested = Bytes::from_static(b"*2\r\n+OK\r\n*1\r\n-OOM modeled nested result\r\n");
        let native = Bytes::from_static(b"*2\r\n+OK\r\n-OOM modeled command failure\r\n");
        let frames = |last| common.iter().cloned().chain([last]).collect::<Vec<_>>();
        assert!(matches!(
            classify(&plan, &frames(nested)),
            Tx::Committed { .. }
        ));
        assert!(matches!(classify(&plan, &frames(native)), Tx::Uncertain(_)));

        // global snapshots have the same evidence if either modeled error is counted
        let start = ErrorStats::parse(stats(1, 0, false).as_bytes()).unwrap();
        assert!(!start.accepts(ErrorStats::parse(stats(2, 0, false).as_bytes()).unwrap()));
        assert!(start.accepts(ErrorStats::parse(stats(1, 0, false).as_bytes()).unwrap()));
    }

    #[test]
    fn script_singleton_keeps_budget_prefix_and_reaps_when_replies_are_suppressed() {
        use valkeyraft_proto::script::{self as wire, Call, Source};

        let x = Bytes::from_static(b"x");
        let inputs = [
            x.clone(),
            Bytes::from_static(b"first argument"),
            Bytes::from_static(b"second\0argument"),
        ];
        let call = |digit: u8, read_only| {
            let id = Bytes::from(vec![digit; 64]);
            (
                Call {
                    id: &id,
                    source: Source::Temporary,
                    read_only,
                    seed: 1,
                    numkeys: 1,
                    input: &inputs,
                }
                .operation(),
                script::Step::Call {
                    native: Bytes::from(vec![digit; 40]),
                    identity: id,
                    read_only,
                    seed: 1,
                    keys: 1,
                    refresh: None,
                },
            )
        };
        let (argv, steps): (Vec<_>, Vec<_>) = [
            call(b'a', true),
            (
                vec!["SET".into(), "ordinary".into(), "one".into()],
                script::Step::Native,
            ),
            call(b'b', true),
            call(b'c', false),
            call(b'd', true),
            (vec!["INCR".into(), "after".into()], script::Step::Native),
        ]
        .into_iter()
        .unzip();
        let mut entry = command_entry("INCR");
        entry.kind = EntryKind::Txn;
        entry.db = 1;
        entry.ts_ms = 3;
        entry.cmds = argv;
        entry.keys = vec![x.clone()];
        entry.boundaries = vec![valkeyraft_proto::Boundary {
            at: 4,
            keys: vec![x],
        }];
        let value = Value::Entry(entry.clone().into());
        let mut item = ApplyItem {
            slot: 7,
            value: &value,
            reply_resp3: Some(false),
            watch_aborted: false,
            mark: None,
        };
        let decode = |wire: &[u8]| {
            let mut input = wire;
            let mut commands = Vec::new();
            while let Some((argv, length)) = valkeyraft_resp::parse_request(input).unwrap() {
                commands.push(argv);
                input = &input[length..];
            }
            assert!(input.is_empty());
            commands
        };
        let mut captured = BytesMut::new();
        encode_entry(&mut captured, &entry, 5, &item, Some(&steps), false);
        let silent =
            SilentPlan::new(&entry, None, 5, "attempt", true, true, Some((7, &steps))).unwrap();
        let captured = decode(&captured);
        let silent = decode(&silent.wire);
        let actions = |commands: &[Vec<Bytes>]| {
            commands
                .iter()
                .filter_map(|argv| match argv[0].as_ref() {
                    b"EVALSHA" => {
                        assert_eq!(argv.len(), inputs.len() + 9);
                        assert_eq!(argv[2], "1");
                        let (args, guard_tail) = argv[3..].split_at(inputs.len());
                        assert_eq!(args, inputs);
                        assert_eq!(&guard_tail[..4], &["1", "1", "3", "7"]);
                        assert_eq!(
                            guard_tail[4],
                            if matches!(argv[1][0], b'c') { "0" } else { "1" },
                        );
                        assert_eq!(guard_tail[5], vec![argv[1][0]; 64]);
                        Some(argv[1][0])
                    }
                    b"SET" => Some(b's'),
                    b"INCR" => Some(b'i'),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(actions(&captured), b"asbcdi");
        assert_eq!(actions(&silent), b"asbci");
        // A small model consumes the invocation budget in wire order.
        let run = |commands: &[Vec<Bytes>], mut budget: u8| {
            let (mut writer, mut ordinary) = (false, Vec::new());
            for action in actions(commands) {
                match action {
                    b's' | b'i' => ordinary.push(action),
                    call => {
                        let cost = if call == b'b' { 2 } else { 1 };
                        if let Some(remaining) = budget.checked_sub(cost) {
                            budget = remaining;
                            writer |= call == b'c';
                        } else {
                            budget = 0;
                        }
                    }
                }
            }
            (writer, ordinary)
        };
        for (budget, writer) in [(2, false), (4, true), (5, true)] {
            assert_eq!(run(&captured, budget), (writer, b"si".to_vec()));
            assert_eq!(run(&silent, budget), run(&captured, budget));
        }
        assert_eq!(
            silent
                .iter()
                .filter(|argv| argv
                    .iter()
                    .any(|arg| arg.as_ref() == wire::BUDGET.as_bytes()))
                .count(),
            2
        );
        let mut dates = Vec::new();
        for argv in &silent {
            if let [name, source, _, key, _, date, ..] = argv.as_slice()
                && name.as_ref() == b"EVAL"
                && source
                    .windows(REAP_LUA.len())
                    .any(|part| part == REAP_LUA.as_bytes())
                && key.as_ref() == b"x"
            {
                dates.push(date.clone());
            }
        }
        assert_eq!(
            dates,
            [
                Bytes::from_static(b"5"),
                Bytes::from_static(b"3"),
                Bytes::from_static(b"5")
            ]
        );
        item.watch_aborted = true;
        let mut aborted = BytesMut::new();
        encode_entry(&mut aborted, &entry, 5, &item, None, false);
        assert!(actions(&decode(&aborted)).is_empty());
        let next = SilentPlan::new(&entry, None, 5, "next", true, true, Some((8, &steps))).unwrap();
        assert!(
            decode(&next.wire)
                .iter()
                .filter(|argv| argv[0].as_ref() == b"EVALSHA")
                .all(|argv| argv[argv.len() - 3].as_ref() == b"8")
        );
    }

    async fn expect_command(socket: &mut TcpStream, argv: &[&str]) {
        let mut want = BytesMut::new();
        encode::command(&mut want, argv);
        let mut got = vec![0; want.len()];
        socket.read_exact(&mut got).await.unwrap();
        assert_eq!(got, want);
    }

    #[tokio::test]
    async fn initially_full_mock_errorstats_are_reset_and_seeded() {
        let (_observer, mut data, mut socket, _control, _listener) = mock_connections().await;
        let model = async {
            let mut seeded = BytesMut::new();
            encode::array_header(&mut seeded, COUNTER_COUNT);
            for code in counter_codes() {
                let mut error = code.to_vec();
                error.extend_from_slice(b" fixture");
                encode::error(&mut seeded, &error);
            }
            let seed: Vec<_> = ["EVAL", SEED_ERRORS_LUA, "0"]
                .into_iter()
                .chain(counter_codes().map(|code| std::str::from_utf8(code).unwrap()))
                .collect();
            expect_command(&mut socket, &["INFO", "stats", "errorstats"]).await;
            let incomplete = "total_error_replies:4\r\nerrorstat_ERRORSTATS_OVERFLOW:count=4\r\n";
            let mut frame = BytesMut::new();
            encode::bulk(&mut frame, incomplete.as_bytes());
            socket.write_all(&frame).await.unwrap();
            for filled in [true, false] {
                expect_command(&mut socket, &seed).await;
                socket.write_all(&seeded).await.unwrap();
                expect_command(&mut socket, &["INFO", "stats", "errorstats"]).await;
                let counters = if filled {
                    incomplete.to_owned()
                } else {
                    stats(1, 0, false)
                };
                let mut frame = BytesMut::new();
                encode::bulk(&mut frame, counters.as_bytes());
                socket.write_all(&frame).await.unwrap();
                if filled {
                    expect_command(&mut socket, &["CONFIG", "RESETSTAT"]).await;
                    socket.write_all(OK).await.unwrap();
                }
            }
        };
        tokio::time::timeout(GUARD, async {
            let (result, ()) = tokio::join!(initialize_errorstats(&mut data), model);
            result.unwrap()
        })
        .await
        .unwrap();
    }

    async fn mock_connections() -> (Connection, Conn, TcpStream, TcpStream, TcpListener) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let data = Conn::connect(&addr).await.unwrap();
        let (data_socket, _) = listener.accept().await.unwrap();
        let observer = Conn::connect(&addr).await.unwrap();
        let (control_socket, _) = listener.accept().await.unwrap();
        let connection = Connection {
            observer,
            client_id: "4".into(),
            attempt: 0,
        };
        (connection, data, data_socket, control_socket, listener)
    }

    #[tokio::test]
    async fn a_later_unsupported_script_returns_only_the_verified_prefix() {
        let (_observer, conn, mut socket, _control, listener) = mock_connections().await;
        let mut applier = Applier {
            conn,
            marker: None,
            wbuf: BytesMut::new(),
            poisoned: false,
            registry: None,
            loaded_wrappers: HashMap::new(),
            address: listener.local_addr().unwrap().to_string(),
            silent: None,
            reaps: Reaps::default(),
        };
        let first = Value::Entry(command_entry("INCR").into());
        let mut later = command_entry("INCR");
        later.cmds = vec![
            ["EVAL", "return 'fixture-body'", "0"]
                .map(Bytes::from)
                .into(),
        ];
        let later = Value::Entry(later.into());
        let items = [first, later];
        let items: Vec<_> = items
            .iter()
            .enumerate()
            .map(|(index, value)| ApplyItem {
                slot: index as Slot,
                value,
                reply_resp3: Some(false),
                watch_aborted: false,
                mark: None,
            })
            .collect();
        let backend = async {
            for command in [&["SET", MARKER_KEY, PENDING][..], &["SELECT", "0"][..]] {
                expect_command(&mut socket, command).await;
                socket.write_all(OK).await.unwrap();
            }
            for command in [
                &["MULTI"][..],
                &["SELECT", "0"][..],
                &["INCR", "k"][..],
                &["EXEC"][..],
            ] {
                expect_command(&mut socket, command).await;
            }
            socket
                .write_all(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n:1\r\n")
                .await
                .unwrap();
            for command in [
                &["SELECT", "16"][..],
                &["MSET", MARKER_KEY, "0 1", VERIFIED_KEY, "0 1"][..],
            ] {
                expect_command(&mut socket, command).await;
                socket.write_all(OK).await.unwrap();
            }
        };
        let (result, ()) = tokio::time::timeout(GUARD, async {
            tokio::join!(applier.apply_batch(&items), backend)
        })
        .await
        .unwrap();
        let error = result.unwrap_err();
        assert!(!error.to_string().contains("fixture-body"));
        assert!(
            matches!(error, Error::UnsupportedApply { slot: 1, command, applied, .. }
            if command == "EVAL" && matches!(applied.as_slice(), [ApplyOutcome::Applied { slot: 0, .. }]))
        );
        assert_eq!(applier.marker(), Some((0, 1)));
    }

    async fn send_output(socket: &mut TcpStream, witness: &str, sent: u64) {
        let info = format!("id=4 obl=0 oll=0 lib-ver={witness} tot-net-in=7 tot-net-out={sent}\n");
        let mut frame = BytesMut::new();
        encode::bulk(&mut frame, info.as_bytes());
        socket.write_all(&frame).await.unwrap();
    }

    fn command_entry(name: &'static str) -> Entry {
        Entry {
            id: valkeyraft_proto::EntryId {
                origin: 0,
                incarnation: 1,
                seq: 0,
            },
            ts_ms: 1,
            seed: 0,
            db: 0,
            kind: EntryKind::Cmd,
            mode: valkeyraft_proto::Mode::Quorum,
            keys: Vec::new(),
            cmds: vec![[name, "k"].map(Bytes::from).to_vec()],
            boundaries: Vec::new(),
            watch: Vec::new(),
            touches: Vec::new(),
        }
    }

    #[test]
    fn scalar_consumers_and_inline_writes_share_a_native_run() {
        let mut push = command_entry("RPUSH");
        push.cmds[0].push(Bytes::from_static(b"value"));
        let mut set = command_entry("SET");
        set.cmds[0].push(Bytes::from_static(b"value"));
        set.db = 1;
        let values = [
            Value::Entry(push.into()),
            Value::Noop,
            Value::Entry(command_entry("lpop").into()),
            Value::Entry(set.into()),
            Value::Entry(command_entry("GETDEL").into()),
        ];
        let items: Vec<_> = values
            .iter()
            .enumerate()
            .map(|(i, value)| ApplyItem {
                slot: i as Slot,
                value,
                reply_resp3: (i == 2).then_some(false),
                watch_aborted: false,
                mark: None,
            })
            .collect();
        assert!(consuming_run(&items, None));
        assert!(consuming_run(&items, Some(3)));
        assert!(!consuming_run(&items, Some(4)));
    }

    #[test]
    fn unproved_neighbours_cut_consuming_runs_and_whole_transactions() {
        let pop = Value::Entry(command_entry("RPOP").into());
        let skipped = Value::Entry(command_entry("GET").into());
        fn item(slot: Slot, value: &Value) -> ApplyItem<'_> {
            ApplyItem {
                slot,
                value,
                reply_resp3: None,
                watch_aborted: false,
                mark: None,
            }
        }
        let captured_get = ApplyItem {
            reply_resp3: Some(false),
            ..item(2, &skipped)
        };
        assert!(consuming_run(&[item(1, &pop), item(2, &skipped)], None));
        assert!(consuming_run(&[item(1, &pop), captured_get], None));

        for argv in [
            &["ZPOPMIN", "k"][..],
            &["ZPOPMAX", "k"][..],
            &["GETSET", "k", "new"][..],
            &["SET", "k", "new", "GET"][..],
        ] {
            let mut entry = command_entry("GETDEL");
            entry.cmds[0] = argv
                .iter()
                .map(|&word| Bytes::from_static(word.as_bytes()))
                .collect();
            assert!(
                consuming_run(&[item(1, &Value::Entry(entry.into()))], None),
                "{argv:?}"
            );
        }

        for argv in [
            &["COPY", "a", "k"][..],
            &["SETRANGE", "k", "1", "x"][..],
            &["SET", "k", "new", "NX", "GET"][..],
            &["GETEX", "k", "PERSIST"][..],
            &["LPOP", "k", "1"][..],
            &["ZPOPMIN", "k", "1"][..],
            &["SPOP", "k"][..],
            &["EVAL", "return 0", "0"][..],
        ] {
            let unproved = argv
                .iter()
                .map(|&word| Bytes::from_static(word.as_bytes()))
                .collect();
            let mut entry = command_entry("GETDEL");
            entry.kind = EntryKind::Txn;
            entry.cmds.insert(0, unproved);
            let value = Value::Entry(entry.into());
            let boundary = item(2, &value);
            assert!(needs_silence(&boundary));
            assert!(!consuming_run(&[boundary, item(3, &pop)], None), "{argv:?}");
            assert!(!consuming_run(&[item(1, &pop), boundary], None), "{argv:?}");
        }

        for (line, eligible_with_receiver) in [
            ("LRANGE k 0 -1", true),
            ("LPOP k 2", true),
            ("LMOVE k other LEFT RIGHT", true),
            ("RPOPLPUSH k other", true),
            ("GETEX k PERSIST", true),
            ("SET k new NX GET", true),
            ("COPY k other", false),
            ("RESTORE k 0 value", false),
            ("SETRANGE k 5 value", false),
            ("SETBIT k 5 1", false),
            ("BITFIELD k SET u8 0 1", false),
            ("BITOP OR k other", false),
            ("SORT k STORE other", false),
            ("ZUNIONSTORE k 1 other", false),
            ("ZRANGESTORE k other 0 1", false),
            ("GEOSEARCHSTORE k other FROMMEMBER x BYRADIUS 1 m", false),
            ("GEORADIUS k 0 0 1 m STORE other", false),
            ("INCRBYFLOAT k 1.5", false),
            ("HINCRBYFLOAT k f 1.5", false),
            ("EVAL return 0", false),
        ] {
            let mut entry = command_entry("INCR");
            entry.kind = EntryKind::Txn;
            entry
                .cmds
                .push(line.split_ascii_whitespace().map(Bytes::from).collect());
            let value = Value::Entry(entry.into());
            let captured = ApplyItem {
                reply_resp3: Some(false),
                ..item(2, &value)
            };
            assert_eq!(
                consuming_run(&[item(1, &pop), captured], None),
                eligible_with_receiver,
                "{line}"
            );
        }
    }

    #[tokio::test]
    async fn native_mixes_keep_their_actual_dispatch_writes_bounded() {
        let paired = [("LPOP list", false), ("GET key", true)];
        let ordinary = [
            ("SET key value", false),
            ("HINCRBY hash count 1", true),
            ("LPOP list", false),
            ("SREM set member", false),
            ("GETDEL key", true),
            ("RPUSH list item", false),
            ("LTRIM list 0 -1", false),
            ("ZPOPMIN zset", false),
            ("GET key", true),
            ("HDEL hash field", false),
        ];
        let writes = [
            ("LPOP list", false),
            ("APPEND key suffix", false),
            ("GETDEL key", false),
            ("LSET list 0 item", false),
            ("LMOVE list other LEFT RIGHT", true),
        ];
        for load in [paired.as_slice(), ordinary.as_slice(), writes.as_slice()] {
            let (quiet, conn, mut socket, _observer, _) = mock_connections().await;
            let mut applier = Applier {
                conn,
                marker: None,
                wbuf: BytesMut::new(),
                poisoned: false,
                registry: None,
                loaded_wrappers: HashMap::new(),
                address: String::new(),
                silent: Some(quiet),
                reaps: Reaps::default(),
            };
            let values: Vec<_> = load
                .iter()
                .cycle()
                .take(256)
                .map(|(line, _)| {
                    let mut entry = command_entry("INCR");
                    entry.cmds[0] = line.split_ascii_whitespace().map(Bytes::from).collect();
                    Value::Entry(entry.into())
                })
                .collect();
            let items: Vec<_> = values
                .iter()
                .zip(load.iter().cycle())
                .enumerate()
                .map(|(i, (value, (_, capture)))| ApplyItem {
                    slot: (i + 1) as Slot,
                    value,
                    reply_resp3: capture.then_some(false),
                    watch_aborted: false,
                    mark: None,
                })
                .collect();
            let mock = async {
                for argv in [&["SET", MARKER_KEY, PENDING][..], &["SELECT", "0"][..]] {
                    expect_command(&mut socket, argv).await;
                    socket.write_all(OK).await.unwrap();
                }
                for ((line, _), _) in load.iter().cycle().zip(&items) {
                    let argv: Vec<_> = line.split_ascii_whitespace().collect();
                    expect_command(&mut socket, &["MULTI"]).await;
                    expect_command(&mut socket, &["SELECT", "0"]).await;
                    expect_command(&mut socket, &argv).await;
                    expect_command(&mut socket, &["EXEC"]).await;
                    socket
                        .write_all(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n:1\r\n")
                        .await
                        .unwrap();
                }
                for argv in [
                    &["SELECT", "16"][..],
                    &["MSET", MARKER_KEY, "256 1", VERIFIED_KEY, "256 1"][..],
                ] {
                    expect_command(&mut socket, argv).await;
                    socket.write_all(OK).await.unwrap();
                }
            };
            let ((), result) = tokio::time::timeout(GUARD, async {
                tokio::join!(mock, applier.apply_batch(&items))
            })
            .await
            .unwrap();
            let outcomes = result.unwrap();
            assert_eq!(outcomes.len(), 256);
            for (outcome, item) in outcomes.iter().zip(&items) {
                assert!(matches!(outcome, ApplyOutcome::Applied {slot, replies, ..}
                    if *slot == item.slot && replies.len() == usize::from(item.reply_resp3.is_some())));
            }
            assert_eq!(applier.conn.writes, 3, "{load:?}");
            assert_eq!(applier.silent.as_ref().unwrap().observer.writes, 0);
        }
    }

    #[tokio::test]
    async fn unlisted_writes_join_silent_windows_instead_of_splitting_each_entry() {
        let (quiet, conn, _, _, _) = mock_connections().await;
        let mut applier = Applier {
            conn,
            marker: None,
            wbuf: BytesMut::new(),
            poisoned: false,
            registry: None,
            loaded_wrappers: HashMap::new(),
            address: String::new(),
            silent: Some(quiet),
            reaps: Reaps::default(),
        };
        let pop = Value::Entry(command_entry("LPOP").into());
        let mut grow = command_entry("SETRANGE");
        grow.cmds[0].extend(["1", "v"].map(Bytes::from));
        let grow = Value::Entry(grow.into());
        let items: Vec<_> = (0..256)
            .map(|slot| ApplyItem {
                slot,
                value: if slot.is_multiple_of(2) { &pop } else { &grow },
                reply_resp3: None,
                watch_aborted: false,
                mark: None,
            })
            .collect();
        let mut remaining = items.as_slice();
        let mut windows = 0;
        while !remaining.is_empty() {
            assert_eq!(applier.apply_run(remaining), (remaining.len(), true));
            let window = Window::plan(
                applier.silent.as_mut().unwrap(),
                remaining,
                applier.marker,
                MAX_WINDOW_ENTRIES,
                MAX_BATCH_BYTES,
            )
            .unwrap();
            assert_eq!(window.count, 64);
            assert_eq!(window.receipts().count(), 64);
            assert!(
                window
                    .entries
                    .iter()
                    .all(|entry| matches!(entry.execution, Execution::Silent(_)))
            );
            windows += 1;
            applier.marker = Some(window.marker);
            remaining = &remaining[window.count..];
        }
        assert_eq!(windows, 4);

        let sparse: Vec<_> = (0..256)
            .map(|slot| ApplyItem {
                slot,
                value: if slot % 20 == 19 { &grow } else { &pop },
                reply_resp3: (slot % 20 != 19 && slot % 2 == 1).then_some(false),
                watch_aborted: false,
                mark: None,
            })
            .collect();
        applier.marker = None;
        assert_eq!(applier.apply_run(&sparse), (256, true));
        let mut stages = 0;
        for batch in sparse.chunks(64) {
            let window = Window::plan(
                applier.silent.as_mut().unwrap(),
                batch,
                applier.marker,
                MAX_WINDOW_ENTRIES,
                MAX_BATCH_BYTES,
            )
            .unwrap();
            stages += window
                .entries
                .iter()
                .filter(|entry| {
                    matches!(
                        entry.execution,
                        Execution::Captured {
                            off_witness: Some(_),
                            ..
                        }
                    )
                })
                .count();
            assert_eq!(window.count, 64);
            assert!(!window.moves_only);
            applier.marker = Some(window.marker);
        }
        assert_eq!(
            stages, 116,
            "each sparse mixed capture stage needs its own OFF proof"
        );
    }

    #[test]
    fn a_pop_uses_silent_apply_and_preserves_boundary_reap_times() {
        let [(_, legacy), _] = valkeyraft_cmd::admission_fixtures::historical_helpers();
        let pop = ["SPOP", "k"].map(Bytes::from);
        let current = valkeyraft_cmd::normalize(&pop, 1, 0, 0).unwrap().cmds;
        for cmds in [current, vec![legacy]] {
            pop_keeps_boundary_reap_times(cmds);
        }
    }

    fn pop_keeps_boundary_reap_times(cmds: Vec<Vec<Bytes>>) {
        let mut entry = command_entry("SPOP");
        entry.kind = EntryKind::Txn;
        entry.cmds = cmds;
        entry.keys = vec![Bytes::from_static(b"k")];
        entry.boundaries.push(valkeyraft_proto::Boundary {
            at: 0,
            keys: vec![Bytes::from_static(b"boundary-key")],
        });
        let value = Value::Entry(entry.into());
        let item = ApplyItem {
            slot: 1,
            value: &value,
            reply_resp3: None,
            watch_aborted: false,
            mark: None,
        };
        assert!(needs_silence(&item));
        let Value::Entry(entry) = &value else {
            unreachable!()
        };
        let plan = SilentPlan::new(entry, None, 3, "4-1-1", false, true, None).unwrap();
        let mut wire = &plan.wire[..];
        let mut dates = Vec::new();
        while let Some((argv, encoded)) = valkeyraft_resp::parse_request(wire).unwrap() {
            if let [name, script, _, key, _, date, ..] = &argv[..]
                && name == "EVAL"
                && std::str::from_utf8(script).unwrap().contains("PEXPIRETIME")
            {
                dates.push((key.clone(), date.clone()));
            }
            wire = &wire[encoded..];
        }
        assert_eq!(
            dates,
            [("k", "3"), ("boundary-key", "1"), ("k", "3")]
                .map(|(key, time)| (Bytes::from(key), Bytes::from(time)))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reply_off_and_exec_can_each_wait_for_a_busy_backend() {
        let (mut conn, mut data, mut data_socket, mut control_socket, _) = mock_connections().await;
        let token = "4-5-1";
        let mut wire = BytesMut::new();
        encode::command(&mut wire, &["MULTI"]);
        encode::command(&mut wire, &["EXEC"]);
        let delay = Duration::from_secs(31);
        let started = tokio::time::Instant::now();
        let old_witness = "4-4-1";
        let mock = async {
            expect_command(&mut control_socket, &["CLIENT", "LIST", "ID", "4"]).await;
            send_output(&mut control_socket, old_witness, 100).await;
            expect_command(&mut data_socket, &["CLIENT", "REPLY", "OFF"]).await;
            expect_command(&mut data_socket, &["CLIENT", "SETINFO", "LIB-VER", token]).await;
            expect_command(&mut control_socket, &["CLIENT", "LIST", "ID", "4"]).await;
            tokio::time::sleep(delay).await;
            send_output(&mut control_socket, old_witness, 100).await;
            let mut unexpected = [0];
            tokio::select! {
                biased;
                result = data_socket.read(&mut unexpected) => {
                    panic!("data socket changed before the new witness: {result:?}");
                }
                () = expect_command(&mut control_socket, &["CLIENT", "LIST", "ID", "4"]) => {}
            }
            assert_eq!(
                data_socket.try_read(&mut [0]).unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock
            );
            send_output(&mut control_socket, token, 100).await;
            expect_command(&mut data_socket, &["MULTI"]).await;
            expect_command(&mut data_socket, &["EXEC"]).await;
            expect_command(&mut data_socket, &["CLIENT", "REPLY", "ON"]).await;
            tokio::time::sleep(delay).await;
            data_socket.write_all(OK).await.unwrap();
            Ok(())
        };
        let apply = async {
            conn.execute(&mut data, token, &wire).await?;
            assert!(started.elapsed() >= delay * 2);
            Ok::<_, Error>(())
        };
        tokio::try_join!(mock, apply).unwrap();
    }

    #[tokio::test]
    async fn reply_off_detects_data_disconnect_while_the_observer_waits() {
        let (mut conn, mut data, mut data_socket, mut control_socket, _) = mock_connections().await;
        let token = "4-5-1";
        let mock = async {
            expect_command(&mut control_socket, &["CLIENT", "LIST", "ID", "4"]).await;
            send_output(&mut control_socket, "", 100).await;
            expect_command(&mut data_socket, &["CLIENT", "REPLY", "OFF"]).await;
            expect_command(&mut data_socket, &["CLIENT", "SETINFO", "LIB-VER", token]).await;
            expect_command(&mut control_socket, &["CLIENT", "LIST", "ID", "4"]).await;
            data_socket.shutdown().await.unwrap();
        };
        let ((), result) = tokio::time::timeout(GUARD, async {
            tokio::join!(mock, conn.turn_off(&mut data, token))
        })
        .await
        .unwrap();
        assert!(matches!(result, Err(Error::Closed)));
    }

    #[tokio::test]
    async fn an_incomplete_silent_receipt_preserves_only_its_finalized_prefix() {
        failed_silent_window(false).await;
    }

    #[tokio::test]
    async fn foreign_errors_leave_a_silent_run_unlocated_and_allow_precise_replay() {
        failed_silent_window(true).await;
    }

    async fn failed_silent_window(interleaved: bool) {
        let (quiet, conn, mut socket, dead_observer, listener) = mock_connections().await;
        drop(dead_observer);
        let mut applier = Applier {
            conn,
            marker: None,
            wbuf: BytesMut::new(),
            poisoned: false,
            registry: None,
            loaded_wrappers: HashMap::new(),
            address: socket.local_addr().unwrap().to_string(),
            silent: Some(quiet),
            reaps: Reaps::default(),
        };
        let mut retained = command_entry("GETEX");
        retained.cmds[0].push(Bytes::from_static(b"PERSIST"));
        let values = [
            Value::Entry(command_entry("INCR").into()),
            Value::Entry(retained.clone().into()),
            Value::Noop,
            Value::Entry(command_entry("DECR").into()),
            Value::Entry(retained.into()),
            Value::Noop,
        ];
        let items: Vec<_> = values
            .iter()
            .enumerate()
            .map(|(slot, value)| ApplyItem {
                slot: slot as Slot,
                value,
                reply_resp3: (slot == 0).then_some(false),
                watch_aborted: false,
                mark: None,
            })
            .collect();
        let quiet = applier.silent.as_mut().unwrap();
        let window = Window::plan(quiet, &items[1..], Some((0, 1)), 64, usize::MAX).unwrap();
        quiet.attempt = 0;
        let [first, middle, last] = window.entries.as_slice() else {
            panic!("expected three EXECs");
        };
        let plans = [first.silent(), middle.silent(), last.silent()];
        let baseline = stats(1, 0, false);
        let changed = stats(2, 0, false);
        let expected_reason = if interleaved {
            "uncertain errorstats"
        } else {
            "incomplete apply receipt"
        };
        let fake = async {
            for (argv, frame) in [
                (&["SET", MARKER_KEY, PENDING][..], OK),
                (&["SELECT", "0"][..], OK),
                (&["MULTI"][..], OK),
                (&["SELECT", "0"][..], QUEUED),
                (&["INCR", "k"][..], QUEUED),
                (&["EXEC"][..], b"*2\r\n+OK\r\n:1\r\n"),
                (&["SELECT", "16"][..], OK),
                (&["MSET", MARKER_KEY, "0 1", VERIFIED_KEY, "0 1"][..], OK),
            ] {
                expect_command(&mut socket, argv).await;
                socket.write_all(frame).await.unwrap();
            }
            let (mut observer, _) = listener.accept().await.unwrap();
            for peer in [&mut observer, &mut socket] {
                expect_command(peer, &["INFO", "server"]).await;
                peer.write_all(b"$12\r\nrun_id:mock\n\r\n").await.unwrap();
            }
            expect_command(&mut socket, &["CLIENT", "ID"]).await;
            socket.write_all(b":4\r\n").await.unwrap();
            expect_command(&mut observer, &["CLIENT", "LIST", "ID", "4"]).await;
            send_output(&mut observer, "", 80).await;
            expect_command(
                &mut socket,
                &[
                    "EVAL",
                    PREPARE_LUA,
                    "2",
                    MARKER_KEY,
                    APPLY_RECEIPTS_KEY,
                    PENDING,
                    &plans[0].token,
                    &plans[1].token,
                    &plans[2].token,
                ],
            )
            .await;
            socket.write_all(OK).await.unwrap();
            expect_command(&mut socket, &["SELECT", "0"]).await;
            socket.write_all(OK).await.unwrap();
            expect_command(&mut socket, &["CLIENT", "REPLY", "OFF"]).await;
            expect_command(
                &mut socket,
                &["CLIENT", "SETINFO", "LIB-VER", &plans[0].token],
            )
            .await;
            expect_command(&mut observer, &["CLIENT", "LIST", "ID", "4"]).await;
            send_output(&mut observer, &plans[0].token, 90).await;
            let mut first_exec = vec![0; first.end];
            socket.read_exact(&mut first_exec).await.unwrap();
            assert_eq!(first_exec, window.wire[..first.end]);
            let mut actual = vec![0; window.wire.len() - first.end];
            socket.read_exact(&mut actual).await.unwrap();
            assert_eq!(actual, window.wire[first.end..]);
            first_exec.extend_from_slice(&actual);
            let mut input = first_exec.as_slice();
            let mut execs = 0;
            let mut after = None;
            while let Some((argv, used)) = valkeyraft_resp::parse_request(input).unwrap() {
                input = &input[used..];
                if argv[0] == "EXEC" {
                    execs += 1;
                }
                if argv[0] == "EVAL" {
                    let keys = valkeyraft_cmd::parse_i64(&argv[2]).unwrap() as usize;
                    assert_eq!(argv[2 + keys], APPLY_RECEIPTS_KEY);
                }
                if argv[0] == "EVAL" && argv[1] == RUN_STATS_LUA && argv[5] == "after" {
                    // The modeled infrastructure error arrives during the last EXEC.
                    let counters = if interleaved && execs == 3 {
                        &changed
                    } else {
                        &baseline
                    };
                    assert!(after.replace(counters).is_none());
                }
            }
            assert!(input.is_empty());
            let counters = after.expect("encoded after-counter sample");
            expect_command(&mut socket, &["CLIENT", "REPLY", "ON"]).await;
            socket.write_all(OK).await.unwrap();
            expect_command(&mut socket, &["SELECT", "16"]).await;
            socket.write_all(OK).await.unwrap();
            let mut requests = BytesMut::new();
            let mut replies = BytesMut::new();
            for (i, plan) in plans.iter().enumerate() {
                let fields = RECEIPT_FIELDS.map(|name| format!("{}:{name}", plan.token));
                let mut argv = vec!["HMGET", APPLY_RECEIPTS_KEY];
                argv.extend(fields.iter().map(String::as_str));
                encode::command(&mut requests, &argv);
                let steps = if i == 1 && !interleaved {
                    "0".into()
                } else {
                    plan.plan.steps.to_string()
                };
                replies.extend_from_slice(&receipt(
                    [&plan.token, &steps, &baseline, counters],
                    None,
                    None,
                ));
            }
            let mut actual = vec![0; requests.len()];
            socket.read_exact(&mut actual).await.unwrap();
            assert_eq!(actual, requests);
            socket.write_all(&replies).await.unwrap();
            assert_eq!(
                socket.read(&mut [0]).await.unwrap(),
                0,
                "publication followed a refused receipt"
            );
        };
        let ((), result) = tokio::time::timeout(GUARD, async {
            tokio::join!(fake, applier.apply_batch(&items))
        })
        .await
        .unwrap();
        assert!(matches!(
            result,
            Err(Error::UncertainApply { failed_slot: None, last_attempted_slot: 4, applied, reason })
                if reason.contains(expected_reason)
                    && matches!(&applied[..], [ApplyOutcome::Applied { slot: 0, replies, .. }]
                    if replies == &[Bytes::from_static(b":1\r\n")])
        ));
        assert_eq!(applier.marker(), Some((0, 1)));
        assert!(matches!(
            applier.apply_batch(&[]).await,
            Err(Error::Poisoned)
        ));
        if interleaved {
            let replay = Window::plan(
                applier.silent.as_mut().unwrap(),
                &items[1..2],
                Some((0, 1)),
                64,
                usize::MAX,
            )
            .unwrap();
            let one = replay.entries[0].silent();
            let steps = one.plan.steps.to_string();
            assert!(replay.precise && one.plan.check_counters);
            one.plan
                .verify(
                    &one.token,
                    &receipt([&one.token, &steps, &changed, &changed], None, None),
                )
                .unwrap();
        }
    }

    #[tokio::test]
    async fn window_limits_count_independent_execs_and_the_expanded_wire() {
        let (mut quiet, _, _, _, _) = mock_connections().await;
        let mut other_db = command_entry("GETDEL");
        other_db.db = 1;
        let values = [
            Value::Entry(command_entry("GETDEL").into()),
            Value::Noop,
            Value::Entry(other_db.into()),
        ];
        let items = values
            .each_ref()
            .into_iter()
            .enumerate()
            .map(|(i, value)| ApplyItem {
                slot: i as Slot + 1,
                value,
                reply_resp3: None,
                watch_aborted: false,
                mark: None,
            })
            .collect::<Vec<_>>();
        let plan = Window::plan(&mut quiet, &items, None, 2, usize::MAX).unwrap();
        assert_eq!(plan.entries.len(), 2);
        assert_eq!(plan.count, 3);
        assert_eq!(plan.marker, (3, 1));
        assert!(plan.entries[1].silent().plan.switch);
        let budget = plan.wire.len();
        quiet.attempt = 0;
        let first = Window::plan(&mut quiet, &items, None, 1, usize::MAX)
            .unwrap()
            .wire
            .len();
        for (limit, count, consumed) in [
            (budget, 2, 3),
            (budget - 1, 2, 1),
            (first - 1, 2, 1),
            (budget, 1, 1),
        ] {
            quiet.attempt = 0;
            let actual = Window::plan(&mut quiet, &items, None, count, limit).unwrap();
            assert_eq!(actual.count, consumed);
            assert_eq!(
                actual.wire.len(),
                if consumed == 3 { budget } else { first }
            );
        }
    }

    /// the limit in bytes of a window counts the candidates of a SPOP, and so does the length by which the
    /// store cuts its batches
    #[tokio::test]
    async fn candidates_count_against_the_limits_of_a_window_and_a_batch() {
        let (mut quiet, _, _, _, _) = mock_connections().await;
        let pop = ["SPOP", "k"].map(Bytes::from);
        let members: Vec<_> = (b'a'..=b'd')
            .map(|c| Bytes::from(vec![c; 10_000]))
            .collect();
        let plain = valkeyraft_cmd::normalize(&pop, 1, 0, 0)
            .unwrap()
            .cmds
            .remove(0);
        let filled = valkeyraft_cmd::admission_fixtures::spop_with_candidates(&pop, &members);
        let mut lengths = Vec::new();
        for (helper, count) in [(plain, 3), (filled, 1)] {
            let mut entry = command_entry("SPOP");
            entry.cmds = vec![helper];
            let values = [(); 3].map(|()| Value::Entry(entry.clone().into()));
            let items: Vec<_> = (1..)
                .zip(&values)
                .map(|(slot, value)| ApplyItem {
                    slot,
                    value,
                    reply_resp3: None,
                    watch_aborted: false,
                    mark: None,
                })
                .collect();
            let window = Window::plan(&mut quiet, &items, None, 64, 60_000).unwrap();
            assert_eq!(window.count, count);
            lengths.push(encoded_len(&values[0]));
        }
        assert!(lengths[1] - lengths[0] >= 40_000, "{lengths:?}");
    }

    #[tokio::test]
    async fn an_unknown_helper_names_its_planned_slot_without_dispatching() {
        let (mut quiet, _, _, _, _) = mock_connections().await;
        let mut unknown = command_entry("EVAL");
        unknown.cmds = vec![["EVAL", "return 0", "0"].map(Bytes::from).to_vec()];
        let values = [
            Value::Entry(command_entry("GETDEL").into()),
            Value::Entry(unknown.into()),
        ];
        let items = values
            .each_ref()
            .into_iter()
            .zip([86, 87])
            .map(|(value, slot)| ApplyItem {
                slot,
                value,
                reply_resp3: None,
                watch_aborted: false,
                mark: None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            Window::plan(&mut quiet, &items, None, 64, usize::MAX)
                .unwrap()
                .count,
            1
        );
        assert!(matches!(
            Window::plan(&mut quiet, &items[1..], Some((86, 1)), 64, usize::MAX),
            Err(Error::UnsupportedApply {
                slot: 87,
                command,
                reason: "unverified command or helper",
                applied
            }) if command == "EVAL" && applied.is_empty()
        ));
    }

    #[test]
    fn unsupported_command_diagnostics_omit_invalid_or_overlong_names() {
        for raw in [
            b"invalid\r\nvalue".as_slice(),
            b"abcd_efgh_ijkl_mnop_qrst_uvwx_yz01234",
            b"\xff",
        ] {
            assert_eq!(PlanRejection::new(raw, "fixture").command, "<invalid>");
        }
        assert_eq!(
            PlanRejection::new(b"eval_sha", "fixture").command,
            "EVAL_SHA"
        );
    }

    #[tokio::test]
    async fn mixed_dispatch_requires_a_fresh_off_witness_after_original_reply_bytes() {
        let good = b"+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n$1\r\nx\r\n";
        let refused = b"+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n-OOM fixture\r\n";
        for (raw, extra) in [
            (&good[..], 0),
            (&good[..], 1),
            (&good[..good.len() - 9], 0),
            (&refused[..], 0),
        ] {
            let accepted = raw == good && extra == 0;
            let (mut quiet, mut data, mut socket, mut control, _) = mock_connections().await;
            let values =
                ["LPOP", "LPOP", "LPOP"].map(|name| Value::Entry(command_entry(name).into()));
            let items = values
                .each_ref()
                .into_iter()
                .enumerate()
                .map(|(i, value)| ApplyItem {
                    slot: i as Slot + 1,
                    value,
                    reply_resp3: (i == 1).then_some(false),
                    watch_aborted: false,
                    mark: None,
                })
                .collect::<Vec<_>>();
            let mut window = Window::plan(&mut quiet, &items, None, 3, usize::MAX).unwrap();
            let Execution::Captured {
                off_witness: Some(token),
                ..
            } = &window.entries[1].execution
            else {
                panic!("expected a captured EXEC with a reply-mode transition");
            };
            let token = token.clone();
            let second = window.entries[1].end;
            let wire = window.wire.clone();
            quiet.attempt = 0;
            assert_eq!(
                Window::plan(&mut quiet, &items, None, 3, wire.len() - 1)
                    .unwrap()
                    .count,
                2,
            );
            let mock = async {
                let mut actual = vec![0; second];
                socket.read_exact(&mut actual).await.unwrap();
                assert_eq!(actual, &wire[..second]);
                socket.write_all(raw).await.unwrap();
                expect_command(&mut control, &["CLIENT", "LIST", "ID", "4"]).await;
                let sent = 100 + raw.len() as u64;
                send_output(&mut control, "prior", sent).await;
                expect_command(&mut control, &["CLIENT", "LIST", "ID", "4"]).await;
                assert_eq!(
                    socket.try_read(&mut [0]).unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
                send_output(&mut control, &token, sent + extra).await;
                if accepted {
                    actual.resize(wire.len() - second, 0);
                    socket.read_exact(&mut actual).await.unwrap();
                    assert_eq!(actual, &wire[second..]);
                }
            };
            let ((), result) = tokio::time::timeout(GUARD, async {
                tokio::join!(mock, window.dispatch(&mut data, &mut quiet, 100))
            })
            .await
            .unwrap();
            assert!(window.wire.is_empty());
            if !accepted {
                assert!(matches!(
                    result,
                    Err(Error::UncertainApply {
                        failed_slot: None,
                        last_attempted_slot: 2,
                        ..
                    })
                ));
                assert_eq!(
                    socket.try_read(&mut [0]).unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
            } else {
                let outcomes = result.unwrap();
                assert!(
                    matches!(&outcomes[..], [ApplyOutcome::Applied { slot: 2, replies, .. }]
                    if replies == &[Bytes::from_static(b"$1\r\nx\r\n")])
                );
            }
        }
    }

    #[tokio::test]
    async fn retained_getex_and_conditional_set_wait_for_each_off_witness() {
        let getex = "GETEX k PERSIST";
        let set_get = "SET k new NX GET";
        for quiet in [[getex; 3], [set_get; 3], [getex, set_get, getex]] {
            retained_transitions(quiet).await;
        }
    }

    async fn retained_transitions([first, second, third]: [&'static str; 3]) {
        let (mut quiet, mut data, mut socket, mut control, _) = mock_connections().await;
        let values = [first, "GET k", second, "GET k", third].map(|line| {
            let mut entry = command_entry("GET");
            entry.cmds[0] = line.split_ascii_whitespace().map(Bytes::from).collect();
            Value::Entry(entry.into())
        });
        let items: Vec<_> = values
            .iter()
            .enumerate()
            .map(|(i, value)| ApplyItem {
                slot: i as Slot + 1,
                value,
                reply_resp3: (i % 2 == 1).then_some(false),
                watch_aborted: false,
                mark: None,
            })
            .collect();
        assert!(items.iter().step_by(2).all(needs_silence));
        let mut window = Window::plan(&mut quiet, &items, None, 64, usize::MAX).unwrap();
        let wire = window.wire.clone();
        let stages = [1, 3].map(|i| {
            let entry = &window.entries[i];
            let Execution::Captured {
                off_witness: Some(token),
                ..
            } = &entry.execution
            else {
                panic!("expected a separate OFF witness for slot {}", entry.slot);
            };
            (entry.end, token.clone())
        });
        let mock = async {
            let raw = b"+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n$1\r\nx\r\n";
            let mut offset = 0;
            let mut sent = 100;
            let mut prior = "prior".to_owned();
            for (end, token) in stages {
                let mut actual = vec![0; end - offset];
                socket.read_exact(&mut actual).await.unwrap();
                assert_eq!(actual, wire[offset..end]);
                offset = end;
                socket.write_all(raw).await.unwrap();
                sent += raw.len() as u64;
                expect_command(&mut control, &["CLIENT", "LIST", "ID", "4"]).await;
                send_output(&mut control, &prior, sent).await;
                expect_command(&mut control, &["CLIENT", "LIST", "ID", "4"]).await;
                assert_eq!(
                    socket.try_read(&mut [0]).unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
                send_output(&mut control, &token, sent).await;
                prior = token;
            }
            let mut tail = vec![0; wire.len() - offset];
            socket.read_exact(&mut tail).await.unwrap();
            assert_eq!(tail, wire[offset..]);
        };
        let ((), result) = tokio::time::timeout(GUARD, async {
            tokio::join!(mock, window.dispatch(&mut data, &mut quiet, 100))
        })
        .await
        .unwrap();
        assert_eq!(data.writes, 3);
        assert!(matches!(result.unwrap().as_slice(), [
            ApplyOutcome::Applied { slot: 2, replies: first, .. },
            ApplyOutcome::Applied { slot: 4, replies: second, .. },
        ] if first == &[Bytes::from_static(b"$1\r\nx\r\n")] && first == second));
    }

    #[tokio::test]
    async fn list_moves_pipeline_at_most_sixteen_before_the_next_proved_off() {
        let good = b"+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n$1\r\nx\r\n";
        for extra_reply in [false, true] {
            let (mut quiet, mut data, mut socket, mut control, _) = mock_connections().await;
            let values = (0..35)
                .map(|i| {
                    let mut entry = command_entry("GET");
                    match i % 4 {
                        0 => {
                            entry.cmds = vec![
                                ["LMOVE", "k", "q", "LEFT", "RIGHT"]
                                    .map(Bytes::from)
                                    .to_vec(),
                            ]
                        }
                        2 => entry.cmds = vec![["RPOPLPUSH", "q", "k"].map(Bytes::from).to_vec()],
                        _ => {}
                    }
                    Value::Entry(entry.into())
                })
                .collect::<Vec<_>>();
            let items = values
                .iter()
                .enumerate()
                .map(|(i, value)| ApplyItem {
                    slot: i as Slot + 1,
                    value,
                    reply_resp3: (i % 2 == 1).then_some(false),
                    watch_aborted: false,
                    mark: None,
                })
                .collect::<Vec<_>>();
            let mut window = Window::plan(&mut quiet, &items, None, 64, usize::MAX).unwrap();
            let wire = window.wire.clone();
            let segments = [(31, 16), (33, 1), (34, 0)].map(|(last, replies)| {
                let entry = &window.entries[last];
                let witness = match &entry.execution {
                    Execution::Captured {
                        off_witness: Some(token),
                        ..
                    } => Some(token.clone()),
                    _ => None,
                };
                (entry.end, replies, witness)
            });
            let mock = async {
                let mut offset = 0;
                let mut sent = 100;
                for (end, replies, witness) in segments {
                    let mut actual = vec![0; end - offset];
                    socket.read_exact(&mut actual).await.unwrap();
                    assert_eq!(actual, wire[offset..end]);
                    offset = end;
                    let mut in_multi = false;
                    let mut execs = 0;
                    let mut position = 0;
                    while position < actual.len() {
                        let (argv, size) = valkeyraft_resp::parse_request(&actual[position..])
                            .unwrap()
                            .unwrap();
                        position += size;
                        match argv[0].as_ref() {
                            b"MULTI" => assert!(!std::mem::replace(&mut in_multi, true)),
                            b"EXEC" => {
                                assert!(std::mem::replace(&mut in_multi, false));
                                execs += 1;
                            }
                            b"CLIENT" => assert!(!in_multi),
                            _ => {}
                        }
                    }
                    assert!(!in_multi);
                    assert_eq!(execs, (2 * replies).max(1));
                    if replies == 0 {
                        break;
                    }
                    for _ in 0..replies {
                        socket.write_all(good).await.unwrap();
                        sent += good.len() as u64;
                    }
                    if extra_reply {
                        socket.write_all(OK).await.unwrap();
                        sent += OK.len() as u64;
                    }
                    let token =
                        witness.expect("the last captured EXEC requires its own OFF witness");
                    for witness in ["prior", &token] {
                        expect_command(&mut control, &["CLIENT", "LIST", "ID", "4"]).await;
                        assert_eq!(
                            socket.try_read(&mut [0]).unwrap_err().kind(),
                            std::io::ErrorKind::WouldBlock
                        );
                        send_output(&mut control, witness, sent).await;
                    }
                    if extra_reply {
                        break;
                    }
                }
            };
            let ((), result) = tokio::time::timeout(GUARD, async {
                tokio::join!(mock, window.dispatch(&mut data, &mut quiet, 100))
            })
            .await
            .unwrap();
            if extra_reply {
                assert!(matches!(result, Err(Error::UncertainApply {
                    failed_slot: None,
                    last_attempted_slot: 32,
                    applied,
                    ..
                }) if applied.is_empty()));
                assert_eq!(
                    socket.try_read(&mut [0]).unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
            } else {
                let outcomes = result.unwrap();
                assert_eq!(outcomes.len(), 17);
                for (i, outcome) in outcomes.iter().enumerate() {
                    assert!(
                        matches!(outcome, ApplyOutcome::Applied { slot, replies, .. }
                        if *slot == (2 * i + 2) as Slot && replies == &[Bytes::from_static(b"$1\r\nx\r\n")])
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn a_reply_that_is_still_counted_as_pending_or_unsent_is_waited_for() {
        let token = "4-5-1";
        for (last, sent) in [(100, Some(100)), (105, None)] {
            let (mut conn, _data, _data_socket, mut control, _) = mock_connections().await;
            let mock = async {
                for (obl, lib, sent) in
                    [(10, "", 90), (0, "", 90), (5, token, 90), (0, token, last)]
                {
                    expect_command(&mut control, &["CLIENT", "LIST", "ID", "4"]).await;
                    let info = format!(
                        "id=4 obl={obl} oll=0 lib-ver={lib} tot-net-in=7 tot-net-out={sent}\n"
                    );
                    let mut frame = BytesMut::new();
                    encode::bulk(&mut frame, info.as_bytes());
                    control.write_all(&frame).await.unwrap();
                }
            };
            let ((), result) = tokio::time::timeout(GUARD, async {
                tokio::join!(mock, conn.await_off(token, Some(100)))
            })
            .await
            .unwrap();
            assert_eq!(result.ok(), sent);
        }
    }

    #[test]
    fn entries_without_commands_and_acl_writes_stay_in_a_consuming_run() {
        let pop = Value::Entry(command_entry("LPOP").into());
        let bare = |kind| {
            let mut entry = command_entry("GET");
            entry.kind = kind;
            entry.cmds.clear();
            Value::Entry(entry.into())
        };
        let mut acl = command_entry("GET");
        acl.cmds =
            valkeyraft_cmd::normalize(&["ACL", "DELUSER", "someone"].map(Bytes::from), 1, 0, 0)
                .unwrap()
                .cmds;
        for value in [
            bare(EntryKind::Barrier),
            bare(EntryKind::Reap),
            Value::Entry(acl.into()),
        ] {
            for reply_resp3 in [None, Some(false)] {
                let items = [(1, &pop), (2, &value), (3, &pop)].map(|(slot, value)| ApplyItem {
                    slot,
                    value,
                    reply_resp3,
                    watch_aborted: false,
                    mark: None,
                });
                assert_eq!(consuming_run(&items, None), reply_resp3.is_none());
            }
        }
    }

    #[tokio::test]
    async fn reply_off_and_on_fail_closed() {
        let token = "4-5-1";
        let mut wire = BytesMut::new();
        encode::command(&mut wire, &["MULTI"]);
        encode::command(&mut wire, &["EXEC"]);
        for (write_leaked, on_reply) in [
            (true, None),
            (false, Some(b":0\r\n".as_slice())),
            (false, None),
        ] {
            let (mut conn, mut data, mut data_socket, mut control_socket, _) =
                mock_connections().await;
            let mock = async {
                let confirmed = if write_leaked { 105 } else { 100 };
                for (lib, sent) in [("", 100), (token, confirmed)] {
                    expect_command(&mut control_socket, &["CLIENT", "LIST", "ID", "4"]).await;
                    if !lib.is_empty() {
                        expect_command(&mut data_socket, &["CLIENT", "REPLY", "OFF"]).await;
                        expect_command(&mut data_socket, &["CLIENT", "SETINFO", "LIB-VER", token])
                            .await;
                    }
                    send_output(&mut control_socket, lib, sent).await;
                }
                if !write_leaked {
                    expect_command(&mut data_socket, &["MULTI"]).await;
                    expect_command(&mut data_socket, &["EXEC"]).await;
                    expect_command(&mut data_socket, &["CLIENT", "REPLY", "ON"]).await;
                    if let Some(frame) = on_reply {
                        data_socket.write_all(frame).await.unwrap();
                    } else {
                        data_socket.shutdown().await.unwrap();
                    }
                }
            };
            let (_, result) = tokio::time::timeout(GUARD, async {
                tokio::join!(mock, conn.execute(&mut data, token, &wire))
            })
            .await
            .unwrap();
            if write_leaked {
                assert!(
                    matches!(result, Err(Error::Backend(text)) if text.contains("still sends replies"))
                );
                assert_eq!(
                    data_socket.try_read(&mut [0]).unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
            } else if on_reply.is_some() {
                assert!(matches!(result, Err(Error::Backend(text)) if text == ":0"));
            } else {
                assert!(matches!(result, Err(Error::Closed)));
            }
        }
    }
}
