//! the applier: sole writer, one connection, one transaction per entry (docs/decisions.md sections 3 and 9).

use std::{collections::HashMap, time::Duration};

use bytes::{Bytes, BytesMut};
use valkeyraft_cmd::{UnusedReply, unused_reply};
pub(crate) use valkeyraft_proto::INFRA_ERRORS;
use valkeyraft_proto::script::REJECTED as REJECTED_SCRIPTS;
use valkeyraft_proto::{Entry, EntryKind, MARKER_KEY, STATE_DB, Slot, VERIFIED_KEY, Value};
use valkeyraft_resp::{encode, parse_bulk, parse_int, split_array};

use crate::{
    Error, Result,
    conn::{Conn, check, demands_password, describe, error_code, info_field, is_error},
    exposure,
    profile::{self, VALKEY_VERSION},
    script::{self, Registry, Rejection},
};

mod own;
mod reaps;
mod silent;
pub use own::{Clear, Contents, Look, backend_contents, look, published_marker};
pub(crate) use own::{clear, contents, leave_primary, marker_keys, verified_marker};

use reaps::{Ready, Reap, ReapPlan, Reaps};
pub use reaps::{ReapCounts, ReapMode, ReapStats};

/// deletes each declared key whose deadline is <= ARGV[1]; a deadline of 0 counts (PEXPIRETIME
/// is -1 without a deadline, -2 without the key); inline so SCRIPT FLUSH cannot remove it
const REAP_LUA: &str = "for i=1,#KEYS do local t=redis.call('PEXPIRETIME',KEYS[i]) \
    if t>=0 and t<=tonumber(ARGV[1]) then redis.call('DEL',KEYS[i]) end end return 0";
/// the same guard for a background reap (decisions B8): answers the deadlines of the keys it
/// deleted, for the origin's metrics; the state it leaves is the same as REAP_LUA's
const REPORT_LUA: &str = "local d={} for i=1,#KEYS do local t=redis.call('PEXPIRETIME',KEYS[i]) \
    if t>=0 and t<=tonumber(ARGV[1]) then redis.call('DEL',KEYS[i]) d[#d+1]=t end end return d";
/// the look of rule R3: reads only, and answers the indexes of the keys that a reap at ARGV[1] would
/// delete
const LOOK_LUA: &str = "local d={} for i=1,#KEYS do local t=redis.call('PEXPIRETIME',KEYS[i]) \
    if t>=0 and t<=tonumber(ARGV[1]) then d[#d+1]=i end end return d";
// encoded_len counts each reap as a REPORT_LUA one
const _: () = assert!(REPORT_LUA.len() >= REAP_LUA.len());

const APPLIER_NAME: &str = "valkeyraft-applier";
const PENDING: &str = "pending";
const NIL: &[u8] = b"$-1\r\n";
const OK: &[u8] = b"+OK\r\n";
const QUEUED: &[u8] = b"+QUEUED\r\n";
const REAPED: &[u8] = b":0\r\n";
const BEGIN_BUDGET: &str = "redis.call('SELECT','16')
    if redis.call('EXISTS',KEYS[1]) ~= 0 then return redis.error_reply('ERR script budget already open') end
    redis.call('HSET',KEYS[1],'entry',ARGV[1],'work',ARGV[2],'memory',ARGV[3],'stopped','0')
    return redis.status_reply('OK')";
const END_BUDGET: &str = "redis.call('SELECT','16')
    if redis.call('HGET',KEYS[1],'entry') ~= ARGV[1] then return redis.error_reply('ERR missing script budget') end
    redis.call('DEL',KEYS[1]); return redis.status_reply('OK')";

/// what the entries of one batch take together in the pipeline (`encoded_len`), unless one entry
/// takes more: encoding a batch holds the runtime, and its buffer is memory beside the log (A9)
pub const MAX_BATCH_BYTES: usize = 8 * 1024 * 1024;

/// a message that the node which originated an entry sends in front of it, in the entry's own
/// transaction: on a connection that subscribes to the shard channel, what earlier entries published
/// comes before it and what this entry publishes comes after it (decisions B4)
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mark {
    pub channel: Bytes,
    pub message: Bytes,
}

#[derive(Clone, Copy, Debug)]
pub struct ApplyItem<'a> {
    pub slot: Slot,
    pub value: &'a Value,
    /// original reply protocol (true for RESP3), absent with no receiver or on replay
    pub reply_resp3: Option<bool>,
    /// certification failed, so advance the marker without running commands or reaping keys
    pub watch_aborted: bool,
    /// sent in front of the entry, a certified abort included
    pub mark: Option<&'a Mark>,
}

#[derive(Debug)]
pub enum ApplyOutcome {
    /// slot <= marker, or a Noop
    Skipped { slot: Slot },
    /// one raw reply frame per executed command (empty for Barrier and certified abort); for Reap
    /// one array frame with the deadlines of the keys it deleted
    Applied {
        slot: Slot,
        /// first slot of the applier's window that carried the entry: one batch can take several
        window: Slot,
        replies: Vec<Bytes>,
        /// connections that the item's mark reached; 0 without one
        marked: i64,
        /// result of the actual ACL mutation, even when its original reply has no receiver
        acl: Option<AclMutationOutcome>,
        /// native wrapper SHA by original command position for remote MONITOR
        script_hashes: Vec<(usize, Bytes)>,
    },
    ScriptRejected {
        slot: Slot,
        reason: Rejection,
        marked: i64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AclMutationOutcome {
    Ok,
    Deleted(u64),
    Refused,
}

pub struct Applier {
    conn: Conn,
    marker: Option<(Slot, u64)>,
    wbuf: BytesMut,
    poisoned: bool,
    registry: Option<Registry>,
    loaded_wrappers: script::LoadedWrappers,
    address: String,
    silent: Option<silent::Connection>,
    reaps: Reaps,
}

/// what an EXEC array element must be
enum Step {
    /// a wrapper step with exactly this reply
    Exact(&'static [u8]),
    /// one of the entry's own commands
    Command,
    Registry {
        expected: Bytes,
        reply: bool,
    },
    Script {
        hash: Bytes,
    },
    /// the ACL mutation's own command, before the log append
    AclSet,
    AclDelete,
    /// REPORT_LUA: an array of deadlines
    Reaped,
    /// REPORT_LUA in the place of a reap that the rules leave out, with the name of that reap. it is no
    /// reply of the entry
    Audited(&'static str),
    /// the mark: its receiver count
    Mark,
}

/// reply layout of one encoded transaction
struct Plan {
    slot: Slot,
    t_eff: u64,
    hello: bool,
    capture: bool,
    /// one per EXEC array element
    steps: Vec<Step>,
    reaps: ReapCounts,
}

impl Plan {
    /// reply frames on the wire: [HELLO 3] MULTI, one ack per step, EXEC [HELLO 2]
    fn frames(&self) -> usize {
        2 * usize::from(self.hello) + 2 + self.steps.len()
    }
}

/// what one transaction's replies say about the backend
#[derive(Debug)]
enum Tx {
    Committed {
        replies: Vec<Bytes>,
        marked: i64,
        acl: Option<AclMutationOutcome>,
    },
    /// refused at queue time (EXECABORT): nothing of it was written
    Aborted(String),
    /// committed partially or the connection is in an unknown state
    Uncertain(String),
}

impl Applier {
    /// connects, verifies the backend config, flags the connection as import source and reads the marker.
    /// a pending or invalid marker is `Error::NeedsRebuild`.
    /// older numeric markers without matching verification need one rebuild from the ordered log.
    /// a marker is no proof that the process still holds the data: compare `run_id` (A9).
    pub async fn connect(addr: &str, allow_insecure: bool) -> Result<Applier> {
        match Applier::inspect(addr, allow_insecure).await? {
            (applier, None) => Ok(applier),
            (_, Some(reason)) => Err(Error::NeedsRebuild(reason)),
        }
    }

    /// `connect` that keeps the connection of a backend that needs a rebuild and returns the
    /// reason: call `rebuild_backend` on it before anything else is applied
    pub async fn inspect(addr: &str, allow_insecure: bool) -> Result<(Applier, Option<String>)> {
        Applier::inspect_checked(Checked::connect(addr, allow_insecure).await?).await
    }

    /// `inspect` on the connection of the check
    pub async fn inspect_checked(checked: Checked) -> Result<(Applier, Option<String>)> {
        let Checked { mut conn, addr } = checked;
        fence(&mut conn).await?;
        let (marker, unverified) = match verified_marker(&mut conn).await {
            Ok(marker) => (marker, None),
            Err(Error::NeedsRebuild(reason)) => (None, Some(reason)),
            Err(error) => return Err(error),
        };
        tracing::debug!(addr, ?marker, "applier connected");
        let applier = Applier {
            conn,
            marker,
            wbuf: BytesMut::new(),
            poisoned: false,
            registry: None,
            loaded_wrappers: HashMap::new(),
            address: addr,
            silent: None,
            reaps: Reaps::default(),
        };
        Ok((applier, unverified))
    }

    /// the run id of the verified backend process: another connection to the same address reaches this
    /// process only if it reports the same one
    pub async fn run_id(&mut self) -> Result<String> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.conn.run_id().await
    }

    /// on a scripted backend, which no open has checked
    #[cfg(test)]
    pub(crate) async fn unchecked(address: String) -> Applier {
        Applier {
            conn: Conn::connect(&address).await.unwrap(),
            marker: None,
            wbuf: BytesMut::new(),
            poisoned: false,
            registry: None,
            loaded_wrappers: HashMap::new(),
            address,
            silent: None,
            reaps: Reaps::default(),
        }
    }

    pub(crate) fn address(&self) -> &str {
        &self.address
    }

    /// INFO of these sections, None when it did not answer in time, which leaves the applier usable.
    /// poisons like `apply`
    pub(crate) async fn info(
        &mut self,
        sections: &[&str],
        deadline: Duration,
    ) -> Result<Option<Bytes>> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.poisoned = true;
        let command = [&["INFO"], sections].concat();
        let out = self.conn.call_within(&command, deadline).await;
        self.poisoned = out.is_err();
        out
    }

    /// the connection, for a change of the whole dataset. what this applier knew of the old one is gone,
    /// and it stays poisoned until `settle`, so a change that is given up half way is judged by an open
    pub(crate) fn lend(&mut self) -> Result<&mut Conn> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.poisoned = true;
        self.marker = None;
        self.registry = None;
        self.loaded_wrappers.clear();
        Ok(&mut self.conn)
    }

    /// the end of `lend`: the backend holds this marker
    pub(crate) fn settle(&mut self, marker: Option<(Slot, u64)>) {
        self.marker = marker;
        self.poisoned = false;
    }

    /// (slot, t_eff) of the last applied entry
    pub fn marker(&self) -> Option<(Slot, u64)> {
        self.marker
    }

    /// closes other connections of the backend by their ids: when this returns, the backend counts
    /// their subscriptions no more. one that is closed already is no error. poisons like `apply`
    pub async fn disconnect(&mut self, ids: &[i64]) -> Result<()> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.poisoned = true;
        let mut buf = BytesMut::new();
        for id in ids {
            encode::command(&mut buf, &["CLIENT", "KILL", "ID", &id.to_string()]);
        }
        self.conn.write(&buf).await?;
        for _ in ids {
            check(&self.conn.read_frame().await?)?;
        }
        self.poisoned = false;
        Ok(())
    }

    /// rebuilds the client ACL users from `initial` (backend argv) and the ACL log of db 16
    /// (decisions B6). returns the length of the list. call it when the applier opens, before applying
    pub async fn restore_acl(&mut self, initial: &[Vec<Bytes>]) -> Result<u64> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        crate::acl::restore(&mut self.conn, initial).await
    }

    /// applies the items in order and finalizes the marker after validating the entire pipeline.
    /// errors and cancellation poison the applier. reconnect for `Retryable`, or rebuild and
    /// replay from slot 0 for `NeedsRebuild`.
    pub async fn apply_batch(&mut self, items: &[ApplyItem<'_>]) -> Result<Vec<ApplyOutcome>> {
        self.apply_batch_within(items, MAX_BATCH_BYTES).await
    }

    /// `apply_batch` with its own limit in bytes for one window of suppressed replies, for tests
    #[doc(hidden)]
    pub async fn apply_batch_within(
        &mut self,
        items: &[ApplyItem<'_>],
        window_bytes: usize,
    ) -> Result<Vec<ApplyOutcome>> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.poisoned = true;
        let out = self.apply(items, window_bytes).await;
        self.poisoned = out.is_err();
        out
    }

    /// resolve logical script state before claiming the origin's publication boundary
    pub async fn apply_script(
        &mut self,
        item: ApplyItem<'_>,
        claim: impl FnOnce() -> bool,
        before_apply: impl AsyncFnOnce(),
    ) -> Result<Vec<ApplyOutcome>> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        self.poisoned = true;
        let out = self.apply_script_inner(item, claim, before_apply).await;
        self.poisoned = out.is_err();
        out
    }

    async fn apply_script_inner(
        &mut self,
        mut item: ApplyItem<'_>,
        claim: impl FnOnce() -> bool,
        before_apply: impl AsyncFnOnce(),
    ) -> Result<Vec<ApplyOutcome>> {
        let Value::Entry(entry) = item.value else {
            return Err(Error::Backend("script apply without entry".into()));
        };
        if self.marker.is_some_and(|(past, _)| item.slot <= past) {
            return Ok(vec![ApplyOutcome::Skipped { slot: item.slot }]);
        }
        if item.watch_aborted {
            item.mark = item.mark.filter(|_| claim());
            return self.apply_native(&[item], None, None).await;
        }
        if let Some(name) = script::unverified_native_script(entry) {
            return Err(
                silent::PlanRejection::new(name, "unverified command or helper").at(item.slot),
            );
        }
        if self.registry.is_none() {
            self.registry = Some(Registry::read(&mut self.conn).await?);
        }
        let state = self.registry.as_ref().expect("initialized script registry");
        let mut plan = match script::Plan::prepare(entry, state).map_err(|_| {
            silent::PlanRejection::new(
                valkeyraft_proto::script::OP,
                "invalid guarded script record",
            )
            .at(item.slot)
        })? {
            Ok(plan) => plan,
            Err(reason) => {
                item.mark = item
                    .mark
                    .filter(|_| reason != Rejection::RetryEval && claim());
                return self.apply_native(&[item], None, Some(reason)).await;
            }
        };
        plan.load(&mut self.conn, &mut self.loaded_wrappers).await?;
        before_apply().await;
        item.mark = item.mark.filter(|_| claim());
        let scripted = [item];
        let through = if item.reply_resp3.is_some() {
            plan.steps.len()
        } else {
            script::required_calls(&plan.steps)
        };
        let result = if item.reply_resp3.is_some() {
            self.apply_native(&scripted, Some(&plan.steps), None).await
        } else {
            self.apply_silent(&scripted, MAX_BATCH_BYTES, Some(&plan.steps))
                .await
                .map(|(_, outcomes)| outcomes)
        };
        let mut applied = result.map_err(|error| {
            match error {
                Error::NeedsRebuild(reason) => {
                    let scripts = plan.steps.iter().filter_map(|step| match step {
                        script::Step::Call { native, .. } => std::str::from_utf8(native).ok(),
                        _ => None,
                    }).take(4).collect::<Vec<_>>().join(", ");
                    Error::NeedsRebuild(format!(
                        "slot {}, entry {:?}, script wrappers [{}]: {reason}; check backend memory and the execution profile before replay",
                        item.slot, entry.id, scripts,
                    ))
                }
                other => other,
            }
        })?;
        if let [ApplyOutcome::Applied { script_hashes, .. }] = applied.as_mut_slice() {
            *script_hashes = plan
                .steps
                .iter()
                .take(through)
                .enumerate()
                .filter_map(|(position, step)| match step {
                    script::Step::Call { native, .. } => Some((position, native.clone())),
                    _ => None,
                })
                .collect();
        }
        plan.commit(self.registry.as_mut().expect("initialized script registry"));
        Ok(applied)
    }

    /// whether a verified historical slot stopped before any client effects
    pub async fn script_rejected(&mut self, slot: Slot) -> Result<bool> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        let result = self
            .conn
            .call(&["SISMEMBER", REJECTED_SCRIPTS, &slot.to_string()])
            .await?;
        match result.as_ref() {
            b":0\r\n" => Ok(false),
            b":1\r\n" => Ok(true),
            _ => Err(Error::NeedsRebuild(
                "invalid script rejection journal".into(),
            )),
        }
    }

    pub async fn cache_script_read(&mut self, id: Bytes, text: Bytes) -> Result<Option<Bytes>> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        let text = if text.is_empty() {
            let Some(code) = script::lookup_code(&mut self.conn, &id).await? else {
                return Ok(None);
            };
            let guard = script::hget(
                &mut self.conn,
                valkeyraft_proto::script::GUARDS,
                &code.guard,
            )
            .await?
            .ok_or_else(|| Error::NeedsRebuild("missing script guard".into()))?;
            code.wrapper(&guard)
                .ok_or_else(|| Error::NeedsRebuild("invalid script guard".into()))?
        } else {
            text
        };
        script::Plan::load_read(&mut self.conn, &mut self.loaded_wrappers, id, text)
            .await
            .map(Some)
    }

    async fn apply(
        &mut self,
        items: &[ApplyItem<'_>],
        window_bytes: usize,
    ) -> Result<Vec<ApplyOutcome>> {
        let mut applied = Vec::new();
        let mut remaining = items;
        while !remaining.is_empty() {
            let special = remaining.iter().position(|item| {
                !item.watch_aborted
                    && self.marker.is_none_or(|(slot, _)| item.slot > slot)
                    && matches!(item.value, Value::Entry(entry)
                        if script::unverified_native_script(entry).is_some()
                            || valkeyraft_proto::script::in_value(item.value))
            });
            let (count, outcome) = if special == Some(0) {
                let item = remaining[0];
                let outcome = self.apply_script_inner(item, || true, async || {}).await;
                (1, outcome.map(|outcomes| (1, outcomes)))
            } else {
                let ordinary = &remaining[..special.unwrap_or(remaining.len())];
                let (count, suppress) = self.apply_run(ordinary);
                if !suppress && count == remaining.len() && applied.is_empty() {
                    return self.apply_native(remaining, None, None).await;
                }
                let head = &ordinary[..count];
                let outcome = if suppress {
                    self.apply_silent(head, window_bytes, None).await
                } else {
                    self.apply_native(head, None, None)
                        .await
                        .map(|outcomes| (count, outcomes))
                };
                (count, outcome)
            };
            match outcome {
                Ok((consumed, outcomes)) => {
                    applied.extend(outcomes);
                    remaining = &remaining[consumed..];
                }
                Err(Error::Retryable {
                    reason,
                    applied: tail,
                    failed_slot,
                    last_attempted_slot,
                }) => {
                    applied.extend(tail);
                    return Err(Error::Retryable {
                        reason,
                        applied,
                        failed_slot,
                        last_attempted_slot,
                    });
                }
                Err(Error::UncertainApply {
                    failed_slot,
                    reason,
                    last_attempted_slot,
                    ..
                }) => {
                    return Err(Error::UncertainApply {
                        failed_slot,
                        reason,
                        applied,
                        last_attempted_slot,
                    });
                }
                Err(Error::UnsupportedApply {
                    slot,
                    command,
                    reason,
                    ..
                }) => {
                    return Err(Error::UnsupportedApply {
                        slot,
                        command,
                        reason,
                        applied,
                    });
                }
                Err(Error::NeedsRebuildAt { slot, reason }) => {
                    return Err(Error::UncertainApply {
                        failed_slot: Some(slot),
                        last_attempted_slot: remaining[count - 1].slot,
                        reason,
                        applied,
                    });
                }
                Err(Error::NeedsRebuild(reason)) => {
                    return Err(Error::UncertainApply {
                        failed_slot: (count == 1).then_some(remaining[0].slot),
                        last_attempted_slot: remaining[count - 1].slot,
                        reason,
                        applied,
                    });
                }
                Err(error) => return Err(error),
            }
        }
        Ok(applied)
    }

    fn apply_run(&self, items: &[ApplyItem<'_>]) -> (usize, bool) {
        let marker = self.marker.map(|(slot, _)| slot);
        // one incompatible neighbour can keep the whole range in the silent pipeline
        if silent::consuming_run(items, marker) {
            return (items.len(), false);
        }
        match items.iter().position(|item| {
            marker.is_none_or(|slot| item.slot > slot) && silent::needs_silence(item)
        }) {
            Some(0) => (items.len(), true),
            Some(i) => (i, false),
            None => (items.len(), false),
        }
    }

    async fn apply_native(
        &mut self,
        items: &[ApplyItem<'_>],
        scripting: Option<&[script::Step]>,
        rejection: Option<Rejection>,
    ) -> Result<Vec<ApplyOutcome>> {
        let mut last = self.marker;
        let window: Vec<_> = items
            .iter()
            .map(|it| match it.value {
                Value::Entry(entry) if last.is_none_or(|(s, _)| it.slot > s) => {
                    let t_eff = last.map_or(entry.ts_ms, |(_, t)| t.max(entry.ts_ms));
                    last = Some((it.slot, t_eff));
                    Some(Ready {
                        slot: it.slot,
                        entry,
                        t_eff,
                        runs: !it.watch_aborted
                            && rejection.is_none()
                            && matches!(entry.kind, EntryKind::Cmd | EntryKind::Txn),
                    })
                }
                _ => None,
            })
            .collect();
        // judged before the first write: a window that finds out later that nothing runs would leave the
        // marker pending and the connection in db 0 (decisions P3, A9a)
        if window.iter().all(Option::is_none) {
            return Ok(items
                .iter()
                .map(|it| ApplyOutcome::Skipped { slot: it.slot })
                .collect());
        }

        let undispatched = |error: Error| Error::Retryable {
            reason: error.to_string(),
            applied: Vec::new(),
            failed_slot: None,
            last_attempted_slot: None,
        };
        let planned = reaps::plan(self.reaps.mode, self.reaps.effect, &window);
        // exchange 1. even if an entry's SELECT fails at runtime, its commands cannot land in the
        // state db
        self.wbuf.clear();
        encode::command(&mut self.wbuf, &["SET", MARKER_KEY, PENDING]);
        for (db, keys) in &planned.look {
            encode::command(&mut self.wbuf, &["SELECT", &db.to_string()]);
            put_reap(&mut self.wbuf, LOOK_LUA, keys, &planned.end.to_string());
        }
        encode::command(&mut self.wbuf, &["SELECT", "0"]);
        self.conn.write(&self.wbuf).await.map_err(undispatched)?;
        let mut looks = Vec::with_capacity(planned.look.len());
        let read = self.read_looks(planned.look.len(), &mut looks).await;
        // counted in front of the verdict: a window that retries has seen these too
        let (reaps, counts) = planned.decide(&looks, read);
        self.reaps.count(counts);
        let reaps = reaps.map_err(undispatched)?;

        // exchange 2
        self.wbuf.clear();
        let mut plans = Vec::with_capacity(items.len());
        for ((it, ready), reaps) in items.iter().zip(&window).zip(&reaps) {
            plans.push(ready.as_ref().map(|ready| {
                encode_planned(
                    &mut self.wbuf,
                    ready.entry,
                    ready.t_eff,
                    it,
                    scripting,
                    rejection.is_some(),
                    reaps,
                )
            }));
        }
        // outside the transactions, so a MULTI that is still open answers it with +QUEUED
        encode::command(&mut self.wbuf, &["SELECT", &STATE_DB.to_string()]);
        let unresolved = |e: Error| Error::NeedsRebuild(format!("unresolved apply: {e}"));
        self.conn.write(&self.wbuf).await.map_err(unresolved)?;
        if self.wbuf.capacity() > MAX_BATCH_BYTES {
            self.wbuf = BytesMut::new();
        }

        let mut out = Vec::with_capacity(items.len());
        let mut marker = self.marker;
        let mut failed: Option<(Slot, String)> = None;
        for (i, (it, plan)) in items.iter().zip(&plans).enumerate() {
            let Some(plan) = plan else {
                if failed.is_none() {
                    out.push(ApplyOutcome::Skipped { slot: it.slot });
                }
                continue;
            };
            let frames = self.read_frames(plan.frames()).await.map_err(unresolved)?;
            let mut found = Vec::new();
            match classify_audited(plan, &frames, &mut found) {
                Tx::Committed {
                    replies,
                    marked,
                    acl,
                } => {
                    if let Some((slot, why)) = failed {
                        return Err(Error::NeedsRebuildAt {
                            slot,
                            reason: format!("slot {} committed after a failure: {why}", plan.slot),
                        });
                    }
                    marker = Some((plan.slot, plan.t_eff));
                    self.reaps.count(plan.reaps);
                    for reap in found {
                        self.reaps.found(reap, items[0].slot, &window[..=i]);
                    }
                    out.push(match rejection {
                        Some(reason) => ApplyOutcome::ScriptRejected {
                            slot: plan.slot,
                            reason,
                            marked,
                        },
                        None => ApplyOutcome::Applied {
                            window: items[0].slot,
                            slot: plan.slot,
                            replies,
                            marked,
                            script_hashes: Vec::new(),
                            acl,
                        },
                    });
                }
                Tx::Aborted(why) => {
                    failed.get_or_insert((plan.slot, why));
                }
                Tx::Uncertain(reason) => {
                    return Err(Error::NeedsRebuildAt {
                        slot: failed.map_or(plan.slot, |(slot, _)| slot),
                        reason,
                    });
                }
            }
        }
        self.expect_oks(1).await.map_err(unresolved)?;

        // exchange 3
        self.publish(marker).await.map_err(unresolved)?;
        self.marker = marker;
        match failed {
            None => Ok(out),
            Some((slot, reason)) => Err(Error::Retryable {
                reason,
                applied: out,
                failed_slot: Some(slot),
                last_attempted_slot: items.last().map(|item| item.slot),
            }),
        }
    }

    async fn read_frames(&mut self, n: usize) -> Result<Vec<Bytes>> {
        let mut frames = Vec::with_capacity(n);
        for _ in 0..n {
            frames.push(self.conn.read_frame().await?);
        }
        Ok(frames)
    }

    /// reads the replies to exchange 1, whose looks stand between its two commands, and keeps those of
    /// the looks, also when it fails behind them
    async fn read_looks(&mut self, looks: usize, replies: &mut Vec<Bytes>) -> Result<()> {
        self.expect_oks(1).await?;
        for _ in 0..looks {
            self.expect_oks(1).await?;
            replies.push(self.conn.read_frame().await?);
        }
        self.expect_oks(1).await
    }

    async fn expect_oks(&mut self, n: usize) -> Result<()> {
        for _ in 0..n {
            let reply = self.conn.read_frame().await?;
            check(&reply)?;
            if reply != OK {
                return Err(Error::Backend(describe(&reply)));
            }
        }
        Ok(())
    }

    async fn publish(&mut self, marker: Option<(Slot, u64)>) -> Result<()> {
        match marker {
            Some((slot, t_eff)) => {
                let clean = format!("{slot} {t_eff}");
                self.conn
                    .expect(&["MSET", MARKER_KEY, &clean, VERIFIED_KEY, &clean], OK)
                    .await
            }
            None => self.conn.expect(&["DEL", MARKER_KEY], b":1\r\n").await,
        }
    }
}

/// `classify_audited` for a caller that drops the findings
fn classify(plan: &Plan, frames: &[Bytes]) -> Tx {
    classify_audited(plan, frames, &mut Vec::new())
}

/// strict check of one transaction's reply frames (exactly `plan.frames()` of them). `found` takes
/// the audited reaps that deleted a key; it counts only for a committed transaction
fn classify_audited(plan: &Plan, frames: &[Bytes], found: &mut Vec<&'static str>) -> Tx {
    let uncertain = |what: &str, got: &[u8]| {
        Tx::Uncertain(format!(
            "slot {}: {what} replied {}",
            plan.slot,
            describe(got)
        ))
    };
    let h = usize::from(plan.hello);
    let n = plan.steps.len();
    if plan.hello {
        if frames[0].first() != Some(&b'%') {
            return uncertain("HELLO 3", &frames[0]);
        }
        let back = &frames[frames.len() - 1];
        if back.first() != Some(&b'*') {
            return uncertain("HELLO 2", back);
        }
    }
    if &frames[h][..] != OK {
        return uncertain("MULTI", &frames[h]);
    }
    let mut refused = None;
    for q in &frames[h + 1..h + 1 + n] {
        if &q[..] == QUEUED {
            continue;
        }
        if !is_error(q) {
            return uncertain("a queued command", q);
        }
        refused.get_or_insert(q);
    }
    let exec = &frames[h + 1 + n];
    if let Some(q) = refused {
        return if error_code(exec) == Some(b"EXECABORT") {
            Tx::Aborted(format!(
                "slot {}: command refused: {}",
                plan.slot,
                describe(q)
            ))
        } else {
            uncertain("EXEC after a refused command", exec)
        };
    }
    let parts = match split_array(exec) {
        Ok(p) if p.len() == n => p,
        _ => return uncertain("EXEC", exec),
    };
    // how many deadlines the array holds, if it is one of deadlines
    let deadlines = |part: &[u8]| {
        let d = split_array(part).ok()?;
        d.iter().all(|d| parse_int(d).is_some()).then_some(d.len())
    };
    let mut replies = Vec::new();
    let mut marked = 0;
    let mut acl = None;
    for (part, step) in parts.into_iter().zip(&plan.steps) {
        if matches!(step, Step::Command | Step::AclSet | Step::AclDelete)
            && error_code(part).is_some_and(|c| INFRA_ERRORS.contains(&c))
        {
            return uncertain("a command", part);
        }
        match step {
            Step::AclSet | Step::AclDelete => {
                let mutation = match step {
                    _ if is_error(part) => AclMutationOutcome::Refused,
                    Step::AclSet if part == OK => AclMutationOutcome::Ok,
                    Step::AclDelete => match parse_int(part).and_then(|n| u64::try_from(n).ok()) {
                        Some(count) => AclMutationOutcome::Deleted(count),
                        None => return uncertain("an ACL deletion", part),
                    },
                    _ => return uncertain("an ACL update", part),
                };
                if acl.replace(mutation).is_some() {
                    return uncertain("a second ACL mutation in one entry", part);
                }
                if plan.capture {
                    replies.push(exec.slice_ref(part));
                }
            }
            Step::Reaped if deadlines(part).is_none() => {
                return uncertain("a background reap", part);
            }
            Step::Audited(reap) => match deadlines(part) {
                None => return uncertain("an audited reap", part),
                Some(0) => {}
                Some(_) => found.push(*reap),
            },
            Step::Command | Step::Reaped if plan.capture => replies.push(exec.slice_ref(part)),
            Step::Command | Step::Reaped => {}
            Step::Registry { expected, reply } => {
                if part != expected {
                    return uncertain("script registry step", part);
                }
                if *reply {
                    replies.push(exec.slice_ref(part));
                }
            }
            Step::Script { hash } => {
                if error_code(part).is_some_and(|c| c == b"VRFAULT" || INFRA_ERRORS.contains(&c)) {
                    return uncertain(&format!("script {}", String::from_utf8_lossy(hash)), part);
                }
                replies.push(exec.slice_ref(part));
            }
            Step::Exact(want) if part == *want => {}
            Step::Exact(_) => return uncertain("a wrapper step", part),
            Step::Mark => match parse_int(part) {
                Some(receivers) => marked = receivers,
                None => return uncertain("the mark", part),
            },
        }
    }
    Tx::Committed {
        replies,
        marked,
        acl,
    }
}

/// one of the three scripts about deadlines
fn put_reap(buf: &mut BytesMut, script: &str, keys: &[Bytes], at: &str) {
    encode::array_header(buf, 4 + keys.len());
    encode::bulk(buf, b"EVAL");
    encode::bulk(buf, script.as_bytes());
    encode::bulk(buf, keys.len().to_string().as_bytes());
    for k in keys {
        encode::bulk(buf, k);
    }
    encode::bulk(buf, at.as_bytes());
}

/// one reap as its plan has it, and the step that it makes
fn put_planned(
    buf: &mut BytesMut,
    counts: &mut ReapCounts,
    (reap, name): (Reap, &'static str),
    keys: &[Bytes],
    at: &str,
) -> Option<Step> {
    let (count, sent) = match reap {
        Reap::Run => (&mut counts.run, Some((REAP_LUA, Step::Exact(REAPED)))),
        Reap::Audit => (&mut counts.audited, Some((REPORT_LUA, Step::Audited(name)))),
        Reap::LeaveOut => (&mut counts.left_out, None),
    };
    *count += 1;
    sent.map(|(script, step)| {
        put_reap(buf, script, keys, at);
        step
    })
}

/// the bytes that `encode_entry` writes for an entry, without the few commands around it that
/// depend on no client data (under 256 bytes)
pub fn encoded_len(value: &Value) -> usize {
    let Value::Entry(e) = value else {
        return 0;
    };
    let reap = |keys: &[Bytes]| REPORT_LUA.len() + 64 + encode::command_len(keys);
    let reaps = match e.kind {
        _ if e.keys.is_empty() => 0,
        EntryKind::Reap => 1,
        _ => 2,
    };
    e.cmds.iter().map(|c| encode::command_len(c)).sum::<usize>()
        + reaps * reap(&e.keys)
        + e.boundaries.iter().map(|b| reap(&b.keys)).sum::<usize>()
}

fn begin_budget(account: &str) -> [Bytes; 7] {
    use valkeyraft_proto::script::{BUDGET, MEMORY_LIMIT, WORK_LIMIT};
    [
        Bytes::from_static(b"EVAL"),
        Bytes::from_static(BEGIN_BUDGET.as_bytes()),
        Bytes::from_static(b"1"),
        Bytes::from_static(BUDGET.as_bytes()),
        Bytes::copy_from_slice(account.as_bytes()),
        Bytes::from(WORK_LIMIT.to_string()),
        Bytes::from(MEMORY_LIMIT.to_string()),
    ]
}

fn end_budget(account: &str) -> [Bytes; 5] {
    [
        Bytes::from_static(b"EVAL"),
        Bytes::from_static(END_BUDGET.as_bytes()),
        Bytes::from_static(b"1"),
        Bytes::from_static(valkeyraft_proto::script::BUDGET.as_bytes()),
        Bytes::copy_from_slice(account.as_bytes()),
    ]
}

fn encode_invocation(
    buf: &mut BytesMut,
    entry: &Entry,
    input: &[Bytes],
    account: &str,
    step: &script::Step,
) {
    let script::Step::Call {
        native,
        identity,
        read_only,
        seed,
        keys,
        ..
    } = step
    else {
        unreachable!("a verified script invocation");
    };
    encode::array_header(buf, input.len() + 9);
    for part in [b"EVALSHA", native.as_ref(), keys.to_string().as_bytes()] {
        encode::bulk(buf, part);
    }
    for value in input {
        encode::bulk(buf, value);
    }
    for part in [
        entry.db.to_string().as_bytes(),
        seed.to_string().as_bytes(),
        entry.ts_ms.to_string().as_bytes(),
        account.as_bytes(),
        if *read_only { b"1" } else { b"0" },
        identity.as_ref(),
    ] {
        encode::bulk(buf, part);
    }
}

/// `encode_planned` with each reap, whatever the mode: a window of suppressed replies leaves none out,
/// because its receipt is that of the last reap (decisions A9a)
fn encode_entry(
    buf: &mut BytesMut,
    e: &Entry,
    t_eff: u64,
    item: &ApplyItem<'_>,
    scripting: Option<&[script::Step]>,
    rejected: bool,
) -> Plan {
    encode_planned(buf, e, t_eff, item, scripting, rejected, &ReapPlan::all())
}

/// appends [HELLO 3] MULTI; [mark;] [SELECT db; reap;] cmds, each boundary's reap before its command;
/// [reap;] EXEC [HELLO 2]. the first and last reaps run at t_eff; a boundary's at ts_ms, the instant
/// the entry's relative TTLs were normalised against, so a deadline the entry itself set after
/// ts_ms lasts until the last reap (decisions A10). `planned` says which of them are sent, and how
fn encode_planned(
    buf: &mut BytesMut,
    e: &Entry,
    t_eff: u64,
    item: &ApplyItem<'_>,
    scripting: Option<&[script::Step]>,
    rejected: bool,
    planned: &ReapPlan,
) -> Plan {
    let runs = !item.watch_aborted && !rejected;
    let tx = runs && matches!(e.kind, EntryKind::Cmd | EntryKind::Txn);
    let with_db = runs && e.kind != EntryKind::Barrier;
    let reap = with_db && !e.keys.is_empty();
    let cmds: &[Vec<Bytes>] = if tx { &e.cmds } else { &[] };
    let hello = item.reply_resp3 == Some(true) && tx;
    let capture = item.reply_resp3.is_some();
    let (t_eff_s, ts_s) = (t_eff.to_string(), e.ts_ms.to_string());
    let mut steps = Vec::with_capacity(cmds.len() + 4);
    let mut reaps = ReapCounts::default();
    let script_account = scripting
        .is_some_and(|plan| {
            plan.iter()
                .any(|step| matches!(step, script::Step::Call { .. }))
        })
        .then(|| item.slot.to_string());

    if hello {
        encode::command(buf, &["HELLO", "3"]);
    }
    encode::command(buf, &["MULTI"]);
    if let Some(mark) = item.mark {
        encode::command(buf, &[b"SPUBLISH", &mark.channel[..], &mark.message]);
        steps.push(Step::Mark);
    }
    if rejected {
        encode::command(buf, &["SELECT", "16"]);
        steps.push(Step::Exact(OK));
        encode::command(buf, &["SADD", REJECTED_SCRIPTS, &item.slot.to_string()]);
        steps.push(Step::Exact(b":1\r\n"));
    }
    if with_db {
        encode::command(buf, &["SELECT", &e.db.to_string()]);
        steps.push(Step::Exact(OK));
    }
    if let Some(account) = &script_account {
        encode::command(buf, &begin_budget(account));
        steps.push(Step::Exact(OK));
    }
    if reap && e.kind == EntryKind::Reap && capture {
        put_reap(buf, REPORT_LUA, &e.keys, &t_eff_s);
        steps.push(Step::Reaped);
        reaps.run += 1;
    } else if reap {
        reaps.first += u64::from(planned.first != Reap::Run);
        let first = (planned.first, reaps::FIRST);
        steps.extend(put_planned(buf, &mut reaps, first, &e.keys, &t_eff_s));
    }
    let mut boundaries = e.boundaries.iter().enumerate().peekable();
    for (i, c) in cmds.iter().enumerate() {
        if let Some((n, b)) = boundaries.next_if(|(_, b)| b.at as usize == i) {
            let boundary = (planned.boundary(n), "boundary");
            steps.extend(put_planned(buf, &mut reaps, boundary, &b.keys, &ts_s));
        }
        match scripting.map(|plan| &plan[i]) {
            Some(script::Step::Registry { argv, expected }) => {
                encode::command(buf, argv);
                steps.push(Step::Registry {
                    expected: expected.clone(),
                    reply: true,
                });
            }
            Some(
                step @ script::Step::Call {
                    native, refresh, ..
                },
            ) => {
                if let Some((argv, expected)) = refresh {
                    encode::command(buf, argv);
                    steps.push(Step::Registry {
                        expected: expected.clone(),
                        reply: false,
                    });
                }
                encode_invocation(
                    buf,
                    e,
                    &c[8..],
                    script_account.as_deref().expect("script entry account"),
                    step,
                );
                steps.push(Step::Script {
                    hash: native.clone(),
                });
            }
            Some(script::Step::Native) | None => {
                if capture || unused_reply(c) != UnusedReply::Skip {
                    encode::command(buf, c);
                    let acl = match c.as_slice() {
                        [name, verb, ..] if name.eq_ignore_ascii_case(b"ACL") => Some(verb),
                        _ => None,
                    };
                    steps.push(match acl {
                        Some(verb)
                            if verb.eq_ignore_ascii_case(b"SETUSER")
                                || verb.eq_ignore_ascii_case(b"SETROLE") =>
                        {
                            Step::AclSet
                        }
                        Some(verb)
                            if verb.eq_ignore_ascii_case(b"DELUSER")
                                || verb.eq_ignore_ascii_case(b"DELROLE") =>
                        {
                            Step::AclDelete
                        }
                        _ => Step::Command,
                    });
                }
            }
        }
    }
    if reap && tx {
        let last = (planned.last, "last");
        steps.extend(put_planned(buf, &mut reaps, last, &e.keys, &t_eff_s));
    }
    if let Some(account) = &script_account {
        encode::command(buf, &end_budget(account));
        steps.push(Step::Exact(OK));
    }
    encode::command(buf, &["EXEC"]);
    if hello {
        encode::command(buf, &["HELLO", "2"]);
    }
    Plan {
        slot: item.slot,
        t_eff,
        hello,
        capture,
        steps,
        reaps,
    }
}

/// a connection to a backend that is configured as docs/decisions.md section 2 requires
pub struct Checked {
    conn: Conn,
    addr: String,
}

impl Checked {
    pub async fn connect(addr: &str, allow_insecure: bool) -> Result<Checked> {
        let mut conn = Conn::connect(addr).await?;
        check_config(&mut conn, allow_insecure)
            .await
            .map_err(demands_password)?;
        Ok(Checked {
            conn,
            addr: addr.to_owned(),
        })
    }
}

/// fences old writers before reading or restoring backend state
async fn fence(conn: &mut Conn) -> Result<()> {
    // Valkey grants CLIENT REPLY as one subcommand, irrespective of the ON/OFF argument.
    conn.expect(&["CLIENT", "REPLY", "ON"], OK).await?;
    // the proof that replies are off is a CLIENT SETINFO, whose refusal nobody hears then
    conn.expect(&["CLIENT", "SETINFO", "LIB-VER", "opened"], OK)
        .await?;
    conn.expect(&["CLIENT", "IMPORT-SOURCE", "ON"], OK).await?;
    conn.expect(&["CLIENT", "SETNAME", APPLIER_NAME], OK)
        .await?;
    // an applier's disconnected pipeline can still be in valkey's input buffer, including FLUSHALL
    let killed = conn
        .call(&["CLIENT", "KILL", "NAME", APPLIER_NAME, "SKIPME", "YES"])
        .await?;
    if !killed
        .strip_prefix(b":")
        .and_then(|r| r.strip_suffix(b"\r\n"))
        .and_then(|r| std::str::from_utf8(r).ok())
        .is_some_and(|n| n.parse::<usize>().is_ok())
    {
        return Err(Error::Backend(describe(&killed)));
    }
    conn.expect(&["SELECT", &STATE_DB.to_string()], OK).await
}

/// the one module that a backend may have loaded: the image brings it (C2)
const ALLOWED_MODULE: &str = "lua";
/// the setting whose wrong value is warned about and refuses no backend
const WARNED_ONLY: &str = "enable-debug-command";

/// the settings that each backend of one level has to have
fn wanted_settings(bulk_limit: &str) -> [(&str, &str); 18] {
    [
        ("import-mode", "yes"),
        ("databases", ">= 17"),
        ("maxmemory", "0"),
        ("locale-collate", "C"),
        ("busy-reply-threshold", "0"),
        ("proto-max-bulk-len", bulk_limit),
        // C2: how a base file is taken and loaded, and what would make one node differ from the others
        ("repl-diskless-sync", "yes"),
        ("repl-diskless-sync-delay", "0"),
        ("repl-diskless-load", "flush-before-load"),
        ("rdbchecksum", "yes"),
        ("forkless-infrastructure-enabled", "no"),
        ("acl-pubsub-default", "resetchannels"),
        ("hll-sparse-max-bytes", "3000"),
        ("notify-keyspace-events", ""),
        ("cluster-enabled", "no"),
        ("save", ""),
        ("appendonly", "no"),
        (WARNED_ONLY, "yes"),
    ]
}

/// docs/decisions.md section 2: enable-debug-command only warns. the settings,
/// who can reach the backend, and the execution profile, which no setting shows
async fn check_config(conn: &mut Conn, allow_insecure: bool) -> Result<()> {
    let bulk_limit = profile::BACKEND_BULK_LEN.to_string();
    let want = wanted_settings(&bulk_limit);
    let mut buf = BytesMut::new();
    encode::command(&mut buf, &["INFO", "server", "persistence"]);
    for (n, _) in want {
        encode::command(&mut buf, &["CONFIG", "GET", n]);
    }
    encode::command(&mut buf, &exposure::QUESTION);
    encode::command(&mut buf, &["EVAL_RO", &profile::script(), "0"]);
    encode::command(&mut buf, &["MODULE", "LIST"]);
    conn.write(&buf).await?;
    let info = conn.read_control().await?;
    check(&info)?;
    if info_field(&info, "loading") == Some("1") {
        return Err(Error::Loading);
    }
    let version = info_field(&info, "valkey_version").unwrap_or("<unset>");
    if version != VALKEY_VERSION {
        return Err(Error::Config(format!(
            "valkey_version is {version:?}, required {VALKEY_VERSION}"
        )));
    }
    let mut problems = Vec::new();
    for (name, want) in want {
        let reply = conn.read_control().await?;
        check(&reply)?;
        let parts = split_array(&reply)?;
        let got = parts
            .get(1)
            .and_then(|v| parse_bulk(v))
            .map(String::from_utf8_lossy);
        let got = got.as_deref().unwrap_or("<unset>");
        let ok = match name {
            "databases" => got.parse::<u32>().is_ok_and(|n| n > u32::from(STATE_DB)),
            // a connection over a unix socket or from loopback is local
            WARNED_ONLY => got == want || got == "local",
            _ => got == want,
        };
        if ok {
            continue;
        }
        if name == WARNED_ONLY {
            tracing::warn!(
                got,
                "backend enable-debug-command is neither yes nor local: DEBUG DIGEST checks fail"
            );
        } else {
            let want = if want.is_empty() { "\"\"" } else { want };
            problems.push(format!("{name} is {got:?}, required {want}"));
        }
    }
    let listening = conn.read_control().await?;
    check(&listening)?;
    problems.extend(profile::mismatch(&conn.read_control().await?)?);
    problems.extend(foreign_modules(&conn.read_control().await?)?);
    if problems.is_empty() {
        exposure::check(conn, &listening, allow_insecure).await
    } else {
        Err(Error::Config(problems.join("; ")))
    }
}

/// what is wrong with the modules in this reply to MODULE LIST: one beside `ALLOWED_MODULE` can add data
/// to an RDB that no other node could load (C2)
fn foreign_modules(reply: &[u8]) -> Result<Vec<String>> {
    check(reply)?;
    let mut problems = Vec::new();
    for module in split_array(reply)? {
        let fields = split_array(module)?;
        let name = fields.as_chunks().0.iter().find_map(|[key, value]| {
            (parse_bulk(key)? == b"name")
                .then(|| parse_bulk(value))
                .flatten()
        });
        let name = name.ok_or_else(|| Error::Backend(describe(reply)))?;
        if name != ALLOWED_MODULE.as_bytes() {
            let name = String::from_utf8_lossy(name);
            problems.push(format!(
                "module {name:?} is loaded, allowed is {ALLOWED_MODULE} only"
            ));
        }
    }
    Ok(problems)
}

#[cfg(test)]
mod tests {
    use valkeyraft_cmd::deadline_effect;
    use valkeyraft_proto::{EntryId, Mode};

    use super::{reaps::ReapMode, *};

    /// a one-command entry with one declared key
    fn entry() -> Entry {
        Entry {
            id: EntryId {
                origin: 0,
                incarnation: 1,
                seq: 0,
            },
            ts_ms: 1,
            seed: 0,
            db: 0,
            kind: EntryKind::Cmd,
            mode: Mode::Quorum,
            keys: vec![Bytes::from_static(b"k")],
            cmds: vec![vec![Bytes::from_static(b"GET"), Bytes::from_static(b"k")]],
            boundaries: Vec::new(),
            watch: Vec::new(),
            touches: Vec::new(),
        }
    }

    /// plan of that entry: SELECT, reap, cmd, reap
    fn plan(resp3: bool) -> Plan {
        encoded(&entry(), resp3, None, false).0
    }

    /// the plan of an entry and its bytes, with a mark and as a certified abort
    fn encoded(
        entry: &Entry,
        resp3: bool,
        mark: Option<&Mark>,
        watch_aborted: bool,
    ) -> (Plan, String) {
        let value = Value::Entry(entry.clone().into());
        let item = ApplyItem {
            slot: 7,
            value: &value,
            reply_resp3: Some(resp3),
            watch_aborted,
            mark,
        };
        let mut buf = BytesMut::new();
        let plan = encode_entry(&mut buf, entry, 1, &item, None, false);
        (plan, String::from_utf8(buf.to_vec()).unwrap())
    }

    /// reply frames of `plan`: `acks` per queued step, then EXEC
    fn frames(p: &Plan, multi: &str, acks: &[&str], exec: &str) -> Vec<Bytes> {
        let mut f = Vec::new();
        if p.hello {
            f.push("%1\r\n+proto\r\n:3\r\n");
        }
        f.push(multi);
        for i in 0..p.steps.len() {
            f.push(
                acks.get(i)
                    .copied()
                    .filter(|a| !a.is_empty())
                    .unwrap_or("+QUEUED\r\n"),
            );
        }
        f.push(exec);
        if p.hello {
            f.push("*2\r\n+proto\r\n:2\r\n");
        }
        assert_eq!(f.len(), p.frames());
        f.into_iter()
            .map(|s| Bytes::copy_from_slice(s.as_bytes()))
            .collect()
    }

    fn exec(cmd: &str) -> String {
        format!("*4\r\n+OK\r\n:0\r\n{cmd}:0\r\n")
    }

    fn run(p: &Plan, multi: &str, acks: &[&str], exec: &str) -> Tx {
        classify(p, &frames(p, multi, acks, exec))
    }

    /// what the limit of a batch counts is what the pipeline takes, up to a few fixed commands
    #[test]
    fn encoded_len_follows_the_pipeline() {
        let keys = |n: usize| vec![Bytes::from(vec![b'k'; 300]); n];
        let small = entry();
        let large = Entry {
            keys: keys(40),
            cmds: vec![keys(3), keys(90)],
            boundaries: (0..2)
                .map(|at| valkeyraft_proto::Boundary { at, keys: keys(7) })
                .collect(),
            ..entry()
        };
        let reap = Entry {
            kind: EntryKind::Reap,
            cmds: Vec::new(),
            ..large.clone()
        };
        for mut entry in [small, large, reap] {
            if entry.kind == EntryKind::Reap {
                entry.boundaries.clear();
            }
            let (plan, wire) = encoded(&entry, true, None, false);
            let counted = encoded_len(&Value::Entry(entry.into()));
            let reaps = 1 + plan.steps.len();
            assert!(wire.len() <= counted + 256, "{} {counted}", wire.len());
            assert!(
                counted <= wire.len() + 64 * reaps,
                "{} {counted}",
                wire.len()
            );
        }
        assert_eq!(encoded_len(&Value::Noop), 0);
    }

    /// an audit sends REPORT_LUA, the longer script, for each boundary: the count covers it
    #[test]
    fn encoded_len_covers_an_audit() {
        let ts = 1_700_000_000_000;
        let incr = vec![Bytes::from_static(b"INCR"), Bytes::from_static(b"k")];
        let audited = Entry {
            ts_ms: ts,
            kind: EntryKind::Txn,
            cmds: vec![incr; 200],
            boundaries: (1..200)
                .map(|at| valkeyraft_proto::Boundary {
                    at,
                    keys: entry().keys,
                })
                .collect(),
            ..entry()
        };
        let ready = Ready {
            slot: 7,
            entry: &audited,
            t_eff: ts,
            runs: true,
        };
        let window = [Some(ready)];
        let planned = reaps::plan(ReapMode::Audit, deadline_effect, &window);
        let plans = planned.decide(&[], Ok(())).0.unwrap();
        let value = Value::Entry(audited.clone().into());
        let item = ApplyItem {
            slot: 7,
            value: &value,
            reply_resp3: Some(false),
            watch_aborted: false,
            mark: None,
        };
        let mut wire = BytesMut::new();
        let plan = encode_planned(&mut wire, &audited, ts, &item, None, false, &plans[0]);
        assert_eq!(plan.reaps.audited, 200);
        let counted = encoded_len(&value);
        assert!(wire.len() <= counted + 256, "{} {counted}", wire.len());
    }

    /// the buffer of an entry above the limit is not kept for the batches after it
    #[tokio::test]
    async fn a_large_buffer_is_given_back() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let batch =
                "+OK\r\n+OK\r\n+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n+OK\r\n+OK\r\n+OK\r\n";
            stream.write_all(batch.repeat(2).as_bytes()).await.unwrap();
            let mut sink = vec![0; 1 << 20];
            while stream.read(&mut sink).await.unwrap() > 0 {}
        });
        let mut applier = Applier {
            conn: Conn::connect(&addr).await.unwrap(),
            registry: None,
            loaded_wrappers: Default::default(),
            address: String::new(),
            silent: None,
            reaps: Reaps::default(),
            marker: None,
            wbuf: BytesMut::new(),
            poisoned: false,
        };
        for (slot, len, kept) in [(0, 1000, true), (1, MAX_BATCH_BYTES, false)] {
            let set = ["SET".into(), "k".into(), Bytes::from(vec![b'v'; len])];
            let value = Value::Entry(
                Entry {
                    keys: Vec::new(),
                    cmds: vec![set.to_vec()],
                    ..entry()
                }
                .into(),
            );
            let item = ApplyItem {
                slot,
                value: &value,
                reply_resp3: Some(false),
                watch_aborted: false,
                mark: None,
            };
            // a guard against a hang only
            let guard = std::time::Duration::from_secs(50);
            tokio::time::timeout(guard, applier.apply_batch(&[item]))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(applier.wbuf.capacity() > 0, kept, "{len}");
        }
    }

    /// decisions A9a: a native window is three writes, and no byte of one is sent before each reply to
    /// the one in front of it was read and checked. the backend of this test has answered before it is
    /// asked, so what it receives tells how far the applier went
    #[tokio::test]
    async fn no_exchange_starts_before_the_one_in_front_of_it_is_checked() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const DONE: &str = "+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n+OK\r\n:1\r\n";
        const REFUSED: &str = "+OK\r\n+QUEUED\r\n-ERR no\r\n-EXECABORT no\r\n";
        const READY: &str = "+OK\r\n+OK\r\n";
        let value = Value::Entry(
            Entry {
                keys: Vec::new(),
                cmds: vec![["INCR", "n"].map(Bytes::from).to_vec()],
                ..entry()
            }
            .into(),
        );
        let items = [3, 4].map(|slot| ApplyItem {
            slot,
            value: &value,
            reply_resp3: Some(false),
            watch_aborted: false,
            mark: None,
        });
        let first = ["SET __vr:applied pending", "SELECT 0"];
        let transaction = ["MULTI", "SELECT 0", "INCR n", "EXEC"];
        let second = [&transaction[..], &transaction, &["SELECT 16"]].concat();
        let unsent = "backend refused or lost before a transaction was sent";
        // the marker before the window, the replies of the backend, which then closes, how the window
        // ends, the number of exchanges and what the third one publishes
        let cases: [(_, &[&str], _, usize, &str); 14] = [
            (Some((2, 1)), &["-MISCONF no\r\n+OK\r\n"], unsent, 1, ""),
            (Some((2, 1)), &["+OK\r\n-LOADING no\r\n"], unsent, 1, ""),
            (Some((2, 1)), &["+QUEUED\r\n+QUEUED\r\n"], unsent, 1, ""),
            (Some((2, 1)), &["+OK\r\n"], unsent, 1, ""),
            (Some((2, 1)), &[READY], "rebuild", 2, ""),
            (Some((2, 1)), &[READY, DONE], "rebuild", 2, ""),
            (Some((2, 1)), &[READY, DONE, DONE], "rebuild", 2, ""),
            (
                Some((2, 1)),
                &[READY, DONE, DONE, "+QUEUED\r\n"],
                "rebuild",
                2,
                "",
            ),
            (
                Some((2, 1)),
                &[READY, REFUSED, DONE, READY],
                "rebuild at 3",
                2,
                "",
            ),
            (
                Some((2, 1)),
                &[READY, DONE, REFUSED, READY],
                "1 applied, 4 failed",
                3,
                "MSET __vr:applied 3 1 __vr:verified 3 1",
            ),
            (
                Some((2, 1)),
                &[READY, REFUSED, REFUSED, READY],
                "0 applied, 3 failed",
                3,
                "MSET __vr:applied 2 1 __vr:verified 2 1",
            ),
            (
                None,
                &[READY, REFUSED, REFUSED, "+OK\r\n:1\r\n"],
                "0 applied, 3 failed",
                3,
                "DEL __vr:applied",
            ),
            (
                Some((2, 1)),
                &[READY, DONE, DONE, "+OK\r\n"],
                "rebuild",
                3,
                "MSET __vr:applied 4 1 __vr:verified 4 1",
            ),
            (
                Some((2, 1)),
                &[READY, DONE, DONE, READY],
                "applied",
                3,
                "MSET __vr:applied 4 1 __vr:verified 4 1",
            ),
        ];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        for (marker, replies, end, exchanges, publication) in cases {
            let mut applier = Applier {
                conn: Conn::connect(&addr).await.unwrap(),
                marker,
                wbuf: BytesMut::new(),
                poisoned: false,
                registry: None,
                loaded_wrappers: Default::default(),
                address: String::new(),
                silent: None,
                reaps: Reaps::default(),
            };
            let (mut backend, _) = listener.accept().await.unwrap();
            backend
                .write_all(replies.concat().as_bytes())
                .await
                .unwrap();
            backend.shutdown().await.unwrap();
            let got = match applier.apply_batch(&items).await {
                Ok(_) => "applied".into(),
                Err(Error::NeedsRebuild(_)) => "rebuild".into(),
                Err(Error::NeedsRebuildAt { slot, .. }) => format!("rebuild at {slot}"),
                Err(Error::Retryable {
                    applied,
                    failed_slot: Some(slot),
                    ..
                }) => format!("{} applied, {slot} failed", applied.len()),
                Err(Error::Retryable { applied, .. }) if applied.is_empty() => unsent.into(),
                Err(error) => panic!("{replies:?}: {error:?}"),
            };
            assert_eq!(got, end, "{replies:?}");
            assert_eq!(applier.conn.writes, exchanges, "{replies:?}");
            // a socket that is closed with unread replies is reset, and the backend loses what it got
            while applier.conn.read_more().await.is_ok() {}
            drop(applier);
            let mut received = Vec::new();
            backend.read_to_end(&mut received).await.unwrap();
            let (mut lines, mut rest) = (Vec::new(), &received[..]);
            while let Some((argv, used)) = valkeyraft_resp::parse_request(rest).unwrap() {
                lines.push(String::from_utf8(argv.join(&b" "[..])).unwrap());
                rest = &rest[used..];
            }
            let sent = [&first[..], &second, &[publication]][..exchanges].concat();
            assert_eq!(lines, sent, "{replies:?}");
        }
    }

    /// decisions A9a: a window that retries after a look was answered has counted the keys asked and
    /// each refusal, once, and nothing else, and it sends no transaction
    #[tokio::test]
    async fn a_window_that_retries_keeps_what_its_looks_said() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use valkeyraft_cmd::DeadlineEffect;

        const OK: &str = "+OK\r\n";
        const REFUSED: &str = "-ERR Error running script\r\n";
        const LOADING: &str = "-LOADING no\r\n";
        const NONE: &str = "*0\r\n";
        let values = [(0, "a"), (1, "b")].map(|(db, key)| {
            Value::Entry(
                Entry {
                    db,
                    keys: vec![key.into()],
                    cmds: vec![["INCR", key].map(Bytes::from).to_vec()],
                    ..entry()
                }
                .into(),
            )
        });
        let items = [(3, &values[0]), (4, &values[1])].map(|(slot, value)| ApplyItem {
            slot,
            value,
            reply_resp3: Some(false),
            watch_aborted: false,
            mark: None,
        });
        let end = entry().ts_ms.max(1);
        let look = |key| format!("EVAL {LOOK_LUA} 1 {key} {end}");
        let first = [
            "SET __vr:applied pending".into(),
            "SELECT 0".into(),
            look("a"),
            "SELECT 1".into(),
            look("b"),
            "SELECT 0".into(),
        ];
        let seen = |look_errors, windows_not_asked| ReapCounts {
            look_keys: 2,
            look_errors,
            windows_not_asked,
            ..ReapCounts::default()
        };
        // the replies of the backend, which then closes, whether the window goes on to its
        // transactions, and what it counts. the first two are those of SET and of SELECT 0
        let cases: [(&[&str], bool, ReapCounts); 5] = [
            (&[OK, OK, REFUSED, OK, LOADING, OK], false, seen(1, 0)),
            (&[OK, OK, REFUSED, OK, NONE, LOADING], false, seen(1, 0)),
            (&[OK, OK, REFUSED, OK, NONE], false, seen(1, 0)),
            (&[OK, OK, REFUSED], false, seen(1, 0)),
            (&[OK, OK, REFUSED, OK, NONE, OK], true, seen(1, 1)),
        ];
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        for (replies, goes_on, counts) in cases {
            let mut applier = Applier {
                conn: Conn::connect(&addr).await.unwrap(),
                marker: Some((2, 1)),
                wbuf: BytesMut::new(),
                poisoned: false,
                registry: None,
                loaded_wrappers: Default::default(),
                address: String::new(),
                silent: None,
                reaps: Reaps::default(),
            };
            applier.set_reaps(ReapMode::Needed, |_| DeadlineEffect::None);
            let (mut backend, _) = listener.accept().await.unwrap();
            backend
                .write_all(replies.concat().as_bytes())
                .await
                .unwrap();
            backend.shutdown().await.unwrap();
            match applier.apply_batch(&items).await {
                Err(Error::Retryable { .. }) => assert!(!goes_on, "{replies:?}"),
                Err(Error::NeedsRebuild(_)) => assert!(goes_on, "{replies:?}"),
                other => panic!("{replies:?}: {other:?}"),
            }
            assert_eq!(applier.reap_counts(), counts, "{replies:?}");
            assert_eq!(applier.conn.writes, 1 + usize::from(goes_on), "{replies:?}");
            while applier.conn.read_more().await.is_ok() {}
            drop(applier);
            let mut received = Vec::new();
            backend.read_to_end(&mut received).await.unwrap();
            let (mut lines, mut rest) = (Vec::new(), &received[..]);
            while let Some((argv, used)) = valkeyraft_resp::parse_request(rest).unwrap() {
                lines.push(String::from_utf8(argv.join(&b" "[..])).unwrap());
                rest = &rest[used..];
            }
            assert_eq!(lines[..first.len()], first, "{replies:?}");
            assert_eq!(lines.len() > first.len(), goes_on, "{replies:?}");
        }
    }

    #[test]
    fn eliding_a_read_keeps_reaps_marks_and_checks_native_errors() {
        let mut e = entry();
        e.kind = EntryKind::Txn;
        let k = e.keys[0].clone();
        e.cmds.push(vec![Bytes::from_static(b"PFCOUNT"), k.clone()]);
        e.boundaries.push(valkeyraft_proto::Boundary {
            at: 1,
            keys: vec![k],
        });
        let value = Value::Entry(e.into());
        let Value::Entry(e) = &value else {
            unreachable!()
        };
        let mark = Mark {
            channel: Bytes::from_static(b"channel"),
            message: Bytes::from_static(b"mark"),
        };
        let mut wire = BytesMut::new();
        let p = encode_entry(
            &mut wire,
            e,
            1,
            &ApplyItem {
                slot: 0,
                value: &value,
                reply_resp3: None,
                watch_aborted: false,
                mark: Some(&mark),
            },
            None,
            false,
        );
        let mut names = Vec::new();
        let mut remaining = &wire[..];
        while let Some((argv, n)) = valkeyraft_resp::parse_request(remaining).unwrap() {
            names.push(argv[0].clone());
            remaining = &remaining[n..];
        }
        assert_eq!(
            names,
            [
                "MULTI", "SPUBLISH", "SELECT", "EVAL", "EVAL", "PFCOUNT", "EVAL", "EXEC"
            ]
            .map(Bytes::from)
        );
        let tx = |native| {
            run(
                &p,
                "+OK\r\n",
                &[],
                &format!("*6\r\n:1\r\n+OK\r\n:0\r\n:0\r\n{native}:0\r\n"),
            )
        };
        for native in [":4\r\n", "-WRONGTYPE something\r\n"] {
            assert!(
                matches!(tx(native), Tx::Committed { marked: 1, replies, .. } if replies.is_empty())
            );
        }
        assert!(matches!(tx("-NOPERM blocked\r\n"), Tx::Uncertain(_)));
    }

    #[test]
    fn deterministic_errors_are_replies() {
        let p = plan(false);
        for reply in [
            "$1\r\nv\r\n",
            "-WRONGTYPE Operation against a key\r\n",
            "-BUSYKEY Target key name already exists.\r\n",
            "-ERR value is not an integer\r\n",
        ] {
            match run(&p, "+OK\r\n", &[], &exec(reply)) {
                Tx::Committed { replies, .. } => {
                    assert_eq!(replies, vec![Bytes::copy_from_slice(reply.as_bytes())])
                }
                t => panic!("{reply}: {t:?}"),
            }
        }
    }

    #[test]
    fn acl_outcomes_come_from_the_mutation_even_without_a_waiter() {
        for (verb, success, outcome) in [
            ("SETUSER", "+OK\r\n", AclMutationOutcome::Ok),
            ("SETROLE", "+OK\r\n", AclMutationOutcome::Ok),
            ("DELUSER", ":2\r\n", AclMutationOutcome::Deleted(2)),
            ("DELROLE", ":0\r\n", AclMutationOutcome::Deleted(0)),
        ] {
            let mut e = entry();
            e.keys.clear();
            e.cmds = valkeyraft_cmd::normalize(&["ACL", verb, "example"].map(Bytes::from), 1, 0, 0)
                .unwrap()
                .cmds;
            let (mut plan, _) = encoded(&e, false, None, false);
            plan.capture = false;
            let response = |mutation| {
                run(
                    &plan,
                    "+OK\r\n",
                    &[],
                    &format!("*5\r\n+OK\r\n{mutation}+OK\r\n:1\r\n+OK\r\n"),
                )
            };
            for (frame, expected) in [
                (success, outcome),
                ("-ERR invalid change\r\n", AclMutationOutcome::Refused),
            ] {
                assert!(
                    matches!(response(frame), Tx::Committed { acl: Some(actual), replies, .. }
                    if actual == expected && replies.is_empty())
                );
            }
            for frame in ["-NOPERM invalid\r\n", "$3\r\nbad\r\n"] {
                assert!(matches!(response(frame), Tx::Uncertain(_)));
            }
        }
    }

    /// the mark is the first command of the entry's transaction, of a certified abort too;
    /// its receiver count is no reply of the entry, and no count makes the outcome uncertain
    #[test]
    fn the_mark_leads_the_transaction() {
        let mark = Mark {
            channel: Bytes::from_static(b"ch"),
            message: Bytes::from_static(b"tok"),
        };
        let leads = "*1\r\n$5\r\nMULTI\r\n*3\r\n$8\r\nSPUBLISH\r\n$2\r\nch\r\n$3\r\ntok\r\n";
        for receivers in [0, 1, 2] {
            let (p, wire) = encoded(&entry(), false, Some(&mark), false);
            assert!(
                wire.starts_with(&format!("{leads}*2\r\n$6\r\nSELECT")),
                "{wire}"
            );
            let reply = format!("*5\r\n:{receivers}\r\n+OK\r\n:0\r\n$1\r\nv\r\n:0\r\n");
            match run(&p, "+OK\r\n", &[], &reply) {
                Tx::Committed {
                    replies, marked, ..
                } => {
                    assert_eq!((replies.len(), marked), (1, receivers));
                }
                t => panic!("{t:?}"),
            }
            let (p, wire) = encoded(&entry(), true, Some(&mark), true);
            assert_eq!(wire, format!("{leads}*1\r\n$4\r\nEXEC\r\n"));
            match run(&p, "+OK\r\n", &[], &format!("*1\r\n:{receivers}\r\n")) {
                Tx::Committed {
                    replies, marked, ..
                } => {
                    assert_eq!((replies.len(), marked), (0, receivers));
                }
                t => panic!("{t:?}"),
            }
        }
        let (p, _) = encoded(&entry(), false, Some(&mark), true);
        let t = run(&p, "+OK\r\n", &[], "*1\r\n+OK\r\n");
        assert!(matches!(t, Tx::Uncertain(_)), "{t:?}");
    }

    #[test]
    fn infrastructure_errors_are_uncertain() {
        let p = plan(false);
        for reply in [
            "-OOM command not allowed\r\n",
            "-BUSY script running\r\n",
            "-LOADING loading\r\n",
            "-MISCONF bgsave\r\n",
            "-READONLY replica\r\n",
            "-NOPERM no\r\n",
            "!9\r\nNOAUTH no\r\n",
        ] {
            let t = run(&p, "+OK\r\n", &[], &exec(reply));
            assert!(matches!(t, Tx::Uncertain(_)), "{reply}: {t:?}");
        }
    }

    #[test]
    fn wrapper_steps_are_checked_exactly() {
        let p = plan(false);
        let bad = [
            ("-ERR multi\r\n", vec![], exec("$-1\r\n")),
            ("+QUEUED\r\n", vec![], exec("$-1\r\n")),
            ("+OK\r\n", vec!["+OK\r\n"], exec("$-1\r\n")),
            (
                "+OK\r\n",
                vec![],
                "*4\r\n-ERR select\r\n:0\r\n$-1\r\n:0\r\n".to_string(),
            ),
            (
                "+OK\r\n",
                vec![],
                "*4\r\n+OK\r\n:1\r\n$-1\r\n:0\r\n".to_string(),
            ),
            ("+OK\r\n", vec![], "*-1\r\n".to_string()),
            ("+OK\r\n", vec![], "-ERR EXEC without MULTI\r\n".to_string()),
        ];
        for (multi, acks, ex) in bad {
            let t = run(&p, multi, &acks, &ex);
            assert!(
                matches!(t, Tx::Uncertain(_)),
                "{multi} {acks:?} {ex}: {t:?}"
            );
        }
    }

    #[test]
    fn queue_time_refusal_aborts() {
        let p = plan(false);
        let refused = ["", "", "-ERR wrong number of arguments\r\n"];
        let t = run(
            &p,
            "+OK\r\n",
            &refused,
            "-EXECABORT Transaction discarded\r\n",
        );
        assert!(matches!(t, Tx::Aborted(_)), "{t:?}");
        let t = run(&p, "+OK\r\n", &refused, "*0\r\n");
        assert!(matches!(t, Tx::Uncertain(_)), "{t:?}");
    }

    #[test]
    fn resp3_bracket_is_checked() {
        let p = plan(true);
        let t = run(&p, "+OK\r\n", &[], &exec("_\r\n"));
        assert!(matches!(t, Tx::Committed { .. }), "{t:?}");
        let mut f = frames(&p, "+OK\r\n", &[], &exec("_\r\n"));
        f[0] = Bytes::from_static(b"-ERR unknown\r\n");
        assert!(matches!(classify(&p, &f), Tx::Uncertain(_)));
    }

    /// B2 (vote V1): an ordered pop carries the blocking command itself, which valkey never blocks
    /// inside MULTI; this property must survive any change to the encoding
    #[test]
    fn a_blocking_command_runs_inside_multi() {
        let e = Entry {
            cmds: vec![vec![
                Bytes::from_static(b"BLPOP"),
                Bytes::from_static(b"k"),
                Bytes::from_static(b"0"),
            ]],
            ..entry()
        };
        for resp3 in [false, true] {
            let (p, encoded) = encoded(&e, resp3, None, false);
            let at = |needle: &str| {
                encoded
                    .find(needle)
                    .unwrap_or_else(|| panic!("{needle:?} not encoded"))
            };
            let multi = at("$5\r\nMULTI\r\n");
            let pop = at("$5\r\nBLPOP\r\n");
            let exec = at("$4\r\nEXEC\r\n");
            assert!(multi < pop && pop < exec, "BLPOP outside MULTI/EXEC");
            assert_eq!(
                p.steps
                    .iter()
                    .filter(|s| matches!(s, Step::Command))
                    .count(),
                1
            );
        }
    }

    /// a background reap answers the deadlines of the keys it deleted; any other shape is an
    /// unknown outcome
    #[test]
    fn a_background_reap_answers_deadlines_only() {
        let e = Entry {
            kind: EntryKind::Reap,
            cmds: Vec::new(),
            ..entry()
        };
        let (p, _) = encoded(&e, false, None, false);
        for reaped in ["*0\r\n", "*2\r\n:0\r\n:1\r\n"] {
            match run(&p, "+OK\r\n", &[], &format!("*2\r\n+OK\r\n{reaped}")) {
                Tx::Committed { replies, .. } => {
                    assert_eq!(replies, [Bytes::copy_from_slice(reaped.as_bytes())]);
                }
                t => panic!("{reaped}: {t:?}"),
            }
        }
        for reaped in [
            ":0\r\n",
            "*1\r\n$1\r\nk\r\n",
            "-ERR script\r\n",
            "-OOM no\r\n",
        ] {
            let t = run(&p, "+OK\r\n", &[], &format!("*2\r\n+OK\r\n{reaped}"));
            assert!(matches!(t, Tx::Uncertain(_)), "{reaped}: {t:?}");
        }
    }

    #[test]
    fn a_module_beside_lua_is_refused_by_name() {
        let module = |name: &str| {
            format!(
                "*8\r\n$4\r\nname\r\n${}\r\n{name}\r\n$3\r\nver\r\n:1\r\n$4\r\npath\r\n$0\r\n\r\n\
                 $4\r\nargs\r\n*0\r\n",
                name.len()
            )
        };
        let judged = |modules: &[&str]| {
            let modules: Vec<_> = modules.iter().map(|name| module(name)).collect();
            foreign_modules(format!("*{}\r\n{}", modules.len(), modules.concat()).as_bytes())
        };
        assert_eq!(judged(&["lua"]).unwrap(), [""; 0]);
        let said = judged(&["lua", "search", "json"]).unwrap();
        assert_eq!(said.len(), 2, "{said:?}");
        assert!(
            said[0].contains("\"search\"") && said[1].contains("\"json\""),
            "{said:?}"
        );
        for unclear in ["-ERR no\r\n", "*1\r\n*2\r\n$3\r\nver\r\n:1\r\n"] {
            let judged = foreign_modules(unclear.as_bytes());
            assert!(matches!(judged, Err(Error::Backend(_))), "{judged:?}");
        }
    }
}
