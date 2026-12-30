//! EXEC of a transaction behind the auth gate (docs/decisions.md B6).
//!
//! valkey checks every queued command again when EXEC runs it, as the user the connection has at
//! that moment, and runs a queued AUTH, HELLO (with or without AUTH) or ACL read in its place. here
//! the origin plans the elements in order before anything is proposed: AUTH, HELLO, the ACL subcommands
//! and the command logs (commandlog.rs) are answered at the origin, under a tentative identity that a successful AUTH
//! switches for the elements after it; a command that the identity of its position may no longer
//! run is answered with valkey's NOPERM element; SORT's own BY and GET check gives its error element.
//! only the remaining commands go into the one Txn entry (with the watches), so every node applies
//! the same commands and an element skipped at the origin changes nothing anywhere. the origin
//! splices its answers into the entry's reply at their positions. the identity, the protocol and
//! name of a HELLO and the ACL LOG entries and resets take effect only when the entry's reply is the
//! element array: an EXEC aborted by WATCH (nil), refused or lost runs no element, as in valkey. an
//! ACL LOG element is read then, in element order with those entries and resets, so it shows what
//! the elements before it logged or reset.
//!
//! an ACL write (SETUSER, DELUSER, SETROLE, DELROLE) is the only element of its transaction.
//! with any other element EXEC answers EXECABORT before anything is planned, because the
//! answers and permission checks of the origin see the ACL applied there when EXEC arrives, not
//! the writes queued before them. deviation, by construction: elements after a HELLO that
//! switches the protocol keep the protocol of the EXEC (valkey encodes them in the new one: a map,
//! `_` for nil), because one entry carries one protocol.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use tokio::task::yield_now;
use valkeyraft_cmd::acl::{AclSub, WRONGPASS, acl_write, exec_noperm};
use valkeyraft_cmd::{ClientSub, Command, LocalCmd, Route, route};
use valkeyraft_proto::{EntryKind, Watch};
use valkeyraft_resp::{encode, split_array};

use crate::auth::LogStep;
use crate::node::wall_ms;
use crate::proposal::{prepare_wide, wide};

use super::admin::ListFilters;
use super::auth::{CheckPoint, SignIn, Verdict, acl_reply_is_local, hello_auth_options, log_count};
use super::script::Prepared;
use super::tracking::{CacheMode, ExecElement, exec_keys};
use super::{
    CLIENT_REPLY_BUDGET, ExecReplyBudget, LOCAL_REPLY_TOO_LARGE, OK, Response, Session,
    Transaction, array_header_len, bulk_encoded_len, commandlog, error,
};

const ACL_WRITE_NOT_ALONE: &str = "EXECABORT Transaction discarded: an ACL write (SETUSER, DELUSER, SETROLE or DELROLE) must be the only command of its transaction";

/// in the reply of an EXEC whose entry has run: of a command that this node answers by itself
const SESSION_ENDED: &[u8] = b"-ERR the session has ended, and this command did not run\r\n";

enum Element {
    Backend(Vec<Bytes>),
    Answered(Bytes),
    Cache,
    TrackingInfo(bool),
}

/// the commands of the entry. docs/decisions.md B2: the node, which every client waits for, does not parse the
/// arguments of a blocking command. here they cost this client's task alone, which lets others run
/// between two commands
async fn ready(ordered: Vec<Vec<Bytes>>, db: u8) -> Result<(Vec<Command>, bool)> {
    let mut prepared = false;
    let now = wall_ms();
    let mut commands = Vec::with_capacity(ordered.len());
    for argv in ordered {
        yield_now().await;
        commands.push(if wide(&argv) {
            prepared = true;
            prepare_wide(argv, db, commands.is_empty(), now).await?
        } else {
            Command::new(argv, now)
        });
    }
    Ok((commands, prepared))
}

/// what a transaction changes on the connection and the node once it has run
enum Effect {
    Become(Bytes, u64),
    Hello {
        resp3: bool,
        name: Bytes,
    },
    AuthFailure,
    Log {
        reason: &'static str,
        object: Bytes,
        user: Bytes,
    },
    ResetLog,
    Client {
        at: usize,
        sub: ClientSub,
        args: Vec<Bytes>,
    },
    ClientList {
        at: usize,
        filters: Box<ListFilters>,
    },
    /// ACL LOG [count] at element `at`: read when the transaction has run, after the entries and
    /// resets of the elements before it
    ShowLog {
        at: usize,
        count: usize,
        resp3: bool,
    },
}

impl Session {
    pub(super) async fn exec(
        &mut self,
        txn: Transaction,
        watch: BTreeMap<(u8, Bytes), Watch>,
    ) -> Result<Response> {
        if txn.dirty {
            return Ok(Response::Reply(error(
                "EXECABORT Transaction discarded because of previous errors.",
            )));
        }
        // judged on the queue as it is, before any element is planned or proposed; nothing
        // runs and the connection keeps its identity
        if txn.args.len() > 1 && txn.args.iter().any(|argv| acl_write(argv)) {
            return Ok(Response::Reply(error(ACL_WRITE_NOT_ALONE)));
        }
        let mut prepared = Prepared::default();
        let mut retry_eval = false;
        loop {
            let generation = self.auth.acl().generation();
            let stale = Arc::new(AtomicBool::new(false));
            let (response, retry) = self
                .exec_attempt(&txn, &watch, &mut prepared, retry_eval, &stale)
                .await?;
            let acl_changed = stale.load(Ordering::Acquire);
            if acl_changed || retry {
                if (acl_changed || self.auth.acl().generation() != generation)
                    && let super::auth::Gate::Done(response) =
                        self.authorize(vec!["EXEC".into()]).await?
                {
                    return Ok(response);
                }
                retry_eval |= retry;
                continue;
            }
            return Ok(response);
        }
    }

    async fn exec_attempt(
        &mut self,
        txn: &Transaction,
        watch: &BTreeMap<(u8, Bytes), Watch>,
        prepared: &mut Prepared,
        retry: bool,
        stale: &Arc<AtomicBool>,
    ) -> Result<(Response, bool)> {
        let checked = self.check_point();
        let queued = (txn.args.len(), txn.bytes, watch.len());
        let (mut elements, effects, commands, mut budget, monitored, guard) = loop {
            let judged = self.auth.acl().generation();
            let mut budget = ExecReplyBudget::new(CLIENT_REPLY_BUDGET, txn.args.len());
            let mut monitored = self.auth.acl().subscribers.has_monitors().then(Vec::new);
            let (elements, effects) = match self
                .plan(txn.args.clone(), &mut budget, &mut monitored)
                .await?
            {
                Ok(plan) => plan,
                Err(reply) => {
                    let text = String::from_utf8_lossy(reply.strip_prefix(b"-").unwrap_or(&reply))
                        .trim_end()
                        .to_string();
                    return Ok((
                        Response::Reply(error(&format!(
                            "EXECABORT Transaction discarded because of: {text}"
                        ))),
                        false,
                    ));
                }
            };
            let (positions, mut ordered): (Vec<_>, Vec<_>) = elements
                .iter()
                .enumerate()
                .filter_map(|(i, e)| match e {
                    Element::Backend(argv) => Some((i, argv.clone())),
                    _ => None,
                })
                .unzip();
            let resolved = self
                .resolve_scripts(&mut ordered, &positions, prepared, retry)
                .await?;
            let (commands, wide) = ready(ordered, self.db).await?;
            if self.auth.acl().generation() == judged {
                if let Err(reply) = resolved {
                    return Ok((Response::Reply(reply), false));
                }
                break (
                    elements,
                    effects,
                    commands,
                    budget,
                    monitored,
                    wide.then(|| (judged, stale.clone())),
                );
            }
        };
        let describes_tracking = elements
            .iter()
            .any(|e| matches!(e, Element::TrackingInfo(_)));
        let upgrade = self.pubsub.pin.as_ref().is_some_and(|pin| !pin.resp3())
            && effects
                .iter()
                .rev()
                .find_map(|effect| match effect {
                    Effect::Hello { resp3, .. } => Some(*resp3),
                    _ => None,
                })
                .unwrap_or(false);
        if commands.is_empty() && watch.is_empty() {
            if describes_tracking {
                match self
                    .snapshot_tracking(vec!["CLIENT".into(), "TRACKINGINFO".into()], upgrade)
                    .await?
                {
                    Ok(snapshot) => self.fill_tracking(&mut elements, &snapshot, &mut budget)?,
                    Err(reply) => return Ok((Response::Reply(reply), false)),
                }
            }
            let identity_is_current = self
                .commit(effects, &mut elements, queued, &mut budget, checked)
                .await?;
            self.goes_on()?;
            let reply = render(&elements, &[]);
            if !identity_is_current {
                self.monitor_exec(monitored, &reply).await;
                self.output.close_origin();
                return Ok((Response::Close(reply), false));
            }
            let response = if upgrade {
                self.hello_on_pin(reply.clone()).await?
            } else {
                Response::Reply(reply.clone())
            };
            self.monitor_exec(monitored, &reply).await;
            return Ok((response, false));
        }
        let local = commands.len() < elements.len() || !effects.is_empty();
        let mut tracking = None;
        let keyed_script = |command: &Command| {
            command
                .argv()
                .and_then(valkeyraft_cmd::script::prepared_invocation)
                .is_some_and(|(_, count)| count != 0)
        };
        let keys = if let Some(mode) = self.tracking.mode {
            let mut prepared_commands = commands.iter();
            let Some(keys) = exec_keys(
                mode,
                self.tracking.caching,
                elements.iter().filter_map(|element| match element {
                    Element::Backend(argv) => {
                        let command = prepared_commands.next().expect("prepared backend element");
                        Some(if keyed_script(command) {
                            ExecElement::KeyedScript
                        } else {
                            ExecElement::Backend(argv)
                        })
                    }
                    Element::Cache => Some(ExecElement::Cache),
                    Element::Answered(_) | Element::TrackingInfo(_) => None,
                }),
            ) else {
                return Ok((
                    Response::Reply(error(
                        "EXECABORT Cannot determine the tracked keys of a script",
                    )),
                    false,
                ));
            };
            keys
        } else {
            Vec::new()
        };
        if !keys.is_empty()
            || (self.tracking.mode == Some(CacheMode::Broadcast)
                && (commands.iter().any(keyed_script)
                    || elements.iter().any(|element| {
                        matches!(element, Element::Backend(argv)
                            if super::tracking::cacheable_backend_read(argv))
                    })))
        {
            self.track_reply(None);
        }
        let registration = if upgrade || !keys.is_empty() || describes_tracking {
            let Some(pin) = &self.pubsub.pin else {
                return Ok((Response::Close(Bytes::new()), false));
            };
            let mut registration =
                pin.registration(self.db, keys, self.tracking.mode == Some(CacheMode::OptIn));
            if describes_tracking {
                tracking = Some(registration.collect_info());
            }
            if upgrade {
                pin.plan_upgrade(&mut registration);
            }
            Some(registration)
        } else {
            None
        };
        let (response, should_retry) = self
            .submit_attempt(
                EntryKind::Txn,
                self.mode,
                commands,
                watch.values().cloned().collect(),
                registration,
                super::SubmitRetry {
                    eval: !retry,
                    guard,
                },
            )
            .await?;
        if should_retry || stale.load(Ordering::Acquire) {
            return Ok((response, should_retry));
        }
        let Response::Submitted(output, applied) = response else {
            return Ok((response, false));
        };
        if !local {
            self.monitor_exec(monitored, &output).await;
            return Ok((Response::Submitted(output, applied), false));
        }
        // the element array of the entry; nil (WATCH), an error or a lost reply ran nothing
        let ran = output.first() == Some(&b'*') && !output.starts_with(b"*-");
        let backend = split_array(&output).ok().filter(|items| {
            ran && {
                let expected = elements
                    .iter()
                    .filter(|e| matches!(e, Element::Backend(_)))
                    .count();
                items.len() == expected
            }
        });
        let Some(backend) = backend else {
            return Ok((Response::Submitted(output, applied), false));
        };
        if let Some(tracking) = tracking {
            let Some(snapshot) = tracking.get() else {
                return Ok((Response::Close(Bytes::new()), false));
            };
            self.fill_tracking(&mut elements, &snapshot.frame, &mut budget)?;
        }
        // the entry has run, so its reply is owed whatever ends the sign-in
        let identity_is_current = self
            .commit(effects, &mut elements, queued, &mut budget, checked)
            .await
            .unwrap_or(false);
        let output = render(&elements, &backend);
        self.monitor_exec(monitored, &output).await;
        let response = if identity_is_current {
            Response::Submitted(output, applied)
        } else {
            self.output.close_origin();
            Response::Close(output)
        };
        Ok((response, false))
    }

    fn fill_tracking(
        &self,
        elements: &mut [Element],
        snapshot: &Bytes,
        budget: &mut ExecReplyBudget,
    ) -> Result<()> {
        for element in elements {
            if let Element::TrackingInfo(caching) = element {
                let reply =
                    self.describe_tracking(snapshot.clone(), *caching, budget.slot_limit(), false)?;
                *element = Element::Answered(budget.finish(reply));
            }
        }
        Ok(())
    }

    async fn monitor_exec(&self, monitored: Option<Vec<(usize, Vec<Bytes>)>>, output: &Bytes) {
        if let Some(monitored) = monitored
            && let Ok(replies) = split_array(output)
        {
            self.before_own_monitor_lines().await;
            let mut db = self.db;
            let subscribers = &self.auth.acl().subscribers;
            let _permission = subscribers.monitor_gate.read().await;
            let commands = monitored.iter().filter_map(|(at, argv)| {
                let reply = replies.get(*at)?;
                if !super::monitor::admitted_frame(reply, argv) {
                    return None;
                }
                if *reply == b"+OK\r\n"
                    && let [name, target] = argv.as_slice()
                    && name.eq_ignore_ascii_case(b"select")
                    && let Some(selected) =
                        valkeyraft_cmd::parse_i64(target).and_then(|db| u8::try_from(db).ok())
                {
                    db = selected;
                }
                Some((db, argv.as_slice()))
            });
            if !self.clients.is_over() {
                subscribers.monitor_lines(self.peer, commands);
            }
        }
    }

    /// the elements of a transaction in order, and their effects; Err with the reason when the
    /// node cannot judge them now (nothing runs then)
    async fn plan(
        &mut self,
        args: Vec<Vec<Bytes>>,
        budget: &mut ExecReplyBudget,
        monitored: &mut Option<Vec<(usize, Vec<Bytes>)>>,
    ) -> Result<Result<(Vec<Element>, Vec<Effect>), Bytes>> {
        let mut user = self.auth.user.clone();
        let mut epoch = self.auth.epoch;
        // an AUTH of this transaction switched the user, or the ACL changed since MULTI
        let mut recheck = self.auth.txn_generation != self.auth.acl().generation();
        let (mut resp3, mut name) = (self.resp3, self.name.clone());
        let mut caching = self.tracking.caching;
        let mut elements = Vec::with_capacity(args.len());
        let mut effects = Vec::new();
        for argv in args {
            if argv[0].eq_ignore_ascii_case(b"auth") || argv[0].eq_ignore_ascii_case(b"hello") {
                let hello = argv[0].eq_ignore_ascii_case(b"hello");
                let auth = if hello {
                    hello_auth_options(&argv).and_then(|at| at.last().copied())
                } else {
                    None
                };
                let next_epoch = self.auth.acl().deletion_epoch();
                let outcome = match (hello, auth) {
                    (false, _) => self.auth_outcome(&argv).await?,
                    (true, Some(at)) => self.sign_in(argv[at + 1].clone(), &argv[at + 2]).await?,
                    // a HELLO without a valid AUTH option: its handler's reply, an error that changes
                    // nothing or a plain HELLO
                    (true, None) => {
                        let reply = self.hello_reply(&argv, &mut resp3, &mut name);
                        if !reply.starts_with(b"-") {
                            effects.push(Effect::Hello {
                                resp3,
                                name: name.clone(),
                            });
                        }
                        SignIn::Reply(reply)
                    }
                };
                let element = match outcome {
                    SignIn::Accepted(new) => {
                        effects.push(Effect::Become(new.clone(), next_epoch));
                        (user, epoch, recheck) = (new, next_epoch, true);
                        if hello {
                            let mut plain = argv.clone();
                            for at in hello_auth_options(&argv)
                                .unwrap_or_default()
                                .into_iter()
                                .rev()
                            {
                                plain.drain(at..at + 3);
                            }
                            let reply = self.hello_reply(&plain, &mut resp3, &mut name);
                            effects.push(Effect::Hello {
                                resp3,
                                name: name.clone(),
                            });
                            reply
                        } else {
                            OK
                        }
                    }
                    SignIn::Wrong(who) => {
                        effects.push(Effect::AuthFailure);
                        // the command name as the client typed it, as valkey logs it
                        effects.push(Effect::Log {
                            reason: "auth",
                            object: argv[0].clone(),
                            user: who,
                        });
                        error(WRONGPASS)
                    }
                    SignIn::NoPassword(reply) => {
                        effects.push(Effect::AuthFailure);
                        reply
                    }
                    SignIn::Unavailable(reply)
                        if reply.starts_with(b"-LOADING") || reply.starts_with(b"-CLUSTERDOWN") =>
                    {
                        return Ok(Err(reply));
                    }
                    SignIn::Reply(reply) | SignIn::Unavailable(reply) => reply,
                };
                if let Some(monitored) = monitored {
                    monitored.push((elements.len(), argv));
                }
                elements.push(Element::Answered(budget.finish(element)));
                continue;
            }
            let generation = self.auth.acl().generation();
            let facts = match self.current_facts(&user, epoch).await? {
                Ok(facts) => facts,
                Err(reply) => return Ok(Err(reply)),
            };
            let route = route(&argv);
            let verdict = match route {
                Route::Script(cmd) => {
                    self.script_verdict(&user, &facts, cmd, &argv, generation)
                        .await?
                }
                _ if recheck && !facts.unrestricted(&argv) => self.verdict(&user, &argv).await?,
                _ => Verdict::Allowed,
            };
            match verdict {
                Verdict::Allowed => {}
                Verdict::Denied(denial) => {
                    elements.push(Element::Answered(
                        budget.finish(error(&exec_noperm(denial.reason))),
                    ));
                    effects.push(Effect::Log {
                        reason: denial.reason.as_str(),
                        object: denial.object,
                        user: user.clone(),
                    });
                    continue;
                }
                Verdict::Unavailable(reply) => return Ok(Err(reply)),
            }
            match self.sort_check(&facts, &argv).await? {
                Ok(None) => {}
                Ok(Some(text)) => {
                    elements.push(Element::Answered(budget.finish(error(text))));
                    continue;
                }
                Err(reply) => return Ok(Err(reply)),
            }
            if let Some(monitored) = monitored
                && crate::monitor::native(&argv)
            {
                monitored.push((elements.len(), argv.clone()));
            }
            let element = match route {
                Route::Reject(reject) if acl_write(&argv) => {
                    Element::Answered(error(&reject.message))
                }
                Route::Local(LocalCmd::Acl(AclSub::Log)) => match &argv[2..] {
                    [reset] if reset.eq_ignore_ascii_case(b"reset") => {
                        effects.push(Effect::ResetLog);
                        Element::Answered(OK)
                    }
                    args => match log_count(&argv[1], args) {
                        Ok(count) => {
                            // the EXEC's protocol, as for every element (see above)
                            effects.push(Effect::ShowLog {
                                at: elements.len(),
                                count,
                                resp3: self.resp3,
                            });
                            // filled in by commit
                            Element::Answered(Bytes::new())
                        }
                        Err(reply) => Element::Answered(reply),
                    },
                },
                Route::Local(LocalCmd::Acl(sub)) => {
                    let reply = self
                        .acl_reply(sub, &argv, &user, budget.slot_limit())
                        .await?;
                    if !acl_reply_is_local(sub) {
                        budget.forwarded();
                        elements.push(Element::Answered(reply));
                        continue;
                    }
                    Element::Answered(reply)
                }
                Route::Local(LocalCmd::Client(ClientSub::Caching)) => {
                    match self.tracking.accept_caching(&argv[2]) {
                        Ok(()) => {
                            caching = true;
                            Element::Cache
                        }
                        Err(reply) => Element::Answered(reply),
                    }
                }
                Route::Local(LocalCmd::Client(ClientSub::GetRedir)) => {
                    Element::Answered(self.getredir())
                }
                Route::Local(LocalCmd::Client(ClientSub::TrackingInfo)) => {
                    if self.tracking.mode.is_some() {
                        Element::TrackingInfo(caching)
                    } else {
                        Element::Answered(self.tracking_disabled())
                    }
                }
                Route::Local(LocalCmd::Client(
                    sub @ (ClientSub::Capa
                    | ClientSub::Info
                    | ClientSub::SetName
                    | ClientSub::SetInfo
                    | ClientSub::GetName),
                )) => {
                    effects.push(Effect::Client {
                        at: elements.len(),
                        sub,
                        args: argv.into_iter().skip(2).collect(),
                    });
                    Element::Answered(Bytes::new())
                }
                Route::Local(LocalCmd::Client(ClientSub::List)) => {
                    match self.prepare_client_list(&argv[2..]).await? {
                        Ok(filters) => {
                            effects.push(Effect::ClientList {
                                at: elements.len(),
                                filters: Box::new(filters),
                            });
                            Element::Answered(Bytes::new())
                        }
                        Err(reply) => Element::Answered(reply),
                    }
                }
                Route::Read if commandlog::shows(&argv) => {
                    Element::Answered(self.command_log(argv).await?)
                }
                _ => Element::Backend(argv),
            };
            let element = match element {
                Element::Answered(reply) if !reply.is_empty() => {
                    Element::Answered(budget.finish(reply))
                }
                Element::Cache => {
                    budget.finish(OK);
                    Element::Cache
                }
                Element::Backend(_) => {
                    budget.forwarded();
                    element
                }
                _ => element,
            };
            elements.push(element);
        }
        Ok(Ok((elements, effects)))
    }

    /// the HELLO handler's reply under the protocol and name the transaction has reached so far;
    /// the connection keeps its own until the transaction has run
    fn hello_reply(&mut self, argv: &[Bytes], resp3: &mut bool, name: &mut Bytes) -> Bytes {
        let saved = (self.resp3, std::mem::replace(&mut self.name, name.clone()));
        self.resp3 = *resp3;
        let reply = self.local(LocalCmd::Hello, argv);
        *resp3 = self.resp3;
        *name = std::mem::replace(&mut self.name, saved.1);
        self.resp3 = saved.0;
        reply
    }

    /// completes an EXEC sign-in under the same store fence as an ordinary AUTH. if a concurrent
    /// ACL change invalidated the transfer, the EXEC reply is already owed and the connection ends.
    async fn commit(
        &mut self,
        effects: Vec<Effect>,
        elements: &mut [Element],
        queued: (usize, usize, usize),
        budget: &mut ExecReplyBudget,
        checked: CheckPoint,
    ) -> Result<bool> {
        let user = effects.iter().rev().find_map(|effect| match effect {
            Effect::Become(user, _) => Some(user.clone()),
            _ => None,
        });
        if let Some(user) = &user {
            self.pause_monitor_for_user(user).await;
        }
        if self.clients.is_over() {
            // nothing waits from here to the end of the effects. the entry can have run without them
            for element in elements {
                if !matches!(element, Element::Backend(_)) {
                    *element = Element::Answered(Bytes::from_static(SESSION_ENDED));
                }
            }
            return Ok(false);
        }
        self.commit_effects(effects, elements, queued, budget);
        if let Some(user) = user
            && self.change_user(user, checked).await? != Ok(true)
        {
            return Ok(false);
        }
        self.reauthorize_monitor().await?;
        Ok(true)
    }

    /// applies the effects in element order: the connection's, and those on this node's ACL LOG in
    /// one step, so an ACL LOG element sees the entries and resets of the elements before it (as
    /// valkey runs them) and no other connection's entry between them; fills in its reply
    fn commit_effects(
        &mut self,
        effects: Vec<Effect>,
        elements: &mut [Element],
        queued: (usize, usize, usize),
        budget: &mut ExecReplyBudget,
    ) {
        self.admin.executing = Some(queued);
        let mut log = Vec::new();
        let mut shown = Vec::new();
        for effect in effects {
            match effect {
                Effect::Become(user, epoch) => self.auth.become_user(user, epoch),
                Effect::Hello { resp3, name } => {
                    self.resp3 = resp3;
                    self.name = name;
                }
                Effect::AuthFailure => self.auth.acl().metrics.auth_failures.add(1),
                // the client-info of the connection as the elements before it left it
                Effect::Log {
                    reason,
                    object,
                    user,
                } => log.push(LogStep::Deny {
                    reason,
                    context: "multi",
                    object,
                    username: user,
                    client_info: self.client_info(),
                }),
                Effect::ResetLog => log.push(LogStep::Reset),
                Effect::Client { at, sub, args } => {
                    let limit = budget.slot_limit();
                    let reply = match sub {
                        ClientSub::Info => self.client_info_reply(limit),
                        ClientSub::GetName
                            if !self.name.is_empty()
                                && bulk_encoded_len(self.name.len()) > limit =>
                        {
                            Bytes::from_static(LOCAL_REPLY_TOO_LARGE)
                        }
                        _ => self.client(sub, &args),
                    };
                    elements[at] = Element::Answered(budget.finish(reply));
                }
                Effect::ClientList { at, filters } => {
                    let reply = self.render_client_list(&filters, budget.slot_limit());
                    elements[at] = Element::Answered(budget.finish(reply));
                }
                Effect::ShowLog { at, count, resp3 } => {
                    shown.push(at);
                    log.push(LogStep::Show { count, resp3 });
                }
            }
        }
        self.admin.executing = None;
        if log.is_empty() {
            return;
        }
        for (at, reply) in shown
            .into_iter()
            .zip(self.auth.acl().log_steps(log, Some(budget)))
        {
            elements[at] = Element::Answered(reply);
        }
    }
}

/// the EXEC reply: the origin's answers and the entry's replies, each at its position
fn render(elements: &[Element], backend: &[&[u8]]) -> Bytes {
    let local: usize = elements
        .iter()
        .map(|element| match element {
            Element::Answered(reply) => reply.len(),
            Element::Cache => OK.len(),
            _ => 0,
        })
        .sum();
    let native: usize = backend.iter().map(|reply| reply.len()).sum();
    let mut buf = BytesMut::with_capacity(array_header_len(elements.len()) + local + native);
    encode::array_header(&mut buf, elements.len());
    let mut replies = backend.iter();
    for element in elements {
        match element {
            Element::Answered(reply) => buf.extend_from_slice(reply),
            Element::Cache => buf.extend_from_slice(&OK),
            Element::TrackingInfo(_) => unreachable!("tracking info is filled when EXEC runs"),
            Element::Backend(_) => {
                buf.extend_from_slice(replies.next().expect("one reply per command"))
            }
        }
    }
    buf.freeze()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use valkeyraft_proto::Mode;

    use super::*;
    use crate::auth::Acl;

    #[test]
    fn exec_keeps_later_results_and_effects_when_local_reply_exhausts_its_budget() {
        let mut session = Session::new(
            crate::api::clients(1).0,
            Mode::Quorum,
            1,
            "127.0.0.1:6379".parse().unwrap(),
            "127.0.0.1:5001".parse().unwrap(),
            Arc::new(Acl::open()),
            None,
            Arc::new(valkeyraft_backend::Hints::new("")),
        );
        let queued = (4, 100, 0);
        session.admin.executing = Some(queued);
        let info = session.client_admin(ClientSub::Info, &[]);
        let mut elements = [
            Element::Answered(Bytes::new()),
            Element::Answered(Bytes::new()),
            Element::Backend(vec![Bytes::from_static(b"SET")]),
            Element::Answered(Bytes::new()),
        ];
        let mut budget = ExecReplyBudget::new(
            array_header_len(4) + info.len() + 2 * LOCAL_REPLY_TOO_LARGE.len() + OK.len(),
            4,
        );
        budget.forwarded();
        let effects = vec![
            Effect::Client {
                at: 0,
                sub: ClientSub::Info,
                args: Vec::new(),
            },
            Effect::Client {
                at: 1,
                sub: ClientSub::Info,
                args: Vec::new(),
            },
            Effect::Client {
                at: 3,
                sub: ClientSub::SetName,
                args: vec![Bytes::from_static(b"assigned-in-exec")],
            },
        ];
        session.commit_effects(effects, &mut elements, queued, &mut budget);
        let output = render(&elements, &[&OK]);
        assert_eq!(
            split_array(&output).unwrap(),
            [&info, LOCAL_REPLY_TOO_LARGE, &OK, &OK]
        );
        assert_eq!(session.name, b"assigned-in-exec".as_slice());
    }
}
