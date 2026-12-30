//! session side of authentication and permissions (docs/decisions.md B6): AUTH and HELLO .. AUTH,
//! NOAUTH before authentication, NOPERM from ACL DRYRUN for the authenticated user, the ACL
//! subcommands the proxy answers, and closing the connection of a deleted user. a sign-in is
//! established only when the node admits data commands; exec.rs runs the queued AUTH,
//! HELLO AUTH and ACL elements of a transaction.

use std::sync::Arc;

use anyhow::{Result, anyhow};
use bytes::{Bytes, BytesMut};
use tokio::sync::watch;
use valkeyraft_cmd::acl::{
    AUTH_WITHOUT_PASSWORD, AclSub, Denial, DenialReason, NOAUTH, NOAUTH_HELLO, WRONGPASS,
    backend_user, client_user, digest, dryrun_denial, noperm, sort_denial,
};
use valkeyraft_cmd::{
    ClientSub, LocalCmd, RejectKind, Route, parse_i64, redact, route, route_subscribed,
};
use valkeyraft_resp::{encode, parse_bulk, split_array};

use super::local::client_name_error;
use super::{
    CLIENT_REPLY_BUDGET, LOCAL_REPLY_TOO_LARGE, OK, Response, Session, Transaction, bulk,
    bulk_encoded_len, error,
};
use crate::api::{LOADING, Request, is_fence};
use crate::auth::{Acl, LOG_FIELD_MAX, Selector, UserFacts};

pub(super) const DEFAULT_USER: Bytes = Bytes::from_static(b"default");

/// authentication state of one client connection
pub(super) struct SessionAuth {
    acl: Arc<Acl>,
    changes: watch::Receiver<u64>,
    /// client name of the connection's user; `default` until AUTH
    pub(super) user: Bytes,
    /// signed in by AUTH, or by a `default` user that needed no password (valkey keeps it then)
    authenticated: bool,
    /// the ACL deletion epoch read before the sign-in: a later deletion of the user closes the
    /// connection, even if the user was created again meanwhile
    pub(super) epoch: u64,
    /// ACL generation when the open transaction began
    pub(super) txn_generation: u64,
    /// ACL generation read before the last permission check
    pub(super) checked: u64,
}

impl SessionAuth {
    pub(super) fn new(acl: Arc<Acl>) -> SessionAuth {
        SessionAuth {
            changes: acl.subscribe(),
            acl,
            user: DEFAULT_USER,
            authenticated: false,
            epoch: 0,
            txn_generation: 0,
            checked: 0,
        }
    }

    pub(super) fn acl(&self) -> &Arc<Acl> {
        &self.acl
    }

    /// waits for an ACL change; cancel-safe
    pub(super) async fn changed(&mut self) {
        if self.changes.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// signed in as `user`; `epoch` was read before its password check
    pub(super) fn become_user(&mut self, user: Bytes, epoch: u64) {
        self.user = user;
        self.authenticated = true;
        self.epoch = epoch;
    }
}

/// the five facts of the authenticated user that the script rule of decisions B3 needs; all false
/// when they are not known (fail closed)
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct UserPermissions {
    pub name: Bytes,
    pub all_commands: bool,
    pub all_keys: bool,
    pub all_channels: bool,
    pub all_dbs: bool,
}

/// the outcome of the gate in front of a command
pub(super) enum Gate {
    /// run the command; HELLO arrives with its AUTH option removed
    Pass(Vec<Bytes>),
    Done(Response),
}

pub(super) enum Lookup {
    Found(UserFacts),
    Missing,
    /// the backend ACL cannot be read now: the reply to send (LOADING, FENCED, CLUSTERDOWN, an error)
    Unavailable(Bytes),
}

/// ACL DRYRUN's verdict on a command
pub(super) enum Verdict {
    Allowed,
    Denied(Denial),
    Unavailable(Bytes),
}

/// what the node knew of its ACL before a password check
#[derive(Clone, Copy)]
pub(super) struct CheckPoint {
    generation: u64,
    epoch: u64,
}

/// the outcome of AUTH or of the AUTH option of HELLO
pub(super) enum SignIn {
    /// the password is right: the user to become
    Accepted(Bytes),
    /// a wrong password or an unknown or disabled user: WRONGPASS, logged for this user
    Wrong(Bytes),
    /// the backend or admission check could not judge the sign-in
    Unavailable(Bytes),
    /// a sign-in which valkey refuses because the default user has no password
    NoPassword(Bytes),
    /// the reply to an argument error, or to HELLO without AUTH in EXEC
    Reply(Bytes),
}

impl SignIn {
    fn checked(user: Bytes, checked: valkeyraft_backend::Result<bool>) -> Self {
        match checked {
            Ok(true) => Self::Accepted(user),
            Ok(false) => Self::Wrong(user),
            Err(failure) => {
                crate::log::limited!(warn, None, %failure, "password check on the backend failed");
                Self::Unavailable(Bytes::from_static(LOADING))
            }
        }
    }
}

impl Session {
    /// authentication and permission check of a command, before routing (valkey's order: NOAUTH,
    /// unknown command and arity, NOPERM). the caller sends a Done response as it is
    pub(super) async fn authorize(&mut self, argv: Vec<Bytes>) -> Result<Gate> {
        let name = &argv[0];
        // commands valkey answers without authentication and without a permission check
        if name.eq_ignore_ascii_case(b"quit") || name.eq_ignore_ascii_case(b"reset") {
            return Ok(Gate::Pass(argv));
        }
        // inside MULTI both are queued and run at EXEC
        if name.eq_ignore_ascii_case(b"auth") && self.txn.is_none() {
            return Ok(Gate::Done(Response::Reply(self.auth_command(&argv).await?)));
        }
        if name.eq_ignore_ascii_case(b"hello") && self.txn.is_none() {
            return self.hello_auth(argv).await;
        }
        match self.signed_in().await? {
            Ok(true) => {}
            Ok(false) => return Ok(Gate::Done(self.refuse(&argv[0], NOAUTH))),
            Err(reply) => return Ok(Gate::Done(self.unavailable(&argv[0], reply))),
        }
        self.permit(argv).await
    }

    /// whether the connection may run commands; Err holds the reply when that cannot be known now.
    /// the nopass `default` signs a connection in only once the node is ready
    async fn signed_in(&mut self) -> Result<Result<bool, Bytes>> {
        if self.auth.authenticated {
            return Ok(Ok(true));
        }
        // current facts that refuse it answer NOAUTH without a read, but only on a node that admits
        // data commands: otherwise its refusal (probe 2 D1)
        let generation = self.auth.acl.generation();
        if let Some(cached) = self.auth.acl.cached(generation, &DEFAULT_USER)
            && !cached.is_some_and(|f| f.needs_no_password())
        {
            let admission = self.request(Request::Check).await?;
            return Ok(if admission == OK {
                Ok(false)
            } else {
                Err(admission)
            });
        }
        let epoch = self.auth.acl.deletion_epoch();
        let (lookup, facts) = self.getuser(&DEFAULT_USER, true).await?;
        if let Some(facts) = facts {
            self.auth.acl.remember(generation, DEFAULT_USER, facts);
        }
        Ok(match lookup {
            Lookup::Found(f) if f.needs_no_password() => {
                self.auth.become_user(DEFAULT_USER, epoch);
                Ok(true)
            }
            Lookup::Found(_) | Lookup::Missing => Ok(false),
            Lookup::Unavailable(reply) => Err(reply),
        })
    }

    /// whether the client is free of the limits valkey sets to a request before the sign-in. a
    /// `default` that needs no password has none, although it signs the connection in only with a
    /// command that the node admits. Err holds the refusal when the facts of `default` cannot be read
    pub(super) async fn may_send_large(&mut self) -> Result<Result<bool, Bytes>> {
        if self.auth.authenticated {
            return Ok(Ok(true));
        }
        Ok(match self.facts(&DEFAULT_USER).await? {
            Lookup::Found(f) => Ok(f.needs_no_password()),
            Lookup::Missing => Ok(false),
            Lookup::Unavailable(reply) => Err(reply),
        })
    }

    /// a command the gate cannot judge now gets the reply the admission check would give. as in
    /// client.rs, MULTI still opens a transaction (dirty here) so that pipelined commands stay
    /// inside it, and a refused EXEC or DISCARD ends it
    fn unavailable(&mut self, name: &[u8], reply: Bytes) -> Response {
        if name.eq_ignore_ascii_case(b"multi") && self.txn.is_none() {
            self.txn = Some(Transaction {
                dirty: true,
                ..Transaction::new(&self.memory)
            });
        } else if (name.eq_ignore_ascii_case(b"exec") || name.eq_ignore_ascii_case(b"discard"))
            && self.txn.take().is_some()
        {
            self.watch.clear();
        } else if let Some(txn) = self.txn.as_mut() {
            txn.dirty = true;
        }
        Response::Reply(reply)
    }

    /// ACL GETUSER of a client user, cached for the current ACL generation
    pub(super) async fn facts(&mut self, user: &Bytes) -> Result<Lookup> {
        let generation = self.auth.acl.generation();
        if let Some(cached) = self.auth.acl.cached(generation, user) {
            return Ok(cached.map_or(Lookup::Missing, Lookup::Found));
        }
        let (lookup, facts) = self.getuser(user, false).await?;
        // a client can ask for any name, so one that is no user is not kept
        if let Some(facts) = facts
            && (facts.is_some() || *user == DEFAULT_USER)
        {
            self.auth.acl.remember(generation, user.clone(), facts);
        }
        Ok(lookup)
    }

    /// ACL GETUSER of a client user from the local backend, uncached; also the facts to cache,
    /// unless the read failed. `sign_in`: the read establishes a sign-in, so it needs the node's
    /// admission
    async fn getuser(
        &self,
        user: &[u8],
        sign_in: bool,
    ) -> Result<(Lookup, Option<Option<UserFacts>>)> {
        let argv = vec![
            Bytes::from_static(b"ACL"),
            Bytes::from_static(b"GETUSER"),
            backend_user(user),
        ];
        let reply = self.acl_read(argv, sign_in).await?;
        Ok(match UserFacts::parse(&reply) {
            Some(Some(facts)) => (Lookup::Found(facts.clone()), Some(Some(facts))),
            Some(None) => (Lookup::Missing, Some(None)),
            None if reply.first() == Some(&b'-') => (Lookup::Unavailable(reply), None),
            None => (Lookup::Unavailable(Bytes::from_static(LOADING)), None),
        })
    }

    /// the gate's own reads of the backend ACL: whenever the local backend is online, or with the
    /// admission of data commands for a sign-in
    async fn acl_read(&self, argv: Vec<Bytes>, sign_in: bool) -> Result<Bytes> {
        self.request(|reply| Request::AclRead {
            db: self.db,
            argv,
            reply,
            sign_in,
        })
        .await
    }

    pub(super) async fn backend_read(&self, argv: Vec<Bytes>, resp3: bool) -> Result<Bytes> {
        self.request(|reply| Request::Read {
            db: self.db,
            resp3,
            argv,
            reply,
        })
        .await
    }

    /// NOAUTH or NOPERM as valkey rejects a command: EXEC answers EXECABORT and ends the
    /// transaction with its watches, any other command inside MULTI marks it
    fn refuse(&mut self, name: &[u8], text: &str) -> Response {
        if name.eq_ignore_ascii_case(b"exec") {
            self.txn = None;
            self.watch.clear();
            return Response::Reply(error(&format!(
                "EXECABORT Transaction discarded because of: {text}"
            )));
        }
        if let Some(txn) = self.txn.as_mut() {
            txn.dirty = true;
        }
        Response::Reply(error(text))
    }

    /// the facts of the connection's user; Err with the response when it cannot run commands now.
    /// a user deleted since the sign-in closes the connection, as valkey does
    pub(super) async fn current_facts(
        &mut self,
        user: &Bytes,
        epoch: u64,
    ) -> Result<Result<UserFacts, Bytes>> {
        if self.auth.acl.deleted_since(user, epoch) {
            return Err(self.user_deleted());
        }
        match self.facts(user).await? {
            Lookup::Found(facts) => Ok(Ok(facts)),
            Lookup::Missing => Err(self.user_deleted()),
            Lookup::Unavailable(reply) => Ok(Err(reply)),
        }
    }

    /// ends a connection whose user a command finds deleted. its tracking route is settled as when the
    /// deletion wakes an idle connection: another client that gets its invalidations goes on (B5)
    fn user_deleted(&self) -> anyhow::Error {
        self.close_deleted_user();
        anyhow!("the connection's ACL user was deleted")
    }

    pub(super) fn close_deleted_user(&self) {
        if self.output.has_pinned_output() {
            self.output
                .close_origin_for(crate::pinned::SubscriberClose::Revoked);
        } else {
            self.output.close_origin();
        }
    }

    /// the permission check of an authenticated connection's command
    pub(super) async fn permit(&mut self, argv: Vec<Bytes>) -> Result<Gate> {
        let user = self.auth.user.clone();
        self.auth.checked = self.auth.acl.generation();
        let facts = match self.current_facts(&user, self.auth.epoch).await? {
            Ok(facts) => facts,
            Err(reply) if self.reply_during_backend_loss(&argv, &reply) => {
                return Ok(Gate::Pass(argv));
            }
            Err(reply) => return Ok(Gate::Done(self.unavailable(&argv[0], reply))),
        };
        let name = &argv[0];
        if name.eq_ignore_ascii_case(b"multi") && self.txn.is_none() {
            self.auth.txn_generation = self.auth.acl.generation();
        }
        let routed = if self.in_pubsub_context() {
            route_subscribed(&argv)
        } else {
            route(&argv)
        };
        self.request_route = super::RequestRoute::from(&routed);
        if let Route::Script(cmd) = routed {
            return Ok(
                match self
                    .script_verdict(&user, &facts, cmd, &argv, self.auth.checked)
                    .await?
                {
                    Verdict::Allowed => Gate::Pass(argv),
                    Verdict::Denied(denial) => Gate::Done(self.deny(&argv[0], denial)),
                    Verdict::Unavailable(reply) => Gate::Done(self.unavailable(&argv[0], reply)),
                },
            );
        }
        if facts.unrestricted(&argv) {
            return Ok(Gate::Pass(argv));
        }
        // RING is not a valkey command, so DRYRUN cannot judge it: MODE and SYNC only
        // concern the connection's own writes; INFO and DEBUG need every command
        if name.eq_ignore_ascii_case(b"ring") {
            let own = argv.get(1).is_some_and(|s| {
                s.eq_ignore_ascii_case(b"mode") || s.eq_ignore_ascii_case(b"sync")
            });
            if own || facts.all_commands {
                return Ok(Gate::Pass(argv));
            }
            let denial = command_denial(b"ring");
            return Ok(Gate::Done(self.deny(&argv[0], denial)));
        }
        // unknown commands, arity errors and proxy-only option errors come before the permission check
        if matches!(&routed, Route::Reject(r) if r.reason == RejectKind::Invalid) {
            return Ok(Gate::Pass(argv));
        }
        match self.verdict(&user, &argv).await? {
            Verdict::Allowed => {}
            Verdict::Denied(denial) => return Ok(Gate::Done(self.deny(&argv[0], denial))),
            Verdict::Unavailable(reply) if self.reply_during_backend_loss(&argv, &reply) => {
                return Ok(Gate::Pass(argv));
            }
            Verdict::Unavailable(reply) => {
                return Ok(Gate::Done(self.unavailable(&argv[0], reply)));
            }
        }
        // SORT checks BY and GET itself when it runs: at EXEC inside a transaction (exec.rs). a form
        // that the proxy refuses when it is queued never gets there, and valkey's error goes first
        let refused = matches!(&routed, Route::Reject(r) if r.reason == RejectKind::ByDesign);
        if self.txn.is_none() || refused {
            match self.sort_check(&facts, &argv).await? {
                Ok(None) => {}
                Ok(Some(text)) => return Ok(Gate::Done(self.refuse(&argv[0], text))),
                Err(reply) => return Ok(Gate::Done(self.unavailable(&argv[0], reply))),
            }
        }
        Ok(Gate::Pass(argv))
    }

    fn reply_during_backend_loss(&self, argv: &[Bytes], reply: &[u8]) -> bool {
        self.txn.is_none()
            && (is_fence(reply) || matches!(reply, LOADING | crate::api::ENDED))
            && matches!(
                route(argv),
                Route::Local(LocalCmd::Client(ClientSub::Reply))
            )
    }

    pub(super) async fn script_verdict(
        &self,
        user: &Bytes,
        facts: &UserFacts,
        cmd: valkeyraft_cmd::ScriptCmd,
        argv: &[Bytes],
        generation: u64,
    ) -> Result<Verdict> {
        let denial = |reason| {
            let mut object = argv[0].to_ascii_lowercase();
            if cmd.is_subcommand() {
                object.push(b'|');
                object.extend(argv[1].to_ascii_lowercase());
            }
            Denial {
                reason,
                object: if reason == DenialReason::Command {
                    Bytes::from(object)
                } else {
                    Bytes::new()
                },
            }
        };
        if let Err(reason) = facts.script_root() {
            return Ok(Verdict::Denied(denial(reason)));
        }
        // GETDEL's key spec requires both ACCESS and DELETE; DRYRUN does not execute it
        let probe = [Bytes::from_static(b"GETDEL"), Bytes::new()];
        let verdict = self.verdict(user, &probe).await?;
        if self.auth.acl.generation() != generation {
            return Ok(Verdict::Unavailable(Bytes::from_static(LOADING)));
        }
        Ok(match verdict {
            Verdict::Denied(_) => Verdict::Denied(denial(DenialReason::Key)),
            allowed_or_unavailable => allowed_or_unavailable,
        })
    }

    /// the error of SORT or SORT_RO with a BY pattern or GET for a user without valkey's full key
    /// access: no selector of the user or of its roles both allows this SORT as it is, in the
    /// connection's db and with its keys, and reads every key (probe S1, valkey's
    /// ACLUserCheckCmdWithUnrestrictedKeyAccess). Err with the reply when a role cannot be read now
    pub(super) async fn sort_check(
        &self,
        facts: &UserFacts,
        argv: &[Bytes],
    ) -> Result<Result<Option<&'static str>, Bytes>> {
        if !argv[0].eq_ignore_ascii_case(b"sort") && !argv[0].eq_ignore_ascii_case(b"sort_ro") {
            return Ok(Ok(None));
        }
        let Some(text) = sort_denial(argv) else {
            return Ok(Ok(None));
        };
        let sole = facts.selectors.len() == 1 && facts.roles.is_empty();
        let sorts = |s: &Selector| s.sorts_every_key(self.db, argv, sole);
        if facts.selectors.iter().any(sorts) {
            return Ok(Ok(None));
        }
        for role in &facts.roles {
            let argv = vec![
                Bytes::from_static(b"ACL"),
                Bytes::from_static(b"GETROLE"),
                role.clone(),
            ];
            let reply = self.acl_read(argv, false).await?;
            match Selector::of_role(&reply) {
                Some(selectors) if selectors.iter().any(sorts) => return Ok(Ok(None)),
                Some(_) => {}
                None if reply.first() == Some(&b'-') => return Ok(Err(reply)),
                None => return Ok(Err(Bytes::from_static(LOADING))),
            }
        }
        Ok(Ok(Some(text)))
    }

    /// ACL DRYRUN of a client command for `user` in the connection's db
    pub(super) async fn verdict(&self, user: &Bytes, argv: &[Bytes]) -> Result<Verdict> {
        let mut check = vec![
            Bytes::from_static(b"ACL"),
            Bytes::from_static(b"DRYRUN"),
            backend_user(user),
        ];
        // the verdict does not depend on secrets: they do not travel to the backend
        check.extend(redact(argv));
        let reply = self.acl_read(check, false).await?;
        if &reply[..] == b"+OK\r\n" {
            return Ok(Verdict::Allowed);
        }
        let denial = match parse_bulk(&reply) {
            Some(text) => dryrun_denial(text),
            None if reply.starts_with(b"-LOADING") || reply.starts_with(b"-CLUSTERDOWN") => {
                return Ok(Verdict::Unavailable(reply));
            }
            None if reply.starts_with(b"-ERR User ") && reply.ends_with(b" not found\r\n") => {
                return Err(self.user_deleted());
            }
            None => None,
        };
        Ok(Verdict::Denied(
            denial.unwrap_or_else(|| command_denial(&argv[0])),
        ))
    }

    fn deny(&mut self, name: &[u8], denial: Denial) -> Response {
        let text = noperm(&self.auth.user, &denial);
        self.log_denial(
            denial.reason.as_str(),
            denial.object,
            self.auth.user.clone(),
        );
        self.refuse(name, &text)
    }

    /// an entry of this node's ACL LOG, in the context of the connection
    pub(super) fn log_denial(&self, reason: &'static str, object: Bytes, user: Bytes) {
        let context = if self.txn.is_some() {
            "multi"
        } else {
            "toplevel"
        };
        self.auth
            .acl
            .deny(reason, context, object, user, self.client_info());
    }

    /// the client-info field of an ACL LOG entry; the client name is cut like the other fields a
    /// client chooses
    pub(super) fn client_info(&self) -> String {
        let name = &self.name[..self.name.len().min(LOG_FIELD_MAX)];
        format!(
            "id={} addr={} laddr={} name={} db={} user={} resp={}",
            self.id,
            self.peer,
            self.local_addr,
            String::from_utf8_lossy(name),
            self.db,
            String::from_utf8_lossy(&self.auth.user),
            if self.resp3 { 3 } else { 2 },
        )
    }

    /// AUTH [user] password outside MULTI
    async fn auth_command(&mut self, argv: &[Bytes]) -> Result<Bytes> {
        let signed_in = self.authenticate(argv, None).await?;
        Ok(signed_in.map_or_else(|refused| refused, |()| OK))
    }

    /// AUTH [user] password, or the AUTH option of a HELLO that stands at `option`, outside MULTI; Err
    /// holds the refusal
    async fn authenticate(
        &mut self,
        argv: &[Bytes],
        option: Option<usize>,
    ) -> Result<Result<(), Bytes>> {
        loop {
            let checked = self.check_point();
            let outcome = match option {
                Some(at) => self.sign_in(argv[at + 1].clone(), &argv[at + 2]).await?,
                None => self.auth_outcome(argv).await?,
            };
            let refused = match outcome {
                SignIn::Accepted(user) => match self.change_user(user, checked).await? {
                    Ok(true) => return Ok(Ok(())),
                    Ok(false) => continue,
                    Err(unavailable) => return Ok(Err(unavailable)),
                },
                SignIn::Wrong(user) => {
                    self.log_denial("auth", argv[0].clone(), user);
                    error(WRONGPASS)
                }
                SignIn::Unavailable(reply) => return Ok(Err(reply)),
                SignIn::NoPassword(reply) | SignIn::Reply(reply) => reply,
            };
            self.auth.acl.metrics.auth_failures.add(1);
            return Ok(Err(refused));
        }
    }

    /// taken before a password check
    pub(super) fn check_point(&self) -> CheckPoint {
        CheckPoint {
            generation: self.auth.acl.generation(),
            epoch: self.auth.acl.deletion_epoch(),
        }
    }

    /// signs the connection in as `user`. its subscriptions change their owner with it, in a store
    /// turn: the password check has seen every ACL write applied before the turn, and every later one
    /// judges them as this user's (B6). false: an ACL write was applied since the check, and nothing is
    /// changed
    pub(super) async fn change_user(
        &mut self,
        user: Bytes,
        checked: CheckPoint,
    ) -> Result<Result<bool, Bytes>> {
        let mut turn = None;
        if self.subscribed() {
            let fence = |reply| Request::Fence {
                open: None,
                script: None,
                reply,
            };
            match self.request(fence).await? {
                Ok(fence) => turn = Some(fence),
                Err(refused) => return Ok(Err(refused)),
            }
            if self.auth.acl.generation() != checked.generation {
                return Ok(Ok(false));
            }
        }
        self.pause_monitor_for_user(&user).await;
        // nothing waits from here on. the password was that of a user of before
        self.goes_on()?;
        if let Some(pin) = &self.pubsub.pin {
            pin.subscription().set_user(&user);
        }
        self.auth.become_user(user, checked.epoch);
        drop(turn);
        Ok(Ok(true))
    }

    /// the verdict on AUTH [user] password; changes nothing
    pub(super) async fn auth_outcome(&self, argv: &[Bytes]) -> Result<SignIn> {
        if let Route::Reject(reject) = route(argv) {
            return Ok(SignIn::Reply(error(&reject.message)));
        }
        let (user, password) = match argv {
            [_, password] => (DEFAULT_USER, password),
            [_, user, password] => (user.clone(), password),
            _ => return Ok(SignIn::Reply(error("ERR syntax error"))),
        };
        if argv.len() == 2 {
            match self.getuser(&DEFAULT_USER, true).await?.0 {
                Lookup::Found(f) if f.nopass => {
                    return Ok(SignIn::NoPassword(error(AUTH_WITHOUT_PASSWORD)));
                }
                Lookup::Unavailable(reply) => return Ok(SignIn::Unavailable(reply)),
                Lookup::Found(_) | Lookup::Missing => {}
            }
        }
        self.sign_in(user, password).await
    }

    /// checks a password against the backend, with the node's admission; changes nothing
    pub(super) async fn sign_in(&self, user: Bytes, password: &[u8]) -> Result<SignIn> {
        // a backend that is not online can lack the client users (rebuild, restart), and one that
        // is not ready can hold an ACL behind the decided log. the name is the client's choice,
        // so the lookup is not cached
        let reopens = self.auth.acl.reopens();
        if let Lookup::Unavailable(reply) = self.getuser(&user, true).await?.0 {
            return Ok(SignIn::Unavailable(reply));
        }
        let checked = self
            .auth
            .acl
            .check_password(&backend_user(&user), password)
            .await;
        // a no is as old as a yes: it is neither logged nor told
        self.goes_on()?;
        // a check that met a backend being rebuilt or reopened proves nothing: the ACL read
        // after it is served once the store is done, and the count of opens tells whether one ran
        if matches!(checked, Ok(true)) {
            match self.getuser(&user, true).await?.0 {
                Lookup::Found(_) if self.auth.acl.reopens() == reopens => {}
                Lookup::Unavailable(reply) => return Ok(SignIn::Unavailable(reply)),
                _ => return Ok(SignIn::Unavailable(Bytes::from_static(LOADING))),
            }
        }
        Ok(SignIn::checked(user, checked))
    }

    /// HELLO [protover [AUTH user password] [SETNAME name]] outside MULTI: valkey checks the version
    /// and the options first, then AUTH, then whether the connection is authenticated
    async fn hello_auth(&mut self, mut argv: Vec<Bytes>) -> Result<Gate> {
        let Some(auth) = hello_auth_options(&argv) else {
            // the HELLO handler reports the error and changes nothing
            return Ok(Gate::Pass(argv));
        };
        if let Some(&at) = auth.last()
            && let Err(refused) = self.authenticate(&argv, Some(at)).await?
        {
            return Ok(Gate::Done(Response::Reply(refused)));
        }
        for &at in auth.iter().rev() {
            argv.drain(at..at + 3);
        }
        match self.signed_in().await? {
            Ok(true) => Ok(Gate::Pass(argv)),
            Ok(false) => Ok(Gate::Done(Response::Reply(error(NOAUTH_HELLO)))),
            Err(reply) => Ok(Gate::Done(Response::Reply(reply))),
        }
    }

    /// whether the connection's user is gone after an ACL change; valkey closes the connections of
    /// a deleted user (probe D4, case 6)
    pub(super) async fn user_removed(&mut self) -> bool {
        let user = self.auth.user.clone();
        self.clients.is_over()
            || self.auth.authenticated
                && (self.auth.acl.deleted_since(&user, self.auth.epoch)
                    || matches!(self.facts(&user).await, Ok(Lookup::Missing)))
    }

    /// the facts of the authenticated user for the script rule (decisions B3), as of the permission
    /// check of the current command
    #[allow(dead_code)] // wired by the scripts unit (s1)
    pub(super) fn user_permissions(&self) -> UserPermissions {
        let facts = self
            .auth
            .acl
            .cached(self.auth.acl.generation(), &self.auth.user)
            .flatten()
            .filter(|_| self.auth.authenticated)
            .unwrap_or_default();
        UserPermissions {
            name: self.auth.user.clone(),
            all_commands: facts.all_commands,
            all_keys: facts.all_keys,
            all_channels: facts.all_channels,
            all_dbs: facts.all_dbs,
        }
    }

    /// an ACL subcommand outside MULTI
    pub(super) async fn acl(&mut self, sub: AclSub, argv: Vec<Bytes>) -> Result<Response> {
        let reply = match sub {
            AclSub::Log => self.acl_log(&argv[1], &argv[2..]),
            _ => {
                self.acl_reply(sub, &argv, &self.auth.user, CLIENT_REPLY_BUDGET)
                    .await?
            }
        };
        Ok(Response::Reply(reply))
    }

    /// the ACL subcommands the proxy answers, but ACL LOG: WHOAMI (as `user`) itself, DIGEST over the
    /// client view of ACL LIST, the reads from the backend ACL with client user names mapped to
    /// `vr:` and back
    pub(super) async fn acl_reply(
        &self,
        sub: AclSub,
        argv: &[Bytes],
        user: &Bytes,
        limit: usize,
    ) -> Result<Bytes> {
        let too_large = || Bytes::from_static(LOCAL_REPLY_TOO_LARGE);
        Ok(match sub {
            AclSub::WhoAmI if bulk_encoded_len(user.len()) > limit => too_large(),
            AclSub::WhoAmI => bulk(user),
            AclSub::Log => unreachable!("ACL LOG changes the session's view of the log"),
            AclSub::GetUser => {
                let user = backend_user(&argv[2]);
                self.backend_read(vec![argv[0].clone(), argv[1].clone(), user], self.resp3)
                    .await?
            }
            AclSub::DryRun => {
                // the answer is the same without the secrets (redact), and the backend logs what it is given
                let mut mapped = redact(argv);
                mapped[2] = backend_user(&argv[2]);
                // valkey's error names a command that it does not know
                mapped[3] = argv[3].clone();
                let reply = self.backend_read(mapped, self.resp3).await?;
                if reply.len() > limit {
                    return Ok(too_large());
                }
                unmap_user(&reply, &argv[2])
            }
            AclSub::List | AclSub::Users => {
                let reply = self.backend_read(argv.to_vec(), false).await?;
                if reply.len() > limit {
                    return Ok(too_large());
                }
                client_lines(&reply, sub == AclSub::List).map_or(reply, |lines| array(&lines))
            }
            AclSub::Digest => {
                if bulk_encoded_len(64) > limit {
                    return Ok(too_large());
                }
                let list = vec![Bytes::from_static(b"ACL"), Bytes::from_static(b"LIST")];
                let reply = self.backend_read(list, false).await?;
                client_lines(&reply, true).map_or(reply, |lines| bulk(digest(&lines).as_bytes()))
            }
            AclSub::GetRole => {
                let reply = self.backend_read(argv.to_vec(), false).await?;
                if reply.len() > limit {
                    return Ok(too_large());
                }
                role_reply(&reply, self.resp3).unwrap_or(reply)
            }
            AclSub::Cat | AclSub::GenPass | AclSub::Help | AclSub::Roles => {
                self.backend_read(argv.to_vec(), self.resp3).await?
            }
        })
    }

    pub(super) fn acl_log(&self, sub: &[u8], args: &[Bytes]) -> Bytes {
        match args {
            [arg] if arg.eq_ignore_ascii_case(b"reset") => {
                self.auth.acl.reset_log();
                OK
            }
            args => match log_count(sub, args) {
                Ok(count) => self.auth.acl.log_reply(count, self.resp3),
                Err(reply) => reply,
            },
        }
    }
}

/// these ACL replies are built or translated by the proxy. The other reads pass through.
pub(super) fn acl_reply_is_local(sub: AclSub) -> bool {
    matches!(
        sub,
        AclSub::WhoAmI
            | AclSub::DryRun
            | AclSub::List
            | AclSub::Users
            | AclSub::Digest
            | AclSub::GetRole
    )
}

/// how many entries ACL LOG [count] shows (not RESET): 10 by default, the count read with valkey's
/// string2l (`+1` and `01` are no integers), none for a negative count; `sub` is the
/// subcommand as the client typed it, which valkey quotes in the arity error
pub(super) fn log_count(sub: &[u8], args: &[Bytes]) -> Result<usize, Bytes> {
    match args {
        [] => Ok(10),
        [count] => parse_i64(count)
            .map(|n| usize::try_from(n).unwrap_or(0))
            .ok_or_else(|| error("ERR value is not an integer or out of range")),
        _ => Err(error(&format!(
            "ERR unknown subcommand or wrong number of arguments for '{}'. Try ACL HELP.",
            String::from_utf8_lossy(sub)
        ))),
    }
}

/// the positions of the AUTH options of a valid HELLO, in valkey's option loop; None when the
/// HELLO handler must report an error (version, option syntax, client name)
pub(super) fn hello_auth_options(argv: &[Bytes]) -> Option<Vec<usize>> {
    if !argv
        .get(1)
        .is_none_or(|v| v.as_ref() == b"2" || v.as_ref() == b"3")
    {
        return None;
    }
    let mut auth = Vec::new();
    let mut j = 2;
    while j < argv.len() {
        let more = argv.len() - 1 - j;
        if argv[j].eq_ignore_ascii_case(b"auth") && more >= 2 {
            auth.push(j);
            j += 3;
        } else if argv[j].eq_ignore_ascii_case(b"setname")
            && more >= 1
            && client_name_error(&argv[j + 1]).is_none()
        {
            j += 2;
        } else {
            return None;
        }
    }
    Some(auth)
}

pub(super) fn command_denial(name: &[u8]) -> Denial {
    Denial {
        reason: DenialReason::Command,
        object: Bytes::from(name.to_ascii_lowercase()),
    }
}

fn array(lines: &[Vec<u8>]) -> Bytes {
    let mut buf = BytesMut::new();
    encode::array_header(&mut buf, lines.len());
    for line in lines {
        encode::bulk(&mut buf, line);
    }
    buf.freeze()
}

/// the client view of ACL LIST (`role` lines and client users without `vr:`) or of ACL USERS
/// (client user names); None for a reply that is not an array of bulk strings (an error passes
/// through)
fn client_lines(reply: &[u8], list: bool) -> Option<Vec<Vec<u8>>> {
    let mut lines = Vec::new();
    for item in split_array(reply).ok()? {
        let text = parse_bulk(item)?;
        if list {
            if text.starts_with(b"role ") {
                lines.push(text.to_vec());
            } else if let Some(rest) = text.strip_prefix(b"user ").and_then(client_user) {
                lines.push([b"user ".as_slice(), rest].concat());
            }
        } else if let Some(name) = client_user(text) {
            lines.push(name.to_vec());
        }
    }
    Some(lines)
}

/// a RESP2 ACL GETROLE reply in the client's protocol, its `users` without `vr:`; None for a reply
/// of another shape (nil and errors pass through)
fn role_reply(reply: &[u8], resp3: bool) -> Option<Bytes> {
    let fields = split_array(reply).ok()?;
    let (pairs, []) = fields.as_chunks::<2>() else {
        return None;
    };
    let mut buf = BytesMut::new();
    encode::map_header(&mut buf, pairs.len(), resp3);
    for [field, value] in pairs {
        buf.extend_from_slice(field);
        match parse_bulk(field)? {
            b"users" => {
                let mut users = Vec::new();
                for user in split_array(value).ok()? {
                    users.extend(client_user(parse_bulk(user)?).map(<[u8]>::to_vec));
                }
                buf.extend_from_slice(&array(&users));
            }
            b"selectors" => {
                let selectors = split_array(value).ok()?;
                encode::array_header(&mut buf, selectors.len());
                for selector in selectors {
                    let items = split_array(selector).ok()?;
                    encode::map_header(&mut buf, items.len() / 2, resp3);
                    items.iter().for_each(|item| buf.extend_from_slice(item));
                }
            }
            _ => buf.extend_from_slice(value),
        }
    }
    Some(buf.freeze())
}

/// the reply of ACL DRYRUN with the backend name of `user` shown as the client's
fn unmap_user(reply: &Bytes, user: &[u8]) -> Bytes {
    let backend = backend_user(user);
    let replace = |text: &[u8]| -> Option<Vec<u8>> {
        let at = text.windows(backend.len()).position(|w| w == backend)?;
        Some([&text[..at], user, &text[at + backend.len()..]].concat())
    };
    if let Some(text) = parse_bulk(reply)
        && let Some(text) = replace(text)
    {
        return bulk(&text);
    }
    if reply.first() == Some(&b'-')
        && let Some(text) = replace(reply)
    {
        return Bytes::from(text);
    }
    reply.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn repeated_backend_check_failures_log_once() {
        // isolate the site and the process counter from other tests
        const CHILD: &str = "VR_CHECK_LOG_CHILD";
        if std::env::var_os(CHILD).is_some() {
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(std::io::stderr)
                .init();
            let check = || {
                let failure = std::io::Error::other("backend unavailable");
                let reply = SignIn::checked(DEFAULT_USER, Err(failure.into()));
                assert!(matches!(reply, SignIn::Unavailable(bytes) if bytes == LOADING));
            };
            for _ in 0..100 {
                check();
            }
            assert_eq!(crate::log::counts().0, 99);
            tokio::time::advance(std::time::Duration::from_secs(10)).await;
            check();
            return;
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .env(CHILD, "1")
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--nocapture",
            ])
            .output()
            .unwrap();
        let text = String::from_utf8(child.stderr).unwrap();
        assert!(child.status.success(), "{text}");
        let mut lines = text
            .lines()
            .filter(|l| l.contains("password check on the backend failed"));
        assert!(lines.next().unwrap().contains("suppressed=0"));
        assert!(lines.next().unwrap().contains("suppressed=99"));
        assert!(lines.next().is_none());
    }

    fn strs(items: &[&str]) -> Bytes {
        let mut buf = BytesMut::new();
        encode::array_header(&mut buf, items.len());
        for i in items {
            encode::bulk(&mut buf, i.as_bytes());
        }
        buf.freeze()
    }

    fn session(acl: Arc<Acl>) -> Session {
        let (clients, _) = crate::api::clients(1);
        let addr = "127.0.0.1:1".parse().unwrap();
        let hints = Arc::new(valkeyraft_backend::Hints::new(""));
        Session::new(clients, Default::default(), 1, addr, addr, acl, None, hints)
    }

    #[test]
    fn script_facts_are_those_of_the_authenticated_user_or_none() {
        let acl = Arc::new(Acl::open());
        let mut s = session(acl.clone());
        let none = |name: &'static [u8]| UserPermissions {
            name: Bytes::from_static(name),
            ..UserPermissions::default()
        };
        assert_eq!(s.user_permissions(), none(b"default"), "not authenticated");
        s.auth.authenticated = true;
        let all = UserPermissions {
            name: DEFAULT_USER,
            all_commands: true,
            all_keys: true,
            all_channels: true,
            all_dbs: true,
        };
        assert_eq!(s.user_permissions(), all);
        acl.changed();
        assert_eq!(
            s.user_permissions(),
            none(b"default"),
            "unknown after a change"
        );

        s.auth.user = Bytes::from_static(b"alice");
        let restricted = UserFacts {
            on: true,
            all_keys: true,
            all_channels: true,
            ..UserFacts::default()
        };
        acl.remember(acl.generation(), s.auth.user.clone(), Some(restricted));
        let alice = UserPermissions {
            all_keys: true,
            all_channels: true,
            ..none(b"alice")
        };
        assert_eq!(s.user_permissions(), alice);
        acl.remember(acl.generation(), s.auth.user.clone(), None);
        assert_eq!(s.user_permissions(), none(b"alice"), "deleted");
    }

    #[test]
    fn acl_list_and_users_show_client_users_only() {
        let list = strs(&[
            "role reader ~r* resetchannels -@all +get",
            "user default on nopass ~* &* +@all",
            "user vr:alice on #ab ~k* resetchannels -@all +get role=reader",
            "user vr:default on nopass ~* &* +@all",
        ]);
        let lines = |l: &[&str]| l.iter().map(|s| s.as_bytes().to_vec()).collect::<Vec<_>>();
        assert_eq!(
            client_lines(&list, true).unwrap(),
            lines(&[
                "role reader ~r* resetchannels -@all +get",
                "user alice on #ab ~k* resetchannels -@all +get role=reader",
                "user default on nopass ~* &* +@all"
            ])
        );
        let users = strs(&["default", "vr:alice", "vr:default"]);
        assert_eq!(
            client_lines(&users, false).unwrap(),
            lines(&["alice", "default"])
        );
        assert_eq!(client_lines(b"-LOADING x\r\n", true), None);
    }

    #[test]
    fn dryrun_replies_name_the_client_user() {
        let mut denied = BytesMut::new();
        encode::bulk(
            &mut denied,
            b"User vr:alice has no permissions to run the 'del' command",
        );
        assert_eq!(
            unmap_user(&denied.freeze(), b"alice"),
            bulk(b"User alice has no permissions to run the 'del' command")
        );
        assert_eq!(
            unmap_user(
                &Bytes::from_static(b"-ERR User 'vr:bob' not found\r\n"),
                b"bob"
            ),
            Bytes::from_static(b"-ERR User 'bob' not found\r\n")
        );
        let ok = Bytes::from_static(b"+OK\r\n");
        assert_eq!(unmap_user(&ok, b"alice"), ok);
    }
}
