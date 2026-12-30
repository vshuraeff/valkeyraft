//! translation of CLIENT TRACKING options and results between proxy and backend client ids (B5).

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use anyhow::{Context, Result};
use bytes::{Bytes, BytesMut};
use valkeyraft_cmd::{Route, parse_i64, read_keys, route_queued};
use valkeyraft_resp::{encode, frame_len, parse_bulk};

use super::auth::Gate;
use super::{CLIENT_REPLY_BUDGET, LOCAL_REPLY_TOO_LARGE, OK, Response, Session, error};
use crate::api::{REDIRECT_MISSING, Request};
use crate::pinned::{CacheRecipient, Redirect, Registration};

const MAX_PREFIXES: usize = 1024;

#[derive(Default)]
pub(super) struct State {
    pub(super) mode: Option<CacheMode>,
    pub(super) caching: bool,
    prefixes: usize,
    empty_prefix: bool,
    remembered: bool,
    pub(super) cache_reset: bool,
    pub(super) after_reply: Option<CacheRecipient>,
    pub(super) pending_read: Option<PendingRead>,
}

pub(super) struct PendingRead {
    pub(super) admission: Arc<OnceLock<u64>>,
    pub(super) recipient: CacheRecipient,
}

impl State {
    pub(super) fn cache_command(&self) -> Option<&'static str> {
        self.mode?.caching_hint(self.caching).map(|(arg, _)| arg)
    }

    pub(super) fn accept_caching(&self, value: &[u8]) -> Result<(), Bytes> {
        self.mode.unwrap_or_default().caching(value)
    }

    pub(super) fn unpinned(&mut self) {
        self.cache_reset |= std::mem::take(&mut self.remembered);
    }
}

/// the options that matter to the proxy as well as the backend
#[derive(Default)]
struct Options {
    on: bool,
    mode: CacheMode,
    redirect: Option<(usize, i64)>,
    prefixes: usize,
    empty_prefix: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum CacheMode {
    #[default]
    Standard,
    Broadcast,
    OptIn,
    OptOut,
}

impl CacheMode {
    fn caching_hint(self, caching: bool) -> Option<(&'static str, &'static [u8])> {
        match (self, caching) {
            (Self::OptIn, true) => Some(("YES", b"caching-yes")),
            (Self::OptOut, true) => Some(("NO", b"caching-no")),
            _ => None,
        }
    }

    pub(super) fn caches(self, caching: bool) -> bool {
        self == Self::Broadcast || self.tracks(caching)
    }

    fn tracks(self, caching: bool) -> bool {
        match self {
            Self::Standard => true,
            Self::Broadcast => false,
            Self::OptIn => caching,
            Self::OptOut => !caching,
        }
    }

    pub(super) fn caching(self, value: &[u8]) -> Result<(), Bytes> {
        if !matches!(self, Self::OptIn | Self::OptOut) {
            return Err(error(
                "ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled",
            ));
        }
        if value.eq_ignore_ascii_case(b"yes") {
            if self != Self::OptIn {
                return Err(error(
                    "ERR CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.",
                ));
            }
        } else if value.eq_ignore_ascii_case(b"no") {
            if self != Self::OptOut {
                return Err(error(
                    "ERR CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.",
                ));
            }
        } else {
            return Err(error("ERR syntax error"));
        }
        Ok(())
    }
}

impl Options {
    /// check options that can be refused without taking a pinned or store turn.
    /// the native client checks prefix overlap and runs the accepted change.
    fn parse(
        argv: &[Bytes],
        previous: Option<CacheMode>,
        mut target_exists: impl FnMut(i64) -> bool,
    ) -> Result<Self, Bytes> {
        let mut options = Self {
            on: argv[2].eq_ignore_ascii_case(b"on"),
            ..Self::default()
        };
        let (mut bcast, mut optin, mut optout) = (false, false, false);
        let mut args = argv.iter().enumerate().skip(3);
        while let Some((_, arg)) = args.next() {
            if arg.eq_ignore_ascii_case(b"noloop") {
                return Err(error("ERR NOLOOP is not supported"));
            }
            if arg.eq_ignore_ascii_case(b"bcast") {
                bcast = true;
            } else if arg.eq_ignore_ascii_case(b"redirect") {
                if options.redirect.is_some() {
                    return Err(error(
                        "ERR A client can only redirect to a single other client",
                    ));
                }
                let (at, id) = args.next().ok_or_else(|| error("ERR syntax error"))?;
                let proxy_id = parse_i64(id)
                    .ok_or_else(|| error("ERR value is not an integer or out of range"))?;
                if !target_exists(proxy_id) {
                    return Err(Bytes::from_static(REDIRECT_MISSING));
                }
                options.redirect = Some((at, proxy_id));
            } else if arg.eq_ignore_ascii_case(b"prefix") {
                let (_, prefix) = args.next().ok_or_else(|| error("ERR syntax error"))?;
                options.prefixes += 1;
                options.empty_prefix |= prefix.is_empty();
            } else if arg.eq_ignore_ascii_case(b"optin") {
                optin = true;
            } else if arg.eq_ignore_ascii_case(b"optout") {
                optout = true;
            } else {
                return Err(error("ERR syntax error"));
            }
        }
        if !options.on {
            return if argv[2].eq_ignore_ascii_case(b"off") {
                Ok(options)
            } else {
                Err(error("ERR syntax error"))
            };
        }
        if !bcast && options.prefixes > 0 {
            return Err(error("ERR PREFIX option requires BCAST mode to be enabled"));
        }
        if previous.is_some_and(|mode| (mode == CacheMode::Broadcast) != bcast) {
            return Err(error(
                "ERR You can't switch BCAST mode on/off before disabling tracking for this client, and then re-enabling it with a different mode.",
            ));
        }
        if bcast && (optin || optout) {
            return Err(error("ERR OPTIN and OPTOUT are not compatible with BCAST"));
        }
        if optin && optout {
            return Err(error(
                "ERR You can't specify both OPTIN mode and OPTOUT mode",
            ));
        }
        if (optin && previous == Some(CacheMode::OptOut))
            || (optout && previous == Some(CacheMode::OptIn))
        {
            return Err(error(
                "ERR You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, and then re-enabling it with a different mode.",
            ));
        }
        options.mode = if bcast {
            CacheMode::Broadcast
        } else if optin {
            CacheMode::OptIn
        } else if optout {
            CacheMode::OptOut
        } else {
            CacheMode::Standard
        };
        Ok(options)
    }

    fn added_prefixes(&self, previous_empty: bool) -> usize {
        if self.on && self.mode == CacheMode::Broadcast && self.prefixes == 0 {
            usize::from(!previous_empty)
        } else {
            self.prefixes
        }
    }
}

pub(super) enum ExecElement<'a> {
    Cache,
    Backend(&'a [Bytes]),
    KeyedScript,
}

// valkey treats PFCOUNT as readonly for tracking, but its single-key form can
// update the cardinality stored in the key, so the proxy orders it through apply.
fn ordered_tracking_read(argv: &[Bytes]) -> bool {
    argv[0].eq_ignore_ascii_case(b"pfcount")
}

pub(super) fn cacheable_backend_read(argv: &[Bytes]) -> bool {
    (matches!(route_queued(argv), Route::Read) || ordered_tracking_read(argv))
        && !read_keys(argv).is_empty()
}

/// the ACL-approved read keys to register on the pin in the store's apply turn.
/// the store repeats the registration after apply because reaping or a successful write can
/// consume it before the transaction's last read. this can cause extra later invalidations.
/// a keyed script computes its actual read set at runtime.
pub(super) fn exec_keys<'a>(
    mode: CacheMode,
    mut caching: bool,
    elements: impl IntoIterator<Item = ExecElement<'a>>,
) -> Option<Vec<Bytes>> {
    let mut keys = BTreeSet::new();
    for element in elements {
        let argv = match element {
            ExecElement::Cache => {
                caching = true;
                continue;
            }
            ExecElement::Backend(argv) if mode.tracks(caching) => argv,
            ExecElement::KeyedScript if mode.tracks(caching) => return None,
            ExecElement::Backend(_) | ExecElement::KeyedScript => continue,
        };
        if matches!(route_queued(argv), Route::Read) || ordered_tracking_read(argv) {
            keys.extend(read_keys(argv));
        }
    }
    Some(keys.into_iter().collect())
}

/// replace the REDIRECT field and insert the proxy's CACHING flag in TRACKINGINFO
pub(super) fn tracking_info(
    reply: Bytes,
    redirect: i64,
    caching: Option<&'static [u8]>,
    redirect_broken: bool,
) -> Option<Bytes> {
    if (redirect <= 0 && caching.is_none() && !redirect_broken) || reply.first() == Some(&b'-') {
        return Some(reply);
    }
    let header = [b"%3\r\n", b"*6\r\n"]
        .into_iter()
        .find(|header| reply.starts_with(*header))?;
    let mut pos = header.len();
    let mut out = BytesMut::new();
    out.extend_from_slice(header);
    for _ in 0..3 {
        let key_end = pos + frame_len(&reply[pos..]).ok()??;
        let val_end = key_end + frame_len(&reply[key_end..]).ok()??;
        out.extend_from_slice(&reply[pos..key_end]);
        let value = &reply[key_end..val_end];
        match parse_bulk(&reply[pos..key_end]) {
            Some(b"redirect") if redirect > 0 => encode::integer(&mut out, redirect),
            Some(b"flags") if caching.is_some() || redirect_broken => {
                let end = value.windows(2).position(|bytes| bytes == b"\r\n")?;
                let count = parse_i64(&value[1..end])?;
                let flags = &value[end + 2..];
                let broken = b"$15\r\nbroken_redirect\r\n";
                let native = flags.strip_suffix(broken);
                let append_broken = redirect_broken && native.is_none();
                let count = count + i64::from(caching.is_some()) + i64::from(append_broken);
                out.extend_from_slice(format!("{}{count}\r\n", value[0] as char).as_bytes());
                out.extend_from_slice(native.unwrap_or(flags));
                if let Some(flag) = caching {
                    encode::bulk(&mut out, flag);
                }
                if append_broken || native.is_some() {
                    out.extend_from_slice(broken);
                }
            }
            _ => out.extend_from_slice(value),
        }
        pos = val_end;
    }
    Some(out.freeze())
}

impl Session {
    pub(super) fn track_reply(&mut self, generation: Option<u64>) {
        self.tracking.pending_read = self.pending_read(generation);
    }

    pub(super) fn pending_read(&self, generation: Option<u64>) -> Option<PendingRead> {
        let recipient = self
            .pubsub
            .pin
            .as_ref()
            .and_then(|pin| pin.subscription().cache_recipient());
        recipient.map(|recipient| {
            let admission = Arc::new(generation.map(OnceLock::from).unwrap_or_default());
            PendingRead {
                admission,
                recipient,
            }
        })
    }

    pub(super) fn ordered_read_registration(&mut self, argv: &[Bytes]) -> Option<Registration> {
        let mode = self.tracking.mode?;
        if !ordered_tracking_read(argv) || !mode.caches(self.tracking.caching) {
            return None;
        }
        self.track_reply(None);
        let pin = self.pubsub.pin.as_ref()?;
        (mode != CacheMode::Broadcast).then(|| {
            pin.registration(self.db, read_keys(argv), mode == CacheMode::OptIn)
                .after_apply_only()
        })
    }

    pub(super) async fn tracking_command(&mut self, argv: Vec<Bytes>) -> Result<Response> {
        let sub = &argv[1];
        if sub.eq_ignore_ascii_case(b"caching") {
            return Ok(Response::Reply(
                match self.tracking.accept_caching(&argv[2]) {
                    Ok(()) => {
                        self.tracking.caching = true;
                        OK
                    }
                    Err(reply) => reply,
                },
            ));
        }
        if sub.eq_ignore_ascii_case(b"getredir") {
            return Ok(Response::Reply(self.getredir()));
        }
        if sub.eq_ignore_ascii_case(b"trackinginfo") {
            let broken = self
                .pubsub
                .pin
                .as_ref()
                .is_some_and(|pin| pin.subscription().redirect_broken());
            let reply = match self.snapshot_tracking(argv, false).await? {
                Ok(reply) => self.describe_tracking(
                    reply,
                    self.tracking.caching,
                    CLIENT_REPLY_BUDGET,
                    broken,
                )?,
                Err(reply) => return Ok(Response::Reply(reply)),
            };
            return Ok(Response::Reply(reply));
        }
        self.set_tracking(argv).await
    }

    pub(super) async fn snapshot_tracking(
        &mut self,
        argv: Vec<Bytes>,
        quiet: bool,
    ) -> Result<Result<Bytes, Bytes>> {
        if self.tracking.mode.is_none() {
            return Ok(Ok(self.tracking_disabled()));
        }
        let fence = match self
            .request(|reply| Request::Fence {
                open: None,
                script: None,
                reply,
            })
            .await?
        {
            Ok(fence) => fence,
            Err(reply) => return Ok(Err(reply)),
        };
        let pin = self
            .pubsub
            .pin
            .as_ref()
            .context("tracking client without its pin")?;
        let reply = pin.control(argv, quiet, fence.deadline).await?;
        Ok(Ok(reply))
    }

    pub(super) fn tracking_disabled(&self) -> Bytes {
        if self.resp3 {
            Bytes::from_static(b"%3\r\n$5\r\nflags\r\n~1\r\n$3\r\noff\r\n$8\r\nredirect\r\n:-1\r\n$8\r\nprefixes\r\n*0\r\n")
        } else {
            Bytes::from_static(b"*6\r\n$5\r\nflags\r\n*1\r\n$3\r\noff\r\n$8\r\nredirect\r\n:-1\r\n$8\r\nprefixes\r\n*0\r\n")
        }
    }

    pub(super) fn describe_tracking(
        &self,
        reply: Bytes,
        caching: bool,
        limit: usize,
        broken: bool,
    ) -> Result<Bytes> {
        let flag = self
            .tracking
            .mode
            .and_then(|mode| mode.caching_hint(caching))
            .map(|(_, flag)| flag);
        // at most two short flags, a digit in the aggregate header and a signed client id.
        let redirect = self.output.redirect_id().unwrap_or(0);
        let extra = if reply.first() != Some(&b'-') && (redirect > 0 || flag.is_some() || broken) {
            64
        } else {
            0
        };
        if reply.len().saturating_add(extra) > limit {
            return Ok(Bytes::from_static(LOCAL_REPLY_TOO_LARGE));
        }
        tracking_info(reply, redirect, flag, broken).context("unexpected pinned tracking info")
    }

    pub(super) fn getredir(&self) -> Bytes {
        let mut reply = BytesMut::new();
        encode::integer(&mut reply, self.redirect_id());
        reply.freeze()
    }

    pub(super) fn redirect_id(&self) -> i64 {
        if self.tracking.mode.is_some() {
            self.output.redirect_id().unwrap_or(0)
        } else {
            -1
        }
    }

    async fn set_tracking(&mut self, mut argv: Vec<Bytes>) -> Result<Response> {
        let mut destination = None;
        let options = match Options::parse(&argv, self.tracking.mode, |id| {
            destination = self.redirect_target(id);
            destination.is_some()
        }) {
            Ok(options) => options,
            Err(reply) => return Ok(Response::Reply(reply)),
        };
        if options.on
            && self.tracking.prefixes + options.added_prefixes(self.tracking.empty_prefix)
                > MAX_PREFIXES
        {
            return Ok(Response::Reply(error(
                "ERR too many CLIENT TRACKING prefixes",
            )));
        }
        // open or reuse the recipient before taking the origin's command fence.
        // neither request waits for the target's client task.
        let to_self = destination
            .as_ref()
            .is_some_and(|target| Arc::ptr_eq(target, &self.output));
        let mut redirect = if options.on
            && !to_self
            && let (Some((_, id)), Some(target)) = (options.redirect, destination)
        {
            match self
                .request(|reply| Request::Redirect {
                    target: target.clone(),
                    reply,
                })
                .await?
            {
                Ok(sink) => Some(Redirect::new(id, &target, sink)),
                Err(reply) => return Ok(Response::Reply(reply)),
            }
        } else {
            None
        };
        let mut fence = loop {
            let open = if options.on { self.pin_open() } else { None };
            let mut fence = match self
                .request(|reply| Request::Fence {
                    open,
                    script: None,
                    reply,
                })
                .await?
            {
                Ok(fence) => fence,
                Err(reply) => return Ok(Response::Reply(reply)),
            };
            if self.auth.acl().generation() == self.auth.checked {
                break fence;
            }
            if let Some(pin) = fence.pin.take() {
                pin.leave(true).await;
            }
            drop(fence);
            argv = match self.permit(argv).await? {
                Gate::Pass(argv) => argv,
                Gate::Done(response) => return Ok(response),
            };
        };
        if redirect.as_ref().is_some_and(Redirect::is_closed) {
            if let Some(pin) = fence.pin.take() {
                pin.leave(true).await;
            }
            return Ok(Response::Reply(Bytes::from_static(REDIRECT_MISSING)));
        }
        if !options.on {
            // Valkey validates OFF's optional arguments, then disables tracking.
            argv.truncate(3);
        }
        if let Some(pin) = fence.pin.take() {
            self.install_pin(pin);
        }
        let Some(pin) = self.pubsub.pin.as_ref() else {
            return Ok(Response::Reply(OK));
        };
        if let Some((at, id)) = options.redirect.filter(|_| options.on) {
            if to_self {
                redirect = Some(Redirect::on_pin(id, &self.output, pin.backend_id()));
            }
            if let Some(redirect) = &redirect {
                argv[at] = Bytes::from(redirect.backend_id.to_string());
            }
        }
        let retiring = !options.on && !self.subscribed();
        let reply = pin.control(argv, retiring, fence.deadline).await?;
        if reply == OK {
            self.tracking.mode = options.on.then_some(options.mode);
            self.tracking.caching &= options.on;
            if options.on && options.mode == CacheMode::Broadcast {
                self.tracking.prefixes += options.added_prefixes(self.tracking.empty_prefix);
                self.tracking.empty_prefix |= options.empty_prefix || options.prefixes == 0;
            } else {
                self.tracking.prefixes = 0;
                self.tracking.empty_prefix = false;
            }
            if options.on {
                self.tracking.remembered |= options.mode != CacheMode::Broadcast;
            }
            pin.subscription()
                .set_tracking(&self.auth.acl().subscribers, options.on, redirect);
            if options.on && std::mem::take(&mut self.tracking.cache_reset) {
                self.tracking.after_reply = pin.subscription().cache_recipient();
            }
        }
        drop(fence);
        if self.tracking.mode.is_none()
            && !self.subscribed()
            && let Some(pin) = self.pubsub.pin.take()
        {
            self.tracking.unpinned();
            pin.retire(Vec::new()).await;
        }
        Ok(Response::Reply(reply))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(words: &[&'static [u8]]) -> Vec<Bytes> {
        words.iter().map(|word| Bytes::from_static(word)).collect()
    }

    #[test]
    fn redirect_translation_preserves_tracking_options_and_prefixes() {
        let cmd = args(&[
            b"CLIENT",
            b"TRACKING",
            b"ON",
            b"BCAST",
            b"PREFIX",
            b"NOLOOP",
            b"REDIRECT",
            b"4",
        ]);
        let options = Options::parse(&cmd, None, |id| id == 4).unwrap();
        assert!(options.on);
        assert_eq!(options.mode, CacheMode::Broadcast);
        assert_eq!(options.redirect, Some((7, 4)));
        assert_eq!(cmd[5], b"NOLOOP".as_slice());
        let cmd = args(&[b"CLIENT", b"TRACKING", b"ON", b"NOLOOP"]);
        assert_eq!(
            Options::parse(&cmd, None, |_| false).err().unwrap(),
            b"-ERR NOLOOP is not supported\r\n".as_slice(),
        );
    }

    #[test]
    fn incompatible_tracking_options_are_checked_before_pin_allocation() {
        for (tail, previous, explanation) in [
            ([b"OPTIN".as_slice(), b"OPTOUT"], None, "specify both"),
            ([b"BCAST".as_slice(), b"OPTIN"], None, "not compatible"),
            ([b"PREFIX".as_slice(), b"short"], None, "requires BCAST"),
            (
                [b"OPTIN".as_slice(), b"OPTIN"],
                Some(CacheMode::OptOut),
                "switch OPTIN/OPTOUT",
            ),
        ] {
            let mut command = args(&[b"CLIENT", b"TRACKING", b"ON"]);
            command.extend(args(&tail));
            let reply = Options::parse(&command, previous, |_| false).err().unwrap();
            assert!(std::str::from_utf8(&reply).unwrap().contains(explanation));
        }
        let duplicate = args(&[
            b"CLIENT",
            b"TRACKING",
            b"ON",
            b"BCAST",
            b"PREFIX",
            b"x",
            b"PREFIX",
            b"x",
        ]);
        assert_eq!(
            Options::parse(&duplicate, None, |_| false)
                .unwrap()
                .added_prefixes(false),
            2
        );
    }

    #[test]
    fn tracking_info_replaces_only_the_redirect_field() {
        for raw in [
            b"%3\r\n$5\r\nflags\r\n~1\r\n$2\r\non\r\n$8\r\nredirect\r\n:98\r\n$8\r\nprefixes\r\n*0\r\n".as_slice(),
            b"*6\r\n$5\r\nflags\r\n*1\r\n$2\r\non\r\n$8\r\nredirect\r\n:98\r\n$8\r\nprefixes\r\n*0\r\n",
        ] {
            let new = tracking_info(Bytes::from_static(raw), 4, None, false).unwrap();
            assert!(new.windows(4).any(|bytes| bytes == b":4\r\n"));
            assert!(new.ends_with(b"$8\r\nprefixes\r\n*0\r\n"));
        }
    }

    #[test]
    fn exec_registration_respects_cache_mode_and_queued_controls() {
        use ExecElement::{Backend, Cache};

        let one = args(&[b"GET", b"a"]);
        let two = args(&[b"MGET", b"b", b"c", b"b"]);
        for (mode, caching, expected) in [
            (CacheMode::Standard, false, args(&[b"a", b"b", b"c"])),
            (CacheMode::OptIn, false, args(&[b"b", b"c"])),
            (CacheMode::OptIn, true, args(&[b"a", b"b", b"c"])),
            (CacheMode::OptOut, false, args(&[b"a"])),
            (CacheMode::OptOut, true, vec![]),
            (CacheMode::Broadcast, false, vec![]),
        ] {
            assert_eq!(
                exec_keys(mode, caching, [Backend(&one), Cache, Backend(&two)]),
                Some(expected),
            );
        }
        assert!(CacheMode::OptIn.caching(b"NO").is_err());
        assert!(CacheMode::OptOut.caching(b"NO").is_ok());
    }

    #[test]
    fn exec_rejects_unknown_script_reads_only_when_per_key_tracking_is_active() {
        use ExecElement::{Cache, KeyedScript};

        assert!(exec_keys(CacheMode::Standard, false, [KeyedScript]).is_none());
        assert!(exec_keys(CacheMode::OptIn, false, [Cache, KeyedScript]).is_none());
        assert_eq!(
            exec_keys(CacheMode::OptIn, false, [KeyedScript, Cache]),
            Some(vec![])
        );
        assert_eq!(
            exec_keys(CacheMode::OptOut, false, [Cache, KeyedScript]),
            Some(vec![])
        );
        assert_eq!(
            exec_keys(CacheMode::Broadcast, false, [KeyedScript]),
            Some(vec![])
        );
    }
}
