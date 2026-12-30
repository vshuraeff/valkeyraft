//! the mark that places a reply of a subscribed client among its pushes, and the private shard channel
//! it travels on (decisions B4).
//!
//! a RESP3 pinned connection subscribes to a private shard channel of its own. the store sends the
//! mark of an entry there, in front of the entry and in its transaction, so the backend puts it
//! between the pushes of earlier entries and those of this one. the client sees neither the channel
//! nor the marks: the confirmations of its own shard channels do not count it, and the replies that
//! list shard channels or count receivers leave it out.

use std::collections::VecDeque;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::{Bytes, BytesMut};
use valkeyraft_resp::{encode, parse_bulk, parse_int, split_array, split_push};

const PREFIX: &str = "__vr:mark:";

/// makes the names of this node. a name is recognised by making it again, so none has to be kept, and
/// nobody else can make one
#[derive(Default)]
pub(super) struct Names {
    keys: RandomState,
    made: AtomicU64,
}

/// the uses of a name, which never take one for the other. a token is bound to the channel it is sent on
#[derive(Clone, Copy, Hash)]
enum Use<'a> {
    Channel,
    Token(&'a [u8]),
}

impl Names {
    /// a private shard channel
    pub(super) fn channel(&self) -> Bytes {
        self.make(Use::Channel, self.made.fetch_add(1, Ordering::Relaxed))
    }

    /// the message of one mark on a private channel
    pub(super) fn token(&self, channel: &[u8]) -> Bytes {
        let n = self.made.fetch_add(1, Ordering::Relaxed);
        self.make(Use::Token(channel), n)
    }

    pub(super) fn is_channel(&self, name: &[u8]) -> bool {
        self.is(Use::Channel, name)
    }

    fn is_token(&self, channel: &[u8], message: &[u8]) -> bool {
        self.is(Use::Token(channel), message)
    }

    fn make(&self, purpose: Use, n: u64) -> Bytes {
        let half = |half: u8| self.keys.hash_one((purpose, n, half));
        format!("{PREFIX}{n}:{:016x}{:016x}", half(0), half(1)).into()
    }

    fn is(&self, purpose: Use, name: &[u8]) -> bool {
        name.strip_prefix(PREFIX.as_bytes())
            .and_then(|rest| rest.split(|&b| b == b':').next())
            .and_then(|n| std::str::from_utf8(n).ok()?.parse().ok())
            .is_some_and(|n| self.make(purpose, n) == name)
    }
}

/// what a frame of a pinned connection is for its client
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Seen {
    Frame(Bytes),
    Mark,
    Hidden,
}

/// the private channel of a pinned connection, as far as the connection has read
#[derive(Default)]
pub(super) struct Private {
    /// None: not subscribed now
    channel: Option<Bytes>,
}

impl Private {
    /// what the client gets of a push. `hidden`: the channels of the confirmations that the current
    /// request produces for the proxy's sake, in order. `awaited`: the mark the client waits for
    pub(super) fn see(
        &mut self,
        push: Bytes,
        names: &Names,
        hidden: &mut VecDeque<Bytes>,
        awaited: &mut Option<Bytes>,
    ) -> Seen {
        let parts = split_push(&push).unwrap_or_default();
        let [kind, channel, last] = parts[..] else {
            return Seen::Frame(push);
        };
        let channel = parse_bulk(channel);
        match parse_bulk(kind) {
            Some(b"smessage") => {
                let message = parse_bulk(last).unwrap_or_default();
                if channel == self.channel.as_deref() {
                    if awaited.as_deref() == Some(message) {
                        *awaited = None;
                        return Seen::Mark;
                    }
                    return Seen::Hidden;
                }
                // the client subscribed to another connection's private channel
                if channel.is_some_and(|name| names.is_token(name, message)) {
                    return Seen::Hidden;
                }
            }
            Some(sub @ (b"ssubscribe" | b"sunsubscribe")) => {
                if channel.is_some() && channel == hidden.front().map(|name| &name[..]) {
                    let name = hidden.pop_front();
                    self.channel = if sub == b"ssubscribe" { name } else { None };
                    return Seen::Hidden;
                }
                if self.channel.is_some()
                    && let Some(count) = parse_int(last)
                {
                    let mut shown = BytesMut::from(&push[..push.len() - last.len()]);
                    encode::integer(&mut shown, count - 1);
                    return Seen::Frame(shown.freeze());
                }
            }
            _ => {}
        }
        Seen::Frame(push)
    }
}

/// PUBSUB SHARDCHANNELS or SHARDNUMSUB: a pinned client reads these like any other client, through
/// the store, which hides the private channels
pub(crate) fn asks_shards(argv: &[Bytes]) -> bool {
    argv.len() > 1
        && argv[0].eq_ignore_ascii_case(b"pubsub")
        && (argv[1].eq_ignore_ascii_case(b"shardchannels")
            || argv[1].eq_ignore_ascii_case(b"shardnumsub"))
}

/// the reply without the private channels of this node. `clients` counts the clients subscribed to
/// a shard channel, which is what valkey would count if a private channel were none
pub(super) fn hide(
    names: &Names,
    argv: &[Bytes],
    reply: Bytes,
    clients: impl Fn(&[u8]) -> i64,
) -> Bytes {
    let mut shown = BytesMut::new();
    if argv[0].eq_ignore_ascii_case(b"spublish") {
        if argv.len() != 3 || !names.is_channel(&argv[1]) || parse_int(&reply).is_none() {
            return reply;
        }
        encode::integer(&mut shown, clients(&argv[1]));
        return shown.freeze();
    }
    if !asks_shards(argv) {
        return reply;
    }
    let Ok(items) = split_array(&reply) else {
        return reply;
    };
    // the clients of a private channel; None for any other
    let of_private = |item: &[u8]| {
        parse_bulk(item)
            .filter(|name| names.is_channel(name))
            .map(&clients)
    };
    if argv[1].eq_ignore_ascii_case(b"shardchannels") {
        let visible = |item: &&[u8]| of_private(item).is_none_or(|count| count > 0);
        let items: Vec<_> = items.into_iter().filter(visible).collect();
        encode::array_header(&mut shown, items.len());
        items.iter().for_each(|item| shown.extend_from_slice(item));
    } else {
        encode::array_header(&mut shown, items.len());
        for pair in items.chunks(2) {
            shown.extend_from_slice(pair[0]);
            match of_private(pair[0]) {
                Some(count) => encode::integer(&mut shown, count),
                None => pair[1..].iter().for_each(|n| shown.extend_from_slice(n)),
            }
        }
    }
    shown.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn push(parts: &[&[u8]], count: Option<i64>) -> Bytes {
        let mut buf = BytesMut::new();
        let n = parts.len() + usize::from(count.is_some());
        buf.extend_from_slice(format!(">{n}\r\n").as_bytes());
        parts.iter().for_each(|part| encode::bulk(&mut buf, part));
        if let Some(count) = count {
            encode::integer(&mut buf, count);
        }
        buf.freeze()
    }

    fn argv(words: &[&[u8]]) -> Vec<Bytes> {
        words.iter().map(|w| Bytes::copy_from_slice(w)).collect()
    }

    #[test]
    fn a_name_is_recognised_by_its_own_node_and_use_only() {
        let (names, other) = (Names::default(), Names::default());
        let channel = names.channel();
        let token = names.token(&channel);
        assert!(names.is_channel(&channel) && names.is_token(&channel, &token));
        assert!(!names.is_channel(&token) && !names.is_token(&channel, &channel));
        assert!(
            !names.is_token(&names.channel(), &token),
            "bound to its channel"
        );
        assert!(!other.is_channel(&channel), "another node's");
        assert_ne!(channel, names.channel());
        let mut forged = channel.to_vec();
        *forged.last_mut().unwrap() ^= 1;
        for name in [
            &forged[..],
            b"__vr:mark:",
            b"__vr:mark:0",
            b"__vr:mark:0:",
            b"c",
            b"",
        ] {
            assert!(!names.is_channel(name), "{}", String::from_utf8_lossy(name));
        }
        // the same number written differently
        let padded = String::from_utf8(channel.to_vec())
            .unwrap()
            .replace(":0:", ":00:");
        assert!(!names.is_channel(padded.as_bytes()));
    }

    /// the confirmations of the proxy's own commands are dropped, those of the client do not count the
    /// private channel, whatever its place in the order valkey leaves the channels in
    #[test]
    fn confirmations_do_not_show_the_private_channel() {
        let names = Names::default();
        let own = names.channel();
        let mut private = Private::default();
        let mut see = |frame: Bytes, hidden: &mut VecDeque<Bytes>| {
            private.see(frame, &names, hidden, &mut None)
        };
        let frame = |kind: &[u8], name: &[u8], count| push(&[kind, name], Some(count));
        let (on, off) = (b"ssubscribe".as_slice(), b"sunsubscribe".as_slice());

        let mut hidden = VecDeque::from([own.clone()]);
        assert_eq!(see(frame(on, &own, 1), &mut hidden), Seen::Hidden);
        assert!(hidden.is_empty());
        assert_eq!(
            see(frame(on, b"a", 2), &mut hidden),
            Seen::Frame(frame(on, b"a", 1))
        );
        // the other families have counts of their own
        let other = frame(b"subscribe", b"a", 1);
        assert_eq!(see(other.clone(), &mut hidden), Seen::Frame(other));

        // SUNSUBSCRIBE without arguments, and the private channel taken again
        let mut hidden = VecDeque::from([own.clone(), own.clone()]);
        assert_eq!(
            see(frame(off, b"a", 2), &mut hidden),
            Seen::Frame(frame(off, b"a", 1))
        );
        assert_eq!(see(frame(off, &own, 1), &mut hidden), Seen::Hidden);
        let last = frame(off, b"b", 0);
        assert_eq!(see(last.clone(), &mut hidden), Seen::Frame(last));
        assert_eq!(see(frame(on, &own, 1), &mut hidden), Seen::Hidden);

        // the client names the private channel: it becomes the client's
        let new = names.channel();
        let mut hidden = VecDeque::from([own.clone(), new.clone()]);
        assert_eq!(see(frame(off, &own, 0), &mut hidden), Seen::Hidden);
        assert_eq!(see(frame(on, &new, 1), &mut hidden), Seen::Hidden);
        assert_eq!(
            see(frame(on, &own, 2), &mut hidden),
            Seen::Frame(frame(on, &own, 1))
        );
        let theirs = push(&[b"smessage", &own, b"hello"], None);
        assert_eq!(see(theirs.clone(), &mut hidden), Seen::Frame(theirs));
        let stray = push(&[b"smessage", &new, b"hello"], None);
        assert_eq!(see(stray, &mut hidden), Seen::Hidden);
    }

    /// only the mark that the client waits for places its reply, once; no other mark is shown
    #[test]
    fn only_the_awaited_mark_counts() {
        let names = Names::default();
        let (own, theirs) = (names.channel(), names.channel());
        let mut private = Private::default();
        let none = &mut VecDeque::new();
        let subscribed = push(&[b"ssubscribe", &own], Some(1));
        private.see(subscribed, &names, &mut [own.clone()].into(), &mut None);

        let token = names.token(&own);
        let mut awaited = Some(token.clone());
        let mark = |channel: &[u8], message: &[u8]| push(&[b"smessage", channel, message], None);
        for (frame, why) in [
            (mark(&own, &names.token(&own)), "another entry's"),
            (mark(&own, b"forged"), "a client's message"),
            (mark(&theirs, &names.token(&theirs)), "another connection's"),
        ] {
            assert_eq!(
                private.see(frame, &names, none, &mut awaited),
                Seen::Hidden,
                "{why}"
            );
        }
        // a shard channel of the client, another connection's private one included, also when the
        // message is a token of another channel
        for shown in [
            mark(b"s", b"m"),
            mark(b"s", &names.token(&own)),
            mark(&theirs, b"m"),
            mark(&theirs, &names.token(&own)),
        ] {
            assert_eq!(
                private.see(shown.clone(), &names, none, &mut awaited),
                Seen::Frame(shown)
            );
        }
        let own = mark(&own, &token);
        assert_eq!(
            private.see(own.clone(), &names, none, &mut awaited),
            Seen::Mark
        );
        assert_eq!(private.see(own, &names, none, &mut awaited), Seen::Hidden);
    }

    #[test]
    fn replies_do_not_show_private_channels() {
        let names = Names::default();
        let (idle, used) = (names.channel(), names.channel());
        let clients = |name: &[u8]| i64::from(name == used);
        let array = |items: &[(&[u8], Option<i64>)]| {
            let mut buf = BytesMut::new();
            let n: usize = items
                .iter()
                .map(|(_, n)| 1 + usize::from(n.is_some()))
                .sum();
            encode::array_header(&mut buf, n);
            for (name, count) in items {
                encode::bulk(&mut buf, name);
                if let Some(count) = count {
                    encode::integer(&mut buf, *count);
                }
            }
            buf.freeze()
        };
        let see = |words: &[&[u8]], reply: Bytes| hide(&names, &argv(words), reply, clients);

        let listed = array(&[(&idle, None), (b"s", None), (&used, None)]);
        assert_eq!(
            see(&[b"PUBSUB", b"ShardChannels"], listed),
            array(&[(b"s", None), (&used, None)])
        );
        let counted = array(&[(&idle, Some(1)), (b"s", Some(3)), (&used, Some(2))]);
        assert_eq!(
            see(&[b"pubsub", b"shardnumsub", &idle, b"s", &used], counted),
            array(&[(&idle, Some(0)), (b"s", Some(3)), (&used, Some(1))])
        );
        let reply = |text: &'static str| Bytes::from_static(text.as_bytes());
        assert_eq!(see(&[b"SPUBLISH", &idle, b"m"], reply(":1\r\n")), ":0\r\n");
        assert_eq!(see(&[b"spublish", &used, b"m"], reply(":2\r\n")), ":1\r\n");
        // anything else is the backend's
        for words in [
            [b"SPUBLISH".as_slice(), b"s", b"m"],
            [b"PUBLISH", &idle, b"m"],
            [b"PUBSUB", b"CHANNELS", &idle],
        ] {
            assert_eq!(see(&words, reply(":5\r\n")), ":5\r\n");
        }
        let refused = reply("-ERR no\r\n");
        assert_eq!(
            see(&[b"PUBSUB", b"SHARDCHANNELS"], refused.clone()),
            refused
        );
        assert_eq!(see(&[b"SPUBLISH", &idle, b"m"], refused.clone()), refused);
    }
}
