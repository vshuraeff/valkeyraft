//! state-db labels also allowed as user key names (decisions B5).

use std::ops::Range;
use std::sync::atomic::{AtomicU16, Ordering};

use anyhow::Result;
use bytes::{Bytes, BytesMut};
use valkeyraft_backend::{Error, FlaggedReader};
use valkeyraft_cmd::{parse_i64, read_keys};
use valkeyraft_proto::{
    ACL_LOG_KEY, APPLY_RECEIPTS_KEY, CLIENT_DBS, Entry, MARKER_KEY, SCRIPT_REGISTRY_KEY, Touch,
    VERIFIED_KEY, script,
};
use valkeyraft_resp::{encode, frame_len, parse_bulk};

use crate::pinned::Charge;

const LABELS: [&str; 5 + script::PRIVATE_KEYS.len()] = [
    MARKER_KEY,
    VERIFIED_KEY,
    ACL_LOG_KEY,
    SCRIPT_REGISTRY_KEY,
    APPLY_RECEIPTS_KEY,
    script::ALIASES,
    script::CODE,
    script::GUARDS,
    script::META,
    script::FIFO,
    script::REJECTED,
    script::BUDGET,
];
const ALL: u16 = (1 << LABELS.len()) - 1;
const LABEL_PREFIX: &[u8] = b"__vr:";
const PUSH: &[u8] = b">2\r\n$10\r\ninvalidate\r\n";
const MESSAGE: &[u8] = b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n";

pub(crate) static COLLISIONS: Collisions = Collisions(AtomicU16::new(0));

#[derive(Default)]
pub(crate) struct Collisions(AtomicU16);

fn label_bit(key: &[u8]) -> u16 {
    if !key.starts_with(LABEL_PREFIX) {
        return 0;
    }
    LABELS
        .iter()
        .position(|label| key == label.as_bytes())
        .map_or(0, |at| 1 << at)
}

impl Collisions {
    fn mark(&self, bits: u16) {
        if bits != 0 {
            self.0.fetch_or(bits, Ordering::SeqCst);
        }
    }

    pub(crate) fn uncertain(&self) {
        self.mark(ALL);
    }

    pub(crate) fn keys(&self, db: u8, keys: &[Bytes]) {
        if db < CLIENT_DBS {
            self.mark(keys.iter().fold(0, |mask, key| mask | label_bit(key)));
        }
    }

    /// marks client key uses before they can register a name, even for missing keys.
    pub(crate) fn command(&self, db: u8, argv: &[Bytes]) {
        if db >= CLIENT_DBS || self.0.load(Ordering::Relaxed) == ALL {
            return;
        }
        if argv.iter().any(|arg| arg.starts_with(LABEL_PREFIX)) {
            self.keys(db, &read_keys(argv));
        }
        self.mark(additional_keys(argv));
    }

    pub(crate) fn entry(&self, entry: &Entry) {
        if self.0.load(Ordering::Relaxed) == ALL {
            return;
        }
        self.keys(entry.db, &entry.keys);
        for boundary in &entry.boundaries {
            self.keys(entry.db, &boundary.keys);
        }
        for touch in &entry.touches {
            if let Touch::Key { db, key } = touch
                && *db < CLIENT_DBS
            {
                self.mark(label_bit(key));
            }
            // FLUSH and SWAPDB remove or relocate names, without creating new ones.
        }
        if entry.db < CLIENT_DBS {
            for argv in &entry.cmds {
                self.mark(additional_keys(argv));
            }
        }
    }

    /// a flagged deadline read sees expired-but-resident keys without expiring them.
    pub(crate) async fn attach(
        &self,
        reader: &mut FlaggedReader,
    ) -> valkeyraft_backend::Result<()> {
        if self.0.load(Ordering::SeqCst) == ALL {
            return Ok(());
        }
        let keys = LABELS.map(|key| Bytes::from_static(key.as_bytes()));
        for db in 0..CLIENT_DBS {
            self.observe_residents(&reader.deadlines(db, &keys).await?)?;
        }
        Ok(())
    }

    fn observe_residents(&self, deadlines: &[i64]) -> valkeyraft_backend::Result<()> {
        if deadlines.len() != LABELS.len() || deadlines.iter().any(|&deadline| deadline < -2) {
            return Err(Error::Backend("invalid private key census reply".into()));
        }
        for (at, &deadline) in deadlines.iter().enumerate() {
            if deadline != -2 {
                self.mark(1 << at);
            }
        }
        Ok(())
    }

    fn filter_with<T>(
        &self,
        frame: Bytes,
        reserve: impl FnOnce(usize) -> Result<T>,
    ) -> Result<Option<(Bytes, Option<T>)>> {
        let hidden = ALL & !self.0.load(Ordering::SeqCst);
        if hidden == 0 {
            return Ok(Some((frame, None)));
        }
        let Some(prefix) = [PUSH, MESSAGE].into_iter().find(|p| frame.starts_with(p)) else {
            return Ok(Some((frame, None)));
        };
        let Some((count, first_key, removed)) = removed_keys(&frame, prefix.len(), hidden) else {
            return Ok(Some((frame, None)));
        };
        if removed.is_empty() {
            return Ok(Some((frame, None)));
        }
        let count = count - removed.len();
        if count == 0 {
            return Ok(None);
        }
        let removed_bytes: usize = removed.iter().map(Range::len).sum();
        let capacity = frame.len() - removed_bytes;
        let charge = reserve(capacity)?;
        let mut out = BytesMut::with_capacity(capacity);
        out.extend_from_slice(prefix);
        encode::array_header(&mut out, count);
        let mut start = first_key;
        for range in removed {
            out.extend_from_slice(&frame[start..range.start]);
            start = range.end;
        }
        out.extend_from_slice(&frame[start..]);
        Ok(Some((out.freeze(), Some(charge))))
    }

    #[cfg(test)]
    fn filter(&self, frame: Bytes) -> Option<Bytes> {
        self.filter_with(frame, |_| Ok(()))
            .unwrap()
            .map(|(frame, _)| frame)
    }
}

/// keys that valkey's generated key specs do not enumerate completely.
fn additional_keys(argv: &[Bytes]) -> u16 {
    let Some(command) = argv.first() else {
        return ALL;
    };
    if command.eq_ignore_ascii_case(b"sort") || command.eq_ignore_ascii_case(b"sort_ro") {
        return argv
            .get(2..)
            .unwrap_or_default()
            .windows(2)
            .fold(0, |mask, pair| {
                if pair[0].eq_ignore_ascii_case(b"BY") || pair[0].eq_ignore_ascii_case(b"GET") {
                    mask | sort_pattern_bits(&pair[1])
                } else if pair[0].eq_ignore_ascii_case(b"STORE") {
                    mask | label_bit(&pair[1])
                } else {
                    mask
                }
            });
    }
    if command.eq_ignore_ascii_case(b"georadius")
        || command.eq_ignore_ascii_case(b"georadiusbymember")
    {
        // one key-spec match per keyword misses later STORE/STOREDIST arguments.
        return argv.windows(2).fold(0, |mask, pair| {
            if pair[0].eq_ignore_ascii_case(b"STORE") || pair[0].eq_ignore_ascii_case(b"STOREDIST")
            {
                mask | label_bit(&pair[1])
            } else {
                mask
            }
        });
    }
    0
}

fn sort_pattern_bits(pattern: &[u8]) -> u16 {
    let Some(star) = pattern.iter().position(|&byte| byte == b'*') else {
        return 0;
    };
    let prefix = &pattern[..star];
    let suffix = &pattern[star + 1..];
    // the portion after a hash dereference does not constrain the key name.
    let end = suffix
        .windows(3)
        .position(|part| part.starts_with(b"->") && part[2] != 0)
        .unwrap_or(suffix.len());
    let suffix = &suffix[..end];
    LABELS.iter().enumerate().fold(0, |mask, (at, label)| {
        let label = label.as_bytes();
        if label.len() >= prefix.len() + suffix.len()
            && label.starts_with(prefix)
            && label.ends_with(suffix)
        {
            mask | 1 << at
        } else {
            mask
        }
    })
}

/// scans the key frames once and keeps offsets only for the removed labels.
/// null invalidations and frames outside the two native forms pass through unchanged.
fn removed_keys(
    frame: &[u8],
    prefix_len: usize,
    hidden: u16,
) -> Option<(usize, usize, Vec<Range<usize>>)> {
    let array = frame.get(prefix_len..)?.strip_prefix(b"*")?;
    let end = array.windows(2).position(|pair| pair == b"\r\n")?;
    let count = usize::try_from(parse_i64(&array[..end])?).ok()?;
    let first_key = prefix_len + 1 + end + 2;
    let mut removed = Vec::new();
    let mut at = first_key;
    for _ in 0..count {
        let len = frame_len(frame.get(at..)?).ok()??;
        let next = at + len;
        let name = parse_bulk(frame.get(at..next)?)?;
        if label_bit(name) & hidden != 0 {
            removed.push(at..next);
        }
        at = next;
    }
    (at == frame.len()).then_some((count, first_key, removed))
}

pub(crate) fn filter_invalidation(
    frame: Bytes,
    reserve: impl FnOnce(usize) -> Result<Charge>,
) -> Result<Option<(Bytes, Option<Charge>)>> {
    COLLISIONS.filter_with(frame, reserve)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Buf;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;
    use valkeyraft_proto::{Boundary, EntryId, EntryKind, Mode, STATE_DB};
    use valkeyraft_resp::parse_request;

    fn argv(values: &[&'static str]) -> Vec<Bytes> {
        values
            .iter()
            .map(|value| Bytes::from_static(value.as_bytes()))
            .collect()
    }

    fn invalidation(prefix: &[u8], keys: &[&str]) -> Bytes {
        let mut frame = BytesMut::from(prefix);
        encode::array_header(&mut frame, keys.len());
        for key in keys {
            encode::bulk(&mut frame, key.as_bytes());
        }
        frame.freeze()
    }

    #[test]
    fn native_batches_keep_user_meaning_in_both_protocols() {
        let collisions = Collisions::default();
        collisions.keys(3, &argv(&[ACL_LOG_KEY]));
        collisions.keys(STATE_DB, &argv(&[VERIFIED_KEY]));
        for prefix in [PUSH, MESSAGE] {
            let received = invalidation(prefix, &[MARKER_KEY, "scores", ACL_LOG_KEY, VERIFIED_KEY]);
            let expected = invalidation(prefix, &["scores", ACL_LOG_KEY]);
            assert_eq!(collisions.filter(received), Some(expected));
            assert!(
                collisions
                    .filter(invalidation(prefix, &[SCRIPT_REGISTRY_KEY]))
                    .is_none()
            );
        }
    }

    #[test]
    fn receipt_invalidations_keep_similar_keys_and_exact_user_collisions() {
        use valkeyraft_resp::{split_array, split_push};

        let similar = "__vr:apply-evidence:ordinary";
        let collisions = Collisions::default();
        collisions.keys(STATE_DB, &argv(&[APPLY_RECEIPTS_KEY]));
        collisions.command(0, &argv(&["GET", similar]));
        for prefix in [PUSH, MESSAGE] {
            let incoming = invalidation(prefix, &[APPLY_RECEIPTS_KEY, similar, "work"]);
            let filtered = collisions.filter(incoming).unwrap();
            let envelope = if prefix == PUSH {
                split_push(&filtered)
            } else {
                split_array(&filtered)
            }
            .unwrap();
            let keys = split_array(envelope.last().unwrap()).unwrap();
            assert_eq!(
                keys.iter()
                    .map(|key| parse_bulk(key).unwrap())
                    .collect::<Vec<_>>(),
                [similar.as_bytes(), b"work"]
            );
            assert!(
                collisions
                    .filter(invalidation(prefix, &[APPLY_RECEIPTS_KEY]))
                    .is_none()
            );
        }
        collisions.command(3, &argv(&["GET", APPLY_RECEIPTS_KEY]));
        for prefix in [PUSH, MESSAGE] {
            let incoming = invalidation(prefix, &[APPLY_RECEIPTS_KEY, similar]);
            assert_eq!(collisions.filter(incoming.clone()), Some(incoming));
        }
    }

    #[test]
    fn unrelated_and_null_frames_pass_unchanged() {
        let collisions = Collisions::default();
        for frame in [
            b">2\r\n$10\r\ninvalidate\r\n_\r\n".as_slice(),
            b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n$-1\r\n",
            b"*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n$5\r\nhello\r\n",
            b">2\r\n$21\r\ntracking-redir-broken\r\n:4\r\n",
        ] {
            assert_eq!(
                collisions.filter(Bytes::from_static(frame)),
                Some(Bytes::from_static(frame))
            );
        }
    }

    #[test]
    fn script_labels_pass_only_after_client_key_use() {
        let collisions = Collisions::default();
        for label in script::PRIVATE_KEYS {
            let frame = invalidation(PUSH, &[label]);
            assert!(collisions.filter(frame.clone()).is_none(), "{label}");
            collisions.keys(0, &argv(&[label]));
            assert_eq!(collisions.filter(frame.clone()), Some(frame), "{label}");
        }
    }

    #[test]
    fn entries_mark_named_inputs_destinations_and_boundaries() {
        let collisions = Collisions::default();
        let entry = Entry {
            id: EntryId {
                origin: 1,
                incarnation: 1,
                seq: 1,
            },
            ts_ms: 0,
            seed: 0,
            db: 0,
            kind: EntryKind::Txn,
            mode: Mode::Quorum,
            keys: argv(&[MARKER_KEY]),
            cmds: vec![argv(&["COPY", MARKER_KEY, ACL_LOG_KEY, "DB", "2"])],
            boundaries: vec![Boundary {
                at: 1,
                keys: argv(&[SCRIPT_REGISTRY_KEY]),
            }],
            watch: Vec::new(),
            touches: vec![Touch::Key {
                db: 2,
                key: Bytes::from_static(ACL_LOG_KEY.as_bytes()),
            }],
        };
        collisions.entry(&entry);
        let received = invalidation(PUSH, &LABELS);
        let expected = invalidation(PUSH, &[MARKER_KEY, ACL_LOG_KEY, SCRIPT_REGISTRY_KEY]);
        assert_eq!(collisions.filter(received), Some(expected));
    }

    #[test]
    fn absent_reads_are_marked_and_indirect_names_are_conservative() {
        let collisions = Collisions::default();
        collisions.command(0, &argv(&["GET", MARKER_KEY]));
        let marker = invalidation(PUSH, &[MARKER_KEY]);
        assert_eq!(collisions.filter(marker.clone()), Some(marker));
        assert!(
            collisions
                .filter(invalidation(PUSH, &[VERIFIED_KEY]))
                .is_none()
        );

        collisions.command(3, &argv(&["SORT_RO", "scores", "BY", "weights:*"]));
        assert!(
            collisions
                .filter(invalidation(PUSH, &[VERIFIED_KEY]))
                .is_none()
        );
        collisions.command(3, &argv(&["SORT_RO", "scores", "BY", "__vr:*"]));
        let all = invalidation(PUSH, &LABELS);
        assert_eq!(collisions.filter(all.clone()), Some(all));
    }

    #[test]
    fn census_marks_resident_names_and_uncertainty_keeps_possible_names() {
        let collisions = Collisions::default();
        let mut deadlines = [-2; LABELS.len()];
        (deadlines[1], deadlines[3]) = (31, -1);
        collisions.observe_residents(&deadlines).unwrap();
        collisions.observe_residents(&[-2; LABELS.len()]).unwrap();
        let received = invalidation(PUSH, &LABELS);
        let resident = invalidation(PUSH, &[VERIFIED_KEY, SCRIPT_REGISTRY_KEY]);
        assert_eq!(collisions.filter(received.clone()), Some(resident));
        assert!(collisions.observe_residents(&[-2]).is_err());
        collisions.uncertain();
        assert_eq!(collisions.filter(received.clone()), Some(received));
    }

    async fn command(stream: &mut TcpStream, input: &mut BytesMut) -> Vec<Bytes> {
        loop {
            if let Some((argv, used)) = parse_request(input).unwrap() {
                input.advance(used);
                return argv;
            }
            assert!(stream.read_buf(input).await.unwrap() > 0);
        }
    }

    #[tokio::test]
    async fn attach_probes_every_client_database_and_observes_resident_keys() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let collisions = Collisions::default();
        let backend = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut input = BytesMut::new();
            assert_eq!(
                command(&mut stream, &mut input).await,
                argv(&["CLIENT", "IMPORT-SOURCE", "ON"]),
            );
            stream.write_all(b"+OK\r\n").await.unwrap();
            for db in 0..CLIENT_DBS {
                assert_eq!(
                    command(&mut stream, &mut input).await,
                    [Bytes::from_static(b"SELECT"), Bytes::from(db.to_string())],
                );
                stream.write_all(b"+OK\r\n").await.unwrap();
                for label in LABELS {
                    assert_eq!(
                        command(&mut stream, &mut input).await,
                        argv(&["PEXPIRETIME", label]),
                    );
                    let reply = if db == CLIENT_DBS - 1 && label == APPLY_RECEIPTS_KEY {
                        b":42\r\n"
                    } else {
                        b":-2\r\n"
                    };
                    stream.write_all(reply).await.unwrap();
                }
            }
        };
        let attach = async {
            let mut reader = FlaggedReader::connect(&addr).await.unwrap();
            collisions.attach(&mut reader).await.unwrap();
        };
        timeout(crate::testing::WAIT, async {
            tokio::join!(backend, attach)
        })
        .await
        .unwrap();
        let expected = invalidation(PUSH, &[APPLY_RECEIPTS_KEY]);
        assert_eq!(
            collisions.filter(invalidation(PUSH, &LABELS)),
            Some(expected)
        );
    }
}
