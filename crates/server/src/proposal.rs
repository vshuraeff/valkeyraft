use std::hash::{DefaultHasher, Hash, Hasher};

use anyhow::{Result, ensure};
use bytes::{Bytes, BytesMut};
use valkeyraft_cmd::{Command, ReplyPick, spop::Candidates};
use valkeyraft_proto::{Boundary, Entry, EntryId, EntryKind, Mode};
use valkeyraft_resp::encode;

use crate::node::error_reply;

pub(super) fn wide(argv: &[Bytes]) -> bool {
    (argv.len() > 128 || argv.iter().any(|arg| arg.len() >= 64 * 1024))
        && (valkeyraft_cmd::variable_keys(argv) || valkeyraft_cmd::acl::acl_write(argv))
}

/// prepare the entry key index, retaining the original order of keys for a transaction boundary.
pub(super) async fn prepare_wide(
    argv: Vec<Bytes>,
    db: u8,
    first: bool,
    now: u64,
) -> Result<Command> {
    static WORKERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
    let permit = WORKERS.acquire().await?;
    Ok(tokio::task::spawn_blocking(move || {
        let _permit = permit;
        match valkeyraft_cmd::acl::exceeds_entry_limit(&argv, crate::node::MAX_ENTRY_LEN) {
            Ok(true) => Command::TooLarge,
            Err(error) => Command::Checked(Err(error)),
            Ok(false) => {
                let name = &argv[0];
                let independent = [b"del".as_slice(), b"unlink", b"mset", b"msetnx"]
                    .iter()
                    .any(|n| name.eq_ignore_ascii_case(n))
                    || valkeyraft_cmd::acl::acl_write(&argv);
                let mut command = if independent {
                    Command::Checked(valkeyraft_cmd::normalize(&argv, 0, 0, db))
                } else {
                    Command::new(argv, now)
                };
                let mut keys = match &mut command {
                    Command::Checked(Ok(normalized)) if first => {
                        std::mem::take(&mut normalized.keys)
                    }
                    Command::Checked(Ok(normalized)) => normalized.keys.clone(),
                    Command::Plain(argv) => valkeyraft_cmd::read_keys(argv),
                    _ => return command,
                };
                keys.sort_unstable();
                keys.dedup();
                Command::Indexed {
                    command: Box::new(command),
                    keys,
                }
            }
        }
    })
    .await?)
}

/// one client command's reply: part of the apply result, or an error valkey reports at EXEC
enum Pick {
    Backend(ReplyPick),
    Error(Bytes),
}

pub(crate) struct ReplyPlan {
    kind: EntryKind,
    picks: Vec<Pick>,
    backend_commands: usize,
    pub blind_ok: bool,
    /// this entry advances the connection's last write for WAIT
    pub writes: bool,
}

impl ReplyPlan {
    /// replicas: the other nodes that applied the entry, WAIT's reply inside MULTI (B2)
    pub fn render(&self, replies: &[Bytes], replicas: usize) -> Result<Bytes> {
        ensure!(
            replies.len() == self.backend_commands,
            "unexpected backend reply count"
        );
        if matches!(self.kind, EntryKind::Barrier | EntryKind::Reap) {
            return Ok(Bytes::from_static(b"+OK\r\n"));
        }
        let pick = |index: usize| match &self.picks[index] {
            Pick::Backend(ReplyPick::Const(frame)) => Bytes::from_static(frame),
            Pick::Backend(ReplyPick::Index(i)) => replies[*i].clone(),
            Pick::Backend(ReplyPick::Replicas(i)) if replies[*i].starts_with(b":") => {
                Bytes::from(format!(":{replicas}\r\n"))
            }
            Pick::Backend(ReplyPick::Replicas(i)) => replies[*i].clone(),
            Pick::Error(frame) => frame.clone(),
        };
        if self.kind == EntryKind::Cmd {
            return Ok(pick(0));
        }
        let mut buf = BytesMut::new();
        encode::array_header(&mut buf, self.picks.len());
        for i in 0..self.picks.len() {
            buf.extend_from_slice(&pick(i));
        }
        Ok(buf.freeze())
    }

    /// gives the SPOPs their candidates, where they fit into `room` bytes more of the encoded entry; the
    /// bytes taken at most. a SPOP without them does the same work
    pub fn add_candidates(&self, entry: &mut Entry, candidates: Candidates, room: usize) -> usize {
        let (lists, taken) = candidates.fit(room);
        for list in lists {
            if let Pick::Backend(ReplyPick::Index(helper)) = self.picks[list.command] {
                list.join(&mut entry.cmds[helper]);
            }
        }
        taken
    }
}

pub(crate) fn prepare(
    id: EntryId,
    ts_ms: u64,
    db: u8,
    mode: Mode,
    kind: EntryKind,
    mut commands: Vec<Command>,
) -> Result<(Entry, ReplyPlan), String> {
    let mut hasher = DefaultHasher::new();
    id.hash(&mut hasher);
    let seed = hasher.finish();
    let mut entry = Entry {
        id,
        ts_ms,
        seed,
        db,
        kind,
        mode,
        keys: vec![],
        cmds: vec![],
        boundaries: vec![],
        watch: vec![],
        touches: vec![],
    };
    let mut picks = Vec::with_capacity(commands.len());
    let mut blind_ok = false;
    let mut writes = false;
    match kind {
        EntryKind::Cmd if commands.len() == 1 => (),
        EntryKind::Txn => (),
        EntryKind::Barrier if commands.is_empty() => (),
        // the background reaper's keys (decisions B8); no client command reaches this arm. the
        // apply answers one frame, the deadlines of the keys it deleted
        EntryKind::Reap if matches!(&commands[..], [Command::Plain(keys)] if !keys.is_empty()) => {
            if let Some(Command::Plain(keys)) = commands.pop() {
                entry.keys = keys;
            }
            entry.keys.sort_unstable();
            entry.keys.dedup();
            return Ok((
                entry,
                ReplyPlan {
                    kind,
                    picks: Vec::new(),
                    backend_commands: 1,
                    blind_ok: false,
                    writes: false,
                },
            ));
        }
        _ => return Err("ERR invalid ordered request".into()),
    }
    let single = commands.len() == 1;
    let mut indexed = false;
    for (i, command) in commands.into_iter().enumerate() {
        let (command, sorted) = match command {
            Command::Indexed { command, keys } => (*command, Some(keys)),
            command => (command, None),
        };
        if matches!(command, Command::TooLarge) {
            return Err("ERR ordered command exceeds the entry size limit".into());
        }
        if kind == EntryKind::Txn
            && let Command::Plain(argv) = &command
            && let Some(frame) = valkeyraft_cmd::script::prepared_error_reply(argv)
        {
            picks.push(Pick::Error(frame));
            continue;
        }
        // queue-time errors were answered when the command was queued (route_queued); what is
        // left is what valkey reports at EXEC: an error element, the other commands still run
        let normalized = match command.normalize(ts_ms, seed.wrapping_add(i as u64), db) {
            Ok(normalized) => normalized,
            Err(error) if kind == EntryKind::Txn => {
                picks.push(Pick::Error(error_reply(&error.0)));
                continue;
            }
            Err(error) => return Err(error.0),
        };
        let pick = match normalized.reply {
            ReplyPick::Index(index) => ReplyPick::Index(entry.cmds.len() + index),
            ReplyPick::Replicas(index) => ReplyPick::Replicas(entry.cmds.len() + index),
            constant => constant,
        };
        picks.push(Pick::Backend(pick));
        let mut keys = normalized.keys;
        if !entry.cmds.is_empty() && !keys.is_empty() {
            entry.boundaries.push(Boundary {
                at: u32::try_from(entry.cmds.len()).map_err(|_| "ERR transaction too large")?,
                keys: if sorted.is_some() {
                    std::mem::take(&mut keys)
                } else {
                    keys.clone()
                },
            });
        }
        blind_ok = kind == EntryKind::Cmd && normalized.blind_ok;
        writes |= normalized.writes;
        if single && let Some(sorted) = sorted {
            entry.keys = sorted;
            indexed = true;
        } else {
            entry.keys.extend(sorted.unwrap_or(keys));
        }
        entry.touches.extend(normalized.touches);
        entry.cmds.extend(normalized.cmds);
    }
    if !indexed {
        // stable sort merges the runs already sorted on the workers.
        entry.keys.sort();
        entry.keys.dedup();
    }
    let backend_commands = entry.cmds.len();
    Ok((
        entry,
        ReplyPlan {
            kind,
            picks,
            backend_commands,
            blind_ok,
            writes,
        },
    ))
}

#[cfg(test)]
mod tests {
    use valkeyraft_cmd::spop::asks;
    use valkeyraft_proto::Touch;

    use super::*;

    /// the entry of a client's commands, each made ready by its connection
    fn prepare(
        id: EntryId,
        ts_ms: u64,
        db: u8,
        mode: Mode,
        kind: EntryKind,
        commands: Vec<Vec<Bytes>>,
    ) -> Result<(Entry, ReplyPlan), String> {
        let command = |argv| match kind {
            EntryKind::Reap => Command::Plain(argv),
            _ => Command::new(argv, ts_ms),
        };
        let commands = commands.into_iter().map(command).collect();
        super::prepare(id, ts_ms, db, mode, kind, commands)
    }

    #[test]
    fn exec_maps_expanded_commands_and_preserves_raw_replies() {
        let id = EntryId {
            origin: 0,
            incarnation: 123,
            seq: 1,
        };
        let commands = vec![
            vec![Bytes::from_static(b"FLUSHALL")],
            vec![Bytes::from_static(b"GET"), Bytes::from_static(b"missing")],
        ];
        let (entry, plan) = prepare(id, 1000, 3, Mode::Async, EntryKind::Txn, commands).unwrap();
        assert!(!plan.blind_ok);
        let mut replies = vec![Bytes::from_static(b"+OK\r\n"); entry.cmds.len()];
        *replies.last_mut().unwrap() = Bytes::from_static(b"_\r\n");
        assert_eq!(
            &plan.render(&replies, 0).unwrap()[..],
            b"*2\r\n+OK\r\n_\r\n"
        );
        assert!(plan.render(&[], 0).is_err());
    }

    fn args(s: &str) -> Vec<Bytes> {
        s.split(' ')
            .map(|a| Bytes::copy_from_slice(a.as_bytes()))
            .collect()
    }

    #[tokio::test]
    async fn a_prepared_index_preserves_exec_boundaries_and_proposal_time() {
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: 2,
        };
        let lines = [
            "DEL z a a",
            "UNLINK z a a",
            "MSETNX b 1 a 2",
            "MSETEX 2 b 1 a 2 PX 500",
            "SINTERSTORE x b a",
            "ZDIFF 2 b a",
            "ACL SETUSER u on",
        ];
        let db = 7;
        for line in lines {
            let argv = args(line);
            assert!(valkeyraft_cmd::variable_keys(&argv) || valkeyraft_cmd::acl::acl_write(&argv));
            for (prefix, suffix) in [
                (vec![], vec![]),
                (vec![args("SET k v")], vec![args("SPOP s")]),
            ] {
                let mut raw = prefix.clone();
                raw.push(argv.clone());
                raw.extend(suffix.iter().cloned());
                let (expected, _) =
                    prepare(id, 2345, db, Mode::Quorum, EntryKind::Txn, raw).unwrap();
                let first = prefix.is_empty();
                let mut commands: Vec<_> = prefix.into_iter().map(Command::Plain).collect();
                commands.push(prepare_wide(argv.clone(), db, first, 1).await.unwrap());
                commands.extend(suffix.into_iter().map(Command::Plain));
                let (actual, _) =
                    super::prepare(id, 2345, db, Mode::Quorum, EntryKind::Txn, commands).unwrap();
                assert_eq!(actual, expected, "{line}, first {first}");
            }
        }
    }

    /// each client command after the first marks where its keys are reaped (decisions A10)
    #[test]
    fn later_commands_of_a_transaction_carry_their_keys() {
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        };
        let commands = vec![
            args("PEXPIRE k 0"),
            args("SET k v NX"),
            args("FLUSHALL"),
            args("SETEX bad 0 v"),
            args("MGET a k"),
        ];
        let (entry, _) = prepare(id, 1000, 0, Mode::Quorum, EntryKind::Txn, commands).unwrap();
        assert_eq!(entry.cmds[0], args("PEXPIREAT k 1000"));
        assert_eq!(entry.cmds.len(), 2 + 33 + 1);
        assert_eq!(
            entry.boundaries,
            vec![
                Boundary {
                    at: 1,
                    keys: args("k")
                },
                Boundary {
                    at: 35,
                    keys: args("a k")
                },
            ]
        );
        assert_eq!(entry.keys, args("a k"));
    }

    /// a list goes to the helper of its own SPOP, behind commands that became many or none. where the
    /// room of the entry ends, spares are left out before any member that a count needs, then the
    /// members give way to their names, and then the list is left out
    #[test]
    fn candidates_join_their_helper_within_the_room_of_the_entry() {
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        };
        let commands = [
            "FLUSHALL",
            "SPOP s -1",
            "SPOP s",
            "SETEX bad 0 v",
            "SPOP t 2",
        ]
        .map(args)
        .to_vec();
        let long = |c| Bytes::from(vec![c; 30_000]);
        let sets = [
            args("a b"),
            vec![long(b'x'), long(b'y'), vec![b'z'; 100].into()],
        ];
        let mut candidates = Candidates::default();
        for (ask, set) in asks(&commands).iter().zip(&sets) {
            candidates.add(ask, ask.needed + ask.spares, set.clone());
        }
        // 5 bytes for each length and 15 for each list
        let needed = [15 + 6, 15 + 2 * 30_005];
        let spares = [6, 105];
        let names = 15 + 2 * 45;
        let all = needed[0] + needed[1];
        for (room, lists, whole) in [
            (all + spares[0] + spares[1], [2, 3], true),
            (all + spares[0] + spares[1] - 1, [2, 2], true),
            (all, [1, 2], true),
            (all - 1, [2, 2], false),
            (needed[0] + names, [1, 2], false),
            (needed[0] + names - 1, [2, 0], false),
            (needed[0] - 1, [0, 0], false),
        ] {
            let (mut entry, plan) =
                prepare(id, 1000, 0, Mode::Quorum, EntryKind::Txn, commands.clone()).unwrap();
            let size = |entry: &Entry| postcard::experimental::serialized_size(entry).unwrap();
            let (plain, before) = (entry.clone(), size(&entry));
            let taken = plan.add_candidates(&mut entry, candidates.clone(), room);
            assert!(size(&entry) - before <= taken && taken <= room, "{room}");
            let added = [33, 34].map(|i| entry.cmds[i][plain.cmds[i].len()..].to_vec());
            assert_eq!(added.each_ref().map(Vec::len), lists, "{room}");
            assert_eq!(added[0], sets[0][..lists[0]]);
            assert_eq!(added[1] == sets[1][..lists[1]], whole || lists[1] == 0);
            assert_eq!(entry.cmds[..33], plain.cmds[..33]);
        }
    }

    /// valkey reports an invalid TTL at EXEC: the other commands run and the error is the
    /// command's element of the EXEC reply
    #[test]
    fn execution_errors_are_elements_of_the_exec_reply() {
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        };
        let commands = vec![args("SET good v"), args("SETEX bad 0 v"), args("GET good")];
        let (entry, plan) = prepare(id, 1000, 0, Mode::Quorum, EntryKind::Txn, commands).unwrap();
        assert_eq!(entry.cmds, vec![args("SET good v"), args("GET good")]);
        let replies = [
            Bytes::from_static(b"+OK\r\n"),
            Bytes::from_static(b"$1\r\nv\r\n"),
        ];
        assert_eq!(
            &plan.render(&replies, 0).unwrap()[..],
            b"*3\r\n+OK\r\n-ERR invalid expire time in 'setex' command\r\n$1\r\nv\r\n"
        );
        // a transaction whose every command fails is still ordered, with no backend command
        let (entry, plan) = prepare(
            id,
            1000,
            0,
            Mode::Quorum,
            EntryKind::Txn,
            vec![args("SPOP s -1")],
        )
        .unwrap();
        assert!(entry.cmds.is_empty());
        assert_eq!(
            &plan.render(&[], 0).unwrap()[..],
            b"*1\r\n-ERR value is out of range, must be positive\r\n"
        );
        // a standalone command keeps its top-level error
        let error = prepare(
            id,
            1000,
            0,
            Mode::Quorum,
            EntryKind::Cmd,
            vec![args("SETEX bad 0 v")],
        );
        assert_eq!(
            error.err().unwrap(),
            "ERR invalid expire time in 'setex' command"
        );
    }

    /// B2: a blocking pop is ordered with timeout 0; WAIT inside MULTI answers the number of
    /// other nodes that applied the transaction, unless the backend refused its arguments
    #[test]
    fn blocking_commands_in_entries() {
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        };
        let (entry, plan) = prepare(
            id,
            1000,
            0,
            Mode::Quorum,
            EntryKind::Cmd,
            vec![args("BLPOP a b 5")],
        )
        .unwrap();
        assert_eq!(entry.cmds, vec![args("BLPOP a b 0")]);
        assert_eq!(entry.keys, args("a b"));
        assert!(plan.writes);
        // the connection's last write (WAIT) is a client write, never a barrier or a read
        let writes = |kind, commands: Vec<Vec<Bytes>>| {
            prepare(id, 1000, 0, Mode::Quorum, kind, commands)
                .unwrap()
                .1
                .writes
        };
        assert!(!writes(EntryKind::Barrier, vec![]));
        assert!(!writes(EntryKind::Reap, vec![args("k")]));
        assert!(!writes(
            EntryKind::Txn,
            vec![args("GET k"), args("WAIT 0 0")]
        ));
        assert!(writes(EntryKind::Txn, vec![args("GET k"), args("SET k v")]));
        let commands = vec![
            args("WAIT 1 0"),
            args("BLPOP a -1"),
            args("WAIT x 0"),
            args("XREAD BLOCK 10 STREAMS s $"),
        ];
        let (entry, plan) = prepare(id, 1000, 0, Mode::Quorum, EntryKind::Txn, commands).unwrap();
        // WAIT, a refused pop and XREAD write nothing: WAIT keeps counting from an earlier write
        assert!(!plan.writes);
        assert_eq!(
            entry.cmds,
            vec![
                args("WAIT 1 0"),
                args("WAIT x 0"),
                args("XREAD BLOCK 0 STREAMS s $")
            ]
        );
        let replies = [
            Bytes::from_static(b":0\r\n"),
            Bytes::from_static(b"-ERR value is not an integer or out of range\r\n"),
            Bytes::from_static(b"*-1\r\n"),
        ];
        assert_eq!(
            &plan.render(&replies, 2).unwrap()[..],
            b"*4\r\n:2\r\n-ERR timeout is negative\r\n-ERR value is not an integer or out of range\r\n*-1\r\n"
        );
    }

    /// B2: an entry names every key its command can make a list, a sorted set or a stream of, so the
    /// waiters of that key wake
    #[test]
    fn entries_name_the_keys_they_can_create() {
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        };
        let entry = |line: &str| {
            let commands = vec![args(line)];
            let (entry, _) =
                prepare(id, 1000, 0, Mode::Quorum, EntryKind::Cmd, commands).expect(line);
            entry
        };
        for line in [
            "RENAME s dst",
            "RENAMENX s dst",
            "COPY s dst",
            "RESTORE dst 0 p",
            "RPUSH dst v",
            "LPUSH dst v",
            "LMOVE s dst LEFT RIGHT",
            "RPOPLPUSH s dst",
            "BLMOVE s dst LEFT RIGHT 0",
            "BRPOPLPUSH s dst 0",
            "SORT s STORE dst",
            "ZADD dst 1 m",
            "ZINCRBY dst 1 m",
            "ZRANGESTORE dst s 0 -1",
            "ZUNIONSTORE dst 1 s",
            "ZINTERSTORE dst 1 s",
            "ZDIFFSTORE dst 1 s",
            "GEOADD dst 1 1 m",
            "GEOSEARCHSTORE dst s FROMLONLAT 1 1 BYRADIUS 1 m",
            "GEORADIUS s 1 1 1 m STORE dst",
            "GEORADIUS s 1 1 1 m STOREDIST dst",
            "GEORADIUSBYMEMBER s m 1 m STORE dst",
            "XADD dst * f v",
        ] {
            assert!(entry(line).keys.contains(&args("dst")[0]), "{line}");
        }
        let key = |db| Touch::Key {
            db,
            key: args("dst").remove(0),
        };
        assert!(entry("COPY s dst DB 3").touches.contains(&key(3)));
        assert!(entry("MOVE dst 3").touches.contains(&key(3)));
        assert_eq!(
            entry("SWAPDB 0 3").touches,
            vec![Touch::Db(0), Touch::Db(3)]
        );
    }

    #[test]
    fn an_unknown_acl_rule_is_not_proposed() {
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        };
        for line in [
            "ACL SETUSER z word",
            "ACL SETUSER z on word ~*",
            "ACL SETUSER z (+get word",
            "ACL SETROLE z >word",
            "ACL SETROLE z,word +get",
        ] {
            let alone = vec![args(line)];
            let refused = prepare(id, 1000, 0, Mode::Quorum, EntryKind::Cmd, alone.clone());
            assert!(refused.is_err_and(|e| e.starts_with("ERR ")), "{line}");
            let (entry, plan) = prepare(id, 1000, 0, Mode::Quorum, EntryKind::Txn, alone).unwrap();
            assert!(entry.cmds.is_empty() && entry.keys.is_empty(), "{line}");
            assert!(plan.render(&[], 0).unwrap().starts_with(b"*1\r\n-ERR "));
        }
    }

    /// valkey checks BUSYKEY before the TTL of RESTORE, so an invalid TTL is the backend's to report
    #[test]
    fn restore_with_an_invalid_ttl_runs_on_the_backend() {
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: 1,
        };
        let commands = vec![args("SET k v"), args("RESTORE k -1 p")];
        let (entry, plan) = prepare(id, 1000, 0, Mode::Quorum, EntryKind::Txn, commands).unwrap();
        assert_eq!(entry.cmds, vec![args("SET k v"), args("RESTORE k -1 p")]);
        let replies = [
            Bytes::from_static(b"+OK\r\n"),
            Bytes::from_static(b"-BUSYKEY Target key name already exists.\r\n"),
        ];
        assert_eq!(
            &plan.render(&replies, 0).unwrap()[..],
            b"*2\r\n+OK\r\n-BUSYKEY Target key name already exists.\r\n"
        );
        let standalone = vec![args("RESTORE k abc p")];
        let (entry, _) = prepare(id, 1000, 0, Mode::Quorum, EntryKind::Cmd, standalone).unwrap();
        assert_eq!(entry.cmds, vec![args("RESTORE k abc p")]);
    }
}
