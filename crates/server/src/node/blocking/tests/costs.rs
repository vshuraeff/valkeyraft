use super::{
    Bytes, Duration, Entry, EntryId, EntryKind, Instant, Keys, List, Mode, Registry, b,
    unbounded_channel,
};

#[tokio::test]
#[ignore = "isolated measurements under the host lock"]
async fn offline_actor_costs() {
    let limit = Duration::from_millis(250);
    let mut peaks = Vec::new();
    for bytes in [32 * 1024, 100 * 1024] {
        let (syncs, peak) = crate::node::tests::profile_queued_writes(48, bytes).await;
        eprintln!("48 queued SETs of {bytes} bytes: {syncs} WAL syncs, longest pass {peak:?}");
        peaks.push(peak);
    }
    {
        let a = Bytes::from(vec![b'x'; 15 * 1024 * 1024]);
        let same = Bytes::copy_from_slice(&a);
        let mut other = a.to_vec();
        *other.last_mut().unwrap() = b'y';
        let other = Bytes::from(other);
        let mut index = Registry::default();
        let (grant, mut turns) = unbounded_channel();
        let mut peak = Duration::ZERO;
        for id in 0..20 {
            let name = if id == 0 { &a } else { &same };
            let at = Instant::now();
            index.register(
                id,
                0,
                vec![name.clone()],
                valkeyraft_cmd::KeyType::Stream,
                grant.clone(),
            );
            peak = peak.max(at.elapsed());
            index.end_turn(id);
        }
        let at = Instant::now();
        index.written(0, &other);
        index.wake();
        let miss = at.elapsed();
        assert!(turns.try_recv().is_err());
        let at = Instant::now();
        index.written(0, &same);
        index.wake();
        let hit = at.elapsed();
        for _ in 0..20 {
            turns.try_recv().unwrap();
        }
        let mut remove = Duration::ZERO;
        for id in 0..20 {
            let at = Instant::now();
            index.remove(id);
            remove = remove.max(at.elapsed());
        }
        eprintln!(
            "stream_registrations=20 name_bytes={} compare_equal_and_last_byte_different register_peak={peak:?} miss={miss:?} hit={hit:?} remove_peak={remove:?}",
            a.len()
        );
        peaks.extend([peak, miss, hit, remove]);
    }
    let id = EntryId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    for n in [1, 16_384, 1_000_000] {
        let keys: Vec<_> = (0..n).map(|i| Bytes::from(i.to_string())).collect();
        let mut argv = vec![b("DEL")];
        argv.extend_from_slice(&keys);
        let at = Instant::now();
        let command = if crate::proposal::wide(&argv) {
            crate::proposal::prepare_wide(argv, 0, true, 1)
                .await
                .unwrap()
        } else {
            valkeyraft_cmd::Command::new(argv, 1)
        };
        let worker = at.elapsed();
        let pass =
            crate::node::tests::profile_proposal(EntryKind::Cmd, vec![command.clone()]).await;
        if n == 1_000_000 {
            let txn =
                crate::node::tests::profile_proposal(EntryKind::Txn, vec![command.clone()]).await;
            eprintln!("case=exec_del keys={n} origin_peer_pass={txn:?}");
            peaks.extend([txn.0, txn.1]);
        }
        let at = Instant::now();
        let (entry, plan) =
            crate::proposal::prepare(id, 1, 0, Mode::Quorum, EntryKind::Cmd, vec![command])
                .unwrap();
        let prepare = at.elapsed();
        let at = Instant::now();
        let cloned = std::hint::black_box(entry.clone());
        let clone = at.elapsed();
        let at = Instant::now();
        let encoded = postcard::to_allocvec(&cloned).unwrap();
        let encode = at.elapsed();
        let at = Instant::now();
        let decoded: Entry = postcard::from_bytes(&encoded).unwrap();
        let decode = at.elapsed();
        std::hint::black_box(decoded);
        let config = |id| {
            valkeyraft_core::Core::recover(
                valkeyraft_core::CoreConfig::new(id, 3),
                None,
                [
                    valkeyraft_core::WalRecord::joined(0, 0),
                    valkeyraft_core::WalRecord::Born,
                ],
            )
        };
        let mut origin = config(0);
        // without a majority that votes the origin proposes nothing
        let voter = valkeyraft_core::Msg::Heartbeat(valkeyraft_core::Heartbeat {
            joined: true,
            born: true,
            fence: Some(0),
            ..Default::default()
        });
        origin.on_message(1, 1, voter);
        let at = Instant::now();
        origin.propose(1, entry);
        let effects = origin.drain();
        let propose = at.elapsed();
        let dir = tempfile::tempdir().unwrap();
        let mut wal =
            crate::wal::Wal::open(dir.path(), crate::config::Fsync::Always, |_| Ok(())).unwrap();
        let at = Instant::now();
        assert!(crate::node::wal::persist(&mut wal, &effects).unwrap() > 0);
        let persist = at.elapsed();
        let mut peer = config(1);
        let mut send = Duration::ZERO;
        let mut receive = Duration::ZERO;
        for effect in effects {
            if let valkeyraft_core::Output::Send { to: 1, msg, .. } = effect {
                let at = Instant::now();
                let payload = postcard::to_allocvec(&msg).unwrap();
                send += at.elapsed();
                let at = Instant::now();
                peer.on_message(1, 0, postcard::from_bytes(&payload).unwrap());
                receive += at.elapsed();
            }
        }
        let at = Instant::now();
        let reply = plan.render(&[Bytes::from_static(b":0\r\n")], 0).unwrap();
        let render = at.elapsed();
        assert_eq!(reply, b":0\r\n"[..]);
        let mut r = Registry::default();
        let (grant, _turns) = unbounded_channel();
        let at = Instant::now();
        r.register(1, 0, keys, List, grant);
        let mut register_peak = at.elapsed();
        while r.work.is_some() {
            let slice = Instant::now();
            r.advance();
            register_peak = register_peak.max(slice.elapsed());
        }
        let register = at.elapsed();
        let at = Instant::now();
        r.remove(1);
        let mut remove_peak = at.elapsed();
        while r.work.is_some() {
            let slice = Instant::now();
            r.advance();
            remove_peak = remove_peak.max(slice.elapsed());
        }
        let remove = at.elapsed();
        eprintln!(
            "keys={n} worker={worker:?} origin_peer_pass={pass:?} register_peak={register_peak:?} remove_peak={remove_peak:?}"
        );
        eprintln!(
            "keys={n} bytes={} prepare={prepare:?} clone={clone:?} encode={encode:?} decode={decode:?} propose={propose:?} wal={persist:?} send={send:?} receive={receive:?} render={render:?} register={register:?} remove={remove:?}",
            encoded.len()
        );
        peaks.extend([pass.0, pass.1, register_peak, remove_peak]);
    }
    let mut r = Registry::default();
    let keys: Vec<_> = (0..1_000_000).map(|i| Bytes::from(i.to_string())).collect();
    let (first, _first_turns) = unbounded_channel();
    let (second, mut second_turns) = unbounded_channel();
    fn measure(r: &mut Registry, start: impl FnOnce(&mut Registry)) -> (Duration, Duration) {
        let began = Instant::now();
        start(r);
        let mut peak = began.elapsed();
        while r.work.is_some() {
            let at = Instant::now();
            r.advance();
            peak = peak.max(at.elapsed());
        }
        (began.elapsed(), peak)
    }
    measure(&mut r, |r| {
        r.register(1, 0, vec![keys[0].clone()], List, first)
    });
    let second_keys = keys.clone();
    let mixed = measure(&mut r, |r| r.register(2, 0, second_keys, List, second));
    assert!(
        matches!(second_turns.try_recv().unwrap().freed, Keys::Of(keys) if keys.len() == 999_999)
    );
    r.end_turn(2);
    measure(&mut r, |r| r.remove(1));
    let (third, mut third_turns) = unbounded_channel();
    measure(&mut r, |r| r.register(3, 0, keys, List, third));
    third_turns.try_recv().unwrap();
    r.end_turn(3);
    let transfer = measure(&mut r, |r| r.remove(2));
    // the next owner receives the whole set in one grant.
    let transferred = third_turns.try_recv().unwrap();
    assert!(matches!(transferred.freed, Keys::Of(keys) if keys.len() == 1_000_000));
    let peak = mixed.1.max(transfer.1);
    eprintln!(
        "mixed_owned=999999 register={:?} register_peak={:?} transferred=1000000 remove={:?} transfer_peak={:?}",
        mixed.0, mixed.1, transfer.0, transfer.1
    );
    peaks.push(peak);
    measure(&mut r, |r| r.remove(3));
    let key = (0..8_192).map(|i| Bytes::from(i.to_string()));
    let mut mset = vec![b("MSET")];
    for k in key {
        mset.extend([k, b("value")]);
    }
    let mut acl = vec![b("ACL"), b("SETUSER"), b("fixture")];
    acl.resize(4_099, Bytes::from_static(b">test-fixture"));
    let large_mset = std::iter::once(b("MSET"))
        .chain((0..524_287).flat_map(|i| [Bytes::from(i.to_string()), b("value")]))
        .collect();
    let mut valid_acl = vec![b("ACL"), b("SETUSER"), b("fixture")];
    valid_acl.resize(120_003, Bytes::from_static(b">test-fixture"));
    let mut oversized_acl = valid_acl.clone();
    oversized_acl.resize(300_003, Bytes::from_static(b">test-fixture"));
    let at = Instant::now();
    assert_eq!(
        crate::proposal::prepare_wide(oversized_acl, 0, true, 1)
            .await
            .unwrap(),
        valkeyraft_cmd::Command::TooLarge
    );
    eprintln!("case=oversized_acl rules=300000 worker={:?}", at.elapsed());
    let stream_args = |add: bool| {
        let mut args = vec![if add { b("XADD") } else { b("XTRIM") }, b("s")];
        let group = ["MAXLEN", "~", "100", "LIMIT", "1"].map(b);
        for _ in 0..50_000 {
            args.extend_from_slice(&group);
        }
        if add {
            args.extend(["1-0", "field", "value"].map(b));
        }
        args
    };
    let small = vec![b("SET"), b("key"), b("value")];
    for (label, kind, commands) in [
        ("mset", EntryKind::Cmd, vec![mset]),
        ("max_arguments_mset", EntryKind::Cmd, vec![large_mset]),
        ("multi", EntryKind::Txn, vec![small; 4_096]),
        (
            "xtrim_50000_groups",
            EntryKind::Cmd,
            vec![stream_args(false)],
        ),
        ("xadd_50000_groups", EntryKind::Cmd, vec![stream_args(true)]),
        ("acl", EntryKind::Cmd, vec![acl]),
        ("large_acl", EntryKind::Cmd, vec![valid_acl]),
        (
            "large_value",
            EntryKind::Cmd,
            vec![vec![
                b("SET"),
                b("key"),
                Bytes::from(vec![0; 16 * 1024 * 1024 - 2048]),
            ]],
        ),
        (
            "max_serialized_entry",
            EntryKind::Cmd,
            vec![vec![
                b("SET"),
                b("key"),
                Bytes::from(vec![0; crate::node::MAX_ENTRY_LEN - 38]),
            ]],
        ),
    ] {
        let at = Instant::now();
        let mut ready = Vec::new();
        for c in commands {
            ready.push(if crate::proposal::wide(&c) {
                crate::proposal::prepare_wide(c, 0, ready.is_empty(), 1)
                    .await
                    .unwrap()
            } else {
                valkeyraft_cmd::Command::new(c, 1)
            });
        }
        let worker = at.elapsed();
        let profile_commands = ready.clone();
        let at = Instant::now();
        let (entry, _) = crate::proposal::prepare(id, 1, 0, Mode::Quorum, kind, ready).unwrap();
        let prepare = at.elapsed();
        let at = Instant::now();
        let encoded = postcard::to_allocvec(&entry).unwrap();
        let encode = at.elapsed();
        if label == "max_serialized_entry" {
            assert_eq!(encoded.len(), crate::node::MAX_ENTRY_LEN);
        }
        let at = Instant::now();
        let decoded: Entry = postcard::from_bytes(&encoded).unwrap();
        let decode = at.elapsed();
        assert_eq!(decoded.id, id);
        // the exact-limit codec fixture has a shorter timestamp than a live proposal.
        let pass = if label == "max_serialized_entry" {
            None
        } else {
            Some(crate::node::tests::profile_proposal(kind, profile_commands).await)
        };
        eprintln!(
            "case={label} bytes={} worker={worker:?} origin_peer_pass={pass:?} prepare={prepare:?} encode={encode:?} decode={decode:?}",
            encoded.len()
        );
        if let Some((origin, peer)) = pass {
            peaks.extend([origin, peer]);
        }
    }
    let peak = peaks.into_iter().max().unwrap();
    assert!(
        peak < limit,
        "largest measured step {peak:?}, limit {limit:?}"
    );
}
