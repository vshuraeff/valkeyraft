//! scenario tests of the ordering core on a fault-free or scripted simulated network

#[path = "scenarios/changes.rs"]
mod changes;
mod common;

use std::panic::{AssertUnwindSafe, catch_unwind};

use common::Sim;
use common::ledger::Fact;
use valkeyraft_core::config::ConfigBase;
use valkeyraft_core::{
    Ballot, Core, CoreConfig, Heartbeat, Msg, Output, RejectReason, Skip, WalRecord,
};
use valkeyraft_proto::{Entry, EntryId, NodeId, Slot, Value};

fn cluster(seed: u64) -> Sim {
    let mut s = Sim::cluster(seed, 3, |c| {
        c.revoke_window = Some(32);
    });
    s.faults.min_delay = 1;
    s.faults.max_delay = 3;
    s.run_for(200);
    s
}

mod checkpoint {
    use super::*;
    use common::group_frames;
    use std::collections::VecDeque;
    use valkeyraft_core::{
        BadLog, BadVote, CheckpointGroup, GroupRecord, hold, read_group, removable_segments,
    };

    fn vote(slot: Slot, owner: NodeId, ballot: Ballot, value: Value) -> WalRecord {
        WalRecord::Accept {
            ballot,
            owner,
            from: slot,
            to: slot + 1,
            values: vec![(slot, value)],
        }
    }

    fn reload(cfg: &CoreConfig, group: CheckpointGroup, tail: Vec<WalRecord>) -> Core {
        let (head, states, open) = read_group(1, cfg, group_frames(group)).unwrap();
        Core::recover(
            cfg.clone(),
            Some((head, states)),
            open.into_iter().chain(tail),
        )
    }

    fn name(slot: Slot, ballot: Ballot) -> WalRecord {
        WalRecord::Named {
            slot,
            ballot,
            own: ballot.round == 0,
        }
    }

    /// a log of two segments: `before` and `tail` with the group between them
    fn two_segments(
        cfg: &CoreConfig,
        before: &[WalRecord],
        group: CheckpointGroup,
        tail: Vec<WalRecord>,
    ) -> Result<Core, BadLog> {
        let (_, _, open) = read_group(1, cfg, group_frames(group)).unwrap();
        let named = |rec: &WalRecord| matches!(rec, WalRecord::Named { .. });
        let names = open.into_iter().filter(named);
        let records = before.iter().cloned().chain(names).chain(tail);
        Core::try_recover(cfg.clone(), None, records)
    }

    #[test]
    fn higher_entry_preserves_the_own_proposal_at_three_voters() {
        higher_accept(3);
    }

    #[test]
    fn higher_noop_preserves_the_own_proposal_at_five_voters() {
        higher_accept(5);
    }

    fn higher_accept(n: u8) {
        let entry = Value::Entry(common::entry(id(0, 1)).into());
        let first = Ballot::implicit(0);
        let higher = Ballot { round: 1, node: 1 };
        let promise = WalRecord::Promise {
            ballot: higher,
            owner: 0,
            from: 0,
            to: 1,
        };
        let accepted = if n == 5 { Value::Noop } else { entry.clone() };
        let cfg = CoreConfig::new(0, n);
        let highest = WalRecord::Promise {
            ballot: Ballot { round: 2, node: 2 },
            owner: 0,
            from: 0,
            to: 1,
        };
        let records = [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            vote(0, 0, first, entry.clone()),
            promise.clone(),
            vote(0, 0, higher, accepted.clone()),
            highest.clone(),
        ];
        let full = Core::recover(cfg.clone(), None, records.clone());
        let group = full.checkpoint();
        let named = [name(0, first), name(0, higher), highest];
        assert_eq!(group.2[1..], named);
        let mut restored = two_segments(&cfg, &records, group, vec![]).unwrap();
        assert!(restored == full, "LL3 higher accept at N={n}");
        assert_eq!(restored.cursor(), 0);
        restored.on_link_up(0, 1);
        assert!(
            restored
                .drain()
                .iter()
                .any(|out| matches!(out, Output::Send {
                msg: Msg::Propose { slot: 0, value, .. }, .. } if value == &entry))
        );

        // ev-k: the other live quorum can choose the entry with the owner down.
        let live: Vec<NodeId> = if n == 5 { vec![2, 3, 4] } else { vec![1, 2] };
        let mut peers: Vec<_> = live
            .iter()
            .map(|&node| {
                let mut wal = vec![WalRecord::joined(0, 0), WalRecord::Born];
                if n == 5 && node == 3 {
                    wal.push(vote(0, 0, first, entry.clone()));
                } else {
                    wal.push(promise.clone());
                    if n == 3 {
                        wal.push(vote(0, 0, higher, entry.clone()));
                    }
                }
                Core::recover(CoreConfig::new(node, n), None, wal)
            })
            .collect();
        let mut delivered = vec![None; live.len()];
        for tick in 0..400 {
            let now = tick * 25;
            let mut queue = VecDeque::new();
            let mut drain = |peer: &mut Core, index: usize, queue: &mut VecDeque<_>| {
                let out = peer.drain();
                peer.synced();
                for output in out {
                    match output {
                        Output::Deliver { slot: 0, value, .. } => {
                            assert_eq!(value, entry);
                            delivered[index] = Some(value);
                        }
                        Output::Send { to, msg, .. } => queue.push_back((live[index], to, msg)),
                        _ => {}
                    }
                }
            };
            for (index, peer) in peers.iter_mut().enumerate() {
                peer.tick(now);
                drain(peer, index, &mut queue);
            }
            while let Some((from, to, msg)) = queue.pop_front() {
                if let Some(index) = live.iter().position(|&id| id == to) {
                    peers[index].on_message(now, from, msg);
                    drain(&mut peers[index], index, &mut queue);
                }
            }
            if delivered.iter().all(Option::is_some) {
                break;
            }
        }
        assert!(delivered.iter().all(Option::is_some), "EV-K N={n}");
    }

    #[test]
    fn a_later_base_drops_only_a_learned_bound() {
        let cfg = CoreConfig::new(2, 3);
        let value = Value::Entry(common::entry(id(1, 1)).into());
        for accepted in [false, true] {
            let mut wal = vec![WalRecord::joined(0, 0), WalRecord::Born];
            if accepted {
                wal.push(vote(1, 1, Ballot::implicit(1), value.clone()));
            }
            wal.push(WalRecord::Decided {
                values: vec![(1, value.clone())],
            });
            let before = Core::recover(cfg.clone(), None, wal.clone());
            let group = before.checkpoint();
            assert_eq!(group.0.max_seen, Some(1));
            let base = WalRecord::Base {
                base: 3,
                t_eff: Some(5),
                config: Some(at(3)),
            };
            wal.push(base.clone());
            let full = Core::recover(cfg.clone(), None, wal);
            let actual = reload(&cfg, group, vec![base]);
            assert!(actual == full);
            assert_eq!(actual.max_seen(), accepted.then_some(1));
            assert_eq!(actual.max_accepted(), accepted.then_some(1));
        }
    }

    #[test]
    fn an_empty_segment_never_removes_the_decision_at_the_base() {
        let cfg = CoreConfig::new(2, 3);
        let original = Core::recover(
            cfg.clone(),
            None,
            [
                WalRecord::joined(0, 0),
                WalRecord::Born,
                WalRecord::Decided {
                    values: vec![(0, Value::Noop)],
                },
            ],
        );
        assert_eq!(original.cursor(), 1);
        assert_eq!(removable_segments([None, Some(0), None], 0), 1);
        let newest = reload(&cfg, original.checkpoint(), vec![]);
        assert!(
            original != newest,
            "LL3 must see a missing earlier decision"
        );
        assert_eq!(newest.cursor(), 0);
    }

    #[test]
    fn a_flush_reaches_its_cursor_in_both_power_modes() {
        let mut s = cluster(47);
        s.propose(0).expect("node 0 up");
        s.run_for(100);
        assert!(s.core(0).cursor() > 0);
        s.check_flush(0);
        s.rotate(0);
        s.rotate(0);
        s.power_loss(0, 1);
        s.restart(0);
        assert!(s.core(0).cursor() > 0);
    }

    #[test]
    fn a_matching_accept_after_a_decision_survives_a_legal_cut() {
        let cfg = CoreConfig::new(2, 3);
        let value = Value::Entry(common::entry(id(1, 1)).into());
        let mut groups = Vec::new();
        for decided in [true, false] {
            let mut prefix = vec![WalRecord::joined(0, 0), WalRecord::Born];
            let mut values = vec![(4, Value::Entry(common::entry(id(1, 2)).into()))];
            if decided {
                values.insert(0, (1, value.clone()));
            }
            prefix.push(WalRecord::Decided { values });
            let old = Core::recover(cfg.clone(), None, prefix.clone());
            groups.push(old.checkpoint());
            let tail = vec![
                vote(1, 1, Ballot { round: 1, node: 0 }, value.clone()),
                WalRecord::Base {
                    base: 5,
                    t_eff: Some(20),
                    config: Some(at(5)),
                },
            ];
            prefix.extend(tail.clone());
            let full = Core::recover(cfg.clone(), None, prefix);
            assert_eq!(removable_segments([Some(4)], 5), 1);
            let cut = reload(&cfg, old.checkpoint(), tail);
            assert_eq!(
                full.max_accepted(),
                cut.max_accepted(),
                "LL3 reaffirmation, decided={decided}"
            );
            assert!(full == cut);
        }
        assert_eq!(groups[0], groups[1]);
    }

    #[test]
    fn a_repeat_accept_below_the_fence_makes_a_witness() {
        let cfg = CoreConfig::new(2, 3);
        let entry = Value::Entry(common::entry(id(1, 1)).into());
        let values = vec![(1, entry)];
        let mut wal = vec![
            WalRecord::joined(2, 0),
            WalRecord::Born,
            WalRecord::Decided {
                values: values.clone(),
            },
        ];
        let mut c = Core::recover(cfg.clone(), None, wal.clone());
        let witness =
            |c: &Core| valkeyraft_core::own_witness(c.cursor(), c.max_accepted(), c.fence());
        assert_eq!(witness(&c), None);
        c.on_message(
            1,
            0,
            Msg::Accept {
                ballot: Ballot { round: 1, node: 0 },
                owner: 1,
                from: 1,
                to: 2,
                values,
                ring: 0,
            },
        );
        wal.extend(persisted(c.drain()));
        c.synced();
        assert_eq!(c.lowest_open(), None);
        assert_eq!(witness(&c), Some(2));
        assert_eq!(witness(&Core::recover(cfg, None, wal)), Some(2));
    }

    #[test]
    fn rotation_keeps_a_reservation_and_an_open_promise() {
        let cfg = CoreConfig::new(0, 3);
        let promise = WalRecord::Promise {
            owner: 0,
            from: 3,
            to: 4,
            ballot: Ballot { round: 2, node: 1 },
        };
        let initial = Core::recover(
            cfg.clone(),
            None,
            [
                WalRecord::joined(0, 1),
                WalRecord::Born,
                WalRecord::Reserved(9),
                promise.clone(),
            ],
        );
        let group = initial.checkpoint();
        assert_eq!(group.0.next_own, 0);
        assert_eq!(group.0.reserved, 9);
        assert_eq!(group.2, [WalRecord::joined(0, 1), promise]);
        let second = reload(&cfg, group, vec![]);
        assert!(second == initial);
        assert!(reload(&cfg, second.checkpoint(), vec![]) == initial);
        let joining = Core::new(cfg.clone());
        assert!(joining.checkpoint().2.is_empty());
        assert!(reload(&cfg, joining.checkpoint(), vec![]) == joining);
    }

    #[test]
    fn learned_own_entry_bounds_the_skip_without_an_own_accept() {
        let cfg = CoreConfig::new(0, 3);
        let value = Value::Entry(common::entry(id(0, 1)).into());
        let wal = [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            WalRecord::Decided {
                values: vec![(3, value)],
            },
        ];
        let c = Core::recover(cfg, None, wal);
        let (head, _, _) = c.checkpoint();
        assert_eq!(head.noop_from, 4);
        assert_eq!(head.next_own, 0);
        assert_eq!(head.max_seen, Some(3));
        assert_eq!(head.max_accepted, None);
    }

    #[test]
    fn rotation_keeps_the_time_below_the_base_without_the_base_record() {
        let cfg = CoreConfig::new(1, 3);
        let entry = |slot, ts_ms| {
            let entry = Entry {
                ts_ms,
                ..common::entry(id(0, slot))
            };
            Value::Entry(entry.into())
        };
        for stamp in [100, 110] {
            for install in [false, true] {
                let mut wal = vec![WalRecord::joined(0, 0), WalRecord::Born];
                if !install {
                    let mut values: Vec<_> = (0..99).map(|s| (s, Value::Noop)).collect();
                    values.push((99, entry(99, stamp)));
                    wal.push(WalRecord::Decided { values });
                }
                let mut core = Core::recover(cfg.clone(), None, wal.clone());
                core.drain();
                if install {
                    core.install(1, at(100), Some(stamp));
                } else {
                    core.trim(100, Some(stamp));
                }
                wal.extend(persisted(core.drain()));
                let group = core.checkpoint();
                let suffix = WalRecord::Decided {
                    values: vec![(100, entry(100, 90)), (101, entry(101, 120))],
                };
                wal.push(suffix.clone());
                assert_eq!(removable_segments([(!install).then_some(99)], 100), 1);
                let restored = reload(&cfg, group, vec![suffix]);
                assert!(restored == Core::recover(cfg.clone(), None, wal));
                assert_eq!(restored.base_t_eff(), Some(stamp));
                assert_eq!(restored.t_eff_at(100), Some(stamp));
                assert_eq!(restored.t_eff_at(101), Some(120));
            }
        }
    }

    #[test]
    fn rotation_while_revoking_keeps_only_written_rounds() {
        let cfg = CoreConfig::new(0, 3);
        let mut core = Core::recover(
            cfg.clone(),
            None,
            [
                WalRecord::joined(0, 0),
                WalRecord::Born,
                WalRecord::Reserved(3),
            ],
        );
        let mut wal = vec![
            WalRecord::joined(0, 0),
            WalRecord::Born,
            WalRecord::Reserved(3),
        ];
        core.on_message(0, 1, peer(0, 0));
        // the first heartbeat starts settlement, including the local prepare.
        core.tick(0);
        let outputs = core.drain();
        assert!(outputs.iter().any(|out| matches!(
            out,
            Output::Send {
                msg: Msg::Prepare { .. },
                ..
            }
        )));
        wal.extend(persisted(outputs));
        let group = core.checkpoint();
        assert!(group.0.max_round > 0);
        let full = Core::recover(cfg.clone(), None, wal);
        assert!(reload(&cfg, group, vec![]) == full);
    }

    #[test]
    fn the_full_window_writes_its_end_even_when_another_node_owns_it() {
        let mut cfg = CoreConfig::new(2, 3);
        cfg.lead_override = Some(4);
        let mut wal = vec![WalRecord::joined(0, 0), WalRecord::Born];
        let mut live = Core::recover(cfg.clone(), None, wal.clone());
        assert_eq!(live.checkpoint().0.next_own, 0);
        live.on_message(1, 0, peer(0, 0));
        let first = common::entry(id(2, 1));
        live.propose(1, first.clone());
        live.propose(2, common::entry(id(2, 2)));
        let out = live.drain();
        let assigned: Vec<_> = out
            .iter()
            .filter_map(|out| match out {
                Output::Proposed { slot, id } => Some((*slot, *id)),
                _ => None,
            })
            .collect();
        assert_eq!(assigned, [(2, first.id)]);
        wal.extend(persisted(out));
        live.synced();
        assert_eq!((live.cursor(), live.max_seen()), (0, Some(3)));
        let first_group = live.checkpoint();
        assert_eq!(first_group.0.next_own, 3);
        let full = Core::recover(cfg.clone(), None, wal.clone());
        assert_eq!(first_group, full.checkpoint());
        let before = wal.clone();
        assert!(two_segments(&cfg, &before, first_group.clone(), vec![]).unwrap() == full);

        live.tick(3);
        let tail = persisted(live.drain());
        live.synced();
        assert!(tail.contains(&WalRecord::NextOwnSlot(4)));
        wal.extend(tail.clone());
        let full = Core::recover(cfg.clone(), None, wal.clone());
        let group = live.checkpoint();
        assert_eq!(group, full.checkpoint());
        assert_eq!((group.0.next_own, group.0.noop_from), (4, 3));
        assert_eq!((group.0.max_accepted, group.0.max_seen), (Some(2), Some(2)));
        // neither closed segment has a decision, and both groups name the vote in the first one
        let holds = [&first_group, &group].map(|group| hold(None, &group.2));
        assert_eq!(holds, [Some(2), Some(2)]);
        assert_eq!([2, 3].map(|base| removable_segments(holds, base)), [0, 2]);
        assert!(two_segments(&cfg, &before, first_group, tail).unwrap() == full);
        let mut recovered = two_segments(&cfg, &wal, group.clone(), vec![]).unwrap();
        assert!(recovered == full);
        let mut bad = group.clone();
        bad.0.base = bad.0.cursor + 1;
        let error = read_group(47, &cfg, group_frames(bad)).unwrap_err();
        assert!(error.contains("segment 000000000000002f"), "{error}");
        recovered.on_link_up(4, 0);
        let out = recovered.drain();
        assert!(!out.iter().any(|o| matches!(o, Output::Deliver { .. })));
        let proposals: Vec<_> = sent(out)
            .into_iter()
            .filter_map(|(_, msg)| match msg {
                Msg::Propose { slot, value, .. } => Some((slot, value)),
                _ => None,
            })
            .collect();
        assert_eq!(proposals, [(2, Value::Entry(first.into()))]);
    }

    #[test]
    fn a_sparse_ring_keeps_revocation_ends_by_node_id() {
        let mut cfg = CoreConfig::new(11, 3);
        for (member, id) in cfg.base.current.members.iter_mut().zip([4, 9, 11]) {
            member.id = id;
        }
        cfg.base.current.next_id = 12;
        let wal = [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            WalRecord::Promise {
                ballot: Ballot { round: 1, node: 11 },
                owner: 9,
                from: 1,
                to: 2,
            },
            WalRecord::NextOwnSlot(4),
        ];
        let full = Core::recover(cfg.clone(), None, wal);
        let group = full.checkpoint();
        let mut ends = vec![0; 12];
        ends[9] = 2;
        assert_eq!(group.0.revoked_to, ends);
        assert_eq!((group.0.next_own, group.0.noop_from), (4, 0));
        assert!(reload(&cfg, group, vec![]) == full);
    }

    #[test]
    fn the_join_fence_remains_in_max_seen_after_an_install() {
        let cfg = CoreConfig::new(2, 3);
        let mut wal = vec![WalRecord::joined(8, 0), WalRecord::Born];
        let mut live = Core::recover(cfg.clone(), None, wal.clone());
        let before = live.checkpoint();
        assert_eq!(before.0.max_seen, Some(7));
        live.install(1, at(10), None);
        let tail = persisted(live.drain());
        live.synced();
        wal.extend(tail.clone());
        let full = Core::recover(cfg.clone(), None, wal);
        let after = live.checkpoint();
        assert_eq!(after, full.checkpoint());
        assert_eq!((after.0.max_seen, after.0.max_accepted), (Some(7), None));
        assert!(reload(&cfg, before, tail) == full);
        assert!(reload(&cfg, after, vec![]) == full);
    }

    #[test]
    #[should_panic(expected = "checkpoint before the current records were drained")]
    fn a_rotation_refuses_an_undrained_persist() {
        let mut core = Core::new(CoreConfig::new(2, 3));
        core.install(1, at(1), None);
        core.checkpoint();
    }

    #[test]
    fn a_rotation_allows_a_recovered_delivery() {
        let mut core = Core::recover(CoreConfig::new(2, 3), None, [noops(0..1)]);
        assert_eq!(core.checkpoint().0.cursor, 1);
        assert!(matches!(
            core.drain().as_slice(),
            [Output::Deliver { slot: 0, .. }]
        ));
    }

    #[test]
    fn damaged_groups_name_the_segment() {
        let cfg = CoreConfig::new(0, 3);
        let (head, states, _) = Core::new(cfg.clone()).checkpoint();
        let begin = GroupRecord::Segment(head);
        let table = GroupRecord::Configs(states);
        let end = GroupRecord::SegmentEnd {
            configs: 1,
            opens: 0,
        };
        let cases = [
            (vec![begin.clone(), table.clone()], "missing SegmentEnd"),
            (
                vec![
                    begin.clone(),
                    table.clone(),
                    GroupRecord::SegmentEnd {
                        configs: 1,
                        opens: 1,
                    },
                ],
                "counts",
            ),
            (
                vec![begin.clone(), table.clone(), table.clone(), end.clone()],
                "Configs out of order",
            ),
            (vec![begin, end, table], "counts"),
        ];
        for (frames, class) in cases {
            let err = read_group(47, &cfg, frames).unwrap_err();
            assert!(
                err.contains("000000000000002f") && err.contains(class),
                "{err}"
            );
        }
    }

    /// the vote of a name stands before it, with the same ballot. without one the log opens only when the
    /// slot is below its last base, strictly
    #[test]
    fn a_name_without_its_vote_is_refused_at_and_above_the_base() {
        let cfg = CoreConfig::new(0, 3);
        let value = Value::Entry(common::entry(id(0, 1)).into());
        let first = Ballot::implicit(0);
        let [b1, b2] = [1, 2].map(|round| Ballot { round, node: 1 });
        let joined = WalRecord::joined(0, 0);
        let base = |base| WalRecord::Base {
            base,
            t_eff: Some(0),
            config: Some(at(base)),
        };
        let recover = |records: &[WalRecord]| {
            let core = Core::try_recover(cfg.clone(), None, records.iter().cloned());
            core.map_err(|bad| match bad {
                BadLog::Vote(lost) => (lost.record, lost.slot, lost.ballot),
                _ => panic!("{bad}"),
            })
        };
        let own = vote(3, 0, first, value.clone());
        let taken = vote(3, 0, b1, value.clone());
        for (log, lost) in [
            (vec![own.clone(), name(3, first)], None),
            (
                vec![own.clone(), taken.clone(), name(3, first), name(3, b1)],
                None,
            ),
            // another ballot, the vote of the other kind, no vote
            (vec![own.clone(), taken.clone(), name(3, b2)], Some((3, b2))),
            (vec![own.clone(), name(3, b1)], Some((2, b1))),
            (vec![taken.clone(), name(3, first)], Some((2, first))),
            (vec![name(3, first)], Some((1, first))),
            // the vote comes after its name
            (vec![name(3, first), own.clone()], Some((1, first))),
            (vec![name(3, b1), taken.clone(), name(3, b1)], Some((1, b1))),
        ] {
            let log = [vec![joined.clone()], log].concat();
            for (end, covers) in [(None, false), (Some(base(3)), false), (Some(base(4)), true)] {
                let log: Vec<_> = log.iter().cloned().chain(end).collect();
                let got = recover(&log);
                match lost.filter(|_| !covers) {
                    Some((record, ballot)) => assert!(got == Err((record, 3, ballot)), "{log:?}"),
                    None => assert!(got.is_ok(), "{log:?}"),
                }
            }
        }
    }

    /// at round 0 the name of the owner stands in the ballot. an accept that has another one is no source for
    /// the name, and the log that holds it is refused also where no name or a base follows
    #[test]
    fn a_vote_of_round_0_has_the_ballot_of_the_owner() {
        let cfg = CoreConfig::new(2, 3);
        let value = Value::Entry(common::entry(id(0, 1)).into());
        let first = Ballot::implicit(0);
        let promise = |ballot| WalRecord::Promise {
            ballot,
            owner: 0,
            from: 3,
            to: 4,
        };
        let higher = Ballot { round: 1, node: 1 };
        let above = vec![
            promise(higher),
            vote(3, 0, higher, value.clone()),
            promise(Ballot { round: 2, node: 2 }),
        ];
        let base = WalRecord::Base {
            base: 4,
            t_eff: Some(0),
            config: Some(at(4)),
        };
        for node in 0..3 {
            let source = Ballot::implicit(node);
            for before in [vote(3, 0, source, value.clone()), promise(source)] {
                let is_vote = matches!(before, WalRecord::Accept { .. });
                for (after, names) in [
                    (vec![], vec![]),
                    (vec![], vec![name(3, first)]),
                    (above.clone(), vec![name(3, first), name(3, higher)]),
                    (above.clone(), vec![name(3, first), base.clone()]),
                ] {
                    if node == 0 && !is_vote && !names.is_empty() {
                        // a promise is no source, which is the case of the test above
                        continue;
                    }
                    let log = [
                        vec![WalRecord::joined(0, 0), WalRecord::Born, before.clone()],
                        after,
                        names,
                    ];
                    let got = Core::try_recover(cfg.clone(), None, log.concat());
                    let refused = BadLog::Vote(BadVote {
                        record: 2,
                        slot: 3,
                        ballot: source,
                        named: false,
                    });
                    assert_eq!(got.err(), (node != 0).then_some(refused), "{log:?}");
                }
            }
        }
        // a name that no group can hold
        let other = WalRecord::Named {
            slot: 3,
            ballot: Ballot::implicit(1),
            own: true,
        };
        let log = [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            vote(3, 0, first, value),
            other,
        ];
        let lost = Core::try_recover(cfg, None, log).err().unwrap();
        let named = matches!(&lost, BadLog::Vote(vote) if vote.named);
        assert!(named && lost.record() == Some(3));
    }

    #[test]
    fn a_group_has_names_and_no_values() {
        let cfg = CoreConfig::new(0, 3);
        let first = Ballot::implicit(0);
        let higher = Ballot { round: 1, node: 1 };
        let (head, states, _) = Core::new(cfg.clone()).checkpoint();
        let own = |slot, ballot, own| WalRecord::Named { slot, ballot, own };
        let check = |open: &[WalRecord]| {
            let group = (head.clone(), states.clone(), open.to_vec());
            read_group(47, &cfg, group_frames(group)).map(|_| ())
        };
        check(&[name(0, first), name(0, higher), name(3, first)]).unwrap();
        for (open, why) in [
            (vec![vote(0, 0, first, Value::Noop)], "unexpected record"),
            (vec![own(0, first, false)], "invalid open vote"),
            (vec![own(0, higher, true)], "invalid open vote"),
            // slot 1 is not of node 0, and nobody is node 9
            (vec![name(1, first)], "invalid open vote"),
            (
                vec![name(0, Ballot { round: 1, node: 9 })],
                "invalid open vote",
            ),
            (vec![name(0, higher), name(0, first)], "out of order"),
            (vec![name(0, first), name(0, first)], "out of order"),
        ] {
            let error = check(&open).unwrap_err();
            assert!(error.contains(why), "{open:?}: {error}");
        }
    }
}

fn order(sim: &Sim, node: usize) -> Vec<(Slot, EntryId)> {
    sim.nodes[node]
        .delivered
        .iter()
        .enumerate()
        .filter_map(|(s, v)| match v {
            Value::Entry(e) => Some((s as Slot, e.id)),
            _ => None,
        })
        .collect()
}

#[test]
fn revocation_limits_each_prepare_when_the_cursor_is_far_behind() {
    let mut cfg = CoreConfig::new(0, 3);
    cfg.revoke_window = Some(3);
    let mut core = Core::recover(cfg, None, [WalRecord::joined(0, 0), WalRecord::Born]);
    core.tick(0);
    core.drain();
    let mut progress = heartbeat();
    if let Msg::Heartbeat(h) = &mut progress {
        h.max_seen = Some(100);
    }
    core.on_message(601, 1, progress);
    let ranges = core.drain().into_iter().filter_map(|out| match out {
        Output::Send {
            to: 1,
            msg: Msg::Prepare {
                owner: 2, from, to, ..
            },
            ..
        } => Some((from, to)),
        _ => None,
    });
    // one behind the other, without a timer tick and without an answer
    let ranges: Vec<_> = ranges.collect();
    let all = (1..104).step_by(3).map(|lo| (lo, 104.min(lo + 3)));
    assert_eq!(ranges, all.collect::<Vec<_>>());
}

#[test]
fn steady_state_single_proposer_delivers_in_order() {
    let mut sim = cluster(1);
    let ids: Vec<EntryId> = (0..50).map(|_| sim.propose(0).expect("up")).collect();
    sim.quiesce(5_000).expect("settles");
    for n in 0..3 {
        let got: Vec<EntryId> = order(&sim, n).into_iter().map(|(_, id)| id).collect();
        assert_eq!(got, ids, "node {n}");
    }
    assert_eq!(
        sim.kinds.get("prepare"),
        None,
        "no revocation in the steady state"
    );
    assert!(ids.iter().all(|id| sim.chosen.contains_key(id)));
}

#[test]
fn concurrent_proposers_interleave_by_slot() {
    let mut sim = cluster(2);
    let mut ids = Vec::new();
    for _ in 0..10 {
        for n in 0..3 {
            ids.push(sim.propose(n).expect("up"));
        }
    }
    sim.quiesce(5_000).expect("settles");
    let o = order(&sim, 0);
    assert_eq!(o.len(), 30);
    for (slot, id) in &o {
        assert_eq!(slot % 3, id.origin as u64, "slot owned by the origin");
    }
    for n in 0..3 {
        let own: Vec<u64> = o
            .iter()
            .filter(|(_, id)| id.origin == n)
            .map(|(_, id)| id.seq)
            .collect();
        assert_eq!(
            own,
            (1..=10).collect::<Vec<_>>(),
            "origin {n} keeps its own order"
        );
    }
    // the three origins interleave instead of running one after another
    let first: Vec<NodeId> = o.iter().take(6).map(|(_, id)| id.origin).collect();
    assert!(
        first
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            == 3,
        "{first:?}"
    );
    assert_eq!(order(&sim, 1), o);
    assert_eq!(order(&sim, 2), o);
}

#[test]
fn skip_makes_progress_with_idle_nodes() {
    let mut sim = cluster(3);
    let mut ids = Vec::new();
    for _ in 0..20 {
        ids.push(sim.propose(1).expect("up"));
        sim.run_for(20);
    }
    sim.quiesce(5_000).expect("settles");
    assert_eq!(
        sim.kinds.get("prepare"),
        None,
        "idle nodes skip, nobody is revoked"
    );
    for id in &ids {
        let lat = sim.delivered_at[&(1, *id)] - sim.proposed[id];
        assert!(lat <= 10, "delivered at the origin {lat} ms after propose");
    }
}

#[test]
fn revocation_after_crash() {
    revocation_after_crash_with_window(32);
}

#[test]
fn revocation_after_crash_default_window() {
    revocation_after_crash_with_window(1024);
}

fn revocation_after_crash_with_window(window: u64) {
    let mut sim = Sim::cluster(4, 3, |c| c.revoke_window = Some(window));
    sim.run_for(200);
    sim.crash(2, u64::MAX);
    let mut ids = Vec::new();
    for _ in 0..10 {
        ids.push(sim.propose(0).expect("up"));
        ids.push(sim.propose(1).expect("up"));
        sim.run_for(100);
    }
    sim.run_for(2_000);
    assert!(
        sim.kinds.get("prepare").copied().unwrap_or(0) > 0,
        "node 2 got revoked"
    );
    for id in &ids {
        for (n, node) in sim.nodes.iter().enumerate().take(2) {
            assert!(
                node.delivered_ids.contains(id),
                "{id:?} delivered on node {n} while 2 is down"
            );
        }
    }
    let decided_before = sim
        .ledger
        .decided
        .keys()
        .next_back()
        .copied()
        .expect("decided");
    sim.restart(2);
    sim.run_for(500);
    let late: Vec<EntryId> = (0..5).map(|_| sim.propose(2).expect("up")).collect();
    sim.quiesce(10_000).expect("settles");
    for (slot, id) in order(&sim, 0) {
        if late.contains(&id) {
            assert!(
                slot > decided_before,
                "returning node proposes above the revoked range"
            );
        }
    }
    assert!(late.iter().all(|id| sim.chosen.contains_key(id)));
}

#[test]
fn recovery_from_wal() {
    let mut sim = cluster(5);
    for _ in 0..20 {
        sim.propose(0);
        sim.propose(1);
    }
    sim.run_for(30);
    sim.crash(1, 300);
    for _ in 0..10 {
        sim.propose(0);
        sim.propose(2);
    }
    sim.run_for(1_000);
    for _ in 0..5 {
        sim.propose(1);
    }
    sim.quiesce(5_000).expect("settles");

    // a core recovered from a settled wal re-delivers the same log from slot 0
    let cfg = sim.cfgs[0].clone();
    let mut core = Core::recover(cfg, None, sim.nodes[0].wal.clone());
    let replay: Vec<Value> = core
        .drain()
        .into_iter()
        .filter_map(|o| match o {
            Output::Deliver { value, .. } => Some(value),
            _ => None,
        })
        .collect();
    assert_eq!(replay, sim.nodes[0].delivered);
    assert_eq!(core.cursor(), sim.core(0).cursor());
}

#[test]
fn crash_inside_a_drain_keeps_safety_and_liveness() {
    let mut sim = cluster(6);
    for round in 0..20 {
        for _ in 0..5 {
            sim.propose(round % 3);
        }
        sim.arm_crash(round % 3);
        sim.run_for(150);
        sim.heal();
    }
    sim.quiesce(10_000).expect("settles");
    assert!(sim.crashes > 0);
}

#[test]
fn a_node_far_behind_fetches_everything() {
    let mut sim = cluster(7);
    sim.crash(2, u64::MAX);
    // more than one fetch batch (512 slots)
    for _ in 0..250 {
        sim.propose(0);
        sim.propose(1);
    }
    sim.run_for(5_000);
    let before = sim.nodes[1].delivered.clone();
    assert!(before.len() > 512, "{}", before.len());
    sim.restart(2);
    sim.run_for(200);
    let late: Vec<EntryId> = (0..5).map(|_| sim.propose(2).expect("up")).collect();
    sim.run_for(500);
    let late2: Vec<EntryId> = (0..5).map(|_| sim.propose(2).expect("up")).collect();
    sim.quiesce(10_000).expect("settles");
    assert_eq!(sim.nodes[2].delivered[..before.len()], before[..]);
    for id in late.iter().chain(&late2) {
        assert!(sim.rejected.contains(id) || sim.nodes[0].delivered_ids.contains(id));
    }
    assert!(
        late2.iter().all(|id| sim.chosen.contains_key(id)),
        "it proposes again"
    );
}

#[test]
fn fenced_and_joining_nodes_reject_proposals() {
    let mut fresh = Core::new(CoreConfig::new(0, 3));
    let id = EntryId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    fresh.propose(0, common::entry(id));
    assert!(fresh.drain().contains(&Output::ProposeRejected {
        id,
        reason: RejectReason::Joining
    }));

    let mut sim = cluster(8);
    sim.partition(&[0]);
    sim.run_for(2_000);
    assert!(!sim.core(0).has_quorum(sim.now));
    assert!(sim.core(1).has_quorum(sim.now));
    assert_eq!(
        sim.core(1).view().len(),
        2,
        "node 0 left the view of node 1"
    );
    let id = sim.propose(0).expect("up");
    assert!(sim.rejected.contains(&id));
    sim.heal();
    sim.quiesce(5_000).expect("settles");
    assert_eq!(sim.core(0).view().len(), 3);
    let views: Vec<usize> = sim
        .views
        .iter()
        .filter(|(n, _)| *n == 1)
        .map(|(_, v)| v.len())
        .collect();
    assert_eq!(
        views,
        vec![2, 3],
        "node 1 reports node 0 leaving and returning"
    );
}

#[test]
fn restarted_node_does_not_repropose_entries_of_its_previous_incarnation() {
    let mut sim = cluster(11);
    // node 0 still hears its peers (not fenced) but its proposals reach nobody
    sim.cut.insert((0, 1));
    sim.cut.insert((0, 2));
    let lost = sim.propose(0).expect("up");
    assert!(sim.proposed.contains_key(&lost));
    sim.crash(0, u64::MAX);
    sim.cut.clear();
    // the others suspect node 0 and revoke its slots to noop
    sim.run_for(2_000);
    let others: Vec<EntryId> = (0..3).map(|_| sim.propose(1).expect("up")).collect();
    sim.run_for(500);
    sim.restart(0);
    sim.quiesce(10_000).expect("settles");
    assert!(
        sim.nodes.iter().all(|n| !n.delivered_ids.contains(&lost)),
        "a7: lost, not re-proposed"
    );
    assert!(!sim.chosen.contains_key(&lost));
    assert_eq!(sim.reproposals, 0);
    assert!(
        sim.kinds.get("prepare").copied().unwrap_or(0) > 0,
        "node 0 was revoked"
    );
    assert!(
        others
            .iter()
            .all(|id| sim.nodes[0].delivered_ids.contains(id))
    );
}

fn persisted(out: Vec<Output>) -> Vec<WalRecord> {
    out.into_iter()
        .filter_map(|o| match o {
            Output::Persist(r) => Some(r),
            _ => None,
        })
        .collect()
}

fn heartbeat() -> Msg {
    Msg::Heartbeat(Heartbeat {
        joined: true,
        born: true,
        fence: Some(0),
        ..Heartbeat::default()
    })
}

/// voter me of 3 with this fence, after every other one reported; also returns its wal
fn joined(me: NodeId, fence: Slot, round: u32) -> (Core, Vec<WalRecord>) {
    let wal = vec![WalRecord::joined(fence, round), WalRecord::Born];
    let mut c = Core::recover(CoreConfig::new(me, 3), None, wal.clone());
    for p in (0..3).filter(|&p| p != me) {
        c.on_message(0, p, heartbeat());
    }
    c.tick(0);
    c.drain();
    (c, wal)
}

/// a vote of this node: a promise, an accept or a rejection
fn votes(out: &[Output]) -> Vec<&Output> {
    out.iter()
        .filter(|o| match o {
            Output::Persist(r) => matches!(r, WalRecord::Promise { .. } | WalRecord::Accept { .. }),
            Output::Send { msg, .. } => matches!(
                msg,
                Msg::Promise { .. }
                    | Msg::Accepted { .. }
                    | Msg::AcceptedRange { .. }
                    | Msg::Nack { .. }
            ),
            _ => false,
        })
        .collect()
}

fn id(origin: NodeId, seq: u64) -> EntryId {
    EntryId {
        origin,
        incarnation: 1,
        seq,
    }
}

#[test]
fn joining_core_never_votes_and_a_restart_keeps_it_joining() {
    let mut c = Core::new(CoreConfig::new(1, 3));
    let waiting = || Msg::Heartbeat(Heartbeat::default());
    // one of the two other nodes is not enough to join
    c.on_message(0, 0, waiting());
    c.tick(0);
    let prepare = Msg::Prepare {
        ballot: Ballot { round: 1, node: 2 },
        owner: 0,
        from: 0,
        to: 30,
        ring: 0,
    };
    c.on_message(1, 2, prepare);
    c.on_message(
        2,
        0,
        Msg::Propose {
            slot: 3,
            value: Value::Entry(common::entry(id(0, 1)).into()),
            skip_from: 3,
            ring: 0,
        },
    );
    // it still learns decided values
    c.on_message(
        3,
        0,
        Msg::Entries {
            entries: vec![(0, Value::Noop)],
            noops: Vec::new(),
        },
    );
    let out = c.drain();
    assert_eq!(c.fence(), None);
    assert!(votes(&out).is_empty(), "{out:?}");
    let mut wal = persisted(out);
    assert!(wal.iter().any(|r| matches!(r, WalRecord::Decided { .. })));
    // no record but Joined implies joined, not even a promise to a foreign ballot
    wal.push(WalRecord::Promise {
        ballot: Ballot { round: 1, node: 2 },
        owner: 0,
        from: 0,
        to: 30,
    });
    let mut r = Core::recover(CoreConfig::new(1, 3), None, wal);
    assert_eq!(r.fence(), None);
    r.on_message(10, 0, waiting());
    r.propose(11, common::entry(id(1, 1)));
    assert!(r.drain().contains(&Output::ProposeRejected {
        id: id(1, 1),
        reason: RejectReason::Joining
    }));
}

#[test]
fn a_promoted_voter_does_not_vote_below_its_fence() {
    let (mut c, _) = joined(1, 30, 7);
    let v = Value::Entry(common::entry(id(0, 1)).into());
    let below = [
        (
            2,
            Msg::Prepare {
                ballot: Ballot { round: 8, node: 2 },
                owner: 0,
                from: 0,
                to: 30,
                ring: 0,
            },
        ),
        (
            0,
            Msg::Propose {
                slot: 3,
                value: v.clone(),
                skip_from: 3,
                ring: 0,
            },
        ),
        (
            2,
            Msg::Accept {
                ballot: Ballot { round: 8, node: 2 },
                owner: 0,
                from: 0,
                to: 30,
                values: vec![(3, v.clone())],
                ring: 0,
            },
        ),
        // straddling the fence counts as below it
        (
            2,
            Msg::Prepare {
                ballot: Ballot { round: 9, node: 2 },
                owner: 0,
                from: 27,
                to: 60,
                ring: 0,
            },
        ),
    ];
    for (from, msg) in below {
        c.on_message(1, from, msg);
        let out = c.drain();
        assert!(votes(&out).is_empty(), "{out:?}");
    }

    // from the fence on it votes as usual
    c.on_message(
        2,
        2,
        Msg::Prepare {
            ballot: Ballot { round: 10, node: 2 },
            owner: 0,
            from: 30,
            to: 60,
            ring: 0,
        },
    );
    c.on_message(
        3,
        0,
        Msg::Propose {
            slot: 33,
            value: v.clone(),
            skip_from: 33,
            ring: 0,
        },
    );
    let out = c.drain();
    assert!(out.iter().any(|o| matches!(
        o,
        Output::Send {
            to: 2,
            msg: Msg::Promise { from: 30, .. },
            ..
        }
    )));
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::Send {
                msg: Msg::Nack { from: 33, .. },
                ..
            }
        )),
        "slot 33 is promised to round 10: {out:?}"
    );

    // decided values below the fence are learned and delivered, and a fully decided range is
    // safe to vote on again
    let entries: Vec<(Slot, Value)> = (0..30)
        .map(|s| (s, if s == 3 { v.clone() } else { Value::Noop }))
        .collect();
    c.on_message(
        4,
        0,
        Msg::Entries {
            entries,
            noops: Vec::new(),
        },
    );
    let out = c.drain();
    let delivered = out
        .iter()
        .filter(|o| matches!(o, Output::Deliver { .. }))
        .count();
    assert_eq!(delivered, 30);
    assert_eq!(c.cursor(), 30);
    c.on_message(
        5,
        2,
        Msg::Prepare {
            ballot: Ballot { round: 11, node: 2 },
            owner: 0,
            from: 0,
            to: 30,
            ring: 0,
        },
    );
    assert!(c.drain().iter().any(|o| matches!(
        o,
        Output::Send {
            to: 2,
            msg: Msg::Promise { from: 0, .. },
            ..
        }
    )));

    // its own proposals start at the fence
    c.propose(6, common::entry(id(1, 1)));
    let slot = c.drain().iter().find_map(|o| match o {
        Output::Proposed { slot, .. } => Some(*slot),
        _ => None,
    });
    assert!(slot.expect("proposed") >= 30);
}

#[test]
fn chosen_on_positive_ballot_delivers_after_idle_heal() {
    let (mut a, _) = joined(0, 0, 0);
    let (mut b, mut b_wal) = joined(1, 0, 0);
    let (mut c, mut c_wal) = joined(2, 0, 0);
    let entry_id = id(0, 1);
    let sent = |out: &[Output], peer, matches: fn(&Msg) -> bool| {
        out.iter()
            .find_map(|output| match output {
                Output::Send { to, msg, .. } if *to == peer && matches(msg) => Some(msg.clone()),
                _ => None,
            })
            .expect("message sent")
    };

    a.propose(1, common::entry(entry_id));
    let proposal = sent(&a.drain(), 1, |m| matches!(m, Msg::Propose { slot: 0, .. }));

    // b and c promise to revoke a before b receives the proposal. hold c's reply.
    b.on_message(601, 2, heartbeat());
    b.tick(601);
    let out = b.drain();
    let prepare = sent(&out, 2, |m| matches!(m, Msg::Prepare { owner: 0, .. }));
    b_wal.extend(persisted(out));
    c.on_message(602, 1, prepare);
    c_wal.extend(persisted(c.drain()));

    b.on_message(603, 0, proposal);
    let out = b.drain();
    let nack = sent(&out, 0, |m| matches!(m, Msg::Nack { .. }));
    b_wal.extend(persisted(out));
    a.on_message(604, 1, nack);
    a.on_message(604, 2, heartbeat());
    a.tick(604);
    let prepare = sent(&a.drain(), 1, |m| {
        matches!(m, Msg::Prepare { owner: 0, .. })
    });

    // a chooses its entry in a higher ballot with b. b has no round-zero accept.
    b.on_message(605, 0, prepare);
    let out = b.drain();
    let promise = sent(&out, 0, |m| matches!(m, Msg::Promise { .. }));
    b_wal.extend(persisted(out));
    a.on_message(606, 1, promise);
    let accept = sent(&a.drain(), 1, |m| matches!(m, Msg::Accept { .. }));
    b.on_message(607, 0, accept);
    let out = b.drain();
    let accepted = sent(&out, 0, |m| matches!(m, Msg::AcceptedRange { .. }));
    b_wal.extend(persisted(out));
    a.on_message(608, 1, accepted);
    assert!(
        a.drain()
            .iter()
            .any(|o| matches!(o, Output::Chosen { id, slot: 0, .. } if *id == entry_id))
    );

    // a loses its wal before b or c sees its decision, and never returns. b and c keep their wals.
    let mut sim = Sim::cluster(12, 3, |_| {});
    sim.faults.fifo = true;
    sim.lose(0);
    // recovery must also work if the initial heartbeats are lost on reconnect
    sim.faults.drop_ppm = 1_000_000;
    for (i, wal) in [(1, b_wal), (2, c_wal)] {
        sim.power_loss(i, u64::MAX);
        sim.nodes[i as usize].tail = wal;
        sim.sync_tail(i);
    }
    for i in [1, 2] {
        sim.restart(i);
    }
    sim.run_for(5);
    sim.faults.drop_ppm = 0;
    sim.chosen.insert(entry_id, sim.now);
    sim.quiesce(60_000)
        .expect("chosen entry delivered after idle heal");
}

/// deliveries do not wait for learned records, so a whole-cluster power loss can
/// leave no durable decision anywhere while every backend has applied the acknowledged entries.
/// the votes are durable, so the cluster decides the same values again without client input
#[test]
fn whole_cluster_power_loss_without_durable_decisions_redecides_acknowledged_entries() {
    let mut sim = cluster(14);
    sim.lazy_sync_ms = None;
    let ids: Vec<EntryId> = (0..5).map(|_| sim.propose(0).expect("up")).collect();
    sim.run_for(100);
    for id in &ids {
        assert!(sim.chosen.contains_key(id), "{id:?} acknowledged");
        assert!(sim.nodes.iter().all(|n| n.delivered_ids.contains(id)));
    }
    // the slot values through the last acknowledged entry, as delivered before the outage
    let last = order(&sim, 0).last().expect("acknowledged").0 as usize;
    let acknowledged: Vec<(Slot, Value)> = (0..)
        .zip(sim.nodes[0].delivered[..=last].iter().cloned())
        .collect();
    // stronger than a real power loss, which keeps the learned records synced by later votes:
    // no node keeps any decision at all
    for i in 0..3 {
        sim.power_loss(i, u64::MAX);
        sim.nodes[i as usize].wal.retain(|r| !r.learned());
    }
    for i in 0..3 {
        sim.restart(i);
    }
    sim.quiesce(10_000)
        .expect("acknowledged entries decided again after the outage");
    for n in 0..3 {
        let got: Vec<EntryId> = order(&sim, n).into_iter().map(|(_, id)| id).collect();
        assert_eq!(got, ids, "node {n}");
        // the history above survives the outage; each recovered core must deliver every slot
        // through the last acknowledged one again, at the same slots with the same values
        let fresh = &sim.nodes[n].fresh;
        assert!(
            fresh.len() > last,
            "node {n} delivered {} slots after the restart, acknowledged through {last}",
            fresh.len()
        );
        assert_eq!(fresh[..=last], acknowledged[..], "node {n}");
    }
}

/// a8: a heartbeat advertises the highest slot at which this node holds an accept record of an
/// entry (its votes and its own proposals, kept after the slot is decided), not a reservation,
/// a noop accepted in a revocation or a proposal it only heard of
#[test]
fn heartbeat_advertises_the_highest_durably_accepted_entry() {
    let value = |seq| Value::Entry(common::entry(id(1, seq)).into());
    let accept =
        |ballot: Ballot, owner: NodeId, s: Slot, values: Vec<(Slot, Value)>| WalRecord::Accept {
            ballot,
            owner,
            from: s,
            to: s + 1,
            values,
        };
    let wal = vec![
        WalRecord::joined(0, 0),
        WalRecord::Born,
        accept(Ballot::implicit(1), 1, 4, vec![(4, value(1))]),
        accept(Ballot::implicit(0), 0, 3, vec![(3, value(2))]),
        WalRecord::Reserved(300),
        accept(Ballot { round: 1, node: 2 }, 1, 7, Vec::new()),
        WalRecord::Decided {
            values: vec![(4, value(1))],
        },
    ];
    let mut core = Core::recover(CoreConfig::new(0, 3), None, wal);
    assert_eq!(core.max_accepted(), Some(4));
    core.tick(0);
    let advertised = core.drain().into_iter().find_map(|o| match o {
        Output::Send {
            msg: Msg::Heartbeat(Heartbeat { accepted, .. }),
            ..
        } => Some(accepted),
        _ => None,
    });
    assert_eq!(advertised, Some(Some(4)));

    let mut joining = Core::new(CoreConfig::new(0, 3));
    joining.on_message(
        1,
        1,
        Msg::Propose {
            slot: 10,
            value: value(3),
            skip_from: 10,
            ring: 0,
        },
    );
    assert_eq!(joining.max_seen(), Some(10));
    assert_eq!(joining.max_accepted(), None, "heard of, not accepted");
}

/// a heartbeat says whether its sender is a startup witness (a8): never while joining, not
/// below its join fence after a wal loss, and from the fence on
#[test]
fn heartbeat_says_whether_its_sender_is_a_startup_witness() {
    let witness = |c: &mut Core, now: u64| {
        c.tick(now);
        c.drain().into_iter().find_map(|o| match o {
            Output::Send {
                msg: Msg::Heartbeat(Heartbeat { witness, .. }),
                ..
            } => Some(witness),
            _ => None,
        })
    };
    let mut joining = Core::new(CoreConfig::new(1, 3));
    assert_eq!(witness(&mut joining, 0), Some(false));

    let (mut rejoined, _) = joined(1, 30, 7);
    assert_eq!(witness(&mut rejoined, 100), Some(false));
    let entries: Vec<(Slot, Value)> = (0..30).map(|s| (s, Value::Noop)).collect();
    rejoined.on_message(
        150,
        0,
        Msg::Entries {
            entries,
            noops: Vec::new(),
        },
    );
    assert_eq!(witness(&mut rejoined, 200), Some(true));

    let wal = vec![WalRecord::joined(0, 0), WalRecord::Born];
    let mut intact = Core::recover(CoreConfig::new(1, 3), None, wal);
    assert_eq!(witness(&mut intact, 0), Some(true));
}

/// node 0 proposes once to make a reservation durable; its next proposal leaves early. returns
/// the early proposal and the slot; the caller decides who receives it before node 0 loses power
fn early_proposal(sim: &mut Sim) -> (Msg, Slot) {
    sim.propose(0).expect("up");
    sim.run_for(50);
    let now = sim.now;
    let core = sim.nodes[0].core.as_mut().expect("up");
    core.propose(now, common::entry(id(0, 1_000)));
    let out = core.drain();
    let early: Vec<&Msg> = out
        .iter()
        .filter_map(|o| match o {
            Output::Send {
                msg, early: true, ..
            } => Some(msg),
            _ => None,
        })
        .collect();
    assert_eq!(early.len(), 2, "{out:?}");
    let Msg::Propose {
        slot, skip_from, ..
    } = early[0]
    else {
        panic!("only a proposal leaves early: {out:?}");
    };
    assert_eq!(skip_from, slot, "an early proposal carries no skip claim");
    // the owner's vote waits for its accept
    assert!(out.iter().any(|o| matches!(
        o,
        Output::Send {
            msg: Msg::Accepted { .. },
            early: false,
            ..
        }
    )));
    (early[0].clone(), *slot)
}

fn receive(sim: &mut Sim, to: NodeId, from: NodeId, msg: Msg) {
    sim.inject(to, from, msg);
    sim.process(to);
}

/// the early proposal reached one peer and the owner lost power before its accept
/// was durable. that peer must not count the owner's vote, and the restarted owner settles the
/// slot at a higher ballot; here the quorum without that peer settles it as noop
#[test]
fn early_proposal_lost_with_its_owner_is_not_decided_by_one_peer() {
    let mut sim = cluster(15);
    let (propose, slot) = early_proposal(&mut sim);
    sim.power_loss(0, u64::MAX);
    receive(&mut sim, 1, 0, propose);
    sim.run_for(100);
    assert!(
        sim.nodes.iter().all(|n| n.delivered.len() as Slot <= slot),
        "one acceptor is no majority"
    );
    // settle without node 1, then let node 1 back in
    sim.cut_pair(0, 1);
    sim.cut_pair(1, 2);
    sim.restart(0);
    sim.run_for(300);
    assert_eq!(sim.ledger.decided.get(&slot), Some(&Value::Noop));
    // a claim may cover the slot only after a majority settles it at a higher ballot
    let (ballot, since) = sim.ledger.majorities(slot).next().expect("by votes");
    assert!(ballot.round > 0 && since.at <= sim.now);
    sim.clear_cut();
    let late = sim.propose(0).expect("up");
    sim.quiesce(10_000).expect("settles");
    assert!(sim.chosen.contains_key(&late), "the owner proposes again");
}

/// the early proposal reached both peers, which chose it without the owner. the
/// restarted owner has no record of the slot; it must neither propose there nor claim it as noop,
/// and settles it to the chosen value
#[test]
fn early_proposal_chosen_by_the_peers_survives_its_owner() {
    let mut sim = cluster(16);
    let (propose, slot) = early_proposal(&mut sim);
    sim.power_loss(0, u64::MAX);
    receive(&mut sim, 1, 0, propose.clone());
    receive(&mut sim, 2, 0, propose.clone());
    sim.run_for(100);
    let Msg::Propose { value, .. } = propose else {
        unreachable!()
    };
    assert_eq!(
        sim.ledger.decided.get(&slot),
        Some(&value),
        "chosen by the peers"
    );
    sim.restart(0);
    let late = sim.propose(0);
    sim.quiesce(10_000).expect("settles");
    assert_eq!(sim.nodes[0].delivered[slot as usize], value);
    if let Some(late) = late {
        assert!(sim.rejected.contains(&late) || sim.chosen.contains_key(&late));
    }
}

#[test]
fn own_noops_wait_for_the_sync_of_their_claim() {
    let mut c = Core::recover(
        CoreConfig::new(0, 3),
        None,
        vec![WalRecord::joined(0, 0), WalRecord::Born],
    );
    // node 2 claims slot 2; node 1 proposes slot 4 and claims slot 1, which makes node 0 skip 0
    // and 3 with a claim of its own that is not durable yet
    let mut claim = heartbeat();
    if let Msg::Heartbeat(h) = &mut claim {
        h.skip = Skip::new(0, 3);
    }
    c.on_message(1, 2, claim);
    c.on_message(1, 1, heartbeat());
    c.drain();
    c.synced();
    c.on_message(
        2,
        1,
        Msg::Propose {
            slot: 4,
            value: Value::Entry(common::entry(id(1, 1)).into()),
            skip_from: 0,
            ring: 0,
        },
    );
    c.tick(60);
    let out = c.drain();
    let delivered: Vec<(Slot, bool)> = out
        .iter()
        .filter_map(|o| match o {
            Output::Deliver { slot, early, .. } => Some((*slot, *early)),
            _ => None,
        })
        .collect();
    assert_eq!(
        delivered,
        vec![(0, false), (1, false), (2, false), (3, false)],
        "{out:?}"
    );
    // once that batch is durable, a later decision that rests on no vote of node 0 is early
    c.synced();
    c.on_message(
        61,
        1,
        Msg::Decide {
            owner: 1,
            from: 4,
            to: 5,
            values: vec![(4, Value::Entry(common::entry(id(1, 1)).into()))],
        },
    );
    let out = c.drain();
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::Deliver {
                slot: 4,
                early: true,
                ..
            }
        )),
        "{out:?}"
    );
}

#[test]
fn restarted_owner_neither_proposes_nor_claims_its_uncertain_slots() {
    // own slot 3 has a durable accept, so the recorded frontier is 4 and [4, 30) is uncertain
    let accepted = Value::Entry(common::entry(id(0, 7)).into());
    let wal = vec![
        WalRecord::joined(0, 0),
        WalRecord::Born,
        WalRecord::Accept {
            ballot: Ballot::implicit(0),
            owner: 0,
            from: 3,
            to: 4,
            values: vec![(3, accepted)],
        },
        WalRecord::Reserved(30),
    ];
    let mut c = Core::recover(CoreConfig::new(0, 3), None, wal);
    c.on_message(1, 1, heartbeat());
    c.on_message(1, 2, heartbeat());
    c.propose(2, common::entry(id(0, 1)));
    c.tick(2);
    let out = c.drain();
    assert!(out.contains(&Output::ProposeRejected {
        id: id(0, 1),
        reason: RejectReason::Settling
    }));
    for o in &out {
        if let Output::Send {
            msg: Msg::Heartbeat(Heartbeat { skip, .. }),
            ..
        } = o
        {
            assert!(
                skip.to <= 4,
                "claims nothing from the uncertain range: {skip:?}"
            );
        }
        assert!(
            !matches!(o, Output::Persist(WalRecord::NextOwnSlot(s)) if *s > 4),
            "{o:?}"
        );
    }
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::Send {
                msg: Msg::Prepare {
                    owner: 0,
                    from: 4,
                    ..
                },
                ..
            }
        )),
        "settled at a higher ballot: {out:?}"
    );
}

#[test]
fn recovered_core_rebuilds_its_skips_from_next_own_slot() {
    let mut sim = cluster(13);
    // node 0 stays idle: every slot it owns is skipped
    for _ in 0..10 {
        sim.propose(1);
        sim.propose(2);
    }
    sim.quiesce(5_000).expect("settles");
    let wal = sim.nodes[0].wal.clone();
    assert!(
        wal.iter()
            .any(|r| matches!(r, WalRecord::NextOwnSlot(s) if *s > 20))
    );
    let mut core = Core::recover(sim.cfgs[0].clone(), None, wal);
    let replay: Vec<Value> = core
        .drain()
        .into_iter()
        .filter_map(|o| match o {
            Output::Deliver { value, .. } => Some(value),
            _ => None,
        })
        .collect();
    assert_eq!(replay, sim.nodes[0].delivered);
}

#[test]
fn recovered_core_honours_persisted_promise() {
    let higher = Ballot { round: 1, node: 2 };
    let (mut c, mut wal) = joined(1, 0, 0);
    c.on_message(
        1,
        2,
        Msg::Prepare {
            ballot: higher,
            owner: 0,
            from: 0,
            to: 30,
            ring: 0,
        },
    );
    wal.extend(persisted(c.drain()));
    assert!(wal.iter().any(|r| matches!(r, WalRecord::Promise { .. })));

    let mut r = Core::recover(CoreConfig::new(1, 3), None, wal);
    r.tick(10);
    r.drain();
    let id = EntryId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    r.on_message(
        11,
        0,
        Msg::Propose {
            slot: 3,
            value: Value::Entry(common::entry(id).into()),
            skip_from: 3,
            ring: 0,
        },
    );
    let out = r.drain();
    assert!(out.iter().any(|o| matches!(o, Output::Send { to: 0, msg: Msg::Nack { promised, .. }, .. } if *promised == higher)));
    assert!(
        !out.iter()
            .any(|o| matches!(o, Output::Persist(WalRecord::Accept { .. })))
    );
    assert!(!out.iter().any(|o| matches!(
        o,
        Output::Send {
            msg: Msg::Accepted { .. },
            ..
        }
    )));
}

#[test]
fn recovered_core_reports_persisted_accept_in_promise() {
    let id = EntryId {
        origin: 0,
        incarnation: 1,
        seq: 1,
    };
    let value = Value::Entry(common::entry(id).into());
    let (mut c, mut wal) = joined(1, 0, 0);
    c.on_message(
        1,
        0,
        Msg::Propose {
            slot: 3,
            value: value.clone(),
            skip_from: 3,
            ring: 0,
        },
    );
    let out = c.drain();
    // receiving the proposal is not the owner's vote: accepted, not decided
    assert!(
        !out.iter()
            .any(|o| matches!(o, Output::Persist(WalRecord::Decided { .. })))
    );
    wal.extend(persisted(out));
    c.on_message(
        2,
        0,
        Msg::Accepted {
            slot: 3,
            ballot: Ballot::implicit(0),
            skip: Skip::new(3, 3),
        },
    );
    wal.extend(persisted(c.drain()));

    let mut r = Core::recover(CoreConfig::new(1, 3), None, wal);
    r.tick(10);
    r.drain();
    let ballot = Ballot { round: 1, node: 2 };
    r.on_message(
        11,
        2,
        Msg::Prepare {
            ballot,
            owner: 0,
            from: 0,
            to: 30,
            ring: 0,
        },
    );
    let out = r.drain();
    let promise = out.iter().find_map(|o| match o {
        Output::Send {
            to: 2,
            msg: Msg::Promise { decided, .. },
            ..
        } => Some(decided.clone()),
        _ => None,
    });
    // the owner's vote plus this acceptor is a majority of 3: the slot is decided
    assert!(promise.expect("promise").contains(&(3, value.clone())));

    // a higher-ballot accept that is not yet decided survives recovery as an accepted value
    let b1 = Ballot { round: 1, node: 2 };
    let (mut c, mut wal) = joined(1, 0, 0);
    c.on_message(
        1,
        2,
        Msg::Accept {
            ballot: b1,
            owner: 0,
            from: 6,
            to: 7,
            values: vec![(6, value.clone())],
            ring: 0,
        },
    );
    wal.extend(persisted(c.drain()));
    let mut r = Core::recover(CoreConfig::new(1, 3), None, wal);
    r.tick(10);
    r.drain();
    let b2 = Ballot { round: 2, node: 2 };
    let lower = Ballot { round: 1, node: 0 };
    r.on_message(
        11,
        0,
        Msg::Prepare {
            ballot: lower,
            owner: 0,
            from: 0,
            to: 30,
            ring: 0,
        },
    );
    r.on_message(
        12,
        2,
        Msg::Prepare {
            ballot: b2,
            owner: 0,
            from: 0,
            to: 30,
            ring: 0,
        },
    );
    let out = r.drain();
    assert!(out.iter().any(
        |o| matches!(o, Output::Send { to: 0, msg: Msg::Nack { promised, .. }, .. } if *promised == b1)
    ));
    assert!(!out.iter().any(|o| matches!(
        o,
        Output::Send {
            to: 0,
            msg: Msg::Promise { .. },
            ..
        }
    )));
    let accepted = out.iter().find_map(|o| match o {
        Output::Send {
            to: 2,
            msg: Msg::Promise {
                ballot, accepted, ..
            },
            ..
        } if *ballot == b2 => Some(accepted.clone()),
        _ => None,
    });
    assert_eq!(accepted, Some(vec![(6, b1, value)]));
}

#[test]
fn peers_gossip_applied_index() {
    let mut sim = cluster(9);
    for _ in 0..10 {
        sim.propose(2);
    }
    sim.quiesce(5_000).expect("settles");
    let last = sim.core(0).cursor() - 1;
    for n in 0..3 {
        for p in 0..3 {
            assert_eq!(
                sim.core(n).peer_applied(p),
                Some(last),
                "node {n} on peer {p}"
            );
        }
    }
}

/// message rounds from propose to chosen at the origin and to deliver, steady state
#[test]
fn steady_state_latency_in_rounds() {
    let d = 10;
    for (label, slow_peer) in [("symmetric", 0), ("peer 2 slower by 20 ms one way", 20)] {
        let mut sim = Sim::cluster(10, 3, |_| {});
        sim.tick_every = 1;
        sim.faults.min_delay = d;
        sim.faults.max_delay = d;
        for n in 0..2 {
            sim.slow.insert((n, 2), slow_peer);
            sim.slow.insert((2, n), slow_peer);
        }
        sim.run_for(300);
        let ids: Vec<EntryId> = (0..20)
            .map(|_| {
                let id = sim.propose(0).expect("up");
                sim.run_for(37);
                id
            })
            .collect();
        sim.quiesce(5_000).expect("settles");
        let rtt = (2 * d) as f64;
        let rounds = |f: &dyn Fn(&EntryId) -> u64| {
            let v: Vec<f64> = ids
                .iter()
                .map(|id| (f(id) - sim.proposed[id]) as f64 / rtt)
                .collect();
            (
                v.iter().sum::<f64>() / v.len() as f64,
                v.iter().cloned().fold(0.0, f64::max),
            )
        };
        let chosen = rounds(&|id| sim.chosen[id]);
        let origin = rounds(&|id| sim.delivered_at[&(0, *id)]);
        let peer1 = rounds(&|id| sim.delivered_at[&(1, *id)]);
        let peer2 = rounds(&|id| sim.delivered_at[&(2, *id)]);
        eprintln!(
            "latency {label} (rtt {rtt} ms to the fast peer): chosen avg {:.2} max {:.2} rtt; deliver origin avg {:.2} max {:.2}; peer1 avg {:.2}; peer2 avg {:.2}",
            chosen.0, chosen.1, origin.0, origin.1, peer1.0, peer2.0
        );
        assert!(chosen.1 <= 1.0, "chosen after one round trip");
        let slowest = (2 * (d + slow_peer)) as f64 / rtt;
        assert!(
            origin.1 <= slowest,
            "origin delivers after hearing both peers"
        );
    }
}

#[test]
fn node_ids_below_64_keep_their_bytes() {
    let entry = Entry {
        ts_ms: 0,
        ..common::entry(id(63, 5))
    };
    let accept = WalRecord::Accept {
        ballot: Ballot { round: 7, node: 61 },
        owner: 62,
        from: 62,
        to: 126,
        values: vec![(62, Value::Entry(entry.into()))],
    };
    // bytes written when NodeId was u8
    assert_eq!(
        postcard::to_allocvec(&accept).unwrap(),
        [
            1, 7, 61, 62, 62, 126, 1, 62, 1, 63, 1, 5, 0, 0, 0, 0, 1, 1, 3, 107, 54, 51, 1, 2, 4,
            73, 78, 67, 82, 3, 107, 54, 51, 0, 0, 0
        ]
    );
}

/// all nodes agree on a log of 60 entries and some noops
fn long_log(seed: u64) -> Sim {
    let mut sim = cluster(seed);
    for _ in 0..20 {
        for n in 0..3 {
            sim.propose(n).expect("up");
        }
    }
    sim.quiesce(5_000).expect("settles");
    sim
}

/// after sim.held_installs kept a node behind: it installs a file, and every node goes on
fn catches_up(sim: &mut Sim) {
    sim.heal();
    sim.quiesce(10_000).expect("settles");
    sim.propose_everywhere().expect("every node proposes");
    assert!(sim.installs > 0);
}

/// node 0 was cut off while its peers went on and cut their logs above its cursor. its own
/// proposal of that time was revoked
fn behind_every_base(seed: u64) -> (Sim, EntryId) {
    let mut sim = long_log(seed);
    sim.partition(&[0]);
    let lost = sim.propose(0).expect("not fenced yet");
    sim.run_for(1_000);
    for _ in 0..20 {
        sim.propose(1);
        sim.propose(2);
    }
    sim.run_for(1_000);
    let cut = sim.applied(1).min(sim.applied(2)) - 5;
    assert!(cut > sim.applied(0));
    sim.cut_log(1, cut);
    sim.cut_log(2, cut);
    sim.held_installs.insert(0);
    sim.clear_cut();
    (sim, lost)
}

/// EV-L forget-behind: such a node got the same entries above its hole again and again
#[test]
fn a_node_behind_every_base_asks_for_a_file_and_gets_no_entries() {
    let (mut sim, lost) = behind_every_base(21);
    let entries = sim.kinds.get("entries").copied();
    let cursor = sim.core(0).cursor();
    sim.run_for(5_000);
    assert_eq!(sim.core(0).cursor(), cursor);
    assert_eq!(sim.kinds.get("entries").copied(), entries);
    assert!(sim.kinds["compacted"] > 0, "for the proposal of node 0");
    assert!(sim.needs >= 5, "{}", sim.needs);
    catches_up(&mut sim);
    // design D12: node 0 never learns what became of it, and does not propose it again
    assert!(sim.unknown.contains(&lost));
    assert_eq!(sim.reproposals, 0);
}

/// 6.1 liveness: the lowest id is behind a base and waits for its file, and a third node stops. the
/// able node revokes the slots of that one, so nobody waits for the file
#[test]
fn a_node_that_waits_for_a_file_holds_up_no_write() {
    let (mut sim, _) = behind_every_base(22);
    sim.run_for(300);
    sim.crash(2, u64::MAX);
    let ids: Vec<EntryId> = (0..10)
        .map(|_| {
            let id = sim.propose(1).expect("up");
            sim.run_for(200);
            id
        })
        .collect();
    sim.run_for(1_000);
    assert_eq!(sim.installs, 0);
    assert_eq!(sim.core(0).view().len(), 2, "node 0 is in the view");
    for id in &ids {
        assert!(sim.chosen.contains_key(id), "{id:?}");
        assert!(sim.nodes[1].delivered_ids.contains(id), "{id:?}");
    }
    catches_up(&mut sim);
}

/// EV-L hole: logs without the records of their first slots. every node takes its base for the
/// start, and none decides what is gone
#[test]
fn logs_without_their_first_records_leave_no_hole() {
    let mut sim = long_log(23);
    for n in 0..3 {
        sim.cut_log(n, 30 + Slot::from(n));
        sim.crash(n, u64::MAX);
        let wal = &mut sim.nodes[n as usize].wal;
        let before = wal.len();
        wal.retain(|r| match r {
            WalRecord::Decided { values } => values.iter().any(|(s, _)| *s >= 30),
            WalRecord::Noops { to, .. } | WalRecord::Accept { to, .. } => *to > 30,
            _ => true,
        });
        assert!(wal.len() < before);
    }
    for n in 0..3 {
        sim.restart(n);
        let base = 30 + Slot::from(n);
        assert_eq!(sim.core(n).base(), base);
        assert_eq!(sim.nodes[n as usize].fresh.first().map(|f| f.0), Some(base));
    }
    sim.quiesce(5_000).expect("settles");
    sim.propose_everywhere().expect("every node proposes");
    assert_eq!(sim.installs, 0);
}

fn at(slot: Slot) -> ConfigBase {
    ConfigBase {
        at: slot,
        ..ConfigBase::genesis(3)
    }
}

fn noops(slots: std::ops::Range<Slot>) -> WalRecord {
    WalRecord::Decided {
        values: slots.map(|s| (s, Value::Noop)).collect(),
    }
}

/// it hears nodes 1 and 2, and not node 0
fn peer(cursor: Slot, base: Slot) -> Msg {
    Msg::Heartbeat(Heartbeat {
        hears: vec![(1, 3), (2, 3)],
        cursor,
        base,
        have: (base > 0).then_some(cursor),
        joined: true,
        born: true,
        fence: Some(0),
        ..Heartbeat::default()
    })
}

/// node me after slot `cursor` noops, with its log cut to base
fn cut_core(me: NodeId, cursor: Slot, base: Slot) -> Core {
    let mut cfg = CoreConfig::new(me, 3);
    cfg.revoke_window = Some(3);
    let mut core = Core::recover(
        cfg,
        None,
        [WalRecord::joined(0, 0), WalRecord::Born, noops(0..cursor)],
    );
    core.trim(base, Some(0));
    core.tick(0);
    core.drain();
    core.synced();
    core
}

fn sent(out: Vec<Output>) -> Vec<(NodeId, Msg)> {
    out.into_iter()
        .filter_map(|o| match o {
            Output::Send { to, msg, .. } => Some((to, msg)),
            _ => None,
        })
        .collect()
}

/// a question about a slot below the base has one answer and no other effect: no vote, no promise,
/// no entry, no record. a range counts by its start
#[test]
fn nothing_below_the_base_gets_a_vote_or_a_value() {
    let mut core = cut_core(1, 20, 10);
    let higher = Ballot { round: 9, node: 2 };
    let value = Value::Entry(common::entry(id(0, 1)).into());
    let questions = [
        Msg::Propose {
            slot: 9,
            value: value.clone(),
            skip_from: 0,
            ring: 0,
        },
        Msg::Prepare {
            ballot: higher,
            owner: 0,
            from: 8,
            to: 30,
            ring: 0,
        },
        Msg::Accept {
            ballot: higher,
            owner: 0,
            from: 8,
            to: 30,
            values: vec![(9, value.clone())],
            ring: 0,
        },
        Msg::Fetch { from: 9 },
    ];
    for question in questions {
        core.on_message(1, 0, question.clone());
        let answer = Output::Send {
            to: 0,
            msg: Msg::Compacted { base: 10 },
            early: false,
        };
        assert_eq!(core.drain(), [answer], "{question:?}");
    }
    // what answers this node, or tells it a value, does nothing at all
    let told = [
        Msg::Accepted {
            slot: 9,
            ballot: Ballot::implicit(0),
            skip: Skip::new(0, 9),
        },
        Msg::AcceptedRange {
            ballot: higher,
            owner: 0,
            from: 9,
            to: 12,
        },
        Msg::Promise {
            ballot: higher,
            owner: 0,
            from: 9,
            to: 12,
            accepted: vec![(9, higher, value.clone())],
            decided: vec![(9, value.clone())],
            noops: Vec::new(),
        },
        Msg::Nack {
            ballot: Ballot::implicit(1),
            promised: higher,
            owner: 1,
            from: 7,
            to: 8,
            revoked_to: 100,
        },
        Msg::Entries {
            entries: vec![(3, value.clone()), (9, value.clone())],
            noops: Vec::new(),
        },
        Msg::Decide {
            owner: 0,
            from: 9,
            to: 12,
            values: vec![(9, value)],
        },
    ];
    for msg in told {
        core.on_message(1, 0, msg.clone());
        assert_eq!(core.drain(), [], "{msg:?}");
        assert_eq!(core.lowest_open(), None, "{msg:?}");
    }
    // it does not even take the round of a ballot from them
    core.tick(60);
    let bases = sent(core.drain())
        .into_iter()
        .filter_map(|(_, msg)| match msg {
            Msg::Heartbeat(h) => Some(h.base),
            _ => None,
        });
    assert_eq!(bases.collect::<Vec<_>>(), [10; 2]);
    assert_eq!(core.checkpoint().0.max_round, 0);
    // the claim of such an Accepted is learned
    core.on_message(
        1,
        0,
        Msg::Accepted {
            slot: 9,
            ballot: Ballot::implicit(0),
            skip: Skip::new(0, 22),
        },
    );
    assert_eq!(
        persisted(core.drain()),
        [WalRecord::Noops {
            owner: 0,
            from: 20,
            to: 22
        }]
    );
    // from the base on it answers as before
    core.on_message(1, 0, Msg::Fetch { from: 10 });
    let out = sent(core.drain());
    assert!(
        matches!(&out[..], [(0, Msg::Entries { noops, .. })] if noops[0].0 == 10),
        "{out:?}"
    );
}

/// 6.1 liveness: node 1 revokes [10, 13) of node 0, and node 2 has base 11 or 12. the range cannot end,
/// and the next one has to cover slot 12 again
#[test]
fn a_revocation_under_a_base_starts_again_at_the_cursor() {
    let prepares = |out: Vec<Output>| -> Vec<(Slot, Slot)> {
        sent(out)
            .into_iter()
            .filter_map(|(to, msg)| match msg {
                Msg::Prepare {
                    owner: 0,
                    from,
                    to: end,
                    ..
                } if to == 2 => Some((from, end)),
                _ => None,
            })
            .collect()
    };
    // node 1 is not behind base 11, because slot 10 is its own: the next range follows at once
    let mut core = cut_core(1, 10, 0);
    core.on_message(600, 2, peer(10, 0));
    let mut beat = peer(10, 0);
    if let Msg::Heartbeat(h) = &mut beat {
        h.max_seen = Some(12);
    }
    core.on_message(601, 2, beat);
    assert_eq!(prepares(core.drain()), [(10, 13), (13, 16)]);
    core.on_message(602, 2, Msg::Compacted { base: 11 });
    core.tick(650);
    assert_eq!(prepares(core.drain()).first(), Some(&(11, 14)));
    // it is behind base 12, which it knows from a heartbeat or from an answer
    for answer in [Msg::Compacted { base: 12 }, peer(12, 12)] {
        let mut core = cut_core(1, 10, 0);
        core.on_message(600, 2, peer(10, 0));
        let mut beat = peer(10, 0);
        if let Msg::Heartbeat(h) = &mut beat {
            h.max_seen = Some(12);
        }
        core.on_message(601, 2, beat);
        assert_eq!(prepares(core.drain()), [(10, 13), (13, 16)]);
        core.on_message(602, 2, answer);
        for now in [650, 700, 750, 800, 900] {
            core.tick(now);
            assert_eq!(prepares(core.drain()), [], "behind a base of the view");
        }
        core.on_message(901, 2, peer(12, 12));
        core.install(902, at(12), Some(0));
        core.tick(960);
        assert_eq!(prepares(core.drain()).first(), Some(&(12, 15)));
    }
}

/// a node that is behind a base settles none of its own slots below it, neither one at which its
/// cursor is stuck nor one that an earlier life may have used: they are decided, and it fetches them
#[test]
fn own_slots_below_a_base_of_the_view_are_not_revoked() {
    let ranges = |wal: Vec<WalRecord>, base| -> Vec<(Slot, Slot)> {
        let mut core = Core::recover(CoreConfig::new(1, 3), None, wal);
        let mut beat = peer(40, base);
        if let Msg::Heartbeat(h) = &mut beat {
            h.max_seen = Some(39);
        }
        for now in (0..1_000).step_by(50) {
            core.on_message(now, 0, beat.clone());
            core.on_message(now, 2, beat.clone());
            core.tick(now);
        }
        let mut ranges: Vec<(Slot, Slot)> = sent(core.drain())
            .into_iter()
            .filter_map(|(_, msg)| match msg {
                Msg::Prepare {
                    owner: 1, from, to, ..
                } => Some((from, to)),
                _ => None,
            })
            .collect();
        ranges.dedup();
        ranges
    };
    // its own slot 10 lies below its fence, so it cannot claim it
    let stuck = vec![WalRecord::joined(30, 0), WalRecord::Born, noops(0..10)];
    assert_eq!(ranges(stuck.clone(), 0), [(10, 40)]);
    assert_eq!(ranges(stuck, 20), []);
    let uncertain = vec![
        WalRecord::joined(0, 0),
        WalRecord::Born,
        noops(0..5),
        WalRecord::NextOwnSlot(7),
        WalRecord::Reserved(30),
    ];
    assert_eq!(ranges(uncertain.clone(), 0), [(7, 30)]);
    assert_eq!(ranges(uncertain.clone(), 15), [(15, 30)]);
    assert_eq!(ranges(uncertain, 40), []);
}

/// the same when the own base of node 1 passes the start of the range
#[test]
fn a_trim_stops_the_revocations_that_start_below_it() {
    let mut core = cut_core(1, 10, 0);
    core.on_message(600, 2, peer(10, 0));
    let mut beat = peer(10, 0);
    if let Msg::Heartbeat(h) = &mut beat {
        h.max_seen = Some(12);
        // node 2 skips slot 11, and node 1 its own slot 10
        h.skip = Skip::new(8, 12);
    }
    core.on_message(601, 2, beat);
    let mut starts = Vec::new();
    for now in [650, 700, 750, 800, 850, 900] {
        if now == 700 {
            assert_eq!(core.cursor(), 12);
            assert_eq!(starts[0], 10);
            starts.clear();
            core.trim(11, Some(0));
        }
        core.tick(now);
        for (_, msg) in sent(core.drain()) {
            match msg {
                Msg::Prepare { from, .. } if starts.last() != Some(&from) => starts.push(from),
                Msg::Compacted { .. } => panic!("it asks itself"),
                _ => {}
            }
        }
    }
    assert_eq!(starts[0], 12);
    assert!(!starts.contains(&10), "{starts:?}");
}

/// node 0 abstains in its own revocation of the slots of node 1, because slot 1 lies below its
/// fence. the range ends at the fence, also with the window of the server, and the next one begins there
#[test]
fn a_revoker_that_abstains_asks_for_no_slot_above_its_fence() {
    // the other three are the majority without it (r15)
    let mut cfg = CoreConfig::new(0, 5);
    cfg.revoke_window = Some(5);
    let mut core = Core::recover(cfg, None, [WalRecord::joined(2, 0), WalRecord::Born]);
    let mut ranges = Vec::new();
    core.tick(0);
    for now in (50..=1_000).step_by(50) {
        let mut beat = peer(0, 0);
        if let Msg::Heartbeat(h) = &mut beat {
            h.max_seen = Some(if now < 800 { 0 } else { 9 });
            h.hears = [0, 2, 3, 4].map(|p| (p, 3)).into();
        }
        for p in 2..5 {
            core.on_message(now, p, beat.clone());
        }
        core.tick(now);
        for (to, msg) in sent(core.drain()) {
            match msg {
                Msg::Prepare {
                    owner: 1,
                    from,
                    to: end,
                    ..
                } if to == 2 && ranges.last() != Some(&(from, end)) => ranges.push((from, end)),
                _ => {}
            }
        }
        assert!(ranges.iter().all(|r| r.0 >= 2 || r.1 <= 2), "{ranges:?}");
    }
    // every slot from the cursor on is in a range once a proposal lies above it
    ranges.sort_unstable();
    ranges.dedup();
    assert_eq!(ranges[0], (0, 2));
    assert!(ranges.windows(2).all(|r| r[0].1 == r[1].0), "{ranges:?}");
    assert!(ranges.last().is_some_and(|(_, end)| *end > 9), "{ranges:?}");
}

/// 6.1 liveness: node 1 stops right after the Base record of an install. its reservation reaches
/// above its last own slot, below or above the new base
#[test]
fn a_crash_after_the_base_record_leaves_no_uncertain_slot_below_the_base() {
    for (base, settles) in [(60, false), (15, true)] {
        let wal = [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            noops(0..5),
            WalRecord::NextOwnSlot(7),
            WalRecord::Reserved(30),
        ];
        let mut live = Core::recover(CoreConfig::new(1, 3), None, wal.clone());
        live.drain();
        live.install(0, at(base), Some(7));
        let record = persisted(live.drain());
        let expected = WalRecord::Base {
            base,
            t_eff: Some(7),
            config: Some(at(base)),
        };
        assert_eq!(record.first(), Some(&expected));
        let recovered = Core::recover(
            CoreConfig::new(1, 3),
            None,
            wal.into_iter().chain([expected]),
        );
        for mut core in [live, recovered] {
            assert_eq!((core.base(), core.cursor()), (base, base));
            core.on_message(1, 0, peer(base, base));
            core.on_message(1, 2, peer(base, base));
            core.propose(2, common::entry(id(1, 1)));
            core.tick(60);
            let out = core.drain();
            let refused = Output::ProposeRejected {
                id: id(1, 1),
                reason: RejectReason::Settling,
            };
            assert_eq!(out.contains(&refused), settles);
            let mut ranges = Vec::new();
            for (_, msg) in sent(out) {
                match msg {
                    Msg::Prepare { from, .. } => ranges.push(from),
                    Msg::Propose { slot, .. } => assert!(slot >= base && !settles),
                    Msg::Heartbeat(h) => assert!(h.skip.from >= base, "{:?}", h.skip),
                    Msg::Compacted { .. } => panic!("an answer to itself"),
                    _ => {}
                }
            }
            assert_eq!(!ranges.is_empty(), settles);
            assert!(ranges.iter().all(|from| *from >= base), "{ranges:?}");
        }
    }
}

/// 6.1 liveness: node 2 is at slot 0 and has base 0. it holds nothing that node 1 needs, so node 1 asks
/// for a file: at once, and then each suspect_ms
#[test]
fn a_peer_with_an_empty_store_and_base_zero_does_not_qualify() {
    let mut core = cut_core(1, 100, 0);
    let mut needs = Vec::new();
    for now in (50..=1_150).step_by(50) {
        core.on_message(now, 0, peer(600, 500));
        core.on_message(now, 2, peer(0, 0));
        core.tick(now);
        for out in core.drain() {
            match out {
                Output::NeedBase { lowest, donors } => needs.push((now, lowest, donors)),
                Output::Send {
                    msg: Msg::Fetch { .. },
                    ..
                } => panic!("nobody can answer"),
                _ => {}
            }
        }
    }
    let need = |now| (now, 101, vec![(0, 600)]);
    assert_eq!(needs, [need(50), need(550), need(1_050)]);
    // a peer that holds the slot at the cursor ends it, also one that is less far ahead
    core.on_message(1_160, 2, peer(150, 100));
    core.tick(1_600);
    core.on_message(1_601, 2, peer(150, 100));
    core.tick(1_650);
    let out = core.drain();
    assert!(!out.iter().any(|o| matches!(o, Output::NeedBase { .. })));
    assert!(sent(out).contains(&(2, Msg::Fetch { from: 100 })));
}

/// an own entry is chosen above the cursor, another one is not, and an install passes both. no output
/// speaks of them again, and the next proposal lies above the base
#[test]
fn an_install_passes_own_proposals_in_silence() {
    let (mut core, _) = joined(0, 0, 0);
    core.propose(1, common::entry(id(0, 1)));
    core.propose(1, common::entry(id(0, 2)));
    core.drain();
    core.on_message(
        2,
        1,
        Msg::Accepted {
            slot: 3,
            ballot: Ballot::implicit(0),
            skip: Skip::default(),
        },
    );
    let out = core.drain();
    assert!(
        out.iter()
            .any(|o| matches!(o, Output::Chosen { slot: 3, .. }))
    );
    assert_eq!(core.cursor(), 0);
    core.synced();
    // node 0 holds the values of slots 12 and 13 before it gets the file
    let entries = vec![(12, Value::Noop), (13, Value::Noop)];
    core.on_message(
        3,
        1,
        Msg::Entries {
            entries,
            noops: Vec::new(),
        },
    );
    core.drain();
    core.install(4, at(12), Some(7));
    for now in (50..1_000).step_by(50) {
        core.on_message(now, 1, peer(14, 12));
        core.on_message(now, 2, peer(14, 12));
        core.tick(now);
    }
    let out = core.drain();
    // the deliveries above the base rest on its record
    let delivered: Vec<(Slot, bool)> = out
        .iter()
        .filter_map(|o| match o {
            Output::Deliver { slot, early, .. } => Some((*slot, *early)),
            _ => None,
        })
        .collect();
    assert_eq!(delivered, [(12, false), (13, false)]);
    for o in &out {
        let old = match o {
            Output::Chosen { .. } | Output::Proposed { .. } | Output::ProposeRejected { .. } => {
                true
            }
            Output::Send { msg, .. } => matches!(
                msg,
                Msg::Propose { .. } | Msg::Accepted { .. } | Msg::Prepare { .. }
            ),
            _ => false,
        };
        assert!(!old, "{o:?}");
    }
    core.propose(1_001, common::entry(id(0, 3)));
    let slot = core.drain().iter().find_map(|o| match o {
        Output::Proposed { slot, .. } => Some(*slot),
        _ => None,
    });
    assert_eq!(slot, Some(15));
}

/// the core notes the highest stamp at some cursors, and answers as a fold over the whole log does: from slot 0,
/// after a cut between two notes, and after a start from there
#[test]
fn the_t_eff_of_a_slot_is_that_of_the_whole_fold() {
    const SLOTS: Slot = 10_000;
    let stamp = |slot: Slot| slot * 7919 % 10_007;
    let value = |slot| match slot % 5 {
        0 => (slot, Value::Noop),
        _ => {
            let entry = Entry {
                ts_ms: stamp(slot),
                ..common::entry(id(0, slot))
            };
            (slot, Value::Entry(entry.into()))
        }
    };
    let folds: Vec<u64> = (0..SLOTS)
        .scan(0, |latest, slot| {
            if slot % 5 != 0 {
                *latest = stamp(slot).max(*latest);
            }
            Some(*latest)
        })
        .collect();
    let decided = WalRecord::Decided {
        values: (0..SLOTS).map(value).collect(),
    };
    let check = |core: &Core, base: Slot| {
        assert_eq!((core.base(), core.cursor()), (base, SLOTS));
        for slot in 0..=SLOTS {
            let known = (base..SLOTS).contains(&slot);
            let fold = known.then(|| folds[slot as usize]);
            assert_eq!(core.t_eff_at(slot), fold, "slot {slot} above {base}");
            let is_entry = core.stamp_at(slot).map(|(is_entry, _)| is_entry);
            assert_eq!(is_entry, known.then_some(slot % 5 != 0));
        }
    };
    let cfg = || CoreConfig::new(1, 3);
    let mut core = Core::recover(cfg(), None, [WalRecord::joined(0, 0), decided.clone()]);
    check(&core, 0);
    core.drain();
    for base in [3000, 4096, 9000] {
        let below = core.base();
        let gone = core.trim(base, Some(folds[base as usize - 1]));
        assert!(gone.into_iter().eq((below..base).map(value)));
        check(&core, base);
    }
    let records = persisted(core.drain());
    let wal = [WalRecord::joined(0, 0), decided]
        .into_iter()
        .chain(records);
    check(&Core::recover(cfg(), None, wal), 9000);
}

/// slot 99 has the highest stamp below the base, and a later slot has a lower one
#[test]
fn the_t_eff_below_a_base_survives_the_entries_that_gave_it() {
    for stamp in [100, 110] {
        let entry = |slot, ts_ms| {
            let entry = Entry {
                ts_ms,
                ..common::entry(id(0, slot))
            };
            (slot, Value::Entry(entry.into()))
        };
        let last = [entry(99, stamp), entry(100, 90), entry(101, 120)];
        let log = |below: Slot| {
            let mut values: Vec<(Slot, Value)> = (0..below).map(|s| (s, Value::Noop)).collect();
            values.extend(last.iter().filter(|(s, _)| *s >= below).cloned());
            [
                WalRecord::joined(0, 0),
                WalRecord::Born,
                WalRecord::Decided { values },
            ]
        };
        let check = |core: &Core, how: &str| {
            assert_eq!((core.base(), core.cursor()), (100, 102), "{how}");
            assert_eq!(core.base_t_eff(), Some(stamp), "{how}");
            let folds = [99, 100, 101, 102].map(|slot| core.t_eff_at(slot));
            assert_eq!(folds, [None, Some(stamp), Some(120), None], "{how}");
            assert!(core.decided(100).eq(last[1..].iter().map(|(s, v)| (*s, v))));
        };
        let cfg = || CoreConfig::new(1, 3);

        let mut core = Core::recover(cfg(), None, log(99));
        assert_eq!(core.base_t_eff(), Some(0));
        assert_eq!(core.t_eff_at(99), Some(stamp));
        assert_eq!(core.t_eff_at(98), Some(0));
        core.drain();
        core.trim(100, Some(stamp));
        check(&core, "trim");
        let records = persisted(core.drain());
        let record = WalRecord::Base {
            base: 100,
            t_eff: Some(stamp),
            config: None,
        };
        assert_eq!(records, [record]);
        let wal = log(99).into_iter().chain(records);
        check(&Core::recover(cfg(), None, wal), "recovery after a trim");

        // the cursor is below 100, and slots 100 and 101 are here already
        let behind = [
            WalRecord::joined(0, 0),
            WalRecord::Born,
            WalRecord::Decided {
                values: last[1..].to_vec(),
            },
        ];
        let mut core = Core::recover(cfg(), None, behind.clone());
        assert_eq!(core.cursor(), 0);
        core.drain();
        core.install(1, at(100), Some(stamp));
        check(&core, "install");
        let wal = behind.into_iter().chain(persisted(core.drain()));
        check(
            &Core::recover(cfg(), None, wal),
            "recovery after an install",
        );

        // a node without a store has no value below a base, and none above it either
        let mut core = Core::recover(cfg(), None, log(99));
        core.trim(100, None);
        assert_eq!((core.base_t_eff(), core.t_eff_at(101)), (None, None));
    }
}

/// the ledger does not forget what a node learned above a hole and lost before the sync
#[test]
#[should_panic(expected = "I1: slot 7 is Entry")]
fn the_ledger_holds_a_decision_that_its_node_lost() {
    let mut sim = Sim::cluster(42, 3, |_| {});
    sim.run_for(500);
    for (i, value) in [Value::Noop, Value::Entry(common::entry(id(1, 1)).into())]
        .into_iter()
        .enumerate()
    {
        if i > 0 {
            sim.power_loss(2, u64::MAX);
            sim.restart(2);
        }
        receive(&mut sim, 2, 1, entries(7, value));
    }
}

fn entries(slot: Slot, value: Value) -> Msg {
    Msg::Entries {
        entries: vec![(slot, value)],
        noops: Vec::new(),
    }
}

/// a record is judged with what came before it. a Noops leaves out a slot that an earlier
/// Decided has, and no slot that only a later one has
#[test]
fn a_record_is_judged_with_nothing_that_comes_after_it() {
    let value = Value::Entry(common::entry(id(1, 1)).into());
    let values = vec![(1, value.clone())];
    let accept = WalRecord::Accept {
        ballot: Ballot::implicit(1),
        owner: 1,
        from: 1,
        to: 2,
        values: values.clone(),
    };
    let decided = WalRecord::Decided { values };
    let noops = WalRecord::Noops {
        owner: 1,
        from: 1,
        to: 2,
    };
    let start = |voters: &[NodeId]| {
        let mut sim = Sim::cluster(52, 3, |_| {});
        sim.run_for(500);
        sim.lazy_sync_ms = None;
        sim.lost = Some(|_, _, _| true);
        for &i in voters {
            sim.nodes[i as usize].tail.push(accept.clone());
            sim.sync_tail(i);
        }
        sim
    };
    let persist = |recs: &[WalRecord]| recs.iter().cloned().map(Output::Persist).collect();
    // what node 2 has told at the last drain, for the writes below: its younger records too
    let told = |sim: &mut Sim| sim.ledger.know(2, 1, &value);
    type Way<'a> = &'a dyn Fn(&mut Sim, &[WalRecord]);
    let one_drain: Way = &|sim, recs| {
        sim.hold(2, persist(recs));
        sim.process(2);
    };
    let two_drains: Way = &|sim, recs| {
        for rec in recs {
            sim.hold(2, persist(std::slice::from_ref(rec)));
        }
        sim.process(2);
    };
    let one_batch: Way = &|sim, recs| {
        told(sim);
        sim.nodes[2].held.extend(persist(recs) as Vec<Output>);
        sim.process(2);
    };
    let batches: Way = &|sim, recs| {
        told(sim);
        for rec in recs {
            sim.nodes[2].held.push(Output::Persist(rec.clone()));
            sim.process(2);
        }
    };
    let part_of_a_tail: Way = &|sim, recs| {
        told(sim);
        sim.nodes[2].tail.extend(recs.iter().cloned());
        // a crash keeps a prefix
        let keep = recs.len() - usize::from(recs[0] == noops);
        sim.nodes[2].tail.truncate(keep);
        sim.sync_tail(2);
    };
    // with a vote node 2 makes the majority itself, and without one the others have it
    let with_vote = [noops.clone(), accept.clone(), decided.clone()];
    let without = [noops.clone(), decided.clone()];
    let ways = [
        ("one drain", one_drain),
        ("two drains", two_drains),
        ("one batch", one_batch),
        ("batches", batches),
        ("part of a tail", part_of_a_tail),
    ];
    for (voters, recs) in [(&[1][..], &with_vote[..]), (&[0, 1], &without)] {
        for (name, way) in ways {
            let mut sim = start(voters);
            let text = red(|| way(&mut sim, recs));
            assert!(text.starts_with("I1: "), "{name}, {voters:?}: {text}");
            assert!(text.contains("Noop"), "{name}, {voters:?}: {text}");

            // the same records with the range at the end
            let mut right = recs[1..].to_vec();
            right.push(noops.clone());
            let mut sim = start(voters);
            way(&mut sim, &right);
            sim.sync_tail(2);
            assert_eq!(sim.ledger.decided[&1], value, "{name}, {voters:?}");
            let seen = facts(&sim, 1);
            let votes = Fact::Votes(Ballot::implicit(1));
            assert_eq!(seen, [votes, Fact::Recorded(2)], "{name}, {voters:?}");
        }
    }
}

/// a node decides a slot once. two values in its own records are red at the drain, before any fact
#[test]
fn a_node_that_decides_twice_is_red_at_the_drain() {
    let decided = |seq| {
        Output::Persist(WalRecord::Decided {
            values: vec![(1, Value::Entry(common::entry(id(1, seq)).into()))],
        })
    };
    let mut sim = Sim::cluster(53, 3, |_| {});
    sim.run_for(500);
    sim.hold(2, vec![decided(1)]);
    sim.hold(2, vec![decided(1)]);
    assert_eq!(facts(&sim, 1), []);
    let text = red(|| sim.hold(2, vec![decided(2)]));
    assert!(
        text.starts_with("I1: node 2 decides slot 1 as Entry"),
        "{text}"
    );
}

/// why the ledger has a value for this slot
fn facts(sim: &Sim, slot: Slot) -> Vec<Fact> {
    let facts = sim.ledger.facts.get(&slot).into_iter().flatten();
    facts.map(|e| e.fact).collect()
}

/// the text of the assert that f ends with
fn red<T>(f: impl FnOnce() -> T) -> String {
    let panic = catch_unwind(AssertUnwindSafe(f)).err();
    let panic = panic.expect("the ledger saw nothing");
    *panic.downcast::<String>().expect("a formatted text")
}

/// an own vote of node 2 that is not written says nothing about the slots that it
/// covers. a decision with a reason of its own stands, in both orders, and a crash takes it from the
/// node and not from the ledger
#[test]
fn an_unwritten_vote_hides_no_decision_with_another_reason() {
    let accept = |from, owner, range: (Slot, Slot)| {
        let msg = Msg::Accept {
            ballot: Ballot {
                round: 1,
                node: from,
            },
            owner,
            from: range.0,
            to: range.1,
            values: Vec::new(),
            ring: 0,
        };
        (from, msg)
    };
    let mut claim = peer(0, 0);
    if let Msg::Heartbeat(h) = &mut claim {
        h.skip = Skip::new(7, 10);
    }
    let probes = [
        // the vote is about slots of node 0 only, and slot 7 lies in its range
        (
            accept(1, 0, (6, 9)),
            (1, entries(7, Value::Noop)),
            Fact::Injected(1),
        ),
        // the vote is about slot 7 itself, and its owner claims it
        (accept(0, 1, (7, 8)), (1, claim), Fact::Claim),
    ];
    for (vote, reason, fact) in probes {
        for msgs in [
            [vote.clone(), reason.clone()],
            [reason.clone(), vote.clone()],
        ] {
            let mut sim = Sim::cluster(42, 3, |_| {});
            sim.run_for(500);
            for (from, msg) in msgs.clone() {
                sim.inject(2, from, msg);
                sim.drain(2);
            }
            assert_eq!(facts(&sim, 7), [fact], "{msgs:?}");
            sim.power_loss(2, u64::MAX);
            sim.restart(2);
            sim.run_for(200);
            assert_eq!(sim.ledger.decided[&7], Value::Noop);
            sim.check_final().expect("no second value");
            let second = entries(7, Value::Entry(common::entry(id(1, 1)).into()));
            let text = red(|| receive(&mut sim, 2, 0, second));
            assert!(text.starts_with("I1: slot 7 is Entry"), "{text}");
            for fact in [Fact::Injected(0), fact] {
                assert!(text.contains(&format!("{fact:?}")), "{fact:?}: {text}");
            }
        }
    }
}

/// a majority has written its votes, every Accepted is lost and nobody learns of the decision
#[test]
fn the_ledger_holds_a_value_that_nobody_learned() {
    let chosen = || {
        let mut sim = Sim::cluster(43, 3, |_| {});
        sim.run_for(500);
        sim.lost = Some(|_, _, msg| matches!(msg, Msg::Accepted { .. }));
        let id = sim.propose(0).expect("up");
        sim.run_for(20);
        assert_eq!(sim.ledger.entries().next().map(|(_, e)| e.id), Some(id));
        assert_eq!(facts(&sim, 0), [Fact::Votes(Ballot::implicit(0))]);
        assert!(!sim.nodes.iter().any(|n| n.durable.contains(&0)));
        assert!(sim.chosen.is_empty());
        for i in 0..3 {
            sim.power_loss(i, u64::MAX);
        }
        sim.lost = None;
        (sim, id)
    };
    let up = |sim: &mut Sim| {
        for i in 0..3 {
            sim.restart(i);
        }
        sim.quiesce(10_000)
    };
    let (mut sim, id) = chosen();
    up(&mut sim).expect("settles");
    assert_eq!(order(&sim, 1), [(0, id)]);

    // the disks have lied: no vote is left, and the nodes agree on another value
    let (mut sim, _) = chosen();
    for node in &mut sim.nodes {
        node.wal.retain(|r| !matches!(r, WalRecord::Accept { .. }));
    }
    let text = red(|| up(&mut sim).expect("settles"));
    assert!(text.starts_with("I1: slot 0 is Noop by Votes("), "{text}");
    let first = format!("{:?}", Fact::Votes(Ballot::implicit(0)));
    assert!(text.contains(&first), "{text}");
}

/// a node that acts on a decision without votes and without a claim is wrong, also when no other value
/// ever comes
#[test]
fn the_ledger_refuses_a_decision_that_nobody_chose() {
    let value = Value::Entry(common::entry(id(1, 1)).into());
    let start = format!("I1: slot 1 is {value:?}");
    let refused = |text: String, fact: Fact| {
        assert!(text.starts_with(&start), "{text}");
        assert!(text.contains(&format!("by {fact:?}")), "{text}");
        assert!(text.contains("a decision that nobody chose"), "{text}");
    };
    let decided = WalRecord::Decided {
        values: vec![(1, value.clone())],
    };
    let stopped = || {
        let mut sim = Sim::cluster(44, 3, |_| {});
        sim.run_for(500);
        sim.power_loss(2, u64::MAX);
        sim
    };
    // it is written
    let mut sim = stopped();
    sim.nodes[2].tail.push(decided.clone());
    refused(red(|| sim.sync_tail(2)), Fact::Recorded(2));
    // it is written and not synced, above a hole, and the next loss of power takes it back
    for power in [false, true] {
        let mut sim = stopped();
        sim.restart(2);
        sim.lazy_sync_ms = None;
        let now = sim.now;
        let core = sim.nodes[2].core.as_mut().expect("up");
        core.on_message(now, 1, entries(1, value.clone()));
        sim.nodes[2].power_armed = power;
        refused(red(|| sim.process(2)), Fact::Recorded(2));
    }
    // a core has it from a log that the harness did not write: a peer asks for it
    let mut sim = stopped();
    sim.nodes[2].wal.push(decided);
    sim.restart(2);
    let text = red(|| receive(&mut sim, 2, 0, Msg::Fetch { from: 0 }));
    refused(text, Fact::Stated(2));
    // it is told to a core without the hook
    let mut sim = stopped();
    sim.restart(2);
    let now = sim.now;
    let core = sim.nodes[2].core.as_mut().expect("up");
    core.on_message(now, 1, entries(0, Value::Noop));
    core.on_message(now, 1, entries(1, value));
    let text = red(|| sim.process(2));
    assert!(text.contains("by Delivered(2)"), "{text}");
    assert!(text.contains("a decision that nobody chose"), "{text}");
    // a claim leaves without its record (a15)
    let mut sim = stopped();
    let propose = Msg::Propose {
        slot: 2,
        value: Value::Entry(common::entry(id(2, 1)).into()),
        skip_from: 2,
        ring: 0,
    };
    sim.inject(1, 2, propose);
    sim.drain(1);
    let claim = |out: &Output| matches!(out, Output::Persist(WalRecord::NextOwnSlot(_)));
    sim.nodes[1].held.retain(|out| !claim(out));
    let text = red(|| sim.process(1));
    assert!(
        text.starts_with("I1: node 1 claims slot 1 at t=500 and has not written it"),
        "{text}"
    );
}

/// an owner whose log is lost never proposes again, so the ballot 0 has one value too
#[test]
fn a_ballot_has_one_value() {
    let accept = |ballot, seq| WalRecord::Accept {
        ballot,
        owner: 0,
        from: 5,
        to: 6,
        values: vec![(5, Value::Entry(common::entry(id(0, seq)).into()))],
    };
    let write = |sim: &mut Sim, i: NodeId, rec: WalRecord| {
        sim.nodes[i as usize].tail.push(rec);
        sim.sync_tail(i);
    };
    for ballot in [Ballot::implicit(0), Ballot { round: 2, node: 1 }] {
        let mut sim = Sim::cluster(48, 5, |_| {});
        write(&mut sim, 1, accept(ballot, 1));
        let text = red(|| write(&mut sim, 0, accept(ballot, 2)));
        assert!(text.starts_with("I1: node 0 votes for Entry"), "{text}");
    }
}

/// i3 and the end of a run ask for every entry of the ledger, also one that no node tells of
#[test]
fn a_run_ends_with_every_entry_of_the_ledger_on_every_node() {
    let mut sim = Sim::cluster(47, 3, |_| {});
    sim.run_for(500);
    assert!(sim.settled());
    let chosen = id(1, 1);
    sim.inject(2, 1, entries(7, Value::Entry(common::entry(chosen).into())));
    sim.power_loss(2, u64::MAX);
    sim.restart(2);
    sim.run_for(200);
    assert!(sim.nodes.iter().all(|n| n.delivered.is_empty()));
    assert!(!sim.settled());
    let error = sim.check_final().expect_err("nobody has it");
    assert!(error.starts_with("I3: "), "{error}");
    sim.rejected.insert(chosen);
    let error = sim.check_final().expect_err("refused and decided");
    assert!(error.contains("was refused, and slot 7 has it"), "{error}");
}

/// a run is over when each core has the same cursor and each store has all of it. only the core of node 2
/// knows a noop here, and nothing tells of it
#[test]
fn a_run_ends_at_the_common_cursor() {
    let mut sim = Sim::cluster(51, 3, |_| {});
    sim.run_for(500);
    assert!(sim.settled());
    sim.inject(2, 1, entries(0, Value::Noop));
    sim.drain(2);
    assert!(!sim.settled(), "the core of node 2 is ahead");
    sim.process(2);
    assert!(!sim.settled(), "node 2 is ahead");
    sim.quiesce(10_000).expect("settles");
    assert!((0..3).all(|i| sim.applied(i) == sim.core(i).cursor()));
}

/// what a node has learned and not written is compared at once, also without the hook, and it is no fact
#[test]
fn a_node_that_knows_another_value_is_red_before_it_acts() {
    let entry = Value::Entry(common::entry(id(1, 1)).into());
    let mut claim = peer(0, 0);
    if let Msg::Heartbeat(h) = &mut claim {
        h.skip = Skip::new(4, 12);
        h.uid = 2;
    }
    let sim = |value: &Value| {
        let mut sim = Sim::cluster(46, 3, |_| {});
        sim.run_for(500);
        sim.inject(1, 0, entries(7, value.clone()));
        sim
    };
    let tell = |sim: &mut Sim, msg: &Msg| {
        let now = sim.now;
        let core = sim.nodes[2].core.as_mut().expect("up");
        core.on_message(now, 1, msg.clone());
        sim.drain(2);
    };
    for (value, msg) in [
        (&Value::Noop, entries(7, entry.clone())),
        (&entry, claim.clone()),
    ] {
        let mut sim = sim(value);
        let text = red(|| tell(&mut sim, &msg));
        assert!(text.starts_with("I1: node 2 knows slot 7 as "), "{text}");
    }
    // the record of the claim covers slot 7 too, and node 2 has the entry there: not written, then
    // written and not synced
    for write in [Sim::drain, Sim::process] {
        let mut sim = sim(&entry);
        tell(&mut sim, &entries(7, entry.clone()));
        write(&mut sim, 2);
        tell(&mut sim, &claim);
        let noops = |out: &Output| matches!(out, Output::Persist(WalRecord::Noops { from: 4, .. }));
        assert!(sim.nodes[2].held.iter().any(noops));
        assert_eq!(facts(&sim, 4), []);
    }
}

/// node 1 skips its slot 1 for a proposal in slot 2 while slot 0 is open. no Noops, Decided or Deliver
/// names slot 1, and a loss of power can take the skip back. so it is compared at the drain, and with each
/// fact that comes while node 1 holds it. it is no fact itself
#[test]
fn an_own_skip_above_a_hole_is_compared_and_is_no_fact() {
    let entry = Value::Entry(common::entry(id(1, 1)).into());
    let fact = |sim: &mut Sim, value: &Value| sim.inject(0, 1, entries(1, value.clone()));
    let skip = |sim: &mut Sim| {
        let propose = Msg::Propose {
            slot: 2,
            value: Value::Entry(common::entry(id(2, 1)).into()),
            skip_from: 2,
            ring: 0,
        };
        sim.inject(1, 2, propose);
    };
    let start = || {
        let mut sim = Sim::cluster(50, 3, |_| {});
        sim.run_for(500);
        sim.lost = Some(|_, _, _| true);
        sim
    };
    let knows = "I1: node 1 knows slot 1 as Noop, and it is Entry";

    // the fact comes first. a loss of power before the drain hides nothing either
    for look in [Sim::drain, |sim: &mut Sim, i| sim.power_loss(i, u64::MAX)] {
        let mut sim = start();
        fact(&mut sim, &Value::Noop);
        skip(&mut sim);
        look(&mut sim, 1);
        assert_eq!(facts(&sim, 1), [Fact::Injected(1)]);

        let mut sim = start();
        fact(&mut sim, &entry);
        skip(&mut sim);
        let text = red(|| look(&mut sim, 1));
        assert!(text.starts_with(knows), "{text}");
    }

    // the skip comes first: in memory, then written and not sent
    let in_memory = |sim: &mut Sim| {
        skip(sim);
        sim.drain(1);
        let slot_1 = |out: &Output| match out {
            Output::Deliver { slot, .. } => *slot == 1,
            Output::Persist(WalRecord::Decided { values }) => values.iter().any(|(s, _)| *s == 1),
            Output::Persist(WalRecord::Noops { from, to, .. }) => (*from..*to).contains(&1),
            _ => false,
        };
        assert!(!sim.nodes[1].held.iter().any(slot_1));
    };
    let written = |sim: &mut Sim| {
        in_memory(sim);
        let held = std::mem::take(&mut sim.nodes[1].held);
        sim.nodes[1].tail.extend(persisted(held));
        sim.sync_tail(1);
    };
    let state = |change: &dyn Fn(&mut Sim)| {
        let mut sim = start();
        change(&mut sim);
        sim
    };
    // or its log tells it to the next core of node 1
    let restarted = || {
        let mut sim = written_claim();
        sim.restart(1);
        sim
    };
    let states: [&dyn Fn() -> Sim; 3] = [&|| state(&in_memory), &|| state(&written), &restarted];
    for state in states {
        let mut sim = state();
        assert_eq!(facts(&sim, 1), []);
        fact(&mut sim, &Value::Noop);
        assert_eq!(facts(&sim, 1), [Fact::Injected(1)]);

        let mut sim = state();
        let text = red(|| fact(&mut sim, &entry));
        assert!(text.ends_with("and node 1 knows it as Noop"), "{text}");
    }

    // the power has failed before the write: node 1 has never skipped it
    let mut sim = start();
    in_memory(&mut sim);
    sim.power_loss(1, u64::MAX);
    fact(&mut sim, &entry);
    assert_eq!(facts(&sim, 1), [Fact::Injected(1)]);

    // a decision that no record tells is red when the power fails, and so is another one than it tells
    for told in [None, Some(&entry)] {
        let mut sim = start();
        skip(&mut sim);
        sim.nodes[1].core.as_mut().expect("up").drain();
        if let Some(value) = told {
            sim.ledger.know(1, 1, value);
        }
        let text = red(|| sim.power_loss(1, u64::MAX));
        assert_eq!(text, "node 1 holds Noop in slot 1, and no record says so");
    }
}

/// what a test injects is a fact at its arrival, before it is written. a decision that rests on a vote or
/// on a claim of this node is none until the vote is written and the claim has left (a15)
#[test]
fn the_ledger_takes_no_unwritten_vote_and_no_claim_that_stays() {
    let value = Value::Entry(common::entry(id(1, 1)).into());
    let decide = Msg::Decide {
        owner: 1,
        from: 7,
        to: 13,
        values: vec![(7, value.clone())],
    };
    let mut claim = peer(0, 0);
    if let Msg::Heartbeat(h) = &mut claim {
        h.skip = Skip::new(4, 9);
    }
    for (msg, slots) in [
        (entries(7, value), vec![7]),
        (decide, vec![7, 10]),
        (claim, vec![4, 7]),
    ] {
        let mut sim = Sim::cluster(42, 3, |_| {});
        sim.run_for(500);
        sim.inject(2, 1, msg.clone());
        sim.drain(2);
        sim.power_loss(2, u64::MAX);
        assert!(
            sim.ledger.decided.keys().eq(&slots),
            "{msg:?}: {:?}",
            sim.ledger.facts
        );
    }

    // node 2 proposes in slot 2, and the test carries what the network loses. node 1 makes the majority
    // with its own vote, and claims its slot 1
    let mut sim = Sim::cluster(42, 3, |_| {});
    sim.run_for(500);
    sim.lost = Some(|_, _, _| true);
    let proposed = sim.propose(2).expect("up");
    let vote = Msg::Accepted {
        slot: 2,
        ballot: Ballot::implicit(2),
        skip: Skip::default(),
    };
    sim.inject(1, 2, vote);
    let propose = Msg::Propose {
        slot: 2,
        value: Value::Entry(common::entry(proposed).into()),
        skip_from: 2,
        ring: 0,
    };
    sim.inject(1, 2, propose);
    sim.drain(1);
    let decided = |out: &Output| matches!(out, Output::Persist(WalRecord::Decided { values }) if values[0].0 == 2);
    assert!(sim.nodes[1].held.iter().any(decided), "node 1 knows it");
    assert!(sim.ledger.decided.is_empty(), "{:?}", sim.ledger.facts);
    sim.process(1);
    assert_eq!(facts(&sim, 1), [Fact::Claim]);
    let votes = Fact::Votes(Ballot::implicit(2));
    assert_eq!(facts(&sim, 2), [votes, Fact::Recorded(1)]);
}

/// a crash comes between the write of a claim and its message, and after it the node claims slots from above
/// its last proposal only. so the first that anybody learns of the claim is the answer to a Fetch.
#[test]
fn a_claim_leaves_its_owner_with_any_statement() {
    let mut sim = written_claim();
    assert_eq!(facts(&sim, 1), [], "only written");
    sim.restart(1);
    sim.run_for(100);
    assert_eq!(facts(&sim, 1), [], "its heartbeats begin above slot 4");
    receive(&mut sim, 1, 2, Msg::Fetch { from: 0 });
    assert_eq!(facts(&sim, 1), [Fact::Claim, Fact::Stated(1)]);
}

/// node 1 has written that it skips slot 1, and has stopped before anything left it
fn written_claim() -> Sim {
    let mut sim = Sim::cluster(45, 3, |_| {});
    sim.run_for(500);
    sim.lost = Some(|_, _, _| true);
    // node 1 skips slot 1 because of slot 2, and proposes in slot 4
    let propose = Msg::Propose {
        slot: 2,
        value: Value::Entry(common::entry(id(2, 1)).into()),
        skip_from: 2,
        ring: 0,
    };
    sim.inject(1, 2, propose);
    let now = sim.now;
    let core = sim.nodes[1].core.as_mut().expect("up");
    core.propose(now, common::entry(id(1, 1)));
    sim.drain(1);
    let held = std::mem::take(&mut sim.nodes[1].held);
    sim.nodes[1].tail.extend(persisted(held));
    sim.sync_tail(1);
    sim.power_loss(1, u64::MAX);
    sim
}

/// c4: a file above what the log reaches waits. it is in nobody's way, and counts when the log is there
#[test]
fn a_file_above_the_cursor_waits_for_the_log() {
    let mut sim = long_log(32);
    sim.crash(2, u64::MAX);
    for _ in 0..20 {
        sim.propose(0);
        sim.propose(1);
    }
    sim.run_for(3_000);
    let end = sim.applied(1).min(sim.applied(0));
    assert!(end > 100, "{end}");
    sim.cut_log(1, 70);
    // node 2 got the file of slot 90 from a peer, and stopped before the Base record was durable
    let high = sim.right_file(90);
    sim.add_file(2, high);
    sim.crash(0, u64::MAX);
    sim.restart(2);
    let files = |sim: &Sim| -> Vec<Slot> {
        let files = sim.nodes[2].files.iter();
        files.map(|f| f.next).collect()
    };
    assert_eq!((sim.core(2).base(), sim.nodes[2].have), (0, None));
    while sim.installs == 0 {
        assert!(sim.now < 20_000);
        sim.run_for(1);
    }
    assert_eq!((sim.core(2).base(), sim.nodes[2].have), (70, Some(70)));
    assert_eq!(files(&sim), [70, 90]);
    assert_eq!(sim.woken, 0);
    sim.run_for(1_000);
    assert!(sim.applied(2) >= 90);
    assert_eq!((sim.core(2).base(), sim.nodes[2].have), (70, Some(90)));
    assert_eq!(sim.woken, 1);
    // the same slot is the same file, and the next file makes it the older one
    sim.add_file(2, high);
    assert_eq!(files(&sim), [70, 90]);
    sim.take_base(2);
    assert_eq!(sim.core(2).base(), 90);
    sim.heal();
    sim.quiesce(10_000).expect("settles");
    sim.propose_everywhere().expect("every node proposes");
}

/// a file needs a connection: no transfer through a partition, one way or both, or from a node that is
/// down
#[test]
fn a_file_does_not_pass_a_partition() {
    let mut sim = long_log(33);
    sim.take_base(0);
    for link in [(0, 1), (1, 0)] {
        sim.cut.insert(link);
        sim.adopt(1, 0);
        assert_eq!((sim.adopts, sim.nodes[1].files.len()), (0, 0), "{link:?}");
        sim.clear_cut();
    }
    sim.adopt(1, 0);
    assert_eq!((sim.adopts, sim.nodes[1].files.len()), (1, 1));
    sim.crash(0, u64::MAX);
    sim.adopt(2, 0);
    assert_eq!(sim.adopts, 1);
}
