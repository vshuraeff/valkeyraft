use super::*;
use crate::basefile::Prior;
use crate::wal::{self, lock_stopped, publish_segment};
use sha2::{Digest, Sha256};
use valkeyraft_core::config::{Birth, Recovery, Role};
use valkeyraft_proto::Op;

/// the ordinary checkpoint immediately before the planned decisions. the oldest group can
/// be incomplete after a cut, so it cannot supply the state at this cursor.
pub(super) struct RecoveryStart {
    pub cursor: Slot,
    pub states: Vec<ConfigState>,
    pub index: usize,
    pub record: u64,
    pub joined: bool,
    pub born: bool,
}

impl Replay {
    fn stopped_log(config: &Config, cfg: &CoreConfig, segments: &[(u64, u64)]) -> Result<Self> {
        let mut replay = Replay {
            compares: true,
            ..Replay::default()
        };
        let torn = wal::read_log(&config.wal_dir, segments, |seq, bytes, _| {
            replay
                .frame(config, cfg, seq, bytes)
                .map_err(io::Error::other)
        })?;
        if let Some(torn) = torn {
            ensure!(
                !torn.hides_record,
                "damage before a whole WAL record. Do not start this node"
            );
            bail!("incomplete WAL. Start the node normally once, stop it and run recovery again");
        }
        Ok(replay)
    }

    pub(super) fn change_history(
        &mut self,
        cfg: &Config,
        place: Place,
        recovery: Recovery,
    ) -> Result<()> {
        let start = self
            .recovery_start
            .take()
            .context("missing recovery checkpoint")?;
        let decisions = &self.records[start.index..];
        ensure!(
            place.record - start.record - 1 == decisions.len() as u64,
            "unexpected record before recovery"
        );
        let h = &mut self.journal.header;
        h.may_recover(start.cursor)?;
        let mut state = start
            .states
            .last()
            .context("missing recovery configuration")?
            .clone();
        let birth = h.markers.iter().find_map(|r| match r {
            PeerRecord::Birth(b) => Some(b),
            _ => None,
        });
        ensure!(
            birth.is_none_or(|b| Some(b.lineage(&cfg.cluster_name)) == h.lineage)
                && valkeyraft_core::config::named_uid(&start.states, birth, cfg.node_id)
                    == Some(h.uid),
            "recovery voter differs from the old lineage or wal uid"
        );
        ensure!(
            start.joined
                && (start.born
                    || state
                        .voters()
                        .any(|m| m.id == cfg.node_id && m.uid == Some(h.uid)))
                && h.markers
                    .iter()
                    .all(|r| !matches!(r, PeerRecord::Lost { .. } | PeerRecord::RolledBack { .. })),
            "recovery of a stopped or unjoined voter"
        );
        let mut cursor = start.cursor;
        for record in decisions {
            let WalRecord::Decided { values } = record else {
                bail!("unexpected record before recovery")
            };
            ensure!(!values.is_empty(), "empty recovery decision");
            for (slot, value) in values {
                ensure!(
                    *slot == cursor,
                    "missing recovery decision at slot {cursor}"
                );
                cursor = cursor
                    .checked_add(1)
                    .context("recovery boundary overflow")?;
                if let Value::Config(change) = value
                    && let Ok(next) = state.change(*slot, change)
                {
                    state = next;
                }
            }
        }
        let birth = recovery
            .birth(h.lineage, cfg.node_id, h.uid, cursor, &state)
            .map_err(anyhow::Error::msg)?;
        // A cut can remove an out-of-order configuration decision. If the crash came before
        // its Epoch was written, this group still carries the state when the gap was filled.
        // The ordinary core walk checks all these epochs again above the final base.
        for state in start.states {
            if state.epoch <= self.epoch.0 {
                continue;
            }
            ensure!(
                self.epoch.0.checked_add(1) == Some(state.epoch) && self.epoch.1 < state.start,
                "missing epoch before recovery checkpoint"
            );
            self.epoch = (state.epoch, state.start);
            self.records.push(WalRecord::Epoch(state));
            self.places.push(place);
        }
        self.epoch = (state.epoch, state.start);
        self.original_lineage.get_or_insert(recovery.old);
        h.recover_history(recovery, start.cursor, birth, &cfg.cluster_name)?;
        self.journal.born = true;
        self.required = self.required.max(cursor);
        Ok(())
    }

    pub(super) fn replay_config(&self, mut cfg: CoreConfig) -> CoreConfig {
        cfg.uid = self.journal.header.uid;
        cfg.lineage = self.original_lineage.or(self.journal.header.lineage);
        cfg.recovery_next = self.start_boundary;
        self.journal.header.first_config(cfg)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct History {
    pub(super) next: Slot,
    cursor: Slot,
    incarnation: u64,
    pub(super) prior: Vec<Prior>,
}

impl History {
    pub(super) fn check(
        &self,
        header: &Header,
        head: &Checkpoint,
        incarnation: u64,
        cfg: &Config,
    ) -> Result<()> {
        let birth = header.markers.iter().find_map(|r| match r {
            PeerRecord::Birth(b) => Some(b),
            _ => None,
        });
        ensure!(
            birth.is_some_and(|b| b.first.origin.is_some()
                && b.first.start == self.next
                && b.uids.as_slice() == [(cfg.node_id, header.uid)]
                && Some(b.lineage(&cfg.cluster_name)) == header.lineage),
            "invalid recovery birth in checkpoint"
        );
        ensure!(
            head.born
                && self.cursor <= self.next
                && self.next <= head.cursor
                && self.incarnation <= incarnation,
            "invalid recovery boundary in checkpoint"
        );
        ensure!(
            self.prior.len() <= 8
                && self.prior.iter().enumerate().all(|(i, p)| {
                    head.base <= p.cursor
                        && p.cursor <= p.next
                        && p.next <= self.next
                        && Some(p.lineage) != header.lineage
                        && self.prior[..i]
                            .iter()
                            .all(|earlier| earlier.lineage != p.lineage && earlier.next < p.cursor)
                }),
            "invalid prior lineages in checkpoint"
        );
        ensure!(
            self.prior
                .last()
                .map_or(head.base > self.cursor, |p| (p.cursor, p.next)
                    == (self.cursor, self.next)),
            "missing recovery lineage in checkpoint"
        );
        Ok(())
    }
}

impl Header {
    fn may_recover(&self, cursor: Slot) -> Result<()> {
        if let Some(history) = &self.history {
            ensure!(
                self.incarnation > history.incarnation && cursor > history.next,
                "the recovered node must start and decide a slot before another recovery"
            );
            ensure!(
                history.prior.len() < 8,
                "eight prior lineages remain; start the node and let it make its own base files first"
            );
        }
        Ok(())
    }

    pub(super) fn recover_history(
        &mut self,
        recovery: Recovery,
        cursor: Slot,
        birth: Birth,
        cluster: &str,
    ) -> Result<()> {
        let lineage = birth.lineage(cluster);
        let mut prior = self
            .history
            .take()
            .map(|history| history.prior)
            .unwrap_or_default();
        ensure!(
            prior.iter().all(|p| p.lineage != lineage) && recovery.old != lineage,
            "recovery repeats a lineage"
        );
        prior.push(Prior {
            lineage: recovery.old,
            cursor,
            next: recovery.next,
        });
        self.history = Some(History {
            next: recovery.next,
            cursor,
            incarnation: self.incarnation,
            prior,
        });
        self.markers.clear();
        self.install = None;
        self.mark(PeerRecord::Birth(birth));
        self.lineage = Some(lineage);
        Ok(())
    }
}

/// flush the warning before any write to the log, also when stdout is a pipe
pub fn recover_one(
    config: &Config,
    recovery_id: &str,
    accept_loss: bool,
    mut out: impl io::Write,
) -> Result<()> {
    ensure!(
        !recovery_id.trim().is_empty(),
        "give a nonempty --recovery-id"
    );
    let other = "keep every directory. If recovery is impossible, restore a backup or salvage the kept backend";
    let stopped = StoppedRecovery::open(config).context(other)?;
    let Plan {
        decisions,
        last,
        gaps,
        removed,
    } = stopped.plan().context(other)?;
    let cursor = stopped.core.cursor();
    let base = stopped.core.base();
    let last = match last {
        None => "none".to_owned(),
        // the number counts like that of another log, where a "none" would look like an empty one
        Some(slot) if slot < base => {
            format!(
                "{slot} (below the base: the base file holds it, and the log has no slot after it)"
            )
        }
        Some(slot) => slot.to_string(),
    };
    let next = cursor + decisions.len() as u64;
    writeln!(
        out,
        "Node {} of {} will decide slots [{cursor}, {next}) alone and become the only voter.\n\
         base: {base}\n\
         last held slot: {last}\n\
         missing slots below it: {gaps}\n\
         ids to remove: {removed:?}\n\
         Writes that only other nodes held will be lost, even acknowledged writes.\n\
         This log can also lack local writes acknowledged before sync.\n\
         A node of the old cluster that still runs can serve different data. It can also take a new node into the\n\
         old history. Keep all old nodes stopped.",
        config.node_id,
        crate::shown(&config.cluster_name)
    )?;
    out.flush()?;
    ensure!(
        accept_loss,
        "nothing written. Recovery requires --accept-loss"
    );
    let lineage = stopped
        .publish(recovery_id, &decisions)
        .context("check wal-info before you retry. Keep every directory")?;
    writeln!(
        out,
        "New lineage {:032x} at slot {next}",
        u128::from_be_bytes(lineage)
    )?;
    Ok(())
}

struct Plan {
    decisions: Vec<(Slot, Value)>,
    /// it can be the one below the base. none: the log holds no slot at all
    last: Option<Slot>,
    gaps: usize,
    removed: Vec<NodeId>,
}

/// exclusive ownership of an existing stopped log. opening it only reads its files.
pub struct StoppedRecovery<'a> {
    _lock: File,
    config: &'a Config,
    core: Core,
    header: Header,
    segments: Vec<(u64, u64)>,
    seq: u64,
}

impl<'a> StoppedRecovery<'a> {
    pub fn open(config: &'a Config) -> Result<Self> {
        let lock = lock_stopped(&config.wal_dir).context("cannot lock the stopped node")?;
        let segments = wal::segments_of(&config.wal_dir)?;
        let &(last, _) = segments.last().context("no WAL segments")?;
        let seq = last
            .checked_add(1)
            .context("WAL segment numbers exhausted")?;
        let cfg = core_config(config, 0);
        let mut replay = Replay::stopped_log(config, &cfg, &segments)?;
        let (mut core, _) = replay.recover(config)?;
        let header = replay.journal.header;
        let newest = core.config_at(core.cursor());
        ensure!(
            core.stopped().is_none()
                && replay.journal.joined
                && core.named_uid(config.node_id) == Some(header.uid)
                && core
                    .birth()
                    .is_none_or(|b| Some(b.lineage(&config.cluster_name)) == header.lineage)
                && core.role() == Role::Member
                && (replay.journal.born
                    || newest
                        .newest()
                        .members
                        .iter()
                        .any(|m| m.id == config.node_id && m.uid == Some(header.uid))),
            "recovery needs a joined live data voter; restore a backup or salvage the backend"
        );
        ensure!(header.lineage.is_some(), "WAL has no lineage");
        header.may_recover(core.cursor())?;
        core.drain();
        Ok(Self {
            _lock: lock,
            config,
            core,
            header,
            seq,
            segments,
        })
    }

    pub fn core(&self) -> &Core {
        &self.core
    }

    fn plan(&self) -> Result<Plan> {
        use valkeyraft_proto::{ChangeId, ConfigChange};

        let me = self.config.node_id;
        let mut next = self.core.cursor();
        let mut state = self.core.config_at(next).newest().clone();
        let mut plan = Vec::new();
        let mut gaps = 0;
        let mut removed = Vec::new();
        for (slot, input) in self.core.recovery_inputs() {
            gaps += usize::from(input.is_none());
            let value = input.unwrap_or(&Value::Noop);
            if let Value::Config(change) = value
                && let Ok(changed) = state.change(slot, change)
            {
                if let Op::Remove { id } = change.op {
                    removed.push(id);
                }
                state = changed;
            }
            plan.push((slot, value.clone()));
            next = slot.checked_add(1).context("recovery boundary overflow")?;
        }
        ensure!(
            state.role(me) == Role::Member,
            "a held change removes this data voter"
        );
        let last = next.checked_sub(1);
        loop {
            // wait for the last change too. the new ring must be active at the birth.
            plan.extend((next..state.start).map(|slot| (slot, Value::Noop)));
            next = next.max(state.start);
            let Some(other) = state.members.iter().find(|m| m.id != me) else {
                return Ok(Plan {
                    decisions: plan,
                    last,
                    gaps,
                    removed,
                });
            };
            removed.push(other.id);
            let change = ConfigChange {
                id: ChangeId {
                    origin: me,
                    incarnation: 0,
                    seq: next,
                },
                expects: state.epoch,
                op: Op::Remove { id: other.id },
            };
            state = state
                .change(next, &change)
                .map_err(|_| anyhow::anyhow!("cannot remove a member at slot {next}"))?;
            plan.push((next, Value::Config(change)));
            // change checked that the new start fits and is above this slot
            next += 1;
        }
    }

    /// decisions begin at the old cursor, even when this wal already knows a slot beyond a gap.
    pub fn publish(self, recovery_id: &str, decisions: &[(Slot, Value)]) -> Result<Lineage> {
        self.publish_with(recovery_id, decisions, &Failpoints::new(false))
    }

    fn publish_with(
        self,
        recovery_id: &str,
        decisions: &[(Slot, Value)],
        points: &Failpoints,
    ) -> Result<Lineage> {
        let old = self.header.lineage.context("WAL has no lineage")?;
        let mut salt = [0; 16];
        File::open("/dev/urandom")?.read_exact(&mut salt)?;
        let mut hash = Sha256::new_with_prefix(b"valkeyraft recover");
        hash.update(old);
        hash.update(recovery_id.as_bytes());
        hash.update(salt);
        let mut origin = Lineage::default();
        let len = origin.len();
        origin.copy_from_slice(&hash.finalize()[..len]);
        let cursor = self.core.cursor();
        let next = cursor
            .checked_add(decisions.len().try_into()?)
            .context("recovery boundary overflow")?;
        let recovery = Recovery {
            old,
            next,
            uid: self.header.uid,
            origin,
        };
        let required = self.core.recovery_slots();
        let mut forced = 0;
        for (i, (slot, value)) in required.enumerate() {
            ensure!(
                decisions
                    .get(i)
                    .is_some_and(|d| d.0 == slot && &d.1 == value),
                "recovery plan omits or changes the value held at slot {slot}"
            );
            forced += 1;
        }
        let mut state = self.core.config_at(cursor).newest().clone();
        let mut frames = self
            .header
            .encode(self.config, self.seq, self.core.checkpoint())?;
        for (i, (slot, value)) in decisions.iter().enumerate() {
            ensure!(
                *slot == cursor + i as u64,
                "recovery plan has a gap at slot {}",
                cursor + i as u64
            );
            if i >= forced {
                ensure!(
                    (value == &Value::Noop && *slot < state.start)
                        || matches!(value, Value::Config(c)
                    if matches!(c.op, Op::Remove { id } if id != self.config.node_id)
                        && state.change(*slot, c).is_ok()),
                    "recovery plan introduces a value other than a removal or noop at slot {slot}"
                );
            }
            if let Value::Config(change) = value
                && let Ok(changed) = state.change(*slot, change)
            {
                state = changed;
            }
        }
        group::parts(decisions.iter().cloned(), |values| {
            let record = Record::Core(WalRecord::Decided { values });
            frames.push(postcard::to_allocvec(&record)?);
            Ok(())
        })?;
        frames.push(postcard::to_allocvec(&Record::Core(WalRecord::Recovery(
            recovery,
        )))?);
        // feed the whole proposed log to the same reader that the next start uses.
        // a checkpoint omits values, so checking the proposed segment alone is insufficient.
        let cfg = core_config(self.config, 0);
        let mut replay = Replay::stopped_log(self.config, &cfg, &self.segments)?;
        for frame in &frames {
            replay.frame(self.config, &cfg, self.seq, Some(frame))?;
        }
        replay.frame(self.config, &cfg, self.seq, None)?;
        let (candidate, _) = replay.recover(self.config)?;
        let lineage = candidate
            .life()
            .lineage
            .context("recovery produced no lineage")?;
        let log = self.config.wal_dir.join("log");
        wal::sync_predecessor(&log, self.seq - 1)?;
        points.hit(crate::failpoints::Failpoint::AfterActiveSync);
        publish_segment(&log, self.seq, &frames, points)?;
        Ok(lineage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::tests::until_free;

    fn started(voters: usize) -> (tempfile::TempDir, Config, Lineage) {
        let dir = tempfile::tempdir().unwrap();
        let (c, old) = start_in(&dir, voters);
        (dir, c, old)
    }

    fn start_in(dir: &tempfile::TempDir, voters: usize) -> (Config, Lineage) {
        let mut c = super::super::tests::config(dir);
        c.peers.truncate(voters - 1);
        let (mut wal, core, journal) = open(&c, &Status::new(&c)).unwrap();
        let mut uids = vec![(c.node_id, journal.header.uid)];
        uids.extend(c.peers.iter().map(|peer| (peer.id, u64::from(peer.id))));
        let birth = Birth {
            first: valkeyraft_core::config::First::of(core.table().0, None),
            uids,
        };
        let old = birth.lineage(&c.cluster_name);
        write(
            &mut wal,
            [
                Record::Peer(PeerRecord::Birth(birth)),
                Record::Lineage(old),
                Record::Core(&WalRecord::joined(0, 0)),
                Record::Core(&WalRecord::Born),
            ],
        )
        .unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        (c, old)
    }

    #[test]
    fn three_voters_recover_as_one_and_rotate_with_the_original_node_file() {
        use valkeyraft_core::config::LEAD;

        let (_dir, c, old) = started(3);
        let mut output = Vec::new();
        recover_one(&c, "last", true, &mut output).unwrap();
        let output = String::from_utf8(output).unwrap();
        assert!(output.contains(&format!("slots [0, {})", 2 * LEAD)));
        assert!(output.contains("last held slot: none"));
        assert!(output.contains("ids to remove: [1, 2]"));
        assert!(recover_one(&c, "again", true, io::sink()).is_err());
        assert!(!begin_again(std::slice::from_ref(&c.wal_dir)).0);
        for rotate in [true, false] {
            let (ok, report) = wal_info(&c.wal_dir);
            assert!(ok, "{report}");
            assert!(report.contains(&format!("recovery: slot {}\n", 2 * LEAD)));
            assert!(report.contains("first_state means the initial states differ"));
            assert!(report.contains("unknown_id"));
            assert!(report.contains("members: 0\n"));
            let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
            let (state, pending) = core.table();
            assert!(pending.is_none());
            assert_eq!(state.members.len(), 1);
            assert_eq!(state.members[0].id, c.node_id);
            assert_eq!(core.cursor(), 2 * LEAD);
            assert_eq!(core.birth().unwrap().first.start, core.cursor());
            let new = core.life().lineage.unwrap();
            assert_ne!(new, old);
            let name = format!("{:032x}", u128::from_be_bytes(new));
            assert!(output.contains(&name) && report.contains(&name));
            assert!(core.life().born && core.life().joined && core.has_quorum(0));
            if rotate {
                core.drain();
                journal
                    .rotate(&mut wal, &c, core.checkpoint(), &Failpoints::new(false))
                    .unwrap();
            }
            drop(wal);
            until_free(&c.wal_dir);
        }
    }

    #[test]
    fn recovery_removes_a_sparse_learner_and_waits_for_a_pending_ring() {
        use crate::node::tests::change;
        use valkeyraft_core::config::LEAD;
        use valkeyraft_proto::Kind;

        let (_dir, c, _) = started(3);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let learner = change(
            0,
            Op::Add {
                id: 9,
                addr: "localhost:9100".into(),
                kind: Kind::Data,
            },
        );
        let changed = WalRecord::Decided {
            values: vec![(0, learner), (1, change(1, Op::Remove { id: 1 }))],
        };
        write(&mut wal, [Record::Core(&changed)]).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let (ok, report) = wal_info(&c.wal_dir);
        assert!(ok && report.contains("members: 0, 2, 9\n"), "{report}");
        let stopped = StoppedRecovery::open(&c).unwrap();
        let plan = stopped.plan().unwrap();
        assert_eq!(plan.removed, [2, 9]);
        let plan = plan.decisions;
        let removals: Vec<_> = plan
            .iter()
            .filter_map(|(slot, value)| {
                let Value::Config(change) = value else {
                    return None;
                };
                Some((*slot, change.op.clone()))
            })
            .collect();
        assert_eq!(
            removals,
            [
                (1 + LEAD, Op::Remove { id: 2 }),
                (1 + 2 * LEAD, Op::Remove { id: 9 }),
            ]
        );
        stopped.publish("sparse", &plan).unwrap();
        let (ok, report) = wal_info(&c.wal_dir);
        assert!(ok && report.contains("members: 0\n"), "{report}");
    }

    #[test]
    fn publish_checks_every_slot_and_leaves_the_existing_segment_untouched() {
        let (_dir, c, old) = started(1);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let noop = WalRecord::Accept {
            ballot: Ballot::implicit(0),
            owner: 0,
            from: 2,
            to: 3,
            values: vec![],
        };
        write(
            &mut wal,
            [
                Record::Core(&noop),
                Record::Install {
                    next: 2,
                    sha256: [42; 32],
                },
            ],
        )
        .unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let path = c.wal_dir.join(crate::wal::WAL_NAME);
        let bytes = std::fs::read(&path).unwrap();
        let stopped = || StoppedRecovery::open(&c).unwrap();
        let held = stopped();
        assert!(StoppedRecovery::open(&c).is_err());
        let cursor = held.core().cursor();
        let plan: Vec<_> = held
            .core()
            .recovery_slots()
            .map(|(s, v)| (s, v.clone()))
            .collect();
        assert_eq!(plan.last(), Some(&(2, Value::Noop)));
        assert!(held.publish("first", &plan[..plan.len() - 1]).is_err());
        assert_eq!(wal::segments_of(&c.wal_dir).unwrap().len(), 1);
        let new = stopped().publish("first", &plan).unwrap();
        assert_ne!(old, new);
        assert!(StoppedRecovery::open(&c).is_err());
        assert_eq!(std::fs::read(path).unwrap(), bytes);
        let (wal, core, journal) = open(&c, &Status::new(&c)).unwrap();
        assert_eq!(core.life().lineage, Some(new));
        assert_eq!(
            core.birth().unwrap().first.start,
            cursor + plan.len() as u64
        );
        assert!(core.life().born && core.life().joined);
        assert_eq!(journal.header.install, None);
        assert_eq!(
            journal.header.history.unwrap().prior,
            [Prior {
                lineage: old,
                cursor,
                next: 3
            }]
        );
        drop(wal);
    }

    /// only a master survives, and each other member goes, the arbiter too
    #[test]
    fn the_plan_of_a_dual_ring_removes_the_arbiter() {
        use crate::node::tests::change;
        use valkeyraft_core::config::LEAD;
        use valkeyraft_proto::Kind;

        let (_dir, c, _) = started(3);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let (id, uid) = (3, 33);
        let add = Op::Add {
            id,
            kind: Kind::Arbiter,
            addr: "127.0.0.1:9".into(),
        };
        let changes = [add, Op::Promote { id, uid }, Op::Remove { id: 2 }];
        let slots = [0, 1, 1 + LEAD];
        let values = (0..).zip(changes).map(|(epoch, op)| change(epoch, op));
        let mut held: Vec<_> = (0..1 + LEAD).map(|slot| (slot, Value::Noop)).collect();
        held.push((1 + LEAD, Value::Noop));
        for (slot, value) in slots.into_iter().zip(values) {
            held[usize::try_from(slot).unwrap()].1 = value;
        }
        let decided = WalRecord::Decided { values: held };
        write(&mut wal, [Record::Core(&decided)]).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let held = StoppedRecovery::open(&c).unwrap();
        let state = held.core().config_at(held.core().cursor()).newest().clone();
        assert_eq!((state.owners().count(), state.voters().count()), (2, 3));
        let plan = held.plan().unwrap();
        assert_eq!(plan.removed, [1, 3]);
        held.publish("dual", &plan.decisions).unwrap();
        let (_wal, core, _) = open(&c, &Status::new(&c)).unwrap();
        assert!(core.table().0.members.iter().map(|m| m.id).eq([0]));
    }

    #[test]
    fn a_publish_preserves_accepted_and_decided_entries_beyond_a_gap() {
        use crate::node::tests::entry;
        use valkeyraft_core::config::LEAD;

        let (_dir, c, _) = started(3);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let value = |seq| Value::Entry(entry(seq, &["INCR", "counter"]).into());
        let accept = |slot, ballot, value| WalRecord::Accept {
            owner: (slot % 3) as _,
            ballot,
            from: slot,
            to: slot + 1,
            values: vec![(slot, value)],
        };
        let facts = [
            accept(3, Ballot::implicit(0), value(3)),
            accept(4, Ballot::implicit(1), value(40)),
            accept(4, Ballot { round: 2, node: 0 }, value(4)),
            WalRecord::Decided {
                values: vec![(5, value(5))],
            },
        ];
        write(&mut wal, facts.iter().map(Record::Core)).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let mut report = Vec::new();
        let error = recover_one(&c, "entries", false, &mut report).unwrap_err();
        assert!(error.to_string().contains("nothing written"));
        let report = String::from_utf8(report).unwrap();
        assert!(report.contains(
            "base: 0\nlast held slot: 5\nmissing slots below it: 2\nids to remove: [1, 2]"
        ));
        let held = StoppedRecovery::open(&c).unwrap();
        let plan = held.plan().unwrap().decisions;
        // replay has already filled the skipped own slot 0
        assert_eq!(held.core().cursor(), 1);
        assert_eq!(plan.last().unwrap().0, 5 + 2 * LEAD);
        assert_eq!(plan[0], (1, Value::Noop));
        assert_eq!(plan[1], (2, Value::Noop));
        held.publish("entries", &plan).unwrap();
        let (_wal, core, _) = open(&c, &Status::new(&c)).unwrap();
        let got: Vec<_> = core
            .decided(0)
            .filter(|(_, v)| matches!(v, Value::Entry(_)))
            .map(|(s, v)| (s, v.clone()))
            .collect();
        assert_eq!(got, [(3, value(3)), (4, value(4)), (5, value(5))]);
    }

    #[test]
    fn each_stop_in_publication_preserves_the_locked_log_and_the_synced_entry() {
        use crate::failpoints::Failpoint::*;
        use crate::node::tests::entry;
        use crate::wal::power::{Disk, stopped};
        for point in [
            AfterActiveSync,
            AfterSegmentCreate,
            AfterSegmentWrite,
            AfterSegmentSync,
            AfterSegmentRename,
            AfterSegmentDirSync,
        ] {
            for retry in [false, true] {
                let dir = Disk::start();
                let (c, old) = start_in(&dir, 1);
                let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
                let value = Value::Entry(entry(0, &["INCR", "counter"]).into());
                let decision = WalRecord::Decided {
                    values: vec![(0, value.clone())],
                };
                write(&mut wal, [Record::Core(&decision)]).unwrap();
                drop(wal);
                until_free(&c.wal_dir);
                let held = StoppedRecovery::open(&c).unwrap();
                Disk::check_lock_at_stop(&c.wal_dir);
                stopped(point, 1, |p| {
                    held.publish_with("first", &[], p).unwrap();
                });
                let durable = Disk::lose_power();
                let mut restored = c.clone();
                restored.wal_dir = durable.path().into();
                for (cfg, published) in [
                    (
                        &c,
                        matches!(point, AfterSegmentRename | AfterSegmentDirSync),
                    ),
                    (&restored, point == AfterSegmentDirSync),
                ] {
                    if retry {
                        let run = StoppedRecovery::open(cfg);
                        if published {
                            assert!(run.err().unwrap().to_string().contains("must start"));
                        } else {
                            run.unwrap().publish("retry", &[]).unwrap();
                        }
                    }
                    let (_wal, core, _) = open(cfg, &Status::new(cfg)).unwrap();
                    assert_eq!(core.life().lineage != Some(old), retry || published);
                    assert_eq!(core.decided(0).next(), Some((0, &value)), "{point:?}");
                }
            }
        }
    }

    #[test]
    fn the_offline_open_requires_the_lock_file_and_a_complete_tail() {
        let (_dir, c, _) = started(1);
        let lock = c.wal_dir.join("log/lock");
        std::fs::remove_file(&lock).unwrap();
        let error = StoppedRecovery::open(&c).err().unwrap();
        assert!(error.to_string().contains("cannot lock"));
        assert!(!lock.exists());
        drop(File::create(lock).unwrap());
        let path = c.wal_dir.join(wal::WAL_NAME);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.push(0);
        std::fs::write(&path, &bytes).unwrap();
        let error = StoppedRecovery::open(&c).err().unwrap();
        assert!(error.to_string().contains("Start the node normally once"));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        let whole = bytes[..bytes.len() - 1].to_vec();
        bytes.extend_from_slice(&[0; HEADER_LEN]);
        bytes.extend_from_slice(&whole);
        std::fs::write(&path, &bytes).unwrap();
        let error = StoppedRecovery::open(&c).err().unwrap();
        assert!(
            error.to_string().contains("Do not start this node"),
            "{error:#}"
        );
        assert_eq!(std::fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn replay_refuses_a_different_decision_for_an_open_log_slot() {
        let (_dir, c, _) = started(1);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let e = Value::Entry(crate::node::tests::entry(2, &["INCR", "counter"]).into());
        let first = WalRecord::Decided {
            values: vec![(2, e)],
        };
        let second = WalRecord::Decided {
            values: vec![(2, Value::Noop)],
        };
        write(&mut wal, [Record::Core(&first), Record::Core(&second)]).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let error = StoppedRecovery::open(&c).err().unwrap();
        assert!(format!("{error:#}").contains("WAL changes a decided slot"));
    }

    #[test]
    fn a_missing_first_segment_of_a_single_voter_with_base_zero_is_refused() {
        let (_dir, c, _) = started(1);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let decision = WalRecord::Decided {
            values: vec![(0, Value::Noop)],
        };
        write(
            &mut wal,
            [
                Record::Core(&decision),
                Record::Core(&WalRecord::NextOwnSlot(1)),
            ],
        )
        .unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
        core.drain();
        journal
            .rotate(&mut wal, &c, core.checkpoint(), &Failpoints::new(false))
            .unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        std::fs::remove_file(c.wal_dir.join(wal::WAL_NAME)).unwrap();
        let error = open(&c, &Status::new(&c)).err().unwrap();
        assert!(
            format!("{error:#}").contains("starts after segment zero"),
            "{error:#}"
        );
    }

    #[test]
    fn an_old_file_survives_two_recoveries_and_a_cut_then_its_lineage_expires() {
        use crate::basefile::{
            Expected, TouchTable,
            tests::{meta, rdb},
        };
        let (_dir, c, a) = started(1);
        let stopped = || StoppedRecovery::open(&c).unwrap();
        let (mut wal, core, journal) = open(&c, &Status::new(&c)).unwrap();
        let points = Failpoints::new(false);
        let mut meta = meta(1);
        meta.marker = None;
        meta.t_eff = 0;
        meta.cluster_name.clone_from(&c.cluster_name);
        meta.lineage = a;
        meta.config.current = core.table().0.clone();
        let expected = |lineage| Expected {
            cluster_name: c.cluster_name.clone(),
            profile: meta.profile.clone(),
            levels: 1..=1,
            lineage,
        };
        let dir = journal.bases.as_ref().unwrap();
        let mut take = dir.take().unwrap();
        take.write(&rdb("snapshot")).unwrap();
        let ready = take
            .finish(&TouchTable::default(), &meta, |_| Ok(()))
            .unwrap();
        let file = dir.publish(ready, &expected(a)).unwrap();
        write(
            &mut wal,
            [Record::Core(&WalRecord::Decided {
                values: vec![(0, Value::Noop)],
            })],
        )
        .unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
        core.drain();
        core.trim(1, Some(0));
        journal
            .commit(&mut wal, &c, &core.drain(), &points)
            .unwrap();
        journal
            .rotate(&mut wal, &c, core.checkpoint(), &points)
            .unwrap();
        journal.cut_to(1);
        while journal.removes() {
            journal.remove_one(&mut wal, &points).unwrap();
        }
        assert!(wal::segments_of(&c.wal_dir).unwrap()[0].0 >= 1);
        drop(wal);
        until_free(&c.wal_dir);
        let b = stopped().publish("same", &[]).unwrap();
        let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
        core.drain();
        journal
            .rotate(&mut wal, &c, core.checkpoint(), &points)
            .unwrap();
        write(
            &mut wal,
            [Record::Core(&WalRecord::Decided {
                values: vec![(1, Value::Noop)],
            })],
        )
        .unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let new = stopped().publish("same", &[]).unwrap();
        let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
        assert_eq!(core.life().lineage, Some(new));
        assert_eq!(
            journal.bases.as_ref().unwrap().prior,
            [
                Prior {
                    lineage: a,
                    cursor: 1,
                    next: 1
                },
                Prior {
                    lineage: b,
                    cursor: 2,
                    next: 2
                }
            ]
        );
        core.drain();
        journal
            .rotate(&mut wal, &c, core.checkpoint(), &points)
            .unwrap();
        journal.cut_to(1);
        assert!(journal.removes());
        while journal.removes() {
            journal.remove_one(&mut wal, &points).unwrap();
        }
        drop(wal);
        until_free(&c.wal_dir);
        let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
        let dir = journal.bases.as_ref().unwrap();
        let files = dir.candidates(&expected(new)).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].sha256(), file.sha256());
        dir.verify(files.into_iter().next().unwrap(), &expected(new))
            .unwrap();
        core.drain();
        core.trim(2, Some(0));
        journal
            .commit(&mut wal, &c, &core.drain(), &points)
            .unwrap();
        journal
            .rotate(&mut wal, &c, core.checkpoint(), &points)
            .unwrap();
        journal.cut_to(2);
        while journal.removes() {
            journal.remove_one(&mut wal, &points).unwrap();
        }
        drop(wal);
        until_free(&c.wal_dir);
        let (_, core, journal) = open(&c, &Status::new(&c)).unwrap();
        assert_eq!(core.life().lineage, Some(new));
        assert_eq!(
            journal.bases.as_ref().unwrap().prior,
            [Prior {
                lineage: b,
                cursor: 2,
                next: 2
            }]
        );
    }

    #[test]
    fn a_copy_gets_another_lineage_and_the_ninth_recovery_waits_for_a_new_base() {
        let (_dir, c, old) = started(1);
        let copy = tempfile::tempdir().unwrap();
        let mut other = c.clone();
        other.wal_dir = copy.path().to_owned();
        let log = other.wal_dir.join("log");
        std::fs::create_dir(&log).unwrap();
        for name in ["lock", "0000000000000000.seg"] {
            std::fs::copy(c.wal_dir.join("log").join(name), log.join(name)).unwrap();
        }
        let recover = |c: &Config| {
            StoppedRecovery::open(c)
                .unwrap()
                .publish("same", &[])
                .unwrap()
        };
        let first = recover(&c);
        let second = recover(&other);
        assert_ne!(first, second);
        assert_ne!(old, first);
        for i in 1..=8 {
            assert!(StoppedRecovery::open(&c).is_err());
            let (mut wal, core, journal) = open(&c, &Status::new(&c)).unwrap();
            assert_eq!(journal.header.history.unwrap().prior.len(), i);
            write(
                &mut wal,
                [Record::Core(&WalRecord::Decided {
                    values: vec![(core.cursor(), Value::Noop)],
                })],
            )
            .unwrap();
            drop(wal);
            until_free(&c.wal_dir);
            if i != 8 {
                recover(&c);
            }
        }
        let err = StoppedRecovery::open(&c)
            .err()
            .expect("eight retained lineages");
        assert!(err.to_string().contains("make its own base files"));
    }

    /// the operator compares this slot between the logs
    #[test]
    fn a_log_cut_at_its_cursor_still_names_its_last_held_slot() {
        let (_dir, c, _) = started(1);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let values = (0..3).map(|slot| (slot, Value::Noop)).collect();
        write(&mut wal, [Record::Core(&WalRecord::Decided { values })]).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
        core.drain();
        core.trim(3, Some(0));
        journal
            .commit(&mut wal, &c, &core.drain(), &Failpoints::new(false))
            .unwrap();
        drop(wal);
        let told = |line: &str| {
            until_free(&c.wal_dir);
            let mut report = Vec::new();
            assert!(recover_one(&c, "cut", false, &mut report).is_err());
            let report = String::from_utf8(report).unwrap();
            let lines = format!("base: 3\nlast held slot: {line}\nmissing slots below it: 0\n");
            assert!(report.contains(&lines), "{report}");
        };
        told("2 (below the base: the base file holds it, and the log has no slot after it)");
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let accept = WalRecord::Accept {
            owner: 0,
            ballot: Ballot::implicit(0),
            from: 3,
            to: 4,
            values: vec![],
        };
        write(&mut wal, [Record::Core(&accept)]).unwrap();
        drop(wal);
        told("3");
    }

    #[test]
    fn a_partial_cut_can_remove_a_named_vote_before_recovery() {
        let (_dir, c, _) = started(1);
        let (mut wal, ..) = open(&c, &Status::new(&c)).unwrap();
        let accept = WalRecord::Accept {
            owner: 0,
            ballot: Ballot::implicit(0),
            from: 2,
            to: 3,
            values: vec![],
        };
        write(&mut wal, [Record::Core(&accept)]).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let stopped = StoppedRecovery::open(&c).unwrap();
        let plan = stopped
            .core()
            .recovery_slots()
            .map(|(s, v)| (s, v.clone()))
            .collect::<Vec<_>>();
        let next = stopped.publish("cut", &plan).unwrap();
        let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
        core.drain();
        core.trim(3, Some(0));
        let points = Failpoints::new(false);
        journal
            .commit(&mut wal, &c, &core.drain(), &points)
            .unwrap();
        journal
            .rotate(&mut wal, &c, core.checkpoint(), &points)
            .unwrap();
        journal.cut_to(3);
        journal.remove_one(&mut wal, &points).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        let (_, core, _) = open(&c, &Status::new(&c)).unwrap();
        assert_eq!((core.life().lineage, core.base()), (Some(next), 3));
    }

    #[test]
    fn a_recovery_checkpoint_supplies_an_epoch_lost_by_a_partial_cut() {
        use valkeyraft_core::config::First;
        use valkeyraft_proto::{ChangeId, ConfigChange};

        let dir = tempfile::tempdir().unwrap();
        let mut c = super::super::tests::config(&dir);
        c.peers.truncate(1);
        let cfg = core_config(&c, 7);
        let genesis = cfg.first_state();
        let remove = ConfigChange {
            id: ChangeId {
                origin: 0,
                incarnation: 1,
                seq: 1,
            },
            expects: genesis.epoch,
            op: Op::Remove { id: 1 },
        };
        let single = genesis.change(1, &remove).unwrap();
        let birth = Birth {
            first: First::of(&genesis, None),
            uids: vec![(0, 7), (1, 9)],
        };
        let old = birth.lineage(&c.cluster_name);
        let r = Recovery {
            old,
            next: single.start,
            uid: 7,
            origin: [17; 16],
        };
        let prepare = |state: ConfigState| {
            let mut replay = Replay::default();
            replay.journal.header.uid = 7;
            replay.journal.header.lineage = Some(old);
            replay.journal.header.mark(PeerRecord::Birth(birth.clone()));
            replay.recovery_start = Some(RecoveryStart {
                states: vec![genesis.clone(), state],
                cursor: single.start,
                record: 10,
                index: 0,
                joined: true,
                born: true,
            });
            let place = Place {
                segment: 4,
                record: 11,
                byte: 500,
            };
            replay.change_history(&c, place, r)?;
            replay.records.push(WalRecord::Recovery(r));
            Ok::<_, anyhow::Error>(replay)
        };
        let replay = prepare(single.clone()).unwrap();
        assert_eq!(replay.records[0], WalRecord::Epoch(single.clone()));
        let cfg = replay.replay_config(cfg);
        let mut records = replay.records;
        // Without the later Base the survivor must still supply the decision for this epoch.
        assert!(Core::try_recover(cfg.clone(), None, records.clone()).is_err());
        records.push(WalRecord::Base {
            base: single.start,
            t_eff: Some(0),
            config: None,
        });
        let core = Core::try_recover(cfg, None, records).unwrap();
        assert_eq!(core.table().0, &single);
        assert_eq!(core.life().lineage, replay.journal.header.lineage);
        let mut gap = single.clone();
        gap.epoch += 1;
        assert!(
            prepare(gap)
                .err()
                .unwrap()
                .to_string()
                .contains("missing epoch")
        );
    }

    fn refused_change(case: usize) {
        let (_dir, c, old) = started(1);
        let stopped = StoppedRecovery::open(&c).unwrap();
        let mut r = Recovery {
            old,
            next: 1,
            uid: stopped.header.uid,
            origin: [9; 16],
        };
        let (slot, reason) = match case {
            0 => {
                r.old = [0; 16];
                (0, "old lineage")
            }
            1 => {
                r.uid ^= 1;
                (0, "wal uid")
            }
            2 => {
                r.next += 1;
                (0, "boundary")
            }
            3 => {
                r.next = 2;
                (1, "missing recovery decision")
            }
            _ => (0, "segment header disagrees"),
        };
        let mut frames = stopped
            .header
            .encode(&c, stopped.seq, stopped.core().checkpoint())
            .unwrap();
        frames.push(
            postcard::to_allocvec(&Record::Core(WalRecord::Decided {
                values: vec![(slot, Value::Noop)],
            }))
            .unwrap(),
        );
        frames.push(postcard::to_allocvec(&Record::Core(WalRecord::Recovery(r))).unwrap());
        if case == 2 {
            frames.push(
                postcard::to_allocvec(&Record::Core(WalRecord::Decided {
                    values: vec![(1, Value::Noop)],
                }))
                .unwrap(),
            );
        }
        let points = Failpoints::new(false);
        publish_segment(&c.wal_dir.join("log"), stopped.seq, &frames, &points).unwrap();
        drop(stopped);
        if case == 4 {
            let (mut wal, mut core, mut journal) = open(&c, &Status::new(&c)).unwrap();
            core.drain();
            let mut birth = core.birth().unwrap().clone();
            birth.first.origin = Some([8; 16]);
            journal.header.lineage = Some(birth.lineage(&c.cluster_name));
            journal.header.mark(PeerRecord::Birth(birth));
            journal
                .rotate(&mut wal, &c, core.checkpoint(), &points)
                .unwrap();
        }
        until_free(&c.wal_dir);
        let err = open(&c, &Status::new(&c)).err().expect("damaged recovery");
        assert!(format!("{err:#}").contains(reason), "{err:#}");
    }

    #[test]
    fn recovery_refuses_a_gap_a_wrong_uid_or_lineage() {
        for case in [0, 1, 3] {
            refused_change(case);
        }
    }

    #[test]
    fn recovery_refuses_a_boundary_one_slot_too_high_even_when_filled_later() {
        refused_change(2);
    }

    #[test]
    fn the_next_header_must_equal_the_derived_history() {
        refused_change(4);
    }

    #[test]
    fn checkpoint_history_has_pinned_bytes() {
        let history = History {
            next: 9,
            cursor: 8,
            incarnation: 3,
            prior: vec![
                Prior {
                    lineage: [1; 16],
                    cursor: 3,
                    next: 6,
                },
                Prior {
                    lineage: [2; 16],
                    cursor: 8,
                    next: 9,
                },
            ],
        };
        let bytes = postcard::to_allocvec(&Record::<WalRecord>::History(history)).unwrap();
        assert_eq!(
            bytes,
            [
                [12, 9, 8, 3, 2].as_slice(),
                &[1; 16],
                &[3, 6],
                &[2; 16],
                &[8, 9]
            ]
            .concat()
        );
    }
}
