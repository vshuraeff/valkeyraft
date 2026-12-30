use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write;
use std::str;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::{Bytes, BytesMut};
use valkeyraft_core::arbiter::{Shape, shape};
use valkeyraft_core::config::{Member, Role};
use valkeyraft_core::peers::PeerRecord;
use valkeyraft_core::{Heartbeat, own_witness};
use valkeyraft_proto::{Kind, NodeId, Slot};
use valkeyraft_resp::encode;

use super::Node;
use crate::api::{Asker, Reply, StoreRequest, TakeTo};
use crate::config::Fsync;
use crate::rollout::Beat;
use crate::status::{Admission, Held, Identity, Lease, Place, Reason, Said, Stand, Turn};

/// the log stands still for so long before an operator hears of it
const STILL_MS: u64 = 30_000;

impl Node {
    pub(super) fn debug(&mut self, args: &[Bytes]) -> Result<()> {
        ensure!(self.config.debug_faults, "RING DEBUG is disabled");
        let [action, args @ ..] = args else {
            bail!("RING DEBUG requires a subcommand")
        };
        match action.to_ascii_uppercase().as_slice() {
            b"ISOLATE" => {
                let [peer] = args else {
                    bail!("RING DEBUG ISOLATE requires a peer id")
                };
                let peer = number::<NodeId>(peer, "invalid peer id")?;
                self.transport.isolate(peer)?;
                self.links.remove(&peer);
                Ok(())
            }
            b"HEAL" => {
                let peer = match args {
                    [] => None,
                    [peer] => Some(number::<NodeId>(peer, "invalid peer id")?),
                    _ => bail!("RING DEBUG HEAL takes at most one peer id"),
                };
                self.transport.heal(peer)
            }
            b"DELAY" => {
                let [peer, ms] = args else {
                    bail!("RING DEBUG DELAY requires a peer id and milliseconds")
                };
                self.transport.delay(
                    number(peer, "invalid peer id")?,
                    Duration::from_millis(number(ms, "invalid delay")?),
                )
            }
            b"FAILPOINT" => {
                let [name, count @ ..] = args else {
                    bail!("RING DEBUG FAILPOINT requires a name")
                };
                let name = str::from_utf8(name).context("invalid failpoint name")?;
                let count = match count {
                    [] => None,
                    [count] => Some(number(count, "invalid failpoint count")?),
                    _ => bail!("RING DEBUG FAILPOINT takes at most one count"),
                };
                self.failpoints.configure(name, count)
            }
            b"CLOCK" => {
                let [ms] = args else {
                    bail!("RING DEBUG CLOCK requires an offset in milliseconds")
                };
                self.status
                    .wall
                    .set_offset(number(ms, "invalid clock offset")?);
                Ok(())
            }
            // the actor stands still, as it does while a sync of its log hangs
            b"STALL" => {
                let [ms] = args else {
                    bail!("RING DEBUG STALL requires milliseconds")
                };
                let ms = number::<u32>(ms, "invalid time")?;
                std::thread::sleep(Duration::from_millis(ms.into()));
                Ok(())
            }
            // base_dir counts as a volume of so many bytes
            b"ROOM" => {
                let [bytes] = args else {
                    bail!("RING DEBUG ROOM requires a number of bytes")
                };
                let volume = number(bytes, "invalid number of bytes")?;
                self.status
                    .bases
                    .change(|known| known.volume = Some(volume));
                Ok(())
            }
            // in its right form it is no matter of the actor
            b"TAKE" => bail!("RING DEBUG TAKE takes no argument"),
            _ => bail!("unknown RING DEBUG subcommand"),
        }
    }

    /// what the store answers (decisions C8): RING DEBUG TAKE
    pub(super) fn asks_for_a_take(&self, args: &[Bytes]) -> Option<TakeTo> {
        match args {
            [action] if self.config.debug_faults && action.eq_ignore_ascii_case(b"TAKE") => {
                Some(TakeTo::Keep)
            }
            _ => None,
        }
    }

    /// RING BACKUP <label> (C14), whose label the client has checked
    pub(super) fn backup(&mut self, label: String, by: Asker, reply: Reply) -> Result<()> {
        let Some(dir) = self.config.lifecycle.backup_dir.clone() else {
            drop(reply.send(error_reply(
                "there is no backup: set backup_dir in the node file and start the node again",
            )));
            return Ok(());
        };
        self.send_store(StoreRequest::Take(TakeTo::Backup { dir, label, by }, reply))
    }

    /// the peers without a link because it is refused, and the word of each refusal
    fn refused_links(&self) -> BTreeMap<NodeId, &'static str> {
        let refused = self.transport.refused().into_iter();
        // a link that came up since then is the answer
        refused
            .filter(|(peer, _)| !self.links.contains_key(peer))
            .collect()
    }

    /// what the admin listener shows of this moment. a client is refused for a reason exactly when
    /// `admission` or `sign_in` refuses it. the ages of the queue fit the cursor and the applied slot beside
    /// them, whoever asks
    pub(super) fn turn(&mut self, now_ms: u64, refused_links: &BTreeMap<NodeId, &str>) -> Turn {
        // the store can have lost it already, and until its word comes the node still admits
        let held = if self.backend_online {
            Held::OPEN
        } else {
            self.status.held()
        };
        let floor = self.backend_floor.filter(|_| self.backend_online);
        let ahead = floor.filter(|marker| *marker >= self.core.cursor());
        let backend_ahead = self.backend_ahead(now_ms, ahead);
        let core = &self.core;
        // the store applies the slots of an outage when its own replay is over, which it can be before the
        // actor hears of it
        if !self.ready_once || !self.backend_online {
            self.delivered.replay_end = core.cursor();
        }
        self.delivered
            .update(self.status.now(), core.cursor(), self.done());
        let (now, next) = core.table();
        let others_suffice = [Some(now), next].into_iter().flatten().all(|state| {
            let left = state
                .voters()
                .filter(|v| !refused_links.contains_key(&v.id));
            left.count() >= state.majority()
        });
        let head = self.head.borrow();
        let ended = self.status.ended.get().map(|record| match record {
            PeerRecord::Lost { .. } => Reason::LostLog,
            _ => Reason::RolledBack,
        });
        let target = match &self.sign_in.target {
            Some(target) => target.target(),
            None if self.ready_once => None,
            None => self.startup.target(),
        };
        let quorum = core.has_quorum(now_ms);
        let (margin, missing) = core.quorum_margin(now_ms);
        // it has no backend that can be missing, and nobody signs in there
        let arbiter = self.config.arbiter;
        let admission = Admission {
            stand: self.stand(),
            ready_once: self.ready_once,
            backend_online: self.backend_online || arbiter,
            quorum,
            sign_in: self.sign_in.ready || arbiter,
            born: head.joined && head.born,
            target_fixed: self.startup.target().is_some(),
            lacks_a_donor: self.lacks_a_donor() || core.behind_bases().is_some(),
            behind: core.behind(now_ms).is_some(),
            backend_ahead,
            link_refused: !refused_links.is_empty(),
            others_suffice,
        };
        Turn {
            refused: ended.or_else(|| admission.refused(held.backend)),
            held,
            backend_online: self.backend_online,
            oldest: self.delivered.oldest(),
            cursor: core.cursor(),
            cursor_moved: self.delivered.moved,
            lag: core.lag(),
            applied: self.applied,
            t_eff: self.t_eff,
            replay_end: self.delivered.replay_end,
            target: target
                .map(|target| target.max(floor.map_or(0, |marker| marker.saturating_add(1)))),
            ahead,
            fence: core.fence().filter(|_| head.joined),
            witness: own_witness(core.cursor(), core.max_accepted(), core.fence()),
            quorum_votes: if ended.is_some() {
                0
            } else {
                core.newest_votes(now_ms) as u64
            },
            lease: Lease {
                held: quorum,
                margin,
                missing: missing as u64,
            },
            identity: Identity {
                uid: head.uid,
                lineage: head.lineage,
                born: head.born,
                votes: head.link.expect("link head").votes,
            },
            place: self.place(self.config.node_id),
            only_log: core.only_log(),
            ..Turn::default()
        }
    }

    /// no witness had reported the slot of this marker when it gave the startup target, and the log stands still since:
    /// the logs can be older than the backend (docs/decisions.md A8)
    fn backend_ahead(&mut self, now_ms: u64, marker: Option<Slot>) -> bool {
        let target = self.startup.target().filter(|_| !self.ready_once);
        let above = marker.is_some_and(|marker| target.is_some_and(|target| marker >= target));
        let waits = above && self.core.has_quorum(now_ms);
        let cursor = self.core.cursor();
        let since = self.stands.filter(|(at, _)| *at == cursor);
        self.stands = waits.then(|| since.unwrap_or((cursor, now_ms)));
        self.stands
            .is_some_and(|(_, since)| now_ms.saturating_sub(since) >= STILL_MS)
    }

    fn place(&self, id: NodeId) -> Place {
        let (now, next) = self.core.table();
        let voter = [Some(now), next].map(|state| state?.voters().find(|voter| voter.id == id));
        let votes = voter.map(|voter| voter.is_some());
        Place {
            votes,
            in_view: self.core.view().contains(&id),
            arbiter: voter.iter().flatten().any(|m| m.kind == Kind::Arbiter),
            unproved: self.core.unproved(id),
        }
    }

    /// what the peer said last on the link that is open now
    fn beat(&self, peer: NodeId) -> Option<Beat> {
        let beat = self.beats.get(&peer)?;
        self.links.contains_key(&peer).then_some(*beat)
    }

    /// the two flags of a heartbeat, of the moment when it is sent
    pub(super) fn vouch(&mut self, beat: &mut Heartbeat) {
        let turn = self.turn(self.now_ms(), &self.refused_links());
        beat.ready = self.status.look_at(turn).reason.is_none();
        let (now, lease) = (self.status.now(), self.config.lease_ms * 1000);
        let hears = |id: NodeId| {
            let last = self.beat(id);
            last.is_some_and(|beat| now.saturating_sub(beat.at) <= lease)
        };
        let (now, next) = self.core.table();
        let mut voters = [Some(now), next]
            .into_iter()
            .flatten()
            .flat_map(|s| s.voters());
        beat.hears_all = voters.all(|voter| voter.id == self.config.node_id || hears(voter.id));
    }

    /// the end of a turn: everything that the admin listener shows of the actor
    pub(super) fn publish(&mut self) {
        for (&peer, link) in &self.links {
            self.transport.give_way(link, self.core.gives_way(peer));
        }
        self.show_order();
        let refused = self.refused_links();
        let (core, status) = (&self.core, &self.status);
        status.bases.change(|known| known.first_slot = core.base());
        self.show_votes();
        self.show_brake();
        for peer in status.peers() {
            peer.applied.set(core.peer_applied(peer.id));
            peer.queued.set(
                self.links
                    .get(&peer.id)
                    .map_or(0, crate::transport::PeerLink::queued_bytes) as u64,
            );
            let beat = self.beat(peer.id);
            // its heartbeats can say more than the hello of the link did
            let later = beat.unwrap_or_default();
            let wal = self.links.get(&peer.id).map(|link| {
                let head = link.head();
                (
                    head.uid,
                    head.joined || later.joined,
                    head.born || later.born,
                )
            });
            let (named, said) = (core.named_uid(peer.id), core.said(peer.id));
            status.said(
                peer,
                Said {
                    listed: self
                        .peers
                        .borrow()
                        .iter()
                        .any(|listed| listed.id == peer.id),
                    place: self.place(peer.id),
                    link_up: self.links.contains_key(&peer.id),
                    refused: refused.get(&peer.id).copied(),
                    beat,
                    named,
                    said,
                    wal,
                },
            );
        }
        status.batch_fallback.store(self.batch_fallback, Relaxed);
        status.proposed.set(self.proposed);
        status.chosen.set(self.chosen);
        status.wal_syncs.set(self.wal.syncs());
        status.wal_written.set(self.wal.written);
        status.revocations.set(core.revocations_started());
        status.wal_bytes.store(self.wal.bytes(), Relaxed);
        status.reaped.set(self.reaps.keys);
        status
            .reap_failed_passes
            .store(self.reaps.failed_passes.into(), Relaxed);
        let turn = self.turn(self.now_ms(), &refused);
        let look = self.status.turn(turn);
        self.teller.turn(&self.status, &look);
        self.status.drain.turn(&self.own);
    }

    pub(super) fn info(&mut self) -> Bytes {
        self.show_order();
        let active = self.status.ended.get().is_none();
        let serves = active && self.stand() == Stand::Voter;
        let ready = u8::from(serves && self.ready_once && self.backend_online);
        let batch_fallback = u8::from(self.batch_fallback);
        // the reason fits `ready` and `fenced` beside it, and is not the one of the last turn
        let now = self.now_ms();
        let quorum = active && self.core.has_quorum(now);
        let turn = self.turn(now, &self.refused_links());
        let turn_held = turn.held;
        let look = self.status.look_at(turn);
        let fenced = u8::from(!quorum);
        let view = list(self.core.view());
        let (state, pending) = self.core.table();
        let newest = pending.unwrap_or(state);
        let fsync = fsync_word(self.config.fsync == Fsync::Always);
        let commit = percentiles(&self.latencies);
        let reap = percentiles(&self.reaps.latencies);
        let mut body = format!(
            "node_id:{}\r\nnodes:{}\r\nready:{ready}\r\nfenced:{fenced}\r\nview:{view}\r\ncursor:{}\r\napplied:{}\r\nproposed_total:{}\r\nchosen_total:{}\r\ndefault_mode:{}\r\nwal_fsync:{fsync}\r\ncommit_latency_us_p50:{}\r\ncommit_latency_us_p99:{}\r\nwal_syncs_total:{}\r\nreplied_writes_total:{}\r\nreplied_write_syncs_total:{}\r\nreplied_write_held_syncs_total:{}\r\nreaped_keys_total:{}\r\nreap_latency_ms_p50:{}\r\nreap_latency_ms_p99:{}\r\nreap_failed_passes:{}\r\n",
            self.config.node_id,
            newest.voters().count(),
            self.core.cursor(),
            slot_text(self.applied),
            self.proposed,
            self.chosen,
            self.config.default_mode.as_str(),
            commit[0],
            commit[1],
            self.wal.syncs(),
            self.replied_writes,
            self.replied_write_syncs,
            self.replied_write_held_syncs,
            self.reaps.keys,
            reap[0],
            reap[1],
            self.reaps.failed_passes,
        );
        write!(
            body,
            "batch_fallback:{batch_fallback}\r\nbackend_loading:{}\r\nlost_apply_replies_total:{}\r\n",
            u8::from(self.backend_loading),
            self.lost_apply_replies
        )
        .expect("format RING INFO into String");
        let role = match self.core.role() {
            Role::Member => "member",
            Role::Learner => "learner",
            Role::Arbiter => "arbiter",
            Role::ArbiterLearner => "arbiter_learner",
            Role::Removed => "removed",
            Role::Candidate => "candidate",
        };
        let shape = match shape(state) {
            Shape::Single => "single",
            Shape::Pair => "pair",
            Shape::Dual => "dual",
            Shape::Ring => "ring",
        };
        write!(
            body,
            "cluster_name:{}\r\nrole:{role}\r\njoined:{}\r\nepoch:{}\r\nring:{}\r\nshape:{shape}\r\nring_start:{}\r\npending_ring:{}\r\npending_start:{}\r\nvoters:{}\r\nowners:{}\r\nmajority:{}\r\nlead:{}\r\nnext_node_id:{}\r\nwindow_waiting:{}\r\nleaving:{}\r\n",
            self.config.cluster_name,
            u8::from(self.head.borrow().joined),
            state.epoch,
            state.ring,
            state.ring_start,
            or_none(pending.map(|state| state.ring.into())),
            or_none(pending.map(|state| state.start)),
            ids(state.voters()),
            ids(state.owners()),
            state.majority(),
            state.lead,
            newest.next_id,
            self.core.waiting(),
            u8::from(self.core.leaving()),
        )
        .expect("format RING INFO into String");
        let mut listed: Vec<_> = self.peers.borrow().iter().map(|peer| peer.id).collect();
        listed.push(self.config.node_id);
        listed.sort_unstable();
        for peer in listed {
            write!(
                body,
                "peer_applied_{peer}:{}\r\npeer_heard_by_{peer}:{}\r\n",
                slot_text(self.core.peer_applied(peer)),
                Some(list(&self.core.heard_by(peer)))
                    .filter(|ids| !ids.is_empty())
                    .unwrap_or("none".into()),
            )
            .expect("format RING INFO into String");
        }
        write!(
            body,
            "version:{}\r\nlevel:{}\r\nnot_ready_reason:{}\r\nuptime_s:{}\r\n",
            env!("CARGO_PKG_VERSION"),
            crate::LEVELS.start(),
            look.reason.map_or("none", Reason::word),
            look.uptime().as_secs(),
        )
        .expect("format RING INFO into String");
        write!(body, "apply_reaps:{}\r\n", self.status.apply_reaps.as_str())
            .expect("format RING INFO into String");
        for (name, count) in self.status.reap_totals() {
            write!(body, "{name}:{count}\r\n").expect("format RING INFO into String");
        }
        if self.backend_online {
            // no line says that the store runs none, which is another thing than none
            let needed_from = self.status.needed_from.get();
            let needed_from = needed_from.map_or("none".into(), |slot| slot.to_string());
            write!(body, "apply_needed_from:{needed_from}\r\n")
                .expect("format RING INFO into String");
        }
        let brake = self.status.brake.shown(&look);
        for (name, value) in (self.status.base_files(self.core.cursor()).into_iter()).chain(brake) {
            use serde_json::Value::{Bool, Null, String};
            match value {
                Null => write!(body, "{name}:none\r\n"),
                Bool(yes) => write!(body, "{name}:{}\r\n", u8::from(yes)),
                String(word) => write!(body, "{name}:{word}\r\n"),
                number => write!(body, "{name}:{number}\r\n"),
            }
            .expect("format RING INFO into String");
        }
        let open = self.core.waits_for().map(u64::from);
        write!(
            body,
            "give_way:{}\r\nwaits_for:{}\r\n",
            u8::from(self.config.order.give_way),
            or_none(open)
        )
        .expect("format RING INFO into String");
        for (owner, us) in self.status.order.waited() {
            write!(body, "waits_for_{owner}_ms_total:{}\r\n", us / 1000)
                .expect("format RING INFO into String");
        }
        if let Some(ahead) = self.status.order.ahead() {
            write!(
                body,
                "ahead_next_own:{}\r\nahead_size:{}\r\nahead_tokens:{}\r\nahead_claimed_total:{}\r\nahead_passed_total:{}\r\nahead_credit_total:{}\r\nahead_short_total:{}\r\n",
                ahead.next_own,
                ahead.size,
                ahead.tokens,
                ahead.claimed,
                ahead.passed,
                ahead.credit,
                ahead.short,
            )
            .expect("format RING INFO into String");
        }
        if let Some((keys, libraries)) = self.status.foreign(turn_held) {
            write!(
                body,
                "foreign_keys:{keys}\r\nforeign_libraries:{}\r\n",
                libraries.join(",")
            )
            .expect("format RING INFO into String");
        }
        let mut response = BytesMut::new();
        encode::bulk(&mut response, body.as_bytes());
        response.freeze()
    }

    /// RING MEMBERS: a line of the table at the cursor, and one of each member and of each
    /// voter that was removed and that a retained state still names
    pub(super) fn members(&self) -> Bytes {
        let (now, next) = self.core.table();
        let mut lines = vec![format!(
            "epoch={} ring={} ring_start={} pending_ring={} pending_start={} majority={} voters={} owners={} next_node_id={}",
            now.epoch,
            now.ring,
            now.ring_start,
            or_none(next.map(|state| state.ring.into())),
            or_none(next.map(|state| state.start)),
            now.majority(),
            ids(now.voters()),
            ids(now.owners()),
            next.unwrap_or(now).next_id,
        )];
        let retiring: BTreeMap<_, _> = self.core.retiring().into_iter().collect();
        let mut listed: BTreeSet<_> = now.members.iter().map(|member| member.id).collect();
        listed.extend(retiring.keys());
        for id in listed {
            let me = id == self.config.node_id;
            let member = now.members.iter().find(|member| member.id == id);
            let voter = if me {
                let head = self.head.borrow();
                head.joined && head.born
            } else {
                self.beat(id).is_none_or(|beat| beat.joined && beat.born)
            };
            let state = match (retiring.get(&id), member) {
                (Some(closed), _) => {
                    let disk = |voter: &Member| self.reached(voter.id).map(|there| there.fsync);
                    retired(*closed, now.voters().map(disk))
                }
                (None, Some(member)) if !member.voting => "learner",
                (None, _) if me && self.leaving => "leaving",
                (None, _) if voter => "voter",
                (None, _) => "unjoined",
            };
            let kind = member.map_or("-", |member| match member.kind {
                Kind::Data => "data",
                Kind::Arbiter => "arbiter",
            });
            // the table names it, and else the file
            let mut addr = member.map_or(String::new(), |member| member.addr.clone());
            if addr.is_empty() {
                addr = if me {
                    self.config.peer_addr.clone()
                } else {
                    self.config.peer_address(id, "")
                };
            }
            if addr.is_empty() {
                addr.push('-');
            }
            let view = u8::from(self.core.view().contains(&id));
            let far = self.reached(id).map_or(
                "cursor=- applied=- durable=- fsync=- lag=- epoch=- first_slot=- gives_way=-".into(),
                |there| {
                    // an arbiter applies nothing, and is as far as its log. the kind of a removed voter is not known
                    let applied = match kind {
                        "arbiter" => Some(there.cursor),
                        "-" => None,
                        _ => Some(there.applied.map_or(0, |slot| slot + 1)),
                    };
                    let lag = applied.map(|slot| self.core.cursor().saturating_sub(slot));
                    format!(
                        "cursor={} applied={} durable={} fsync={} lag={} epoch={} first_slot={} gives_way={}",
                        there.cursor,
                        slot_text(there.applied),
                        there.durable,
                        fsync_word(there.fsync),
                        lag.map_or("-".into(), |lag| lag.to_string()),
                        there.epoch,
                        there.first_slot,
                        u8::from(self.gives_way(id)),
                    )
                },
            );
            lines.push(format!(
                "id={id} addr={addr} kind={kind} state={state} view={view} {far}"
            ));
        }
        let mut response = BytesMut::new();
        encode::array_header(&mut response, lines.len());
        for line in lines {
            encode::bulk(&mut response, line.as_bytes());
        }
        response.freeze()
    }

    /// how far a node is: this one, or a peer by its last heartbeat on the link that is open now
    fn reached(&self, id: NodeId) -> Option<Reached> {
        if id == self.config.node_id {
            let (now, next) = self.core.table();
            return Some(Reached {
                cursor: self.core.cursor(),
                applied: self.applied,
                durable: self.core.durable(),
                fsync: self.config.fsync == Fsync::Always,
                epoch: next.unwrap_or(now).epoch,
                first_slot: self.core.base(),
            });
        }
        let (there, beat) = self.core.progress(id).zip(self.beat(id))?;
        Some(Reached {
            cursor: there.cursor,
            applied: there.applied,
            durable: beat.durable,
            fsync: beat.fsync,
            epoch: there.epoch,
            first_slot: there.base,
        })
    }
}

/// the state of a removed voter, and for each voter whether it syncs. `retired` is the word to delete a log, so a voter
/// that nobody hears proves nothing for it
pub(super) fn retired(closed: bool, mut disks: impl Iterator<Item = Option<bool>>) -> &'static str {
    match closed {
        false => "retiring",
        true if disks.all(|syncs| syncs == Some(true)) => "retired",
        true => "retired(unsynced)",
    }
}

struct Reached {
    cursor: Slot,
    applied: Option<Slot>,
    durable: Slot,
    fsync: bool,
    /// of the newest state that it has delivered, whether that is in effect or not
    epoch: u32,
    /// where its log begins
    first_slot: Slot,
}

fn fsync_word(always: bool) -> &'static str {
    if always { "always" } else { "never" }
}

fn or_none(number: Option<u64>) -> String {
    number.map_or("none".into(), |number| number.to_string())
}

fn ids<'a>(members: impl Iterator<Item = &'a Member>) -> String {
    list(&members.map(|member| member.id).collect::<Vec<_>>())
}

/// with commas between them
fn list<'a>(ids: impl IntoIterator<Item = &'a NodeId>) -> String {
    let ids: Vec<_> = ids.into_iter().map(NodeId::to_string).collect();
    ids.join(",")
}

/// p50 and p99 of the samples, 0 without any
fn percentiles(samples: &VecDeque<u64>) -> [u64; 2] {
    let mut samples = samples.iter().copied().collect::<Vec<_>>();
    samples.sort_unstable();
    [50, 99].map(|pct| {
        samples
            .get((samples.len() * pct / 100).min(samples.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0)
    })
}

fn slot_text(slot: Option<Slot>) -> String {
    slot.map_or_else(|| "-1".into(), |slot| slot.to_string())
}

fn number<T: str::FromStr>(bytes: &[u8], message: &str) -> Result<T> {
    str::from_utf8(bytes)
        .ok()
        .and_then(|s| s.parse().ok())
        .with_context(|| message.to_owned())
}

pub(crate) fn error_reply(error: &str) -> Bytes {
    let error = error.replace(['\r', '\n'], " ");
    let mut response = BytesMut::new();
    if error.starts_with("ERR ") {
        encode::error(&mut response, error.as_bytes());
    } else {
        encode::error(&mut response, format!("ERR {error}").as_bytes());
    }
    response.freeze()
}
