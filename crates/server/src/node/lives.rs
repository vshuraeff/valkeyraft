//! one id, one log (decisions A12), as the actor runs it. the core decides. here its facts go into the hello and
//! the heartbeat once they are on the disk, a refusal goes to the peer or into the core, and a log that has ended
//! closes everything

use valkeyraft_core::NoTable;
use valkeyraft_core::config::Birth;
use valkeyraft_core::peers::PeerRecord;

use super::*;
use crate::hello::Progress;
use crate::status::NotBorn;
use crate::transport::Participants;

/// how long the link to a peer stays that the table names no more. the peer ends it when it has heard enough
pub(super) const LAST_WORDS: Duration = Duration::from_secs(10);

/// a peer that the table names no more and that still hears the last words
pub(super) struct Parting {
    peer: NodeId,
    addr: String,
    /// from the first word on: the step that changed the table can have been a long one
    until: Option<Instant>,
}

/// what the recovery of the core queued, but for the records: they are on the disk now. before it no hello may
/// leave, because the core counts them as said (`Born` above all)
pub(super) fn settle(
    core: &mut Core,
    wal: &mut Wal,
    journal: &mut wal::Journal,
    config: &Config,
    points: &Failpoints,
) -> Result<Vec<Output>> {
    let mut left = Vec::new();
    loop {
        let outputs = core.drain();
        journal.commit(wal, config, &outputs, points)?;
        let record = |o: &Output| {
            matches!(
                o,
                Output::Persist(_) | Output::Remember(_) | Output::Lineage(_)
            )
        };
        left.extend(outputs.into_iter().filter(|output| !record(output)));
        if !core.synced() {
            return Ok(left);
        }
    }
}

/// the list with each uid as the other places write it
pub(super) fn uids(birth: &Birth) -> String {
    let uids = birth
        .uids
        .iter()
        .map(|(id, uid)| format!("{id}={uid:016x}"));
    uids.collect::<Vec<_>>().join(", ")
}

/// what this log has written of a peer
pub(super) fn recorded(record: &PeerRecord) -> String {
    match record {
        PeerRecord::Birth(birth) => format!("the birth list, {}", uids(birth)),
        PeerRecord::Said { peer, uid, born } => {
            let said = if *born { "born" } else { "joined" };
            format!("node {peer} with uid {uid:016x} is {said}")
        }
        // the end of a log has its own line
        end => format!("{end:?}"),
    }
}

/// what the log on the disk lets a hello say
pub(super) fn fill(head: &mut Head, journal: &wal::Journal, core: &Core, applied: Option<Slot>) {
    let joined = journal.joined;
    (head.joined, head.born) = (joined, journal.born);
    head.lineage = journal.header.lineage;
    head.progress = Progress {
        fence: Some(core.fence().filter(|_| joined)),
        applied,
    };
    head.first = core.life().first;
    let (now, next) = core.table();
    let newest = next.unwrap_or(now);
    // two first starts have two tables, and the first state is compared for them (r5). a node that follows a
    // later table has it from a member, also before it joins
    let later = (head.first).is_some_and(|first| newest.epoch > first.epoch);
    let epoch = (joined || later).then_some(newest.epoch);
    if head.epoch != epoch {
        head.epoch = epoch;
        head.digest = epoch.map(|_| newest.digest());
    }
}

impl Node {
    /// after a sync: the hello and the heartbeat say what the log holds, and the handshakes go by the wals that
    /// it names
    pub(super) fn say(&mut self, votes: u64) {
        self.head.send_if_modified(|head| {
            let facts = |head: &Head| {
                let table = (head.first, head.epoch);
                (head.joined, head.born, head.lineage, head.progress, table)
            };
            let before = facts(head);
            head.link.as_mut().expect("link head").votes += votes;
            fill(head, &self.journal, &self.core, self.applied);
            votes > 0 || before != facts(head)
        });
    }

    /// from here on this node works with these peers. everything of one that the list leaves out ends, a base file
    /// on its way too, and its link a little later: the last words on it tell a removed node of its removal, and that
    /// it can stop
    pub(super) fn follow(&mut self, participants: &[(NodeId, String)]) {
        // a report can name one again. the core heard no hello on its link, so it calls anew
        let back = |p: &mut Parting| participants.iter().any(|(id, _)| *id == p.peer);
        for Parting { peer, .. } in self.parting.extract_if(.., back) {
            self.links.remove(&peer);
        }
        // its link can be down at this moment, and the last words have to reach it over the next one
        let leaves = |peer: &&Peer| participants.iter().all(|(id, _)| *id != peer.id);
        let leaving = Vec::from_iter(self.peers.borrow().iter().filter(leaves).cloned());
        let gone = Vec::from_iter(leaving.iter().map(|peer| peer.id));
        self.parting.extend(leaving.into_iter().map(|peer| Parting {
            peer: peer.id,
            addr: peer.addr,
            until: None,
        }));
        let peer = |(id, hint): &(NodeId, String)| {
            self.status.meets(*id);
            Peer {
                id: *id,
                addr: self.config.peer_address(*id, hint),
            }
        };
        let peers: Vec<_> = participants.iter().map(peer).collect();
        let answers = peers.iter().map(|peer| (peer.id, peer.addr.clone()));
        (self.acl.subscribers.origins.lock())
            .expect("no panic")
            .extend(answers);
        let (now, next) = self.core.table();
        let newest = next.unwrap_or(now);
        let voters = Vec::from_iter(newest.voters().map(|voter| voter.id));
        let ids = Vec::from_iter(peers.iter().map(|peer| peer.id));
        tracing::info!(
            event = "members",
            epoch = newest.epoch,
            ?voters,
            peers = ?ids,
            "the nodes that this one works with"
        );
        self.status
            .bases
            .stands(self.config.node_id, ids.into_iter());
        self.peers.send_replace(peers);
        self.route(participants);
        // behind the route: a base file that ends there leaves its hold
        for peer in gone {
            self.gone(peer);
        }
        self.name_peers();
    }

    /// with each heartbeat: one that is lost with a link comes again on the next one
    pub(super) fn say_last_words(&mut self) {
        let now = Instant::now();
        let over = |p: &mut Parting| *p.until.get_or_insert(now + LAST_WORDS) <= now;
        if self.parting.extract_if(.., over).count() != 0 {
            let peers = self.peers.borrow().clone();
            self.route(&Vec::from_iter(peers.into_iter().map(|p| (p.id, p.addr))));
        }
        for &Parting { peer: to, .. } in &self.parting {
            let msg = self.core.last_word();
            let early = false;
            self.outputs.push(Output::Send { to, msg, early });
        }
    }

    pub(super) fn parts(&self, peer: NodeId) -> bool {
        self.parting.iter().any(|p| p.peer == peer)
    }

    /// whether the table names a peer no more and this node works with it no more. what it says of this log counts for
    /// nothing, also what waited here until its last words were over
    pub(super) fn has_left(&self, peer: NodeId) -> bool {
        let (now, next) = self.core.table();
        peer < next.unwrap_or(now).next_id && self.peers.borrow().iter().all(|p| p.id != peer)
    }

    fn route(&mut self, participants: &[(NodeId, String)]) {
        self.revision += 1;
        let works = participants.iter().map(|(id, addr)| (*id, addr, false));
        let parting = self.parting.iter().map(|p| (p.peer, &p.addr, true));
        let list = Participants::new(self.revision, &self.core, works.chain(parting));
        for peer in self.transport.set_participants(list, &self.config) {
            self.unlink(peer);
            self.gone(peer);
        }
        // the peer calls again, and hears why there
        let other =
            |(id, link): (&NodeId, &PeerLink)| self.transport.other_role(link).then_some(*id);
        for peer in Vec::from_iter(self.links.iter().filter_map(other)) {
            self.unlink(peer);
        }
    }

    /// the wal of each peer that the records on the disk name
    pub(super) fn name_peers(&self) {
        for peer in &*self.peers.borrow() {
            if let Some(uid) = self.core.named_uid(peer.id) {
                self.transport.names(peer.id, uid);
            }
        }
        if let Some(birth) = self.core.birth() {
            self.status.birth.get_or_init(|| birth.clone());
        }
    }

    /// whether the hello of this link is that of the one wal of the peer (a12). nothing of another one may reach
    /// the core, so such a link is never installed
    pub(super) fn takes_life(
        &mut self,
        now: u64,
        peer: NodeId,
        link: &PeerLink,
    ) -> Result<(), Refusal> {
        // it only hears the last words here, whoever it is: `peer_message` takes nothing from it
        if self.parts(peer) {
            return Ok(());
        }
        let head = link.head();
        let life = Life {
            uid: head.uid,
            joined: head.joined,
            born: head.born,
            first: head.first,
            lineage: head.lineage,
        };
        self.core.on_hello(now, peer, life)?;
        if self.reports.insert(peer, life.uid) != Some(life.uid) {
            self.forget(peer);
        }
        self.bound.take_if(|(by, _)| *by == peer);
        let votes = head.link.expect("link stamp").votes;
        self.transport
            .heard_votes(peer, life.uid, life.joined, votes);
        self.beats.remove(&peer);
        Ok(())
    }

    /// the link takes nothing more from now on. the peer hears why after the next sync, because the reason rests
    /// on what this log knows
    pub(super) fn give_up(&mut self, peer: NodeId, link: PeerLink, refusal: Refusal) {
        let (uid, word) = (link.head().uid, refusal.word());
        self.transport.refuses(peer, word);
        if let Some(suppressed) = self.status.handshake_failures.refusal(peer, word) {
            tracing::warn!(
                event = "peer_refused",
                peer,
                reason = word,
                suppressed,
                uid = format!("{uid:016x}"),
                "peer refused: {}",
                hello::words(&refusal)
            );
        }
        self.given_up.push((link, refusal));
    }

    /// what the peer says of the log here, in the answer to the newest hello
    pub(super) fn refused(&mut self, peer: NodeId, refusal: Refusal) {
        if self.has_left(peer) {
            return;
        }
        if let Refusal::LostLog { named, born: None } = refusal
            && !self.journal.born
        {
            self.bound = Some((peer, named));
        }
        self.core.on_refused(self.now_ms(), peer, refusal);
    }

    /// the core has given the log up. the record is synced before a link closes, and nothing else of the batch
    /// goes out
    pub(super) fn ends(&mut self) -> Result<()> {
        while let Some((peer, refusal)) = self.transport.take_refusal() {
            self.refused(peer, refusal);
        }
        let Some(record) = self.core.stopped().cloned() else {
            return Ok(());
        };
        if self.status.ended.get().is_some() {
            return Ok(());
        }
        // a file that gets its name now comes first, and this waits for one rename and the sync of its
        // directory at most. a take that comes to its rename later finds the log given up
        let status = self.status.clone();
        let _naming = status.naming();
        self.journal
            .condemn(&mut self.wal, record.clone())
            .context("sync the end of the log")?;
        self.stop_voting(record);
        Ok(())
    }

    pub(super) fn stop_voting(&mut self, record: PeerRecord) {
        let text = crate::status::ended(self.config.node_id, self.head.borrow().uid, &record);
        self.status.ended.set(record).expect("a log ends once");
        self.status.donor.gives(false);
        self.transport.stop();
        self.links.clear();
        self.given_up.clear();
        self.beats.clear();
        self.lose_sign_in("the log has ended");
        self.acl.serves_no_more(ENDED);
        self.blocking.wake_all();
        self.answer_waiters(false, true);
        self.end_all_orders();
        tracing::error!(event = "log_ended", "{text}");
    }

    /// what one wal said counts for no other wal of the id. the table can name another one while the link is
    /// down, and then no hello tells it
    pub(super) fn judge_reports(&mut self) {
        let core = &self.core;
        let wrong = |(id, uid): (&NodeId, &u64)| {
            let named = core.named_uid(*id)?;
            (named != *uid).then_some(*id)
        };
        let wrong: Vec<_> = self.reports.iter().filter_map(wrong).collect();
        for peer in wrong {
            self.reports.remove(&peer);
            self.forget(peer);
        }
    }

    fn gone(&mut self, peer: NodeId) {
        self.reports.remove(&peer);
        self.forget(peer);
        self.fetch.forget(peer);
        self.status.donor.forget(peer);
    }

    /// the witnesses of `startup` and `sign_in` stay: only a log of this history that has joined is one, so a named one
    fn forget(&mut self, peer: NodeId) {
        self.beats.remove(&peer);
        self.clock_samples.forget(peer);
        self.status.forget(peer);
    }

    /// what keeps this node from its birth: in /status always, in the log when it changes and again while it
    /// lasts
    pub(super) fn tell_join(&mut self) {
        let table = self.core.table_wait().map(|why| match why {
            NoTable::Cut { .. } if self.lacks_a_donor() => NotBorn::NoFile(why),
            why => NotBorn::Table(why),
        });
        let wait = table.or_else(|| self.core.join_wait().cloned().map(NotBorn::Wait));
        let bound = self.bound.filter(|_| !self.journal.born);
        let why = bound
            .map(|(_, named)| NotBorn::Bound {
                node: self.config.node_id,
                named,
                uid: self.journal.header.uid,
            })
            .or(wait);
        self.status.joining(why.as_ref());
        let told = self.join_told.as_ref();
        let told =
            told.filter(|(at, told)| at.elapsed() < TOLD_AGAIN && why.as_ref() == Some(told));
        if told.is_none() {
            if let Some(why) = &why {
                tracing::info!(event = "joining", "{why}");
            }
            self.join_told = why.map(|why| (Instant::now(), why));
        }
    }
}

#[cfg(test)]
mod tests;
