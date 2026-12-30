//! a voter passes on what is decided in the slots of an owner that a peer does not hear, and a node knows how far
//! it is behind the others. docs/decisions.md, section 6, r6 and r7

use valkeyraft_proto::{NodeId, Slot, Value};

use crate::{AGAIN, Core, Msg, value_bytes};

impl Core {
    /// the owners that the last list of the peer leaves out. an owner that was there before keeps its place
    pub(crate) fn note_unheard(&mut self, peer: NodeId) {
        let states = &self.table.states;
        let owns = |x: &NodeId| states.iter().any(|s| s.owners.binary_search(x).is_ok());
        let other = &self.peers[&peer];
        let list = other.hears.as_deref().unwrap_or_default();
        let left_out = |x: &&NodeId| {
            **x != peer && **x != self.cfg.me && list.iter().all(|(id, _)| id != *x) && owns(x)
        };
        let place = |x: &NodeId| (*x, other.passed.get(x).copied().unwrap_or(0));
        let passed = self.peers.keys().filter(left_out).map(place).collect();
        self.peers.get_mut(&peer).expect("a member").passed = passed;
    }

    /// each call ends with it, so a decision goes on as soon as the cursor has passed it. nothing goes in a ring
    /// where each voter hears each owner
    pub(crate) fn pass_on(&mut self) {
        let peers = self.peers.iter().filter(|(to, _)| self.view.contains(to));
        let pairs = peers.flat_map(|(to, p)| p.passed.keys().map(|owner| (*to, *owner)));
        // an owner that this node does not hear either has other ways, or none
        let pairs: Vec<_> = pairs.filter(|(_, x)| self.view.contains(x)).collect();
        if pairs.is_empty() || self.silent() || self.table.at(self.cursor).bit(self.cfg.me) == 0 {
            return;
        }
        for (to, owner) in pairs {
            while self.pass_piece(to, owner) {}
        }
    }

    /// the next piece, if there is one and room for it. it says noop for each slot of the owner that it does not
    /// list, so it stays where this node knows all of them and the peer takes them: from the base to the
    /// cursor here, below the window there (r8), and in one ring (r9). it holds only slots of a ring with a majority of
    /// two: there the peer sees one vote of two for such a slot. in a larger ring the votes of the others reach it, and
    /// Fetch brings the rest
    fn pass_piece(&mut self, to: NodeId, owner: NodeId) -> bool {
        let other = &self.peers[&to];
        let from = other.passed[&owner].max(other.cursor);
        let end = other.cursor.saturating_add(self.lead()).min(self.cursor);
        let share = self.cfg.link_bytes / AGAIN;
        // the look at the queue is for the time that a piece without room takes in each call
        if from < self.base || from >= end || other.queued > share || other.waits.holds_the_turn() {
            return false;
        }
        let mut end = end.min(self.table.ring_end(from));
        let mut slots = self.owner_slots(owner, from, end).peekable();
        if self.table.at(from).majority == 2 && slots.peek().is_some() {
            let (mut values, mut left) = (Vec::new(), share);
            for s in slots {
                let value = self.decided.get(&s).expect("decided below the cursor");
                if *value == Value::Noop {
                    continue;
                }
                // the first one goes whatever its size, also above an eighth of the link, as in `answer_from`
                let bytes = value_bytes(value);
                if bytes > left && !values.is_empty() {
                    end = s;
                    break;
                }
                left = left.saturating_sub(bytes);
                values.push((s, value.clone()));
            }
            let piece = Msg::Decide {
                owner,
                from,
                to: end,
                values,
            };
            if !self.has_room(to, &piece, AGAIN) {
                return false;
            }
            self.send(to, piece);
        }
        let other = self.peers.get_mut(&to).expect("a member");
        other.passed.insert(owner, end);
        true
    }

    /// how many slots the furthest voter of the view was ahead in its last heartbeat. a new link takes that
    /// word away as little as it does for the lease
    pub fn lag(&self) -> Slot {
        let voters = self.view.iter().filter(|p| self.is_asked(**p));
        let cursors = voters
            .filter_map(|p| self.peers[p].word)
            .map(|(_, w)| w.cursor);
        cursors.max().unwrap_or(0).saturating_sub(self.cursor)
    }

    /// the lag, when it has been more than the window for longer than lease_ms without a break, and still is.
    /// then the writes of this node find no slot, and its reads are of any age
    pub fn behind(&self, now_ms: u64) -> Option<Slot> {
        let long = |since| now_ms.saturating_sub(since) > self.cfg.lease_ms;
        let lag = self.behind_since.is_some_and(long).then(|| self.lag());
        lag.filter(|lag| *lag > self.lead())
    }

    pub(crate) fn note_lag(&mut self) {
        let far = self.lag() > self.lead();
        self.behind_since = far.then(|| self.behind_since.unwrap_or(self.now));
    }
}
