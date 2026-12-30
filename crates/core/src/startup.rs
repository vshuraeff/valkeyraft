//! what a node waits for before it serves clients: the startup target (a8)
//! and the sign-in target, which the same rule fixes. the caller says what it heard and applied, and
//! which rings are open; nothing here reads a clock or does i/o.

use std::collections::BTreeMap;

use valkeyraft_proto::{NodeId, Slot};

use crate::config::ConfigState;
use crate::witnessed;

/// a8 startup target: every slot below it must be applied before the node serves
pub struct Startup {
    me: NodeId,
    target: Option<Slot>,
    /// this node's own witness, once it counts as one
    local: Option<Slot>,
    /// also what came after the target was fixed: a ring change can open it again
    first_peers: BTreeMap<NodeId, Slot>,
    /// the voters of each open ring, of which this node can be one. a majority of each fixes the target, and a
    /// fixed one keeps those that fixed it
    voters: Vec<Vec<NodeId>>,
}

/// the states of the rings that are open now, as `Core::table` gives them
type Open<'a> = (&'a ConfigState, Option<&'a ConfigState>);

fn voters((current, pending): Open) -> Vec<Vec<NodeId>> {
    let of = |state: &ConfigState| state.voters().map(|m| m.id).collect();
    [Some(current), pending]
        .into_iter()
        .flatten()
        .map(of)
        .collect()
}

impl Startup {
    /// local: the node's own witness at recovery, or none while only other nodes may witness for it. the
    /// own witness is one of the majority from the moment when it is there (own)
    pub fn new(me: NodeId, local: Option<Slot>, open: Open) -> Self {
        Self {
            me,
            target: None,
            local,
            first_peers: BTreeMap::new(),
            voters: voters(open),
        }
    }

    /// before the node is ready: its table has changed, or a pending ring is in effect.
    ///
    /// a fixed target opens again for a ring of other voters than those that fixed it, because an entry of that
    /// ring can have a quorum that meets none of the witnesses. for any other change it stays: an address, a
    /// learner, the end of an old ring. else a witness that came late would raise it with each of them. it also
    /// stays at or below the slot of a ring change: whoever accepted the change reports a value above it, so a
    /// target of a majority that knew of the change lies above it too
    pub fn open_rings(&mut self, open: Open) {
        let slot = match open {
            (_, Some(next)) => next.decided_at().unwrap_or(0),
            (current, None) => current.ring_start,
        };
        if self.target.is_none_or(|target| slot < target) {
            self.installs(open);
        }
    }

    /// the same for an install, which passes the slots of the changes before its table. so the slot of the last
    /// change says nothing: an entry of a ring before it can lie above the target, and no witness knew that ring
    pub fn installs(&mut self, open: Open) {
        let voters = voters(open);
        let known = voters.iter().all(|ring| self.voters.contains(ring));
        if self.target.is_some() && known {
            return;
        }
        self.voters = voters;
        self.target = None;
        self.freeze();
    }

    /// the frozen target, or none while it is not fixed yet
    pub fn target(&self) -> Option<Slot> {
        self.target
    }

    /// only a witness's heartbeat counts: a promoted voter has no vote below its fence, so its cursor and its
    /// accepted frontier tell nothing of those slots. its first heartbeat as a witness counts once it
    /// reaches its fence
    pub fn heartbeat(&mut self, peer: NodeId, witness: bool, cursor: Slot, accepted: Option<Slot>) {
        if !witness {
            return;
        }
        self.first_peers
            .entry(peer)
            .or_insert(witnessed(cursor, accepted));
        self.freeze();
    }

    /// this node's own witness on the live core, while the target is not frozen: a node that was
    /// no witness at recovery counts itself once its witness reaches its fence. the witness then
    /// lies above every entry of the rings before its promotion, and above every accept of its own, which
    /// its wal holds
    pub fn own(&mut self, local: Option<Slot>) {
        if self.target.is_none() {
            self.local = self.local.or(local);
            self.freeze();
        }
    }

    fn freeze(&mut self) {
        let own = self.local.map(|_| self.me);
        let is = |id: &&NodeId| self.first_peers.contains_key(id) || own == Some(**id);
        let fixed =
            (self.voters.iter()).all(|ring| ring.iter().filter(is).count() > ring.len() / 2);
        if self.target.is_none() && fixed {
            let values = self.first_peers.values().copied();
            self.target = Some(values.fold(self.local.unwrap_or(0), Slot::max));
        }
    }

    /// whether the applied prefix reaches the target and the marker at which the backend resumes
    pub fn reached(&self, applied: Option<Slot>, backend_floor: Option<Slot>) -> bool {
        let Some(target) = self.target else {
            return false;
        };
        let required_slot = target.checked_sub(1).max(backend_floor);
        applied >= required_slot
    }
}

#[cfg(test)]
mod tests {
    use valkeyraft_proto::{ChangeId, ConfigChange, Kind, NodeId, Op, Slot};

    use super::Startup;
    use crate::config::{ConfigState, LEAD};

    fn of(me: u16, local: Option<u64>, nodes: u8) -> Startup {
        Startup::new(me, local, (&ConfigState::genesis(nodes), None))
    }

    /// for 3 and 5 nodes, with and without an own witness: no target below a majority, the
    /// greatest witness value at it, and nothing moves a frozen target
    #[test]
    fn the_target_freezes_at_a_majority_of_witnesses() {
        // nodes, own witness, the peer witness values that make the majority, in the order heard;
        // the greatest value of every row is 9
        let rows: [(u8, Option<u64>, &[u64]); 6] = [
            (3, Some(4), &[9]),
            (3, Some(9), &[4]),
            (3, None, &[9, 4]),
            (5, Some(4), &[9, 2]),
            (5, Some(9), &[4, 2]),
            (5, None, &[4, 9, 2]),
        ];
        for (nodes, local, peers) in rows {
            let row = format!("{nodes} nodes, own {local:?}, peers {peers:?}");
            let mut startup = of(0, local, nodes);
            for (peer, &value) in (1..).zip(peers) {
                startup.own(local);
                assert_eq!(startup.target(), None, "below a majority: {row}");
                assert!(!startup.reached(Some(u64::MAX), None), "{row}");
                // neither a non-witness nor a second heartbeat of a counted peer is one more
                startup.heartbeat(100, false, 99, None);
                if peer > 1 {
                    startup.heartbeat(1, true, 99, None);
                }
                assert_eq!(startup.target(), None, "below a majority: {row}");
                startup.heartbeat(peer, true, value, None);
            }
            assert_eq!(startup.target(), Some(9), "at a majority: {row}");
            // above the majority: a new peer, a counted one and the node itself
            startup.heartbeat(u16::from(nodes) - 1, true, 50, Some(60));
            startup.heartbeat(1, true, 70, None);
            startup.own(Some(80));
            assert_eq!(startup.target(), Some(9), "frozen: {row}");
        }
    }

    /// the ring of 0, 1 and 2 gets the voters 3 and 4 while node 0 replays its log
    #[test]
    fn a_ring_change_below_the_target_opens_it_again() {
        let old = ConfigState::genesis(3);
        let new = ring_after(8, 0..5);
        let fixed = || {
            let mut startup = of(0, Some(4), 3);
            startup.heartbeat(1, true, 9, None);
            assert_eq!(startup.target(), Some(9));
            startup
        };
        let mut startup = fixed();
        // the change at a slot from the target on is not one that this start has to know
        startup.open_rings((&old, Some(&ring_after(9, 0..5))));
        assert_eq!(startup.target(), Some(9));
        // 0 and 1 are no majority of the five
        startup.open_rings((&old, Some(&new)));
        assert_eq!(startup.target(), None);
        assert!(!startup.reached(Some(100), None));
        startup.heartbeat(3, false, 50, None);
        assert_eq!(startup.target(), None);
        startup.heartbeat(3, true, 12, None);
        assert_eq!(startup.target(), Some(12));

        // two that are a majority of the new ring and not of the old one
        let mut startup = Startup::new(9, None, (&old, Some(&new)));
        for (peer, target) in [(2, None), (3, None), (4, None), (0, Some(9))] {
            startup.heartbeat(peer, true, 9, None);
            assert_eq!(startup.target(), target, "{peer}");
        }

        // what came while the target stood counts when it opens
        let mut startup = fixed();
        startup.heartbeat(4, true, 20, None);
        assert_eq!(startup.target(), Some(9));
        startup.open_rings((&old, Some(&new)));
        assert_eq!(startup.target(), Some(20));
    }

    /// c12: the change to the ring of 1, 3 and 4 is above the target, but one before it can be below. what 3 and 4
    /// have decided alone counts, unless an install leaves the voters as they were
    #[test]
    fn an_install_opens_a_target_for_other_voters_wherever_their_ring_begins() {
        let mut startup = of(0, Some(4), 3);
        startup.heartbeat(1, true, 9, None);
        startup.heartbeat(3, true, 30, None);
        startup.installs((&ring_after(500, 0..3), None));
        assert_eq!(startup.target(), Some(9));
        let other = ring_after(900, [1, 3, 4]);
        startup.open_rings((&other, None));
        assert_eq!(startup.target(), Some(9), "a node that sees each slot");
        startup.installs((&other, None));
        assert_eq!(startup.target(), Some(30));
    }

    /// a8: 0 and 1 fixed the target, and what 2 says comes late. only a ring of other voters may ask it
    #[test]
    fn a_change_that_leaves_the_voters_as_they_are_moves_no_fixed_target() {
        let first = ConfigState::genesis(3);
        let after = |state: &ConfigState, slot, op| {
            let id = ChangeId {
                origin: 1,
                incarnation: 1,
                seq: slot,
            };
            let expects = state.epoch;
            state
                .change(slot, &ConfigChange { id, expects, op })
                .unwrap()
        };
        let addr = || "h:1".to_owned();
        let mut startup = of(0, Some(4), 3);
        startup.heartbeat(1, true, 9, None);
        startup.heartbeat(2, true, 90, None);
        let moved = after(
            &first,
            1,
            Op::SetAddr {
                id: 1,
                addr: addr(),
            },
        );
        let learner = Op::Add {
            id: 300,
            addr: addr(),
            kind: Kind::Data,
        };
        let grown = after(&moved, 2, learner);
        let shrunk = after(&grown, 3, Op::Remove { id: 300 });
        // the first one again: the answer of a peer without a new state
        for state in [&first, &moved, &grown, &shrunk] {
            startup.open_rings((state, None));
            assert_eq!(startup.target(), Some(9), "{state:?}");
        }
        // the voters 0 and 2: a majority of them needs 2
        let next = after(&shrunk, 4, Op::Remove { id: 1 });
        startup.open_rings((&shrunk, Some(&next)));
        assert_eq!(startup.target(), Some(90));
        // the end of the old ring. 2 and 0 were a majority of the new one already
        startup.heartbeat(7, true, LEAD * 2, None);
        startup.open_rings((&next, None));
        assert_eq!(startup.target(), Some(90));
    }

    /// the ring that a change at this slot gives
    fn ring_after(slot: Slot, voters: impl IntoIterator<Item = NodeId>) -> ConfigState {
        ConfigState {
            epoch: 1,
            ring: 1,
            start: slot + LEAD,
            ring_start: slot + LEAD,
            ..ConfigState::first(voters)
        }
    }

    /// a node without a table has no ring, so nothing fixes its target. a witness that is no voter counts for none
    #[test]
    fn only_the_voters_of_a_ring_fix_a_target() {
        let mut candidate = of(3, Some(0), 0);
        let mut removed = of(3, Some(9), 3);
        for startup in [&mut candidate, &mut removed] {
            startup.own(Some(9));
            startup.heartbeat(1, true, 9, None);
            startup.heartbeat(4, true, 9, None);
            assert_eq!(startup.target(), None);
        }
        removed.heartbeat(0, true, 9, None);
        assert_eq!((removed.target(), candidate.target()), (Some(9), None));
        // ids have gaps
        let ring = ConfigState::first([0, 7, 300]);
        assert_eq!((ring.next_id, ring.majority()), (301, 2));
        assert_eq!((ring.owner(5), ring.owner(6)), (Some(300), Some(0)));
        let mut startup = Startup::new(300, Some(1), (&ring, None));
        startup.heartbeat(2, true, 9, None);
        assert_eq!(startup.target(), None);
        startup.heartbeat(7, true, 4, None);
        assert_eq!(startup.target(), Some(9));
    }

    /// the own witness can be the last one
    #[test]
    fn a_node_that_becomes_a_witness_completes_the_majority() {
        let mut startup = of(0, None, 5);
        startup.heartbeat(1, true, 3, None);
        startup.heartbeat(2, true, 5, None);
        assert_eq!(startup.target(), None);
        startup.own(Some(7));
        assert_eq!(startup.target(), Some(7));
    }
}
