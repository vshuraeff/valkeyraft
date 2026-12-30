//! for whom the writes of this node wait, and what it claims when it gives way (docs/decisions.md R17)

use std::collections::BTreeMap;
use std::sync::Mutex;

use valkeyraft_core::AheadInfo;
use valkeyraft_proto::NodeId;

/// written by the actor at the end of each turn
#[derive(Default)]
pub(crate) struct Order(Mutex<State>);

#[derive(Default)]
struct State {
    ahead: Option<AheadInfo>,
    /// the owner of the open slot at the cursor, and when the turn ended that said so
    open: Option<(NodeId, u64)>,
    /// microseconds for each owner of a slot
    waited: BTreeMap<NodeId, u64>,
}

impl Order {
    /// the time since the last turn belongs to the owner whose slot was open then
    pub(crate) fn turn(
        &self,
        now: u64,
        ahead: Option<AheadInfo>,
        open: Option<NodeId>,
        owners: impl Iterator<Item = NodeId>,
    ) {
        let state = &mut *self.0.lock().unwrap();
        for owner in owners {
            state.waited.entry(owner).or_default();
        }
        let open = open.map(|owner| (owner, now));
        if let Some((owner, since)) = std::mem::replace(&mut state.open, open) {
            *state.waited.entry(owner).or_default() += now.saturating_sub(since);
        }
        state.ahead = ahead;
    }

    /// none on a node that does not give way
    pub(crate) fn ahead(&self) -> Option<AheadInfo> {
        self.0.lock().unwrap().ahead
    }

    pub(crate) fn waited(&self) -> BTreeMap<NodeId, u64> {
        self.0.lock().unwrap().waited.clone()
    }
}
