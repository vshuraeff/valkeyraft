//! the actor's side of a node that gives way (decisions R17): what it says of itself, and what it knows of the others

use std::time::Duration;

use tokio::time::Instant;
use valkeyraft_proto::NodeId;

use super::Node;
use crate::config::Order;

/// at the start of the node
pub(super) fn tell(order: Order) {
    let Some(ahead) = order.ahead() else {
        return;
    };
    tracing::info!(
        event = "give_way",
        give_way_ms = ahead.span_ms,
        give_way_budget = ahead.budget_per_s,
        "this node gives way: its own writes stand behind those that the others make at the same time. this covers a \
         round trip to the farthest writer of up to {} ms, less each pause that it has to bridge",
        ahead.span_ms
    );
}

impl Node {
    /// this node by its file, and a peer by its last heartbeat, until it has a new link. one that said nothing yet does
    /// not give way
    pub(super) fn gives_way(&self, id: NodeId) -> bool {
        if id == self.config.node_id {
            return self.config.order.give_way;
        }
        self.beats.get(&id).is_some_and(|beat| beat.gives_way)
    }

    pub(super) fn show_order(&mut self) {
        let owners: Vec<NodeId> = self.core.table().0.owners().map(|m| m.id).collect();
        let (ahead, open) = (self.core.claims_ahead(), self.core.waits_for());
        let now = self.status.now();
        self.status
            .order
            .turn(now, ahead, open, owners.iter().copied());

        let all = owners.len() > 1 && owners.iter().all(|&id| self.gives_way(id));
        let told = |at: Instant| at.elapsed() < Duration::from_secs(60);
        if all && ahead.is_some() && !self.all_give_way.is_some_and(told) {
            self.all_give_way = Some(Instant::now());
            tracing::warn!(
                event = "all_give_way",
                "every node with slots gives way, so their claims cost slots and none of them is faster. remove \
                 give_way from the nodes that are near each other"
            );
        }
    }
}

#[cfg(test)]
mod tests;
