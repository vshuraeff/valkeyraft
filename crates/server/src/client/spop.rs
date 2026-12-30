//! the candidates of SPOP, read from the local backend before the entry is proposed (docs/decisions.md
//! section 4). the read is the proxy's own: it waits for no earlier write, watches nothing, is no
//! command of the client, and shows it nothing.

use anyhow::Result;
use valkeyraft_backend::{Draw, Drawn};
use valkeyraft_cmd::Command;
use valkeyraft_cmd::spop::{Candidates, asks};
use valkeyraft_proto::Watch;

use super::Session;
use crate::api::Request;

impl Session {
    /// for the SPOPs among `commands`, which the permission check has passed. a failed read gives none.
    /// a transaction that is sure to abort gets none either: the log would keep them for nothing
    pub(super) async fn candidates(
        &self,
        commands: &[Command],
        watch: &[Watch],
    ) -> Result<Candidates> {
        // a blocking command keeps its place among them
        let asks = asks(
            commands
                .iter()
                .map(|command| command.argv().unwrap_or_default()),
        );
        if asks.is_empty() || (!watch.is_empty() && self.broken(watch).await?) {
            return Ok(Candidates::default());
        }
        let draws: Vec<_> = asks
            .iter()
            .map(|ask| Draw {
                key: &ask.key,
                needed: ask.needed,
                spares: ask.spares,
            })
            .collect();
        let take = |candidates: &mut Candidates, at: usize, drawn: Drawn| {
            candidates.add(&asks[at], drawn.answered, drawn.members);
        };
        Ok(self.hints.draw(self.db, &draws, take).await)
    }

    async fn broken(&self, watch: &[Watch]) -> Result<bool> {
        let watch = watch.to_vec();
        self.request(|reply| Request::Broken { watch, reply }).await
    }
}
