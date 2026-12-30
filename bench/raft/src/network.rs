use std::{
    sync::{OnceLock, Weak},
    time::Duration,
};

use super::{C, Node, Profile};
use futures_util::{Stream, StreamExt, stream};
use openraft::{
    base::{BoxFuture, BoxStream},
    errors::{RPCError, ReplicationClosed, StreamingError, Timeout, Unreachable},
    network::{RPCOption, RPCTypes, RaftNetworkFactory, RaftNetworkV2},
    raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse},
    type_config::alias::{SnapshotOf, VoteOf},
};
use tokio::time::{Instant, timeout_at};

// Bound each wait at the follower independently of the 50 ms heartbeat and the wire delays.
const FOLLOWER_WAIT: Duration = Duration::from_secs(1);

// each message starts its own timer. deliver in order even if the timers wake out of order.
fn transit<S: Stream>(
    input: S,
    profile: Profile,
    from: usize,
    to: usize,
) -> impl Stream<Item = S::Item> {
    input
        .map(move |item| async move {
            profile.delay(from, to).await;
            item
        })
        .buffered(64)
}

pub struct Network {
    pub nodes: Weak<OnceLock<Vec<Node>>>,
    pub from: usize,
    pub profile: Profile,
}

pub struct Link {
    network: Network,
    to: usize,
}

impl RaftNetworkFactory<C> for Network {
    type Network = Link;

    async fn new_client(&mut self, target: u64, _: &()) -> Link {
        Link {
            network: Network {
                nodes: self.nodes.clone(),
                ..*self
            },
            to: target as usize,
        }
    }
}

impl Link {
    async fn send<T, E: std::error::Error + 'static>(
        &self,
        rpc: impl AsyncFnOnce(Node) -> Result<T, E>,
    ) -> Result<T, RPCError<C>> {
        let n = &self.network;
        let nodes = n
            .nodes
            .upgrade()
            .ok_or_else(|| Unreachable::from_string("cluster stopped"))?;
        n.profile.delay(n.from, self.to).await;
        let reply = rpc(nodes.get().unwrap()[self.to].clone()).await;
        n.profile.delay(self.to, n.from).await;
        reply.map_err(|e| Unreachable::new(&e).into())
    }
}

impl RaftNetworkV2<C> for Link {
    type SnapshotData = ();

    fn stream_append<'s, S>(
        &'s mut self,
        input: S,
        _: RPCOption,
    ) -> BoxFuture<'s, Result<BoxStream<'s, Result<AppendResult<C>, RPCError<C>>>, RPCError<C>>>
    where
        S: Stream<Item = AppendEntriesRequest<C>> + Send + Unpin + 'static,
    {
        Box::pin(async move {
            let (profile, from, to) = (self.network.profile, self.network.from, self.to);
            let nodes = self
                .network
                .nodes
                .upgrade()
                .ok_or_else(|| Unreachable::from_string("cluster stopped"))?;
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let requests = transit(input, profile, from, to).inspect(move |_| {
                let _ = tx.send(Instant::now() + FOLLOWER_WAIT);
            });
            let replies = nodes.get().unwrap()[to].stream_append(requests);
            // dropping the follower stream cancels its reader. no queue survives into another call.
            let replies = stream::unfold(Some((rx, Box::pin(replies))), move |state| async move {
                let (mut rx, mut replies) = state?;
                let deadline = rx.recv().await?;
                let result = match timeout_at(deadline, replies.next()).await {
                    Ok(Some(Ok(reply))) => Ok(reply),
                    Ok(Some(Err(e))) => Err(Unreachable::new(&e).into()),
                    Ok(None) => return None,
                    Err(_) => Err(RPCError::Timeout(Timeout {
                        action: RPCTypes::AppendEntries,
                        id: from as u64,
                        target: to as u64,
                        timeout: FOLLOWER_WAIT,
                    })),
                };
                let more = matches!(result, Ok(Ok(_)));
                Some((result, more.then_some((rx, replies))))
            });
            let output: BoxStream<'s, _> = Box::pin(transit(replies, profile, to, from));
            Ok(output)
        })
    }

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        _: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        self.send(async move |node| node.append_entries(rpc).await)
            .await
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<C>,
        _: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.send(async move |node| node.vote(rpc).await).await
    }

    async fn full_snapshot(
        &mut self,
        _: VoteOf<C>,
        _: SnapshotOf<C, ()>,
        _: impl Future<Output = ReplicationClosed> + Send + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        unreachable!("snapshots disabled")
    }
}

#[tokio::test(start_paused = true)]
async fn entries_and_commit_share_the_link() {
    use crate::store;
    use openraft::{
        LogId, Vote,
        impls::{Entry, EntryPayload, leader_id_adv::LeaderId},
    };
    use std::sync::Arc;
    use tokio::time::sleep;

    let profile = Profile {
        size: 3,
        uniform: true,
        fsync: "never",
        samples: 2,
    };
    let cluster = Arc::new(OnceLock::new());
    let network = |from| Network {
        nodes: Arc::downgrade(&cluster),
        from,
        profile,
    };
    let follower = Node::new(
        0,
        Default::default(),
        network(0),
        store::Log::new(false).unwrap(),
        store::State::default(),
    )
    .await
    .unwrap();
    let nodes = cluster.get_or_init(|| vec![follower]);
    let mut link = network(1).new_client(0, &()).await;
    let log = |index| {
        LogId::new(
            LeaderId {
                term: 1,
                node_id: 1,
            },
            index,
        )
    };
    let ms = Duration::from_millis;
    let start = Instant::now();
    let (commit, committed) = tokio::sync::oneshot::channel();
    let input = stream::iter(0..2)
        .then(move |i| async move {
            if i == 1 {
                sleep(ms(1)).await;
            }
            assert_eq!(start.elapsed(), ms(i));
            AppendEntriesRequest {
                vote: Vote::new_committed(1, 1),
                prev_log_id: i.checked_sub(1).map(log),
                entries: vec![Entry {
                    log_id: log(i),
                    payload: EntryPayload::Blank,
                }],
                leader_commit: None,
            }
        })
        .chain(stream::once(async move {
            committed.await.unwrap();
            AppendEntriesRequest {
                vote: Vote::new_committed(1, 1),
                prev_log_id: Some(log(1)),
                entries: vec![],
                leader_commit: Some(log(1)),
            }
        }));
    let mut replies = link
        .stream_append(Box::pin(input), RPCOption::new(ms(200)))
        .await
        .unwrap();
    for i in 0..2 {
        let ack = replies.next().await.unwrap().unwrap().unwrap();
        assert_eq!(ack, Some(log(i)));
        assert_eq!(start.elapsed(), ms(i + 20));
    }
    commit.send(()).unwrap();
    let applied = async {
        nodes[0]
            .wait(Some(ms(100)))
            .applied_index_at_least(Some(1), "commit")
            .await
            .unwrap();
        assert_eq!(start.elapsed(), ms(31));
    };
    let (reply, ()) = tokio::join!(replies.next(), applied);
    assert_eq!(reply.unwrap().unwrap().unwrap(), Some(log(1)));
    assert_eq!(start.elapsed(), ms(41));
    assert!(replies.next().await.is_none());
    nodes[0].shutdown().await.unwrap();
}
