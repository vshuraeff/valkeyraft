mod network;
mod store;

use anyhow::{Result, ensure};
use futures_util::future::try_join_all;
use openraft::{Config, Raft, SnapshotPolicy};
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use valkeyraft_check::{
    client::Mode,
    cluster::{Cluster, ClusterOpts, Turn},
    latency::{self, Report},
};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Command(Vec<String>);

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0[0])
    }
}

openraft::declare_raft_types!(C: D = Command, R = u64, Node = ());
type Node = Raft<C, store::State>;
const WAIT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
struct Profile {
    size: usize,
    uniform: bool,
    fsync: &'static str,
    samples: usize,
}

impl Profile {
    fn ms(self, a: usize, b: usize) -> u64 {
        match (a.min(b), a.max(b)) {
            _ if a == b => 0,
            (0, 1) => 10,
            _ if self.uniform => 10,
            (0, 2) => 40,
            _ => 0,
        }
    }

    async fn delay(self, a: usize, b: usize) {
        let ms = self.ms(a, b);
        if ms != 0 {
            sleep(Duration::from_millis(ms)).await;
        }
    }

    async fn ring(self) -> Result<Report> {
        let cluster = Cluster::start(ClusterOpts {
            size: self.size,
            fsync: self.fsync,
            debug_faults: true,
            turn: Turn::Alone,
            ..Default::default()
        })
        .await?;
        for a in 0..self.size {
            for b in 0..self.size {
                let ms = self.ms(a, b);
                if ms != 0 {
                    cluster.client(a).delay(b, ms).await?;
                }
            }
        }
        sleep(Duration::from_secs(1)).await;
        latency::sample(&cluster.addrs(), &Mode::ALL, self.samples, None).await
    }

    async fn start_raft(
        self,
        leader: usize,
        mut log: impl FnMut() -> std::io::Result<store::Log>,
    ) -> Result<Arc<OnceLock<Vec<Node>>>> {
        let config = Arc::new(
            Config {
                snapshot_policy: SnapshotPolicy::Never,
                heartbeat_interval: 50,
                election_timeout_min: 1500,
                election_timeout_max: 3000,
                ..Default::default()
            }
            .validate()?,
        );
        let cluster = Arc::new(OnceLock::new());
        let mut nodes = Vec::new();
        for from in 0..self.size {
            let net = network::Network {
                nodes: Arc::downgrade(&cluster),
                from,
                profile: self,
            };
            nodes.push(
                Raft::new(
                    from as u64,
                    config.clone(),
                    net,
                    log()?,
                    store::State::default(),
                )
                .await?,
            );
        }
        let nodes = cluster.get_or_init(|| nodes);
        let voters: BTreeMap<_, _> = (0..self.size as u64).map(|id| (id, ())).collect();
        nodes[leader].initialize(voters).await?;
        for node in nodes {
            node.wait(Some(WAIT))
                .current_leader(leader as u64, "initial election")
                .await?;
        }
        nodes[leader]
            .wait(Some(WAIT))
            .leader_with_quorum_acked(None, "initial write lease")
            .await?;
        Ok(cluster)
    }

    async fn raft(self, leader: usize) -> Result<Report> {
        let cluster = self
            .start_raft(leader, || store::Log::new(self.fsync == "always"))
            .await?;
        let nodes = cluster.get().unwrap();
        let mut report = Report::default();
        // raft has no local pre-commit SET. async INCR uses the quorum rule.
        for mode in [Mode::Quorum, Mode::Full] {
            let clients = (0..self.size).map(|origin| {
                let client = Forward {
                    nodes,
                    leader,
                    origin,
                    profile: self,
                    mode,
                };
                latency::sample_node(origin, mode, self.samples, client)
            });
            report
                .rows
                .extend(try_join_all(clients).await?.into_iter().flatten());
        }
        for node in nodes {
            ensure!(
                node.current_leader().await == Some(leader as u64),
                "leader changed"
            );
        }
        for node in nodes {
            node.shutdown().await?;
        }
        Ok(report)
    }
}

struct Forward<'a> {
    nodes: &'a [Node],
    leader: usize,
    origin: usize,
    profile: Profile,
    mode: Mode,
}

impl latency::Connection for Forward<'_> {
    async fn send(&mut self, cmd: &redis::Cmd) -> Result<()> {
        let args = cmd
            .args_iter()
            .map(|arg| match arg {
                redis::Arg::Simple(v) => String::from_utf8(v.to_vec()).unwrap(),
                _ => unreachable!("only simple arguments in the sampler"),
            })
            .collect::<Vec<_>>();
        let barrier = args[0] == "RING";
        let increment = args[0] == "INCR";
        let leader = self.leader;
        let profile = self.profile;
        profile.delay(self.origin, leader).await;
        let reply = timeout(WAIT, self.nodes[leader].client_write(Command(args))).await??;
        ensure!(!increment || reply.data > 0, "missing INCR reply");
        let index = reply.log_id.index;
        let nodes = self.nodes;
        let applied = |id: usize| async move {
            nodes[id]
                .wait(Some(WAIT))
                .applied_index_at_least(Some(index), "apply")
                .await?;
            Ok::<_, anyhow::Error>(())
        };
        if self.mode == Mode::Full && !barrier {
            try_join_all((0..profile.size).map(|id| async move {
                applied(id).await?;
                profile.delay(id, leader).await;
                Ok::<_, anyhow::Error>(())
            }))
            .await?;
        }
        profile.delay(leader, self.origin).await;
        if barrier {
            applied(self.origin).await?;
        }
        Ok(())
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    ensure!(
        args.len() == 5,
        "ring|0|1 3|5 g5|uniform always|never samples"
    );
    let size = args[1].parse()?;
    let samples = args[4].parse()?;
    ensure!(matches!(size, 3 | 5) && samples > 0);
    ensure!(matches!(args[2].as_str(), "g5" | "uniform"));
    let profile = Profile {
        size,
        samples,
        uniform: args[2] == "uniform",
        fsync: match args[3].as_str() {
            "always" => "always",
            "never" => "never",
            _ => anyhow::bail!("bad sync policy"),
        },
    };
    let start = std::time::Instant::now();
    let report = match args[0].as_str() {
        "ring" => profile.ring().await?,
        "0" => profile.raft(0).await?,
        "1" => profile.raft(1).await?,
        _ => anyhow::bail!("bad leader"),
    };
    println!("{} in {:?}\n{report}", args.join(" "), start.elapsed());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::Instant;

    // Both votes are necessary. Finish the election and a barrier before delaying just
    // the next write on each disk. client_write returns on apply at the leader.
    async fn write_time(leader_ms: u64, follower_ms: u64) -> Duration {
        let profile = Profile {
            size: 2,
            uniform: true,
            fsync: "always",
            samples: 1,
        };
        let mut disks = Vec::new();
        let cluster = profile
            .start_raft(0, || {
                let (log, delays) = store::Log::clock();
                disks.push(delays);
                Ok(log)
            })
            .await
            .unwrap();
        let nodes = cluster.get().unwrap();
        let barrier = nodes[0]
            .client_write(Command(vec!["RING".into(), "SYNC".into()]))
            .await
            .unwrap();
        nodes[1]
            .wait(Some(WAIT))
            .applied_index_at_least(Some(barrier.log_id.index), "barrier")
            .await
            .unwrap();
        for (disk, ms) in disks.iter().zip([leader_ms, follower_ms]) {
            if ms > 0 {
                disk.send(Duration::from_millis(ms)).unwrap();
            }
        }
        let start = Instant::now();
        let write = nodes[0].client_write(Command(vec!["INCR".into(), "key".into()]));
        let reply = timeout(WAIT, write).await.unwrap().unwrap();
        let elapsed = start.elapsed();
        assert_eq!(reply.data, 1);
        for node in nodes {
            node.shutdown().await.unwrap();
        }
        elapsed
    }

    #[tokio::test(start_paused = true)]
    async fn leader_sync_overlaps_replication() {
        // max(20, 10 + 20 + 10)
        assert_eq!(write_time(20, 20).await, Duration::from_millis(40));
    }

    #[tokio::test(start_paused = true)]
    async fn slow_follower_sync_does_not_trigger_backoff() {
        assert_eq!(write_time(0, 100).await, Duration::from_millis(120));
    }
}
