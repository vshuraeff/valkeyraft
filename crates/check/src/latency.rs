//! per-mode latency of SET (blind) and INCR (not blind) measured from one client per node

use std::{fmt, time::Duration};

use anyhow::Context;

use crate::client::{Client, Mode};

pub const COMMANDS: [&str; 2] = ["SET", "INCR"];
const WARMUP: usize = 5;

#[derive(Clone, Debug, PartialEq)]
pub struct Sample {
    pub mode: Mode,
    pub node: usize,
    pub cmd: &'static str,
    pub n: usize,
    pub p50: Duration,
    pub p99: Duration,
}

#[derive(Clone, Debug, Default)]
pub struct Report {
    /// the injected round-trip time the table is also expressed in
    pub rtt: Option<Duration>,
    pub rows: Vec<Sample>,
}

impl Report {
    pub fn get(&self, mode: Mode, node: usize, cmd: &str) -> Option<&Sample> {
        self.rows
            .iter()
            .find(|s| s.mode == mode && s.node == node && s.cmd == cmd)
    }
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:<7} {:>4} {:<5} {:>5} {:>9} {:>9}",
            "mode", "node", "cmd", "n", "p50 ms", "p99 ms"
        )?;
        if let Some(rtt) = self.rtt {
            write!(
                f,
                " {:>8} {:>8}   (rtt = {:.1} ms)",
                "p50/rtt",
                "p99/rtt",
                ms(rtt)
            )?;
        }
        for s in &self.rows {
            write!(
                f,
                "\n{:<7} {:>4} {:<5} {:>5} {:>9.2} {:>9.2}",
                s.mode.as_str(),
                s.node,
                s.cmd,
                s.n,
                ms(s.p50),
                ms(s.p99)
            )?;
            if let Some(rtt) = self.rtt {
                let r = ms(rtt);
                write!(f, " {:>8.2} {:>8.2}", ms(s.p50) / r, ms(s.p99) / r)?;
            }
        }
        Ok(())
    }
}

/// nearest-rank percentile of sorted durations
pub fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    sorted[rank.clamp(1, sorted.len()) - 1]
}

/// `n` timed ops per command, mode and node; nodes are sampled concurrently, modes one after
/// another. a separately timed RING SYNC precedes each write so a pending async write on the
/// same connection is charged to the barrier
pub async fn sample(
    nodes: &[(usize, String)],
    modes: &[Mode],
    n: usize,
    rtt: Option<Duration>,
) -> anyhow::Result<Report> {
    let mut report = Report {
        rtt,
        rows: Vec::new(),
    };
    for &mode in modes {
        let tasks: Vec<_> = nodes
            .iter()
            .map(|(node, addr)| {
                let c = Client::new(*node, addr.clone()).with_mode(mode);
                tokio::spawn(sample_node(*node, mode, n, c))
            })
            .collect();
        for t in tasks {
            report.rows.extend(t.await??);
        }
    }
    Ok(report)
}

pub trait Connection {
    fn send(&mut self, cmd: &redis::Cmd) -> impl Future<Output = anyhow::Result<()>> + Send;
}

impl Connection for Client {
    async fn send(&mut self, cmd: &redis::Cmd) -> anyhow::Result<()> {
        self.query(cmd).await?;
        Ok(())
    }
}

pub async fn sample_node(
    node: usize,
    mode: Mode,
    n: usize,
    mut client: impl Connection,
) -> anyhow::Result<Vec<Sample>> {
    let mut rows = Vec::new();
    let mut barriers = Vec::with_capacity(n * COMMANDS.len());
    let mut sync = redis::cmd("RING");
    sync.arg("SYNC");
    for cmd in COMMANDS {
        let key = format!("vr:lat:{cmd}:{node}");
        let mut req = redis::cmd(cmd);
        req.arg(&key);
        if cmd == "SET" {
            req.arg("v");
        }
        let mut times = Vec::with_capacity(n);
        for i in 0..WARMUP + n {
            let start = std::time::Instant::now();
            client
                .send(&sync)
                .await
                .with_context(|| format!("RING SYNC on node {node}"))?;
            if i >= WARMUP {
                barriers.push(start.elapsed());
            }
            let t = std::time::Instant::now();
            client
                .send(&req)
                .await
                .with_context(|| format!("{cmd} on node {node} ({mode})"))?;
            if i >= WARMUP {
                times.push(t.elapsed());
            }
        }
        times.sort_unstable();
        rows.push(Sample {
            mode,
            node,
            cmd,
            n,
            p50: percentile(&times, 50.0),
            p99: percentile(&times, 99.0),
        });
    }
    barriers.sort_unstable();
    rows.push(Sample {
        mode,
        node,
        cmd: "SYNC",
        n: barriers.len(),
        p50: percentile(&barriers, 50.0),
        p99: percentile(&barriers, 99.0),
    });
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles() {
        let v: Vec<Duration> = (1..=100).map(Duration::from_millis).collect();
        assert_eq!(percentile(&v, 50.0), Duration::from_millis(50));
        assert_eq!(percentile(&v, 99.0), Duration::from_millis(99));
        assert_eq!(percentile(&v, 100.0), Duration::from_millis(100));
        assert_eq!(percentile(&v, 0.0), Duration::from_millis(1));
        assert_eq!(percentile(&v[..1], 99.0), Duration::from_millis(1));
        assert_eq!(percentile(&[], 50.0), Duration::ZERO);
    }

    #[test]
    fn table_in_ms_and_rtt_units() {
        let report = Report {
            rtt: Some(Duration::from_millis(20)),
            rows: vec![Sample {
                mode: Mode::Quorum,
                node: 0,
                cmd: "SET",
                n: 100,
                p50: Duration::from_millis(40),
                p99: Duration::from_millis(50),
            }],
        };
        let text = report.to_string();
        let row = text.lines().nth(1).expect("row");
        assert_eq!(
            row.split_whitespace().collect::<Vec<_>>(),
            [
                "quorum", "0", "SET", "100", "40.00", "50.00", "2.00", "2.50"
            ]
        );
        assert!(report.get(Mode::Quorum, 0, "SET").is_some());
        assert!(report.get(Mode::Full, 0, "SET").is_none());
    }
}
