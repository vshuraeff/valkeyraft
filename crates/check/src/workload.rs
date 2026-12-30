//! workload drivers for the e2e scenarios

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use rand::{RngExt, SeedableRng, rngs::SmallRng};
use redis::Cmd;
use tokio::time::sleep;

use crate::{
    client::{CallError, Client},
    history::{Call, Outcome, Recorder},
};

const BACKOFF: Duration = Duration::from_millis(20);

/// issues the calls `next(n)` makes (n = 0, 1, ...) from one client until the deadline or
/// until `next` returns None, recording each; backs off briefly after a failed call
pub async fn drive(
    rec: Arc<Recorder>,
    client_id: usize,
    mut c: Client,
    until: Instant,
    mut next: impl FnMut(u64) -> Option<Call>,
) {
    for n in 0.. {
        if Instant::now() >= until {
            break;
        }
        let Some(call) = next(n) else { break };
        if !matches!(rec.record(client_id, &mut c, call).await, Outcome::Ok(_)) {
            sleep(BACKOFF).await;
        }
    }
}

pub fn incr(key: &str) -> impl FnMut(u64) -> Option<Call> + Send + 'static {
    let key = key.to_string();
    move |_| Some(Call::Incr { key: key.clone() })
}

/// RPUSH of elements unique across clients
pub fn rpush(key: &str, client_id: usize) -> impl FnMut(u64) -> Option<Call> + Send + 'static {
    let key = key.to_string();
    move |n| {
        Some(Call::Rpush {
            key: key.clone(),
            elem: format!("{client_id}-{n}"),
        })
    }
}

/// per-key op budgets shared by register clients, so no key outgrows the checker's limit
pub fn register_budgets(keys: usize) -> Arc<Vec<AtomicUsize>> {
    Arc::new((0..keys).map(|_| AtomicUsize::new(0)).collect())
}

/// SET of unique values or RING SYNC + GET on keys `r<k>` while their budgets last
pub fn register(
    budgets: Arc<Vec<AtomicUsize>>,
    per_key: usize,
    client_id: usize,
) -> impl FnMut(u64) -> Option<Call> + Send + 'static {
    let mut rng = SmallRng::seed_from_u64(client_id as u64);
    move |n| {
        let start = rng.random_range(0..budgets.len());
        let k = (0..budgets.len())
            .map(|d| (start + d) % budgets.len())
            .find(|&k| budgets[k].fetch_add(1, Ordering::Relaxed) < per_key)?;
        let key = format!("r{k}");
        Some(if rng.random_bool(0.5) {
            Call::Set {
                key,
                value: format!("{client_id}-{n}"),
            }
        } else {
            Call::Get { key }
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MixedStats {
    pub ok: u64,
    pub err: u64,
    pub unknown: u64,
}

impl MixedStats {
    /// at least `min_ok` commands succeeded and at least half of all attempts did
    pub fn require(&self, min_ok: u64) -> Result<(), String> {
        let total = self.ok + self.err + self.unknown;
        if self.ok >= min_ok.max(1) && self.ok * 2 >= total {
            return Ok(());
        }
        Err(format!(
            "{} of {total} commands succeeded, need at least {min_ok} and half ({self:?})",
            self.ok
        ))
    }
}

/// random writes over strings, lists, hashes, sets, sorted sets and TTLs on a small key space,
/// with an occasional MULTI/EXEC; error replies such as WRONGTYPE are expected and counted
pub async fn mixed(mut c: Client, seed: u64, until: Instant) -> MixedStats {
    let mut rng = SmallRng::seed_from_u64(seed);
    let mut stats = MixedStats::default();
    while Instant::now() < until {
        let res = if rng.random_ratio(1, 10) {
            let mut pipe = redis::pipe();
            pipe.atomic();
            for _ in 0..rng.random_range(2..4) {
                pipe.add_command(mixed_cmd(&mut rng));
            }
            c.query_pipe(&pipe).await
        } else {
            c.query(&mixed_cmd(&mut rng)).await
        };
        match res {
            Ok(_) => stats.ok += 1,
            Err(CallError::Failed(_)) => stats.err += 1,
            Err(CallError::Unknown(_)) => {
                stats.unknown += 1;
                sleep(BACKOFF).await;
            }
        }
    }
    stats
}

fn mixed_cmd(rng: &mut SmallRng) -> Cmd {
    let k = rng.random_range(0..8u32);
    let v = rng.random_range(0..1000u32);
    let any = format!(
        "{}{k}",
        ["s", "n", "l", "h", "x", "z", "t"][rng.random_range(0..7)]
    );
    let ttl_ms = rng.random_range(50..3000u32);
    let args: Vec<String> = match rng.random_range(0..24u32) {
        0 => vec!["SET".into(), format!("s{k}"), v.to_string()],
        1 => vec![
            "SET".into(),
            format!("s{k}"),
            v.to_string(),
            "PX".into(),
            ttl_ms.to_string(),
        ],
        2 => vec!["APPEND".into(), format!("s{k}"), "x".into()],
        3 => vec!["INCRBY".into(), format!("n{k}"), v.to_string()],
        4 => vec!["GETDEL".into(), format!("s{k}")],
        5 => vec!["LPUSH".into(), format!("l{k}"), v.to_string()],
        6 => vec![
            "RPUSH".into(),
            format!("l{k}"),
            v.to_string(),
            (v + 1).to_string(),
        ],
        7 => vec!["LPOP".into(), format!("l{k}")],
        8 => vec!["LTRIM".into(), format!("l{k}"), "0".into(), "15".into()],
        9 => vec![
            "HSET".into(),
            format!("h{k}"),
            format!("f{}", v % 10),
            v.to_string(),
        ],
        10 => vec!["HDEL".into(), format!("h{k}"), format!("f{}", v % 10)],
        11 => vec!["HINCRBY".into(), format!("h{k}"), "c".into(), v.to_string()],
        12 => vec!["SADD".into(), format!("x{k}"), (v % 50).to_string()],
        13 => vec!["SREM".into(), format!("x{k}"), (v % 50).to_string()],
        14 => vec!["SPOP".into(), format!("x{k}")],
        15 => vec!["SPOP".into(), format!("x{k}"), "2".into()],
        16 => vec![
            "ZADD".into(),
            format!("z{k}"),
            v.to_string(),
            format!("m{}", v % 40),
        ],
        17 => vec![
            "ZINCRBY".into(),
            format!("z{k}"),
            "1".into(),
            format!("m{}", v % 40),
        ],
        18 => vec!["ZPOPMIN".into(), format!("z{k}")],
        19 => vec!["EXPIRE".into(), any, (1 + v % 3).to_string()],
        20 => vec!["PEXPIRE".into(), any, ttl_ms.to_string()],
        21 => vec!["PERSIST".into(), any],
        22 => vec!["SETEX".into(), format!("t{k}"), "1".into(), v.to_string()],
        _ => vec!["DEL".into(), any],
    };
    let mut cmd = redis::cmd(&args[0]);
    for a in &args[1..] {
        cmd.arg(a);
    }
    cmd
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_respects_budgets() {
        let budgets = register_budgets(3);
        let mut a = register(budgets.clone(), 4, 0);
        let mut b = register(budgets.clone(), 4, 1);
        let mut calls = Vec::new();
        for n in 0.. {
            let next = if n % 2 == 0 { a(n) } else { b(n) };
            let Some(call) = next else { break };
            calls.push(call);
        }
        assert_eq!(calls.len(), 12);
        for k in 0..3 {
            let key = format!("r{k}");
            let on_key = calls
                .iter()
                .filter(
                    |c| matches!(c, Call::Set { key: x, .. } | Call::Get { key: x } if *x == key),
                )
                .count();
            assert_eq!(on_key, 4);
        }
        let mut values: Vec<&String> = calls
            .iter()
            .filter_map(|c| match c {
                Call::Set { value, .. } => Some(value),
                _ => None,
            })
            .collect();
        let n = values.len();
        values.sort();
        values.dedup();
        assert_eq!(values.len(), n, "SET values are unique");
    }

    #[test]
    fn mixed_stats_floor() {
        let stats = |ok, err, unknown| MixedStats { ok, err, unknown };
        assert!(stats(100, 10, 10).require(100).is_ok());
        assert!(stats(100, 10, 10).require(101).is_err());
        assert!(stats(0, 500, 0).require(1).is_err(), "all refused");
        assert!(stats(0, 0, 0).require(0).is_err(), "nothing attempted");
        assert!(stats(100, 101, 0).require(1).is_err(), "under half");
    }

    #[test]
    fn rpush_elements_unique() {
        let (mut a, mut b) = (rpush("l", 0), rpush("l", 1));
        assert_ne!(a(0), b(0));
        assert_ne!(a(0), a(1));
    }
}
