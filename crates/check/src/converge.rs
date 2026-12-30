//! convergence check over the backends: applied marker, DEBUG DIGEST and a hashed sweep of
//! (db, key, PEXPIRETIME) over the client dbs, read on a CLIENT IMPORT-SOURCE ON connection
//! so logically expired keys are seen as they are stored

use std::{
    fmt,
    time::{Duration, Instant},
};

use anyhow::Context;
use redis::{AsyncConnectionConfig, aio::MultiplexedConnection};
use tokio::time::sleep;

pub const MARKER: &str = "__vr:applied";
const STATE_DB: u8 = 16;
const CLIENT_DBS: u8 = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Backend {
    pub addr: String,
    pub marker: Option<String>,
    pub digest: String,
    pub keys: usize,
    pub sweep: u64,
}

#[derive(Clone, Debug)]
pub struct Convergence(pub Vec<Backend>);

impl Convergence {
    pub fn equal(&self) -> bool {
        self.0.windows(2).all(|w| {
            let (a, b) = (&w[0], &w[1]);
            (&a.marker, &a.digest, a.keys, a.sweep) == (&b.marker, &b.digest, b.keys, b.sweep)
        })
    }
}

impl fmt::Display for Convergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}converged: {}",
            table(&self.0),
            if self.equal() { "equal" } else { "UNEQUAL" }
        )
    }
}

fn table(backends: &[Backend]) -> String {
    let mut text = format!(
        "{:<22} {:<28} {:<42} {:>7} {:>18}\n",
        "backend", "marker", "digest", "keys", "sweep"
    );
    for b in backends {
        text += &format!(
            "{:<22} {:<28} {:<42} {:>7} {:>18x}\n",
            b.addr,
            b.marker.as_deref().unwrap_or("-"),
            b.digest,
            b.keys,
            b.sweep
        );
    }
    text
}

/// how long `compare` waits for the backends to stand at one applied slot
const SETTLE: Duration = Duration::from_secs(10);

/// snapshots of the backends at one applied slot. the cluster can apply an entry of its own between
/// two snapshots (a background reap, decisions B8), so a set whose markers differ or moved is taken
/// again for SETTLE; `judge` says what the last one is worth
pub async fn compare(addrs: &[String]) -> anyhow::Result<Convergence> {
    let deadline = Instant::now() + SETTLE;
    loop {
        let mut out = Vec::new();
        for addr in addrs {
            out.push(snapshot(addr).await?);
        }
        let mut rereads = Vec::new();
        for addr in addrs {
            rereads.push(marker(&mut connect(addr).await?).await?);
        }
        if let Some(verdict) = judge(out, &rereads, Instant::now() >= deadline) {
            return verdict;
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// the verdict on a sample, given the marker of each backend read again after the last snapshot; none
/// is to take another sample. only snapshots whose markers all stood still are compared: backends at
/// one slot at once, backends that stand apart when the time is up. a sample that still moves then is
/// an error, because its snapshots can be of different states even when they look equal
fn judge(
    sample: Vec<Backend>,
    rereads: &[Option<String>],
    timed_out: bool,
) -> Option<anyhow::Result<Convergence>> {
    let still = sample.iter().map(|b| &b.marker).eq(rereads);
    let one_slot = sample.iter().all(|b| b.marker == sample[0].marker);
    if still && (one_slot || timed_out) {
        return Some(Ok(Convergence(sample)));
    }
    timed_out.then(|| {
        let rereads: Vec<_> = rereads.iter().map(|m| m.as_deref().unwrap_or("-")).collect();
        Err(anyhow::anyhow!(
            "no verdict: a backend applied entries during every comparison for {SETTLE:?}. the last \
             snapshots:\n{}markers read again after them: {}",
            table(&sample),
            rereads.join(", ")
        ))
    })
}

/// a connection to a backend for an inspection: a busy host delays it and fails nothing
pub async fn connect(addr: &str) -> anyhow::Result<MultiplexedConnection> {
    let client = redis::Client::open(format!("redis://{addr}/"))?;
    let patience = Some(Duration::from_secs(30));
    let cfg = AsyncConnectionConfig::new()
        .set_connection_timeout(patience)
        .set_response_timeout(patience);
    let con = client
        .get_multiplexed_async_connection_with_config(&cfg)
        .await
        .with_context(|| format!("connect to backend {addr}"))?;
    Ok(con)
}

async fn marker(con: &mut MultiplexedConnection) -> anyhow::Result<Option<String>> {
    redis::cmd("SELECT")
        .arg(STATE_DB)
        .query_async::<()>(con)
        .await?;
    Ok(redis::cmd("GET").arg(MARKER).query_async(con).await?)
}

pub async fn snapshot(addr: &str) -> anyhow::Result<Backend> {
    let mut con = connect(addr).await?;
    redis::cmd("CLIENT")
        .arg("IMPORT-SOURCE")
        .arg("ON")
        .query_async::<()>(&mut con)
        .await?;
    let marker = marker(&mut con).await?;
    let digest: String = redis::cmd("DEBUG")
        .arg("DIGEST")
        .query_async(&mut con)
        .await?;
    let mut entries = Vec::new();
    for db in 0..CLIENT_DBS {
        redis::cmd("SELECT")
            .arg(db)
            .query_async::<()>(&mut con)
            .await?;
        let mut cursor = "0".to_string();
        loop {
            let (next, keys): (String, Vec<Vec<u8>>) = redis::cmd("SCAN")
                .arg(&cursor)
                .arg("COUNT")
                .arg(1000)
                .query_async(&mut con)
                .await?;
            if !keys.is_empty() {
                let mut pipe = redis::pipe();
                for k in &keys {
                    pipe.cmd("PEXPIRETIME").arg(k);
                }
                let deadlines: Vec<i64> = pipe.query_async(&mut con).await?;
                entries.extend(keys.into_iter().zip(deadlines).map(|(k, t)| (db, k, t)));
            }
            if next == "0" {
                break;
            }
            cursor = next;
        }
    }
    // SCAN may return a key more than once
    entries.sort_unstable();
    entries.dedup();
    Ok(Backend {
        addr: addr.to_string(),
        marker,
        digest,
        keys: entries.len(),
        sweep: sweep_hash(&entries),
    })
}

/// FNV-1a over sorted (db, key, PEXPIRETIME) entries, stable across processes
pub fn sweep_hash(entries: &[(u8, Vec<u8>, i64)]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for (db, key, deadline) in entries {
        let len = (key.len() as u64).to_le_bytes();
        for part in [&[*db][..], &len, key, &deadline.to_le_bytes()] {
            for &b in part {
                h ^= u64::from(b);
                h = h.wrapping_mul(0x0100_0000_01b3);
            }
        }
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backend(marker: &str, digest: &str, sweep: u64) -> Backend {
        Backend {
            addr: "127.0.0.1:6380".into(),
            marker: Some(marker.into()),
            digest: digest.into(),
            keys: 2,
            sweep,
        }
    }

    #[test]
    fn sweep_hash_sensitivity() {
        let a = vec![(0u8, b"k".to_vec(), -1i64), (3, b"t".to_vec(), 1_000)];
        assert_eq!(sweep_hash(&a), sweep_hash(&a.clone()));
        for b in [
            vec![(0u8, b"k".to_vec(), -1i64), (3, b"t".to_vec(), 1_001)],
            vec![(0u8, b"k".to_vec(), -1i64), (4, b"t".to_vec(), 1_000)],
            vec![(0u8, b"k".to_vec(), -1i64)],
            // key boundaries are part of the hash
            vec![(0u8, b"kt".to_vec(), -1i64)],
        ] {
            assert_ne!(sweep_hash(&a), sweep_hash(&b), "{b:?}");
        }
    }

    #[test]
    fn equality() {
        let same = Convergence(vec![backend("9 100", "ab", 1); 3]);
        assert!(same.equal());
        assert!(same.to_string().ends_with("equal"));
        for odd in [
            backend("8 100", "ab", 1),
            backend("9 100", "ac", 1),
            backend("9 100", "ab", 2),
        ] {
            let c = Convergence(vec![
                backend("9 100", "ab", 1),
                backend("9 100", "ab", 1),
                odd,
            ]);
            assert!(!c.equal());
            assert!(c.to_string().ends_with("UNEQUAL"));
        }
    }

    fn rereads(markers: [&str; 2]) -> [Option<String>; 2] {
        markers.map(|marker| Some(marker.into()))
    }

    #[test]
    fn a_sample_that_stood_still_at_one_slot_is_compared_at_once() {
        let still = rereads(["9 100", "9 100"]);
        for (digest, equal) in [("ab", true), ("ac", false)] {
            for timed_out in [false, true] {
                let sample = vec![backend("9 100", "ab", 1), backend("9 100", digest, 1)];
                let verdict = judge(sample.clone(), &still, timed_out).unwrap().unwrap();
                assert_eq!(verdict.equal(), equal);
                assert_eq!(verdict.0, sample);
            }
        }
    }

    #[test]
    fn backends_that_stand_apart_are_unequal_once_the_time_is_up() {
        let sample = vec![backend("9 100", "ab", 1), backend("8 100", "ab", 1)];
        let still = rereads(["9 100", "8 100"]);
        assert!(judge(sample.clone(), &still, false).is_none());
        let verdict = judge(sample.clone(), &still, true).unwrap().unwrap();
        assert!(!verdict.equal());
        assert_eq!(verdict.0, sample);
    }

    /// an entry applied after the snapshots: they look equal, and nothing says that they are
    #[test]
    fn a_sample_that_moved_is_taken_again_and_is_never_a_verdict() {
        for other in ["9 100", "8 100"] {
            let sample = vec![backend("9 100", "ab", 1), backend(other, "ab", 1)];
            let moved = rereads(["9 100", "10 101"]);
            assert!(judge(sample.clone(), &moved, false).is_none());
            let error = judge(sample, &moved, true).unwrap().unwrap_err();
            let text = error.to_string();
            assert!(text.starts_with("no verdict"), "{text}");
            assert!(!text.contains("equal"), "{text}");
            for shown in ["9 100", other, "10 101"] {
                assert!(text.contains(shown), "{text}");
            }
        }
    }
}
