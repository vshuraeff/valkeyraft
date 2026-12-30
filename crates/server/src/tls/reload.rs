//! peer certificate rotation. a check never owns a link or a vote.
use std::collections::BTreeSet;

use super::*;
use crate::{hello::Head, status::Status, transport};
use tokio::{
    sync::{Semaphore, watch},
    task::JoinSet,
    time::MissedTickBehavior,
};
use valkeyraft_proto::Kind;

#[derive(Clone, Default)]
pub(crate) struct Report {
    pub client_ca_sha256: Option<String>,
    pub client_expiry: Option<u64>,
    pub client_pending: bool,
    pub ca_sha256: Option<String>,
    pub cert_sha256: Option<String>,
    pub ca_since_start: bool,
    pub expiry: Option<u64>,
    pub pending: bool,
    pub failures: u64,
}

impl Report {
    pub(crate) fn start(&mut self, tls: &PeerTls) {
        self.ca_since_start = true;
        self.record(tls);
    }

    pub(crate) fn client(&mut self, tls: &ClientTls) {
        self.client_ca_sha256 = tls.trust.as_ref().and_then(|ca| ca.hash.clone());
        self.client_expiry = tls.identity.expiry;
    }

    fn record(&mut self, tls: &PeerTls) {
        self.ca_sha256.clone_from(&tls.trust.hash);
        self.cert_sha256 = Some(tls.identity.hash.clone());
        self.expiry = tls.expiry();
    }
}

// additions and removals are independent. order and duplicate anchors do not change the set.
fn adds<T: Eq>(old: &[T], file: &[T]) -> bool {
    file.iter().any(|cert| !old.contains(cert))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Trust,
    Certificate,
    Complete,
}

#[derive(Default)]
struct Answers {
    welcome: BTreeSet<NodeId>,
    valid: BTreeSet<NodeId>,
}

impl Answers {
    /// `rings` are those of `rollout::Facts`
    fn step(
        &self,
        rings: &[BTreeSet<NodeId>; 2],
        me: NodeId,
        change: bool,
        expired: bool,
        remove: bool,
    ) -> Step {
        let quorum = |peers: &BTreeSet<NodeId>| {
            let votes = |id: &&NodeId| **id == me || peers.contains(id);
            let majority = |ring: &BTreeSet<_>| ring.iter().filter(votes).count() > ring.len() / 2;
            !rings[0].is_empty() && rings.iter().all(|ring| ring.is_empty() || majority(ring))
        };
        if change && !expired && !quorum(&self.welcome) {
            Step::Trust
        } else if remove && !quorum(&self.valid) {
            Step::Certificate
        } else {
            Step::Complete
        }
    }
}

struct Read {
    added: Arc<PeerTls>,
    candidate: Result<(Arc<PeerTls>, Arc<PeerTls>)>,
}

fn read(old: &Arc<PeerTls>, files: &config::PeerTls, id: NodeId) -> Result<Read> {
    let ca = Trust::read(&files.ca)?;
    let before = &old.trust.anchors;
    let add = adds(before, &ca.anchors);
    let remove = adds(&ca.anchors, before);
    let added = if ca.hash == old.trust.hash {
        old.clone()
    } else if !remove {
        PeerTls::build(&old.cluster, ca.clone(), old.identity.clone())?
    } else if add {
        let mut union = before.clone();
        union.extend(ca.anchors.iter().filter(|c| !before.contains(c)).cloned());
        PeerTls::build(&old.cluster, Trust::new(union, None)?, old.identity.clone())?
    } else {
        old.clone()
    };
    let mut warnings = Vec::new();
    let file = PeerTls::read(files, &old.cluster, id, ca, &mut warnings);
    if file
        .as_ref()
        .is_ok_and(|f| f.identity.hash != old.identity.hash)
    {
        for warning in warnings {
            tracing::warn!(event = "tls_reload", "{warning}");
        }
    }
    let candidate = file.and_then(|file| {
        let proposed = if remove {
            PeerTls::build(&old.cluster, added.trust.clone(), file.identity.clone())?
        } else {
            file.clone()
        };
        Ok((proposed, file))
    });
    Ok(Read { added, candidate })
}

// A timeout drops the result. The blocking call keeps its place until it returns.
async fn read_once<T: Send + 'static>(
    place: &Arc<Semaphore>,
    load: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let permit = place
        .clone()
        .try_acquire_owned()
        .context("the previous TLS file read is still running")?;
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        load()
    });
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .context("TLS file read exceeded five seconds")??
}

struct Worker {
    reader: Arc<Semaphore>,
    active: watch::Sender<Arc<PeerTls>>,
    heads: watch::Receiver<Head>,
    peers: watch::Receiver<Vec<config::Peer>>,
    kinds: Box<dyn Fn(NodeId) -> Option<Kind> + Send + Sync>,
    status: Arc<Status>,
}

impl Worker {
    fn publish(&self, next: Arc<PeerTls>) {
        let mut report = self.status.tls.lock().unwrap();
        let old = self.active.send_replace(next.clone());
        if adds(&old.trust.anchors, &next.trust.anchors)
            || adds(&next.trust.anchors, &old.trust.anchors)
        {
            report.ca_since_start = false;
        }
        report.record(&next);
    }

    async fn attempt(&self, config: &config::Config, first: bool) -> Result<bool> {
        let old = self.active.borrow().clone();
        let files = config.peer_tls.clone().unwrap();
        let me = config.node_id;
        let current = old.clone();
        let Read { added, candidate } =
            read_once(&self.reader, move || read(&current, &files, me)).await?;
        if !Arc::ptr_eq(&old, &added) {
            self.publish(added.clone());
        }
        let (proposed, file) = candidate?;
        let remove = adds(&file.trust.anchors, &added.trust.anchors);
        let change = file.identity.hash != old.identity.hash;
        if !first && !change && !remove && !self.status.tls.lock().unwrap().pending {
            return Ok(true);
        }
        self.status.tls.lock().unwrap().pending = true;
        let expired = old
            .expiry()
            .is_some_and(|end| end < UnixTime::now().as_secs());
        if change && expired {
            self.publish(proposed.clone());
        }
        if self.status.ended.get().is_some() {
            return Ok(false);
        }
        let mut checks = JoinSet::new();
        let head = self.heads.borrow().clone();
        let peers = self.peers.borrow().clone();
        for peer in peers {
            let (head, proposed, file) = (head.clone(), proposed.clone(), file.clone());
            let kind = (self.kinds)(peer.id);
            checks.spawn(async move {
                let id = peer.id;
                let answer = if peer.addr.is_empty() {
                    Err("no address of this peer is known".into())
                } else {
                    transport::check_certificate(peer, kind, head, proposed, file).await
                };
                (id, answer)
            });
        }
        let mut answers = Answers::default();
        let mut all = true;
        while let Some(result) = checks.join_next().await {
            let (peer, answer) = result?;
            match answer {
                Ok(valid) => {
                    answers.welcome.insert(peer);
                    if valid {
                        answers.valid.insert(peer);
                    } else {
                        tracing::warn!(
                            event = "tls_reload",
                            peer,
                            reason = "peer certificate does not pass against the CA file",
                            "trust change"
                        );
                    }
                }
                Err(reason) => {
                    all = false;
                    let reason: String = reason
                        .chars()
                        .flat_map(char::escape_default)
                        .take(200)
                        .collect();
                    tracing::warn!(
                        event = "tls_reload",
                        peer,
                        reason,
                        "certificate check failed"
                    );
                }
            }
        }
        let (look, peers) = self.status.members();
        let rings = self.status.rings(&look, &peers);
        match answers.step(&rings, me, change, expired, remove) {
            Step::Trust => Ok(false),
            Step::Certificate => {
                self.publish(proposed);
                Ok(false)
            }
            Step::Complete => {
                self.publish(file);
                Ok(all && answers.valid == answers.welcome)
            }
        }
    }
}

fn warn_daily(warned: &mut Instant, expiry: Option<u64>, setting: &str) {
    if warned.elapsed() >= Duration::from_secs(86400) {
        *warned = Instant::now();
        if let Some(end) = expiry
            && near_expiry(end)
        {
            tracing::warn!(end, "{setting}.cert expires within 14 days or has expired");
        }
    }
}

fn ticks(debug: bool) -> tokio::time::Interval {
    let period = if debug && std::env::var_os("VR_TEST_TLS_RELOAD").is_some() {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(60)
    };
    let mut ticks = tokio::time::interval(period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticks
}

impl ClientTls {
    // Each valid file can take effect even when the other change is incomplete.
    fn reread(&self, files: &config::ClientTls) -> Result<(Self, bool)> {
        let mut complete = true;
        let trust = Self::trust(files).unwrap_or_else(|error| {
            tracing::warn!(event="tls_reload", reason = %format_args!("{error:#}"), "keeping client trust");
            complete = false;
            self.trust.clone()
        });
        let mut warnings = Vec::new();
        match Self::identity(files, &mut warnings)
            .and_then(|identity| Self::build(trust.clone(), identity))
        {
            Ok(next) => {
                if next.identity.hash != self.identity.hash {
                    for warning in warnings {
                        tracing::warn!(event = "tls_reload", "{warning}");
                    }
                }
                Ok((next, complete))
            }
            Err(error) => {
                tracing::warn!(event="tls_reload", reason = %format_args!("{error:#}"), "keeping listener certificate");
                Ok((Self::build(trust, self.identity.clone())?, false))
            }
        }
    }
}

pub(crate) async fn clients(
    mut current: Arc<ClientTls>,
    active: watch::Sender<TlsAcceptor>,
    files: config::ClientTls,
    debug: bool,
    status: Arc<Status>,
) -> Result<()> {
    let reader = Arc::new(Semaphore::new(1));
    let mut ticks = ticks(debug);
    let mut warned = Instant::now();
    ticks.tick().await;
    loop {
        ticks.tick().await;
        let (old, files) = (current.clone(), files.clone());
        let result = read_once(&reader, move || old.reread(&files)).await;
        let mut report = status.tls.lock().unwrap();
        let complete = match result {
            Ok((next, complete)) => {
                if let (Some(a), Some(b)) = (&current.trust, &next.trust)
                    && (adds(&a.anchors, &b.anchors) || adds(&b.anchors, &a.anchors))
                {
                    report.ca_since_start = false;
                }
                active.send_replace(next.acceptor.clone());
                report.client(&next);
                current = Arc::new(next);
                complete
            }
            Err(error) => {
                tracing::warn!(event="tls_reload", reason = %format_args!("{error:#}"), "cannot reload client TLS");
                false
            }
        };
        report.client_pending = !complete;
        warn_daily(&mut warned, report.client_expiry, "client_tls");
        report.failures += u64::from(!complete);
    }
}

pub(crate) async fn run(
    active: watch::Sender<Arc<PeerTls>>,
    config: config::Config,
    heads: watch::Receiver<Head>,
    peers: watch::Receiver<Vec<config::Peer>>,
    kinds: impl Fn(NodeId) -> Option<Kind> + Send + Sync + 'static,
    status: Arc<Status>,
) -> Result<()> {
    let worker = Worker {
        reader: Arc::new(Semaphore::new(1)),
        active,
        heads,
        peers,
        kinds: Box::new(kinds),
        status,
    };
    let mut ticks = ticks(config.debug_faults);
    let mut first = true;
    let mut warned = Instant::now();
    ticks.tick().await;
    loop {
        ticks.tick().await;
        if worker.status.ended.get().is_some() {
            continue;
        }
        let complete = worker.attempt(&config, first).await.unwrap_or_else(|error| {
            tracing::warn!(event="tls_reload", reason = %format_args!("{error:#}"), "cannot reload peer certificates");
            false
        });
        first = false;
        let mut report = worker.status.tls.lock().unwrap();
        report.pending = !complete;
        report.failures += u64::from(!complete);
        warn_daily(&mut warned, report.expiry, "peer_tls");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Step::*;

    #[tokio::test(start_paused = true)]
    async fn a_late_read_keeps_the_only_place_until_it_ends() {
        let reader = Arc::new(Semaphore::new(1));
        let (release, wait) = tokio::sync::oneshot::channel();
        let late = read_once::<Read>(&reader, move || {
            wait.blocking_recv()?;
            Err(anyhow!("late result"))
        });
        // Blocking work suspends automatic clock advancement.
        let advance = tokio::time::advance(Duration::from_secs(6));
        let (result, ()) = tokio::join!(biased; late, advance);
        let error = result.err().unwrap();
        assert!(error.to_string().contains("five seconds"));
        let next = read_once::<Read>(&reader, || panic!("a second read started")).await;
        assert!(next.err().unwrap().to_string().contains("still running"));
        release.send(()).unwrap();
        drop(reader.acquire().await.unwrap());
    }

    /// bit n is node n
    fn set(bits: u64) -> BTreeSet<NodeId> {
        (0..64).filter(|id| bits >> id & 1 == 1).collect()
    }

    /// an id is a u16: two that are 64 apart are two nodes
    #[test]
    fn a_vote_is_one_of_an_id_and_not_of_a_bit() {
        let ring = [BTreeSet::from([1, 65, 300]), BTreeSet::new()];
        let answers = |ids: &[NodeId]| Answers {
            welcome: ids.iter().copied().collect(),
            ..Answers::default()
        };
        assert_eq!(answers(&[]).step(&ring, 1, true, false, false), Trust);
        assert_eq!(answers(&[0]).step(&ring, 1, true, false, false), Trust);
        assert_eq!(answers(&[300]).step(&ring, 1, true, false, false), Complete);
    }

    #[test]
    fn each_step_has_its_own_condition() {
        assert!(!adds(&[1, 2], &[2, 1, 1]));
        assert!(adds(&[1, 2], &[2, 1, 3]));
        let rings = &[7, 0].map(set);
        let none = Answers::default();
        let one = Answers {
            welcome: set(2),
            valid: set(0),
        };
        let both = Answers {
            welcome: set(2),
            valid: set(2),
        };
        assert_eq!(none.step(rings, 0, true, false, true), Trust);
        assert_eq!(none.step(rings, 0, true, true, true), Certificate);
        assert_eq!(none.step(rings, 0, false, false, true), Certificate);
        assert_eq!(one.step(rings, 0, true, false, true), Certificate);
        assert_eq!(one.step(rings, 0, true, false, false), Complete);
        assert_eq!(both.step(rings, 0, true, false, true), Complete);
        assert_eq!(both.step(rings, 3, true, false, true), Trust);
        assert_eq!(both.step(rings, 3, false, false, true), Certificate);
        assert_eq!(both.step(&[0, 0].map(set), 0, true, false, false), Trust);
        let joint = &[7, 13].map(set);
        assert_eq!(both.step(joint, 0, true, false, true), Trust);
        let mut more = Answers {
            welcome: set(6),
            valid: set(2),
        };
        assert_eq!(more.step(joint, 0, true, false, true), Certificate);
        more.valid = set(6);
        assert_eq!(more.step(joint, 0, true, false, true), Complete);
        assert_eq!(more.step(rings, 3, true, false, true), Complete);
    }

    // a round visits each honest node once. a learner at n must also finish.
    fn schedule(
        mut seed: u64,
        n: usize,
        refuse: usize,
        stagger: bool,
        keep: bool,
        unanimous: bool,
    ) -> bool {
        let live = n - refuse;
        let mut order: Vec<_> = (0..live).chain([n]).collect();
        let mut trust = vec![vec![0]; n + 1];
        let mut cert = vec![0; n + 1];
        let file = if keep { vec![0, 1] } else { vec![1] };
        let rings = &[(1 << n) - 1, 0].map(set);
        for round in 0..n + 5 {
            for i in 1..order.len() {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                order.swap(i, seed as usize % (i + 1));
            }
            for &i in &order {
                if stagger && round < i {
                    continue;
                }
                if adds(&trust[i], &file) {
                    trust[i].push(1);
                }
                let mut answers = Answers::default();
                for &peer in &order {
                    if i != peer && trust[peer].contains(&1) && trust[i].contains(&cert[peer]) {
                        answers.welcome.insert(peer as NodeId);
                        if file.contains(&cert[peer]) {
                            answers.valid.insert(peer as NodeId);
                        }
                    }
                }
                // progress control: require every other node to answer.
                if unanimous && answers.welcome.len() != n {
                    continue;
                }
                let remove = adds(&file, &trust[i]);
                let step = answers.step(rings, i as NodeId, cert[i] != 1, false, remove);
                if step != Trust {
                    cert[i] = 1;
                }
                if step == Complete {
                    trust[i].clone_from(&file);
                }
            }
        }
        order.iter().all(|&i| cert[i] == 1 && trust[i] == file)
    }

    #[test]
    fn rotation_ends_even_if_a_minority_never_answers() {
        for n in 3..=5 {
            for refuse in 0..=(n - 1) / 2 {
                for stagger in [false, true] {
                    for keep in [false, true] {
                        for seed in 1..=200 {
                            assert!(schedule(seed, n, refuse, stagger, keep, false));
                        }
                        assert_eq!(schedule(1, n, refuse, stagger, keep, true), refuse == 0);
                    }
                }
            }
        }
    }
}
