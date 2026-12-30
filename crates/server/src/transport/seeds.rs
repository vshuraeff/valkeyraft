use super::*;

pub(super) enum Target {
    Member(watch::Receiver<String>),
    Seed(String, watch::Receiver<bool>),
}

impl Target {
    pub(super) fn once(&self) -> bool {
        matches!(self, Self::Seed(..))
    }

    pub(super) fn address(&mut self) -> Option<String> {
        match self {
            Self::Member(rx) => rx
                .has_changed()
                .ok()
                .map(|_| rx.borrow_and_update().clone()),
            Self::Seed(addr, enabled) => (matches!(enabled.has_changed(), Ok(false))
                && *enabled.borrow())
            .then(|| addr.clone()),
        }
    }

    pub(super) async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        match self {
            Self::Member(rx) => rx.changed().await,
            Self::Seed(_, enabled) => enabled.changed().await,
        }
    }
}

pub(super) async fn discover(
    addr: &str,
    mut head: Head,
    tls: Option<&tls::PeerTls>,
    refusals: &Refusals,
) -> Result<NodeId, HandshakeError> {
    let kind = |id| refusals.kind(id);
    timed_handshake(async {
        head.to = NO_NODE;
        head.channel = hello::CHECK.into();
        head.link = None;
        let mut tcp = TcpStream::connect(addr).await?;
        if let Some(tls) = tls {
            let (mut stream, chain) = tls.open_seed(tcp).await?;
            let id = transfer::exchange(&mut stream, &head, None, kind)
                .await?
                .from;
            tls.verify(&chain, id, false)
                .map_err(|e| HandshakeError::Tls(format!("seed certificate for node-{id}: {e}")))?;
            Ok(id)
        } else {
            Ok(transfer::exchange(&mut tcp, &head, None, kind).await?.from)
        }
    })
    .await
}

// One check at a time, one extra dial per discovered id. These dials use
// the same serial and generation as the list. They never replace its address.
pub(super) async fn search(
    seeds: Vec<String>,
    mut enabled: watch::Receiver<bool>,
    routes: members::Directory,
    local: watch::Receiver<Head>,
    events: mpsc::Sender<PeerEvent>,
    refusals: Arc<Refusals>,
    settings: LinkSettings,
) {
    let mut attempts = JoinSet::new();
    let mut active = BTreeMap::<NodeId, tokio::task::AbortHandle>::new();
    for addr in seeds.iter().cycle() {
        if enabled.wait_for(|on| *on).await.is_err() {
            return;
        }
        while let Some(done) = attempts.try_join_next() {
            if let Err(error) = done {
                crate::log::limited!(warn, None, %error, "seed dial failed");
            }
        }
        active.retain(|_, task| !task.is_finished());
        let head = local.borrow().clone();
        let tls = settings.tls.as_ref().map(|rx| rx.borrow().clone());
        let result = tokio::select! {
            biased;
            _ = enabled.changed() => continue,
            result = discover(addr, head, tls.as_deref(), &refusals) => result,
        };
        match result {
            Ok(id) if active.len() < MAX_INBOUND_HANDSHAKES && !active.contains_key(&id) => {
                let route = routes.lock().seed_route(id);
                if let Some(route) = route {
                    let dial = run_peer(
                        local.clone(),
                        id,
                        Target::Seed(addr.clone(), enabled.clone()),
                        route,
                        events.clone(),
                        refusals.clone(),
                        settings.clone(),
                    );
                    active.insert(id, attempts.spawn(dial));
                }
            }
            Ok(_) => {}
            Err(error) => error.log(&refusals.failures, None, false),
        }
        sleep(RETRY_MAX).await;
    }
}
