use super::*;
use crate::config::Config;
use std::sync::{Mutex, MutexGuard};
use valkeyraft_core::{Core, config::Role};
use valkeyraft_proto::Kind;

/// a snapshot of the last change of a batch, after the journal accepted it
pub(crate) struct Participants {
    revision: u64,
    next_id: NodeId,
    removed: bool,
    peers: BTreeMap<NodeId, Participant>,
    /// of those that the own table names
    kinds: BTreeMap<NodeId, Kind>,
}

struct Participant {
    uid: Option<u64>,
    addr: String,
    /// it hears the last words, and gets no base file and gives none
    parts: bool,
}

impl Participants {
    /// each peer with its address, and whether it parts
    pub(crate) fn new<'a>(
        revision: u64,
        core: &Core,
        peers: impl Iterator<Item = (NodeId, &'a String, bool)>,
    ) -> Self {
        let (current, pending) = core.table();
        let newest = pending.unwrap_or(current);
        let peers: BTreeMap<_, _> = peers
            .map(|(id, addr, parts)| {
                let peer = Participant {
                    uid: core.named_uid(id),
                    addr: addr.clone(),
                    parts,
                };
                (id, peer)
            })
            .collect();
        let kind = |id: &NodeId| Some((*id, core.kind_of(*id)?));
        Self {
            revision,
            kinds: peers.keys().filter_map(kind).collect(),
            next_id: newest.next_id,
            removed: core.role() == Role::Removed,
            peers,
        }
    }
}

pub(super) struct Worker {
    pub(super) listener: Option<TcpListener>,
    pub(super) local: watch::Receiver<Head>,
    pub(super) settings: LinkSettings,
    pub(super) send: mpsc::Sender<PeerEvent>,
    pub(super) addresses: watch::Sender<Addresses>,
}

#[derive(Clone, Default)]
pub(super) struct Directory(Arc<Mutex<Routes>>);

impl Directory {
    pub(super) fn lock(&self) -> MutexGuard<'_, Routes> {
        self.0.lock().expect("peer routes")
    }
}

#[derive(Default)]
pub(super) struct Routes {
    pub(super) peers: BTreeMap<NodeId, AcceptPeer>,
    // keep the serial across a withdrawal and a later report of the same id
    past: BTreeMap<NodeId, AcceptPeer>,
    pub(super) targets: BTreeMap<NodeId, watch::Sender<String>>,
    next_id: Option<NodeId>,
    quorum: bool,
    stopped: bool,
    search: Option<watch::Sender<bool>>,
}

impl Routes {
    #[cfg(test)]
    pub(super) fn configure_for_test(&mut self, id: NodeId) {
        self.add(id);
        self.targets.insert(id, watch::Sender::new(String::new()));
    }

    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    fn add(&mut self, id: NodeId) -> AcceptPeer {
        self.peers
            .entry(id)
            .or_insert_with(|| {
                let (generation, serial) =
                    self.past.remove(&id).map_or_else(Default::default, |old| {
                        (old.faults.borrow().generation, old.serial)
                    });
                AcceptPeer {
                    faults: watch::Sender::new(Fault {
                        generation,
                        down: Some(Instant::now()),
                        ..Fault::default()
                    }),
                    serial,
                }
            })
            .clone()
    }

    pub(super) fn answers_seed(&self, id: NodeId) -> bool {
        !self.stopped && self.targets.contains_key(&id)
    }

    pub(super) fn seed_route(&mut self, id: NodeId) -> Option<AcceptPeer> {
        if self.stopped || self.quorum {
            return None;
        }
        self.incoming(id, true).ok()
    }

    // after the cluster and the id have been checked. guests have no permanent dial task
    pub(super) fn incoming(&mut self, id: NodeId, guest: bool) -> Result<AcceptPeer, &'static str> {
        if self.targets.contains_key(&id) {
            return Ok(self.peers[&id].clone());
        }
        if !guest || self.next_id.is_none() {
            return Err("unknown_id");
        }
        if self.next_id.is_some_and(|next| id < next) {
            return Err("removed");
        }
        if self.quorum {
            return Err("unknown_id");
        }
        if !self.peers.contains_key(&id)
            && self.peers.len() - self.targets.len() >= MAX_INBOUND_HANDSHAKES
        {
            let idle = self.peers.iter().find(|(peer, route)| {
                !self.targets.contains_key(peer) && Arc::strong_count(&route.serial) == 1
            });
            let Some((&old, _)) = idle else {
                return Err("unknown_id");
            };
            self.withdraw(old);
        }
        Ok(self.add(id))
    }

    pub(super) fn allowed(&self, id: NodeId) -> bool {
        self.targets.contains_key(&id) || (!self.quorum && self.peers.contains_key(&id))
    }

    fn withdraw(&mut self, id: NodeId) {
        let old = self.peers.remove(&id).expect("active peer");
        old.faults.send_modify(|fault| {
            fault.isolated = true;
            fault.generation = fault.generation.wrapping_add(1);
        });
        self.past.insert(id, old);
        self.targets.remove(&id);
    }
}

#[derive(Default)]
pub(super) struct Membership {
    pub(super) worker: Option<Worker>,
    pub(super) routes: Directory,
    pub(super) revision: Option<u64>,
}

impl PeerTransport {
    /// A decision of the actor applies only to the link it saw in that turn.
    pub(crate) fn give_way(&self, link: &PeerLink, allow: bool) {
        if link.faults.borrow().gives_way == allow {
            return;
        }
        let routes = self.members.routes.lock();
        if let Some(route) = routes.peers.get(&link.head.from) {
            route.faults.send_if_modified(|fault| {
                if fault.invalidates(link.generation) || fault.remote != link.head.link {
                    return false;
                }
                fault.gives_way = allow;
                true
            });
        }
    }

    /// revisions count lists, not epochs. reports and the end of a retirement can change
    /// the list without a new epoch.
    pub(crate) fn set_participants(&mut self, next: Participants, config: &Config) -> Vec<NodeId> {
        if self
            .members
            .revision
            .is_some_and(|old| next.revision <= old)
        {
            return Vec::new();
        }
        self.members.revision = Some(next.revision);
        if next.removed {
            self.stop_dialing();
        }
        let mut peers = Vec::with_capacity(next.peers.len());
        let mut parts = Vec::new();
        for (id, peer) in next.peers {
            parts.push((id, peer.parts));
            if let Some(uid) = peer.uid {
                self.names(id, uid);
            }
            // even a removed voter participates until its retirement ends
            peers.push(Peer {
                id,
                addr: config.peer_address(id, &peer.addr),
            });
        }
        // before a task can dial one of them
        (self.refusals.kinds.lock().expect("kinds")).extend(next.kinds);
        let ended = self.replace_routes(&peers, Some(next.next_id));
        for (id, parts) in parts {
            if let Some(route) = self.members.routes.lock().peers.get(&id) {
                let changes =
                    |fault: &mut Fault| std::mem::replace(&mut fault.parts, parts) != parts;
                route.faults.send_if_modified(changes);
            }
        }
        self.start_seeds(&config.seeds);
        ended
    }

    /// a node that no table named has said its own role. from its addition on the table says it
    pub(crate) fn other_role(&self, link: &PeerLink) -> bool {
        let named = self.refusals.kind(link.head.from);
        named.is_some_and(|kind| (link.head.role == "arbiter") != (kind == Kind::Arbiter))
    }

    pub(super) fn start_seeds(&mut self, seeds: &[String]) {
        let Some(worker) = &self.members.worker else {
            return;
        };
        let mut routes = self.members.routes.lock();
        if seeds.is_empty() || routes.stopped || routes.search.is_some() {
            return;
        }
        let (search, enabled) = watch::channel(!routes.quorum);
        routes.search = Some(search);
        self._tasks.spawn(seeds::search(
            seeds.to_vec(),
            enabled,
            self.members.routes.clone(),
            worker.local.clone(),
            worker.send.clone(),
            self.refusals.clone(),
            worker.settings.clone(),
        ));
    }

    pub(super) fn replace_routes(
        &mut self,
        peers: &[Peer],
        next_id: Option<NodeId>,
    ) -> Vec<NodeId> {
        let Some(worker) = &mut self.members.worker else {
            return Vec::new();
        };
        let directory = &self.members.routes;
        let mut routes = directory.lock();
        routes.next_id = next_id;
        let ended: Vec<_> = routes
            .peers
            .keys()
            .copied()
            .filter(|id| {
                (routes.targets.contains_key(id) || next_id.is_some_and(|next| *id < next))
                    && !peers.iter().any(|p| p.id == *id)
            })
            .collect();
        let addresses = &worker.addresses;
        for &id in &ended {
            routes.withdraw(id);
            addresses.send_modify(|known| {
                known.remove(&id);
            });
        }

        let tasks = &mut self._tasks;
        while let Some(done) = tasks.try_join_next() {
            if let Err(error) = done {
                crate::log::limited!(warn, None, %error, "peer task failed");
            }
        }
        let failures = &self.refusals.failures;
        for Peer { id, addr } in peers {
            let id = *id;
            let addr = if routes.stopped {
                String::new()
            } else {
                addr.clone()
            };
            if let Some(current) = routes.targets.get(&id) {
                if *current.borrow() == addr {
                    continue;
                }
                current.send_replace(addr.clone());
            } else {
                let route = routes.add(id);
                failures.register(id);
                let (target, rx) = watch::channel(addr.clone());
                routes.targets.insert(id, target);
                tasks.spawn(refresh_addresses(id, rx.clone(), addresses.clone()));
                tasks.spawn(run_peer(
                    worker.local.clone(),
                    id,
                    seeds::Target::Member(rx),
                    route,
                    worker.send.clone(),
                    self.refusals.clone(),
                    worker.settings.clone(),
                ));
            }
            addresses.send_modify(|known| {
                known.remove(&id);
                if let Ok(at) = addr.parse::<SocketAddr>() {
                    known.insert(id, vec![at.ip().to_canonical()]);
                }
            });
        }
        if let Some(next) = next_id {
            // a report can name a future peer again. below next, an id without a route is gone for good
            failures
                .traffic
                .lock()
                .expect("traffic")
                .retain(|id, _| *id >= next || routes.targets.contains_key(id));
        }
        if let Some(listener) = worker.listener.take() {
            tasks.spawn(accept_links(
                listener,
                |from| from.ip(),
                worker.local.clone(),
                directory.clone(),
                worker.send.clone(),
                self.refusals.clone(),
                Admission {
                    known: addresses.subscribe(),
                    failures: failures.clone(),
                    settings: worker.settings.clone(),
                },
            ));
        }
        ended
    }

    pub(crate) fn set_quorum(&self, has_quorum: bool) {
        let mut routes = self.members.routes.lock();
        if routes.quorum != has_quorum {
            routes.quorum = has_quorum;
            if let Some(search) = &routes.search {
                search.send_replace(!has_quorum && !routes.stopped);
            }
        }
    }

    pub(crate) fn stop_dialing(&self) {
        let mut routes = self.members.routes.lock();
        routes.stopped = true;
        if let Some(search) = &routes.search {
            search.send_replace(false);
        }
        for target in routes.targets.values() {
            target.send_replace(String::new());
        }
    }

    /// the peers that refused this node as a removed one
    pub(crate) fn take_removed(&self) -> BTreeSet<NodeId> {
        std::mem::take(&mut *self.refusals.removed.lock().expect("removed"))
    }
}
