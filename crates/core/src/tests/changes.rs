//! changes of the configuration, and that a ring without one works as it did before them

use super::*;

mod arbiter;
mod arbiter_log;
mod base;
mod learner;
mod links;
mod promote;

/// a run of three nodes. for each part of it, how many messages, records and deliveries there were until
/// its end, and a hash of all their bytes
struct Run {
    now: u64,
    change: fn(&mut CoreConfig),
    cores: BTreeMap<NodeId, Core>,
    wals: BTreeMap<NodeId, Vec<WalRecord>>,
    /// what each node remembers of the birth and of its peers
    notes: BTreeMap<NodeId, Vec<PeerRecord>>,
    lineages: BTreeMap<NodeId, Lineage>,
    seq: u64,
    count: usize,
    hash: u64,
    parts: Vec<(&'static str, usize, u64)>,
}
impl Run {
    fn note(&mut self, node: NodeId, what: u8, bytes: &[u8]) {
        self.count += 1;
        let all = node.to_le_bytes().into_iter().chain([what]);
        self.hash = all.chain(bytes.iter().copied()).fold(self.hash, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
        });
    }

    fn part(&mut self, name: &'static str) {
        self.parts.push((name, self.count, self.hash));
    }

    fn start(&mut self, id: NodeId) {
        let mut cfg = CoreConfig::new(id, 3);
        (self.change)(&mut cfg);
        let wal = self.wals.entry(id).or_default().clone();
        let notes = self.notes.entry(id).or_default();
        cfg.uid = u64::from(id) + 1;
        cfg.lineage = self.lineages.get(&id).copied();
        let mut core = Core::recover(cfg, None, wal);
        core.restore_birth(notes.iter().cloned());
        self.cores.insert(id, core);
        self.link(id);
    }

    fn link(&mut self, id: NodeId) {
        for peer in self.cores.keys().copied().collect::<Vec<_>>() {
            for (at, other) in [(id, peer), (peer, id)] {
                let life = self.cores[&other].life();
                let core = self.cores.get_mut(&at).expect("started");
                core.on_hello(self.now, other, life).expect("one life");
            }
        }
    }

    fn propose(&mut self, id: NodeId, count: usize) {
        for _ in 0..count {
            self.seq += 1;
            let core = self.cores.get_mut(&id).expect("started");
            core.propose(self.now, numbered(id, self.seq));
        }
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms / 10 {
            self.now += 10;
            for core in self.cores.values_mut() {
                core.tick(self.now);
            }
            self.exchange();
        }
    }

    fn exchange(&mut self) {
        loop {
            let mut sent = Vec::new();
            // a new history opens each link again, and what is under way is lost
            let mut opens = BTreeSet::new();
            for id in self.cores.keys().copied().collect::<Vec<_>>() {
                let core = self.cores.get_mut(&id).expect("started");
                let outs = core.drain();
                core.synced();
                for out in outs {
                    let bytes = |v: &dyn Fn() -> postcard::Result<Vec<u8>>| v().expect("encode");
                    match out {
                        Output::Persist(rec) => {
                            let bytes = bytes(&|| postcard::to_allocvec(&rec));
                            self.note(id, 0, &bytes);
                            self.wals.entry(id).or_default().push(rec);
                        }
                        Output::Remember(rec) => {
                            self.note(id, 3, format!("{rec:?}").as_bytes());
                            self.notes.entry(id).or_default().push(rec);
                        }
                        Output::Send { to, msg, early } => {
                            let said = without_the_table(&msg);
                            let bytes = bytes(&|| postcard::to_allocvec(&(to, early, &said)));
                            self.note(id, 1, &bytes);
                            sent.push((id, to, msg));
                        }
                        Output::Deliver { slot, value, early } => {
                            let bytes = bytes(&|| postcard::to_allocvec(&(slot, early, &value)));
                            self.note(id, 2, &bytes);
                        }
                        Output::Lineage(lineage) => {
                            self.lineages.insert(id, lineage);
                            opens.insert(id);
                        }
                        _ => {}
                    }
                }
            }
            if sent.is_empty() && opens.is_empty() {
                return;
            }
            for &id in &opens {
                self.link(id);
            }
            for (from, to, msg) in sent {
                if opens.contains(&from) || opens.contains(&to) {
                    continue;
                }
                if let Some(core) = self.cores.get_mut(&to) {
                    core.on_message(self.now, from, msg);
                }
            }
        }
    }
}

/// a message without what its sender says about its own table and wal, which the recorded numbers do not have
/// the epoch, the digest, the last change and the uid
fn without_the_table(msg: &Msg) -> Msg {
    match msg {
        Msg::Heartbeat(beat) => Msg::Heartbeat(Heartbeat {
            epoch: 0,
            digest: 0,
            config_seen: None,
            uid: 0,
            ..beat.clone()
        }),
        _ => msg.clone(),
    }
}

fn recorded(change: fn(&mut CoreConfig), script: fn(&mut Run)) -> Vec<(&'static str, usize, u64)> {
    let mut run = Run {
        now: 0,
        change,
        cores: BTreeMap::new(),
        wals: BTreeMap::new(),
        notes: BTreeMap::new(),
        lineages: BTreeMap::new(),
        seq: 0,
        count: 0,
        hash: 0xcbf2_9ce4_8422_2325,
        parts: Vec::new(),
    };
    for id in 0..3 {
        run.start(id);
    }
    run.run(300);
    run.part("join");
    script(&mut run);
    run.parts
}

/// everything that a static ring does
fn static_ring(run: &mut Run) {
    for id in [2, 0, 1, 0] {
        run.propose(id, 5);
        run.run(20);
    }
    let core = run.cores.get_mut(&1).expect("started");
    core.propose_control(run.now, 7, bytes::Bytes::from_static(b"control"));
    run.run(200);
    run.part("entries");
    run.propose(2, 3);
    run.cores.remove(&2);
    run.run(700);
    run.propose(0, 4);
    run.run(700);
    run.part("a silent owner");
    run.start(2);
    run.run(1_000);
    run.propose(2, 2);
    run.run(200);
    run.part("a restart");
    assert!(
        run.cores.values().all(|c| c.cursor() >= 40),
        "the run is one"
    );
}

/// two voters leave, one after the other, with entries and a restart between
fn shrinking_ring(run: &mut Run) {
    for (gone, by) in [(2, 0), (1, 1)] {
        for id in 0..=gone {
            run.propose(id, 3);
        }
        run.run(100);
        run.seq += 1;
        let id = ChangeId {
            origin: by,
            incarnation: 1,
            seq: run.seq,
        };
        let core = run.cores.get_mut(&by).expect("started");
        let expects = core.table.newest().config.epoch;
        let op = Op::Remove { id: gone };
        let ordered = core.propose_config(run.now, ConfigChange { id, expects, op });
        ordered.expect("a lease");
        run.run(1_000);
        run.part("a voter leaves");
        run.cores.remove(&0);
        run.run(700);
        run.start(0);
        run.run(1_000);
        run.propose(0, 3);
        run.run(500);
        run.part("a restart");
    }
    assert_eq!(run.cores[&0].table.newest().voters, [0]);
    assert!(run.cores[&0].cursor() > 40, "the run is one");
}

/// recording the birth adds 21 messages and records to the join. after the join the counts match those
/// of the single-ring core except for the heartbeats on a change of view (r15). four go out when an owner
/// falls silent and four when it comes back. the bytes changed when noops became runs and when a claim lost
/// a number that no rule needs. when one call asks for several ranges (r6), the same outputs at the same
/// times stand in another order
#[test]
fn a_static_ring_sends_the_same_bytes() {
    let default = [
        ("join", 90, 14310427964855622655),
        ("entries", 703, 9650669521992969676),
        ("a silent owner", 903, 17977744985047800563),
        ("a restart", 4242, 984732612701754424),
    ];
    assert_eq!(recorded(|_| {}, static_ring), default);
    let small = |cfg: &mut CoreConfig| {
        cfg.lead_override = Some(8);
        cfg.revoke_window = None;
    };
    let small_window = [
        ("join", 90, 4059321317147167377),
        ("entries", 721, 6494303261480190020),
        ("a silent owner", 1048, 18012440387177105584),
        ("a restart", 1339, 12072104894114238625),
    ];
    assert_eq!(recorded(small, static_ring), small_window);
}

/// after the join the counts match those from before the core could add a node, plus eight
/// heartbeats for each restart (r15)
#[test]
fn a_ring_that_shrinks_sends_the_same_bytes() {
    let small = |cfg: &mut CoreConfig| {
        cfg.lead_override = Some(8);
        cfg.revoke_window = None;
    };
    let shrinking = [
        ("join", 90, 4059321317147167377),
        ("a voter leaves", 453, 7395271069824497446),
        ("a restart", 761, 10384071354710524725),
        ("a voter leaves", 994, 11564542125544712841),
        ("a restart", 1294, 5127391474361935020),
    ];
    assert_eq!(recorded(small, shrinking_ring), shrinking);
}

/// a cluster whose nodes crash and forget what no sync covered, and whose links lose what is under way
/// when they break. it holds what every node says about a slot against what the others say
struct World {
    now: u64,
    nodes: BTreeMap<NodeId, Node>,
    links: BTreeMap<(NodeId, NodeId), VecDeque<Msg>>,
    /// pairs without a link, the lower id first
    cut: BTreeSet<(NodeId, NodeId)>,
    seq: u64,
    values: BTreeMap<Slot, Value>,
    verdicts: BTreeMap<Slot, Result<ConfigState, Void>>,
    /// every state that any node made, by its epoch
    states: BTreeMap<u32, ConfigState>,
    /// the number of the ring that a message gave a slot
    rings: BTreeMap<Slot, u32>,
    /// ranges of records and messages, each of one ring (r9)
    ranges: BTreeSet<(Slot, Slot)>,
    chosen: BTreeMap<EntryId, Slot>,
    rejected: Vec<EntryId>,
    /// slots of changes that their node saw decided as noops
    revoked: Vec<Slot>,
    /// the nodes that need a base file
    wants: BTreeSet<NodeId>,
    installs: usize,
}

struct Node {
    cfg: CoreConfig,
    /// the birth list, once this node has it
    notes: Vec<PeerRecord>,
    /// none: it is down
    core: Option<Core>,
    wal: Vec<WalRecord>,
    synced: usize,
    /// all outputs since the start, but for the records and the messages
    said: Vec<Output>,
    /// a crash comes after so many further records, and before what rests on them
    crash_after: Option<usize>,
}

impl World {
    fn new(ids: &[NodeId], lead: u64) -> World {
        let node = |&id: &NodeId| {
            let mut cfg = config(id, state(ids, &[]));
            cfg.lead_override = Some(lead);
            cfg.revoke_window = None;
            let birth = birth(&cfg.first_state());
            (cfg.uid, cfg.lineage) = (id.into(), Some(birth.lineage("")));
            let node = Node {
                core: None,
                notes: vec![PeerRecord::Birth(birth)],
                cfg,
                wal: vec![WalRecord::joined(0, 0), WalRecord::Born],
                synced: 2,
                said: Vec::new(),
                crash_after: None,
            };
            (id, node)
        };
        let mut world = World {
            now: 0,
            nodes: ids.iter().map(node).collect(),
            links: BTreeMap::new(),
            cut: BTreeSet::new(),
            seq: 0,
            values: BTreeMap::new(),
            verdicts: BTreeMap::new(),
            states: BTreeMap::new(),
            rings: BTreeMap::new(),
            ranges: BTreeSet::new(),
            chosen: BTreeMap::new(),
            rejected: Vec::new(),
            revoked: Vec::new(),
            wants: BTreeSet::new(),
            installs: 0,
        };
        let first = world.nodes[&ids[0]].cfg.first_state();
        world.states.insert(0, first);
        for &id in ids {
            world.start(id);
        }
        world
    }

    /// starts a process with a new id, which can be before anybody orders its addition
    fn add(&mut self, id: NodeId) {
        let mut cfg = CoreConfig::candidate(id, id.into());
        cfg.revoke_window = None;
        let node = Node {
            core: None,
            notes: Vec::new(),
            cfg,
            wal: Vec::new(),
            synced: 0,
            said: Vec::new(),
            crash_after: None,
        };
        self.nodes.insert(id, node);
        self.start(id);
    }

    /// whether the id came with `add`
    fn is_new(&self, id: NodeId) -> bool {
        self.nodes[&id].cfg.first_state().members.is_empty()
    }

    fn core(&mut self, id: NodeId) -> &mut Core {
        let node = self.nodes.get_mut(&id).expect("a node");
        node.core.as_mut().expect("it runs")
    }

    fn up(&self) -> Vec<NodeId> {
        let up = self.nodes.iter().filter(|(_, node)| node.core.is_some());
        up.map(|(id, _)| *id).collect()
    }

    fn start(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).expect("a node");
        let core =
            |from, wal: &[WalRecord]| Core::rebuild(node.cfg.clone(), from, wal.iter().cloned());
        let mut full = core(None, &node.wal);
        // C5 and LL3: a group stands for the part of the log whose decisions and values all lie below the base
        let above = |rec: &WalRecord| match rec {
            WalRecord::Decided { values } => values.iter().any(|(s, _)| *s >= full.base()),
            WalRecord::Noops { to, .. } | WalRecord::Accept { to, .. } => *to > full.base(),
            _ => false,
        };
        let part = node.wal.iter().position(above).unwrap_or(node.wal.len());
        let mut before = core(None, &node.wal[..part]);
        before.drain();
        let (head, states, open) = group(&node.cfg, before.checkpoint()).expect("a group");
        let tail = [open, node.wal[part..].to_vec()].concat();
        assert!(
            core(Some((head, states)), &tail) == full,
            "ll3 on node {id}"
        );
        // a rotation in the middle: the group names what is open there, and the segment before it stays
        let half = node.wal.len() / 2;
        let mut middle = core(None, &node.wal[..half]);
        middle.drain();
        let (_, _, open) = group(&node.cfg, middle.checkpoint()).expect("a group");
        let whole = [&node.wal[..half], &names(&open), &node.wal[half..]].concat();
        assert!(core(None, &whole) == full, "the names on node {id}");
        full.restore_birth(node.notes.iter().cloned());
        node.core = Some(full);
        for peer in self.nodes.keys().copied().collect::<Vec<_>>() {
            self.relink(id, peer);
        }
    }

    /// what is under way is lost, and both ends have a new link
    fn relink(&mut self, a: NodeId, b: NodeId) {
        let running = |id: NodeId| self.nodes[&id].core.is_some();
        if a == b || self.cut.contains(&(a.min(b), a.max(b))) || !running(a) || !running(b) {
            return;
        }
        for (at, other) in [(a, b), (b, a)] {
            self.links.insert((at, other), VecDeque::new());
            let now = self.now;
            self.core(at).on_link_up(now, other);
        }
    }

    fn cut(&mut self, a: NodeId, b: NodeId) {
        self.cut.insert((a.min(b), a.max(b)));
        self.links.remove(&(a, b));
        self.links.remove(&(b, a));
    }

    fn heal(&mut self) {
        for (a, b) in std::mem::take(&mut self.cut) {
            self.relink(a, b);
        }
    }

    /// the log ends after the record `keep`, which no sync can be above
    fn crash(&mut self, id: NodeId, keep: usize) {
        let node = self.nodes.get_mut(&id).expect("a node");
        node.core = None;
        node.wal.truncate(keep.max(node.synced));
        node.synced = node.wal.len();
        node.crash_after = None;
        self.links.retain(|(a, b), _| *a != id && *b != id);
    }

    fn propose(&mut self, id: NodeId) -> EntryId {
        self.seq += 1;
        let (now, entry) = (self.now, numbered(id, self.seq));
        let name = entry.id;
        self.core(id).propose(now, entry);
        self.flush(id);
        name
    }

    fn change(&mut self, op: Op, by: NodeId) -> ConfigChange {
        self.seq += 1;
        let id = ChangeId {
            origin: by,
            incarnation: 1,
            seq: self.seq,
        };
        let expects = self.core(by).table.newest().config.epoch;
        ConfigChange { id, expects, op }
    }

    fn order(&mut self, by: NodeId, op: Op) -> Result<(), ConfigRefusal> {
        let (now, change) = (self.now, self.change(op, by));
        let result = self.core(by).propose_config(now, change);
        self.flush(by);
        result
    }

    /// as a value of the log, without the way through `propose_config`
    fn inject(&mut self, by: NodeId, change: ConfigChange) {
        let core = self.core(by);
        core.wait_for_slot(Value::Config(change));
        core.finish();
        self.flush(by);
    }

    fn flush(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).expect("a node");
        let Some(core) = &mut node.core else { return };
        let outs = core.drain();
        let records: Vec<WalRecord> = written(&outs);
        let vote = records.iter().any(|rec| !rec.learned());
        for rec in &records {
            match rec {
                WalRecord::Accept { from, to, .. }
                | WalRecord::Promise { from, to, .. }
                | WalRecord::Noops { from, to, .. } => {
                    self.ranges.insert((*from, *to));
                }
                WalRecord::Epoch(state) => {
                    let known = self.states.entry(state.epoch).or_insert(state.clone());
                    assert_eq!(known, state);
                }
                _ => {}
            }
        }
        for out in &outs {
            match out {
                Output::Lineage(lineage) => node.cfg.lineage = Some(*lineage),
                Output::Remember(record) => node.notes.push(record.clone()),
                _ => {}
            }
        }
        node.wal.extend(records.iter().cloned());
        let crash = node.crash_after.filter(|left| *left < records.len());
        node.crash_after = node.crash_after.map(|left| left - records.len().min(left));
        if crash.is_none() && (vote || self.now.is_multiple_of(1_000)) {
            node.synced = node.wal.len();
            core.synced();
            core.wal_durable();
        }
        if core.end < Slot::MAX {
            // c7
            let held = core.highest_held_slot();
            assert!(
                held.is_none_or(|s| s < core.end),
                "node {id} holds {held:?}"
            );
        }
        for out in outs {
            let early = matches!(&out, Output::Send { early: true, .. });
            if crash.is_some() && !early {
                continue;
            }
            self.output(id, out);
        }
        if let Some(left) = crash {
            let keep = self.nodes[&id].wal.len() - records.len() + left;
            self.crash(id, keep);
        }
    }

    fn output(&mut self, id: NodeId, out: Output) {
        if self.is_new(id) {
            assert!(!votes_or_claims(&out), "node {id}: {out:?}");
        }
        match &out {
            Output::OtherTable { .. } => panic!("node {id}: {out:?}"),
            Output::Send { to, msg, .. } => {
                if let Msg::Propose { slot, ring, .. } = msg {
                    self.of_ring(*slot, slot + 1, *ring);
                }
                if let Msg::Prepare { from, to, ring, .. } | Msg::Accept { from, to, ring, .. } =
                    msg
                {
                    self.of_ring(*from, *to, *ring);
                }
                if let Some(link) = self.links.get_mut(&(id, *to)) {
                    link.push_back(msg.clone());
                }
                return;
            }
            Output::Persist(_) => return,
            Output::Deliver { slot, value, .. } => {
                let known = self.values.entry(*slot).or_insert(value.clone());
                assert_eq!(known, value, "slot {slot} on node {id}");
            }
            Output::Chosen { id, slot, .. } => {
                self.chosen.insert(*id, *slot);
            }
            Output::ProposeRejected { id, .. } => self.rejected.push(*id),
            Output::ConfigDecided {
                slot,
                verdict: Err(Void::Revoked),
                ..
            } => self.revoked.push(*slot),
            Output::NeedBase { .. } => {
                self.wants.insert(id);
            }
            Output::ConfigDecided {
                verdict: Err(Void::Removed),
                ..
            } => {}
            Output::ConfigDecided { slot, verdict, .. } => {
                let known = self.verdicts.entry(*slot).or_insert(verdict.clone());
                assert_eq!(known, verdict, "slot {slot} on node {id}");
            }
            _ => {}
        }
        self.nodes.get_mut(&id).expect("a node").said.push(out);
    }

    fn of_ring(&mut self, from: Slot, to: Slot, ring: u32) {
        self.ranges.insert((from, to));
        for slot in from..to {
            assert_eq!(*self.rings.entry(slot).or_insert(ring), ring, "slot {slot}");
        }
    }

    /// the ring of a slot by all that any node knows
    fn ring(&self, slot: Slot) -> u32 {
        let mut states = self.states.values().rev();
        states
            .find(|state| state.start <= slot)
            .expect("a state")
            .ring
    }

    /// no node counts a vote, or keeps one, under another ring than the one that the slot has
    fn check(&self) {
        for (id, node) in &self.nodes {
            let Some(core) = &node.core else { continue };
            for (slot, _) in core.slots.iter().filter(|(_, st)| st.votes != 0) {
                let ring = core.table.at(*slot).config.ring;
                assert_eq!(ring, self.ring(*slot), "slot {slot} on node {id}");
            }
        }
        for (slot, ring) in &self.rings {
            assert_eq!(*ring, self.ring(*slot), "slot {slot}");
        }
    }

    /// hands over the next message of a link
    fn hand(&mut self, link: (NodeId, NodeId)) {
        let (from, to) = link;
        let msg = self.links.get_mut(&link).and_then(VecDeque::pop_front);
        if let Some(msg) = msg {
            let now = self.now;
            self.core(to).on_message(now, from, msg);
            self.flush(to);
        }
    }

    fn busy(&self) -> Vec<(NodeId, NodeId)> {
        let busy = self.links.iter().filter(|(_, link)| !link.is_empty());
        busy.map(|(link, _)| *link).collect()
    }

    /// the file of the node that is furthest ahead, after all have shown what they delivered
    fn install(&mut self, id: NodeId) {
        for id in self.up() {
            self.flush(id);
        }
        if self.nodes[&id].core.is_none() {
            return;
        }
        let running = self.nodes.values().filter_map(|node| node.core.as_ref());
        let donor = running.max_by_key(|core| core.cursor()).expect("a node");
        let (at, t_eff) = (donor.cursor(), donor.t_eff_at(donor.cursor().max(1) - 1));
        let states: Vec<ConfigState> = self.states.values().cloned().collect();
        let (now, file) = (self.now, table_at(&states, at));
        let table = donor.config_at(at);
        if at > self.core(id).cursor() {
            assert_eq!(table, file);
            self.core(id).install(now, file, t_eff.or(Some(0)));
            self.installs += 1;
            self.flush(id);
        }
    }

    fn tick(&mut self) {
        self.now += 10;
        for id in std::mem::take(&mut self.wants) {
            self.install(id);
        }
        for id in self.up() {
            let now = self.now;
            self.core(id).tick(now);
            self.flush(id);
        }
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms / 10 {
            self.tick();
            loop {
                let busy = self.busy();
                if busy.is_empty() {
                    break;
                }
                for link in busy {
                    self.hand(link);
                }
            }
        }
        self.check();
    }

    /// all nodes run and hear each other for as long as it takes. then every node knows the same, and each
    /// value has the end that its node was told
    fn settle(&mut self) {
        for node in self.nodes.values_mut() {
            node.crash_after = None;
        }
        self.heal();
        for id in self.nodes.keys().copied().collect::<Vec<_>>() {
            if self.nodes[&id].core.is_none() {
                self.start(id);
            }
        }
        self.run(6_000);
        let newest = self.states.values().next_back().expect("a state").clone();
        let voter = |id: &NodeId| newest.role(*id) == Role::Member && !self.is_new(*id);
        let voters: Vec<NodeId> = self.nodes.keys().copied().filter(voter).collect();
        for id in self.nodes.keys().copied().collect::<Vec<_>>() {
            let now = self.now;
            if newest.role(id) == Role::Removed && !self.core(voters[0]).peers.contains_key(&id) {
                self.core(id).on_removed(now);
                self.flush(id);
            }
        }
        // one entry of each voter goes through
        for &id in &voters {
            assert!(self.core(id).leaving.is_none(), "node {id} still leaves");
            self.propose(id);
        }
        self.run(2_000);
        let top = self.core(voters[0]).cursor();
        for id in self.nodes.keys().copied().collect::<Vec<_>>() {
            let states: Vec<ConfigState> = self.states.values().cloned().collect();
            let core = self.core(id);
            assert!(core.waiting.is_empty(), "node {id} holds an entry");
            if voters.contains(&id) {
                assert_eq!((core.cursor(), core.pending.len()), (top, 0), "node {id}");
                assert_eq!(core.table(), (&newest, None));
                let all = newest.voters().count() == voters.len();
                assert!(!all || core.retiring().iter().all(|(_, closed)| *closed));
            } else if newest.role(id) == Role::Learner {
                assert_eq!((core.cursor(), core.table()), (top, (&newest, None)));
            } else if core.end < Slot::MAX {
                let gone = |s: &&ConfigState| s.role(id) == Role::Removed;
                let end = states.iter().find(gone).expect("a removal").start;
                // an install can pass the removal
                assert!(core.end == end || (end..=core.base()).contains(&core.end));
                assert_eq!(core.role(), Role::Removed);
            }
        }
        for (id, slot) in &self.chosen {
            assert!(
                matches!(&self.values[slot], Value::Entry(e) if e.id == *id),
                "{id:?} at {slot}"
            );
        }
        for value in self.values.values() {
            if let Value::Entry(e) = value {
                assert!(!self.rejected.contains(&e.id), "{:?} is in the log", e.id);
            }
        }
        for slot in &self.revoked {
            assert_eq!(self.values[slot], Value::Noop);
        }
        for state in self.states.values() {
            let start = state.ring_start;
            let over = self.ranges.iter().find(|(a, b)| *a < start && start < *b);
            assert_eq!(over, None, "r9");
        }
        self.check();
    }
}

/// the configuration at a base, from all states of a history
fn table_at(states: &[ConfigState], at: Slot) -> ConfigBase {
    let below = |s: &&ConfigState| s.decided_at().is_some_and(|c| c < at);
    let last = states[1..].iter().take_while(below).count();
    let now = last - usize::from(states[last].start > at);
    ConfigBase {
        at,
        current: states[now].clone(),
        pending: (now < last).then(|| states[last].clone()),
    }
}

/// the history of a cluster that began with IDS
fn history() -> Lineage {
    birth(&state(&IDS, &[])).lineage("")
}

/// what a learner must not say or write, and a node that was not added even less
fn votes_or_claims(out: &Output) -> bool {
    match out {
        Output::Send { msg, .. } => match msg {
            Msg::Heartbeat(beat) => beat.joined || beat.skip != Skip::default(),
            Msg::Propose { .. }
            | Msg::Accepted { .. }
            | Msg::Nack { .. }
            | Msg::Prepare { .. }
            | Msg::Promise { .. }
            | Msg::Accept { .. }
            | Msg::AcceptedRange { .. }
            | Msg::Join { .. } => true,
            _ => false,
        },
        Output::Persist(rec) => matches!(
            rec,
            WalRecord::Accept { .. }
                | WalRecord::Promise { .. }
                | WalRecord::Joined { .. }
                | WalRecord::NextOwnSlot(_)
                | WalRecord::Reserved(_)
        ),
        _ => false,
    }
}

const FIVE: [NodeId; 5] = [3, 70, 71, 200, 900];

fn remove(id: NodeId) -> Op {
    Op::Remove { id }
}

fn change(seq: u64, expects: u32, op: Op) -> ConfigChange {
    let id = ChangeId {
        origin: 900,
        incarnation: 1,
        seq,
    };
    ConfigChange { id, expects, op }
}

fn decided(slot: Slot, op: Op) -> Msg {
    explicit(vec![(slot, Value::Config(change(slot, 0, op)))])
}

/// a node of IDS with windows of 10 slots
fn small(me: NodeId, wal: &[WalRecord]) -> Core {
    member(me, 0, wal, |cfg| {
        cfg.lead_override = Some(10);
        cfg.revoke_window = None;
    })
}

/// it knows that node 70 leaves the ring at slot 10, by the change at slot 0
fn sealing(me: NodeId) -> Core {
    let mut core = small(me, &[]);
    let other = if me == 200 { 900 } else { 200 };
    core.on_message(0, other, decided(0, remove(70)));
    core.drain();
    core
}

fn answers(out: &[Output], to: NodeId) -> Vec<Msg> {
    let sent = out.iter().filter_map(|out| match out {
        Output::Send { to: peer, msg, .. } if *peer == to => Some(msg.clone()),
        _ => None,
    });
    sent.filter(|msg| !matches!(msg, Msg::Heartbeat(_)))
        .collect()
}

fn propose(slot: Slot, ring: u32) -> Msg {
    Msg::Propose {
        slot,
        value: Value::Entry(entry(900).into()),
        skip_from: slot,
        ring,
    }
}

fn prepare(owner: NodeId, from: Slot, to: Slot, ring: u32) -> Msg {
    let ballot = Ballot {
        round: 9,
        node: 900,
    };
    Msg::Prepare {
        ballot,
        owner,
        from,
        to,
        ring,
    }
}

#[test]
fn a_voter_leaves_and_every_node_changes_the_ring_at_one_slot() {
    // the lowest and the highest id, the node that orders it, and one that is down
    for (gone, by, down) in [
        (3, 70, false),
        (900, 3, false),
        (71, 71, false),
        (200, 3, true),
    ] {
        let mut world = World::new(&FIVE, 40);
        world.run(500);
        for id in FIVE {
            world.propose(id);
        }
        if down {
            world.crash(gone, 0);
            world.run(1_000);
        }
        world.order(by, remove(gone)).expect("ordered");
        for id in world.up() {
            world.propose(id);
        }
        world.settle();
        let state = &world.states[&1];
        assert_eq!((world.states.len(), state.role(gone)), (2, Role::Removed));
        // only the node that leaves itself had closed its admission already
        assert_eq!(world.rejected.len(), usize::from(gone == by));
        let left = world.nodes[&gone].said.iter();
        let left = left.filter(|out| matches!(out, Output::Leaving)).count();
        assert_eq!(left, usize::from(!down));
    }
}

/// r10, r12, r14: below slot 10 all of them vote and own, from there on 200 and 900
#[test]
fn the_ring_of_a_slot_decides_who_owns_it_and_who_votes() {
    let core = sealing(200);
    let owners = |from: Slot| (from..from + 4).map(|s| core.owner(s)).collect::<Vec<_>>();
    assert_eq!(
        (owners(6), owners(10)),
        (vec![70, 200, 900, 70], vec![200, 900, 200, 900])
    );
    let bits = |s| IDS.map(|id| core.table.at(s).bit(id));
    assert_eq!((bits(9), bits(10)), ([1, 2, 4], [0, 1, 2]));
    assert_eq!(
        core.owner_slots(200, 3, 15).collect::<Vec<_>>(),
        [4, 7, 10, 12, 14]
    );
    assert_eq!(core.own_at_or_after(200, 8), 10);
    assert_eq!(core.own_at_or_after(70, 7), 9);
    assert_eq!(core.own_at_or_after(70, 10), Slot::MAX);
    let ranges: Vec<_> = core.ranges(5, 15).collect();
    assert_eq!(ranges, [(5, 8), (8, 10), (10, 12), (12, 14), (14, 15)]);
    assert_eq!(
        (core.window_end(), core.pending_start()),
        (core.cursor() + 10, Some(10))
    );

    // the number has to be that of the slot, and a range has one ring. the window is no limit
    let answered = |core: &mut Core, from, msg| {
        core.on_message(0, from, msg);
        !answers(&core.drain(), from).is_empty()
    };
    for (from, msg, known) in [
        (70, propose(9, 0), true),
        (70, propose(9, 1), false),
        (200 + 700, propose(11, 1), true),
        (900, propose(11, 0), false),
        (900, propose(15, 1), true),
        (900, prepare(70, 6, 10, 0), true),
        (900, prepare(70, 6, 11, 0), false),
        (900, prepare(900, 10, 12, 1), true),
        (900, prepare(900, 10, 12, 0), false),
        (900, prepare(900, 9, 12, 1), false),
    ] {
        assert_eq!(
            answered(&mut sealing(200), from, msg.clone()),
            known,
            "{msg:?}"
        );
    }
    // without the change it knows no ring 1, and the sender repeats
    assert!(!answered(&mut small(200, &[]), 900, propose(11, 1)));
}

/// what node 900 passes on to node 200, which stands at this cursor and hears the voters but node 70
fn passed_on(core: &mut Core, now: u64, cursor: Slot) -> Vec<(Slot, Slot, usize)> {
    hear(core, now, 200, without(70, beat(cursor, Some(0))));
    let decides = answers(&core.drain(), 200).into_iter();
    let pieces = decides.filter_map(|msg| match msg {
        Msg::Decide {
            owner: 70,
            from,
            to,
            values,
        } => Some((from, to, values.len())),
        _ => None,
    });
    pieces.collect()
}

/// r9: three voters, four from slot 10 on, and three again from 22 on. what is passed on ends where the ring of four
/// starts, and goes on behind it. so a piece names one ring, and none with a majority of three
#[test]
fn a_piece_holds_slots_of_rings_with_a_majority_of_two() {
    let mut core = member(900, 0, &[], |cfg| {
        cfg.lead_override = Some(10);
        cfg.base.current = state(&[70, 200, 300, 900], &[300]);
    });
    let order = |s, expects, op| (s, Value::Config(change(s, expects, op)));
    // node 70 owns 0, 3, 6 and 9, then 10, 14 and 18, and then 22, 25, 28 and so on
    let own = |s| match s {
        0..10 => s % 3 == 0,
        10..22 => (s - 10) % 4 == 0,
        _ => (s - 22) % 3 == 0,
    };
    let entry = |s| match own(s) {
        true => (s, Value::Entry(numbered(70, s).into())),
        false => (s, Value::Noop),
    };
    core.on_message(
        1,
        70,
        explicit(vec![order(0, 0, Op::Promote { id: 300, uid: 1 })]),
    );
    core.on_message(1, 70, explicit((1..12).map(entry).collect()));
    core.on_message(1, 70, explicit(vec![order(12, 1, remove(300))]));
    core.on_message(1, 70, explicit((13..35).map(entry).collect()));
    core.drain();
    let majorities = [0, 9, 10, 21, 22].map(|s| core.table.at(s).majority);
    assert_eq!((core.cursor(), majorities), (35, [2, 2, 3, 3, 2]));
    assert_eq!(passed_on(&mut core, 2, 3), [(3, 10, 3)]);
    assert_eq!(passed_on(&mut core, 3, 9), []);
    assert_eq!(passed_on(&mut core, 4, 14), [(22, 24, 1)]);
    assert_eq!(passed_on(&mut core, 5, 20), [(24, 30, 2)]);
}

/// r10: three of four below slot 10, and two of three from there on
#[test]
fn a_slot_below_the_new_ring_needs_a_majority_of_the_old_one() {
    let mut cfg = small(200, &[]).cfg;
    cfg.base.current = state(&[70, 200, 300, 900], &[]);
    cfg.me = 70;
    let mut core = Core::rebuild(cfg, None, [WalRecord::joined(0, 0), WalRecord::Born]);
    core.on_message(0, 200, decided(0, remove(900)));
    core.on_message(0, 200, propose(5, 0));
    let ballot = Ballot::implicit(200);
    for (from, settled) in [(200, false), (300, true)] {
        let skip = Skip::default();
        let slot = 5;
        core.on_message(0, from, Msg::Accepted { slot, ballot, skip });
        assert_eq!(core.settled(slot), settled);
    }

    // both rounds of a revocation too
    for (id, fence) in [(200, Some(0)), (300, Some(0)), (900, None)] {
        hear(&mut core, 50, id, beat(1, fence));
    }
    core.tick(50);
    let ranges = asked(&core.drain());
    let mut ranges = ranges.into_iter().filter(|range| range.2 == 3);
    let (ballot, owner, from, to) = ranges.next().expect("the slot of node 900");
    assert_eq!((owner, to), (900, 7));
    for (peer, done) in [(200, false), (300, true)] {
        let (accepted, decided) = (Vec::new(), Vec::new());
        let promise = Msg::Promise {
            ballot,
            owner,
            from,
            to,
            accepted,
            decided,
            noops: Vec::new(),
        };
        core.on_message(50, peer, promise);
        let phase = core.revocations[&(900, 3)].phase;
        assert_eq!(phase == Phase::Accept, done);
    }
    for (peer, done) in [(200, false), (300, true)] {
        let vote = Msg::AcceptedRange {
            ballot,
            owner,
            from,
            to,
        };
        core.on_message(50, peer, vote);
        assert_eq!(core.settled(3), done);
    }
}

/// a3, r14: node 70 leaves while three prepares of the old ring wait for room, and one of the new ring comes. each
/// is answered by the ring of its slots, and one that names the old ring above its end is not, also when the
/// slot has the same owner in both
#[test]
fn a_prepare_that_waits_is_judged_by_the_ring_of_its_slots() {
    let run = |cursor| {
        let mut core = member(200, 0, &[], |cfg| {
            small_links(cfg);
            cfg.lead_override = Some(10);
            cfg.revoke_window = None;
        });
        hear(&mut core, 0, 900, beat(6, Some(0)));
        core.set_queued(900, 64 * VALUE_BYTES);
        for (owner, slot) in [(70, 6), (900, 11), (70, 12)] {
            core.on_message(0, owner, propose(slot, 0));
            core.on_message(0, 900, prepare(owner, slot, slot + 1, 0));
        }
        core.on_message(0, 900, decided(0, remove(70)));
        core.on_message(0, 900, propose(13, 1));
        core.on_message(0, 900, prepare(900, 13, 14, 1));
        assert_eq!(core.peers[&900].prepares.len(), 4);
        hear(&mut core, 0, 900, beat(cursor, Some(0)));
        let stands_at = core.stands_at(900);
        core.drain();
        core.set_queued(900, 0);
        core.tick(50);
        let out = core.drain();
        let promised = written(&out).into_iter().filter_map(|record| match record {
            WalRecord::Promise { from, .. } => Some(('r', from)),
            _ => None,
        });
        assert_eq!(values_to(&out, 900), promised.collect::<Vec<_>>());
        assert!(core.peers[&900].prepares.is_empty());
        (stands_at, values_to(&out, 900))
    };
    assert_eq!(run(6), (Some((6, 70)), vec![('r', 6), ('r', 13)]));
    // slot 12 was of node 70 and is of node 200 now
    assert_eq!(run(12), (None, vec![('r', 13)]));
    assert_eq!(run(13), (Some((13, 900)), vec![('r', 13)]));
}

/// r10, r16
#[test]
fn a_removed_voter_votes_below_its_end_and_holds_nothing_above_it() {
    let mut core = small(70, &[]);
    // node 70 claims its slots below what it sees, so the change comes in slot 1
    let far = explicit(vec![
        (12, Value::Entry(entry(900).into())),
        (9, Value::Noop),
    ]);
    core.on_message(0, 900, far.clone());
    assert_eq!(core.highest_held_slot(), Some(12));
    core.on_message(0, 900, decided(1, remove(70)));
    assert_eq!((core.end, core.role()), (11, Role::Removed));
    assert_eq!(core.highest_held_slot(), Some(9));
    let mut wal = written(&core.drain());
    for msg in [far, propose(12, 1), prepare(900, 11, 13, 1)] {
        core.on_message(0, 900, msg);
        assert_eq!(answers(&core.drain(), 900), []);
        assert_eq!(core.highest_held_slot(), Some(9));
    }
    core.on_message(0, 900, propose(8, 0));
    let out = core.drain();
    assert!(matches!(
        answers(&out, 900)[..],
        [Msg::Accepted { slot: 8, .. }]
    ));
    wal.extend(written(&out));
    core.propose(0, entry(70));
    let refused = Output::ProposeRejected {
        id: entry(70).id,
        reason: RejectReason::Removed,
    };
    assert!(core.drain().contains(&refused));
    // the same after a restart, also when the log lost the record of the state
    for lost in [false, true] {
        wal.retain(|rec| !lost || !matches!(rec, WalRecord::Epoch(_)));
        let core = small(70, &wal);
        assert_eq!((core.end, core.highest_held_slot()), (11, Some(9)));
    }

    // its vote counts at slot 8. at slot 11 it is none, and there both of 200 and 900 are needed
    for (slot, ring, counts) in [(8, 0, true), (11, 1, false)] {
        let mut core = sealing(200);
        let below = (1..slot.min(10)).map(|s| (s, Value::Noop));
        core.on_message(0, 900, explicit(below.collect()));
        core.on_message(0, 900, propose(slot, ring));
        let vote = Msg::Accepted {
            slot,
            ballot: Ballot::implicit(900),
            skip: Skip::default(),
        };
        core.on_message(0, 70, vote.clone());
        assert_eq!(core.settled(slot), counts, "slot {slot}");
        core.on_message(0, 900, vote);
        assert!(core.settled(slot));
    }
}

/// the value of a slot comes by votes, by a fetch, or as the end of a revocation. the verdict and the record are the same, and so is that of the second change, which came before the first one had
/// an effect
#[test]
fn each_way_to_a_decision_gives_the_same_verdict() {
    let first = Value::Config(change(1, 0, remove(70)));
    let second = Value::Config(change(2, 0, remove(200)));
    let vote = |from| {
        let ballot = Ballot::implicit(70);
        (
            from,
            Msg::Accepted {
                slot: 0,
                ballot,
                skip: Skip::default(),
            },
        )
    };
    let propose = Msg::Propose {
        slot: 0,
        value: first.clone(),
        skip_from: 0,
        ring: 0,
    };
    let decide = Msg::Decide {
        owner: 70,
        from: 0,
        to: 3,
        values: vec![(0, first.clone())],
    };
    let ways = [
        vec![(70, propose), vote(70)],
        vec![(70, explicit(vec![(0, first)]))],
        vec![(70, decide)],
    ];
    let mut known = Vec::new();
    for way in ways {
        let mut core = small(200, &[]);
        // the second change comes first, and is judged after the first one
        core.on_message(0, 900, explicit(vec![(1, second.clone())]));
        assert_eq!(core.table().0.epoch, 0);
        for (from, msg) in way {
            core.on_message(0, from, msg);
        }
        let out = core.drain();
        let verdicts = out.iter().filter_map(|out| match out {
            Output::ConfigDecided { slot, verdict, .. } => Some((*slot, verdict.clone())),
            _ => None,
        });
        let epochs = written(&out).into_iter();
        let epochs = epochs.filter(|rec| matches!(rec, WalRecord::Epoch(_)));
        known.push((verdicts.collect::<Vec<_>>(), epochs.collect::<Vec<_>>()));
        // the record stands before every message that rests on it
        let record = |out: &Output| matches!(out, Output::Persist(WalRecord::Epoch(_)));
        let bound = |out: &Output| match out {
            Output::Send {
                msg: Msg::Heartbeat(beat),
                ..
            } => beat.skip.to >= 10,
            Output::ConfigChanged { .. } => true,
            _ => false,
        };
        assert!(out.iter().position(record) < out.iter().position(bound));
    }
    let state = small(200, &[])
        .table()
        .0
        .change(0, &change(1, 0, remove(70)));
    let state = state.expect("valid");
    assert_eq!((state.start, state.ring, state.lead), (10, 1, 10));
    let all = vec![(0, Ok(state.clone())), (1, Err(Void::Superseded))];
    assert_eq!(known, vec![(all, vec![WalRecord::Epoch(state)]); 3]);
}

/// node 200 proposes a change that fits all it knows. a removal in a slot below comes to it later
#[test]
fn a_change_is_judged_where_it_is_delivered() {
    let mut core = small(200, &[]);
    hear(&mut core, 0, 900, beat(0, Some(0)));
    let addr = Op::SetAddr {
        id: 900,
        addr: String::new(),
    };
    core.propose_config(0, change(9, 0, addr)).expect("ordered");
    core.on_message(0, 900, decided(0, remove(70)));
    core.drain();
    let vote = Msg::Accepted {
        slot: 1,
        ballot: Ballot::implicit(200),
        skip: Skip::default(),
    };
    core.on_message(0, 900, vote);
    let verdict = Output::ConfigDecided {
        id: change(9, 0, remove(0)).id,
        slot: 1,
        verdict: Err(Void::Superseded),
    };
    assert!(core.drain().contains(&verdict));
    assert_eq!(core.table.states.len(), 2);
}

#[test]
fn a_change_without_a_new_voter_holds_from_the_next_slot_and_seals_nothing() {
    let addr = |id| Op::SetAddr {
        id,
        addr: format!("h:{id}"),
    };
    let add = Op::Add {
        id: 901,
        addr: "h:901".into(),
        kind: Kind::Data,
    };
    let mut core = small(200, &[]);
    let ops = [addr(900), add, addr(70), remove(901), addr(901)];
    let ops = ops.into_iter().zip(0..);
    let values = ops.map(|(op, n)| (n, Value::Config(change(n, n as u32, op))));
    core.on_message(0, 900, explicit(values.collect()));
    let (now, pending) = core.table();
    assert_eq!((now.epoch, now.start, now.ring, pending), (4, 4, 0, None));
    assert!(core.bound < 10 && core.retiring().is_empty());
    let out = core.drain();
    let changed: Vec<Vec<(NodeId, &str)>> = out
        .iter()
        .filter_map(|out| match out {
            Output::ConfigChanged { participants, .. } => {
                Some(participants.iter().map(|(id, at)| (*id, &**at)).collect())
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        changed,
        [
            vec![(70, ""), (900, "h:900")],
            vec![(70, ""), (900, "h:900"), (901, "h:901")],
            vec![(70, "h:70"), (900, "h:900"), (901, "h:901")],
            vec![(70, "h:70"), (900, "h:900")],
        ]
    );
    // a learner that is removed ends at the next slot
    let mut table = state(&[1, 70, 200, 900], &[1]);
    table.lead = 10;
    let mut learner = Core::rebuild(
        config(1, table),
        None,
        [WalRecord::joined(0, 0), WalRecord::Born],
    );
    learner.on_message(0, 900, explicit(vec![(1, Value::Noop)]));
    learner.on_message(0, 900, decided(0, remove(1)));
    assert_eq!((learner.end, learner.highest_held_slot()), (1, Some(0)));
}

#[test]
fn a_seal_claims_every_own_slot_below_the_new_ring() {
    let claim = |core: &mut Core, now| {
        core.tick(now);
        let beat = last_beat(&core.drain());
        (beat.skip.to, beat.max_seen)
    };
    let mut core = small(200, &[]);
    core.on_message(0, 900, decided(0, remove(70)));
    let out = core.drain();
    let beat = last_beat(&out);
    assert_eq!((beat.skip.to, beat.max_seen), (10, Some(9)));
    assert!(written(&out).contains(&WalRecord::NextOwnSlot(10)));
    assert!((1..10).all(|s| core.owner(s) != 200 || core.settled(s)));
    // an owner that does not know the change takes the bound from the heartbeat
    let mut other = small(900, &[]);
    hear(&mut other, 0, 200, beat);
    assert_eq!(claim(&mut other, 50), (10, Some(9)));

    // a restart seals again, for every part of the log that holds the change
    let log = [
        WalRecord::Reserved(8),
        WalRecord::Decided {
            values: vec![(0, Value::Config(change(1, 0, remove(70))))],
        },
        WalRecord::Epoch(core.table().1.expect("pending").clone()),
    ];
    for end in 2..4 {
        let mut core = Core::rebuild(core.cfg.clone(), None, joined_and(&log[..end]));
        // the slots of an earlier life below the reservation stay open and unclaimed
        assert_eq!(core.uncertain, Some((0, 8)));
        assert_eq!(claim(&mut core, 0), (0, Some(9)));
        core.uncertain = None;
        assert_eq!(claim(&mut core, 50), (10, Some(9)));
    }
}

fn joined_and(log: &[WalRecord]) -> Vec<WalRecord> {
    [&[WalRecord::joined(0, 0), WalRecord::Born], log].concat()
}

/// node 900 lives and claims nothing, because it has not joined or for no reason that it tells
#[test]
fn the_duty_node_revokes_what_nobody_claims_below_the_new_ring() {
    for (fence, first) in [(None, 50), (Some(0), 200)] {
        let mut core = small(70, &[]);
        core.on_message(0, 200, decided(0, remove(200)));
        let mut asked_at = Vec::new();
        for now in (50..500).step_by(50) {
            hear(&mut core, now, 200, beat(1, Some(0)));
            hear(&mut core, now, 900, beat(1, fence));
            core.tick(now);
            let ranges: Vec<_> = asked(&core.drain())
                .iter()
                .map(|a| (a.1, a.2, a.3))
                .collect();
            assert!(ranges.iter().all(|(.., to)| *to <= 10), "beyond the ring");
            // each of one period, without other traffic than the change
            if ranges.contains(&(900, 2, 5)) && ranges.contains(&(900, 8, 10)) {
                asked_at.push(now);
            }
        }
        assert_eq!(asked_at.first(), Some(&first));
    }
}

/// r6: one call asks for each slot of a lost owner below the highest one, as far as the limit goes. at the limit a call
/// asks for one more, and the ranges that a seal finds open count for it too
#[test]
fn a_burst_ends_at_the_target_or_at_the_limit() {
    let lost = |max_seen| {
        let mut cfg = small(70, &[]).cfg;
        cfg.lead_override = None;
        cfg.base.current = state(&[70, 200, 900], &[]);
        let mut core = Core::rebuild(cfg, None, [WalRecord::joined(0, 0), WalRecord::Born]);
        let hears = Heartbeat {
            max_seen: Some(max_seen),
            ..beat(0, Some(0))
        };
        core.tick(0);
        core.drain();
        hear(&mut core, 600, 900, hears.clone());
        (core, hears)
    };
    let (mut core, _) = lost(20);
    let ranges: Vec<_> = asked(&core.drain())
        .iter()
        .map(|a| (a.1, a.2, a.3))
        .collect();
    // node 70 has claimed slot 0, and one period above the highest slot is the end
    let all = (1..24).step_by(3).map(|lo| (200, lo, 24.min(lo + 3)));
    let all: Vec<_> = all.collect();
    assert_eq!(ranges, all);

    let (mut core, hears) = lost(3_000);
    assert_eq!(core.open_ranges(200), SEAL_BURST);
    hear(&mut core, 600, 900, hears);
    assert_eq!(core.open_ranges(200), SEAL_BURST + 1);
    core.on_message(600, 900, decided(1, remove(900)));
    assert!(core.pending_start().is_some_and(|start| start > 3_000));
    let before = core.open_ranges(200);
    core.revoke_below_seal();
    assert_eq!(core.open_ranges(200), before);
}

/// of a change that one voter accepted, and of one that no other node knows
#[test]
fn a_change_whose_proposer_stops_holds_for_all_or_for_none() {
    for (others, valid) in [(1, true), (0, false)] {
        let mut world = World::new(&FIVE, 40);
        world.run(500);
        for id in [71, 200, 900, 70].into_iter().skip(others) {
            world.cut(3, id);
        }
        let change = world.change(remove(900), 3);
        world.inject(3, change);
        world.now += 10;
        for link in world.busy() {
            world.hand(link);
        }
        let slot = *world.core(3).pending.keys().next().expect("proposed");
        world.crash(3, usize::MAX);
        world.heal();
        for _ in 0..200 {
            world.run(10);
            if world.core(70).cursor() < slot {
                world.propose(70);
            }
        }
        assert_eq!(world.values[&slot] == Value::Noop, !valid);
        world.settle();
        assert_eq!(world.states.len(), 1 + usize::from(valid));
    }

    // the proposer lives behind a cut link: it says so and proposes the change never again
    let mut world = World::new(&FIVE, 40);
    world.run(500);
    let addr = Op::SetAddr {
        id: 3,
        addr: "h".into(),
    };
    for id in &FIVE[1..] {
        world.cut(3, *id);
    }
    world.order(3, addr).expect("ordered");
    world.run(1_000);
    world.settle();
    assert_eq!((world.revoked.len(), world.states.len()), (1, 1));
}

/// every record of a change is the last one of a log once, that of the proposer and that of another node
#[test]
fn a_crash_after_each_record_of_a_change_leaves_one_table() {
    let mut most = 0;
    for down in [70, 71, 200] {
        for records in 0..40 {
            let mut world = World::new(&FIVE, 12);
            world.run(500);
            for id in FIVE {
                world.propose(id);
            }
            let node = world.nodes.get_mut(&down).expect("a node");
            node.crash_after = Some(records);
            // 71 is asked and leaves by itself
            world.order(70, remove(71)).expect("ordered");
            world.run(300);
            if world.nodes[&down].core.is_none() {
                most = most.max(records);
                world.run(1_500);
            }
            world.settle();
            assert!(world.states.len() <= 2);
        }
    }
    assert!(most > 8, "no crash came late");
}

fn names(open: &[WalRecord]) -> Vec<WalRecord> {
    let named = |rec: &&WalRecord| matches!(rec, WalRecord::Named { .. });
    open.iter().filter(named).cloned().collect()
}

/// as the log holds it
fn group(cfg: &CoreConfig, of: CheckpointGroup) -> Result<CheckpointGroup, String> {
    read_group(1, cfg, frames(of))
}

fn frames((head, states, open): CheckpointGroup) -> Vec<GroupRecord> {
    let end = GroupRecord::SegmentEnd {
        configs: states.len() as u64,
        opens: open.len() as u64,
    };
    let mut parts = vec![GroupRecord::Segment(head), GroupRecord::Configs(states)];
    parts.extend((!open.is_empty()).then_some(GroupRecord::Open(open)));
    parts.push(end);
    parts
}

/// c5, c6: a pending ring stands in the group, with votes on both sides of its start
#[test]
fn a_checkpoint_holds_a_pending_ring() {
    let mut core = sealing(200);
    let before = core.checkpoint();
    core.on_message(0, 900, propose(8, 0));
    core.on_message(0, 900, propose(15, 1));
    core.on_message(0, 900, prepare(70, 6, 10, 0));
    // the change lies below the base, so its state alone says what it did
    core.trim(1, Some(0));
    let tail = written(&core.drain());
    let of = core.checkpoint();
    assert_eq!((of.1.len(), of.1[1].start), (2, 10));
    assert_eq!(group(&core.cfg, of.clone()), Ok(of.clone()));
    let (head, states, open) = before;
    let log = [open, tail, names(&of.2)].concat();
    let mut again = Core::rebuild(core.cfg.clone(), Some((head, states)), log);
    assert_eq!(again.table(), core.table());
    let votes = |core: &Core| {
        core.slots
            .iter()
            .map(|(s, st)| (*s, st.votes))
            .collect::<Vec<_>>()
    };
    assert_eq!(votes(&again), votes(&core));
    again.drain();
    assert!(again.checkpoint() == of);
}

/// two removals in a row, at slot 0 and at slot 10. slot 10 is no multiple of the four owners of ring 0, and
/// slot 20 none of the three of ring 1
#[test]
fn a_second_ring_follows_the_first_one() {
    let mut cfg = small(200, &[]).cfg;
    cfg.base.current = state(&[3, 70, 200, 900], &[]);
    let noop = |s| (s, Value::Noop);
    let order = |s, expects, id| (s, Value::Config(change(s, expects, remove(id))));
    let mut core = Core::rebuild(
        cfg.clone(),
        None,
        [WalRecord::joined(0, 0), WalRecord::Born],
    );
    let mut wal = vec![WalRecord::joined(0, 0), WalRecord::Born];
    let mut feed = |core: &mut Core, values| {
        core.on_message(0, 900, explicit(values));
        let out = core.drain();
        wal.extend(written(&out));
        out
    };
    feed(&mut core, vec![order(0, 0, 3)]);
    // the epoch is the right one, and the ring is still sealed
    let mut below: Vec<_> = (1..10).map(noop).collect();
    below[7] = order(8, 1, 70);
    let out = feed(&mut core, below);
    let void = |out: &Output| {
        let superseded = Err(Void::Superseded);
        matches!(out, Output::ConfigDecided { slot: 8, verdict, .. } if *verdict == superseded)
    };
    assert_eq!(
        (out.iter().filter(|out| void(out)).count(), core.table().1),
        (1, None)
    );
    feed(&mut core, vec![order(10, 1, 70)]);
    let epochs = |core: &Core| {
        let (now, pending) = core.table();
        (now.epoch, pending.map(|state| (state.epoch, state.start)))
    };
    assert_eq!(epochs(&core), (1, Some((2, 20))));
    let owners: Vec<_> = [8, 9, 10, 18, 19, 20, 21].map(|s| core.owner(s)).into();
    assert_eq!(owners, [3, 70, 70, 900, 70, 200, 900]);
    assert_eq!(core.retiring(), [(3, false), (70, false)]);

    // each part of the log that holds the second decision gives the same, with the second record or
    // without it. so does a checkpoint above the first change
    let second = |rec: &WalRecord| match rec {
        WalRecord::Decided { values } => values.iter().any(|(s, _)| *s == 10),
        _ => false,
    };
    let from = wal.iter().position(second).expect("decided");
    for end in from + 1..=wal.len() {
        let mut again = Core::rebuild(cfg.clone(), None, wal[..end].iter().cloned());
        assert_eq!(
            (epochs(&again), again.bound),
            (epochs(&core), 20),
            "{end} records"
        );
        let lost =
            !wal[..end].contains(&WalRecord::Epoch(core.table().1.expect("pending").clone()));
        let written = written(&again.drain());
        assert_eq!(written.len(), usize::from(lost), "{written:?}");
    }
    let mut short = Core::rebuild(cfg.clone(), None, wal.iter().cloned());
    short.trim(11, Some(0));
    short.drain();
    let (head, states, open) = group(&cfg, short.checkpoint()).expect("a group");
    // node 3 has not retired, and the first state alone names its wal
    assert_eq!(
        states.iter().map(|state| state.epoch).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    let short = Core::rebuild(cfg, Some((head, states)), open);
    assert_eq!((epochs(&short), short.bound), (epochs(&core), 20));
    assert_eq!((short.owner(19), short.owner(20)), (70, 200));

    // the log is synced later than it is written. the first ring closes by itself
    let durable = |cursor| Heartbeat {
        durable: cursor,
        ..beat(cursor, Some(0))
    };
    hear(&mut core, 0, 900, durable(20));
    core.tick(50);
    assert_eq!(core.retiring(), [(3, false), (70, false)]);
    core.wal_durable();
    core.on_message(50, 900, explicit((11..20).map(noop).collect()));
    core.tick(100);
    assert_eq!(core.retiring(), [(3, true), (70, false)]);
    assert_eq!((epochs(&core), core.others()), ((2, None), vec![70, 900]));
    core.drain();
    core.tick(150);
    assert_eq!(core.retiring(), [(3, true), (70, false)]);
    core.wal_durable();
    core.tick(200);
    assert_eq!(
        (core.retiring(), core.others()),
        (vec![(3, true), (70, true)], vec![900])
    );
}

/// the second change is ordered as soon as the ring of the first one is in effect, and one node loses the
/// end of its log at any record of both
#[test]
fn a_crash_after_each_record_of_two_changes_leaves_one_table() {
    for down in [70, 200] {
        for records in 0..60 {
            let mut world = World::new(&FIVE, 12);
            world.run(500);
            let node = world.nodes.get_mut(&down).expect("a node");
            node.crash_after = Some(records);
            for gone in [71, 900] {
                let ordered = world.order(3, remove(gone));
                assert_eq!(ordered, Ok(()));
                // one of the two is void, the later one or this one below the new ring
                let id = 3;
                let addr = String::new();
                world.order(3, Op::SetAddr { id, addr }).expect("ordered");
                world.run(400);
                world.propose(3);
            }
            world.settle();
            let left = &world.states.values().next_back().expect("a state").members;
            assert!(left.iter().any(|m| m.id == 3) && left.len() >= 3);
        }
    }
}

#[test]
fn a_leave_waits_for_the_own_entries_and_ends_when_it_cannot_go_on() {
    let ask = |seq, expects| Msg::Leave {
        id: change(seq, 0, remove(200)).id,
        expects,
    };
    let heard = |core: &mut Core, now| {
        for id in [70, 900] {
            hear(core, now, id, beat(0, Some(0)));
        }
        core.drain();
    };
    let refusal = |core: &mut Core, msg| {
        core.on_message(core.now, 900, msg);
        let refused = answers(&core.drain(), 900)
            .into_iter()
            .find_map(|msg| match msg {
                Msg::LeaveRefused { reason, .. } => Some(reason),
                _ => None,
            });
        refused.expect("a refusal")
    };
    let mut core = small(200, &[]);
    assert_eq!(refusal(&mut core, ask(1, 0)), LeaveRefusal::NoQuorum);
    let mut joining = Core::new(core.cfg.clone());
    assert_eq!(refusal(&mut joining, ask(1, 0)), LeaveRefusal::NotJoined);
    let mut sealing = sealing(200);
    assert_eq!(refusal(&mut sealing, ask(1, 1)), LeaveRefusal::Pending);
    let mut newer = small(200, &[]);
    newer.on_message(
        0,
        900,
        decided(
            0,
            Op::SetAddr {
                id: 70,
                addr: String::new(),
            },
        ),
    );
    heard(&mut newer, 0);
    assert_eq!(refusal(&mut newer, ask(1, 0)), LeaveRefusal::Superseded);

    // the change goes out after the entry has its end, with the name and the epoch of the origin
    let ordered = |out: &[Output]| {
        answers(out, 900).into_iter().find_map(|msg| match msg {
            Msg::Propose {
                slot,
                value: Value::Config(change),
                ..
            } => Some((slot, change)),
            _ => None,
        })
    };
    let count = |out: &[Output], what| out.iter().filter(|out| **out == what).count();
    let refused = |reason| Output::Send {
        to: 900,
        msg: Msg::LeaveRefused {
            id: change(2, 0, remove(200)).id,
            reason,
        },
        early: false,
    };
    heard(&mut core, 0);
    core.propose(0, numbered(200, 1));
    core.drain();
    core.on_message(0, 900, ask(2, 0));
    let out = core.drain();
    assert_eq!((count(&out, Output::Leaving), ordered(&out)), (1, None));
    core.on_message(0, 900, ask(2, 0));
    assert!(answers(&core.drain(), 900).is_empty());
    assert_eq!(refusal(&mut core, ask(3, 0)), LeaveRefusal::Leaving);
    core.propose(0, numbered(200, 2));
    let reason = RejectReason::Fenced;
    let id = numbered(200, 2).id;
    assert!(
        core.drain()
            .contains(&Output::ProposeRejected { id, reason })
    );
    let ballot = Ballot::implicit(200);
    core.on_message(
        0,
        900,
        Msg::Accepted {
            slot: 1,
            ballot,
            skip: Skip::default(),
        },
    );
    let out = core.drain();
    assert_eq!(ordered(&out), Some((4, change(2, 0, remove(200)))));

    // its slot becomes a noop: the admission opens, and nothing is proposed again
    core.on_message(0, 900, explicit(vec![(4, Value::Noop)]));
    let out = core.drain();
    assert_eq!((count(&out, Output::LeaveEnded), ordered(&out)), (1, None));
    assert_eq!(count(&out, refused(LeaveRefusal::NoQuorum)), 1);
    core.propose(0, numbered(200, 3));
    assert_eq!(placed(&core.drain()), [(3, 7)]);

    // the quorum goes before the change has a slot
    let mut core = small(200, &[]);
    heard(&mut core, 0);
    core.propose(0, numbered(200, 1));
    core.on_message(0, 900, ask(2, 0));
    core.drain();
    core.tick(1_501);
    let out = core.drain();
    assert_eq!(count(&out, Output::LeaveEnded), 1);
    assert_eq!(count(&out, refused(LeaveRefusal::NoQuorum)), 1);

    // another change removes it first. its own order has no slot, and says so
    let mut core = small(200, &[]);
    heard(&mut core, 0);
    core.propose(0, numbered(200, 1));
    let own = change(2, 0, remove(200));
    assert_eq!(core.propose_config(0, own.clone()), Ok(()));
    core.on_message(0, 900, decided(0, remove(200)));
    let out = core.drain();
    assert_eq!(count(&out, Output::LeaveEnded), 0);
    let verdict = Err(Void::Removed);
    assert_eq!(
        count(
            &out,
            Output::ConfigDecided {
                id: own.id,
                slot: Slot::MAX,
                verdict
            }
        ),
        1
    );
}

/// the admission of a leaving node stays closed over a restart, and opens when the change is void
#[test]
fn a_leave_goes_on_after_a_restart() {
    let accept = |slot| WalRecord::Accept {
        ballot: Ballot::implicit(200),
        owner: 200,
        from: slot,
        to: slot + 1,
        values: vec![(slot, Value::Config(change(1, 0, remove(200))))],
    };
    let cfg = small(200, &[]).cfg;
    let mut core = Core::rebuild(cfg, None, joined_and(&[accept(1)]));
    assert!(core.drain().contains(&Output::Leaving));
    core.on_message(
        0,
        900,
        decided(
            0,
            Op::SetAddr {
                id: 70,
                addr: String::new(),
            },
        ),
    );
    core.on_message(
        0,
        900,
        explicit(vec![(1, Value::Config(change(1, 0, remove(200))))]),
    );
    let out = core.drain();
    assert!(out.contains(&Output::LeaveEnded));
    assert_eq!((core.table().0.epoch, core.role()), (1, Role::Member));
}

/// until the pending ring is in effect both have to have a majority
#[test]
fn a_lease_needs_the_pending_ring_too() {
    for (gone, heard, holds) in [
        (70, 70, false),
        (70, 900, true),
        (900, 900, false),
        (200, 70, false),
    ] {
        let mut core = small(200, &[]);
        hear(&mut core, 0, heard, beat(0, Some(0)));
        assert!(core.has_quorum(0));
        core.on_message(0, heard, decided(0, remove(gone)));
        assert_eq!(core.has_quorum(0), holds, "without {gone}, with {heard}");
    }
}

/// r7: node 70 counts for the pending ring from the arrival of its heartbeat, which waited here. the
/// ring at the cursor has a newer one of node 900, and that one does not help
#[test]
fn a_heartbeat_that_waited_counts_from_its_arrival_in_the_pending_ring() {
    let mut core = small(200, &[]);
    core.on_message_at(1_400, 100, 70, Msg::Heartbeat(beat(0, Some(0))));
    hear(&mut core, 1_400, 900, beat(0, Some(0)));
    assert!(core.has_quorum(2_900));
    core.on_message(1_400, 900, decided(0, remove(900)));
    assert!(core.has_quorum(1_600) && !core.has_quorum(1_601));
    assert!(!core.view().contains(&70) && core.view().contains(&900));
}

/// a15: an entry goes out before its accept is durable, a change does not
#[test]
fn a_change_is_never_early() {
    let mut core = small(200, &[]);
    hear(&mut core, 0, 900, beat(0, Some(0)));
    let mut early = Vec::new();
    for turn in 0..3 {
        if turn < 2 {
            core.propose(0, numbered(200, turn));
        } else {
            let addr = Op::SetAddr {
                id: 70,
                addr: String::new(),
            };
            core.propose_config(0, change(9, 0, addr)).expect("ordered");
        }
        early.extend(core.drain().iter().filter_map(|out| match out {
            Output::Send {
                to: 900,
                msg: Msg::Propose { .. },
                early,
            } => Some(*early),
            _ => None,
        }));
        core.synced();
    }
    assert_eq!(early, [false, true, false]);
}

/// the removed voter may stop when every one that is left holds slots 0 to 9 on its disk
#[test]
fn a_ring_is_closed_when_the_voters_that_are_left_hold_all_of_it() {
    let filled = || explicit((1..10).map(|s| (s, Value::Noop)).collect());
    let durable = |upto| Heartbeat {
        durable: upto,
        ..beat(10, Some(0))
    };
    let mut core = sealing(200);
    core.on_message(0, 900, filled());
    assert_eq!((core.cursor(), core.table().1), (10, None));
    hear(&mut core, 0, 900, durable(10));
    core.tick(50);
    // what this node holds is not on its disk yet
    assert_eq!(core.retiring(), [(70, false)]);
    core.drain();
    core.wal_durable();
    hear(&mut core, 60, 900, durable(9));
    core.tick(100);
    assert_eq!(core.retiring(), [(70, false)]);
    assert_eq!(last_beat(&core.drain()).durable, 10);
    hear(&mut core, 110, 900, durable(10));
    assert_eq!(core.retiring(), [(70, true)]);
    let gone = core.drain().into_iter().find_map(|out| match out {
        Output::ConfigChanged { participants, .. } => Some(participants),
        _ => None,
    });
    assert_eq!(gone, Some(vec![(900, String::new())]));
    assert!(!core.others().contains(&70) && !core.view().contains(&70));

    // the removed one finds the same
    let mut core = sealing(70);
    for id in [200, 900] {
        assert_eq!(core.retiring(), [(70, false)]);
        hear(&mut core, 0, id, durable(10));
    }
    assert_eq!(core.retiring(), [(70, true)]);
}

/// the peers refuse it, and it never saw its removal
#[test]
fn a_refused_node_rejects_what_waits_for_a_slot() {
    let mut core = small(200, &[]);
    hear(&mut core, 0, 900, beat(0, Some(0)));
    let addr = Op::SetAddr {
        id: 70,
        addr: String::new(),
    };
    for seq in 0..5 {
        core.propose(0, numbered(200, seq));
    }
    core.propose_config(0, change(9, 0, addr)).expect("ordered");
    let open = placed(&core.drain()).len();
    assert_eq!((open, core.waiting.len()), (3, 3));
    core.on_removed(0);
    let out = core.drain();
    let count = |what: fn(&Output) -> bool| out.iter().filter(|out| what(out)).count();
    let entry = |out: &Output| {
        matches!(
            out,
            Output::ProposeRejected {
                reason: RejectReason::Removed,
                ..
            }
        )
    };
    let change = |out: &Output| {
        matches!(
            out,
            Output::ConfigDecided {
                verdict: Err(Void::Removed),
                ..
            }
        )
    };
    assert_eq!((count(entry), count(change)), (2, 1));
    assert_eq!((core.role(), core.has_quorum(0)), (Role::Removed, false));
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mix = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let mix = (mix ^ (mix >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mix ^ (mix >> 31)) % n as u64) as usize
    }

    fn one<T: Copy>(&mut self, of: &[T]) -> Option<T> {
        (!of.is_empty()).then(|| of[self.below(of.len())])
    }
}

/// a change that leaves enough running voters, or one that has to be void
fn any_change(world: &mut World, rng: &mut Rng, by: NodeId) -> Option<ConfigChange> {
    let newest = world.core(by).table.newest().config.clone();
    let ids: Vec<NodeId> = newest.members.iter().map(|m| m.id).collect();
    let id = rng.one(&ids).expect("a member");
    let addr = || "h:1".to_string();
    let kind = Kind::Data;
    let op = match rng.below(10) {
        0 | 1 => Op::SetAddr { id, addr: addr() },
        // one that nobody starts, or that a walk starts beside it
        2 => Op::Add {
            id: newest.next_id,
            addr: addr(),
            kind,
        },
        3 => Op::Add {
            id,
            addr: addr(),
            kind,
        },
        4 | 5 => Op::Promote { id, uid: 1 },
        _ => remove(id),
    };
    let mut change = world.change(op, by);
    change.expects = change.expects.saturating_sub(rng.below(8) as u32 / 7);
    let next = newest.change(Slot::MAX / 2, &change).ok();
    let enough = |state: ConfigState| {
        let runs = |id| world.nodes.contains_key(&id) && !world.is_new(id);
        let running = state.voters().filter(|m| runs(m.id));
        running.count() >= state.majority().max(2)
    };
    next.is_none_or(enough).then_some(change)
}

fn walk(seed: u64) -> World {
    let mut rng = Rng(seed);
    let ids = if rng.below(2) == 0 { &IDS[..] } else { &FIVE };
    let lead = rng.one(&[1, 4, 8, 20, 64]).expect("a window");
    let mut world = World::new(ids, lead);
    let grows = rng.below(2) == 0;
    world.run(200);
    for step in 0..1_500 {
        let up = world.up();
        let all: Vec<NodeId> = world.nodes.keys().copied().collect();
        let (a, b) = (
            rng.one(&all).expect("a node"),
            rng.one(&all).expect("a node"),
        );
        match rng.below(100) {
            0..70 => {
                if let Some(link) = rng.one(&world.busy()) {
                    world.hand(link);
                }
            }
            70..82 => world.tick(),
            82..90 if up.contains(&a) => {
                world.propose(a);
            }
            90..92 if up.contains(&a) && !world.is_new(a) => {
                if let Some(change) = any_change(&mut world, &mut rng, a) {
                    if let Op::Add { id, .. } = change.op
                        && grows
                        && !world.nodes.contains_key(&id)
                    {
                        world.add(id);
                    }
                    if rng.below(2) == 0 {
                        world.inject(a, change);
                    } else {
                        let now = world.now;
                        // a refusal is an end too
                        let _ = world.core(a).propose_config(now, change);
                        world.flush(a);
                    }
                }
            }
            92 if up.contains(&a) => {
                let len = world.nodes[&a].wal.len();
                let keep = len - rng.below(4).min(len);
                world.crash(a, keep);
            }
            93 if up.contains(&a) => {
                let node = world.nodes.get_mut(&a).expect("a node");
                node.crash_after = Some(rng.below(8));
            }
            94 | 95 => {
                for id in all.iter().filter(|id| !up.contains(id)) {
                    world.start(*id);
                }
            }
            96 => world.relink(a, b),
            97 if a != b => world.cut(a, b),
            98 => world.heal(),
            // a node that is behind it needs a base file
            99 if up.contains(&a) => {
                let core = world.core(a);
                let base = core.cursor() - rng.below(3) as Slot * core.cursor() / 4;
                if base > core.base() {
                    core.trim(base, core.t_eff_at(base - 1));
                    world.flush(a);
                }
            }
            _ => {}
        }
        if step % 25 == 0 {
            // a new link can move a cursor over a change, and nobody has read that node since
            for id in world.up() {
                world.flush(id);
            }
            world.check();
        }
    }
    world.settle();
    world
}

#[test]
fn a_walk() {
    let from: u64 = std::env::var("VR_WALK_AFTER").map_or(0, |v| v.parse().unwrap());
    let n: u64 = std::env::var("VR_WALK_SEEDS").map_or(40, |v| v.parse().unwrap());
    let mut epochs = BTreeMap::<usize, usize>::new();
    let (mut learners, mut installs) = (0, 0);
    let mut bad = Vec::new();
    for seed in from..from + n {
        match std::panic::catch_unwind(|| walk(seed)) {
            Ok(world) => {
                *epochs.entry(world.states.len()).or_default() += 1;
                let newest = world.states.values().next_back().expect("a state");
                let learns = |id: &&NodeId| newest.role(**id) == Role::Learner;
                learners += world.nodes.keys().filter(learns).count();
                installs += world.installs;
            }
            Err(_) => bad.push(seed),
        }
    }
    println!("{epochs:?}, {learners} learners at the end, {installs} installs");
    assert_eq!(bad, []);
    assert!(n < 40 || installs > 0);
}

/// a value waits at the end of the window, and the change that its owner decides moves the window into the
/// new ring. the skip below its slot goes by the owners of that ring, here and after a restart
#[test]
fn a_skip_in_the_batch_of_a_change_goes_by_the_new_ring() {
    let lead = |cfg: &mut CoreConfig| {
        cfg.lead_override = Some(8);
        cfg.revoke_window = None;
    };
    let mut core = member(900, 0, &[], lead);
    hear(&mut core, 0, 200, beat(0, Some(0)));
    for seq in 1..=3 {
        core.propose(0, numbered(900, seq));
    }
    let mut wal = written(&core.drain());
    let own = |seq| Value::Entry(numbered(900, seq).into());
    let mut values = vec![
        (0, Value::Config(change(1, 0, remove(70)))),
        (2, own(1)),
        (5, own(2)),
    ];
    values.extend([1, 3, 4, 6, 7].map(|s| (s, Value::Noop)));
    core.on_message(0, 200, explicit(values));
    let out = core.drain();
    let records = written(&out);
    let ring = records
        .iter()
        .position(|r| matches!(r, WalRecord::Epoch(_)));
    let slot = records
        .iter()
        .position(|r| matches!(r, WalRecord::Accept { from: 9, .. }));
    assert!(ring.expect("the change") < slot.expect("the third entry"));
    // slot 8 was node 900's, and it is node 200's
    assert_eq!((placed(&out), core.owner(8)), (vec![(3, 9)], 200));
    assert!(out.iter().any(|out| {
        matches!(out, Output::Send { msg: Msg::Propose { slot: 9, skip_from, .. }, .. } if *skip_from <= 8)
    }));
    wal.extend(records);
    for core in [core, member(900, 0, &wal, lead)] {
        assert_eq!((core.cursor(), core.settled(8)), (8, false));
    }
}

/// a node with a reservation of its previous life claims its next slot late, and a decided change can lie
/// above it. a new slot takes that claim with it, so the change is delivered after the admission. the slot
/// was taken in the old ring, with its majority. the next one needs a majority of the new ring too
#[test]
fn a_change_below_a_slot_ends_the_lease_for_the_next_one() {
    let mut core = small(200, &[WalRecord::Reserved(2)]);
    let mut values: Vec<_> = (0..4).map(|s| (s, Value::Noop)).collect();
    values.push((5, Value::Config(change(1, 0, remove(900)))));
    core.on_message(0, 70, explicit(values));
    core.drain();
    // the heartbeat round that ends the reservation has sent its heartbeat without the claim
    core.tick(50);
    assert_eq!(core.uncertain, None);
    hear(&mut core, 50, 900, beat(0, Some(0)));
    core.drain();
    assert_eq!((core.cursor(), core.has_quorum(50)), (4, true));

    core.propose(50, numbered(200, 1));
    let out = core.drain();
    let at = |what: fn(&Output) -> bool| out.iter().position(what).expect("this output");
    let taken = at(|out| matches!(out, Output::Persist(WalRecord::Accept { from: 7, .. })));
    let change = at(|out| matches!(out, Output::Deliver { slot: 5, .. }));
    let told = at(|out| matches!(out, Output::Proposed { slot: 7, .. }));
    assert!(taken < change && change < told);
    let lease = core.has_quorum(50);
    assert_eq!(
        (core.cursor(), core.pending_start(), lease),
        (6, Some(15), false)
    );

    core.propose(50, numbered(200, 2));
    let refused = core.drain();
    assert!(placed(&refused).is_empty());
    let reason = refused.iter().find_map(|out| match out {
        Output::ProposeRejected { reason, .. } => Some(*reason),
        _ => None,
    });
    assert_eq!(reason, Some(RejectReason::Fenced));
}
