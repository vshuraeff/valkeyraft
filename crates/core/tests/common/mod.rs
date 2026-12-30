//! deterministic simulator of n cores over a lossy network (shared by the integration tests)
#![allow(dead_code)]

pub mod ahead;
pub mod changes;
mod membership;

pub mod ledger;
pub mod links;
pub mod stall;
pub mod targets;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use ledger::{Fact, Ledger, listed};
use links::{Fate, Links};
use valkeyraft_core::config::{Base, ConfigBase, ConfigState};
use valkeyraft_core::peers::{Life, PeerRecord, Refusal};
use valkeyraft_core::{
    Ballot, CheckpointGroup, Core, CoreConfig, GroupRecord, Hold, Msg, Output, WalRecord, hold,
    read_group, removable_segments,
};
use valkeyraft_proto::Lineage;
use valkeyraft_proto::{Entry, EntryId, EntryKind, Kind, Mode, NodeId, Slot, Value};

/// stands for a ring of two masters and an arbiter, above each size that a ring can have. each other size is that of
/// a ring of masters
pub const DUAL: u8 = u8::MAX;

pub fn nodes(size: u8) -> u8 {
    if size == DUAL { 3 } else { size }
}

/// the arbiter of a dual ring is node `place % 3`
pub fn first_table(size: u8, place: u64) -> ConfigBase {
    let mut first = ConfigBase::genesis(nodes(size));
    if size == DUAL {
        first.current.members[place as usize % 3].kind = Kind::Arbiter;
    }
    first
}

/// splitmix64
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    /// uniform in 0..n (n > 0)
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    /// true with probability ppm / 1_000_000
    pub fn ppm(&mut self, ppm: u64) -> bool {
        self.below(1_000_000) < ppm
    }
}

#[derive(Clone, Copy, Default)]
pub struct Faults {
    pub drop_ppm: u64,
    pub dup_ppm: u64,
    pub min_delay: u64,
    pub max_delay: u64,
    /// per-link fifo delivery (a3); loss then only comes from link resets
    pub fifo: bool,
}

/// the dataset after every slot below next: a hash of the values there and their t_eff
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BaseFile {
    pub next: Slot,
    pub hash: u64,
    pub t_eff: u64,
}

impl BaseFile {
    /// of an empty dataset
    const EMPTY: BaseFile = BaseFile {
        next: 0,
        hash: 0xcbf2_9ce4_8422_2325,
        t_eff: 0,
    };

    fn after(self, value: &Value) -> BaseFile {
        let bytes = postcard::to_allocvec(value).expect("encode");
        let hash = bytes.iter().fold(self.hash, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
        });
        let stamp = match value {
            Value::Entry(e) => e.ts_ms,
            _ => 0,
        };
        BaseFile {
            next: self.next + 1,
            hash,
            t_eff: self.t_eff.max(stamp),
        }
    }
}

// the original records stay in wal for the independent full-log recovery and the ledger.
// a segment owns only its range in this array. replay starts at the oldest retained boundary.
struct Segment {
    seq: u64,
    start: usize,
    group: Vec<GroupRecord>,
}

impl Segment {
    fn names(&self) -> Vec<WalRecord> {
        let open = self.group.iter().filter_map(|part| match part {
            GroupRecord::Open(records) => Some(records),
            _ => None,
        });
        let named = |rec: &&WalRecord| matches!(rec, WalRecord::Named { .. });
        open.flatten().filter(named).cloned().collect()
    }

    /// what is left of a log, read as a node reads it: the oldest group, then the records of each segment
    /// behind the names in its group
    fn check(left: &[Segment], cfg: &CoreConfig, wal: &[WalRecord], full: &Core) -> Core {
        let first = &left[0];
        let (head, states, mut records) = read_group(first.seq, cfg, first.group.clone()).unwrap();
        for (at, segment) in left.iter().enumerate() {
            if at > 0 {
                records.extend(segment.names());
            }
            let end = left.get(at + 1).map_or(wal.len(), |next| next.start);
            records.extend_from_slice(&wal[segment.start..end]);
        }
        let actual = Core::recover(cfg.clone(), Some((head, states)), records);
        assert!(
            &actual == full,
            "LL3 node {} from segment {}, {} records",
            cfg.me,
            first.seq,
            wal.len() - first.start
        );
        actual
    }
}

/// an answer with all reports for a jump, while no master is in the view
pub const NOBODY_TO_ASK: &str = "no jump, and no master in the view";

pub const OLDER_ANSWER: &str = "an older answer after a newer one";

/// a due jump that waits for the answer to the next question (`changes::settles`)
pub const SETTLED: &str = "no jump, and the own table was first";

/// the wal of the process that began with this id
fn wal_of(cfgs: &[CoreConfig], id: NodeId) -> Option<u64> {
    cfgs.iter().find(|c| c.me == id).map(|c| c.uid)
}

/// the table that an install or a first table brought. a trim writes one that begins below its base
fn brought(record: &WalRecord) -> Option<&ConfigBase> {
    match record {
        WalRecord::Base { base, config, .. } => config.as_ref().filter(|c| c.at == *base),
        _ => None,
    }
}

pub fn group_frames((head, states, records): CheckpointGroup) -> Vec<GroupRecord> {
    let configs = states.len() as u64;
    let opens = records.len() as u64;
    let mut frames = vec![GroupRecord::Segment(head), GroupRecord::Configs(states)];
    let mut batch = Vec::new();
    let mut bytes = 0;
    for rec in records {
        let size = postcard::to_allocvec(&rec).expect("encode vote").len();
        // the enum tag takes one byte and the count takes one varint.
        let count = batch.len() + 1usize;
        let overhead = 1 + (usize::BITS - count.leading_zeros()).div_ceil(7) as usize;
        if !batch.is_empty() && bytes + size + overhead > 1 << 20 {
            frames.push(GroupRecord::Open(std::mem::take(&mut batch)));
            bytes = 0;
        }
        bytes += size;
        batch.push(rec);
    }
    if !batch.is_empty() {
        frames.push(GroupRecord::Open(batch));
    }
    frames.push(GroupRecord::SegmentEnd { configs, opens });
    frames
}

pub struct Node {
    pub core: Option<Core>,
    /// what the log holds of the birth and of the other nodes
    pub peers: Vec<PeerRecord>,
    pub wal: Vec<WalRecord>,
    segments: Vec<Segment>,
    // in never mode, this prefix survived the last unconditional file sync.
    structural_sync: usize,
    /// delivered values by slot, and those of an installed base file; survives crashes like the
    /// backend and its applied marker
    pub delivered: Vec<Value>,
    pub delivered_ids: BTreeSet<EntryId>,
    /// slots and values delivered by the running core, from slot fresh_from (r5): the base at its
    /// start, or the slot of its last install; cleared on restart
    pub fresh: Vec<(Slot, Value)>,
    pub fresh_from: Slot,
    /// the first slot that the running core has still to deliver. ahead of the store when outputs wait, or were lost in a crash
    due: Slot,
    /// of the last Base record in the wal
    pub base: Slot,
    /// in the order of their slots, one for each
    pub files: Vec<BaseFile>,
    /// `next` of the newest kept file that the core knows of
    pub have: Option<Slot>,
    /// when the harness installs the file that a NeedBase asked for, and the donors that it named
    pub need: Option<(u64, Vec<(NodeId, Slot)>)>,
    /// slot of each own proposal, as the server keeps it for an install
    pub own: BTreeMap<EntryId, Slot>,
    pub down_until: u64,
    pub crash_armed: bool,
    /// the power fails at the next write: the early outputs have left, and every unsynced record is lost
    pub power_armed: bool,
    pub incarnation: u64,
    pub seq: u64,
    /// slots the wal decides (decided records and noop ranges, in order)
    pub durable: BTreeSet<Slot>,
    /// own slots below this are checked; none until joined
    pub own_next: Option<Slot>,
    /// the same for what the running core has not written yet; none until it tells more than its log
    own_known: Option<Slot>,
    /// learned records written but not yet synced: a later vote record or an idle sync
    /// makes them durable, a crash keeps only a prefix of them
    pub tail: Vec<WalRecord>,
    pub tail_since: u64,
    /// 6.10: the core reads its log at a start, and the first sync after that is still to come
    unsaid: bool,
    /// slots that the tail decides, for the records after it
    tail_decided: BTreeSet<Slot>,
    /// durable reservation (WalRecord::Reserved): own slots an early Propose may use
    pub reserved: Slot,
    /// own slots between the durable frontier and the reservation at the last restart: never
    /// claimed noop by this node before they are decided
    pub uncertain: Option<(Slot, Slot)>,
    /// drained outputs not yet written: the server merges several drains into one batch
    pub held: Vec<Output>,
    pub stall: Option<stall::Stall>,
    /// the turn of a stall that has ended leaves now: when it began. nobody has told the core a later time
    old_turn: Option<u64>,
    monitor: membership::Monitor,
    waiting: BTreeSet<EntryId>,
    epoch: u32,
    announced: u32,
    retired: BTreeSet<NodeId>,
    /// the participants of the last ConfigChanged, and the epoch in force there
    linked: BTreeSet<NodeId>,
    in_force: u32,
    /// the nodes that it could link to while it had no votes or no lease
    guests: BTreeSet<NodeId>,
    /// the epochs of the states that its log ever named
    knows: BTreeSet<u32>,
    /// the starts of the rings before which all is on the disk of each voter of the newest ring, as it was told
    closed: BTreeSet<Slot>,
    pub leaving: bool,
    /// until it could serve
    start: Option<targets::Target>,
    /// heartbeats that the core has read, and the target of the start has not
    beats: Vec<(NodeId, valkeyraft_core::Heartbeat)>,
    /// the last answer that the core waited for
    answer: Option<valkeyraft_core::config::Base>,
    pub verdicts:
        BTreeMap<Slot, Result<valkeyraft_core::config::ConfigState, valkeyraft_core::config::Void>>,
}

/// the change that made this state could get `+OK` without a warning, beside an arbiter
#[derive(Debug)]
pub struct Covered {
    pub epoch: u32,
    /// the last one is new
    pub by: Vec<NodeId>,
    /// who was lost before the last answer
    gone: BTreeSet<NodeId>,
}

pub struct Sim {
    pub seed: u64,
    pub now: u64,
    pub rng: Rng,
    pub cfgs: Vec<CoreConfig>,
    pub nodes: Vec<Node>,
    pub faults: Faults,
    /// blocked directed links (from, to)
    pub cut: BTreeSet<(NodeId, NodeId)>,
    unopened: BTreeSet<(NodeId, NodeId)>,
    /// delay catch-up for these recipients while their heartbeats still arrive
    pub hold_entries: BTreeSet<NodeId>,
    pub base_requests: BTreeMap<NodeId, NodeId>,
    /// of the first node that has joined
    pub lineage: Option<Lineage>,
    pub trace: bool,
    pub claims: ahead::Claims,
    pub prepared: Option<Vec<SentPrepare>>,
    /// for a fixed schedule: whether the network loses this message (from, to)
    pub lost: Option<fn(NodeId, NodeId, &Msg) -> bool>,
    /// extra one-way delay per directed link
    pub slow: BTreeMap<(NodeId, NodeId), u64>,
    pub links: Links,
    pub tick_every: u64,
    /// idle sync of unsynced learned records once they are this old; none: never (power loss)
    pub lazy_sync_ms: Option<u64>,
    /// sometimes hold the outputs of a message and write them with the next drain, as the
    /// server's group commit does; a tick always writes
    pub merge_drains: bool,
    pub rotate_logs: bool,
    /// an install waits for up to this long, so that a node stays behind every base
    pub hold_ms: u64,
    /// the installs of these nodes wait until heal
    pub held_installs: BTreeSet<NodeId>,
    next_tick: u64,
    net: BTreeMap<(u64, u64), Envelope>,
    link_last: BTreeMap<(NodeId, NodeId), u64>,
    net_seq: u64,
    pub messages: u64,
    pub stalls: u64,
    pub arrivals: stall::Arrivals,
    pub crashes: u64,
    /// nodes whose log is lost. no process of these ids comes back
    pub gone: BTreeSet<NodeId>,
    pub stops: u64,
    pub kinds: BTreeMap<&'static str, u64>,
    pub reproposals: u64,
    pub views: Vec<(NodeId, BTreeSet<NodeId>)>,
    pub cuts: u64,
    pub installs: u64,
    /// what the walks of changes met
    pub seen: BTreeMap<&'static str, u64>,
    /// the wals whose promotion an operator could have got the answer to
    pub replied: BTreeSet<u64>,
    pub covered: Option<Covered>,
    /// the start of the last ring for which this node said that it has not the only log
    second: BTreeMap<NodeId, Slot>,
    /// the base of the arbiter, the newest epoch and the count of the answers when the two holders were judged
    held_at: Option<(Slot, u32, usize)>,
    pub adopts: u64,
    pub needs: u64,
    /// files that waited above the applied point of their node until its log reached them
    pub woken: u64,
    // invariant bookkeeping
    pub ledger: Ledger,
    /// the right base file for each slot, as far as it was asked for
    right_files: Vec<BaseFile>,
    /// proposals that an install passed: their node never learns the outcome
    pub unknown: BTreeSet<EntryId>,
    pub proposed: BTreeMap<EntryId, u64>,
    pub rejected: BTreeSet<EntryId>,
    pub chosen: BTreeMap<EntryId, u64>,
    pub delivered_at: BTreeMap<(NodeId, EntryId), u64>,
    /// the entry of every Chosen output by its slot, recorded before any delivery of the slot
    pub chosen_at: BTreeMap<Slot, EntryId>,
    /// set by expect_redelivery, checked by check_final
    pub redelivery: Option<Redelivery>,
}

impl Node {
    fn new(core: Core) -> Self {
        Self {
            core: Some(core),
            peers: Vec::new(),
            wal: Vec::new(),
            segments: Vec::new(),
            structural_sync: 0,
            delivered: Vec::new(),
            delivered_ids: BTreeSet::new(),
            fresh: Vec::new(),
            fresh_from: 0,
            due: 0,
            base: 0,
            files: Vec::new(),
            have: None,
            need: None,
            own: BTreeMap::new(),
            down_until: 0,
            crash_armed: false,
            power_armed: false,
            incarnation: 1,
            seq: 0,
            durable: BTreeSet::new(),
            own_next: None,
            own_known: None,
            tail: Vec::new(),
            tail_since: 0,
            unsaid: false,
            tail_decided: BTreeSet::new(),
            reserved: 0,
            uncertain: None,
            held: Vec::new(),
            stall: None,
            old_turn: None,
            monitor: membership::Monitor::default(),
            waiting: BTreeSet::new(),
            epoch: 0,
            announced: 0,
            retired: BTreeSet::new(),
            linked: BTreeSet::new(),
            in_force: 0,
            guests: BTreeSet::new(),
            knows: BTreeSet::from([0]),
            closed: BTreeSet::new(),
            leaving: false,
            start: None,
            beats: Vec::new(),
            answer: None,
            verdicts: BTreeMap::new(),
        }
    }
}

/// every known value through the highest chosen slot when a whole-cluster outage began,
/// and the recovered nodes whose cores must deliver exactly that again from
/// their base
pub struct Redelivery {
    pub expected: BTreeMap<Slot, Value>,
    pub nodes: Vec<NodeId>,
}

struct Envelope {
    from: NodeId,
    to: NodeId,
    msg: Msg,
    actual: Option<(Slot, Option<Slot>)>,
}

#[derive(Clone, Copy, Debug)]
pub struct SentPrepare {
    pub sender: NodeId,
    pub owner: NodeId,
    pub from: Slot,
    pub to: Slot,
    pub ballot: Ballot,
}

pub fn entry(id: EntryId) -> Entry {
    let noise = Rng::new(u64::from(id.origin) << 32 | id.seq).below(100);
    Entry {
        id,
        // rises and falls along the log, so that t_eff is not the stamp of the last entry
        ts_ms: 1_000 * id.incarnation + 10 * id.seq + noise,
        seed: 0,
        db: 0,
        kind: EntryKind::Cmd,
        mode: Mode::Quorum,
        keys: vec![Bytes::from(format!("k{}", id.origin))],
        cmds: vec![vec![
            Bytes::from_static(b"INCR"),
            Bytes::from(format!("k{}", id.origin)),
        ]],
        boundaries: Vec::new(),
        watch: Vec::new(),
        touches: Vec::new(),
    }
}

pub fn kind(m: &Msg) -> &'static str {
    match m {
        Msg::Propose { .. } => "propose",
        Msg::Accepted { .. } => "accepted",
        Msg::Heartbeat { .. } => "heartbeat",
        Msg::Nack { .. } => "nack",
        Msg::Prepare { .. } => "prepare",
        Msg::Promise { .. } => "promise",
        Msg::Accept { .. } => "accept",
        Msg::AcceptedRange { .. } => "accepted_range",
        Msg::Decide { .. } => "decide",
        Msg::Fetch { .. } => "fetch",
        Msg::Entries { .. } => "entries",
        Msg::Compacted { .. } => "compacted",
        Msg::Join { .. } => "join",
        Msg::JoinAck { .. } => "join_ack",
        Msg::Leave { .. } => "leave",
        Msg::LeaveRefused { .. } => "leave_refused",
        Msg::Leaving => "leaving",
        Msg::BaseReq => "base_req",
        Msg::Base(_) => "base",
    }
}

fn roundtrip<T: serde::Serialize + serde::de::DeserializeOwned>(v: &T) -> T {
    let bytes = postcard::to_allocvec(v).expect("encode");
    postcard::from_bytes(&bytes).expect("decode")
}

impl Sim {
    pub fn new(seed: u64, mut cfgs: Vec<CoreConfig>) -> Sim {
        cfgs.sort_by_key(|cfg| cfg.me);
        for cfg in &mut cfgs {
            cfg.uid = u64::from(cfg.me) + 1;
            cfg.pair_first = true;
        }
        let mut claims = ahead::Claims::new(seed);
        cfgs.iter_mut().for_each(|cfg| claims.draw(cfg));
        let mut ledger = Ledger::new(cfgs.iter().map(|c| c.me).collect());
        ledger.owners = cfgs[0].base.current.owners().map(|m| m.id).collect();
        let nodes = cfgs
            .iter()
            .map(|c| Node::new(Core::new(c.clone())))
            .collect();
        let mut sim = Sim {
            seed,
            claims,
            trace: std::env::var_os("VR_SIM_TRACE").is_some(),
            now: 0,
            rng: Rng::new(seed),
            cfgs,
            nodes,
            faults: Faults {
                min_delay: 1,
                max_delay: 1,
                ..Faults::default()
            },
            cut: BTreeSet::new(),
            unopened: BTreeSet::new(),
            lost: None,
            slow: BTreeMap::new(),
            links: Links::default(),
            hold_entries: BTreeSet::new(),
            base_requests: BTreeMap::new(),
            lineage: None,
            prepared: None,
            tick_every: 5,
            lazy_sync_ms: Some(100),
            merge_drains: false,
            rotate_logs: false,
            hold_ms: 0,
            held_installs: BTreeSet::new(),
            next_tick: 0,
            net: BTreeMap::new(),
            link_last: BTreeMap::new(),
            net_seq: 0,
            messages: 0,
            stalls: 0,
            arrivals: stall::Arrivals::default(),
            crashes: 0,
            gone: BTreeSet::new(),
            stops: 0,
            kinds: BTreeMap::new(),
            reproposals: 0,
            views: Vec::new(),
            cuts: 0,
            installs: 0,
            seen: BTreeMap::new(),
            replied: BTreeSet::new(),
            covered: None,
            second: BTreeMap::new(),
            held_at: None,
            adopts: 0,
            needs: 0,
            woken: 0,
            ledger,
            right_files: vec![BaseFile::EMPTY],
            unknown: BTreeSet::new(),
            proposed: BTreeMap::new(),
            rejected: BTreeSet::new(),
            chosen: BTreeMap::new(),
            delivered_at: BTreeMap::new(),
            chosen_at: BTreeMap::new(),
            redelivery: None,
        };
        for a in 0..sim.n() as NodeId {
            for b in (0..sim.n() as NodeId).filter(|b| *b != a) {
                sim.hello(a, b);
            }
        }
        // the links are open from the start: nothing of a new one is sent
        for core in sim.nodes.iter_mut().filter_map(|n| n.core.as_mut()) {
            core.drain();
        }
        sim
    }

    /// node x sees a new link to node y, with the life that the log of y shows. false: it does not take it
    fn hello(&mut self, x: NodeId, y: NodeId) -> bool {
        self.note_closed(x);
        let cfg = &self.cfgs[y as usize];
        let wal = &self.nodes[y as usize].wal;
        let core = self.nodes[y as usize].core.as_ref();
        let life = Life {
            uid: cfg.uid,
            joined: wal.iter().any(|r| matches!(r, WalRecord::Joined { .. })),
            born: wal.contains(&WalRecord::Born),
            first: core.and_then(|core| core.life().first),
            lineage: cfg.lineage,
        };
        if let Some(core) = self.nodes[x as usize].core.as_mut() {
            let verdict = core.on_hello(self.now, cfg.me, life);
            match verdict {
                Ok(()) => {
                    self.nodes[x as usize]
                        .monitor
                        .accept_hello(self.now, cfg.me);
                    if !life.joined {
                        self.arrivals.said_hello(self.now, y, x);
                    }
                }
                Err(Refusal::OtherTable { .. } | Refusal::UnknownId) => {
                    self.unopened.insert((x.min(y), x.max(y)));
                    return false;
                }
                Err(reason) => panic!("hello from {y} to {x} in a single life: {reason}"),
            }
        }
        true
    }

    pub fn start_candidate(&mut self, uid: u64) -> NodeId {
        let id = self.n() as NodeId;
        let mut cfg = CoreConfig {
            fsync: self.cfgs[0].fsync,
            arbiter_log_bytes: self.cfgs[0].arbiter_log_bytes,
            lead_override: self.cfgs[0].lead_override,
            link_bytes: self.cfgs[0].link_bytes,
            pair_first: true,
            ..CoreConfig::candidate(id, uid)
        };
        self.claims.draw(&mut cfg);
        self.ledger.add_endpoint(id);
        self.nodes.push(Node {
            knows: BTreeSet::new(),
            ..Node::new(Core::new(cfg.clone()))
        });
        self.cfgs.push(cfg);
        self.unopened.extend((0..id).map(|peer| (peer, id)));
        self.arrivals.born(id, self.now);
        self.starts(id);
        id
    }

    pub fn cluster(seed: u64, size: u8, f: impl Fn(&mut CoreConfig)) -> Sim {
        let n = nodes(size);
        let cfgs = (0..n)
            .map(|me| {
                let mut c = CoreConfig::new(NodeId::from(me), n);
                c.base = first_table(size, seed);
                f(&mut c);
                c
            })
            .collect();
        Sim::new(seed, cfgs)
    }

    pub fn n(&self) -> usize {
        self.nodes.len()
    }

    pub fn core(&self, i: NodeId) -> &Core {
        self.nodes[i as usize].core.as_ref().expect("node up")
    }

    // network endpoints are positions; messages and entry ids carry the genesis member ids
    fn index(&self, id: NodeId) -> usize {
        self.endpoint(id).expect("member")
    }

    fn endpoint(&self, id: NodeId) -> Option<usize> {
        if self.cfgs.get(id as usize).is_some_and(|c| c.me == id) {
            Some(id as usize)
        } else {
            self.cfgs.iter().position(|c| c.me == id)
        }
    }

    /// the oldest state whose ring a node can still need after a loss of power
    pub fn oldest_needed(&self, i: NodeId) -> u32 {
        let told = self.nodes[i as usize].monitor.told;
        changes::table_at(&self.history().states, told)
            .current
            .epoch
    }

    pub fn is_up(&self, i: NodeId) -> bool {
        self.nodes[i as usize].core.is_some()
    }

    pub fn propose(&mut self, i: NodeId) -> Option<EntryId> {
        let now = self.now;
        let node = &mut self.nodes[i as usize];
        node.core.as_ref()?;
        node.seq += 1;
        let id = EntryId {
            origin: self.cfgs[i as usize].me,
            incarnation: node.incarnation,
            seq: node.seq,
        };
        let can_wait = self.cfgs[i as usize].lead_override.is_none()
            || node
                .monitor
                .has_lease(&self.cfgs[i as usize], &self.ledger, now);
        node.waiting.insert(id);
        let full = self.full(i, true).1;
        let core = self.nodes[i as usize].core.as_mut()?;
        core.propose(now, entry(id));
        self.process(i);
        // the refusal of a node that stands leaves with its turn
        let node = &self.nodes[i as usize];
        let refused = |o: &Output| matches!(o, Output::ProposeRejected { id: r, .. } if *r == id);
        assert!(
            can_wait || !node.waiting.contains(&id) || node.held.iter().any(refused),
            "R8: {id:?} arrived without a lease and got no answer"
        );
        assert!(
            !full || !self.is_up(i) || self.rejected.contains(&id) || node.held.iter().any(refused),
            "{i} takes {id:?}, and the log of the arbiter is full"
        );
        Some(id)
    }

    /// crash immediately: everything not yet persisted is lost; the disk may hold a prefix of
    /// the unsynced records
    pub fn crash(&mut self, i: NodeId, down_ms: u64) {
        // the never walks crash only the process. the system keeps the written tail
        if self.ledger.history.is_some() && !self.cfgs[i as usize].fsync {
            self.sync_tail(i);
        }
        let keep = self.rng.below(self.nodes[i as usize].tail.len() as u64 + 1) as usize;
        self.nodes[i as usize].tail.truncate(keep);
        self.sync_tail(i);
        self.power_loss(i, down_ms);
    }

    /// a planned stop. what the node has to say leaves, then `Leaving` on each link as its last word, and its
    /// log is whole. own slots can still be open, as in a stop that is forced
    pub fn stop(&mut self, i: NodeId, down_ms: u64) {
        if !self.is_up(i) || self.stands(i) {
            return;
        }
        // it can end in an armed crash
        self.process(i);
        if !self.is_up(i) {
            return;
        }
        self.sync_tail(i);
        for peer in (0..self.n() as NodeId).filter(|p| *p != i) {
            self.send(i, peer, Msg::Leaving);
        }
        self.stops += 1;
        self.power_loss(i, down_ms);
    }

    /// crash and lose every unsynced record
    pub fn power_loss(&mut self, i: NodeId, down_ms: u64) {
        if self.rotate_logs {
            let node = &self.nodes[i as usize];
            // a separate restart at the never-mode power boundary. losing votes here must not
            // supply a vote or a second failure to the cluster ledger of the always-mode walk.
            self.recover_segments(i, node.structural_sync);
        }
        self.check_memory(i);
        self.crashes += 1;
        self.ledger.forget(i);
        let node = &mut self.nodes[i as usize];
        node.own_known = None;
        if !node.tail.is_empty() {
            *self.seen.entry("unsynced records lost").or_default() += 1;
        }
        node.tail.clear();
        node.tail_decided.clear();
        node.held.clear();
        node.stall = None;
        node.core = None;
        node.crash_armed = false;
        node.power_armed = false;
        node.need = None;
        node.own.clear();
        node.waiting.clear();
        node.down_until = self.now.saturating_add(down_ms);
    }

    /// node i crashes, and its log is lost with it
    pub fn lose(&mut self, i: NodeId) {
        self.crash(i, u64::MAX);
        self.gone.insert(i);
        if let Some(r) = &mut self.redelivery {
            r.nodes.retain(|&n| n != i);
        }
    }

    /// another process with an empty log takes the place of learner i, which stopped before its promotion
    pub fn empty_learner(&mut self, i: NodeId, uid: u64) {
        let members = &self.history().last().members;
        let me = self.cfgs[i as usize].me;
        assert!(members.iter().any(|m| m.id == me && !m.voting));
        self.crash(i, u64::MAX);
        let node = &mut self.nodes[i as usize];
        let (incarnation, delivered) = (node.incarnation, std::mem::take(&mut node.delivered));
        *node = Node {
            core: None,
            incarnation,
            delivered,
            delivered_ids: std::mem::take(&mut node.delivered_ids),
            verdicts: std::mem::take(&mut node.verdicts),
            down_until: u64::MAX,
            ..Node::new(Core::new(self.cfgs[i as usize].clone()))
        };
        (self.cfgs[i as usize].uid, self.cfgs[i as usize].lineage) = (uid, None);
    }

    pub fn living(&self) -> Vec<NodeId> {
        let ids = 0..self.n() as NodeId;
        ids.filter(|i| !self.gone.contains(i)).collect()
    }

    /// of each node that is not lost, by its records and by the reports that came to it
    pub fn logs(&self) -> changes::Logs {
        let states = self.ledger.history.as_ref().map(|h| &h.states);
        let log = |i: NodeId| {
            let node = &self.nodes[i as usize];
            let told = |c: &CoreConfig| (c.me, node.monitor.durable_report(c.me, Some(c.uid)));
            let ring = states.zip(node.knows.last());
            let log = changes::Log {
                next: self.applied(i),
                base: node.base,
                ring: ring.map_or(0, |(states, epoch)| states[*epoch as usize].ring),
                told: self.cfgs.iter().map(told).collect(),
                decided: node.durable.union(&node.tail_decided).copied().collect(),
            };
            (self.cfgs[i as usize].me, log)
        };
        self.living().into_iter().map(log).collect()
    }

    /// the arbiters that wait for the report of a lost master. they vote and deliver nothing
    pub fn waits(&self) -> Vec<NodeId> {
        let first = &self.cfgs[0].base.current;
        let state = self.ledger.history.as_ref().map_or(first, |h| h.last());
        let (living, logs) = (self.living().into_iter(), self.logs());
        let waits = |i: &NodeId| changes::waits(state, self.cfgs[*i as usize].me, &logs);
        living.filter(waits).collect()
    }

    fn can_go_on(&self) -> Vec<NodeId> {
        let waits = self.waits();
        let living = self.living().into_iter();
        living.filter(|i| !waits.contains(i)).collect()
    }

    fn recover_segments(&self, i: NodeId, end: usize) -> Core {
        let node = &self.nodes[i as usize];
        let cfg = &self.cfgs[i as usize];
        let full = Core::recover(cfg.clone(), None, node.wal[..end].iter().map(roundtrip));
        if node.segments.is_empty() {
            return full;
        }
        Segment::check(&node.segments, cfg, &node.wal[..end], &full)
    }

    pub fn rotate(&mut self, i: NodeId) {
        if !self.is_up(i) {
            return;
        }
        self.process(i);
        if !self.is_up(i) {
            return;
        }
        self.sync_log(i);
        let cfg = &self.cfgs[i as usize];
        let node = &mut self.nodes[i as usize];
        if node.segments.is_empty() {
            node.segments.push(Segment {
                seq: 0,
                start: 0,
                group: group_frames(Core::new(cfg.clone()).checkpoint()),
            });
        }
        let seq = node.segments.last().unwrap().seq + 1;
        let end = node.wal.len();
        let group = node.core.as_ref().unwrap().checkpoint();
        let full = Core::recover(cfg.clone(), None, node.wal.iter().cloned());
        assert_eq!(
            group,
            full.checkpoint(),
            "LL3 at rotation of node {i}, segment {seq}"
        );
        let frames = group_frames(group);
        read_group(seq, cfg, frames.clone()).unwrap();
        node.segments.push(Segment {
            seq,
            start: end,
            group: frames,
        });
        // before and after rename the oldest group and its entire tail are identical.
        // each unlink below changes that input and needs its own comparison.
        Segment::check(&node.segments, cfg, &node.wal, &full);
        self.remove_segments(i, Some(full));
    }

    fn remove_segments(&mut self, i: NodeId, full: Option<Core>) {
        let node = &self.nodes[i as usize];
        let holds = node.segments.windows(2).map(|pair| {
            let decided = node.wal[pair[0].start..pair[1].start]
                .iter()
                .filter_map(|rec| match rec {
                    WalRecord::Decided { values } => values.iter().map(|(s, _)| *s).max(),
                    WalRecord::Noops { to, .. } => to.checked_sub(1),
                    _ => None,
                })
                .max();
            hold(decided, &pair[1].names())
        });
        let count = removable_segments(holds, node.base);
        if count == 0 {
            return;
        }
        let cfg = &self.cfgs[i as usize];
        let full =
            full.unwrap_or_else(|| Core::recover(cfg.clone(), None, node.wal.iter().cloned()));
        let node = &mut self.nodes[i as usize];
        for _ in 0..count {
            node.segments.remove(0);
            // each unlink and directory sync can be the last before a power failure.
            Segment::check(&node.segments, cfg, &node.wal, &full);
        }
    }

    /// file syncs required under both fsync policies.
    fn sync_log(&mut self, i: NodeId) {
        let tail = !self.nodes[i as usize].tail.is_empty();
        let tells = self.tells_disk();
        self.sync_tail(i);
        let node = &mut self.nodes[i as usize];
        // the core hears of this sync at its next idle one
        node.unsaid |= tail && tells;
        node.structural_sync = node.wal.len();
    }

    /// a flush request at the recovered cursor, immediately followed by a power failure.
    pub fn check_flush(&mut self, i: NodeId) {
        if !self.is_up(i) {
            return;
        }
        self.process(i);
        if !self.is_up(i) {
            return;
        }
        let cursor = self.core(i).cursor();
        self.sync_log(i);
        let node = &self.nodes[i as usize];
        assert!(
            self.recover_segments(i, node.structural_sync).cursor() >= cursor,
            "never-mode flush cursor {cursor}, node {i}"
        );
        if node.structural_sync != node.wal.len() {
            assert!(
                self.recover_segments(i, node.wal.len()).cursor() >= cursor,
                "always-mode flush cursor {cursor}, node {i}"
            );
        }
    }

    pub fn restart(&mut self, i: NodeId) {
        if self.is_up(i) || self.gone.contains(&i) {
            return;
        }
        self.claims.draw(&mut self.cfgs[i as usize]);
        let mut core = self.recover_segments(i, self.nodes[i as usize].wal.len());
        let tells = self.tells_disk();
        let node = &mut self.nodes[i as usize];
        core.restore_birth(node.peers.iter().cloned());
        if let Some(next) = node.own_next
            && next < node.reserved
        {
            node.uncertain = Some((next, node.reserved));
        }
        node.monitor.restart(&node.wal, &self.ledger);
        node.answer = None;
        node.leaving = false;
        // it begins with the table at its base
        node.announced = self.ledger.history.as_ref().map_or(0, |history| {
            changes::table_at(&history.states, node.base).newest().epoch
        });
        node.retired.clear();
        node.linked.clear();
        node.knows = if self.cfgs[i as usize].base.current.members.is_empty() {
            BTreeSet::new()
        } else {
            BTreeSet::from([0])
        };
        for record in &node.wal {
            changes::learns(&mut node.knows, record);
        }
        node.epoch = node
            .wal
            .iter()
            .rev()
            .find_map(|r| match r {
                WalRecord::Epoch(s) => Some(s.epoch),
                WalRecord::Base { .. } => Some(brought(r)?.newest().epoch),
                _ => None,
            })
            .unwrap_or(0);
        node.core = Some(core);
        (node.unsaid, node.tail_since) = (tells, self.now);
        node.fresh.clear();
        (node.fresh_from, node.due) = (node.base, node.base);
        node.incarnation += 1;
        node.seq = 0;
        node.down_until = 0;
        self.arrivals.born(i, self.now);
        self.nodes[i as usize].start = None;
        self.process(i);
        self.started(i);
        self.starts(i);
        for p in 0..self.n() as NodeId {
            if p != i {
                self.reset_link(i, p);
            }
        }
    }

    /// the target of its start, on the walks in which the ring changes
    fn starts(&mut self, i: NodeId) {
        let own = self.is_witness(i, self.applied(i));
        let node = &mut self.nodes[i as usize];
        node.beats.clear();
        let last = self.chosen_at.last_key_value().map(|(slot, _)| *slot);
        let answered = self.lineage.zip(last).into_iter().collect();
        node.start = (node.core.as_ref())
            .filter(|_| self.ledger.history.is_some())
            .map(|core| targets::Target::new(self.cfgs[i as usize].me, core, own, answered));
    }

    /// whether node i could serve now for the first time since its start. an arbiter serves nobody
    fn check_start(&mut self, i: NodeId) {
        if self.arbiter(i) {
            self.nodes[i as usize].start = None;
            return;
        }
        if self.nodes[i as usize].start.is_none() {
            return;
        }
        let (applied, me) = (self.applied(i), self.cfgs[i as usize].me);
        let own = self.is_witness(i, applied);
        let node = &mut self.nodes[i as usize];
        let (Some(start), Some(core)) = (&mut node.start, &node.core) else {
            return;
        };
        if !node.held.is_empty() || !start.reached(core, own, applied) {
            return;
        }
        let history = self.ledger.history.as_ref().expect("a start has one");
        let votes = changes::voters(history.at(core.cursor())).any(|m| m.id == me);
        if votes && node.monitor.gives_votes().is_some() && core.has_quorum(self.now) {
            for (what, n) in start.counts(targets::STARTS, core) {
                *self.seen.entry(what).or_default() += n as u64;
            }
            node.start = None;
        }
    }

    /// whether node i, which has all below `next`, is a witness by its log
    fn is_witness(&self, i: NodeId, next: Slot) -> bool {
        let node = &self.nodes[i as usize];
        let accepted = || targets::last_accept(node.wal.iter());
        targets::is_witness(node.monitor.fence, next, accepted)
    }

    /// since its start it could not serve yet
    pub fn starts_still(&self, i: NodeId) -> bool {
        self.nodes[i as usize].start.is_some()
    }

    /// the first slot that the store of node i has not applied
    pub fn applied(&self, i: NodeId) -> Slot {
        let node = &self.nodes[i as usize];
        node.fresh_from + node.fresh.len() as Slot
    }

    /// the right base file of a slot: what the ledger says about the slots below it
    pub fn right_file(&mut self, next: Slot) -> BaseFile {
        while self.right_files.len() <= next as usize {
            let last = self.right_files[self.right_files.len() - 1];
            let value = &self.ledger.decided[&last.next];
            self.right_files.push(last.after(value));
        }
        self.right_files[next as usize]
    }

    pub fn arbiter(&self, i: NodeId) -> bool {
        membership::is_arbiter(&self.cfgs[i as usize], &self.ledger)
    }

    /// whether the cores hear of a sync: where the members change, and beside an arbiter, whose base rests on it
    fn tells_disk(&self) -> bool {
        self.ledger.history.is_some() || (0..self.n() as NodeId).any(|i| self.arbiter(i))
    }

    /// the slot below which its disk has all. with `fsync` = never a crash keeps what is written
    pub fn on_disk(&self, i: NodeId) -> Slot {
        let node = &self.nodes[i as usize];
        let never = self.ledger.history.is_some() && !self.cfgs[i as usize].fsync;
        let held = |s: &Slot| node.durable.contains(s) || never && node.tail_decided.contains(s);
        let mut slots = node.base..;
        slots.find(|s| !held(s)).expect("a log has an end")
    }

    /// an arbiter cuts its log by what it has heard. the record of the new base is held against the disks
    fn cut_arbiter(&mut self, i: NodeId) {
        let Some(core) = &mut self.nodes[i as usize].core else {
            return;
        };
        let old = core.base();
        core.trim_arbiter();
        if core.base() == old {
            return;
        }
        *self.seen.entry("cuts of an arbiter").or_default() += 1;
        self.process(i);
        self.started(i);
        if self.rotate_logs && self.is_up(i) {
            self.remove_segments(i, None);
        }
    }

    /// what each arbiter does with each tick. the cut comes less often, or no log would ever be long
    fn tend_arbiter(&mut self, i: NodeId) {
        if !self.is_up(i) || !self.arbiter(i) {
            return;
        }
        let core = self.core(i);
        if let Some(bytes) = core.retained_bytes() {
            assert_eq!(bytes, core.count_retained(), "the counter of arbiter {i}");
        }
        if self.now % 100 < self.tick_every {
            self.cut_arbiter(i);
        }
    }

    fn times(&self) -> (u64, u64) {
        (self.now, self.tick_every)
    }

    fn states(&self) -> Vec<ConfigState> {
        let first = || vec![self.cfgs[0].first_state()];
        let history = self.ledger.history.as_ref();
        history.map_or_else(first, |h| h.states.clone())
    }

    /// section 12, the base of an arbiter: an answered write can rest on its vote and on that of one master alone. so before it
    /// drops a slot, each master of each open ring has all up to there on its disk, and so has a new one that is
    /// near. one that never had a vote asks those that it hears
    fn check_cut(&self, i: NodeId, base: Slot) {
        let (cfg, monitor) = (&self.cfgs[i as usize], &self.nodes[i as usize].monitor);
        assert!(
            self.on_disk(i) >= base,
            "arbiter {i} has not all below {base}"
        );
        let whole = |id, end| self.on_disk(self.index(id) as NodeId) >= end;
        let rings = changes::open_rings(&self.states(), monitor.cursor, whole);
        let voted = rings
            .iter()
            .any(|ring| ring.voters().any(|m| m.id == cfg.me));
        for ring in &rings {
            for master in ring.members.iter().filter(|m| m.kind == Kind::Data) {
                let Some(j) = self.endpoint(master.id) else {
                    assert!(!master.voting, "voter {} without a process", master.id);
                    continue;
                };
                let word = monitor.word(cfg, self.times(), master.id);
                let word = word.filter(|w| w.heard.0 && w.uid == self.cfgs[j].uid);
                let counts =
                    changes::counts(master, voted, word.as_ref(), monitor.cursor, ring.lead);
                assert!(
                    !counts || self.on_disk(j as NodeId) >= base,
                    "arbiter {i} forgets its votes below {base}, and {j} has not all, in ring {}",
                    ring.ring
                );
            }
        }
    }

    /// whether a report came to node i that this master has all below the slot: its own word, or one that a voter of these
    /// states passes on, each of the wal that a state or the birth names. certainly, or perhaps
    pub fn reported(
        &self,
        i: NodeId,
        states: &[ConfigState],
        (id, at): (NodeId, Slot),
        certain: bool,
    ) -> bool {
        let (cfg, monitor) = (&self.cfgs[i as usize], &self.nodes[i as usize].monitor);
        let named = |id| {
            let mut members = states.iter().flat_map(|state| &state.members);
            let uid = members.find(|m| m.id == id).and_then(|m| m.uid);
            uid.unwrap_or(self.cfgs[self.index(id)].uid)
        };
        let voters = states.iter().flat_map(ConfigState::voters);
        let words = voters.filter_map(|m| {
            let word = monitor.word(cfg, self.times(), m.id)?;
            (word.is_heard(certain) && word.uid == named(m.id)).then_some(word)
        });
        changes::reported(monitor.said(id), words, (id, at), |uid| uid == named(id))
    }

    /// whom node i has asked for its table, and whom before its own table was faster
    pub fn asked(&self, i: NodeId) -> [Option<NodeId>; 2] {
        let monitor = &self.nodes[i as usize].monitor;
        [monitor.asked, monitor.settled]
    }

    /// the newest state that arbiter i has in hand with this answer: that of the answer, of one before it, or of its own table.
    /// behind it stands the state before, when it is still in force there: a voter that leaves is a witness until its ring ends
    fn deciding(&self, i: NodeId, answer: &Base) -> Vec<ConfigState> {
        let monitor = &self.nodes[i as usize].monitor;
        let own = self.table_at(i, monitor.cursor);
        let (told, members) = monitor.kept(&answer.now);
        let known = own.newest().epoch.max(told) as usize;
        let mut states = self.states()[known.saturating_sub(1)..=known].to_vec();
        states.reverse();
        let open = |before: &ConfigState| match own.newest().epoch as usize == known {
            true => own.pending.is_some(),
            false => before.voters().all(|m| members.contains(&m.id)),
        };
        if !states.get(1).is_some_and(open) {
            states.truncate(1);
        }
        states
    }

    /// the base of this answer, when arbiter i waits for it, is certainly below the base of each master in its view, hears one of
    /// those that the answer names, and has the report of each of them. it has to jump now: a report that is lost later is no excuse
    pub fn has_to_jump(&mut self, i: NodeId, from: NodeId, answer: &Base) -> Option<Slot> {
        let (cfg, monitor) = (&self.cfgs[i as usize], &self.nodes[i as usize].monitor);
        let (at, states) = (answer.log.at, self.deciding(i, answer));
        let now = &states[0];
        let above = |base| base > monitor.cursor;
        // it needs a table, and has to know that it is an arbiter: by that table, or by an answer before this one
        let mut disk = self.nodes[i as usize].wal.iter().filter_map(brought);
        let table = !cfg.base.current.members.is_empty() || disk.next().is_some();
        let own = self.table_at(i, monitor.cursor);
        let named = own.newest().members.iter().any(|m| m.id == cfg.me);
        let knows = table && (named || monitor.reported.1.contains(&cfg.me));
        let settled = monitor.settled == Some(from);
        if !(settled || monitor.asked == Some(from)) || !self.arbiter(i) || !knows || !above(at) {
            return None;
        }
        let behind = now
            .owners()
            .all(|m| match monitor.word(cfg, self.times(), m.id) {
                Some(word) if word.is_heard(true) => above(word.beat.base),
                // one that may be in the view, and its base is not known. after a start each one is there for a while
                _ => {
                    self.arrivals.age(i, self.now) > cfg.suspect_ms
                        && monitor.is_silent(cfg, self.times(), m.id)
                }
            });
        let told = |m: &changes::Member| self.reported(i, &states, (m.id, at), true);
        if !behind || !now.owners().all(told) {
            return None;
        }
        let hears = |m: &changes::Member| {
            let word = monitor.word(cfg, self.times(), m.id);
            word.is_some_and(|w| w.is_heard(true))
        };
        let excuse = match now.owners().any(hears) {
            false => NOBODY_TO_ASK,
            true if settled => SETTLED,
            true => return Some(at),
        };
        *self.seen.entry(excuse).or_default() += 1;
        None
    }

    /// section 12, the jump of an arbiter: the base is that of the answer that it waited for. a report of each master of the
    /// newest state that it has in hand came to it, and the report is true
    fn check_jump(&mut self, i: NodeId, base: Slot) {
        let answer = self.nodes[i as usize].answer.take();
        let answer = answer.expect("no jump without an answer");
        assert_eq!(
            answer.log.at, base,
            "arbiter {i} jumps to no base of an answer"
        );
        let (states, now) = (self.states(), answer.now.newest());
        assert_eq!(*now, states[now.epoch as usize]);
        // an answer can come from a node that is behind, and know less than one before it
        let states = self.deciding(i, &answer);
        for master in states[0].owners() {
            let j = self.index(master.id);
            assert!(
                self.reported(i, &states, (master.id, base), false),
                "arbiter {i} jumps to {base}, and no report says that {j} has all below"
            );
            let other = master.uid.is_some_and(|uid| uid != self.cfgs[j].uid);
            assert!(
                other || self.on_disk(j as NodeId) >= base,
                "arbiter {i} jumps to {base}, and {j} has not all below"
            );
        }
    }

    /// a full log of the arbiter, by the words that came to node i (Monitor::full). what leaves with the old turn of a stall is
    /// said of the time when that turn began
    pub fn full(&self, i: NodeId, certain: bool) -> (bool, bool) {
        let node = &self.nodes[i as usize];
        let table = self.table_at(i, node.monitor.cursor);
        let (now, tick) = self.times();
        let now = node.old_turn.filter(|_| !certain).unwrap_or(now);
        let cfg = &self.cfgs[i as usize];
        node.monitor.full(cfg, (now, tick), &table, certain)
    }

    /// section 12, the limit of an arbiter: a voter repeats the word of the arbiter itself and no other one, and only such a word
    /// lets a master refuse a write. `before` and now: what it had certainly heard, by its table then and now
    fn check_full(&self, i: NodeId, before: (bool, bool), out: &Output) {
        let now = self.full(i, true);
        match out {
            Output::Send {
                msg: Msg::Heartbeat(beat),
                ..
            } => {
                let table = self.table_at(i, self.nodes[i as usize].monitor.cursor);
                let me = self.cfgs[i as usize].me;
                let (arbiter, mut voters) = (self.arbiter(i), table.newest().voters());
                let right = match beat.hold {
                    Hold::None => arbiter || !(before.0 && now.0),
                    Hold::Arbiter => arbiter && voters.any(|m| m.id == me),
                    Hold::Seen => !arbiter && self.full(i, false).0,
                };
                assert!(right, "{i} says {:?} of a full log", beat.hold);
            }
            Output::ProposeRejected {
                reason: valkeyraft_core::RejectReason::LogFull(_),
                ..
            } => assert!(self.full(i, false).1, "{i} refuses without a word"),
            _ => {}
        }
    }

    /// section 12, the answer to a promotion: node i would give it now for the first time, and it is right
    fn check_reply(&mut self, i: NodeId) {
        let Some(history) = &self.ledger.history else {
            return;
        };
        let waits = |m: &&changes::Member| m.uid.is_some_and(|uid| !self.replied.contains(&uid));
        if history.last().voters().all(|m| !waits(&m)) || !self.is_up(i) || self.stands(i) {
            return;
        }
        let (cfg, monitor) = (&self.cfgs[i as usize], &self.nodes[i as usize].monitor);
        let table = changes::table_at(&history.states, monitor.cursor);
        // the origin is a master
        if table.newest().owners().all(|m| m.id != cfg.me) {
            return;
        }
        let word = |id| monitor.word(cfg, self.times(), id);
        let named = changes::with_wals(table.clone(), |id| wal_of(&self.cfgs, id));
        let mut replied = Vec::new();
        for new in table.newest().voters().filter(waits) {
            if self.core(i).promote_covered(new.id).is_err() {
                continue;
            }
            let uid = new.uid.expect("it waits");
            let (_, state) = history.promotion(new.id, uid).expect("a voter");
            let own = (cfg.me, monitor.cursor, state.start);
            let said = |id| monitor.said(id);
            for (of, at) in changes::judge_reply(&named, own, word, said, new.id) {
                assert!(
                    self.on_disk(self.index(of) as NodeId) >= at,
                    "8.3: {i} answers for {}, and {of} has not all below {at}",
                    new.id
                );
            }
            let on_disk = |id| self.on_disk(self.index(id) as NodeId);
            assert!(
                changes::bears_a_loss(table.newest(), (cfg.me, state.start), on_disk),
                "8.3: {i} answers for {}, and nobody else has all below {}",
                new.id,
                state.start
            );
            replied.push(uid);
        }
        *self.seen.entry("promotions answered").or_default() += replied.len() as u64;
        self.replied.extend(replied);
    }

    /// section 12: node i would give `+OK` without a warning now for the change that made the newest state, beside an arbiter
    pub fn gives_no_warning(&self, i: NodeId) -> bool {
        let last = self.history().last();
        let mut arbiters = last.voters().filter(|m| m.kind == Kind::Arbiter);
        let Some(arbiter) = arbiters.next().filter(|_| last.epoch > 0) else {
            return false;
        };
        if !self.is_up(i) || self.stands(i) || last.owners().all(|m| m.id != i) {
            return false;
        }
        let monitor = &self.nodes[i as usize].monitor;
        let word = monitor.word(&self.cfgs[i as usize], self.times(), arbiter.id);
        let core = self.core(i);
        word.is_some_and(|w| w.is_heard(false) && w.beat.epoch >= last.epoch)
            && core.table() == (last, None)
            && core.uncovered().is_none()
    }

    /// the first such answer of node i, and it is right
    fn check_covered(&mut self, i: NodeId) {
        let Some(history) = &self.ledger.history else {
            return;
        };
        let last = history.last();
        let known = self.covered.as_ref().filter(|c| c.epoch == last.epoch);
        if known.is_some_and(|c| c.by.contains(&i)) || !self.gives_no_warning(i) {
            return;
        }
        let start = last.ring_start;
        let on_disk = |id| self.on_disk(self.index(id) as NodeId);
        // a ring of two bears no loss, whoever holds what
        let two = last.voters().count() == 2;
        assert!(
            two || changes::bears_a_loss(last, (i, start), on_disk),
            "8.3: {i} gives no warning, and nobody else has all below {start}"
        );
        let mut by = known.map(|c| c.by.clone()).unwrap_or_default();
        by.push(i);
        self.covered = Some(Covered {
            epoch: last.epoch,
            by,
            gone: self.gone.clone(),
        });
        *self.seen.entry("answers without a warning").or_default() += 1;
    }

    /// probe rollout says yes at node i only while another voter has all below the start of the ring at the cursor
    fn check_only_log(&mut self, i: NodeId) {
        let Some(history) = &self.ledger.history else {
            return;
        };
        if !self.is_up(i) || self.stands(i) {
            return;
        }
        let ring = history.at(self.core(i).cursor());
        let known = self.second.get(&i) == Some(&ring.ring_start);
        // the loss of a voter that is alone ends the cluster in any case
        if known
            || ring.voters().count() == 1
            || ring.voters().all(|m| m.id != i)
            || self.core(i).only_log()
        {
            return;
        }
        let mut others = ring.voters().map(|m| m.id).filter(|id| *id != i);
        let at = ring.ring_start;
        assert!(
            others.any(|id| self.on_disk(self.index(id) as NodeId) >= at),
            "8.3: {i} says that another one has all below {at}"
        );
        self.second.insert(i, at);
        *self.seen.entry("second logs told").or_default() += 1;
    }

    /// an answer said that the newest ring bears the loss of any one voter, and no more than one was lost since. a ring of two
    /// bears none
    pub fn was_covered(&self) -> bool {
        let last = self.history().last();
        let lost = last.voters().filter(|m| self.gone.contains(&m.id));
        let covered = self.covered.as_ref().filter(|c| c.epoch == last.epoch);
        last.voters().count() > 2
            && covered.is_some_and(|c| lost.filter(|m| !c.gone.contains(&m.id)).count() <= 1)
    }

    /// a node and its disk are lost at once, with all that is on its way to the others
    pub fn lose_whole(&mut self, i: NodeId) {
        self.lose(i);
        for other in (0..self.n() as NodeId).filter(|id| *id != i) {
            self.reset_link(i, other);
        }
    }

    /// two holders: what a master of the newest ring has not on its disk is in the log of the arbiter, or the last vote of
    /// the master for that slot is the chosen value. so the loss of one log loses no write. a new voter is no holder before the answer to its
    /// promotion. a synced disk only grows, and what was chosen stays so. so a new loss needs a higher base, another
    /// ring or an answer, and it is judged when one of these comes, not at each step
    pub fn check_holders(&mut self) {
        let history = self.ledger.history.as_ref();
        let owner = |slot| match history {
            Some(history) => history.owner(slot),
            None => changes::owner_in(&self.cfgs[0].first_state(), slot),
        };
        let newest = self.ledger.history.as_ref().map(|h| h.last());
        let newest = newest.unwrap_or(&self.cfgs[0].base.current);
        let holder = |m: &&changes::Member| m.uid.is_none_or(|uid| self.replied.contains(&uid));
        let mut voters = newest.voters().filter(holder);
        let Some(arbiter) = voters.find(|m| m.kind == Kind::Arbiter) else {
            return;
        };
        let base = self.nodes[self.index(arbiter.id)].base;
        let at = Some((base, newest.epoch, self.replied.len()));
        if self.held_at == at {
            return;
        }
        for master in newest.owners().filter(holder) {
            let j = self.index(master.id);
            let node = &self.nodes[j];
            let mut chosen = self
                .ledger
                .decided
                .range(self.on_disk(j as NodeId).min(base)..base);
            let lost = chosen.find(|(slot, value)| {
                let vote = changes::vote_at(&node.wal, owner(**slot), **slot);
                !node.durable.contains(slot) && vote.as_ref() != Some(value)
            });
            let lost = lost.map(|(slot, _)| *slot);
            assert_eq!(
                lost, None,
                "neither {j} nor the arbiter, whose base is {base}, has this slot"
            );
        }
        self.held_at = at;
    }

    /// the store of a node with this base has a start (contract c9), and the core has the right t_eff
    /// and the right values from there on
    fn started(&mut self, i: NodeId) {
        if !self.is_up(i) {
            return;
        }
        if self.arbiter(i) {
            return self.check_base(i);
        }
        if let Some(below) = self.nodes[i as usize].base.checked_sub(1) {
            let core = self.nodes[i as usize].core.as_mut().expect("node up");
            core.on_local_applied(below);
        }
        let newest = self.kept(i).last().map(|f| f.next);
        let node = &mut self.nodes[i as usize];
        node.have = newest;
        node.core.as_mut().expect("node up").set_have(newest);
        assert!(
            node.files.is_sorted_by(|a, b| a.next < b.next),
            "node {i}: {:?}",
            node.files
        );
        // LL2: a durable file is never lost with the base that rests on it
        assert!(
            node.base == 0 || node.files.last().is_some_and(|f| f.next >= node.base),
            "node {i}: no file for base {}",
            node.base
        );
        self.check_base(i);
    }

    /// the t_eff at a base (10.1), and the values above it
    pub fn check_base(&mut self, i: NodeId) {
        let (base, cursor) = (self.core(i).base(), self.core(i).cursor());
        assert_eq!(base, self.nodes[i as usize].base, "node {i}: its wal");
        let below = self.right_file(base).t_eff;
        self.right_file(cursor);
        // c5: nothing is missing below slot 0
        let known = base == 0 || !self.arbiter(i);
        let core = self.core(i);
        assert_eq!(
            core.base_t_eff(),
            known.then_some(below),
            "node {i}: below {base}"
        );
        for slot in base..cursor {
            let right = self.right_files[slot as usize + 1].t_eff;
            let right = known.then_some(right);
            assert_eq!(core.t_eff_at(slot), right, "node {i}: slot {slot}");
        }
        assert_eq!(core.t_eff_at(cursor), None);
        assert_eq!(base.checked_sub(1).and_then(|s| core.t_eff_at(s)), None);
        assert!(
            core.decided(base).eq(self
                .ledger
                .decided
                .range(base..cursor)
                .map(|(s, v)| (*s, v)))
        );
    }

    /// the base files that count: a file above what the log reaches waits (contract c4)
    fn kept(&self, i: NodeId) -> Vec<BaseFile> {
        let applied = self.applied(i);
        let files = self.nodes[i as usize].files.iter();
        files.copied().filter(|f| f.next <= applied).collect()
    }

    /// node i writes a base file at its applied point and cuts its log (contract c8)
    pub fn take_base(&mut self, i: NodeId) {
        if self.is_up(i) {
            // the outputs in hand belong to the time before
            self.process(i);
        }
        let next = self.applied(i);
        if self.arbiter(i) {
            return self.cut_arbiter(i);
        }
        if !self.is_up(i) || self.kept(i).last().map_or(0, |f| f.next) >= next {
            return;
        }
        // the log below a file is durable before the file has its name
        self.sync_log(i);
        let file = self.dataset(i, next);
        self.keep(i, file);
    }

    fn dataset(&self, i: NodeId, next: Slot) -> BaseFile {
        let values = &self.nodes[i as usize].delivered[..next as usize];
        values.iter().fold(BaseFile::EMPTY, BaseFile::after)
    }

    /// a file at or below the applied point becomes a kept one. the two newest stay, and the log is
    /// cut to the older of them
    fn keep(&mut self, i: NodeId, file: BaseFile) {
        self.add_file(i, file);
        self.cut_by_files(i);
    }

    /// a file gets its name. one with the same slot is the same file (contract c4)
    pub fn add_file(&mut self, i: NodeId, file: BaseFile) {
        assert_eq!(file, self.right_file(file.next), "node {i}: base file");
        let files = &mut self.nodes[i as usize].files;
        files.retain(|f| f.next != file.next);
        files.push(file);
        files.sort_by_key(|f| f.next);
    }

    /// the kept files of node i have changed
    fn cut_by_files(&mut self, i: NodeId) {
        let kept = self.kept(i);
        if let Some(older) = kept.iter().rev().nth(1) {
            self.cut_to(i, *older);
        } else {
            self.started(i);
        }
    }

    fn cut_to(&mut self, i: NodeId, file: BaseFile) {
        self.cuts += u64::from(file.next > self.core(i).base());
        let node = &mut self.nodes[i as usize];
        node.files.retain(|f| f.next >= file.next);
        let core = node.core.as_mut().expect("node up");
        core.trim(file.next, Some(file.t_eff));
        self.process(i);
        self.started(i);
        if self.rotate_logs && self.is_up(i) {
            self.remove_segments(i, None);
        }
    }

    /// node i has one base file, at a slot that it applied, and its log begins there
    pub fn cut_log(&mut self, i: NodeId, next: Slot) {
        self.sync_tail(i);
        let file = self.dataset(i, next);
        self.nodes[i as usize].files = vec![file];
        self.cut_to(i, file);
    }

    /// node i takes over the newest base file of node from, if it lies at or below its applied point
    pub fn adopt(&mut self, i: NodeId, from: NodeId) {
        if self.is_up(i) {
            self.process(i);
        }
        if self.arbiter(i) || !self.reached(i, from) {
            return;
        }
        let Some(file) = self.kept(from).last().copied() else {
            return;
        };
        let node = &self.nodes[i as usize];
        let new = file.next > node.base && !node.files.iter().any(|f| f.next == file.next);
        if new && file.next <= self.applied(i) {
            self.adopts += 1;
            // learned records below it can still be lost, and then the file waits above the cursor
            self.keep(i, file);
        }
    }

    /// a file goes from one node to the other over a connection: both run, and each hears the other
    fn reached(&self, a: NodeId, b: NodeId) -> bool {
        self.connects(a, b) && !self.stands(a) && !self.stands(b)
    }

    /// a link needs no turn of the cores, so it opens also when one of them stands still
    fn connects(&self, a: NodeId, b: NodeId) -> bool {
        let up = a != b && self.is_up(a) && self.is_up(b);
        up && !self.cut.contains(&(a, b)) && !self.cut.contains(&(b, a))
    }

    /// node i gets a base file from the donor of contract c11, which takes one when it has none that
    /// helps
    fn fetch_base(&mut self, i: NodeId, donors: &[(NodeId, Slot)]) {
        let lowest = self.core(i).cursor() + 1;
        let named = donors
            .iter()
            .map(|(p, have)| (self.index(*p) as NodeId, *have))
            .filter(|(p, _)| self.reached(i, *p));
        let donor = named.min_by_key(|&(p, have)| (Reverse(have), p));
        let donor = donor.map(|(p, _)| p).or_else(|| {
            // the view can name a node that has not started yet
            let view = self.core(i).view().iter();
            let view = view.filter_map(|p| Some(self.endpoint(*p)? as NodeId));
            view.filter(|&p| self.reached(i, p) && !self.arbiter(p))
                .min_by_key(|&p| (Reverse(self.applied(p)), p))
        });
        let Some(donor) = donor else { return };
        if self.kept(donor).last().is_none_or(|f| f.next < lowest) {
            self.take_base(donor);
        }
        if self.reached(i, donor)
            && let Some(file) = self.kept(donor).last().copied()
            && file.next >= lowest
        {
            // the store of the donor and its core name one table
            let core = self.core(donor);
            if core.base() <= file.next {
                let table = core.config_at(file.next);
                assert_eq!(
                    table.newest().epoch,
                    self.table_at(i, file.next).newest().epoch
                );
            }
            self.install(i, file);
        }
    }

    /// contract c12 with a flush: the file has its name, then the core moves, and the dataset is that
    /// of the file once the Base record is durable
    pub fn install(&mut self, i: NodeId, file: BaseFile) {
        // the outputs in hand belong to the time before
        self.process(i);
        if !self.is_up(i) || file.next <= self.core(i).cursor() {
            return;
        }
        self.installs += 1;
        self.note_install(i, file.next);
        let now = self.now;
        let at = self.table_at(i, file.next);
        // the Install record syncs the log before the donor file gets its name.
        self.sync_log(i);
        self.add_file(i, file);
        let node = &mut self.nodes[i as usize];
        let fixed = (node.start.as_mut()).is_some_and(targets::Target::installs);
        *self.seen.entry(targets::INSTALLS).or_default() += u64::from(fixed);
        let core = node.core.as_mut().expect("node up");
        core.install(now, at, Some(file.t_eff));
        self.process(i);
        if let Node {
            core: Some(core),
            start: Some(start),
            ..
        } = &mut self.nodes[i as usize]
        {
            start.changed(core.table(), true);
        }
        self.started(i);
        if self.rotate_logs && self.is_up(i) {
            self.rotate(i);
        }
    }

    /// by the ledger, and never by a core
    fn table_at(&self, i: NodeId, at: Slot) -> ConfigBase {
        match &self.ledger.history {
            Some(history) => changes::table_at(&history.states, at),
            None => ConfigBase {
                at,
                current: self.cfgs[i as usize].first_state(),
                pending: None,
            },
        }
    }

    /// the Base record of an install is durable: the dataset is that of the file
    fn load(&mut self, i: NodeId, next: Slot) {
        let right = self.right_file(next);
        let arbiter = self.arbiter(i);
        let node = &mut self.nodes[i as usize];
        node.files.retain(|f| f.next >= next);
        assert_eq!(
            node.files.first(),
            (!arbiter).then_some(&right),
            "node {i}: base file {next}"
        );
        let passed = node.own.iter().filter(|(_, slot)| **slot < next);
        let lost = passed.filter(|(id, _)| !node.delivered_ids.contains(id));
        self.unknown.extend(lost.map(|(id, _)| *id));
        let missing = node.delivered.len() as Slot..next;
        if let Some(history) = &self.ledger.history {
            // the store can be further than the file
            let passed = history.verdicts.range(missing.start.min(next)..next);
            let passed = passed.map(|(slot, verdict)| (*slot, verdict.clone()));
            node.verdicts.extend(passed);
        }
        for value in missing.map(|slot| &self.ledger.decided[&slot]) {
            if let Value::Entry(e) = value {
                assert!(node.delivered_ids.insert(e.id), "{:?} twice", e.id);
            }
            node.delivered.push(value.clone());
        }
        node.fresh.clear();
        node.fresh_from = next;
    }

    fn empty_link(&mut self, a: NodeId, b: NodeId) {
        self.net
            .retain(|_, e| (e.from, e.to) != (a, b) && (e.from, e.to) != (b, a));
        self.links.empty(a, b);
    }

    fn can_open(&self, a: NodeId, b: NodeId) -> bool {
        self.connects(a, b)
            && [(a, b), (b, a)].into_iter().all(|(i, peer)| {
                if !self.cfgs[i as usize].base.current.members.is_empty() {
                    return true;
                }
                let (current, pending) = self.core(peer).table();
                // it can be a voter that has not retired
                pending.unwrap_or(current).members.iter().any(|m| m.id == i)
                    || self.nodes[peer as usize].linked.contains(&i)
                    // two new nodes: the first voters can all be gone, also when they have given a table without this peer
                    || self.core(peer).table_wait().is_some()
                    || self.core(peer).kind_of(peer).is_none() && self.nodes[i as usize].linked.contains(&peer)
            })
    }

    /// end the old stream, then exchange hellos only if a new stream can open
    pub fn reset_link(&mut self, a: NodeId, b: NodeId) {
        self.links.opened(a, b);
        self.empty_link(a, b);
        let mut opens = self.can_open(a, b);
        let pair = (a.min(b), a.max(b));
        if opens {
            self.unopened.remove(&pair);
        } else {
            self.unopened.insert(pair);
        }
        for (x, y) in [(a, b), (b, a)] {
            self.forget_waiting(x, y);
            if self.is_up(x) {
                let peer = self.cfgs[y as usize].me;
                let node = &mut self.nodes[x as usize];
                node.core.as_mut().unwrap().on_link_down(peer);
                node.monitor.reset_link(peer);
                opens = opens && self.hello(x, y);
                self.process(x);
            }
        }
        if opens {
            self.arrivals.opened(a, b);
        } else if self.is_up(a) {
            // the other one can have taken it
            let peer = self.cfgs[b as usize].me;
            let core = self.nodes[a as usize].core.as_mut();
            core.expect("node up").on_link_down(peer);
            self.process(a);
            self.empty_link(a, b);
        }
    }

    /// lift all cuts; every cut link reconnects
    pub fn clear_cut(&mut self) {
        let pairs: BTreeSet<(NodeId, NodeId)> = std::mem::take(&mut self.cut)
            .into_iter()
            .map(|(a, b)| (a.min(b), a.max(b)))
            .collect();
        for (a, b) in pairs {
            self.reset_link(a, b);
        }
    }

    /// entries that must be delivered everywhere: chosen ones, and non-rejected proposals of an
    /// origin process that is still running (a7: a crashed origin's unchosen entries may be lost)
    pub fn required(&self) -> Vec<EntryId> {
        let live = |id: &EntryId| {
            let origin = self.index(id.origin);
            !self.gone.contains(&(origin as NodeId))
                && id.incarnation == self.nodes[origin].incarnation
        };
        self.proposed
            .keys()
            .filter(|id| live(id) && !self.unknown.contains(id))
            .chain(self.chosen.keys())
            .filter(|id| !self.rejected.contains(id))
            .copied()
            .collect()
    }

    pub fn heal(&mut self) {
        self.clear_cut();
        self.held_installs.clear();
        self.faults = Faults {
            min_delay: 1,
            max_delay: 5,
            ..Faults::default()
        };
        for i in 0..self.n() as NodeId {
            self.nodes[i as usize].crash_armed = false;
            self.nodes[i as usize].power_armed = false;
            self.end_stall(i);
            self.restart(i);
        }
    }

    /// isolate the given group from the rest (both directions)
    pub fn partition(&mut self, group: &[NodeId]) {
        self.clear_cut();
        for a in 0..self.n() as NodeId {
            for b in 0..self.n() as NodeId {
                if a != b && group.contains(&a) != group.contains(&b) {
                    self.cut.insert((a, b));
                }
            }
        }
    }

    pub fn cut_pair(&mut self, a: NodeId, b: NodeId) {
        self.cut.insert((a, b));
        self.cut.insert((b, a));
    }

    pub fn run_for(&mut self, ms: u64) {
        self.run_until(self.now + ms, |_| {});
    }

    /// event loop; hook runs at every tick boundary (used for workloads and faults)
    pub fn run_until(&mut self, end: u64, mut hook: impl FnMut(&mut Sim)) {
        loop {
            let next_msg = self.net.keys().next().map(|k| k.0).unwrap_or(u64::MAX);
            let t = next_msg.min(self.next_tick);
            if t > end {
                self.now = end;
                return;
            }
            self.now = self.now.max(t);
            while let Some(e) = self.net.first_entry() {
                if e.key().0 > self.now {
                    break;
                }
                let Envelope {
                    from,
                    to,
                    msg,
                    actual,
                } = e.remove();
                self.links.arrived(from, to, &msg);
                self.tell_queues(to);
                if self.trace {
                    eprintln!("t={} node {to} recv from {from} {msg:?}", self.now);
                }
                self.receive_network(from, to, msg, actual);
            }
            if self.now >= self.next_tick {
                self.next_tick = self.now + self.tick_every;
                hook(self);
                for (a, b) in self.links.due(self.now) {
                    self.reset_link(a, b);
                }
                let added = self.cfgs.iter().enumerate();
                let added = added.filter(|(_, c)| c.base.current.members.is_empty());
                for id in added.map(|(i, _)| i as NodeId).collect::<Vec<_>>() {
                    for peer in 0..id {
                        if self.unopened.contains(&(peer, id)) && self.can_open(peer, id) {
                            self.reset_link(peer, id);
                        }
                    }
                }
                for i in 0..self.n() as NodeId {
                    self.tell_queues(i);
                    let node = &self.nodes[i as usize];
                    if node.core.is_none()
                        && node.down_until != u64::MAX
                        && node.down_until <= self.now
                    {
                        self.restart(i);
                    }
                    self.wake(i);
                    if self.stands(i) {
                        continue;
                    }
                    let node = &self.nodes[i as usize];
                    if node.core.is_some()
                        && (!node.tail.is_empty() || node.unsaid)
                        // what waits for its write is drained and not on the disk
                        && node.held.is_empty()
                        && self
                            .lazy_sync_ms
                            .is_some_and(|ms| self.now >= node.tail_since + ms)
                    {
                        self.sync_tail(i);
                        if self.tells_disk() {
                            self.nodes[i as usize].core.as_mut().unwrap().wal_durable();
                            self.nodes[i as usize].unsaid = false;
                        }
                    }
                    if let Some(core) = self.nodes[i as usize].core.as_mut() {
                        core.tick(self.now);
                        self.check_heard(i);
                        self.process(i);
                        self.check_start(i);
                        self.tend_arbiter(i);
                        self.check_reply(i);
                        self.check_covered(i);
                        self.check_only_log(i);
                    }
                    if self.is_up(i) {
                        let newest = self.kept(i).last().map(|f| f.next);
                        if newest != self.nodes[i as usize].have {
                            // the log has reached a file that waited (contract c4)
                            self.woken += 1;
                            self.cut_by_files(i);
                        }
                    }
                    let now = self.now;
                    if self.is_up(i)
                        && !self.held_installs.contains(&i)
                        && let Some((_, donors)) =
                            self.nodes[i as usize].need.take_if(|(at, _)| *at <= now)
                    {
                        self.fetch_base(i, &donors);
                    }
                }
                self.check_holders();
            }
        }
    }

    /// what waits on the links of node i, once all that its core gave out is there
    fn tell_queues(&mut self, i: NodeId) {
        let node = &mut self.nodes[i as usize];
        if let Some(core) = node.core.as_mut().filter(|_| node.held.is_empty()) {
            assert!(core.prepares_in_their_windows(), "node {i} keeps too many");
            for peer in 0..self.cfgs.len() as NodeId {
                core.set_queued(self.cfgs[peer as usize].me, self.links.queued(i, peer));
            }
        }
    }

    pub fn receive(
        &mut self,
        from: NodeId,
        to: NodeId,
        mut msg: Msg,
        actual: Option<(Slot, Option<Slot>)>,
    ) {
        if let Msg::Heartbeat(beat) = &mut msg {
            beat.uid = self.cfgs[from as usize].uid;
        }
        self.ledger.message(self.now, from, &msg, true);
        self.receive_network(from, to, msg, actual);
    }

    fn receive_network(
        &mut self,
        from: NodeId,
        to: NodeId,
        msg: Msg,
        actual: Option<(Slot, Option<Slot>)>,
    ) {
        if self.is_up(to) {
            self.arrivals.came(self.now, from, to, &msg);
        }
        if self.stands(to) {
            self.wait_for(to, (self.now, from, msg, actual));
            return;
        }
        let gone = self.arrivals.gone(to, from);
        self.take_message(to, (self.now, from, msg, actual));
        // the core dropped it without a look at the time
        if self.is_up(to) && !gone {
            self.check_heard(to);
            if self.merge_drains && self.rng.below(2) == 0 {
                self.drain(to);
            } else {
                self.process(to);
            }
        }
    }

    fn send(&mut self, from: NodeId, to: NodeId, msg: Msg) {
        self.nodes[from as usize].monitor.sent(&msg);
        if let Msg::Heartbeat(beat) = &msg {
            let next = self.nodes[from as usize].monitor.cursor;
            // a ring that never changes has no targets here
            let judged = beat.witness && self.ledger.history.is_some();
            let witness = !judged || self.is_witness(from, next);
            assert!(witness, "a8: node {from} is no witness at {next}");
        }
        self.check_claims(from, &msg);
        if matches!(msg, Msg::BaseReq) {
            self.base_requests.insert(from, to);
        }
        if let Some(history) = &mut self.ledger.history
            && let Msg::Leave { id, .. } = &msg
        {
            history.leaves.push((to, *id));
        }
        self.messages += 1;
        *self.kinds.entry(kind(&msg)).or_default() += 1;
        if self.hold_entries.contains(&to) && matches!(msg, Msg::Entries { .. }) {
            return;
        }
        if self.cut.contains(&(from, to))
            || self.unopened.contains(&(from.min(to), from.max(to)))
            || self.rng.ppm(self.faults.drop_ppm)
        {
            return;
        }
        if self.lost.is_some_and(|lost| lost(from, to, &msg)) {
            return;
        }
        let through = match self.links.send(self.now, from, to, &msg) {
            Fate::Through(at) => at,
            Fate::Lost => return,
            Fate::Closes => return self.empty_link(from, to),
        };
        let msg = roundtrip(&msg);
        let copies = if self.rng.ppm(self.faults.dup_ppm) {
            2
        } else {
            1
        };
        for _ in 0..copies {
            let span = self.faults.max_delay.saturating_sub(self.faults.min_delay) + 1;
            let extra = self.slow.get(&(from, to)).copied().unwrap_or(0);
            let mut at = through + self.faults.min_delay + extra + self.rng.below(span);
            if self.faults.fifo {
                let last = self.link_last.entry((from, to)).or_default();
                at = at.max(*last);
                *last = at;
            }
            self.net_seq += 1;
            let monitor = &self.nodes[from as usize].monitor;
            let actual =
                matches!(msg, Msg::Heartbeat(_)).then_some((monitor.cursor, monitor.gives_votes()));
            self.net.insert(
                (at, self.net_seq),
                Envelope {
                    from,
                    to,
                    msg: msg.clone(),
                    actual,
                },
            );
        }
    }

    /// takes the outputs of the core of node i into its unwritten ones
    pub fn drain(&mut self, i: NodeId) {
        let node = &mut self.nodes[i as usize];
        let outs = node.core.as_mut().expect("node up").drain();
        self.hold(i, outs);
    }

    /// the outputs of one drain of node i wait for their write
    pub fn hold(&mut self, i: NodeId, outs: Vec<Output>) {
        self.note_claims(i, &outs);
        let node = &mut self.nodes[i as usize];
        let old = node.held.len();
        let mut unwritten = Vec::new();
        if let Some(history) = &mut self.ledger.history {
            unwritten = history.with(node.held.iter().chain(&outs));
        }
        for out in &outs {
            // what it had heard counts at the call that jumps, and more can come before the write
            if let Output::Persist(record @ WalRecord::Base { base: 1.., .. }) = out
                && self.arbiter(i)
                && !self.is_first_base(i)
                && let Some(config) = brought(record)
            {
                self.check_jump(i, config.at);
            }
        }
        // a heartbeat or a refusal: what the arbiter said decides
        let judged = |out: &&Output| {
            let beat = matches!(
                out,
                Output::Send {
                    msg: Msg::Heartbeat(_),
                    ..
                }
            );
            beat || matches!(out, Output::ProposeRejected { .. })
        };
        let full = outs
            .iter()
            .any(|out| judged(&out))
            .then(|| self.full(i, true));
        let node = &mut self.nodes[i as usize];
        for out in &outs {
            if let Output::Send { to, msg, .. } = out
                && *msg == Msg::BaseReq
            {
                (node.monitor.asked, node.monitor.settled) = (Some(*to), None);
            }
            node.monitor
                .check(&self.cfgs[i as usize], &self.ledger, self.now, out);
        }
        for out in &outs {
            if let (
                Some(start),
                Output::ConfigChanged {
                    current, pending, ..
                },
            ) = (&mut node.start, out)
            {
                start.changed((current, pending.as_ref()), false);
            }
        }
        for (from, beat) in node.beats.drain(..) {
            if let Some(start) = &mut node.start {
                start.heard(from, &beat);
            }
        }
        for out in outs.iter().filter(judged) {
            self.check_full(i, full.expect("one is there"), out);
        }
        let node = &mut self.nodes[i as usize];
        node.held.extend(outs);
        check_below(i, node, old);
        self.check_known(i, old);
        if !unwritten.is_empty() {
            // the newest ring of the core can be among them, and what its voters told can be gone when it is written
            self.note_closed(i);
        }
        if let Some(history) = &mut self.ledger.history {
            history.without(&unwritten);
        }
    }

    /// what the core of node i has decided has to agree with the ledger at once, and with each fact that
    /// comes later. a crash can still take it back, so it is none itself. the outputs from `old` on are
    /// the new ones, and they tell it all: a skip of its own slots has the record of the claim only
    fn check_known(&mut self, i: NodeId, old: usize) {
        let Sim { nodes, ledger, .. } = self;
        let node = &mut nodes[i as usize];
        // recover knows what the log claims
        let mut own = node.own_known.max(node.own_next);
        for out in &node.held[old..] {
            let (owner, from, to) = match out {
                Output::Persist(WalRecord::Decided { values }) => {
                    for (slot, value) in values {
                        ledger.know(i, *slot, value);
                    }
                    continue;
                }
                Output::Deliver { slot, value, .. } => {
                    ledger.compare(i, *slot, value);
                    continue;
                }
                Output::Persist(WalRecord::Joined { fence, .. }) => {
                    own = own.or(Some(*fence));
                    continue;
                }
                Output::Persist(WalRecord::Base { base, .. }) => {
                    own = own.map(|s| s.max(*base));
                    continue;
                }
                Output::Persist(WalRecord::Noops { owner, from, to }) => (*owner, *from, *to),
                Output::Persist(WalRecord::NextOwnSlot(to)) => {
                    let first = own.unwrap_or(*to);
                    own = Some(first.max(*to));
                    (self.cfgs[i as usize].me, first, *to)
                }
                Output::Persist(WalRecord::Accept { ballot, from, .. })
                    if *ballot == Ballot::implicit(self.cfgs[i as usize].me) =>
                {
                    let first = own.unwrap_or(*from);
                    own = Some(first.max(from + 1));
                    (self.cfgs[i as usize].me, first, *from)
                }
                Output::Persist(WalRecord::NoopRun { .. }) => {
                    panic!("no rule writes this record: judge it when one does")
                }
                _ => continue,
            };
            // the range covers the slots that this node had not decided yet
            for slot in ledger.owner_slots(owner, from, to) {
                if !node.durable.contains(&slot) && ledger.known(i, slot).is_none() {
                    ledger.know(i, slot, &Value::Noop);
                }
            }
        }
        node.own_known = own;
    }

    /// the last question to a core before the power fails. its memory has to agree with the ledger, and
    /// it holds no decision that its records did not tell
    fn check_memory(&mut self, i: NodeId) {
        if self.nodes[i as usize].core.is_none() {
            return;
        }
        self.drain(i);
        let peer = self.cfgs[(i as usize + 1) % self.n()].me;
        let mut from = self.core(i).cursor();
        loop {
            let core = self.nodes[i as usize].core.as_mut().expect("node up");
            core.on_message(self.now, peer, Msg::Fetch { from });
            let outs = core.drain();
            let answer = outs.iter().find_map(|out| match out {
                Output::Send {
                    msg: Msg::Entries { entries, noops },
                    to,
                    ..
                } if *to == peer => Some(listed(entries, noops)),
                _ => None,
            });
            // the question brings the core to this time, where its view can change and it claims its slots
            let node = &mut self.nodes[i as usize];
            let old = node.held.len();
            node.held.extend(outs);
            check_below(i, node, old);
            self.check_known(i, old);
            let Some(entries) = answer else { break };
            let node = &self.nodes[i as usize];
            for (slot, value) in entries {
                self.ledger.compare(i, slot, &value);
                let told = self.ledger.known(i, slot);
                assert!(
                    told.map_or(node.durable.contains(&slot), |v| *v == value),
                    "node {i} holds {value:?} in slot {slot}, and no record says so"
                );
                from = slot + 1;
            }
        }
    }

    /// what leaves node i, and what it acts on, is a fact
    fn enter(&mut self, i: NodeId, out: &Output) {
        let now = self.now;
        match out {
            Output::Send { msg, .. } => self.ledger.message(now, i, msg, false),
            Output::Deliver { slot, value, .. } => {
                self.ledger.enter(now, *slot, value, Fact::Delivered(i));
            }
            Output::Chosen { id, slot, .. } => {
                let value = Value::Entry(entry(*id).into());
                self.ledger.enter(now, *slot, &value, Fact::Chosen(i));
            }
            _ => {}
        }
    }

    /// a test gives node `to` a message that no core has to have sent. what the message claims or states
    /// is a fact from its arrival on, so only a test of the ledger goes around this hook. the outputs wait
    /// for `drain` or `process`
    pub fn inject(&mut self, to: NodeId, from: NodeId, msg: Msg) {
        self.ledger.message(self.now, from, &msg, true);
        self.arrivals.came(self.now, from, to, &msg);
        let core = self.nodes[to as usize].core.as_mut().expect("node up");
        core.on_message(self.now, self.cfgs[from as usize].me, msg);
    }

    /// own proposals rise, so own slots between the checked ones and a proposal or a NextOwnSlot
    /// are skipped (as recover rebuilds them): node i has written this claim, and nobody knows it
    fn own_skips(&mut self, i: NodeId, to: Slot, next: Slot) {
        let node = &mut self.nodes[i as usize];
        let Some(from) = node.own_next else {
            return;
        };
        node.own_next = Some(from.max(next));
        node.monitor.frontier(&self.ledger, from, to);
        let skips = self.ledger.owner_slots(self.cfgs[i as usize].me, from, to);
        let skips: Vec<Slot> = skips.filter(|s| !node.durable.contains(s)).collect();
        // an own slot an early Propose of a previous life may have used is settled
        // (durably decided) before the frontier passes it; it is never skipped
        if let Some((lo, hi)) = node.uncertain {
            if let Some(s) = skips.iter().find(|s| lo <= **s && **s < hi) {
                panic!("node {i} claims its uncertain own slot {s} as noop before it is settled");
            }
            if from.max(next) >= hi {
                node.uncertain = None;
            }
        }
        for slot in skips {
            node.monitor.written_skip(slot);
            self.ledger.write_claim(i, slot);
            node.durable.insert(slot);
        }
    }

    /// a record is durable. what it says is decided is a fact, but for own claims
    fn check_record(&mut self, i: NodeId, rec: &WalRecord) {
        let now = self.now;
        let decided: Vec<Slot> = match rec {
            WalRecord::Joined { fence, .. } => {
                let node = &mut self.nodes[i as usize];
                node.own_next = node.own_next.or(Some(*fence));
                Vec::new()
            }
            // a bound, which is no own slot in general
            WalRecord::NextOwnSlot(to) => {
                self.own_skips(i, *to, *to);
                Vec::new()
            }
            WalRecord::Accept {
                ballot,
                owner,
                from,
                to,
                values,
            } => {
                if *ballot == Ballot::implicit(self.cfgs[i as usize].me) {
                    self.own_skips(i, *from, from + 1);
                }
                let range = (*from, *to);
                self.ledger.vote(now, i, *ballot, *owner, range, values);
                Vec::new()
            }
            WalRecord::Reserved(to) => {
                let node = &mut self.nodes[i as usize];
                node.reserved = node.reserved.max(*to);
                Vec::new()
            }
            // nothing below it is claimed from now on, and nothing there is uncertain
            WalRecord::Base {
                base,
                t_eff,
                config,
            } => {
                let right = self.right_file(*base).t_eff;
                let arbiter = *base > 0 && self.arbiter(i);
                let right = (!arbiter).then_some(right);
                assert_eq!(*t_eff, right, "node {i}: record of base {base}");
                if arbiter && brought(rec).is_none() {
                    self.check_cut(i, *base);
                } else if arbiter && !self.is_first_base(i) {
                    *self.seen.entry("jumps of an arbiter").or_default() += 1;
                }
                if let Some(config) = brought(rec) {
                    let right = self.table_at(i, *base);
                    assert_eq!(*config, right, "node {i}: table of base {base}");
                } else if let Some(marker) = config {
                    self.check_marker(i, *base, marker);
                }
                let node = &mut self.nodes[i as usize];
                if *base == 0 && self.cfgs[i as usize].base.current.members.is_empty() {
                    let history = self.ledger.history.as_ref().unwrap();
                    assert_eq!(
                        config.as_ref(),
                        Some(&ConfigBase {
                            at: 0,
                            current: history.states[0].clone(),
                            pending: None,
                        }),
                        "O2: candidate installed a different genesis"
                    );
                    assert!(self.lineage.is_some(), "Base before Lineage");
                    assert_eq!(self.cfgs[i as usize].lineage, self.lineage);
                    assert!(!node.wal.iter().any(|r| matches!(r, WalRecord::Base { .. })));
                    return;
                }
                assert!(
                    *base > node.base,
                    "node {i}: base {base} after {}",
                    node.base
                );
                node.base = *base;
                node.own_next = node.own_next.map(|s| s.max(*base));
                node.uncertain = node
                    .uncertain
                    .map(|(lo, hi)| (lo.max(*base), hi))
                    .filter(|(lo, hi)| lo < hi);
                if brought(rec).is_some() {
                    self.load(i, *base);
                }
                Vec::new()
            }
            WalRecord::Decided { .. } | WalRecord::Noops { .. } => self.enter_learned(i, rec),
            WalRecord::Promise { .. } | WalRecord::Born => Vec::new(),
            WalRecord::Epoch(_) if self.ledger.history.is_some() => Vec::new(),
            WalRecord::Epoch(_)
            | WalRecord::Recovery(_)
            | WalRecord::NoopRun { .. }
            | WalRecord::Named { .. } => {
                panic!("no rule writes {rec:?}")
            }
        };
        self.nodes[i as usize].durable.extend(decided);
    }

    /// a new node has not taken the base that it begins at
    fn is_first_base(&self, i: NodeId) -> bool {
        let mut records = self.nodes[i as usize].wal.iter();
        self.cfgs[i as usize].base.current.members.is_empty()
            && !records.any(|r| matches!(r, WalRecord::Base { .. }))
    }

    /// c5: a trim names the last slot of the ring of a voter that has not retired, by the states that the log of
    /// this node gives. the history can have others there, which an install passed
    fn check_marker(&self, i: NodeId, base: Slot, marker: &ConfigBase) {
        assert!(marker.at < base, "node {i}: marker of base {base}");
        let first = self.cfgs[i as usize].first_state();
        let mut known = Vec::from_iter((!first.members.is_empty()).then_some(first));
        for rec in &self.nodes[i as usize].wal {
            if let WalRecord::Epoch(state) = rec {
                known.push(state.clone());
            } else if let Some(table) = brought(rec) {
                known.retain(|state| state.epoch < table.current.epoch);
                known.push(table.current.clone());
                known.extend(table.pending.clone());
            }
        }
        let right = changes::table_at(&known, marker.at);
        assert_eq!(*marker, right, "node {i}: marker of base {base}");
        let next = known.iter().find(|state| state.start == marker.at + 1);
        let next = next.expect("the state without the voter");
        let stays = |id| next.members.iter().any(|m| m.id == id);
        assert!(
            marker.current.voters().any(|m| !stays(m.id)),
            "node {i}: the marker of base {base} names no removed voter"
        );
    }

    /// node i has written a learned record: the slots that it decides. a range leaves out what the
    /// records before it have decided, and nothing that a later one decides
    fn enter_learned(&mut self, i: NodeId, rec: &WalRecord) -> Vec<Slot> {
        let decided: Vec<(Slot, Value)> = match rec {
            WalRecord::Decided { values } => values.clone(),
            WalRecord::Noops { owner, from, to } => {
                let slots = self.ledger.owner_slots(*owner, *from, *to);
                let node = &self.nodes[i as usize];
                slots
                    .filter(|s| !node.durable.contains(s) && !node.tail_decided.contains(s))
                    .map(|s| (s, Value::Noop))
                    .collect()
            }
            _ => Vec::new(),
        };
        for (slot, value) in &decided {
            let fact = Fact::Recorded(i);
            self.ledger.enter(self.now, *slot, value, fact);
        }
        decided.into_iter().map(|(slot, _)| slot).collect()
    }

    /// act on the drained outputs like the server's batch: early sends first, then write every
    /// record and sync only when one of them is not a learned fact, then the other outputs in
    /// order. an armed crash stops at a random step; a crash at the write step leaves the records
    /// unsynced, after the early sends have left
    pub fn process(&mut self, i: NodeId) {
        self.drain(i);
        if self.stands(i) {
            return;
        }
        let outs = std::mem::take(&mut self.nodes[i as usize].held);
        // the last vote for a change can be in this batch. check the table after
        // that vote is durable and before any later output leaves the node
        let mut after_write = None;
        if self.ledger.history.is_some() {
            if outs
                .iter()
                .any(|out| matches!(out, Output::ConfigDecided { .. }))
            {
                after_write = Some(outs.clone());
            } else {
                self.check_change_batch(i, &outs);
            }
        }
        let mut records = Vec::new();
        let mut lineage = None;
        let mut peers = Vec::new();
        let mut early = Vec::new();
        let mut later = Vec::new();
        for out in outs {
            match out {
                Output::Persist(rec) => {
                    if matches!(rec, WalRecord::Base { base: 0, .. })
                        && self.cfgs[i as usize].base.current.members.is_empty()
                    {
                        assert!(
                            lineage.is_some() || self.cfgs[i as usize].lineage.is_some(),
                            "Base output before Lineage"
                        );
                    }
                    records.push(rec);
                }
                Output::Lineage(id) => {
                    assert!(
                        lineage.replace(id).is_none(),
                        "two Lineage outputs in a batch"
                    );
                    assert_eq!(id, *self.lineage.get_or_insert(id), "wrong lineage");
                    assert!(
                        self.cfgs[i as usize].lineage.is_none(),
                        "lineage overwritten"
                    );
                }
                Output::Remember(rec) => peers.push(rec),
                // the records drained before an early output are the ones it may rest on
                out if out.early() => early.push((out, records.len())),
                other => later.push(other),
            }
        }
        let write = early.len();
        let before: Vec<usize> = early.iter().map(|(_, n)| *n).collect();
        let mut steps: Vec<Option<Output>> = early.into_iter().map(|(o, _)| Some(o)).collect();
        steps.push(None);
        steps.extend(later.into_iter().map(Some));
        let power = self.nodes[i as usize].power_armed && !records.is_empty();
        let torn = self.claims.tear(i, &mut records);
        let cut_at = if power || torn {
            Some(write)
        } else if self.nodes[i as usize].crash_armed && (!records.is_empty() || steps.len() > 1) {
            Some(self.rng.below(steps.len() as u64 + 1) as usize)
        } else {
            None
        };
        let trace = self.trace;
        let opens = lineage.is_some();
        let mut applied = None;
        let mut crashed = cut_at == Some(steps.len());
        for (k, step) in steps.into_iter().enumerate() {
            if cut_at == Some(k) && k != write {
                crashed = true;
                break;
            }
            let Some(out) = step else {
                if trace {
                    eprintln!("t={} node {i} write {records:?}", self.now);
                }
                let vote = records.iter().any(|r| !r.learned());
                if let Some(id) = lineage {
                    self.cfgs[i as usize].lineage = Some(id);
                }
                let written = !records.is_empty();
                if !vote {
                    // no later sync of this batch gives a reason for it
                    for rec in &records {
                        let decided = self.enter_learned(i, rec);
                        self.nodes[i as usize].tail_decided.extend(decided);
                    }
                }
                let node = &mut self.nodes[i as usize];
                if node.tail.is_empty() && !node.unsaid {
                    node.tail_since = self.now;
                }
                node.tail.append(&mut records);
                if cut_at == Some(k) {
                    crashed = true;
                    break;
                }
                if vote {
                    self.sync_tail(i);
                }
                // their sync covers the tail too. a crash that takes it all the same loses more
                self.nodes[i as usize].peers.append(&mut peers);
                // 6.10: never reports each append. always waits for a vote or the idle sync
                let never = self.ledger.history.is_some() && !self.cfgs[i as usize].fsync;
                if self.tells_disk() && (vote || written && never) {
                    self.nodes[i as usize].core.as_mut().unwrap().wal_durable();
                }
                if let Some(batch) = after_write.take() {
                    self.check_change_batch(i, &batch);
                }
                // what this batch must make durable is durable; learned records may stay behind
                self.nodes[i as usize]
                    .core
                    .as_mut()
                    .expect("node up")
                    .synced();
                continue;
            };
            if trace {
                eprintln!("t={} node {i} out {out:?}", self.now);
            }
            self.enter(i, &out);
            if k < write {
                self.check_early(i, &out, &records[..before[k]]);
            }
            if let Some(slot) = self.effect(i, out) {
                applied = Some(slot);
            }
        }
        if crashed {
            if trace {
                eprintln!("t={} node {i} CRASH", self.now);
            }
            let down = 50 + self.rng.below(1000);
            if torn {
                // the disk has all of what was written until then
                self.sync_tail(i);
            }
            if power || torn {
                self.power_loss(i, down);
            } else {
                self.crash(i, down);
            }
        } else if let Some(slot) = applied.filter(|_| !self.arbiter(i)) {
            // the applier reports back (full mode gossip)
            self.nodes[i as usize]
                .core
                .as_mut()
                .expect("node up")
                .on_local_applied(slot);
            self.process(i);
        }
        // each hello names the lineage from now on
        for peer in (0..self.n() as NodeId).filter(|peer| opens && *peer != i) {
            self.reset_link(i, peer);
        }
    }

    /// oracle, independent of the core's bookkeeping: an early decision rests on no accept
    /// of this node that is still unsynced (in the tail, or drained before it in this batch)
    fn check_early(&self, i: NodeId, out: &Output, batch: &[WalRecord]) {
        let slot = match out {
            Output::Deliver { slot, .. } | Output::Chosen { slot, .. } => *slot,
            _ => return,
        };
        let node = &self.nodes[i as usize];
        for rec in node.tail.iter().chain(batch) {
            if let WalRecord::Accept { from, to, .. } = rec {
                assert!(
                    !(*from <= slot && slot < *to),
                    "node {i} acted on slot {slot} early over its unsynced {rec:?}"
                );
            }
        }
    }

    /// make the unsynced records durable, in order
    pub fn sync_tail(&mut self, i: NodeId) {
        let node = &mut self.nodes[i as usize];
        let tail = std::mem::take(&mut node.tail);
        // from here on the disk has what came before a record, and only that
        node.tail_decided.clear();
        for rec in tail {
            self.check_record(i, &rec);
            let base = matches!(rec, WalRecord::Base { .. });
            let node = &mut self.nodes[i as usize];
            node.wal.push(rec);
            if base {
                node.structural_sync = node.wal.len();
            }
        }
    }

    /// one non-persist output, without the ledger: `process` enters it there; returns the delivered
    /// slot
    pub fn effect(&mut self, i: NodeId, out: Output) -> Option<Slot> {
        match out {
            Output::Persist(_) => unreachable!("records are written as one step"),
            Output::Send { to, msg, early } => {
                if early {
                    // only a round-0 proposal of a reserved own slot, without a skip claim
                    let reserved = self.nodes[i as usize].reserved;
                    assert!(
                        matches!(&msg, Msg::Propose { slot, skip_from, value: Value::Entry(_) | Value::Control { .. }, .. } if slot == skip_from && *slot < reserved && self.ledger.owner(*slot) == self.cfgs[i as usize].me),
                        "node {i} sent {msg:?} early with durable reservation {reserved}"
                    );
                }
                if let Some(prepared) = &mut self.prepared
                    && let Msg::Prepare {
                        owner,
                        from,
                        to,
                        ballot,
                        ..
                    } = &msg
                {
                    prepared.push(SentPrepare {
                        sender: i,
                        owner: *owner,
                        from: *from,
                        to: *to,
                        ballot: *ballot,
                    });
                }
                if let Some(peer) = self.endpoint(to) {
                    self.send(i, peer as NodeId, msg);
                } else {
                    // an early proposal can rest on an `Add` that waits for its write
                    let early = early && self.ledger.history.is_some();
                    assert!(
                        early
                            || self.ledger.history.as_ref().is_some_and(|h| {
                                h.states
                                    .iter()
                                    .any(|state| state.members.iter().any(|m| m.id == to))
                            }),
                        "send from {i} to unknown endpoint {to}"
                    );
                    self.nodes[i as usize].monitor.sent(&msg);
                }
            }
            Output::Deliver { slot, value, .. } => {
                let (now, arbiter) = (self.now, self.arbiter(i));
                let node = &mut self.nodes[i as usize];
                // an arbiter can deliver slots and jump over the next ones in one step, and they leave after the write.
                // check_below has seen them in order
                if slot >= node.fresh_from || !arbiter {
                    node.fresh.push((slot, value.clone()));
                }
                let len = node.delivered.len() as u64;
                if slot < len {
                    assert!(
                        node.delivered[slot as usize] == value,
                        "node {i} replayed slot {slot} differently"
                    );
                } else {
                    assert!(
                        slot == len,
                        "node {i} delivered slot {slot} with a gap at {len}"
                    );
                    if let Value::Entry(e) = &value {
                        assert!(
                            node.delivered_ids.insert(e.id),
                            "node {i} delivered {:?} twice",
                            e.id
                        );
                        self.delivered_at.insert((i, e.id), now);
                    }
                    node.delivered.push(value);
                }
                return Some(slot);
            }
            Output::Proposed { id, slot } => {
                self.nodes[i as usize].waiting.remove(&id);
                self.knew_the_slot(i, id);
                self.nodes[i as usize].own.insert(id, slot);
                if self.proposed.contains_key(&id) {
                    self.reproposals += 1;
                }
                self.proposed.entry(id).or_insert(self.now);
            }
            Output::Chosen { id, slot, .. } => {
                assert!(!self.unknown.contains(&id), "an install passed {id:?}");
                self.chosen.entry(id).or_insert(self.now);
                if let Some(old) = self.chosen_at.insert(slot, id) {
                    assert!(
                        old == id,
                        "I1: slot {slot} chosen as {id:?}, earlier {old:?}"
                    );
                }
            }
            Output::ProposeRejected { id, reason } => {
                if matches!(reason, valkeyraft_core::RejectReason::LogFull(_)) {
                    *self.seen.entry("refused: a full arbiter").or_default() += 1;
                }
                self.knew_the_slot(i, id);
                self.nodes[i as usize].waiting.remove(&id);
                self.rejected.insert(id);
            }
            Output::ViewChanged { view } => self.views.push((i, view)),
            Output::NeedBase { lowest, donors } => {
                assert!(
                    donors
                        .iter()
                        .all(|(p, have)| *p != self.cfgs[i as usize].me && *have >= lowest)
                );
                self.needs += 1;
                if self.nodes[i as usize].need.is_none() {
                    let at = self.now + self.rng.below(self.hold_ms + 1);
                    self.nodes[i as usize].need = Some((at, donors));
                }
            }
            // an arbiter that asks for a table says the one that it goes by, with a jump or without
            Output::ConfigChanged {
                current, pending, ..
            } => {
                if self.ledger.history.is_none() {
                    let table = self.table_at(i, self.nodes[i as usize].base);
                    assert!(self.arbiter(i));
                    assert_eq!((current, pending), (table.current, table.pending));
                }
            }
            Output::ConfigDecided { .. } | Output::Leaving | Output::LeaveEnded => {
                assert!(self.ledger.history.is_some());
            }
            Output::OtherTable { peer, .. } => {
                let j = self.index(peer) as NodeId;
                self.empty_link(i, j);
                self.unopened.insert((i.min(j), i.max(j)));
                self.nodes[i as usize].monitor.reset_link(peer);
            }
            Output::TwoValues { peer, slot } => {
                panic!("owner {peer} proposed two values for slot {slot}, seen by node {i}")
            }
            Output::Refused { peer, refusal } => {
                panic!("node {i} ends its link to {peer} in a single life: {refusal}")
            }
            // the core makes none of the others yet
            out => panic!("no rule makes {out:?}"),
        }
        None
    }

    /// r8: the core knew that the slot of the entry was a noop, and the entry waited for a new one while an
    /// install passed the old. else it cannot tell what became of the entry
    fn knew_the_slot(&mut self, i: NodeId, id: EntryId) {
        if self.unknown.remove(&id) {
            let old = self.nodes[i as usize].own.get(&id);
            let decided = old.and_then(|old| self.ledger.decided.get(old));
            assert!(
                !matches!(decided, Some(Value::Entry(e)) if e.id == id),
                "node {i} knows of {id:?} after an install passed it"
            );
        }
    }

    pub fn arm_crash(&mut self, i: NodeId) {
        self.nodes[i as usize].crash_armed = true;
    }

    /// every durable, non-rejected proposal and every chosen entry delivered on every node but an arbiter
    /// that waits for a lost master, all stores equal and past every entry of the ledger and every slot any node has seen (a common
    /// hole is not settled: lost learned records leave holes that a stuck owner fills only after
    /// suspect_ms)
    pub fn settled(&self) -> bool {
        let living = self.living();
        if living
            .iter()
            .any(|&i| !self.is_up(i) || !self.core(i).life().born)
        {
            return false;
        }
        let all = self.can_go_on();
        // a core can be one step ahead of its store, and a noop there raises no max_seen
        let c0 = self.applied(all[0]);
        if all
            .iter()
            .any(|&i| self.applied(i) != c0 || self.core(i).cursor() != c0)
        {
            return false;
        }
        // nobody but the link knows of the last proposal of a node that is gone
        let on_the_way = |e: &Envelope| matches!(e.msg, Msg::Propose { slot, .. } if slot >= c0);
        if self.net.values().any(on_the_way) {
            return false;
        }
        let seen = living.iter().filter_map(|&i| self.core(i).max_seen()).max();
        // an entry can be chosen without any node that tells of it
        let chosen = self.ledger.entries().next().map(|(slot, _)| slot);
        if seen.max(chosen).is_some_and(|m| m >= c0) {
            return false;
        }
        // a leased node with a full window and a waiting input observes its last slot (r8).
        // at this point all observed slots have been delivered; it must have answered.
        if self.nodes.iter().enumerate().any(|(i, n)| {
            !n.waiting.is_empty() && n.monitor.has_lease(&self.cfgs[i], &self.ledger, self.now)
        }) {
            return false;
        }
        self.required().iter().all(|id| {
            all.iter()
                .all(|&i| self.nodes[i as usize].delivered_ids.contains(id))
        })
    }

    /// run until settled or the budget is exhausted; then check the final invariants
    pub fn quiesce(&mut self, budget_ms: u64) -> Result<u64, String> {
        let start = self.now;
        // a recovered owner can still settle a reservation after all entries are delivered.
        // allow at most one reservation (reserve_own) per owner across all quiet checks, and one claim ahead (r17).
        const RESERVE_OWN: Slot = 64;
        let mut first = None;
        while self.now - start <= budget_ms {
            if !(self.settled() && self.links.idle()) {
                self.run_for(50);
                continue;
            }
            let took = self.now - start;
            let living = self.can_go_on();
            let before = self.applied(living[0]);
            let from = *first.get_or_insert(before);
            self.run_for(1000);
            self.check_final()?;
            let end = living.iter().map(|&i| self.applied(i)).max().unwrap();
            if !self.only_reserved(from, end, self.n() as Slot * RESERVE_OWN) {
                return Err(self.describe("advance beyond reserved noops"));
            }
            if end == before {
                if !self.settled() {
                    return Err(self.describe("unsettled again"));
                }
                return Ok(took);
            }
        }
        Err(self.describe("not settled"))
    }

    /// liveness after the heal: each master gets one more entry chosen, and every node delivers it. an arbiter that
    /// waits has its vote for each of them on its disk
    pub fn propose_everywhere(&mut self) -> Result<(), String> {
        let mut ids = Vec::new();
        for i in self
            .living()
            .into_iter()
            .filter(|i| !self.arbiter(*i))
            .collect::<Vec<_>>()
        {
            let start = self.now;
            loop {
                let id = self.propose(i).expect("up");
                if !self.rejected.contains(&id) {
                    ids.push(id);
                    break;
                }
                if self.now - start > 10_000 {
                    return Err(self.describe(&format!("node {i} proposes nothing")));
                }
                self.run_for(50);
            }
        }
        self.quiesce(60_000)?;
        if let Some(id) = ids.iter().find(|id| !self.chosen.contains_key(id)) {
            return Err(self.describe(&format!("{id:?} is not chosen")));
        }
        for i in self.waits() {
            let voted = |id: &EntryId| {
                let entry = |v: &Value| matches!(v, Value::Entry(e) if e.id == *id);
                self.nodes[i as usize].wal.iter().any(|rec| {
                    matches!(rec, WalRecord::Accept { values, .. } if values.iter().any(|(_, v)| entry(v)))
                })
            };
            if self.core(i).behind_bases().is_none() || !ids.iter().all(voted) {
                return Err(self.describe(&format!("arbiter {i} waits and does not vote")));
            }
        }
        Ok(())
    }

    fn longest_delivered(&self) -> &[Value] {
        self.nodes
            .iter()
            .map(|n| &n.delivered)
            .max_by_key(|d| d.len())
            .expect("nodes")
    }

    /// at the start of a whole-cluster outage: every slot through the highest one chosen so far
    /// must be delivered again at that slot, with the value delivered before or the entry chosen
    /// there before any delivery, by the recovered core of every node (I4). a
    /// noop delivered above every chosen slot may be decided again only with a later entry
    pub fn expect_redelivery(&mut self) {
        let Some(&through) = self.chosen_at.keys().next_back() else {
            return;
        };
        let mut expected: BTreeMap<Slot, Value> = (0..=through)
            .zip(self.longest_delivered().iter().cloned())
            .collect();
        expected.extend(
            self.chosen_at
                .iter()
                .map(|(&slot, &id)| (slot, Value::Entry(entry(id).into()))),
        );
        self.redelivery = Some(Redelivery {
            expected,
            nodes: self.living(),
        });
    }

    pub fn check_final(&self) -> Result<(), String> {
        let longest = self.longest_delivered();
        for (i, n) in self.nodes.iter().enumerate() {
            if longest[..n.delivered.len()] != n.delivered[..] {
                return Err(format!("I2: node {i} delivered sequence is not a prefix"));
            }
        }
        // a proposal has one slot at most, also one whose node never learns its outcome
        let mut ids = BTreeSet::new();
        for (slot, e) in self.ledger.entries() {
            if !ids.insert(e.id) {
                return Err(format!("{:?} is decided again, at slot {slot}", e.id));
            }
            // its client may send it again as a new one
            if self.rejected.contains(&e.id) {
                return Err(format!("{:?} was refused, and slot {slot} has it", e.id));
            }
        }
        for (i, n) in self.nodes.iter().enumerate() {
            let mut delivered = (n.fresh_from..).zip(&n.fresh);
            if let Some((at, (slot, _))) = delivered.find(|(at, (slot, _))| at != slot) {
                return Err(format!(
                    "I4: node {i} delivered slot {slot} as its delivery {at} after its restart"
                ));
            }
        }
        let waits = self.waits();
        for id in self.chosen.keys().chain(&ids) {
            if let Some(i) = self.nodes.iter().enumerate().position(|(i, n)| {
                let i = i as NodeId;
                !self.gone.contains(&i) && !waits.contains(&i) && !n.delivered_ids.contains(id)
            }) {
                return Err(format!("I3: chosen {id:?} not delivered on node {i}"));
            }
        }
        if let Some(r) = &self.redelivery {
            for &i in &r.nodes {
                let Node {
                    fresh,
                    fresh_from,
                    durable,
                    ..
                } = &self.nodes[i as usize];
                for (&slot, expected) in r.expected.range(fresh_from..) {
                    match fresh.get((slot - fresh_from) as usize) {
                        // it wrote this one without a sync, and no log goes on from there any more
                        None if waits.contains(&i) && !durable.contains(&slot) => break,
                        None => {
                            return Err(format!(
                                "I4: node {i} did not deliver slot {slot} again after its restart"
                            ));
                        }
                        Some((_, value)) if value != expected => {
                            return Err(format!(
                                "I4: node {i} delivered {value:?} at slot {slot} after its restart, expected {expected:?}"
                            ));
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        Ok(())
    }

    pub fn describe(&self, what: &str) -> String {
        let cursors: Vec<String> = self
            .nodes
            .iter()
            .map(|n| {
                n.core
                    .as_ref()
                    .map_or("down".to_string(), |c| c.cursor().to_string())
            })
            .collect();
        let missing: Vec<EntryId> = self
            .required()
            .into_iter()
            .filter(|id| self.nodes.iter().any(|n| !n.delivered_ids.contains(id)))
            .take(5)
            .collect();
        let waiting: Vec<_> = self.nodes.iter().flat_map(|n| &n.waiting).take(5).collect();
        let cores = self.nodes.iter().filter_map(|n| n.core.as_ref());
        let joins: Vec<_> = cores.map(|c| (c.fence(), c.join_wait())).collect();
        format!(
            "{what} at t={} cursors={cursors:?} missing(first 5)={missing:?} waiting(first 5)={waiting:?} fences={joins:?}",
            self.now
        )
    }
}

/// r5: from `next` on each delivery is the next slot, and a base that installs a table goes on from there. the outputs stand in
/// the order of the core. gives the first wrong slot, and `next` is the one that was due
fn out_of_order(next: &mut Slot, outs: &[Output]) -> Option<Slot> {
    for out in outs {
        match out {
            Output::Persist(record) => *next = brought(record).map_or(*next, |config| config.at),
            Output::Deliver { slot, .. } if slot != next => return Some(*slot),
            Output::Deliver { .. } => *next += 1,
            _ => {}
        }
    }
    None
}

/// a delivery before a jump is the last of its log, and one behind it takes the arbiter back, with the right value too
#[test]
fn nothing_below_a_jump_is_delivered_behind_it() {
    let first = CoreConfig::new(0, 3).base.current;
    let jump = |at| {
        let (current, pending) = (first.clone(), None);
        let config = ConfigBase {
            at,
            current,
            pending,
        };
        Output::Persist(WalRecord::Base {
            base: at,
            t_eff: None,
            config: Some(config),
        })
    };
    let deliver = |slot| Output::Deliver {
        slot,
        value: Value::Noop,
        early: false,
    };
    let trim = Output::Persist(WalRecord::Base {
        base: 9,
        t_eff: None,
        config: None,
    });
    let ahead = [deliver(9), jump(12), deliver(12)];
    assert_eq!(out_of_order(&mut 9, &ahead), None);
    assert_eq!(out_of_order(&mut 9, &[trim, deliver(9)]), None);
    let behind = [jump(12), deliver(9), deliver(12)];
    assert_eq!(out_of_order(&mut 9, &behind), Some(9));
    // the next batch begins where the one with the jump ended
    let mut next = 9;
    assert_eq!(out_of_order(&mut next, &behind[..1]), None);
    assert_eq!(out_of_order(&mut next, &behind[1..]), Some(9));
}

/// nothing that node i has not written yet names a slot below its base: no vote, no promise, no value,
/// no question and no record. the outputs from `old` on are the new ones
fn check_below(i: NodeId, node: &mut Node, old: usize) {
    if let Some(slot) = out_of_order(&mut node.due, &node.held[old..]) {
        let next = node.due;
        panic!("I4: node {i} delivers slot {slot}, and {next} is the next one");
    }
    let mut base = node.base;
    for out in &node.held {
        let slot = match out {
            Output::Persist(WalRecord::Base { base: next, .. }) => {
                base = *next;
                None
            }
            Output::Persist(
                WalRecord::Promise { from, .. }
                | WalRecord::Accept { from, .. }
                | WalRecord::Noops { from, .. },
            ) => Some(*from),
            Output::Persist(WalRecord::Decided { values }) => values.iter().map(|(s, _)| *s).min(),
            Output::Send { msg, .. } => match msg {
                Msg::Propose { slot, .. } | Msg::Accepted { slot, .. } => Some(*slot),
                Msg::Prepare { from, .. }
                | Msg::Promise { from, .. }
                | Msg::Accept { from, .. }
                | Msg::AcceptedRange { from, .. }
                | Msg::Nack { from, .. }
                | Msg::Decide { from, .. }
                | Msg::Fetch { from } => Some(*from),
                Msg::Entries { entries, noops } => listed(entries, noops).first().map(|(s, _)| *s),
                _ => None,
            },
            _ => None,
        };
        assert!(
            slot.is_none_or(|slot| slot >= base),
            "node {i} with base {base}: {out:?}"
        );
    }
    let core = node.core.as_ref().expect("node up");
    assert!(
        core.lowest_open().is_none_or(|slot| slot >= core.base()),
        "node {i} holds an open slot below its base"
    );
}
