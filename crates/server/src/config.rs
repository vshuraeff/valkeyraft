use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::os::unix::ffi::OsStringExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, ensure};
use clap::{Parser, Subcommand, ValueEnum};
use rustix::fs::Access;
use rustix::process::geteuid;
use serde::{Deserialize, Deserializer, de};
use toml::de::{DeTable, DeValue};
use valkeyraft_backend::{ReapMode, UNIX_PREFIX};
use valkeyraft_core::Ahead;
use valkeyraft_core::config::{MAX_ADDR_LEN, MAX_VOTERS};
use valkeyraft_proto::{Mode, NO_NODE, NodeId};

const HOUR_MS: u64 = 3_600_000;
const DAY_MS: u64 = 24 * HOUR_MS;
const DAY_S: u64 = DAY_MS / 1000;
/// bytes in the path of a unix socket: the platform keeps one of its 108 or 104 for the end
pub(crate) const SOCKET_PATH: usize = if cfg!(target_os = "linux") { 107 } else { 103 };
/// bytes in control_socket as the file has it
const CONTROL_PATH: usize = 100;

/// what the value of a setting must be, as the errors say it
#[derive(Clone, Copy, Debug)]
pub enum Rule {
    /// from the first to the second, both included
    Number(u64, u64),
    /// as Number, and a fraction is allowed
    Decimal(f64, f64),
    Word(&'static [&'static str]),
    /// a word that Mode::parse takes, in any case of its letters
    Mode,
    Address,
    /// as Address, or a unix socket: `unix:` and its absolute path
    Backend,
    /// an address to listen on: port 0 takes any free port
    Listen,
    /// the address of a member of the cluster, no longer than its configuration holds
    MemberAddress,
    /// a host without a port
    Host,
    Path,
    /// the absolute path of the control socket
    Socket,
    Variable,
    Flag,
    ClusterName,
}

/// name, whether a file must have it, rule
pub type Setting = (&'static str, bool, Rule);
/// what is wrong in a file, each with its line
type Problems = Vec<(Option<usize>, String)>;

/// the settings of a node file besides its member list, see LIST_SETTINGS. a value out of its rule
/// ends the start, so the rest of the node does its sums with settings inside these limits
pub const SETTINGS: &[Setting] = &[
    ("node_id", true, NODE_ID),
    ("client_addr", true, Rule::Address),
    ("peer_addr", true, Rule::Address),
    ("backend_addr", true, Rule::Backend),
    ("wal_dir", true, Rule::Path),
    ("admin_addr", false, Rule::Address),
    ("control_socket", false, Rule::Socket),
    ("fsync", false, Rule::Word(&["always", "never"])),
    ("default_mode", false, Rule::Mode),
    (
        "apply_reaps",
        false,
        Rule::Word(&["always", "needed", "audit"]),
    ),
    ("debug_faults", false, Rule::Flag),
    // a third of the next one
    ("heartbeat_ms", false, Rule::Number(1, HOUR_MS / 3)),
    // a cluster that needs an hour to see a dead node, or to refuse writes without a quorum, has no
    // use of either
    ("suspect_ms", false, Rule::Number(1, HOUR_MS)),
    ("lease_ms", false, Rule::Number(1, HOUR_MS)),
    // clocks that are a day apart are not set at all
    ("max_skew_ms", false, Rule::Number(0, DAY_MS)),
    // two connections each, opened one after the other inside the 5 s of an open
    ("read_pool", false, Rule::Number(1, 1024)),
    // the client ports of one address
    ("max_clients", false, Rule::Number(1, 65_000)),
    ("log_format", false, Rule::Word(&["text", "json"])),
    // the platform of the node has to wait for both, so nobody has a use of more than ten minutes
    ("drain_delay_ms", false, Rule::Number(0, 600_000)),
    // its last quarter holds the 200 ms of the links and the 500 ms of the log
    ("drain_timeout_ms", false, Rule::Number(4000, 600_000)),
    // 1 TiB is more than a host has; 0 is for no limit
    ("subscriber_memory_mb", false, Rule::Number(0, 1 << 20)),
    // a request of 16 MiB takes up to 24 while it arrives, and one of a million small arguments 64
    ("request_memory_mb", false, Rule::Number(64, 1 << 20)),
    // 0 turns the scan off, so nobody needs a longer pause
    ("reap_interval_ms", false, Rule::Number(0, DAY_MS)),
    // one reap entry is one lua call on every backend, which serves nothing else meanwhile
    ("reap_batch", false, Rule::Number(1, 4096)),
    ("give_way", false, Rule::Flag),
    // a shorter time is less than one round trip between far sites, and a longer one makes each own write cost too much
    (GIVE_WAY_MS, false, Rule::Number(50, 2000)),
    // at 0 the node would claim nothing and still say that it gives way
    (GIVE_WAY_BUDGET, false, Rule::Number(1, 65_536)),
    ("password_file", false, Rule::Path),
    ("password_env", false, Rule::Variable),
    // the log lifecycle (decisions C17). the limits of one key do not bound a product of several:
    // `Bases::thresholds` does that
    // the core keeps every slot above a base in memory, some 600 bytes: a host does not hold 2^32
    ("base_every_slots", false, Rule::Number(1, 1 << 32)),
    // the thresholds are divided by it; 1 TiB of log is more than a host has
    ("base_every_bytes", false, Rule::Number(1, 1 << 40)),
    // 0 leaves the size of a file out; above 100 the log outgrows the dataset a hundred times
    ("base_size_ratio", false, Rule::Decimal(0.0, 100.0)),
    // as base_every_slots
    ("base_max_slots", false, Rule::Number(1, 1 << 32)),
    // 0 leaves only the rule that the duration of a take passes again; a log that waits a day for its
    // cut is as good as never cut
    ("base_min_interval_s", false, Rule::Number(0, DAY_S)),
    // the node opens this directory with the WAL
    ("base_dir", false, Rule::Path),
    // where RING BACKUP writes; without it there is no backup
    ("backup_dir", false, Rule::Path),
    // 1 PiB is more than a volume has
    ("backup_reserve_mb", false, Rule::Number(0, 1 << 30)),
    // the node applies nothing while it waits, and a fork needs some milliseconds (C17)
    ("take_hold_ms", false, Rule::Number(10, 2000)),
    // a feed needs no fixed port, so 0 is allowed here
    ("feed_listen", false, Rule::Listen),
    // the node sends the port of feed_listen with it
    ("feed_advertise", false, Rule::Host),
    // 0 is for no limit; 1 TiB a second is more than a link carries
    ("transfer_rate_mb_s", false, Rule::Number(0, 1 << 20)),
    // 0 would end a hold with its connection, so a download could not resume; up to a day, because a
    // donor does not cut the log above the file of a hold
    ("transfer_hold_s", false, Rule::Number(1, DAY_S)),
    // 0 is for twice the distance of the donor's files; else as base_every_slots
    ("transfer_hold_slots", false, Rule::Number(0, 1 << 32)),
    // 0 keeps none; after a month the donor no longer has the file
    ("transfer_part_keep_s", false, Rule::Number(0, 30 * DAY_S)),
    ("cluster_name", true, Rule::ClusterName),
    // a log of less stops the writes at once; 1 TiB is more than a host has
    (BACKLOG, false, Rule::Number(64, 1 << 20)),
];
const GIVE_WAY_MS: &str = "give_way_ms";
const GIVE_WAY_BUDGET: &str = "give_way_budget";
/// the limit of the log of an arbiter, which no other node has
const BACKLOG: &str = "arbiter_backlog_max_mb";
/// the settings that an arbiter has. it has no client, no backend and no data, so each other one would mislead
const OF_AN_ARBITER: &[&str] = &[
    "node_id",
    "peer_addr",
    "wal_dir",
    "admin_addr",
    "fsync",
    "debug_faults",
    "heartbeat_ms",
    "suspect_ms",
    "lease_ms",
    "max_skew_ms",
    "log_format",
    "drain_delay_ms",
    "drain_timeout_ms",
    "cluster_name",
    BACKLOG,
];
/// the settings of one of the `members`
pub const MEMBER_SETTINGS: &[Setting] = &[
    ("id", true, NODE_ID),
    ("addr", true, Rule::MemberAddress),
    ("role", false, ROLE),
];
/// what the file says about this node in the cluster
const LIST_SETTINGS: &[Setting] = &[("role", false, ROLE), ("join", false, Rule::Flag)];
/// the keys of a file that check_list judges
const LIST_KEYS: &[&str] = &[
    "role",
    "join",
    "peers",
    "members",
    "seeds",
    "peer_addrs",
    "allow_insecure",
    "peer_tls",
    "client_tls",
];
/// what a node is in its cluster
const ROLE: Rule = Rule::Word(&["member", "arbiter"]);
/// the highest id stands for no node
const NODE_ID: Rule = Rule::Number(0, NO_NODE as u64 - 1);

impl Rule {
    fn allows(self, value: &DeValue) -> bool {
        match self {
            Self::Number(first, last) => {
                number(value).is_some_and(|number| (first..=last).contains(&number))
            }
            // nan is in no range
            Self::Decimal(first, last) => {
                decimal(value).is_some_and(|number| (first..=last).contains(&number))
            }
            Self::Word(words) => value.as_str().is_some_and(|word| words.contains(&word)),
            Self::Mode => {
                let mode = value.as_str().and_then(|word| Mode::parse(word.as_bytes()));
                mode.is_some()
            }
            Self::Address => value.as_str().is_some_and(|addr| valid_addr(addr, 1)),
            Self::Backend => {
                value
                    .as_str()
                    .is_some_and(|addr| match addr.strip_prefix(UNIX_PREFIX) {
                        Some(path) => valid_socket(path, SOCKET_PATH),
                        None => valid_addr(addr, 1),
                    })
            }
            // its last part is the name of the file, as it stands
            Self::Socket => value.as_str().is_some_and(|path| {
                let name = path.rsplit('/').next().unwrap_or_default();
                valid_socket(path, CONTROL_PATH) && !matches!(name, "" | "." | "..")
            }),
            Self::Listen => value.as_str().is_some_and(|addr| valid_addr(addr, 0)),
            Self::MemberAddress => value.as_str().is_some_and(member_address),
            Self::Host => value
                .as_str()
                .is_some_and(|host| host.parse::<IpAddr>().is_ok() || valid_name(host)),
            Self::Path | Self::Variable => value.as_str().is_some_and(|text| !text.is_empty()),
            Self::Flag => value.is_bool(),
            Self::ClusterName => value.as_str().is_some_and(|s| {
                (1..=40).contains(&s.len())
                    && !s.starts_with('-')
                    && !s.ends_with('-')
                    && s.bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            }),
        }
    }
}

impl fmt::Display for Rule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(first, last) => write!(f, "a whole number from {first} to {last}"),
            Self::Decimal(first, last) => write!(f, "a number from {first} to {last}"),
            Self::Word(words) => write!(f, "one of {words:?}"),
            Self::Mode => f.write_str(r#"one of ["async", "quorum", "full"]"#),
            Self::Address => f.write_str("a host:port address"),
            Self::Backend => write!(
                f,
                "a host:port address, or {UNIX_PREFIX} and the absolute path of a socket, at most \
                 {SOCKET_PATH} bytes long"
            ),
            Self::Listen => f.write_str("a host:port address, where port 0 takes a free port"),
            Self::MemberAddress => {
                write!(f, "a host:port address of at most {MAX_ADDR_LEN} bytes")
            }
            Self::Host => f.write_str("a host name or an IP address without a port"),
            Self::Path => f.write_str("a path that is not empty"),
            Self::Socket => write!(
                f,
                "the absolute path of a socket, at most {CONTROL_PATH} bytes long"
            ),
            Self::Variable => f.write_str("the name of an environment variable"),
            Self::Flag => f.write_str("true or false"),
            Self::ClusterName => f.write_str(
                "1 to 40 lowercase letters, digits or hyphens, with no hyphen first or last",
            ),
        }
    }
}

#[derive(Debug, Parser)]
#[command(name = "valkeyraft", version = crate::version(), subcommand_negates_reqs = true)]
pub struct Cli {
    /// runs the node of this file
    #[arg(long, value_name = "PATH", required = true)]
    pub config: Option<PathBuf>,
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// checks a configuration file as a start does, and opens nothing
    CheckConfig {
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
    },
    /// asks the running node of a configuration file at its admin_addr and prints the answer. exit code 0:
    /// yes, 1: no or no answer, 2: the file is wrong or names no admin_addr
    Probe {
        question: Question,
        /// with `rollout` only: these nodes are lost, and the question is whether the others go on without
        /// them. ask it at another node. a lost node never starts again with an empty directory
        #[arg(long, value_name = "ID,ID", value_delimiter = ',')]
        without: Vec<NodeId>,
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
    },
    /// recover a stopped data voter as a cluster of one. keep every other node stopped
    RecoverOne {
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
        #[arg(long, value_name = "TEXT")]
        recovery_id: String,
        /// write the recovery. without this flag, show the loss and exit 1 without writing
        #[arg(long)]
        accept_loss: bool,
    },
    /// inspect one log, or check a stopped first start. writes nothing. exit code 0 for yes, 1 for no or unknown
    WalInfo {
        #[arg(required_unless_present = "begin_again")]
        wal_dir: Option<PathBuf>,
        /// stop all nodes first. give every surviving wal_dir of this first start
        #[arg(long, num_args = 1.., value_name = "WAL_DIR", conflicts_with = "wal_dir")]
        begin_again: Vec<PathBuf>,
    },
    /// checks a backup or a base file without a cluster and without a node, and prints what it says. it writes
    /// nothing. exit code 0: the file is whole and this build can import it, 1: it is not, or it cannot
    BackupVerify {
        /// without it: whether the log of --wal alone can build a backend. exit code 0: it can, 1: it cannot
        #[arg(required_unless_present = "wal")]
        file: Option<PathBuf>,
        /// also refuse a stopped log with a write outside the backup, or one that cannot prove its absence. the
        /// line `base` says whether its node could build a backend from the file. it does not change the code
        #[arg(long, value_name = "WAL_DIR")]
        wal: Option<PathBuf>,
        /// the base_dir of that node, when it is not bases in WAL_DIR
        #[arg(long, value_name = "BASE_DIR", requires = "wal")]
        base_dir: Option<PathBuf>,
    },
    /// creates the first WAL segment and base of a new cluster on a stopped node
    Restore {
        #[command(flatten)]
        options: Restore,
    },
    /// opens a cluster again whose administrators cannot sign in: gives the user `default` every right and a
    /// password. asks the running node of a configuration file at its control_socket, as the user of that
    /// node or as root. the password is that of the file, unless an option names another. exit code 0: that
    /// node has applied it, and the others do as they catch up, 1: refused, or the result is unknown, 2: the
    /// file or the command line is wrong
    RecoverAccess {
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
        /// a file with another password, without its last newline. the node files stay as they are
        #[arg(long, value_name = "PATH", conflicts_with = "nopass")]
        password_file: Option<PathBuf>,
        /// lets everybody who reaches a client port sign in as `default`
        #[arg(long)]
        nopass: bool,
    },
}

#[derive(Debug, clap::Args)]
pub struct Restore {
    #[arg(long, value_name = "PATH")]
    pub config: PathBuf,
    #[arg(
        long,
        value_name = "PATH",
        required_unless_present = "rdb",
        conflicts_with = "rdb"
    )]
    pub backup: Option<PathBuf>,
    /// salvage an RDB from a kept backend
    #[arg(long, value_name = "PATH")]
    pub rdb: Option<PathBuf>,
    /// use the same new id on every voter
    #[arg(long)]
    pub restore_id: String,
    #[arg(long, value_name = "ID,ID", value_delimiter = ',')]
    pub voters: Vec<NodeId>,
    /// the level of the cluster that wrote the RDB
    #[arg(long, requires = "rdb")]
    pub level: Option<u16>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Question {
    /// is the process alive, or must it be restarted
    Live,
    /// may clients come to this node
    Ready,
    /// may one member, whichever it is, be stopped now
    Rollout,
    /// what the node knows about itself, in JSON
    Status,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Fsync {
    #[default]
    Always,
    Never,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ClientTls {
    pub addr: String,
    pub cert: PathBuf,
    pub key: PathBuf,
    pub client_ca: Option<PathBuf>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct PeerTls {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub ca: PathBuf,
}

/// an unknown key is refused by the check against SETTINGS, which names its line
#[derive(Clone, Debug, Deserialize)]
pub struct Config {
    pub node_id: NodeId,
    /// what this node was meant to be. the table says what it is
    #[serde(default, rename = "role", deserialize_with = "deserialize_arbiter")]
    pub arbiter: bool,
    pub cluster_name: String,
    /// Empty only when omitted for a TLS-only listener.
    #[serde(default)]
    pub client_addr: String,
    pub client_tls: Option<ClientTls>,
    pub peer_addr: String,
    pub peer_tls: Option<PeerTls>,
    /// empty on an arbiter only
    #[serde(default)]
    pub backend_addr: String,
    pub wal_dir: PathBuf,
    /// where the node answers questions about its health to anybody; None for nowhere
    #[serde(default)]
    pub admin_addr: Option<String>,
    /// where `recover-access` reaches the node (decisions B6); None for nowhere
    #[serde(default)]
    pub control_socket: Option<PathBuf>,
    #[serde(default)]
    pub fsync: Fsync,
    #[serde(default, deserialize_with = "deserialize_mode")]
    pub default_mode: Mode,
    #[serde(default, deserialize_with = "deserialize_reaps")]
    pub apply_reaps: ReapMode,
    #[serde(default)]
    pub debug_faults: bool,
    #[serde(default)]
    pub allow_insecure: BTreeSet<String>,
    #[serde(default = "default_heartbeat_ms")]
    pub heartbeat_ms: u64,
    #[serde(default = "default_suspect_ms")]
    pub suspect_ms: u64,
    #[serde(default = "default_lease_ms")]
    pub lease_ms: u64,
    #[serde(default = "default_max_skew_ms")]
    pub max_skew_ms: u64,
    #[serde(default = "default_read_pool")]
    pub read_pool: usize,
    /// client connections that the node serves at a time
    #[serde(default = "default_max_clients")]
    pub max_clients: usize,
    /// how long a node that was told to stop still serves everything, while /readyz sends clients elsewhere
    #[serde(default)]
    pub drain_delay_ms: u64,
    /// the longest time of a stop after that
    #[serde(default = "default_drain_timeout_ms")]
    pub drain_timeout_ms: u64,
    /// form of the lines on stderr; RUST_LOG sets their level
    #[serde(default)]
    pub log_format: LogFormat,
    /// MiB of output that the node accepts for its open subscribed clients together (decisions B4);
    /// 0 for no such limit
    #[serde(default = "default_subscriber_memory_mb")]
    pub subscriber_memory_mb: usize,
    /// MiB that the clients of the node together may hold in requests that have not run (decisions B4)
    #[serde(default = "default_request_memory_mb")]
    pub request_memory_mb: usize,
    /// how often the background reap scans for expired keys (decisions B8); 0 turns it off, and
    /// keys are then reaped by writes only. the same on every node
    #[serde(default = "default_reap_interval_ms")]
    pub reap_interval_ms: u64,
    /// keys of one background reap entry
    #[serde(default = "default_reap_batch")]
    pub reap_batch: usize,
    /// file holding the password of the initial client user `default` (decisions B6); a trailing
    /// newline is not part of it. the same on every node
    #[serde(default)]
    pub password_file: Option<PathBuf>,
    /// environment variable holding that password, instead of a file
    #[serde(default)]
    pub password_env: Option<String>,
    #[serde(flatten)]
    pub lifecycle: Lifecycle,
    #[serde(flatten)]
    pub order: Order,
    /// address overrides also apply to ids outside the first list
    #[serde(default)]
    pub peer_addrs: BTreeMap<String, String>,
    #[serde(default)]
    pub seeds: Vec<String>,
    /// a node that is added to a running cluster: it has no list, and takes its table from a member
    #[serde(default)]
    pub join: bool,
    /// the other members, with the overrides from peer_addrs
    #[serde(skip)]
    pub peers: Vec<Peer>,
    /// the addresses in the node file before local overrides
    #[serde(skip)]
    pub(crate) members: Vec<Peer>,
    /// the arbiter of that list
    #[serde(skip)]
    pub(crate) first_arbiter: Option<NodeId>,
    /// MiB of the log that an arbiter keeps in memory before it holds the masters back
    #[serde(default = "default_backlog_mb")]
    pub arbiter_backlog_max_mb: u64,
}

/// whether the own writes stand behind those of the others (decisions R17)
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default)]
pub struct Order {
    pub give_way: bool,
    /// the time over which the proposals of the others are counted
    pub give_way_ms: u64,
    /// slots each second that the own proposals may pass, beside those that the others use
    pub give_way_budget: u64,
}

impl Default for Order {
    fn default() -> Self {
        Self {
            give_way: false,
            give_way_ms: 200,
            give_way_budget: 512,
        }
    }
}

impl Order {
    pub(crate) fn ahead(self) -> Option<Ahead> {
        self.give_way.then_some(Ahead {
            span_ms: self.give_way_ms,
            budget_per_s: self.give_way_budget,
        })
    }
}

/// the settings of the log lifecycle (decisions C17)
#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Lifecycle {
    /// lowest slot threshold of a take
    pub base_every_slots: u64,
    /// lowest threshold of a take in bytes of the WAL
    pub base_every_bytes: u64,
    /// the threshold in bytes is at least this part of the newest kept file
    pub base_size_ratio: f64,
    /// highest slot threshold
    pub base_max_slots: u64,
    /// shortest time between two takes
    pub base_min_interval_s: u64,
    /// where the base files are, see Config::base_dir
    pub base_dir: Option<PathBuf>,
    /// an existing directory for the backups of the operator
    pub backup_dir: Option<PathBuf>,
    /// free space in MiB that a backup leaves on its volume
    pub backup_reserve_mb: u64,
    /// how long the store holds for the start of a snapshot
    pub take_hold_ms: u64,
    /// where the node listens for its own backend during a load
    pub feed_listen: String,
    /// the host that the backend dials, see Lifecycle::feed_advertise
    pub feed_advertise: Option<String>,
    /// rate of a donor, 0 for no limit
    pub transfer_rate_mb_s: u64,
    /// how long a donor holds for a requester that it does not hear
    pub transfer_hold_s: u64,
    /// limit of the log above the file in a hold; 0 for twice the distance of the two newest files
    pub transfer_hold_slots: u64,
    /// how long a broken download is kept
    pub transfer_part_keep_s: u64,
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self {
            base_every_slots: 262_144,
            base_every_bytes: 256 << 20,
            base_size_ratio: 0.5,
            base_max_slots: 2_097_152,
            base_min_interval_s: 60,
            base_dir: None,
            backup_dir: None,
            backup_reserve_mb: 2048,
            take_hold_ms: 250,
            feed_listen: "127.0.0.1:0".into(),
            feed_advertise: None,
            transfer_rate_mb_s: 0,
            transfer_hold_s: 60,
            transfer_hold_slots: 0,
            transfer_part_keep_s: 3600,
        }
    }
}

impl Lifecycle {
    /// without a line in the file, the host of feed_listen
    pub fn feed_advertise(&self) -> &str {
        self.feed_advertise.as_deref().unwrap_or_else(|| {
            let listen = self.feed_listen.as_str();
            let host = listen.rsplit_once(':').map_or(listen, |(host, _)| host);
            host.trim_start_matches('[').trim_end_matches(']')
        })
    }
}

/// check_table checks each field against MEMBER_SETTINGS before deserialization
#[derive(Clone, Debug, Deserialize)]
pub struct Peer {
    pub id: NodeId,
    pub addr: String,
}

/// the file after validation, before removing this node from the dial list
#[derive(Deserialize)]
struct NodeFile {
    #[serde(flatten)]
    config: Config,
    #[serde(default)]
    members: Vec<Listed>,
}

#[derive(Deserialize)]
struct Listed {
    #[serde(flatten)]
    peer: Peer,
    #[serde(default, rename = "role", deserialize_with = "deserialize_arbiter")]
    arbiter: bool,
}

/// the text of a node file with two members, for `check-config` and for the start of a new pair
pub(crate) const PAIR: &str = "members: two voters survive no loss. name three members. only a cluster that a restore \
     or a change brought to two can start";

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let config =
            fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        Self::parse(&config).with_context(|| format!("invalid configuration {}", path.display()))
    }

    /// an error names the line, the setting and what is allowed, and never the value: somebody can have
    /// put a password into a wrong place. so it holds no message of the parser or of serde either
    pub fn parse(text: &str) -> Result<Self> {
        let problems = problems(text)?;
        ensure!(problems.is_empty(), "{}", problems.join("; "));
        let NodeFile {
            mut config,
            members,
        } = toml::from_str(text).map_err(|error| {
            let place = error.span().map(|at| line_of(text, at.start));
            anyhow!("{}a value cannot be read", lines(place))
        })?;
        let arbiter = members.iter().find(|listed| listed.arbiter);
        config.first_arbiter = arbiter.map(|listed| listed.peer.id);
        config.members = members.into_iter().map(|listed| listed.peer).collect();
        config.peers = config.members.clone();
        config.peers.retain(|peer| peer.id != config.node_id);
        for peer in &mut config.peers {
            if let Some(addr) = config.peer_addrs.get(&peer.id.to_string()) {
                peer.addr.clone_from(addr);
            }
        }
        Ok(config)
    }

    /// for the commands that write or read data
    pub fn of_a_member(self) -> Result<Self> {
        ensure!(
            !self.arbiter,
            "role: an arbiter holds no data. Run this command with the file of a member"
        );
        Ok(self)
    }

    /// the file override, the newest table, then the first list
    pub(crate) fn peer_address(&self, id: NodeId, hint: &str) -> String {
        if let Some(addr) = self.peer_addrs.get(&id.to_string()) {
            addr.clone()
        } else if !hint.is_empty() {
            hint.to_owned()
        } else {
            self.peers
                .iter()
                .find(|peer| peer.id == id)
                .map(|peer| peer.addr.clone())
                .unwrap_or_default()
        }
    }

    /// a missing mount is an error of the start, not of the first backup. the path is
    /// not told, as no value of the file is
    pub(crate) fn check_backup_dir(&self) -> Result<()> {
        let Some(dir) = &self.lifecycle.backup_dir else {
            return Ok(());
        };
        let writable = rustix::fs::access(dir, Access::WRITE_OK | Access::EXEC_OK).is_ok();
        ensure!(
            dir.is_dir() && writable,
            "backup_dir must be an existing directory that can be written"
        );
        Ok(())
    }

    /// whether a link of the nodes may end at this address (docs/decisions.md, section 7)
    fn may_link(&self, addr: &str) -> bool {
        self.peer_tls.is_some() || self.allow_insecure.contains("peers") || loopback(addr)
    }

    /// why this node brings no such address into the table of members
    pub(crate) fn wrong_address(&self, addr: &str) -> Option<String> {
        if !member_address(addr) {
            return Some(format!("the address must be {}", Rule::MemberAddress));
        }
        let open = "the address must be on loopback, or peer_tls or allow_insecure = [\"peers\"] is needed";
        (!self.may_link(addr)).then(|| open.into())
    }

    /// the log can name an address that the file does not. before the first dial
    pub(crate) fn check_table(&self, members: &[(NodeId, String)]) -> Result<()> {
        for (id, hint) in members {
            let addr = self.peer_address(*id, hint);
            ensure!(
                addr.is_empty() || self.may_link(&addr),
                "peers: the table of members has an address of node {id} that is not on loopback: configure peer_tls, \
                 give node {id} a loopback address in peer_addrs or set allow_insecure = [\"peers\"]"
            );
        }
        Ok(())
    }

    pub(crate) fn check_listeners(&self) -> Result<()> {
        ensure!(
            self.may_link(&self.peer_addr)
                && self.peers.iter().all(|peer| self.may_link(&peer.addr))
                && self.seeds.iter().all(|addr| self.may_link(addr)),
            "peers: configure peer_tls, use loopback for peer_addr, all peer addresses and seeds or set allow_insecure = [\"peers\"]. \
             To turn peer TLS on later, all nodes must be stopped together"
        );
        ensure!(
            self.allow_insecure.contains("clients")
                || ((self.client_addr.is_empty() || loopback(&self.client_addr))
                    && self
                        .client_tls
                        .as_ref()
                        .is_none_or(|tls| loopback(&tls.addr)))
                || (self.client_addr.is_empty()
                    && self
                        .client_tls
                        .as_ref()
                        .is_some_and(|tls| tls.client_ca.is_some()))
                || self.password_file.is_some()
                || self.password_env.is_some(),
            "clients: use loopback for client_addr and client_tls.addr, use client_tls.client_ca without client_addr, set password_file or password_env, or set allow_insecure = [\"clients\"]"
        );
        Ok(())
    }

    /// what does not stop a start, but an operator should repair
    pub(crate) fn warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        if self.peers.len() == 1 {
            // only the log says whether it starts
            warnings.push(PAIR.into());
        }
        if self
            .admin_addr
            .as_deref()
            .is_some_and(|addr| !loopback(addr))
        {
            warnings.push(
                "admin_addr has no authentication or TLS. Keep it on a private network".into(),
            );
        }
        for part in &self.allow_insecure {
            warnings.push(format!(
                "allow_insecure permits an unprotected connection for {part}"
            ));
        }
        if !self.client_addr.is_empty()
            && !loopback(&self.client_addr)
            && (self.password_file.is_some() || self.password_env.is_some())
        {
            warnings.push("clients: passwords travel in clear text on this listener".into());
        }
        if let Some(path) = &self.password_file
            && fs::metadata(path).is_ok_and(|file| file.permissions().mode() & 0o004 != 0)
        {
            warnings.push("every user of this host can read the file of password_file".into());
        }
        for (name, dir) in [
            ("wal_dir", Some(self.wal_dir.as_path())),
            ("wal_dir/log", Some(&self.wal_dir.join("log"))),
            ("base_dir", Some(&self.base_dir())),
            ("backup_dir", self.lifecycle.backup_dir.as_deref()),
        ] {
            if dir.is_some_and(wide_mode) {
                warnings.push(format!(
                    "{name} or a file in it permits group or other access. Check for mode 0700 on directories and 0600 on files"
                ));
            }
        }
        if let Some(dir) = &self.lifecycle.backup_dir
            && device(dir).is_some_and(|found| Some(found) == device(&self.wal_dir))
        {
            warnings.push(
                "backup_dir and wal_dir are on one file system: backups can fill the volume of the log"
                    .into(),
            );
        }
        if let Some(dir) = &self.lifecycle.backup_dir
            && fs::metadata(dir).is_ok_and(|dir| {
                dir.mode() & 0o022 != 0 || ![0, geteuid().as_raw()].contains(&dir.uid())
            })
        {
            warnings.push(
                "others than the user of the node can write in backup_dir, and put another file in the \
                 place of a backup"
                    .into(),
            );
        }
        warnings
    }

    /// without a line in the file, a directory in wal_dir
    pub fn base_dir(&self) -> PathBuf {
        let base_dir = self.lifecycle.base_dir.clone();
        base_dir.unwrap_or_else(|| self.wal_dir.join("bases"))
    }

    /// subscriber_memory_mb in bytes
    pub fn subscriber_memory(&self) -> usize {
        self.subscriber_memory_mb * 1024 * 1024
    }

    /// request_memory_mb in bytes
    pub fn request_memory(&self) -> usize {
        self.request_memory_mb * 1024 * 1024
    }

    /// SHA-256 hex of the configured password, read now from its file or environment variable;
    /// None without one. the password itself is never kept or printed
    pub fn password_hash(&self) -> Result<Option<String>> {
        let secret = match (&self.password_file, &self.password_env) {
            (Some(path), _) => {
                let hash = hash_of_file(path).context("read the file of password_file")?;
                return Ok(Some(hash));
            }
            (None, Some(var)) => std::env::var_os(var)
                .context("the environment variable that password_env names is not set")?
                .into_vec(),
            (None, None) => return Ok(None),
        };
        hash_of(&secret).map(Some)
    }
}

/// SHA-256 hex of the password in a file; one trailing newline is not part of it
pub(crate) fn hash_of_file(path: &Path) -> Result<String> {
    let mut secret = fs::read(path)?;
    if secret.last() == Some(&b'\n') {
        secret.pop();
        if secret.last() == Some(&b'\r') {
            secret.pop();
        }
    }
    hash_of(&secret)
}

/// check the directory and its regular files without following links in it
fn wide_mode(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|dir| dir.mode() & 0o077 != 0)
        || fs::read_dir(path).is_ok_and(|entries| {
            entries.flatten().any(|entry| {
                entry
                    .metadata()
                    .is_ok_and(|file| file.is_file() && file.mode() & 0o077 != 0)
            })
        })
}

/// the file system of a path, or of the nearest directory above it that is there
fn device(path: &Path) -> Option<u64> {
    let path = std::path::absolute(path).ok()?;
    let found = path.ancestors().find_map(|path| fs::metadata(path).ok())?;
    Some(found.dev())
}

fn hash_of(secret: &[u8]) -> Result<String> {
    ensure!(!secret.is_empty(), "the configured password is empty");
    Ok(valkeyraft_cmd::acl::password_hash(secret))
}

/// everything that is wrong in a file, in the order of its lines. an error for a text that is not TOML
fn problems(text: &str) -> Result<Vec<String>> {
    let table = DeTable::parse(text).map_err(|error| {
        let place = error.span().map(|at| line_of(text, at.start));
        anyhow!("{}not TOML, or a key that is there twice", lines(place))
    })?;
    let table = table.get_ref();
    let mut problems = Vec::new();

    let arbiter = is_arbiter(table);
    let absent: Vec<&str> = if arbiter {
        let names = SETTINGS.iter().map(|setting| setting.0);
        names.filter(|name| !OF_AN_ARBITER.contains(name)).collect()
    } else if table.contains_key("client_tls") && !table.contains_key("client_addr") {
        vec!["client_addr"]
    } else {
        vec![]
    };
    check_table(text, table, ("", None), SETTINGS, &absent, &mut problems);
    // on an arbiter each of the three keys is refused by itself
    let alone = !arbiter && !table.contains_key("give_way");
    for (wrong, name, problem) in [
        (
            arbiter,
            "client_tls",
            "client_tls must be absent on an arbiter",
        ),
        (
            !arbiter,
            BACKLOG,
            "arbiter_backlog_max_mb is for an arbiter only",
        ),
        (
            alone,
            GIVE_WAY_MS,
            "give_way_ms has no effect without give_way",
        ),
        (
            alone,
            GIVE_WAY_BUDGET,
            "give_way_budget has no effect without give_way",
        ),
    ] {
        if wrong && table.contains_key(name) {
            problems.push((line_of_key(text, table, &[name]), problem.into()));
        }
    }
    check_list(text, table, &mut problems);
    if let Some(tls) = table.get("client_tls") {
        let place = line_of_key(text, table, &["client_tls"]);
        if let Some(files) = tls.get_ref().as_table() {
            let settings = [
                ("addr", true, Rule::Address),
                ("cert", true, Rule::Path),
                ("key", true, Rule::Path),
                ("client_ca", false, Rule::Path),
            ];
            check_table(
                text,
                files,
                ("client_tls.", place),
                &settings,
                &[],
                &mut problems,
            );
        } else {
            problems.push((
                place,
                "client_tls must be a table with addr, cert and key".into(),
            ));
        }
    }
    if let Some(tls) = table.get("peer_tls") {
        let place = line_of_key(text, table, &["peer_tls"]);
        if let Some(files) = tls.get_ref().as_table() {
            let paths = ["cert", "key", "ca"].map(|key| (key, true, Rule::Path));
            check_table(
                text,
                files,
                ("peer_tls.", place),
                &paths,
                &[],
                &mut problems,
            );
        } else {
            problems.push((
                place,
                "peer_tls must be a table with cert, key and ca".into(),
            ));
        }
    }

    if table.contains_key("password_file") && table.contains_key("password_env") {
        let problem = "set at most one of password_file and password_env";
        let place = line_of_key(text, table, &["password_file", "password_env"]);
        problems.push((place, problem.into()));
    }
    let debug_faults = table
        .get("debug_faults")
        .and_then(|on| on.get_ref().as_bool());
    let timer = |name, default| {
        table
            .get(name)
            .map_or(Some(default), |ms| number(ms.get_ref()))
    };
    let timers = (
        timer("heartbeat_ms", default_heartbeat_ms()),
        timer("suspect_ms", default_suspect_ms()),
        timer("lease_ms", default_lease_ms()),
    );
    let never = table.get("fsync").and_then(|word| word.get_ref().as_str()) == Some("never");
    if arbiter && never && debug_faults != Some(true) {
        let problem = "fsync must be \"always\" on an arbiter: a vote that it forgets can cost an answered write";
        problems.push((line_of_key(text, table, &["fsync"]), problem.into()));
    }
    // a smaller ratio evicts healthy nodes again and again. a test node with fault hooks may lose its
    // lease before it leaves the view of the others. each relation needs its own two timers only, so a
    // third one that cannot be read does not hide it
    let (heartbeat, suspect, lease) = timers;
    let frequent = heartbeat.zip(suspect);
    let leased = suspect.zip(lease);
    if frequent.is_some_and(|(heartbeat, suspect)| heartbeat.saturating_mul(3) > suspect)
        || (leased.is_some_and(|(suspect, lease)| suspect > lease) && debug_faults != Some(true))
    {
        let problem = format!(
            "heartbeat_ms * 3 <= suspect_ms <= lease_ms does not hold (without a line in the file \
             they are {}, {} and {})",
            default_heartbeat_ms(),
            default_suspect_ms(),
            default_lease_ms()
        );
        let place = line_of_key(text, table, &["heartbeat_ms", "suspect_ms", "lease_ms"]);
        problems.push((place, problem));
    }
    problems.sort_by_key(|&(line, _)| line.unwrap_or(usize::MAX));
    let problems = problems.into_iter();
    let problems = problems.map(|(line, problem)| format!("{}{problem}", lines(line)));
    Ok(problems.collect())
}

/// the keys of one table against its settings. `prefix` and `place` are the name and the line of
/// a table in a list, and `absent` are the settings that the file must not have
fn check_table(
    text: &str,
    table: &DeTable,
    (prefix, place): (&str, Option<usize>),
    settings: &[Setting],
    absent: &[&str],
    problems: &mut Problems,
) {
    for (key, value) in table {
        let name: &Cow<str> = key.get_ref();
        let problem = match settings.iter().find(|setting| setting.0 == name) {
            Some((name, ..)) if absent.contains(name) => {
                format!("{prefix}{name} must be absent on an arbiter")
            }
            Some((_, _, rule)) if rule.allows(value.get_ref()) => continue,
            Some((name, _, rule)) => format!("{prefix}{name} must be {rule}"),
            None if prefix.is_empty() && LIST_KEYS.contains(&name.as_ref()) => continue,
            None => format!("unknown field `{prefix}{}`", name.escape_debug()),
        };
        problems.push((Some(line_of(text, key.span().start)), problem));
    }
    for (name, required, _) in settings {
        if *required && !table.contains_key(*name) && !absent.contains(name) {
            problems.push((place, format!("missing field `{prefix}{name}`")));
        }
    }
}

/// the member list and the keys around it
fn check_list(text: &str, table: &DeTable, problems: &mut Problems) {
    let line = |name| line_of_key(text, table, &[name]);
    if let Some(parts) = table.get("allow_insecure") {
        let mut seen = BTreeSet::new();
        let valid = parts.get_ref().as_array().is_some_and(|parts| {
            parts.iter().all(|part| match part.get_ref().as_str() {
                Some(name @ ("peers" | "clients" | "backend")) => seen.insert(name),
                _ => false,
            })
        });
        if !valid {
            let rule =
                "allow_insecure must be a list of peers, clients or backend without duplicates";
            problems.push((line("allow_insecure"), rule.into()));
        } else if is_arbiter(table) && seen.iter().any(|part| *part != "peers") {
            let rule = "allow_insecure must be [\"peers\"] on an arbiter, or absent";
            problems.push((line("allow_insecure"), rule.into()));
        }
    }
    for &(name, _, rule) in LIST_SETTINGS {
        if table
            .get(name)
            .is_some_and(|value| !rule.allows(value.get_ref()))
        {
            problems.push((line(name), format!("{name} must be {rule}")));
        }
    }
    let join = table.get("join").and_then(|join| join.get_ref().as_bool()) == Some(true);
    check_seeds(text, table, problems);
    check_peer_addrs(text, table, problems);

    if table.contains_key("peers") {
        let problem = "peers is no longer supported. Use [[members]] with id and addr for every node, including node_id";
        problems.push((line("peers"), problem.into()));
    }
    if table.contains_key("members") {
        if join {
            problems.push((
                line("members"),
                "members must be absent when join is set".into(),
            ));
        } else {
            check_members(text, table, problems);
        }
    } else if !join && !table.contains_key("peers") {
        problems.push((None, "missing field `members`".into()));
    }
}

/// the member list includes this node
fn check_members(text: &str, table: &DeTable, problems: &mut Problems) {
    let list_line = line_of_key(text, table, &["members"]);
    let Some(members) = tables(table, "members") else {
        let problem = "members must be tables, [[members]]";
        problems.push((list_line, problem.into()));
        return;
    };
    let before = problems.len();
    for &(place, settings) in &members {
        let place = ("members.", Some(line_of(text, place)));
        check_table(text, settings, place, MEMBER_SETTINGS, &[], problems);
    }
    // the rules of the list as a whole need entries that can be read
    if problems.len() > before {
        return;
    }

    let own = table.get("node_id").and_then(|id| number(id.get_ref()));
    let mut ids = BTreeSet::new();
    let mut arbiters = 0;
    let mut listed = false;
    for &(place, settings) in &members {
        let id = settings.get("id").and_then(|id| number(id.get_ref()));
        let role = settings
            .get("role")
            .and_then(|role| role.get_ref().as_str());
        let at = |name| Some(line_of_key(text, settings, &[name]).unwrap_or(line_of(text, place)));
        if !ids.insert(id) {
            problems.push((at("id"), "members.id is there twice".into()));
        }
        arbiters += usize::from(role == Some("arbiter"));
        if own.is_some() && id == own {
            listed = true;
            if (role == Some("arbiter")) != is_arbiter(table) {
                let problem = "role differs from members.role of the entry of node_id";
                problems.push((at("role"), problem.into()));
            }
        }
    }
    let list = [
        (arbiters > 1, "members: at most one arbiter".into()),
        (
            arbiters == 1 && members.len() != 3,
            "members: an arbiter is the third one beside two members".into(),
        ),
        (
            members.len() > MAX_VOTERS,
            format!("members: at most {MAX_VOTERS} voters"),
        ),
        (
            members.len() < 2,
            "members: a new cluster needs at least 3 voters".into(),
        ),
        (
            own.is_some() && !listed,
            "members: no entry has the id of node_id".into(),
        ),
    ];
    let wrong = list.into_iter().filter(|(wrong, _)| *wrong);
    problems.extend(wrong.map(|(_, problem)| (list_line, problem)));
}

fn check_seeds(text: &str, table: &DeTable, problems: &mut Problems) {
    let Some(seeds) = table.get("seeds") else {
        return;
    };
    let rule = Rule::MemberAddress;
    let Some(seeds) = seeds.get_ref().as_array() else {
        let problem = "seeds must be a list of addresses";
        problems.push((line_of_key(text, table, &["seeds"]), problem.into()));
        return;
    };
    if seeds.len() > 64 {
        let problem = "seeds must have at most 64 addresses";
        problems.push((line_of_key(text, table, &["seeds"]), problem.into()));
        return;
    }
    for seed in seeds.iter().filter(|seed| !rule.allows(seed.get_ref())) {
        let place = Some(line_of(text, seed.span().start));
        problems.push((place, format!("each of seeds must be {rule}")));
    }
}

/// an error names no key of the map: it is a value of the file as much as an address
fn check_peer_addrs(text: &str, table: &DeTable, problems: &mut Problems) {
    let Some(addrs) = table.get("peer_addrs") else {
        return;
    };
    let Some(addrs) = addrs.get_ref().as_table() else {
        let problem = "peer_addrs must be a table of node ids and addresses";
        problems.push((line_of_key(text, table, &["peer_addrs"]), problem.into()));
        return;
    };
    let rule = Rule::MemberAddress;
    for (key, addr) in addrs {
        let id: &str = key.get_ref();
        // as to_string() writes it, so that two keys cannot name one node
        let canonical = id
            .parse::<NodeId>()
            .is_ok_and(|node| node != NO_NODE && node.to_string() == id);
        let problem = if !canonical {
            format!("a key of peer_addrs must be a node id, {NODE_ID}")
        } else if !rule.allows(addr.get_ref()) {
            format!("each of peer_addrs must be {rule}")
        } else {
            continue;
        };
        problems.push((Some(line_of(text, key.span().start)), problem));
    }
}

fn is_arbiter(table: &DeTable) -> bool {
    let role = table.get("role").and_then(|role| role.get_ref().as_str());
    role == Some("arbiter")
}

/// the tables of a list with the place of each in the text; none when the key holds something else
fn tables<'a, 'i>(table: &'a DeTable<'i>, name: &str) -> Option<Vec<(usize, &'a DeTable<'i>)>> {
    let list = table.get(name)?.get_ref().as_array()?;
    let tables = list
        .iter()
        .map(|item| Some((item.span().start, item.get_ref().as_table()?)));
    tables.collect()
}

/// the last line of the file that has one of these keys
fn line_of_key(text: &str, table: &DeTable, names: &[&str]) -> Option<usize> {
    let keys = table
        .keys()
        .filter(|key| names.contains(&key.get_ref().as_ref()));
    keys.map(|key| line_of(text, key.span().start)).max()
}

fn number(value: &DeValue) -> Option<u64> {
    let value = value.as_integer()?;
    u64::from_str_radix(value.as_str(), value.radix()).ok()
}

/// a fraction, or a whole number as number() reads it
fn decimal(value: &DeValue) -> Option<f64> {
    match value.as_float() {
        Some(float) => float.as_str().parse().ok(),
        None => number(value).map(|whole| whole as f64),
    }
}

fn line_of(text: &str, at: usize) -> usize {
    text.bytes().take(at).filter(|&byte| byte == b'\n').count() + 1
}

fn lines(place: Option<usize>) -> String {
    place.map_or_else(String::new, |line| format!("line {line}: "))
}

fn default_heartbeat_ms() -> u64 {
    50
}

fn default_suspect_ms() -> u64 {
    500
}

pub(crate) fn default_lease_ms() -> u64 {
    1500
}

fn default_max_skew_ms() -> u64 {
    2000
}

fn default_read_pool() -> usize {
    8
}

fn default_max_clients() -> usize {
    1024
}

fn default_drain_timeout_ms() -> u64 {
    8000
}

fn default_subscriber_memory_mb() -> usize {
    1024
}

fn default_request_memory_mb() -> usize {
    512
}

fn default_reap_interval_ms() -> u64 {
    1000
}

fn default_reap_batch() -> usize {
    256
}

fn deserialize_reaps<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ReapMode, D::Error> {
    String::deserialize(deserializer)?
        .parse()
        .map_err(de::Error::custom)
}

fn default_backlog_mb() -> u64 {
    1024
}

fn deserialize_arbiter<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    match String::deserialize(deserializer)?.as_str() {
        "member" => Ok(false),
        "arbiter" => Ok(true),
        _ => Err(de::Error::custom("expected member or arbiter")),
    }
}

fn deserialize_mode<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Mode, D::Error> {
    let mode = String::deserialize(deserializer)?;
    Mode::parse(mode.as_bytes()).ok_or_else(|| de::Error::custom("expected async, quorum, or full"))
}

fn loopback(addr: &str) -> bool {
    addr.parse::<SocketAddr>()
        .is_ok_and(|socket| socket.ip().is_loopback())
}

pub(crate) fn member_address(addr: &str) -> bool {
    addr.len() <= MAX_ADDR_LEN && valid_addr(addr, 1)
}

fn valid_addr(addr: &str, least_port: u16) -> bool {
    if let Ok(socket) = addr.parse::<SocketAddr>() {
        return socket.port() >= least_port;
    }
    let Some((host, port)) = addr.rsplit_once(':') else {
        return false;
    };
    port.bytes().all(|byte| byte.is_ascii_digit())
        && port.parse::<u16>().is_ok_and(|port| port >= least_port)
        && valid_name(host)
}

fn valid_socket(path: &str, longest: usize) -> bool {
    path.starts_with('/') && path.len() <= longest && !path.contains('\0')
}

fn valid_name(host: &str) -> bool {
    let host = host.strip_suffix('.').unwrap_or(host);
    host.len() <= 253
        && host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        })
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn clients_require_protection_on_both_listeners() {
        let file = |plain: &str, tls: &str, extra: &str| {
            Config::parse(&format!(
                "node_id=0\ncluster_name='test'\npeer_addr='127.0.0.1:1'\nbackend_addr='a:1'\nwal_dir='w'\n\
            members=[{{id=0,addr='127.0.0.1:1'}},{{id=1,addr='127.0.0.1:2'}},{{id=2,addr='127.0.0.1:3'}}]\n\
            {plain}\n{tls}\n{extra}"
            ))
        };
        let public = "client_tls={addr='a:2',cert='c',key='k'}";
        let mutual = "client_tls={addr='a:2',cert='c',key='k',client_ca='roots'}";
        let local = "client_addr='127.0.0.1:2'";
        let network = "client_addr='a:3'";
        let password = "password_env='SOURCE'";
        assert!(file("", "", "").is_err());
        for (plain, tls, extra, safe, warn) in [
            ("", public, "", false, false),
            ("", mutual, "", true, false),
            (local, mutual, "", false, false),
            (network, mutual, "", false, false),
            (
                local,
                "client_tls={addr='[::1]:3',cert='c',key='k'}",
                "",
                true,
                false,
            ),
            ("", public, password, true, false),
            (network, public, password, true, true),
            (network, public, "allow_insecure=['clients']", true, false),
        ] {
            let cfg = file(plain, tls, extra).unwrap();
            assert_eq!(cfg.check_listeners().is_ok(), safe, "{plain} {tls} {extra}");
            assert_eq!(
                cfg.warnings().iter().any(|w| w.contains("clear text")),
                warn
            );
        }
    }

    pub(crate) fn config(extra: &str) -> Result<Config> {
        Config::parse(&format!(
            "node_id = 0\nclient_addr = \"127.0.0.1:7000\"\npeer_addr = \"127.0.0.1:7100\"\n\
             backend_addr = \"127.0.0.1:6380\"\nwal_dir = \"w\"\n{extra}\ncluster_name = \"test\"\n\
             [[members]]\nid = 0\naddr = \"127.0.0.1:7100\"\n\
             [[members]]\nid = 1\naddr = \"127.0.0.1:7101\"\n[[members]]\nid = 2\naddr = \"127.0.0.1:7102\"\n"
        ))
    }

    /// docs/operations/configure.md has a row for each key, with the range that the check allows
    #[test]
    fn the_guide_has_each_key_of_the_node_file_and_no_other() {
        let root = std::env::var("CARGO_MANIFEST_DIR").expect("run by cargo");
        let page = fs::read_to_string(root + "/../../docs/operations/configure.md").unwrap();
        let rows: BTreeMap<_, _> = page
            .lines()
            .filter_map(|row| row.strip_prefix("| `")?.split_once('`'))
            .collect();
        let mut keys: BTreeSet<String> = LIST_KEYS.iter().map(|key| (*key).into()).collect();
        keys.extend(["cert", "key", "ca"].map(|key| format!("peer_tls.{key}")));
        keys.extend(["addr", "cert", "key", "client_ca"].map(|key| format!("client_tls.{key}")));
        let own = SETTINGS.iter().map(|setting| ("", setting));
        for (prefix, (key, required, rule)) in
            own.chain(MEMBER_SETTINGS.iter().map(|setting| ("members.", setting)))
        {
            let key = format!("{prefix}{key}");
            let row = rows
                .get(key.as_str())
                .unwrap_or_else(|| panic!("no row for {key}"));
            assert_eq!(row.contains("| Required |"), *required, "{key}");
            if let Rule::Number(first, last) = rule
                && !key.ends_with("id")
            {
                assert!(row.contains(&format!("{first} to {last}")), "{key}: {rule}");
            }
            keys.insert(key);
        }
        assert!(rows.keys().copied().eq(keys.iter().map(String::as_str)));
        for (key, row) in &rows {
            assert!(!row.contains("No effect yet"), "{key}");
        }
    }

    #[test]
    fn a_node_id_is_a_u16_below_the_one_that_stands_for_no_node() {
        let rule = "must be a whole number from 0 to 65534";
        let own = "line 7: members: no entry has the id of node_id";
        for (node, named) in [
            (65_534, own.to_owned()),
            (65_535, format!("line 1: node_id {rule}; {own}")),
        ] {
            let error = Config::parse(&format!(
                "node_id = {node}\nclient_addr = \"a:1\"\npeer_addr = \"a:2\"\n\
                 backend_addr = \"a:3\"\nwal_dir = \"w\"\ncluster_name = \"test\"\n\
                 members = [{{id = 0, addr = \"a:2\"}}, {{id = 1, addr = \"b:2\"}}, {{id = 2, addr = \"c:2\"}}]\n"
            ))
            .unwrap_err();
            assert_eq!(error.to_string(), named);
        }
    }

    /// cluster_name is a dns label
    #[test]
    fn a_cluster_name_has_no_hyphen_at_an_end() {
        let file = |name: &str| {
            Config::parse(&format!(
                "cluster_name = \"{name}\"\nnode_id = 0\nclient_addr = \"a:1\"\npeer_addr = \"a:1\"\n\
                 backend_addr = \"a:1\"\nwal_dir = \"w\"\n\
                 [[members]]\nid = 0\naddr = \"a:1\"\n\
                 [[members]]\nid = 1\naddr = \"a:1\"\n[[members]]\nid = 2\naddr = \"a:1\"\n"
            ))
        };
        file("a-1").unwrap();
        for name in ["-a", "a-"] {
            assert_eq!(
                file(name).expect_err(name).to_string(),
                "line 1: cluster_name must be 1 to 40 lowercase letters, digits or hyphens, with no \
                 hyphen first or last",
                "{name}"
            );
        }
    }

    /// each line of a file starts the node or gives the named error
    #[test]
    fn a_setting_is_accepted_or_named_in_the_error() {
        let accepted = [
            "",
            "max_clients = 1",
            "max_clients = 65000",
            "request_memory_mb = 64",
            "request_memory_mb = 1048576",
            "log_format = \"text\"",
            "log_format = \"json\"",
            "heartbeat_ms = 100\nsuspect_ms = 300\nlease_ms = 300",
            "debug_faults = true\nsuspect_ms = 10000\nlease_ms = 1000",
        ];
        for extra in accepted {
            config(extra).unwrap();
        }
        let timers = "line 6: heartbeat_ms * 3 <= suspect_ms <= lease_ms does not hold";
        let mode = r#"line 6: default_mode must be one of ["async", "quorum", "full"]"#;
        let clients = "line 6: max_clients must be a whole number from 1 to 65000";
        let requests = "line 6: request_memory_mb must be a whole number from 64 to 1048576";
        for (extra, named) in [
            ("max_clients = 0", clients),
            ("max_clients = 65001", clients),
            ("max_clients = -1", clients),
            ("max_clients = 1.5", clients),
            ("max_clients = \"9\"", clients),
            ("request_memory_mb = 0", requests),
            ("request_memory_mb = 63", requests),
            ("request_memory_mb = 1048577", requests),
            (
                "log_format = \"xml\"",
                "line 6: log_format must be one of [\"text\", \"json\"]",
            ),
            (
                "debug_faults = 1",
                "line 6: debug_faults must be true or false",
            ),
            (
                "password_env = \"\"",
                "line 6: password_env must be the name of an environment variable",
            ),
            (
                "password_env = \"A\"\npassword_file = \"b\"",
                "line 7: set at most one of password_file and password_env",
            ),
            (
                "drain_timeout_ms = 3999",
                "line 6: drain_timeout_ms must be a whole number from 4000 to 600000",
            ),
            (
                "drain_delay_ms = 600001",
                "line 6: drain_delay_ms must be a whole number from 0 to 600000",
            ),
            ("max_clients = 5\nmax_clients = 6", "line 7: not TOML"),
            ("members = 5", "not TOML"),
            ("default_mode = \"fast\"", mode),
            ("default_mode = 1", mode),
            ("heartbeat_ms = 167", timers),
            ("lease_ms = 499", timers),
            ("suspect_ms = 149\ndebug_faults = true", timers),
            // a timer that cannot be read hides only the relation that needs it
            (
                "heartbeat_ms = -1\nsuspect_ms = 500\nlease_ms = 100",
                "line 6: heartbeat_ms must be a whole number from 1 to 1200000; line 8: heartbeat_ms * 3 \
                 <= suspect_ms <= lease_ms does not hold",
            ),
            (
                "heartbeat_ms = 200\nsuspect_ms = 500\nlease_ms = -1",
                "line 8: lease_ms must be a whole number from 1 to 3600000; line 8: heartbeat_ms * 3 \
                 <= suspect_ms <= lease_ms does not hold",
            ),
            // all of them in one message
            (
                "max_clients = 0\nlease_ms = 100\nx = 1",
                "from 1 to 65000; line 7: heartbeat_ms * 3 <= suspect_ms <= lease_ms does not hold \
                 (without a line in the file they are 50, 500 and 1500); line 8: unknown field `x`",
            ),
            // settings of the design whose behaviour does not exist yet
            ("[peer_tls]", "missing field `peer_tls.cert`"),
            (
                "peer_tls = {cert='c', ca='ca'}",
                "missing field `peer_tls.key`",
            ),
            (
                "peer_tls = {cert='c', key='k'}",
                "missing field `peer_tls.ca`",
            ),
            (
                "peer_tls = {secret='oops'}",
                "unknown field `peer_tls.secret`",
            ),
            ("[client_tls]", "missing field `client_tls.addr`"),
            (
                "client_tls = {addr='a:1',cert='c'}",
                "missing field `client_tls.key`",
            ),
            ("client_tls = {ca='wrong'}", "unknown field `client_tls.ca`"),
            ("admin_adr = \"a:1\"", "unknown field `admin_adr`"),
        ] {
            let error = config(extra).expect_err(extra).to_string();
            assert!(error.contains(named), "{extra}: {error}");
        }
        let defaults = config("").unwrap();
        assert_eq!(
            (defaults.max_clients, defaults.log_format),
            (1024, LogFormat::Text)
        );
        assert_eq!(
            (defaults.drain_delay_ms, defaults.drain_timeout_ms),
            (0, 8000)
        );
        assert_eq!(defaults.request_memory(), 512 << 20);
    }

    #[test]
    fn insecure_parts_must_be_named_once() {
        let admin = config("admin_addr = \"0.0.0.0:7200\"").unwrap();
        admin.check_listeners().unwrap();
        assert!(admin.warnings()[0].contains("admin_addr"));
        for list in ["[]", r#"["clients", "backend", "peers"]"#] {
            let c = config(&format!("allow_insecure = {list}")).unwrap();
            assert_eq!(c.warnings().len(), if list == "[]" { 0 } else { 3 });
        }
        for list in [
            "1",
            "[1]",
            r#""clients""#,
            r#"["private"]"#,
            r#"["peers", "peers"]"#,
        ] {
            let error = config(&format!("allow_insecure = {list}"))
                .unwrap_err()
                .to_string();
            assert!(
                error.starts_with("line 6: allow_insecure must be"),
                "{error}"
            );
            assert!(!error.contains("private"));
        }
    }

    /// the address of the backend is a port, or a path that the platform takes for a unix socket
    #[test]
    fn the_backend_can_be_a_unix_socket() {
        use std::os::unix::net::SocketAddr;

        let file = |client: &str, backend: &str| {
            let config = Config::parse(&format!(
                "node_id = 0\ncluster_name = \"test\"\nclient_addr = \"{client}\"\npeer_addr = \"a:1\"\n\
                 backend_addr = \"{backend}\"\nwal_dir = \"w\"\n\
                 [[members]]\nid = 0\naddr = \"a:1\"\n\
                 [[members]]\nid = 1\naddr = \"b:1\"\n[[members]]\nid = 2\naddr = \"c:1\"\n"
            ));
            config.map(|config| config.backend_addr)
        };
        let path = |bytes| format!("/{}", "s".repeat(bytes - 1));
        let longest = format!("unix:{}", path(SOCKET_PATH));
        for addr in ["127.0.0.1:6380", "unix:/run/v.sock", &longest] {
            assert_eq!(file("a:2", addr).unwrap(), addr);
        }
        assert!(SocketAddr::from_pathname(path(SOCKET_PATH)).is_ok());
        assert!(SocketAddr::from_pathname(path(SOCKET_PATH + 1)).is_err());
        let too_long = format!("unix:{}", path(SOCKET_PATH + 1));
        for addr in [
            "unix:",
            "unix:run/v.sock",
            "unix:6379",
            "unix:/a\\u0000b",
            &too_long,
            "/run/v.sock",
            "a:0",
        ] {
            let error = file("a:2", addr).expect_err(addr).to_string();
            let named = format!(
                "line 5: backend_addr must be a host:port address, or unix: and the absolute path of a \
                 socket, at most {SOCKET_PATH} bytes long"
            );
            assert_eq!(error, named, "{addr}");
        }
        assert!(file("unix:/s", "a:1").is_err(), "for the backend only");
    }

    #[test]
    fn control_socket_is_an_absolute_path_of_at_most_100_bytes() {
        let path = |bytes: usize| format!("/{}", "s".repeat(bytes - 1));
        for good in ["/run/vr/c.sock", "/s", "/run/../c", &path(100)] {
            let c = config(&format!("control_socket = {good:?}")).unwrap();
            assert_eq!(c.control_socket.as_deref(), Some(Path::new(good)));
        }
        for bad in [
            "",
            "c.sock",
            "run/c.sock",
            "unix:/run/c.sock",
            "/",
            "/run/",
            "/run/.",
            "/run/..",
            "/a\0b",
            &path(101),
        ] {
            let written = bad.replace('\0', "\\u0000");
            let error = config(&format!("control_socket = \"{written}\"")).expect_err(bad);
            assert_eq!(
                error.to_string(),
                "line 6: control_socket must be the absolute path of a socket, at most 100 bytes long"
            );
        }
    }

    #[test]
    fn a_file_without_a_setting_that_it_needs_is_refused() {
        let error = Config::parse("[[members]]\nid = 1")
            .unwrap_err()
            .to_string();
        for named in [
            "missing field `node_id`",
            "missing field `cluster_name`",
            "missing field `client_addr`",
            "missing field `peer_addr`",
            "missing field `backend_addr`",
            "missing field `wal_dir`",
            "line 1: missing field `members.addr`",
        ] {
            assert!(error.contains(named), "{named}: {error}");
        }
        assert!(
            listed("", &[])
                .unwrap_err()
                .to_string()
                .contains("missing field `members`")
        );
    }

    /// the checks read the rules, and serde fills the settings: neither may know a word or a number
    /// that the other one refuses
    #[test]
    fn what_a_rule_allows_can_be_read() {
        for (name, required, rule) in SETTINGS.iter().filter(|row| row.0 != BACKLOG) {
            let values = match rule {
                Rule::Number(first, last) => vec![first.to_string(), last.to_string()],
                Rule::Decimal(first, last) => vec![
                    first.to_string(),
                    last.to_string(),
                    format!("{first:?}"),
                    format!("{last:?}"),
                ],
                Rule::Word(words) => words.iter().map(|word| format!("{word:?}")).collect(),
                Rule::Mode => ["async", "Quorum", "FULL", "aSyNc"]
                    .iter()
                    .map(|word| format!("{word:?}"))
                    .collect(),
                Rule::Flag => vec!["true".into(), "false".into()],
                Rule::ClusterName => vec!["\"test\"".into()],
                Rule::Address
                | Rule::Backend
                | Rule::MemberAddress
                | Rule::Path
                | Rule::Variable => vec!["\"a:1\"".into()],
                Rule::Socket => vec!["\"/run/a/c.sock\"".into()],
                Rule::Listen => ["127.0.0.1:0", "[::]:65535", "a.b:0"]
                    .iter()
                    .map(|addr| format!("{addr:?}"))
                    .collect(),
                Rule::Host => ["host.docker.internal", "::1", "0.0.0.0"]
                    .iter()
                    .map(|host| format!("{host:?}"))
                    .collect(),
            };
            for value in values.iter().filter(|_| !required) {
                let others = match *name {
                    "heartbeat_ms" => "suspect_ms = 3600000\nlease_ms = 3600000",
                    "suspect_ms" => "heartbeat_ms = 1\nlease_ms = 3600000",
                    GIVE_WAY_MS | GIVE_WAY_BUDGET => "give_way = true",
                    _ => "",
                };
                let extra = format!("{name} = {value}\n{others}");
                match config(&extra) {
                    Ok(_) => {}
                    Err(error) => assert!(
                        ["suspect_ms", "lease_ms"].contains(name) && value == "1",
                        "{extra}: {error}"
                    ),
                }
            }
        }
    }

    /// serde takes no notice of a key without a field, so each row gets a value here that is not its
    /// default, and the value has to show in the Config. the keys of the member list are not rows here
    #[test]
    fn each_row_of_the_settings_has_a_field() {
        let value = |name: &str| match name {
            "client_addr" | "peer_addr" | "backend_addr" | "admin_addr" => "\"a:1\"",
            "feed_listen" => "\"a:0\"",
            "control_socket" => "\"/a/b\"",
            "cluster_name" => "\"another\"",
            "wal_dir" | "base_dir" | "backup_dir" | "password_file" | "password_env"
            | "feed_advertise" => "\"a\"",
            "fsync" => "\"never\"",
            "default_mode" => "\"full\"",
            "apply_reaps" => "\"audit\"",
            "log_format" => "\"json\"",
            "debug_faults" | "give_way" => "true",
            "give_way_ms" => "50",
            "heartbeat_ms" => "51",
            "suspect_ms" => "501",
            "lease_ms" => "1501",
            "take_hold_ms" => "10",
            "drain_timeout_ms" => "4000",
            "request_memory_mb" => "65",
            "node_id"
            | "max_skew_ms"
            | "read_pool"
            | "max_clients"
            | "drain_delay_ms"
            | "subscriber_memory_mb"
            | "reap_interval_ms"
            | "reap_batch"
            | "give_way_budget"
            | "base_every_slots"
            | "base_every_bytes"
            | "base_size_ratio"
            | "base_max_slots"
            | "base_min_interval_s"
            | "backup_reserve_mb"
            | "transfer_rate_mb_s"
            | "transfer_hold_s"
            | "transfer_hold_slots"
            | "transfer_part_keep_s" => "1",
            _ => panic!("{name} has no value here: give it one that is not its default"),
        };
        let read = |row: Option<&str>| {
            let mut file = BTreeMap::from([
                ("node_id", "0"),
                ("cluster_name", "\"test\""),
                ("client_addr", "\"a:2\""),
                ("peer_addr", "\"a:3\""),
                ("backend_addr", "\"a:4\""),
                ("wal_dir", "\"w\""),
                // two other rows need this one
                ("give_way", "false"),
            ]);
            if let Some(name) = row {
                file.insert(name, value(name));
            }
            let mut text: String = file.iter().map(|(k, v)| format!("{k} = {v}\n")).collect();
            for id in 0..3 {
                text += &format!("[[members]]\nid = {id}\naddr = \"a:5\"\n");
            }
            let mut config =
                Config::parse(&text).unwrap_or_else(|error| panic!("{row:?}: {error}"));
            // the peer list changes with node_id and could hide a missing field
            config.peers.clear();
            format!("{config:?}")
        };
        let plain = read(None);
        for &(name, ..) in SETTINGS.iter().filter(|row| row.0 != BACKLOG) {
            assert_ne!(read(Some(name)), plain, "{name} has no field in Config");
        }
    }

    #[test]
    fn apply_reaps_defaults_to_always_and_rejects_an_unknown_mode() {
        assert_eq!(config("").unwrap().apply_reaps, ReapMode::Always);
        for mode in [ReapMode::Always, ReapMode::Needed, ReapMode::Audit] {
            let c = config(&format!("apply_reaps = {:?}", mode.as_str())).unwrap();
            assert_eq!(c.apply_reaps, mode);
        }
        let error = config("apply_reaps = 'sometimes'").unwrap_err();
        assert!(error.to_string().contains("apply_reaps"), "{error}");
    }

    #[test]
    fn the_mode_is_read_in_any_case() {
        for (word, mode) in [("ASYNC", Mode::Async), ("Full", Mode::Full)] {
            let c = config(&format!("default_mode = {word:?}")).unwrap();
            assert_eq!(c.default_mode, mode);
        }
    }

    #[test]
    fn the_settings_of_the_log_lifecycle_have_the_defaults_of_the_contract() {
        let c = config("").unwrap();
        let l = &c.lifecycle;
        assert_eq!(
            (l.base_every_slots, l.base_every_bytes, l.base_size_ratio),
            (262_144, 256 * 1024 * 1024, 0.5)
        );
        assert_eq!(
            (l.base_max_slots, l.base_min_interval_s, l.take_hold_ms),
            (2_097_152, 60, 250)
        );
        assert_eq!(
            (l.feed_listen.as_str(), l.feed_advertise()),
            ("127.0.0.1:0", "127.0.0.1")
        );
        assert_eq!(
            (
                l.transfer_rate_mb_s,
                l.transfer_hold_s,
                l.transfer_hold_slots
            ),
            (0, 60, 0)
        );
        assert_eq!(l.transfer_part_keep_s, 3600);
        assert_eq!(c.base_dir(), Path::new("w/bases"));
        assert!(c.warnings().is_empty());
    }

    /// serde takes no notice of a key that has no field, so each one is read back here
    /// C14: a full volume of backups must not be that of the log. neither directory has to be there for this
    #[test]
    fn a_backup_dir_on_the_volume_of_the_log_is_warned_of() {
        let warned = |dir: &str| {
            let config = config(&format!("backup_dir = {dir:?}")).unwrap();
            let warnings = config.warnings();
            warnings.iter().any(|told| told.contains("one file system"))
        };
        assert!(warned("w-backups/of-now"));
        // the file system of the devices is one of its own
        assert!(!warned("/dev/vr-backups"));
        assert!(config("").unwrap().warnings().is_empty());
    }

    #[test]
    fn a_backup_dir_that_cannot_take_a_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a file");
        fs::write(&file, "").unwrap();
        let checked = |at: &Path| {
            let config = config(&format!("backup_dir = {at:?}")).unwrap();
            config.check_backup_dir()
        };
        assert!(checked(dir.path()).is_ok());
        assert!(checked(&file).is_err());
        assert!(checked(&dir.path().join("missing")).is_err());
        // root writes also where the mode forbids it
        if !geteuid().is_root() {
            let mode = |mode| fs::set_permissions(dir.path(), PermissionsExt::from_mode(mode));
            mode(0o500).unwrap();
            assert!(checked(dir.path()).is_err());
            mode(0o700).unwrap();
        }
        assert!(config("").unwrap().check_backup_dir().is_ok());
        let warned = |mode| {
            fs::set_permissions(dir.path(), PermissionsExt::from_mode(mode)).unwrap();
            let config = config(&format!("backup_dir = {:?}", dir.path())).unwrap();
            config.warnings().concat().contains("others than the user")
        };
        let warned = [0o700, 0o755, 0o775, 0o707].map(warned);
        assert_eq!(warned, [false, false, true, true]);
    }

    #[test]
    fn a_setting_of_the_log_lifecycle_is_read() {
        let c = config(
            "base_every_slots = 1\nbase_every_bytes = 2\nbase_size_ratio = 1_0.5\n\
             base_max_slots = 3\nbase_min_interval_s = 4\nbase_dir = \"b\"\ntake_hold_ms = 11\n\
             feed_listen = \"[::1]:5\"\nfeed_advertise = \"valkey-0\"\ntransfer_rate_mb_s = 6\n\
             transfer_hold_s = 7\ntransfer_hold_slots = 8\ntransfer_part_keep_s = 9",
        )
        .unwrap();
        let l = &c.lifecycle;
        assert_eq!(
            (l.base_every_slots, l.base_every_bytes, l.base_size_ratio),
            (1, 2, 10.5)
        );
        assert_eq!(
            (l.base_max_slots, l.base_min_interval_s, l.take_hold_ms),
            (3, 4, 11)
        );
        assert_eq!(
            (l.feed_listen.as_str(), l.feed_advertise()),
            ("[::1]:5", "valkey-0")
        );
        assert_eq!(
            (
                l.transfer_rate_mb_s,
                l.transfer_hold_s,
                l.transfer_hold_slots
            ),
            (6, 7, 8)
        );
        assert_eq!(l.transfer_part_keep_s, 9);
        assert_eq!(c.base_dir(), Path::new("b"));
        assert!(c.warnings().is_empty());
    }

    #[test]
    fn the_backend_dials_the_host_of_feed_listen() {
        for (listen, host) in [
            ("[::1]:0", "::1"),
            ("0.0.0.0:7200", "0.0.0.0"),
            ("n-1:0", "n-1"),
        ] {
            let c = config(&format!("feed_listen = {listen:?}")).unwrap();
            assert_eq!(c.lifecycle.feed_advertise(), host);
        }
    }

    #[test]
    fn a_value_beyond_the_rule_of_the_log_lifecycle_is_named() {
        let ratio = "line 6: base_size_ratio must be a number from 0 to 100";
        let listen =
            "line 6: feed_listen must be a host:port address, where port 0 takes a free port";
        let host = "line 6: feed_advertise must be a host name or an IP address without a port";
        let hold = "line 6: take_hold_ms must be a whole number from 10 to 2000";
        for (extra, named) in [
            ("base_size_ratio = -0.5", ratio),
            ("base_size_ratio = -1", ratio),
            ("base_size_ratio = 100.001", ratio),
            ("base_size_ratio = 101", ratio),
            ("base_size_ratio = nan", ratio),
            ("base_size_ratio = inf", ratio),
            ("base_size_ratio = -inf", ratio),
            ("base_size_ratio = \"1\"", ratio),
            ("feed_listen = \"127.0.0.1\"", listen),
            ("feed_listen = \"127.0.0.1:65536\"", listen),
            ("feed_listen = \"::1:0\"", listen),
            ("feed_advertise = \"a:1\"", host),
            ("feed_advertise = \"[::1]\"", host),
            ("feed_advertise = \"\"", host),
            ("take_hold_ms = 9", hold),
            ("take_hold_ms = 2001", hold),
        ] {
            let error = config(extra).expect_err(extra).to_string();
            assert_eq!(error, named, "{extra}");
        }
        // port 0 is for a listener only
        assert!(Config::parse("backend_addr = \"a:0\"").is_err());
        assert!(!valid_addr("127.0.0.1:0", 1) && !valid_addr("a:0", 1));
    }

    #[test]
    fn subscriber_memory_is_one_gib_unless_configured() {
        assert_eq!(config("").unwrap().subscriber_memory(), 1 << 30);
        for (mb, bytes) in [(0, 0), (64, 64 << 20)] {
            let c = config(&format!("subscriber_memory_mb = {mb}")).unwrap();
            assert_eq!(c.subscriber_memory(), bytes);
        }
    }

    #[test]
    fn password_comes_from_a_file_or_the_environment() {
        assert_eq!(config("").unwrap().password_hash().unwrap(), None);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("password");
        for content in ["fixture-pw", "fixture-pw\n", "fixture-pw\r\n"] {
            fs::write(&path, content).unwrap();
            let c = config(&format!("password_file = {:?}", path.display().to_string())).unwrap();
            assert_eq!(
                c.password_hash().unwrap().as_deref(),
                Some(valkeyraft_cmd::acl::password_hash(b"fixture-pw").as_str())
            );
            assert_eq!(
                crate::auth::Acl::new(&c).unwrap().peer_initial_users,
                Some([
                    0x59, 0x66, 0x36, 0x5c, 0x35, 0x92, 0xa3, 0x8b, 0x94, 0x9c, 0x52, 0xd8, 0xe4,
                    0x36, 0xa3, 0x11, 0xd2, 0xc4, 0x99, 0xad, 0xe2, 0xfb, 0x09, 0x1c, 0x33, 0xd0,
                    0x60, 0x00, 0x46, 0x0c, 0xdb, 0x3a
                ])
            );
        }
        fs::write(&path, "\n").unwrap();
        let c = config(&format!("password_file = {:?}", path.display().to_string())).unwrap();
        assert!(c.password_hash().is_err(), "an empty password is refused");
        let c = config("password_file = \"/nonexistent/vr-password\"").unwrap();
        assert!(c.password_hash().is_err());

        let path_value = std::env::var_os("PATH").unwrap().into_vec();
        let c = config("password_env = \"PATH\"").unwrap();
        assert_eq!(
            c.password_hash().unwrap(),
            Some(valkeyraft_cmd::acl::password_hash(&path_value))
        );
        let c = config("password_env = \"VR_TEST_SURELY_UNSET_PASSWORD_VAR\"").unwrap();
        assert!(c.password_hash().is_err());

        assert!(
            config("password = \"plain\"").is_err(),
            "no plaintext field"
        );
    }

    /// a file of node 0 with these lines more, then the entries of `members`
    fn listed(extra: &str, members: &[String]) -> Result<Config> {
        let members: String = members
            .iter()
            .map(|keys| format!("[[members]]\n{keys}\n"))
            .collect();
        Config::parse(&format!(
            "node_id = 0\ncluster_name = \"test\"\nclient_addr = \"127.0.0.1:7000\"\n\
             peer_addr = \"127.0.0.1:7100\"\nbackend_addr = \"127.0.0.1:6380\"\nwal_dir = \"w\"\n\
             {extra}\n{members}"
        ))
    }

    /// the keys of one entry, three lines with its header, four with a role
    fn entry(id: u64, role: &str) -> String {
        let role = match role {
            "" => String::new(),
            role => format!("\nrole = {role:?}"),
        };
        format!("id = {id}\naddr = \"n{id}:7100\"{role}")
    }

    fn entries(ids: impl IntoIterator<Item = u64>) -> Vec<String> {
        ids.into_iter().map(|id| entry(id, "")).collect()
    }

    fn addrs(config: &Config) -> Vec<(NodeId, &str)> {
        let peers = config.peers.iter();
        peers.map(|peer| (peer.id, peer.addr.as_str())).collect()
    }

    #[test]
    fn members_are_the_peers_and_this_node() {
        let c = listed("join = false\nrole = \"member\"", &entries([0, 1, 2])).unwrap();
        assert_eq!(addrs(&c), [(1, "n1:7100"), (2, "n2:7100")]);
        assert!(c.warnings().is_empty());
        let mut members = entries([2, 1]);
        members.insert(1, entry(0, "member"));
        let c = listed("", &members).unwrap();
        assert_eq!(addrs(&c), [(2, "n2:7100"), (1, "n1:7100")]);
        // of any size, and with any ids
        for ids in [vec![0, 7], vec![0, 7, 300, 65_534], (0..63).collect()] {
            let c = listed("", &entries(ids.iter().copied())).unwrap();
            let peers = c.peers.iter().map(|peer| u64::from(peer.id));
            assert!(!c.join && peers.eq(ids.into_iter().skip(1)));
        }
    }

    #[test]
    fn a_member_list_that_the_design_refuses_is_named() {
        let three = entries([0, 1, 2]);
        let with = |last: String| {
            let mut members = entries([0, 1]);
            members.push(last);
            members
        };
        let addr = "members.addr must be a host:port address of at most 255 bytes";
        let id = "members.id must be a whole number from 0 to 65534";
        let mut arbiters = entries([0, 1]);
        arbiters.extend([entry(2, "arbiter"), entry(3, "arbiter")]);
        for (extra, members, named) in [
            (
                "peers = []",
                &three,
                "line 7: peers is no longer supported. Use [[members]] with id and addr for every node, including node_id",
            ),
            (
                "[[peers]]\nid = 1\naddr = \"a:1\"\n[[peers]]\nid = 2\naddr = \"a:2\"",
                &vec![],
                "line 7: peers is no longer supported. Use [[members]] with id and addr for every node, including node_id",
            ),
            (
                "members = 5",
                &vec![],
                "line 7: members must be tables, [[members]]",
            ),
            (
                "members = [1]",
                &vec![],
                "line 7: members must be tables, [[members]]",
            ),
            (
                "members = []",
                &vec![],
                "line 7: members: a new cluster needs at least 3 voters; line 7: members: no entry \
                 has the id of node_id",
            ),
            (
                "",
                &with("addr = \"a:1\"".into()),
                "line 14: missing field `members.id`",
            ),
            (
                "",
                &with("id = 2".into()),
                "line 14: missing field `members.addr`",
            ),
            (
                "",
                &with(entry(2, "") + "\nweight = 1"),
                "line 17: unknown field `members.weight`",
            ),
            (
                "",
                &with(entry(2, "learner")),
                r#"line 17: members.role must be one of ["member", "arbiter"]"#,
            ),
            ("", &with(entry(65_535, "")), &format!("line 15: {id}")),
            (
                "",
                &with("id = -1\naddr = \"a:1\"".into()),
                &format!("line 15: {id}"),
            ),
            (
                "",
                &with("id = 2\naddr = \"a\"".into()),
                &format!("line 16: {addr}"),
            ),
            (
                "",
                &with("id = 2\naddr = \"a:0\"".into()),
                &format!("line 16: {addr}"),
            ),
            (
                "",
                &entries([0, 1, 1]),
                "line 15: members.id is there twice",
            ),
            ("", &arbiters, "line 8: members: at most one arbiter"),
            ("", &entries(0..64), "line 8: members: at most 63 voters"),
            (
                "",
                &entries([0]),
                "line 8: members: a new cluster needs at least 3 voters",
            ),
            (
                "",
                &entries([1, 2, 3]),
                "line 8: members: no entry has the id of node_id",
            ),
            (
                "",
                &vec![entry(0, "arbiter"), entry(1, ""), entry(2, "")],
                "line 11: role differs from members.role of the entry of node_id",
            ),
        ] {
            let error = listed(extra, members).expect_err(named).to_string();
            assert_eq!(error, named);
        }
    }

    #[test]
    fn an_arbiter_stands_beside_two_members() {
        let with = |data: &[u64]| {
            let mut members = entries(data.iter().copied());
            members.push(entry(9, "arbiter"));
            listed("", &members).map(|c| (c.arbiter, c.first_arbiter, c.peers.len()))
        };
        assert_eq!(with(&[0, 1]).unwrap(), (false, Some(9), 2));
        let named = "line 8: members: an arbiter is the third one beside two members";
        for data in [&[0_u64][..], &[0, 1, 2]] {
            assert_eq!(with(data).unwrap_err().to_string(), named, "{data:?}");
        }
    }

    #[test]
    fn a_node_that_is_to_be_added_has_no_list() {
        let c = listed("join = true", &[]).unwrap();
        assert!(c.join && c.peers.is_empty());
        let three = entries([0, 1, 2]);
        for (extra, members, named) in [
            (
                "join = true",
                &three,
                "line 8: members must be absent when join is set".to_owned(),
            ),
            (
                "join = true\npeers = []",
                &vec![],
                "line 8: peers is no longer supported. Use [[members]] with id and addr for every node, including node_id".to_owned(),
            ),
            (
                "join = 1",
                &three,
                "line 7: join must be true or false".to_owned(),
            ),
            (
                "role = \"voter\"",
                &three,
                r#"line 7: role must be one of ["member", "arbiter"]"#.to_owned(),
            ),
        ] {
            let error = listed(extra, members).expect_err(extra).to_string();
            assert_eq!(error, named, "{extra}");
        }
    }

    fn arbiter(extra: &str) -> Result<Config> {
        let members: String = [entry(0, "arbiter"), entry(1, ""), entry(2, "")]
            .iter()
            .map(|keys| format!("[[members]]\n{keys}\n"))
            .collect();
        Config::parse(&format!(
            "node_id = 0\ncluster_name = \"test\"\nrole = \"arbiter\"\n\
             peer_addr = \"127.0.0.1:7100\"\nwal_dir = \"w\"\n{extra}\n{members}"
        ))
    }

    /// it has neither a client port nor a backend, so a key about them is a mistake in the file
    #[test]
    fn an_arbiter_has_its_own_settings() {
        let c = arbiter("").unwrap();
        assert!(c.arbiter && c.first_arbiter == Some(0));
        assert!(c.client_addr.is_empty() && c.backend_addr.is_empty());
        assert_eq!(c.arbiter_backlog_max_mb, 1024);
        let c = arbiter("arbiter_backlog_max_mb = 64").unwrap();
        assert_eq!(c.arbiter_backlog_max_mb, 64);

        for &(name, ..) in SETTINGS {
            if OF_AN_ARBITER.contains(&name) {
                continue;
            }
            let said = format!("line 6: {name} must be absent on an arbiter");
            let error = arbiter(&format!("{name} = 1")).unwrap_err();
            assert_eq!(error.to_string(), said);
        }
        for (extra, named) in [
            ("client_tls = {}", "client_tls must be absent on an arbiter"),
            (
                "arbiter_backlog_max_mb = 63",
                "arbiter_backlog_max_mb must be a whole number from 64 to 1048576",
            ),
            (
                "fsync = \"never\"",
                "fsync must be \"always\" on an arbiter: a vote that it forgets can cost an answered write",
            ),
            (
                "allow_insecure = [\"peers\", \"clients\"]",
                "allow_insecure must be [\"peers\"] on an arbiter, or absent",
            ),
        ] {
            let error = arbiter(extra).unwrap_err().to_string();
            assert!(error.starts_with(&format!("line 6: {named}")), "{error}");
        }
        for good in [
            "fsync = \"never\"\ndebug_faults = true",
            "allow_insecure = [\"peers\"]",
        ] {
            arbiter(good).unwrap();
        }

        let error = config("arbiter_backlog_max_mb = 64").unwrap_err();
        assert_eq!(
            error.to_string(),
            "line 6: arbiter_backlog_max_mb is for an arbiter only"
        );
        let error = arbiter("").unwrap().of_a_member().unwrap_err().to_string();
        assert!(
            error.starts_with("role: an arbiter holds no data"),
            "{error}"
        );
        config("").unwrap().of_a_member().unwrap();
    }

    /// without the key the core gets no claim, so the node sends and writes what it did before there was one
    #[test]
    fn a_node_gives_way_only_when_its_file_says_so() {
        let ahead = |extra: &str| config(extra).map(|c| c.order.ahead());
        let of = |span_ms, budget_per_s| {
            Some(Ahead {
                span_ms,
                budget_per_s,
            })
        };
        for (extra, set) in [
            ("", None),
            ("give_way = false", None),
            (
                "give_way = false\ngive_way_ms = 50\ngive_way_budget = 1",
                None,
            ),
            ("give_way = true", of(200, 512)),
            (
                "give_way = true\ngive_way_ms = 2000\ngive_way_budget = 65536",
                of(2000, 65_536),
            ),
        ] {
            assert_eq!(ahead(extra).unwrap(), set, "{extra}");
        }
        let time = "give_way_ms must be a whole number from 50 to 2000";
        let budget = "give_way_budget must be a whole number from 1 to 65536";
        for (extra, named) in [
            ("give_way = 1", "line 6: give_way must be true or false"),
            (
                "give_way = true\ngive_way_ms = 49",
                &format!("line 7: {time}"),
            ),
            (
                "give_way = true\ngive_way_ms = 2001",
                &format!("line 7: {time}"),
            ),
            (
                "give_way = true\ngive_way_budget = 0",
                &format!("line 7: {budget}"),
            ),
            (
                "give_way = true\ngive_way_budget = 65537",
                &format!("line 7: {budget}"),
            ),
            (
                "give_way_ms = 200",
                "line 6: give_way_ms has no effect without give_way",
            ),
            (
                "give_way_budget = 512",
                "line 6: give_way_budget has no effect without give_way",
            ),
        ] {
            assert_eq!(ahead(extra).unwrap_err().to_string(), named, "{extra}");
        }
    }

    /// 255 bytes is the longest address that a configuration of the cluster holds
    #[test]
    fn an_address_of_the_list_has_at_most_255_bytes() {
        let host = format!("{0}.{0}.{0}.{1}", "a".repeat(63), "a".repeat(61));
        let (longest, longer) = (format!("{host}:1"), format!("{host}:10"));
        assert_eq!((longest.len(), longer.len()), (255, 256));
        let rule = "must be a host:port address of at most 255 bytes";
        let peers = |addr: &str| {
            config(&format!("peer_addrs = {{ 1 = {addr:?} }}")).map(|c| c.peers[0].addr.clone())
        };
        let member = |addr: &str| {
            let mut members = entries([0, 1]);
            members.push(format!("id = 2\naddr = {addr:?}"));
            listed("", &members).map(|c| c.peers[1].addr.clone())
        };
        let seed = |addr: &str| config(&format!("seeds = [{addr:?}]")).map(|_| addr.to_owned());
        let check = |read: &dyn Fn(&str) -> Result<String>, named: String| {
            assert_eq!(read(&longest).unwrap(), longest, "{named}");
            assert_eq!(read(&longer).unwrap_err().to_string(), named);
        };
        check(&peers, format!("line 6: each of peer_addrs {rule}"));
        check(&member, format!("line 16: members.addr {rule}"));
        check(&seed, format!("line 6: each of seeds {rule}"));
    }

    #[test]
    fn a_seed_needs_the_same_protection_as_a_peer_address() {
        let check = |extra: &str| config(extra)?.check_listeners();
        assert!(check("seeds=['127.0.0.1:1','[::1]:2']").is_ok());
        for addr in ["localhost:1", "192.0.2.1:2"] {
            let seed = format!("seeds=['127.0.0.1:1','{addr}']");
            assert!(check(&seed).unwrap_err().to_string().starts_with("peers:"));
            assert!(check(&format!("{seed}\nallow_insecure=['peers']")).is_ok());
            assert!(check(&format!("{seed}\npeer_tls={{cert='c',key='k',ca='r'}}")).is_ok());
        }
    }

    #[test]
    fn seeds_are_checked_without_a_warning() {
        let c = config("seeds = [\"a:1\", \"[::1]:2\"]").unwrap();
        assert!(c.warnings().is_empty());
        assert_eq!(c.seeds, ["a:1", "[::1]:2"]);
        let list = |n| format!("seeds = [{}]", vec!["'a:1'"; n].join(","));
        assert_eq!(config(&list(64)).unwrap().seeds.len(), 64);
        assert_eq!(
            config(&list(65)).unwrap_err().to_string(),
            "line 6: seeds must have at most 64 addresses"
        );
        let address = "line 6: each of seeds must be a host:port address of at most 255 bytes";
        for (extra, named) in [
            (
                "seeds = \"a:1\"",
                "line 6: seeds must be a list of addresses",
            ),
            ("seeds = [\"a\"]", address),
            ("seeds = [1]", address),
        ] {
            let error = config(extra).expect_err(extra).to_string();
            assert_eq!(error, named, "{extra}");
        }
    }

    /// peer_addrs overrides every other source of an address
    #[test]
    fn peer_addrs_stands_in_the_place_of_the_addresses_of_the_list() {
        // the own id and an id outside the list change nothing
        let extra = "peer_addrs = { 0 = \"x:1\", 2 = \"y:2\", 9 = \"z:3\" }";
        let c = listed(extra, &entries([0, 1, 2])).unwrap();
        assert_eq!(addrs(&c), [(1, "n1:7100"), (2, "y:2")]);
        assert_eq!(c.peer_addr, "127.0.0.1:7100");
        assert_eq!(c.peer_address(1, ""), "n1:7100");
        assert_eq!(c.peer_address(1, "new:1"), "new:1");
        assert_eq!(c.peer_address(2, "new:2"), "y:2");
        assert_eq!(c.peer_address(9, "new:9"), "z:3");
        assert_eq!(c.peer_address(300, ""), "");
        let c = config(extra).unwrap();
        assert_eq!(addrs(&c), [(1, "127.0.0.1:7101"), (2, "y:2")]);
        assert!(c.warnings().is_empty());

        let key = "line 6: a key of peer_addrs must be a node id, a whole number from 0 to 65534";
        let value = "line 6: each of peer_addrs must be a host:port address of at most 255 bytes";
        for (extra, named) in [
            (
                "peer_addrs = [\"a:1\"]",
                "line 6: peer_addrs must be a table of node ids and addresses",
            ),
            ("peer_addrs = { x = \"a:1\" }", key),
            ("peer_addrs = { 01 = \"a:1\" }", key),
            ("peer_addrs = { 65535 = \"a:1\" }", key),
            ("peer_addrs = { 1 = \"a\" }", value),
            ("peer_addrs = { 1 = 1 }", value),
        ] {
            let error = config(extra).expect_err(extra).to_string();
            assert_eq!(error, named, "{extra}");
        }
    }
}
