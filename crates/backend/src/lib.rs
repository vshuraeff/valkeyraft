//! valkeyraft-backend: applier (sole writer) and read pool for the local valkey backend.
//! see docs/decisions.md sections 2 and 3.

mod acl;
mod applier;
mod conn;
mod exposure;
mod feed;
mod flagged;
mod hints;
mod pinned;
mod pool;
mod profile;
mod rdb;
mod script;
mod snapshot;
pub use rdb::crc64 as rdb_crc64;
pub use script::{Registry as ScriptRegistry, Rejection as ScriptRejection};

pub use acl::AuthCheck;
pub use applier::{
    AclMutationOutcome, Applier, ApplyItem, ApplyOutcome, Checked, Clear, Contents, Look,
    MAX_BATCH_BYTES, Mark, ReapCounts, ReapMode, ReapStats, backend_contents, encoded_len, look,
    published_marker,
};
pub use conn::{UNIX_PREFIX, loading_process};
pub use feed::{Expected, Feed, LoadDeadlines, LoadError, Loaded, SourceError};
pub use flagged::FlaggedReader;
pub use hints::{Draw, Drawn, Hints};
pub use pinned::{Barrier, Pinned, READ_BUFFER, Step, is_push};
pub use pool::ReadPool;
pub use profile::{BACKEND_BULK_LEN, PROFILE, PROFILE_IMAGE, PROFILE_MATH};
pub use snapshot::{Deadlines, RdbEnd, Ready, Snapshot, Take, TakeError};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("backend i/o: {0}")]
    Io(#[from] std::io::Error),
    #[error("backend protocol: {0}")]
    Protocol(#[from] valkeyraft_resp::ProtocolError),
    /// the backend is not configured as docs/decisions.md section 2 requires
    #[error("backend config refused: {0}")]
    Config(String),
    /// the process is alive and still loads its dataset: it refuses every command on data
    #[error("backend loads its dataset")]
    Loading,
    /// it follows a primary, and not for a load of this node: nothing was sent that changes it (C9)
    #[error("the backend {addr} is a replica of {primary}, and no load of this node made it one")]
    ForeignReplica { addr: String, primary: String },
    /// an error reply or an unexpected reply shape outside apply_batch
    #[error("backend replied unexpectedly: {0}")]
    Backend(String),
    /// the log entry cannot be dispatched with the available reply-suppression proof
    #[error("cannot verify apply at slot {slot} for {command}: {reason}")]
    UnsupportedApply {
        slot: valkeyraft_proto::Slot,
        command: String,
        reason: &'static str,
        /// the acknowledged prefix before the entry whose EXEC was not dispatched
        applied: Vec<ApplyOutcome>,
    },
    /// reconnect and replay from marker + 1, or rebuild if startup finds a pending marker.
    /// `applied` contains only outcomes covered by an acknowledged finalized marker.
    #[error("apply failed, replay from the marker: {reason}")]
    Retryable {
        reason: String,
        applied: Vec<ApplyOutcome>,
        /// the first queue refusal, if an EXEC reply identified it
        failed_slot: Option<valkeyraft_proto::Slot>,
        /// the end of the attempted segment, including any skipped slots
        last_attempted_slot: Option<valkeyraft_proto::Slot>,
    },
    /// an unresolved apply after an acknowledged finalized prefix.
    /// inspect the fenced backend before deciding whether to rebuild or resume.
    #[error("uncertain apply: {reason}")]
    UncertainApply {
        /// the first failing slot, if known
        failed_slot: Option<valkeyraft_proto::Slot>,
        /// the end of the attempted segment, including any skipped slots
        last_attempted_slot: valkeyraft_proto::Slot,
        reason: String,
        applied: Vec<ApplyOutcome>,
    },
    /// the backend state is uncertain (pending or unverified marker, partial commit, lost reply):
    /// flush it with Applier::inspect and rebuild_backend, then replay from slot 0
    #[error("backend needs a rebuild: {0}")]
    NeedsRebuild(String),
    /// a rebuild is required and an apply reply located the first failed slot
    #[error("backend needs a rebuild at slot {slot}: {reason}")]
    NeedsRebuildAt {
        slot: valkeyraft_proto::Slot,
        reason: String,
    },
    #[error("backend closed the connection")]
    Closed,
    /// a command the guard of a pinned connection does not allow (a write on an unflagged connection)
    #[error("command not allowed on a pinned connection")]
    NotAllowed,
    /// an earlier apply_batch failed or was cancelled; the connection state is unknown
    #[error("applier is poisoned by an earlier failure or cancellation")]
    Poisoned,
}

pub type Result<T> = std::result::Result<T, Error>;
