//! how far this node is with the base file of a peer (docs/decisions.md C11, C17)

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{Value, json};
use valkeyraft_proto::NodeId;

use crate::metrics::Counter;
use crate::transfer::{Progress, Reason};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum FetchStep {
    #[default]
    Idle,
    /// before the next attempt
    Pause,
    /// the store is asked, and then the peer
    Ask,
    Download,
    /// the file is judged by the log and gets its name
    Name,
    Install,
}

impl FetchStep {
    fn word(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Pause => "pause",
            Self::Ask => "ask",
            Self::Download => "download",
            Self::Name => "name",
            Self::Install => "install",
        }
    }
}

#[derive(Default)]
pub(crate) struct Fetches {
    now: Mutex<(FetchStep, Option<NodeId>)>,
    pub(crate) progress: Arc<Progress>,
    /// files of peers that this node took into use, in the order of `REASONS`
    pub(crate) installed: [Counter; 3],
    last: Mutex<Option<Reason>>,
    pub(crate) refused: Counter,
}

/// of each `Reason`, in its order
const REASONS: [&str; 3] = ["behind", "no_file", "cannot_take"];

impl Fetches {
    pub(crate) fn took(&self, reason: Reason) {
        self.installed[reason as usize].add(1);
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(reason);
    }

    pub(crate) fn by_reason(&self) -> impl Iterator<Item = (&'static str, u64)> {
        REASONS
            .into_iter()
            .zip(self.installed.each_ref().map(Counter::get))
    }

    pub(crate) fn step(&self, step: FetchStep, peer: Option<NodeId>) {
        if step == FetchStep::Ask {
            self.progress.bytes.store(0, Relaxed);
            self.progress.size.store(0, Relaxed);
        }
        *self.now.lock().unwrap_or_else(PoisonError::into_inner) = (step, peer);
    }

    /// the step of an attempt, and its peer. none while there is no attempt
    pub(crate) fn under_way(&self) -> Option<(&'static str, NodeId)> {
        let (step, peer) = *self.now.lock().unwrap_or_else(PoisonError::into_inner);
        Some((step.word(), peer?))
    }

    /// with the names of RING INFO and /status
    pub(super) fn shown(&self) -> [(&'static str, Value); 10] {
        let last = *self.last.lock().unwrap_or_else(PoisonError::into_inner);
        let [behind, no_file, cannot_take] = self.installed.each_ref().map(Counter::get);
        let (step, peer) = *self.now.lock().unwrap_or_else(PoisonError::into_inner);
        [
            ("base_fetch", json!(step.word())),
            ("base_fetch_from", json!(peer)),
            ("base_fetch_bytes", json!(self.progress.bytes.load(Relaxed))),
            ("base_fetch_size", json!(self.progress.size.load(Relaxed))),
            ("base_fetched_total", json!(behind + no_file + cannot_take)),
            ("base_fetched_behind_total", json!(behind)),
            ("base_fetched_no_file_total", json!(no_file)),
            ("base_fetched_cannot_take_total", json!(cannot_take)),
            (
                "base_fetched_reason",
                json!(last.map(|reason| REASONS[reason as usize])),
            ),
            ("base_fetch_refused_total", json!(self.refused.get())),
        ]
    }
}
