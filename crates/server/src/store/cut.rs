//! the file that the log is cut to (docs/decisions.md C8, The cut and Room). a file is read in full before the
//! log is cut to it and before another file goes, in the same step

use super::take::Around;
use super::*;
use crate::status::{File, Known, NoCut};

/// read in full in this step
pub(super) struct Target {
    read: Verified,
    dir: Arc<BaseDir>,
    expected: basefile::Expected,
    /// for a take that finds no room: this is the newest file, and the only one that stays
    pub(super) alone: bool,
    /// false: the log begins at this file already, or above every file but this one
    pub(super) cuts: bool,
}

impl Target {
    pub(super) fn next(&self) -> Slot {
        self.meta().next
    }

    pub(super) fn meta(&self) -> &basefile::BaseMeta {
        self.read.file().meta()
    }

    /// the log begins at this file now. GBs of files take their time, so not on a thread of the runtime
    pub(super) fn remove_older(&self, status: &Status) -> Result<(), String> {
        let Self {
            read,
            dir,
            expected,
            ..
        } = self;
        if self.alone {
            // the last look before the other one goes
            let again = dir.read(read.file(), expected);
            again.map_err(|refusal| refusal.to_string())?;
        }
        // of now: a transfer can have ended or begun since the choice
        let cursor = status.look().turn.cursor;
        let held = status.donor.limits(Instant::now(), cursor, 0).keep;
        let removed = dir.remove_below(read, expected, &held);
        removed.map_err(|error| error.to_string())
    }
}

impl Sources {
    pub(super) fn newest(&self) -> Option<File> {
        let read = self.checked.iter().map(|(_, file)| file.file());
        let files = self.files.iter().map(|(_, file)| file).chain(read);
        let newest = files.max_by_key(|file| file.meta().next)?;
        Some(File {
            next: newest.meta().next,
            bytes: newest.file_len(),
            local_only: newest.meta().lineage != self.bases.as_ref()?.1.lineage,
        })
    }

    /// what the schedule and the operator are told
    pub(super) fn tell(&self, status: &Status) {
        status.bases.change(|known| self.is_known(known));
    }

    /// the same, if nobody has told more since the look began
    pub(super) fn tell_after(&self, status: &Status, before: Option<File>) {
        status.bases.change(|known| {
            if known.newest == before {
                self.is_known(known);
            }
        });
    }

    fn is_known(&self, known: &mut Known) {
        known.newest_is(self.newest());
        if let Some((dir, _)) = &self.bases {
            known.set_aside = dir.set_aside_total();
        }
    }

    fn target(mut self, next: Slot, alone: bool, cuts: bool) -> std::io::Result<Target> {
        let read = self.take(next)?;
        let (dir, expected) = self.bases.expect("it has a file");
        Ok(Target {
            read,
            dir,
            expected,
            alone,
            cuts,
        })
    }

    /// their `next`, the newest first
    fn slots(&self) -> Vec<Slot> {
        let mut slots: Vec<_> = self.files.iter().map(|(file, _)| file.next).collect();
        slots.sort_unstable_by(|a, b| b.cmp(a));
        slots
    }
}

/// the older one of the two newest files that are right by every byte, or an older one when a transfer holds the
/// slots above that (C11). `fresh` was read as it got its name in this step, and a newer one can have come beside it.
/// files with another t_eff than the log are out by now, and a damaged one goes here. `own`: after the cut this node
/// can build its backend from a file alone, so the way there has to be proven (C10)
pub(super) async fn beside(
    around: Around,
    fresh: Sha256Value,
    own: bool,
) -> Result<Result<Target, NoCut>, String> {
    if own && !identity::feed_proven(&around.config) {
        return Ok(Err(NoCut::NoFeedProof));
    }
    let mut sources = around.sources().await?;
    let (mut right, mut limit) = (0, Slot::MAX);
    for next in sources.slots() {
        if next > limit {
            continue;
        }
        if limit < Slot::MAX && next <= sources.core.base {
            break;
        }
        let is_fresh = |(at, file): &(open::BaseFile, basefile::BaseFile)| {
            at.next == next && file.sha256() == fresh
        };
        // a target is always read here
        if right > 0 || !sources.files.iter().any(is_fresh) {
            sources
                .check(next)
                .await
                .map_err(|error| error.to_string())?;
            if !sources.is_checked(next) {
                continue;
            }
        }
        right += 1;
        if right == basefile::KEPT_FILES {
            let donor = &around.status.donor;
            let cursor = sources.core.cursor;
            limit = donor.limits(Instant::now(), cursor, next).limit;
        }
        if right >= basefile::KEPT_FILES && next <= limit {
            sources.tell(&around.status);
            let target = sources.target(next, false, true);
            return target.map(Ok).map_err(|error| error.to_string());
        }
    }
    sources.tell(&around.status);
    Ok(Err(match limit {
        Slot::MAX => NoCut::OneFile,
        _ => NoCut::Held,
    }))
}

/// without room for another file: the newest one, when an older one can go for it. a damaged newest file ends
/// this, and nothing else goes. `before` is the newest one when the take began: the look for the files can have put
/// it out of their number since, by its tail alone
pub(super) async fn alone(
    mut sources: Sources,
    status: &Status,
    may_cut: bool,
    before: Option<Slot>,
) -> Result<Option<Target>, String> {
    if !may_cut {
        return Ok(None);
    }
    let slots = sources.slots();
    let newest = slots.first().copied().max(before);
    let (Some(newest), Some((dir, expected))) = (newest, sources.bases.clone()) else {
        return Ok(None);
    };
    let cuts = slots.len() > 1;
    let cursor = sources.core.cursor;
    if cuts && status.donor.limits(Instant::now(), cursor, newest).limit < newest {
        let why = "no room, and a peer takes a base file whose slots the log must keep";
        return Err(why.into());
    }
    // a stop between the cut and the removal leaves such files
    let core = &sources.core;
    let listed = dir.list(&expected, core.base, core.cursor);
    if !cuts && listed.map_err(|error| error.to_string())?.below.is_empty() {
        return Ok(None);
    }
    sources
        .check(newest)
        .await
        .map_err(|error| error.to_string())?;
    if !sources.is_checked(newest) {
        sources.tell(status);
        return Err(format!(
            "no room, and the newest base file, of slot {newest}, is damaged"
        ));
    }
    let target = sources.target(newest, true, cuts);
    target.map(Some).map_err(|error| error.to_string())
}
