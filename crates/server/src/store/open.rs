//! what an open may do with the backend that it finds (docs/decisions.md C9): the table, as one function of
//! values that are durable or were read in this open. it sends nothing and writes nothing.
//!
//! a build empties the backend, so it needs a proof that the data are ours or that this node can give them
//! again. where a value is missing the answer is to keep the backend

use valkeyraft_proto::Slot;

use super::identity::Record;
use crate::api::CoreLog;
use crate::basefile::BaseMeta;
use valkeyraft_proto::Lineage;

/// what the backend holds
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Held {
    /// by the one reading of C9: no key, no function library, no load, a primary
    Empty,
    /// a pending or unverified marker, or data without a marker, a function library alone among them
    Unproved,
    Verified((Slot, u64)),
}

/// what the record says of the process that holds it
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Process {
    /// this node emptied it or found it empty. `rebuild`: it may not be resumed
    Recorded { rebuild: bool },
    /// the record names another one, or there is no record, or the process was not asked who it is
    Other,
}

impl Process {
    pub(super) fn of(record: Option<&Record>) -> Self {
        match record {
            Some(record) => Self::Recorded {
                rebuild: record.rebuild,
            },
            None => Self::Other,
        }
    }
}

/// a good base file
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BaseFile {
    /// the first slot that it does not hold
    pub(super) next: Slot,
    /// of slot `next` - 1
    pub(super) t_eff: u64,
    /// none: no slot that it covers was an entry
    pub(super) marker: Option<(Slot, u64)>,
}

impl From<&BaseMeta> for BaseFile {
    fn from(meta: &BaseMeta) -> Self {
        Self {
            next: meta.next,
            t_eff: meta.t_eff,
            marker: meta.marker,
        }
    }
}

/// what the log holds at one of its slots
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Logged {
    pub(super) entry: bool,
    /// it goes on from the one below the base. none: the WAL does not have that
    pub(super) t_eff: Option<u64>,
}

/// what the log holds at the marker that it contradicts
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Instead {
    Noop,
    /// an entry with this t_eff
    Entry(u64),
}

impl CoreLog {
    /// a stale backend can be ahead of the new lineage, including beyond its first slot.
    pub(super) fn recovery_held(&self, held: Held, proved: Option<Lineage>) -> Held {
        let (Held::Verified((marker, _)), Some((dir, current))) = (held, &self.bases) else {
            return held;
        };
        if proved != Some(*current)
            && let Some(prior) = dir
                .prior
                .iter()
                .find(|p| Some(p.lineage) == proved)
                .or(dir.prior.first())
            && marker >= prior.cursor
        {
            return Held::Unproved;
        }
        held
    }

    /// none: the slot lies outside the log, or the core was not asked for it. that is no answer
    pub(super) fn logged(&self, slot: Slot) -> Option<Logged> {
        let (entry, latest) = *self.at.get(&slot)?;
        let t_eff = self.base_t_eff.map(|below| below.max(latest));
        Some(Logged { entry, t_eff })
    }

    /// for the operator. none: no answer, or none about the t_eff
    pub(super) fn instead(&self, slot: Slot) -> Option<Instead> {
        match self.logged(slot)? {
            Logged { entry: false, .. } => Some(Instead::Noop),
            Logged { t_eff, .. } => t_eff.map(Instead::Entry),
        }
    }
}

/// everything that the table asks for
#[derive(Clone, Copy)]
pub(super) struct Facts<'a> {
    pub(super) held: Held,
    pub(super) process: Process,
    /// the ACL log of the backend can be read
    pub(super) acl_log: bool,
    /// the core as it is asked once in an open, with its answers for the marker and for the last slot of each
    /// file
    pub(super) core: &'a CoreLog,
    pub(super) files: &'a [BaseFile],
}

/// where a good file stands beside the log
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Place {
    /// in the list G
    Good,
    /// below the base, or above the cursor, where it waits
    Outside,
    /// the log gives another t_eff for its last slot
    OtherHistory,
}

/// whether the log alone can build a backend. `backup-verify` asks this and `place` too
pub(crate) fn has_all(core: &CoreLog) -> bool {
    core.base == 0
}

pub(crate) fn place(core: &CoreLog, file: &BaseFile) -> Place {
    if file.next < core.base || file.next > core.cursor {
        return Place::Outside;
    }
    // none: the core cannot give it
    let known = match file.next.checked_sub(1) {
        None => Some(0),
        Some(_) if file.next == core.base => core.base_t_eff,
        Some(last) => match core.logged(last) {
            Some(logged) => logged.t_eff,
            None => return Place::Outside,
        },
    };
    match known.is_none_or(|t_eff| t_eff == file.t_eff) {
        true => Place::Good,
        false => Place::OtherHistory,
    }
}

/// what a store begins with, and what a backend is built from. the log from slot 0 and a file at slot 0 are not
/// the same: a file has to be read
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Source {
    /// every slot from 0 on
    Log,
    /// the file with this `next`
    File(Slot),
}

impl Source {
    /// the first slot that the log of the store holds then
    pub(super) fn first(self) -> Slot {
        match self {
            Self::Log => 0,
            Self::File(next) => next,
        }
    }

    pub(super) fn file(self) -> Option<Slot> {
        match self {
            Self::Log => None,
            Self::File(next) => Some(next),
        }
    }
}

/// why a backend is kept as it is
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Why {
    /// the log holds something else at its marker
    Contradicted,
    /// the log ends below its marker
    NotReached,
    /// the log holds an entry at its marker, and nothing says from which time its t_eff goes on
    NoBaseTEff,
    /// its marker lies below the base, and no file has it
    BelowBase,
    /// it could be built again, but the log begins above slot 0 and there is no file
    NoBaseFile,
    /// nothing proves that this node put the data there
    ForeignData,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    /// goes on above the marker. it is `confirmed` when agreement at the marker is proved. if not, the log had
    /// not reached it when the core was asked, and it can have done so since
    Resume {
        start: Source,
        confirmed: bool,
    },
    /// `flush`: it has keys, or a marker
    Build {
        source: Source,
        flush: bool,
    },
    Keep(Why),
}

/// a verdict and what it rests on
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Judged {
    pub(super) verdict: Verdict,
    /// the file whose marker is the only proof for it
    proof: Option<Slot>,
}

impl Judged {
    /// the file of a peer that lies above the log, for a store that runs its own backend (C12)
    pub(super) fn of_an_install(next: Slot) -> Self {
        Self {
            verdict: Verdict::Build {
                source: Source::File(next),
                flush: true,
            },
            proof: None,
        }
    }

    /// what the open takes for the source of a build, or for the start of a store that resumes. `runs` is where
    /// the store begins already, if it has a log. one that begins at or below the start has all of it: a
    /// connection that breaks costs no look at GBs
    pub(super) fn uses(&self, runs: Option<Slot>) -> Option<Source> {
        match self.verdict {
            Verdict::Resume { start, .. } => {
                (!runs.is_some_and(|runs| runs <= start.first())).then_some(start)
            }
            Verdict::Build { source, .. } => Some(source),
            Verdict::Keep(_) => None,
        }
    }

    /// the files whose every byte has to be right before the verdict counts. the proof first: without it the
    /// other one is not needed
    pub(super) fn rests_on(&self, runs: Option<Slot>) -> impl Iterator<Item = Slot> {
        let used = self.uses(runs).and_then(Source::file);
        self.proof.into_iter().chain(used)
    }
}

/// what is known of a verified marker
#[derive(Clone, Copy, PartialEq, Eq)]
enum Answer {
    Proved,
    Contradicted,
    NotReached,
    Open,
    Below,
}

/// what the log says of the marker, and the newest file with this marker when that alone proves it
fn answer(core: &CoreLog, files: &[&BaseFile], marker: (Slot, u64)) -> (Answer, Option<Slot>) {
    let with_it = files.iter().filter(|file| file.marker == Some(marker));
    let by_file = with_it.map(|file| file.next).max();
    let or = |unknown| (by_file.map_or(unknown, |_| Answer::Proved), by_file);
    if marker.0 >= core.cursor {
        return (Answer::NotReached, None);
    }
    if marker.0 < core.base {
        return or(Answer::Below);
    }
    match core.logged(marker.0) {
        // it could contradict what a file says
        None => (Answer::Open, None),
        Some(Logged { entry: false, .. }) => (Answer::Contradicted, None),
        Some(Logged { t_eff: None, .. }) => or(Answer::Open),
        Some(Logged { t_eff, .. }) if t_eff == Some(marker.1) => (Answer::Proved, None),
        Some(_) => (Answer::Contradicted, None),
    }
}

/// the table of C9. the files count by their tail and meta: `rests_on` names those that have to be read
pub(super) fn judge(facts: &Facts<'_>) -> Judged {
    let good = |file: &&BaseFile| place(facts.core, file) == Place::Good;
    let files: Vec<_> = facts.files.iter().filter(good).collect();
    let (answer, proof) = match facts.held {
        Held::Verified(marker) => answer(facts.core, &files, marker),
        Held::Empty | Held::Unproved => (Answer::Open, None),
    };
    Judged {
        verdict: verdict(facts, &files, answer),
        proof,
    }
}

/// the first row that fits decides
fn verdict(facts: &Facts<'_>, files: &[&BaseFile], answer: Answer) -> Verdict {
    // it takes the place of a file only while there is none
    let log = (files.is_empty() && has_all(facts.core)).then_some(Source::Log);
    let newest = files.iter().map(|file| file.next).max();
    let build = |flush| match newest.map(Source::File).or(log) {
        Some(source) => Verdict::Build { source, flush },
        None => Verdict::Keep(Why::NoBaseFile),
    };

    let marker = match facts.held {
        // row 7
        Held::Empty => return build(false),
        // row 6
        Held::Unproved if facts.process != Process::Other => return build(true),
        Held::Unproved => return Verdict::Keep(Why::ForeignData),
        Held::Verified(marker) => marker,
    };
    // row 1
    if answer == Answer::Contradicted {
        return Verdict::Keep(Why::Contradicted);
    }
    // row 2
    if facts.process == (Process::Recorded { rebuild: false })
        && facts.acl_log
        && matches!(answer, Answer::Proved | Answer::NotReached)
    {
        let below = |file: &&&BaseFile| file.marker.is_none_or(|(slot, _)| slot <= marker.0);
        let start = files.iter().filter(below).map(|file| file.next).max();
        if let Some(start) = start.map(Source::File).or(log) {
            return Verdict::Resume {
                start,
                confirmed: answer == Answer::Proved,
            };
        }
        if files.is_empty() {
            return Verdict::Keep(Why::NoBaseFile);
        }
    }
    match answer {
        // rows 3 and 5
        Answer::Proved => build(true),
        Answer::NotReached => Verdict::Keep(Why::NotReached),
        Answer::Open => Verdict::Keep(Why::NoBaseTEff),
        // nothing says yet whether it is the marker of a file
        Answer::Below if files.is_empty() => Verdict::Keep(Why::NoBaseFile),
        // row 4
        Answer::Below | Answer::Contradicted => Verdict::Keep(Why::BelowBase),
    }
}

#[cfg(test)]
mod tests {
    use super::{Held::*, Source::*, Why::*, *};

    const RUN: &str = "0000000000000000000000000000000000000001";

    /// slots from the base on: the ts_ms of an entry, or none for a Noop
    struct Case<'a> {
        base: (Slot, Option<u64>),
        slots: &'a [Option<u64>],
        files: &'a [BaseFile],
        acl_log: bool,
    }

    /// a core that was asked for each of its slots
    fn core_of((base, base_t_eff): (Slot, Option<u64>), slots: &[Option<u64>]) -> CoreLog {
        let mut latest = 0;
        let at = (base..).zip(slots).map(|(slot, ts_ms)| {
            latest = latest.max(ts_ms.unwrap_or(0));
            (slot, (ts_ms.is_some(), latest))
        });
        CoreLog {
            base,
            base_t_eff,
            at: at.collect(),
            cursor: base + slots.len() as Slot,
            bases: None,
        }
    }

    /// in the process that the record names, there with a rebuild that was asked for, with the record of
    /// another process, and without one
    fn verdicts(case: &Case<'_>, held: Held) -> [Verdict; 4] {
        let core = core_of(case.base, case.slots);
        let record = |run_id: &str, rebuild| Record {
            run_id: run_id.into(),
            lineage: None,
            rebuild,
            needed_from: None,
        };
        let other = "2".repeat(40);
        let records = [
            Some(record(RUN, false)),
            Some(record(RUN, true)),
            Some(record(&other, false)),
            None,
        ];
        records.map(|record| {
            let facts = Facts {
                held,
                process: Process::of(record.as_ref().filter(|r| r.run_id == RUN)),
                acl_log: case.acl_log,
                core: &core,
                files: case.files,
            };
            judge(&facts).verdict
        })
    }

    fn file(next: Slot, t_eff: u64, marker: (Slot, u64)) -> BaseFile {
        BaseFile {
            next,
            t_eff,
            marker: Some(marker),
        }
    }

    const fn resume(start: Source, confirmed: bool) -> Verdict {
        Verdict::Resume { start, confirmed }
    }

    const fn build(source: Source) -> Verdict {
        let flush = true;
        Verdict::Build { source, flush }
    }

    const fn adopt(source: Source) -> Verdict {
        let flush = false;
        Verdict::Build { source, flush }
    }

    const fn keep(why: Why) -> [Verdict; 4] {
        [Verdict::Keep(why); 4]
    }

    /// the node of today: the whole log and no file
    #[test]
    fn a_node_with_its_whole_log() {
        // t_eff 5, 7, 7, 7, 9
        let slots = [Some(5), Some(7), None, Some(6), Some(9)];
        let whole = |acl_log| Case {
            base: (0, Some(0)),
            slots: &slots,
            files: &[],
            acl_log,
        };
        let from_log = build(Log);
        let foreign = Verdict::Keep(ForeignData);
        for (held, expected) in [
            (Empty, [adopt(Log); 4]),
            (Unproved, [from_log, from_log, foreign, foreign]),
            (
                Verified((1, 7)),
                [resume(Log, true), from_log, from_log, from_log],
            ),
            // its own ts_ms is lower than its t_eff
            (
                Verified((3, 7)),
                [resume(Log, true), from_log, from_log, from_log],
            ),
            (Verified((3, 6)), keep(Contradicted)),
            (Verified((2, 7)), keep(Contradicted)),
            (Verified((0, 7)), keep(Contradicted)),
        ] {
            assert_eq!(verdicts(&whole(true), held), expected, "{held:?}");
        }
        let ahead = Verified((5, 9));
        let wait = Verdict::Keep(NotReached);
        assert_eq!(
            verdicts(&whole(true), ahead),
            [resume(Log, false), wait, wait, wait]
        );
        // without a readable ACL log nothing resumes
        let unread = |held| verdicts(&whole(false), held)[0];
        assert_eq!(unread(Verified((1, 7))), from_log);
        assert_eq!(unread(ahead), wait);
        assert_eq!(unread(Verified((2, 7))), Verdict::Keep(Contradicted));
        // no slot is delivered yet
        let new = Case {
            slots: &[],
            ..whole(true)
        };
        assert_eq!(
            verdicts(&new, Unproved),
            [from_log, from_log, foreign, foreign]
        );
        assert_eq!(verdicts(&new, Verified((0, 5)))[3], wait);
    }

    /// a slot that the core was not asked for proves nothing, not even beside a file with the marker, and lets no
    /// file count
    #[test]
    fn a_core_without_an_answer_keeps_the_backend() {
        let core = CoreLog {
            at: Default::default(),
            ..core_of((0, Some(0)), &[Some(7); 10])
        };
        let facts = Facts {
            held: Verified((3, 7)),
            process: Process::Recorded { rebuild: false },
            acl_log: true,
            core: &core,
            files: &[file(5, 7, (3, 7))],
        };
        assert_eq!(judge(&facts).verdict, Verdict::Keep(NoBaseTEff));
        assert_eq!(place(&core, &facts.files[0]), Place::Outside);
        assert_eq!(core.instead(3), None);
    }

    /// LL6: nothing is emptied that nothing could fill again
    #[test]
    fn a_log_above_slot_0_without_a_file_builds_nothing() {
        for t_eff in [Some(100), None] {
            let case = Case {
                base: (100, t_eff),
                slots: &[Some(90), Some(120)],
                files: &[],
                acl_log: true,
            };
            let no_file = Verdict::Keep(NoBaseFile);
            let foreign = Verdict::Keep(ForeignData);
            assert_eq!(verdicts(&case, Empty), keep(NoBaseFile));
            assert_eq!(
                verdicts(&case, Unproved),
                [no_file, no_file, foreign, foreign]
            );
            assert_eq!(verdicts(&case, Verified((99, 100))), keep(NoBaseFile));
            let wait = Verdict::Keep(NotReached);
            assert_eq!(
                verdicts(&case, Verified((102, 120))),
                [no_file, wait, wait, wait]
            );
            let at_base = if t_eff.is_some() {
                NoBaseFile
            } else {
                NoBaseTEff
            };
            assert_eq!(verdicts(&case, Verified((100, 100))), keep(at_base));
        }
    }

    /// 10.5: only the t_eff below the base tells whether the log agrees at slot 100
    #[test]
    fn the_time_below_the_base_decides_the_first_slots() {
        let newer = [file(102, 120, (101, 120))];
        let both = [file(100, 100, (98, 100)), newer[0]];
        let case = |t_eff, files| Case {
            base: (100, t_eff),
            slots: &[Some(90), Some(120)],
            files,
            acl_log: true,
        };
        let marker = Verified((100, 100));
        let from_file = build(File(102));
        // no file lies at or below the marker, so the own process is built too
        assert_eq!(verdicts(&case(Some(100), &newer), marker), [from_file; 4]);
        assert_eq!(
            verdicts(&case(Some(110), &newer), marker),
            keep(Contradicted)
        );
        assert_eq!(verdicts(&case(None, &newer), marker), keep(NoBaseTEff));
        // a file is no substitute for the value of the WAL, unless it has the very marker
        assert_eq!(verdicts(&case(None, &both), marker), keep(NoBaseTEff));
        let [own, _, other, none] = verdicts(&case(None, &both), Verified((101, 120)));
        assert_eq!(
            (own, other, none),
            (resume(File(102), true), from_file, from_file)
        );
        // and with the value it is a start
        assert_eq!(
            verdicts(&case(Some(100), &both), marker)[0],
            resume(File(100), true)
        );
    }

    #[test]
    fn files_give_a_start_a_source_and_a_proof() {
        let bare = BaseFile {
            next: 100,
            t_eff: 0,
            marker: None,
        };
        let files = [file(103, 7, (102, 7)), file(101, 3, (100, 3))];
        let case = |files, t_eff| Case {
            base: (100, Some(t_eff)),
            slots: &[Some(3), Some(5), Some(7), Some(8)],
            files,
            acl_log: true,
        };
        let newest = build(File(103));
        for (held, expected) in [
            (Empty, [adopt(File(103)); 4]),
            (
                Verified((101, 5)),
                [resume(File(101), true), newest, newest, newest],
            ),
            (
                Verified((103, 8)),
                [resume(File(103), true), newest, newest, newest],
            ),
            // LL5: this node never confirmed it
            (Verified((99, 1)), keep(BelowBase)),
        ] {
            assert_eq!(verdicts(&case(&files, 0), held), expected, "{held:?}");
        }
        assert_eq!(
            verdicts(&case(&files, 0), Verified((104, 9)))[0],
            resume(File(103), false)
        );
        // row 5: a kept file has the marker below the base
        let below = [file(100, 2, (97, 2)), files[0]];
        assert_eq!(
            verdicts(&case(&below, 2), Verified((97, 2))),
            [resume(File(100), true), newest, newest, newest]
        );
        // a file without a marker lies below every marker
        assert_eq!(
            verdicts(&case(&[bare], 0), Verified((100, 3)))[0],
            resume(File(100), true)
        );
    }

    /// another time below its `next`, a `next` below the base or above the cursor
    #[test]
    fn a_file_of_another_history_counts_for_nothing() {
        for (next, t_eff) in [(102, 130), (100, 7), (99, 100), (103, 120)] {
            let case = Case {
                base: (100, Some(100)),
                slots: &[Some(90), Some(120)],
                files: &[file(next, t_eff, (98, 100))],
                acl_log: true,
            };
            for held in [Empty, Verified((98, 100))] {
                assert_eq!(verdicts(&case, held), keep(NoBaseFile), "{next} {held:?}");
            }
        }
    }

    fn shown(facts: &Facts<'_>, slots: &[Option<u64>]) -> String {
        let Facts {
            held,
            process,
            acl_log,
            core,
            files,
        } = facts;
        let below = (core.base, core.base_t_eff);
        format!("{held:?}, {process:?}, acl log {acl_log}, {below:?} {slots:?}, {files:?}")
    }

    /// calls it for each combination of small facts, with what the log holds from the base on
    fn combinations(mut check: impl FnMut(&Facts<'_>, &[Option<u64>])) {
        let values = [None, Some(4), Some(7)];
        let mut logs = vec![Vec::new()];
        logs.extend(values.map(|value| vec![value]));
        logs.extend(values.iter().flat_map(|a| values.map(|b| vec![*a, b])));
        let bare = |next, t_eff| BaseFile {
            next,
            t_eff,
            marker: None,
        };
        let of = |next: Slot| {
            let marked = |t_eff| Some(file(next, t_eff, (next - 1, t_eff)));
            match next {
                0 => vec![None, Some(bare(0, 0))],
                _ => vec![None, marked(5), marked(7), Some(bare(next, 5))],
            }
        };
        for (base, slots) in [(0, Some(0)), (2, Some(5)), (2, None)]
            .iter()
            .flat_map(|base| logs.iter().map(move |slots| (*base, slots)))
        {
            let core = core_of(base, slots);
            let (base, cursor) = (core.base, core.cursor);
            let mut lists = vec![Vec::new()];
            for next in base..=base + 2 {
                let with = |list: &Vec<BaseFile>| {
                    let list = list.clone();
                    let add = move |file| list.iter().copied().chain(file).collect::<Vec<_>>();
                    of(next).into_iter().map(add)
                };
                lists = lists.iter().flat_map(with).collect();
            }
            // below the base, and above every cursor
            let outside = [base.checked_sub(1), Some(base + 3)].into_iter().flatten();
            let outside = outside.map(|next| file(next, 7, (next - 1, 7)));
            lists.push(outside.collect());

            let markers = (0..=cursor).flat_map(|slot| [4, 5, 7].map(|t_eff| (slot, t_eff)));
            let mut held = vec![Empty, Unproved];
            held.extend(markers.map(Verified));
            for (files, &held) in lists.iter().flat_map(|f| held.iter().map(move |h| (f, h))) {
                for process in [
                    Process::Recorded { rebuild: false },
                    Process::Recorded { rebuild: true },
                    Process::Other,
                ] {
                    for acl_log in [true, false] {
                        let facts = Facts {
                            held,
                            process,
                            acl_log,
                            core: &core,
                            files,
                        };
                        check(&facts, slots);
                    }
                }
            }
        }
    }

    /// the first row of C9 that fits, in the words of the contract: B, c, M, G and the four answers
    fn row(facts: &Facts<'_>, slots: &[Option<u64>]) -> Verdict {
        let (b, c) = (facts.core.base, facts.core.cursor);
        let fold = |to: Slot| {
            let log = slots[..=(to - b) as usize].iter().flatten();
            let below = facts.core.base_t_eff?;
            Some(log.fold(below, |t_eff, ts_ms| t_eff.max(*ts_ms)))
        };
        let good = |file: &&BaseFile| {
            let t_eff = match file.next {
                next if next < b || next > c => return false,
                next if next == b => facts.core.base_t_eff,
                next => fold(next - 1),
            };
            t_eff.is_none_or(|t_eff| t_eff == file.t_eff)
        };
        let g: Vec<_> = facts.files.iter().filter(good).collect();
        let newest = |files: &[&BaseFile]| match files.iter().map(|file| file.next).max() {
            Some(next) => Some(File(next)),
            None if g.is_empty() && b == 0 => Some(Log),
            None => None,
        };
        let build = |flush| match newest(&g) {
            Some(source) => Verdict::Build { source, flush },
            None => Verdict::Keep(NoBaseFile),
        };
        let m = match (facts.held, facts.process) {
            (Empty, _) => return build(false),
            (Unproved, Process::Other) => return Verdict::Keep(ForeignData),
            (Unproved, Process::Recorded { .. }) => return build(true),
            (Verified(m), _) => m,
        };
        let held = (b..c).contains(&m.0).then(|| slots[(m.0 - b) as usize]);
        let agrees = held
            .is_some()
            .then(|| fold(m.0))
            .flatten()
            .map(|t_eff| t_eff == m.1);
        let contradicted = held == Some(None) || agrees == Some(false);
        let proved = agrees == Some(true) || g.iter().any(|file| file.marker == Some(m));
        let not_reached = m.0 >= c;

        if contradicted {
            return Verdict::Keep(Contradicted);
        }
        let own = facts.process == Process::Recorded { rebuild: false };
        if own && facts.acl_log && (proved || not_reached) {
            let mut below = g.clone();
            below.retain(|file| file.marker.is_none_or(|(slot, _)| slot <= m.0));
            match newest(&below) {
                Some(start) => return resume(start, proved),
                None if g.is_empty() => return Verdict::Keep(NoBaseFile),
                None => {}
            }
        }
        if proved {
            return build(true);
        }
        Verdict::Keep(match m.0 >= b {
            true if not_reached => NotReached,
            true => NoBaseTEff,
            false if g.is_empty() => NoBaseFile,
            false => BelowBase,
        })
    }

    #[test]
    fn every_combination_of_facts_gets_its_row() {
        let mut seen = std::collections::BTreeMap::new();
        combinations(|facts, slots| {
            let verdict = judge(facts).verdict;
            assert_eq!(verdict, row(facts, slots), "{}", shown(facts, slots));
            *seen.entry(format!("{verdict:?}")).or_insert(0) += 1;
        });
        // each verdict that there is, with the sources 0, File(0) and four files
        let of = |name: &str| seen.keys().filter(|key| key.contains(name)).count();
        assert_eq!(
            (of("Resume"), of("Build"), of("Keep")),
            (12, 12, 6),
            "{seen:?}"
        );
    }

    /// the loop of an open: what the verdict rests on is read, and a file with other bytes leaves G. so the open
    /// ends as if the damaged files had never been there, or keeps the backend with another reason
    #[test]
    fn no_verdict_rests_on_a_damaged_file() {
        combinations(|facts, slots| {
            if slots.len() != 2 {
                return;
            }
            for damaged in 0..1u32 << facts.files.len() {
                let is_damaged = |next| {
                    let at = facts.files.iter().position(|file| file.next == next);
                    damaged & 1 << at.unwrap() != 0
                };
                let mut files = facts.files.to_vec();
                let mut read = Vec::new();
                let settled = loop {
                    let judged = judge(&Facts {
                        files: &files,
                        ..*facts
                    });
                    let unread = judged.rests_on(None).find(|next| !read.contains(next));
                    let Some(next) = unread else { break judged };
                    read.push(next);
                    files.retain(|file| file.next != next || !is_damaged(next));
                };
                assert!(!settled.rests_on(None).any(is_damaged));
                let mut files = facts.files.to_vec();
                files.retain(|file| !is_damaged(file.next));
                let good = judge(&Facts {
                    files: &files,
                    ..*facts
                });
                match (settled.verdict, good.verdict) {
                    (Verdict::Keep(_), Verdict::Keep(_)) => {}
                    (settled, good) => {
                        assert_eq!(settled, good, "{}, {damaged:b}", shown(facts, slots));
                    }
                }
            }
        });
    }

    /// a store that has all slots from the start on needs no file. slot 0 of the log and a file at slot 0 differ
    /// in what has to be read
    #[test]
    fn a_verdict_names_the_files_that_have_to_be_read() {
        let judged = |verdict, proof| Judged { verdict, proof };
        for (judged, runs, uses, reads) in [
            (judged(resume(Log, true), None), None, Some(Log), vec![]),
            (judged(resume(Log, true), None), Some(0), None, vec![]),
            (
                judged(resume(File(0), true), None),
                None,
                Some(File(0)),
                vec![0],
            ),
            (judged(resume(File(0), true), None), Some(0), None, vec![]),
            (
                judged(resume(File(4), true), Some(8)),
                None,
                Some(File(4)),
                vec![8, 4],
            ),
            (
                judged(resume(File(4), true), Some(8)),
                Some(4),
                None,
                vec![8],
            ),
            (
                judged(resume(File(4), true), None),
                Some(5),
                Some(File(4)),
                vec![4],
            ),
            // the data are gone, so it needs the file whatever it runs from
            (
                judged(build(File(4)), Some(8)),
                Some(0),
                Some(File(4)),
                vec![8, 4],
            ),
            (judged(build(Log), None), Some(0), Some(Log), vec![]),
            (judged(Verdict::Keep(NotReached), None), None, None, vec![]),
        ] {
            assert_eq!(judged.uses(runs), uses, "{judged:?}, {runs:?}");
            let rests_on: Vec<_> = judged.rests_on(runs).collect();
            assert_eq!(rests_on, reads, "{judged:?}, {runs:?}");
        }
    }
}
