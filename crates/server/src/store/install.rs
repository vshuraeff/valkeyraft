//! the use of a base file of a peer (docs/decisions.md C12). for a store that runs, one above the log is an open whose
//! source is the file, and not the table. what goes wrong before the log begins at the file leaves the old log, and
//! after that the new one, so in both cases the next open finds what it builds from. for a store that waits only the
//! log moves, or the file is a kept one, and only the table of C9 decides what becomes of its backend

use super::*;
use crate::api::{Fit, Stand};
use crate::basefile::{BaseFile, BaseMeta};
use crate::status::NoCut;

pub(super) struct Install {
    pub(super) file: BaseFile,
    pub(super) points: Arc<Failpoints>,
}

impl Install {
    /// the flush is only for the data of this node: the process is the recorded one, and its marker lies below
    pub(super) fn fits(&self, held: Held, process: Process) -> bool {
        let below = match held {
            Held::Empty => true,
            Held::Verified((slot, _)) => slot < self.file.meta().next,
            Held::Unproved => false,
        };
        below && process == (Process::Recorded { rebuild: false })
    }

    /// step 3, by the actor. false: the log does not take the file any more
    pub(super) async fn moves_the_log(
        meta: &BaseMeta,
        events: &mpsc::UnboundedSender<StoreEvent>,
    ) -> bool {
        let (reply, answer) = oneshot::channel();
        let _ = events.send(StoreEvent::Install {
            config: Box::new(meta.config.clone()),
            t_eff: meta.t_eff,
            reply,
        });
        given(answer).await
    }
}

impl Sources {
    /// the file that an install has named. it lies above the cursor, so no list has it
    pub(super) async fn install(&mut self, file: BaseFile) -> valkeyraft_backend::Result<Judged> {
        let next = file.meta().next;
        self.files.push((open::BaseFile::from(file.meta()), file));
        self.check(next).await?;
        match self.is_checked(next) {
            true => Ok(Judged::of_an_install(next)),
            false => Err(std::io::Error::other("the fetched base file is damaged").into()),
        }
    }
}

impl Store {
    pub(super) fn stands(&self) -> Stand {
        match &self.backend {
            Local::Online(backend) if backend.confirmed => match self.taking {
                Some(_) => Stand::Takes,
                None => Stand::Runs,
            },
            Local::Online(_) | Local::Waiting(_) | Local::Foreign(_) => Stand::Waits,
            Local::Loading(_) => Stand::Opens,
        }
    }

    /// a file of a peer that has its name (C12). the store can have come past it since the actor judged it
    pub(super) async fn use_file(&mut self, file: Box<BaseFile>, fit: Fit) -> Result<Used> {
        let used = match (self.stands(), fit) {
            (Stand::Runs | Stand::Takes, Fit::Above) => return self.install(*file).await,
            (Stand::Runs | Stand::Takes, Fit::Within) => return Ok(self.adopt(file)),
            (Stand::Waits, Fit::Above) => self.move_the_log(&file).await?,
            (Stand::Waits, Fit::Within) => {
                self.keep_beside(&file).await?;
                true
            }
            (Stand::Opens, _) => false,
        };
        Ok(if used { Used::Yes } else { Used::No })
    }

    async fn install(&mut self, file: BaseFile) -> Result<Used> {
        let next = file.meta().next;
        if self.log.next() >= next {
            return Ok(Used::Passed);
        }
        self.install = Some(Install {
            file,
            points: self.points.clone(),
        });
        self.send(StoreEvent::Recovering);
        let (sessions, recovery) = (self.acl.life(), Recovery::new(false, self.log.next()));
        self.recover_rest(recovery).await?;
        // also when the backend came to nothing after the base had moved
        self.sessions_ended = sessions.is_over();
        Ok(match self.started && self.log.start() == next {
            true => Used::Yes,
            false => Used::No,
        })
    }

    /// the install that moves the log only. the backend gets no command here: the table of C9 judges it against the
    /// new base, now and in each later open, and builds it from the file or keeps it
    async fn move_the_log(&mut self, file: &BaseFile) -> Result<bool> {
        let (sessions, end) = (self.acl.life(), self.log.next());
        let resumed = match &self.backend {
            Local::Online(backend) => Some(backend.applier.marker()),
            _ => None,
        };
        if resumed.is_some() {
            self.send(StoreEvent::Recovering);
        }
        let moved = Install::moves_the_log(file.meta(), &self.events).await;
        self.sessions_ended = sessions.is_over();
        match (resumed, moved) {
            (Some(_), false) => self.recover_rest(Recovery::new(false, end)).await?,
            // its log ends below the file, so it begins again there
            (Some(marker), true) => {
                let why = Why::NotReached;
                self.end(Local::Waiting(Kept { marker, why }));
                self.reopen().await?;
            }
            (None, _) => self.check_waiting().await?,
        }
        if moved {
            self.counts_from(file).await;
        }
        Ok(moved)
    }

    /// a file of the own log for a store that waits: a source for its backend, or the next cut
    async fn keep_beside(&mut self, file: &BaseFile) -> Result<()> {
        self.counts_from(file).await;
        self.check_waiting().await?;
        if matches!(self.backend, Local::Waiting(_) | Local::Foreign(_)) {
            self.cut_beside(file).await;
        }
        Ok(())
    }

    /// the log of the node alone, because this store has none. nothing opens the backend meanwhile
    async fn cut_beside(&mut self, file: &BaseFile) {
        let own = self.waits_for_its_own().await;
        let no_cut = |why| self.status.bases.change(|known| known.no_cut = why);
        let target = match cut::beside(self.around(), file.sha256(), own).await {
            Ok(Ok(target)) => target,
            Ok(Err(why)) => return no_cut(Some(why)),
            Err(why) => {
                tracing::warn!(event = "log_not_cut", why, "the log keeps its slots");
                return no_cut(Some(NoCut::Failed));
            }
        };
        let (reply, answer) = oneshot::channel();
        self.send(StoreEvent::Cut {
            config: Box::new(target.meta().config.clone()),
            t_eff: target.meta().t_eff,
            reply,
        });
        if let Err(why) = given(answer).await {
            return no_cut(Some(why));
        }
        no_cut(None);
        self.points.hit(Failpoint::AfterLogCut);
        let status = self.status.clone();
        let removed = tokio::task::spawn_blocking(move || target.remove_older(&status)).await;
        if let Err(why) = removed.unwrap_or_else(|error| Err(error.to_string())) {
            tracing::warn!(why, "the base files below the log stay");
        }
    }

    /// whether this node built the process at the address (C10). none did if no record names it. one that gives no
    /// answer now is what the last open found, or it can be the own one
    async fn waits_for_its_own(&self) -> bool {
        let record = match Record::load(&self.config.wal_dir) {
            Ok(Some(record)) => record,
            Ok(None) => return false,
            Err(_) => return true,
        };
        let addr = &self.config.backend_addr;
        let run_id = async { look(addr).await?.run_id().await };
        match answered(self.timing.step_timeout, run_id).await {
            Ok(run_id) => run_id == record.run_id,
            Err(_) => !matches!(self.backend, Local::Foreign(_)),
        }
    }

    /// the schedule counts the log from here, though nobody counted the bytes that lie above the file already
    async fn counts_from(&self, file: &BaseFile) {
        let around = self.around();
        if let Err(why) = around.sources().await {
            tracing::warn!(why, "base_dir cannot be read");
        }
        let (next, written) = (file.meta().next, self.status.wal_written.get() as i64);
        self.status.bases.change(|known| {
            if known.newest.is_some_and(|newest| newest.next == next) {
                known.written.get_or_insert(written);
            }
        });
    }

    /// what lies in the directory now, beside the batches. a take looks by itself, and one that has ended before
    /// this look has said more
    pub(super) fn look_at_files(&self) {
        if self.taking.is_none() {
            let (around, before) = (self.around(), self.status.bases.read().newest);
            tokio::spawn(async move { around.look(before).await });
        }
    }
}
