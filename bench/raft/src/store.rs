//! fresh files for one run. no restart, log cut or snapshot during the measurement.

use super::C;
use futures_util::{Stream, StreamExt};
use openraft::{
    impls::EntryPayload,
    storage::{
        EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
        RaftStateMachine,
    },
    type_config::{
        TypeConfigExt,
        alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf},
    },
};
use std::{
    collections::BTreeMap,
    fmt::Debug,
    io,
    ops::RangeBounds,
    sync::{Arc, Mutex},
};
use tokio::{fs::File, io::AsyncWriteExt, sync::mpsc};

#[derive(Default)]
struct Records {
    vote: Option<VoteOf<C>>,
    entries: BTreeMap<u64, EntryOf<C>>,
}

#[derive(Clone, Default)]
pub struct Reader(Arc<Mutex<Records>>);

impl RaftLogReader<C> for Reader {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: R,
    ) -> io::Result<Vec<EntryOf<C>>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .entries
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<C>>> {
        Ok(self.0.lock().unwrap().vote)
    }
}

pub struct Log {
    reader: Reader,
    writes: mpsc::Sender<(Vec<u8>, IOFlushed<C>)>,
}

enum Disk {
    File {
        file: File,
        sync: bool,
    },
    #[cfg(test)]
    Clock(mpsc::UnboundedReceiver<std::time::Duration>),
}

impl Disk {
    async fn save(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self {
            Self::File { file, sync } => {
                file.write_all(bytes).await?;
                file.flush().await?;
                if *sync {
                    file.sync_all().await?;
                }
            }
            #[cfg(test)]
            Self::Clock(delays) => {
                if let Ok(delay) = delays.try_recv() {
                    tokio::time::sleep(delay).await;
                }
            }
        }
        Ok(())
    }
}

impl Log {
    pub fn new(sync: bool) -> io::Result<Self> {
        Ok(Self::start(Disk::File {
            file: File::from_std(tempfile::tempfile()?),
            sync,
        }))
    }

    #[cfg(test)]
    pub fn clock() -> (Self, mpsc::UnboundedSender<std::time::Duration>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (Self::start(Disk::Clock(rx)), tx)
    }

    // One writer for both kinds of record. A vote cannot pass an earlier append.
    fn start(mut disk: Disk) -> Self {
        let (writes, mut queue) = mpsc::channel::<(Vec<u8>, IOFlushed<C>)>(64);
        tokio::spawn(async move {
            let mut following = Vec::new();
            while let Some((mut bytes, first)) = queue.recv().await {
                // Share one write and sync among the records already waiting, without a timer.
                while let Ok((more, done)) = queue.try_recv() {
                    bytes.extend_from_slice(&more);
                    following.push(done);
                }
                if let Err(error) = disk.save(&bytes).await {
                    queue.close();
                    first.io_completed(Err(error));
                    while let Some((_, done)) = queue.recv().await {
                        following.push(done);
                    }
                    for done in following {
                        done.io_completed(Err(io::Error::other("log writer failed")));
                    }
                    return;
                }
                first.io_completed(Ok(()));
                for done in following.drain(..) {
                    done.io_completed(Ok(()));
                }
            }
        });
        Self {
            reader: Reader::default(),
            writes,
        }
    }
}

impl RaftLogStorage<C> for Log {
    type LogReader = Reader;

    async fn get_log_state(&mut self) -> io::Result<LogState<C>> {
        let records = self.reader.0.lock().unwrap();
        Ok(LogState {
            last_purged_log_id: None,
            last_log_id: records.entries.last_key_value().map(|(_, e)| e.log_id),
        })
    }

    async fn get_log_reader(&mut self) -> Reader {
        self.reader.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<C>) -> io::Result<()> {
        let bytes = postcard::to_stdvec(vote).map_err(io::Error::other)?;
        let (tx, rx) = C::oneshot();
        self.writes
            .send((bytes, IOFlushed::signal(tx)))
            .await
            .map_err(|_| io::Error::other("log writer stopped"))?;
        rx.await.map_err(io::Error::other)??;
        self.reader.0.lock().unwrap().vote = Some(*vote);
        Ok(())
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<C>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<C>> + Send,
        I::IntoIter: Send,
    {
        let batch: Vec<_> = entries.into_iter().collect();
        let bytes = postcard::to_stdvec(&batch).map_err(io::Error::other)?;
        let place = self
            .writes
            .reserve()
            .await
            .map_err(|_| io::Error::other("log writer stopped"))?;
        // Readers can replicate these entries while the writer makes them durable.
        let mut records = self.reader.0.lock().unwrap();
        for entry in batch {
            records.entries.insert(entry.log_id.index, entry);
        }
        place.send((bytes, callback));
        Ok(())
    }

    async fn truncate_after(&mut self, _: Option<LogIdOf<C>>) -> io::Result<()> {
        Err(io::Error::other("unexpected log conflict"))
    }

    async fn purge(&mut self, _: LogIdOf<C>) -> io::Result<()> {
        Err(io::Error::other("unexpected purge"))
    }
}

#[cfg(test)]
fn blank(index: u64) -> EntryOf<C> {
    use openraft::{
        LogId,
        impls::{Entry, leader_id_adv::LeaderId},
    };

    Entry {
        log_id: LogId::new(
            LeaderId {
                term: 1,
                node_id: 0,
            },
            index,
        ),
        payload: EntryPayload::Blank,
    }
}

#[tokio::test(start_paused = true)]
async fn append_is_readable_before_sync_and_a_vote_waits_for_both_syncs() {
    use std::time::Duration;
    use tokio::time::Instant;

    let (mut log, delays) = Log::clock();
    let mut reader = log.get_log_reader().await;
    let ms = Duration::from_millis;
    delays.send(ms(20)).unwrap();
    delays.send(ms(7)).unwrap();
    let (tx, rx) = C::oneshot();
    let start = Instant::now();
    log.append([blank(0)], IOFlushed::signal(tx)).await.unwrap();
    assert_eq!(reader.try_get_log_entries(0..1).await.unwrap().len(), 1);
    assert_eq!(start.elapsed(), ms(0));
    let vote = openraft::Vote::new(2, 1);
    tokio::join!(
        async {
            rx.await.unwrap().unwrap();
            assert_eq!(start.elapsed(), ms(20));
            assert_eq!(reader.read_vote().await.unwrap(), None);
        },
        async {
            tokio::time::sleep(ms(1)).await;
            log.save_vote(&vote).await.unwrap();
            assert_eq!(start.elapsed(), ms(27));
        }
    );
    assert_eq!(reader.read_vote().await.unwrap(), Some(vote));
}

#[tokio::test(start_paused = true)]
async fn three_appends_and_a_vote_behind_one_sync_share_the_next() {
    use std::time::Duration;
    use tokio::time::Instant;

    let (mut log, delays) = Log::clock();
    let ms = Duration::from_millis;
    let start = Instant::now();
    let mut completions = Vec::new();
    for index in 0..4 {
        delays.send(ms(20)).unwrap();
        let (tx, rx) = C::oneshot();
        log.append([blank(index)], IOFlushed::signal(tx))
            .await
            .unwrap();
        completions.push(rx);
        if index == 0 {
            tokio::time::sleep(ms(1)).await;
        }
    }
    assert_eq!(start.elapsed(), ms(1));
    let vote = openraft::Vote::new(2, 1);
    let (times, voted) = tokio::join!(
        async {
            let mut times = Vec::new();
            for completion in completions {
                completion.await.unwrap().unwrap();
                times.push(start.elapsed());
            }
            times
        },
        async {
            log.save_vote(&vote).await.unwrap();
            start.elapsed()
        }
    );
    assert_eq!(times, [ms(20), ms(40), ms(40), ms(40)]);
    assert_eq!(voted, ms(40));
}

#[derive(Default)]
pub struct State {
    last: Option<LogIdOf<C>>,
    members: StoredMembershipOf<C>,
    keys: BTreeMap<String, String>,
}

impl RaftStateMachine<C> for State {
    type SnapshotData = ();
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> io::Result<(Option<LogIdOf<C>>, StoredMembershipOf<C>)> {
        Ok((self.last, self.members.clone()))
    }

    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<C>>> + Unpin + Send,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            self.last = Some(entry.log_id);
            let mut reply = 0;
            match entry.payload {
                EntryPayload::Membership(m) => {
                    self.members = StoredMembershipOf::<C>::new(self.last, m)
                }
                EntryPayload::Normal(super::Command(args)) => match args[0].as_str() {
                    "SET" => {
                        self.keys.insert(args[1].clone(), args[2].clone());
                    }
                    "INCR" => {
                        let value = self
                            .keys
                            .entry(args[1].clone())
                            .or_insert_with(|| "0".into());
                        reply = value.parse::<u64>().unwrap() + 1;
                        *value = reply.to_string();
                    }
                    "RING" => assert_eq!(args[1], "SYNC"),
                    _ => unreachable!(),
                },
                EntryPayload::Blank => {}
            }
            if let Some(r) = responder {
                r.send(reply);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        unreachable!()
    }
    async fn install_snapshot(&mut self, _: &SnapshotMetaOf<C>, _: ()) -> io::Result<()> {
        unreachable!()
    }
    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<C, ()>>> {
        Ok(None)
    }
}

impl RaftSnapshotBuilder<C> for State {
    type SnapshotData = ();
    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<C, ()>> {
        unreachable!()
    }
}
