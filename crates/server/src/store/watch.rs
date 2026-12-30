//! the certification of WATCH (decisions B1 and C13). it is a function of the decided log from slot 0 on: a
//! store that begins at a base file has the table of that file and folds on

use valkeyraft_proto::{EntryKind, Slot, Touch, Value, Watch};

use crate::basefile::{TouchTable, watch_bucket};

impl TouchTable {
    /// a transaction with these watches aborts at `t_eff`, behind the entries of this table. it does so
    /// at every later place too: a touch only moves on, and so does the time of the log. the touch of
    /// another key of the bucket counts as one of the key
    pub(super) fn breaks(&self, watch: &[Watch], t_eff: u64) -> bool {
        watch.iter().any(|w| {
            let db = self.dbs.get(usize::from(w.db)).copied();
            let last = self.buckets[watch_bucket(w.db, &w.key)]
                .max(db.unwrap_or(0))
                .max(self.all);
            last > w.from || u64::try_from(w.deadline).is_ok_and(|d| w.seen_ms < d && d <= t_eff)
        })
    }

    pub(super) fn certify(&mut self, value: &Value, slot: Slot, t_eff: u64) -> bool {
        let aborted = self.aborted(value, t_eff);
        if !aborted {
            self.record(value, slot);
        }
        aborted
    }

    pub(super) fn aborted(&self, value: &Value, t_eff: u64) -> bool {
        let Value::Entry(entry) = value else {
            return false;
        };
        entry.kind == EntryKind::Txn && self.breaks(&entry.watch, t_eff)
    }

    pub(super) fn record(&mut self, value: &Value, slot: Slot) {
        let Value::Entry(entry) = value else {
            return;
        };
        if !matches!(entry.kind, EntryKind::Cmd | EntryKind::Txn) {
            return;
        }
        let touch = slot + 1;
        for key in &entry.keys {
            self.buckets[watch_bucket(entry.db, key)] = touch;
        }
        for touched in &entry.touches {
            match touched {
                Touch::Key { db, key } => self.buckets[watch_bucket(*db, key)] = touch,
                Touch::Db(db) => {
                    if let Some(last) = self.dbs.get_mut(usize::from(*db)) {
                        *last = touch;
                    }
                }
                Touch::All => self.all = touch,
            }
        }
    }

    /// becomes the other one in its own memory, so no third table stands beside the two
    pub(super) fn copy_from(&mut self, other: &Self) {
        self.buckets.copy_from_slice(&other.buckets);
        (self.dbs, self.all) = (other.dbs, other.all);
    }
}
