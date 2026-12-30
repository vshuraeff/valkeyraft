//! the table of WATCH beside the exact index that it took the place of: what differs, and what each costs

use std::collections::HashMap;

use super::{start::generated, *};
use crate::basefile::watch_bucket;

/// two keys of db 0 with one bucket, found by a search
pub(super) const PAIR: [&str; 2] = ["c331", "c1184"];

/// the last touch of each key, as the store kept it before the table. it knows no other key of a bucket
#[derive(Clone, Default)]
struct ExactIndex {
    key: HashMap<(u8, Bytes), Slot>,
    db: HashMap<u8, Slot>,
    all: Option<Slot>,
}

impl ExactIndex {
    fn breaks(&self, watch: &[Watch], t_eff: u64) -> bool {
        watch.iter().any(|w| {
            let last_touch = self
                .key
                .get(&(w.db, w.key.clone()))
                .copied()
                .max(self.db.get(&w.db).copied())
                .max(self.all);
            last_touch.is_some_and(|last| last >= w.from)
                || u64::try_from(w.deadline).is_ok_and(|d| w.seen_ms < d && d <= t_eff)
        })
    }

    fn record(&mut self, value: &Value, slot: Slot) {
        use valkeyraft_proto::Touch;
        let Value::Entry(entry) = value else { return };
        if !matches!(entry.kind, EntryKind::Cmd | EntryKind::Txn) {
            return;
        }
        for key in &entry.keys {
            self.key.insert((entry.db, key.clone()), slot);
        }
        for touch in &entry.touches {
            match touch {
                Touch::Key { db, key } => drop(self.key.insert((*db, key.clone()), slot)),
                Touch::Db(db) => drop(self.db.insert(*db, slot)),
                Touch::All => self.all = Some(slot),
            }
        }
    }

    /// another key of the bucket was touched since the watch began
    fn collides(&self, watch: &Watch) -> bool {
        let bucket = watch_bucket(watch.db, &watch.key);
        self.key.iter().any(|((db, key), last)| {
            (*db, key) != (watch.db, &watch.key)
                && *last >= watch.from
                && watch_bucket(*db, key) == bucket
        })
    }
}

/// no transaction commits that the exact index aborts, and each other one that aborts has a collision. both hold
/// the entries that the verdicts of the table let run: with verdicts of its own the index would know other touches
#[test]
fn a_real_touch_always_aborts_and_each_other_abort_is_a_collision() {
    assert_eq!(
        PAIR.map(|key| watch_bucket(0, key.as_bytes())),
        [1_331_870; 2]
    );
    for seed in 1..=8 {
        let (mut table, mut exact) = (TouchTable::default(), ExactIndex::default());
        let (mut t_eff, mut real, mut collisions) = (0, 0, 0);
        for (slot, value) in (0..).zip(&generated(seed)) {
            let Value::Entry(entry) = value else { continue };
            t_eff = t_eff.max(entry.ts_ms);
            let by_key = entry.kind == EntryKind::Txn && exact.breaks(&entry.watch, t_eff);
            let aborted = table.certify(value, slot, t_eff);
            match (aborted, by_key) {
                (false, true) => panic!("seed {seed}: slot {slot} commits over a touch"),
                (true, true) => real += 1,
                (true, false) => {
                    let collides = entry.watch.iter().any(|watch| exact.collides(watch));
                    assert!(collides, "seed {seed}: slot {slot} aborts without a touch");
                    collisions += 1;
                }
                (false, false) => {}
            }
            if !aborted {
                exact.record(value, slot);
            }
        }
        assert!(real > 100 && collisions > 0, "{real} and {collisions}");
    }
}

/// memory of this process in MiB
fn resident() -> u64 {
    let pid = std::process::id().to_string();
    let mut ps = std::process::Command::new("ps");
    let out = ps.args(["-o", "rss=", "-p", &pid]).output().unwrap().stdout;
    String::from_utf8(out)
        .unwrap()
        .trim()
        .parse::<u64>()
        .unwrap()
        / 1024
}

/// what a write costs in the table and in the exact index behind a million keys, and the memory of both behind
/// ten million
#[test]
#[ignore = "a measurement: cargo test --release, with --nocapture"]
fn measure_the_table_beside_the_exact_index() {
    /// `len` writes of this many keys each, the first of them key `from`
    fn writes(from: usize, len: usize, keys: usize) -> impl Iterator<Item = Value> {
        (0..len).map(move |n| {
            let mut value = increment(0, 0, b"").value;
            let Value::Entry(entry) = &mut value else {
                unreachable!()
            };
            let first = from + n * keys;
            entry.keys = (first..first + keys)
                .map(|key| format!("key:{key:09}").into())
                .collect();
            value
        })
    }
    // first, while no freed memory hides what they take
    let start = resident();
    let mut table = TouchTable::default();
    writes(0, 100_000, 100).for_each(|value| table.record(&value, 1 << 40));
    let with_table = resident();
    let mut exact = ExactIndex::default();
    writes(0, 100_000, 100).for_each(|value| exact.record(&value, 1));
    let (of_table, of_index) = (with_table - start, resident() - with_table);
    println!("10 million keys: table {of_table} MiB, index {of_index} MiB");
    let begun = std::time::Instant::now();
    let copy = table.clone();
    println!("a copy of the table: {:?}", begun.elapsed());
    let begun = std::time::Instant::now();
    let bytes = postcard::to_allocvec(&copy).unwrap();
    println!(
        "{} bytes in a file, encoded in {:?}",
        bytes.len(),
        begun.elapsed()
    );

    let (mut table, mut exact) = (TouchTable::default(), ExactIndex::default());
    for value in writes(0, 10_000, 100) {
        table.record(&value, 1);
        exact.record(&value, 1);
    }
    for round in 0..3 {
        for (keys, len) in [(1, 100_000), (100, 10_000)] {
            let values: Vec<_> = writes(0, len, keys).collect();
            let begun = std::time::Instant::now();
            values.iter().for_each(|value| table.record(value, 2));
            let of_table = begun.elapsed() / len as u32;
            let begun = std::time::Instant::now();
            values.iter().for_each(|value| exact.record(value, 2));
            let of_index = begun.elapsed() / len as u32;
            println!(
                "round {round}, a write of {keys} keys: table {of_table:?}, index {of_index:?}"
            );
        }
    }
}
