use std::fs;
use std::os::unix::fs::PermissionsExt;

use super::super::tests::{
    config, seed_list,
    segments::{birth, closed_segments},
};
use super::*;
use crate::config::Fsync;
use crate::wal::tests::until_free;

type Files = Vec<(std::path::PathBuf, Vec<u8>, std::time::SystemTime, u32)>;

/// everything below the directory: names, contents, times and rights
fn files(dir: &Path) -> Files {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let meta = path.metadata().unwrap();
        let content = match meta.is_dir() {
            true => {
                found.extend(files(&path));
                Vec::new()
            }
            false => fs::read(&path).unwrap(),
        };
        let mode = meta.permissions().mode();
        found.push((path, content, meta.modified().unwrap(), mode));
    }
    found.sort();
    found
}

/// the answer, which leaves the directory as it was
fn info(dir: &Path) -> (bool, String) {
    let before = files(dir);
    let answer = wal_info(dir);
    assert!(files(dir) == before, "it changed something");
    answer
}

fn line<'a>(text: &'a str, name: &str) -> &'a str {
    let found = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(": "));
    found.unwrap_or_else(|| panic!("no {name} in {text}"))
}

fn frames(records: &[Record<WalRecord>]) -> Vec<Vec<u8>> {
    let frame = |r| postcard::to_allocvec(r).unwrap();
    records.iter().map(frame).collect()
}

/// a stopped log of node 0 of three with these records after its first group
fn log_with(records: &[Record<WalRecord>]) -> (tempfile::TempDir, Config) {
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir);
    let (mut wal, ..) = open(&config, &Status::new(&config)).unwrap();
    wal.append_group(&frames(records)).unwrap();
    drop(wal);
    until_free(&config.wal_dir);
    (dir, config)
}

fn segment(config: &Config, seq: u64) -> std::path::PathBuf {
    config.wal_dir.join(format!("log/{seq:016x}.seg"))
}

fn append(path: &Path, bytes: &[u8]) {
    let mut log = fs::read(path).unwrap();
    log.extend(bytes);
    fs::write(path, log).unwrap();
}

const PEER: Record<WalRecord> = Record::Peer(PeerRecord::Said {
    peer: 2,
    uid: 0xab,
    born: true,
});
const JOINED: WalRecord = WalRecord::Joined { fence: 7, round: 3 };

fn listed() -> Record<WalRecord> {
    Record::Peer(birth())
}

fn rolled(had: u64, seen: u64) -> Record<WalRecord> {
    let why = Why::Votes { had, seen };
    Record::Peer(PeerRecord::RolledBack { peer: 1, why })
}

#[test]
fn every_list_must_be_dead_but_the_ids_count_across_lists() {
    let voters = ConfigState::genesis(3);
    let PeerRecord::Birth(a) = birth() else {
        unreachable!()
    };
    let mut b = a.clone();
    b.uids[0].1 += 1;
    b.uids[1].1 += 1;
    let disk = |list: &Birth, joined| Disk {
        birth: Some(list.clone()),
        joined,
        displaced: false,
    };
    let mut logs = BTreeMap::new();
    assert!(check_lists(&voters, &logs).is_err());
    logs.insert(a.uids[0], disk(&a, false));
    logs.insert(b.uids[0], disk(&b, false));
    // two directories of the same id cannot rule out a third, unseen list
    assert!(check_lists(&voters, &logs).is_err());
    logs.remove(&b.uids[0]);
    logs.insert(b.uids[1], disk(&b, true));
    // the only known voter of b joined. its two peers can have served writes
    assert!(check_lists(&voters, &logs).is_err());
    logs.insert(b.uids[1], disk(&b, false));
    assert!(check_lists(&voters, &logs).is_ok());
    logs.get_mut(&b.uids[1]).unwrap().displaced = true;
    assert!(check_lists(&voters, &logs).is_err());
    // with five voters, two logs are too few to rule out a majority on a.
    // but one of them joined under b, so it cannot have joined under a.
    let voters = ConfigState::genesis(5);
    let a = Birth {
        first: First::of(&voters, None),
        uids: vec![(0, 1), (1, 2), (2, 3), (3, 4), (4, 5)],
    };
    let mut b = a.clone();
    b.uids[0].1 += 10;
    b.uids[2].1 += 10;
    let logs = BTreeMap::from([
        (a.uids[0], disk(&a, true)),
        (b.uids[1], disk(&b, true)),
        (b.uids[2], disk(&b, false)),
    ]);
    assert!(check_lists(&voters, &logs).is_ok());
}

#[test]
fn one_of_a_pair_rules_out_a_majority_without_it() {
    let voters = ConfigState::genesis(2);
    let list = Birth {
        first: First::of(&voters, None),
        uids: vec![(0, 5), (1, 7)],
    };
    let logs = BTreeMap::from([(
        (0, 5),
        Disk {
            birth: Some(list),
            joined: true,
            displaced: false,
        },
    )]);
    assert!(check_lists(&voters, &logs).is_ok());
}

#[test]
fn begin_again_locks_and_reads_every_log_without_repair() {
    let left = tempfile::tempdir().unwrap();
    let right = tempfile::tempdir().unwrap();
    let a = config(&left);
    let mut b = config(&right);
    b.node_id = 1;
    b.peers[0].id = 0;
    let dirs = [a.wal_dir.clone(), b.wal_dir.clone()];
    let (mut wal, _, first) = open(&a, &Status::new(&a)).unwrap();
    let (other, _, second) = open(&b, &Status::new(&b)).unwrap();
    let list = Birth {
        first: First::of(&ConfigState::genesis(3), None),
        uids: vec![(0, first.header.uid), (1, second.header.uid), (2, 9)],
    };
    let lineage = list.lineage("test");
    wal.append_group(&frames(&[
        Record::Peer(PeerRecord::Birth(list.clone())),
        Record::Lineage(lineage),
        Record::Core(JOINED),
    ]))
    .unwrap();
    drop(wal);
    until_free(&a.wal_dir);
    let incomplete = |paths: &[std::path::PathBuf]| {
        let (yes, answer) = begin_again(paths);
        assert!(!yes && answer.contains("check incomplete"), "{answer}");
        assert!(!answer.contains("start a new cluster"), "{answer}");
    };
    incomplete(&dirs);
    drop(other);
    until_free(&b.wal_dir);
    let before = dirs.each_ref().map(|dir| files(dir));
    assert!(!begin_again(&dirs[..1]).0);
    let (yes, answer) = begin_again(&dirs[1..]);
    assert!(
        !yes && answer.contains(
            "If you know that no client got an answer, start a new cluster with empty directories"
        )
    );
    assert!(
        answer.contains("restore a backup")
            && answer.contains("Writes that this directory does not hold are lost")
    );
    let (yes, answer) = begin_again(&dirs);
    assert!(yes, "{answer}");
    for (id, uid) in [(0, first.header.uid), (1, second.header.uid)] {
        let row = format!("id {id}, uid {uid:016x}, path {:?}", dirs[id]);
        assert!(answer.contains(&row), "{answer}");
    }
    for text in [
        "Give the directory that each node file names now",
        "no node may have run since it was made",
        "ids without a directory: [2]",
        "two ids out of three",
        "one id in a pair",
        "older copy",
        "no client",
    ] {
        assert!(answer.contains(text), "{answer}");
    }
    // a second process has the list of the first, before and after its local Lost
    let mut records = vec![Record::Peer(PeerRecord::Birth(list))];
    let lost = |peer| {
        Record::Peer(PeerRecord::Lost {
            peer,
            named: first.header.uid,
        })
    };
    for peer in [None, Some(0), Some(2)] {
        records.truncate(1);
        records.extend(peer.map(lost));
        let (_dir, extra) = log_with(&records);
        let all = [dirs[0].clone(), dirs[1].clone(), extra.wal_dir.clone()];
        let before = files(&extra.wal_dir);
        let (yes, answer) = begin_again(&all);
        assert_eq!(yes, peer != Some(2), "{answer}");
        if !yes {
            assert!(
                answer.contains("peer reported") && answer.contains("restore"),
                "{answer}"
            );
        }
        assert!(files(&extra.wal_dir) == before);
    }
    let extra = tempfile::tempdir().unwrap();
    let mut all = dirs.to_vec();
    all.push(extra.path().to_owned());
    incomplete(&all);
    assert!(files(extra.path()).is_empty());
    let mut c = config(&extra);
    c.cluster_name = "another".into();
    drop(open(&c, &Status::new(&c)).unwrap());
    until_free(&c.wal_dir);
    assert!(begin_again(&all).1.contains("different clusters"));
    fs::copy(segment(&a, 0), segment(&c, 0)).unwrap();
    assert!(begin_again(&all).1.contains("two copies"));
    assert!(dirs.each_ref().map(|dir| files(dir)) == before);
    c.cluster_name = "test".into();
    let (mut copy, ..) = open(&c, &Status::new(&c)).unwrap();
    copy.append_group(&frames(&[rolled(1, 2)])).unwrap();
    drop(copy);
    until_free(&c.wal_dir);
    assert!(begin_again(&all[1..]).1.contains("rolled back"));

    let (mut wal, ..) = open(&a, &Status::new(&a)).unwrap();
    wal.append_group(&frames(&[Record::Core(WalRecord::Born)]))
        .unwrap();
    drop(wal);
    until_free(&a.wal_dir);
    let (yes, answer) = begin_again(&dirs);
    assert!(
        !yes && answer.contains("Born") && answer.contains("restore"),
        "{answer}"
    );
    append(&segment(&b, 0), &[7; 5]);
    let torn = files(&b.wal_dir);
    incomplete(&dirs);
    assert!(files(&b.wal_dir) == torn);
}

/// node `id` of a cluster with the ids 0, 2 and 5
fn with_gaps(dir: &tempfile::TempDir, id: NodeId) -> Config {
    let mut c = config(dir);
    c.node_id = id;
    let others = [0, 2, 5].into_iter().filter(|other| *other != id);
    for (peer, other) in c.peers.iter_mut().zip(others) {
        peer.id = other;
    }
    c
}

/// but for recover-one the tools have no node file, so the list has to come from the log
#[test]
fn every_offline_tool_reads_a_first_list_with_gaps() {
    let temp = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let [a, b] = [with_gaps(&temp[0], 0), with_gaps(&temp[1], 5)];
    let (mut wal, core, first) = open(&a, &Status::new(&a)).unwrap();
    let (other, _, second) = open(&b, &Status::new(&b)).unwrap();
    let list = Birth {
        first: First::of(core.table().0, None),
        uids: vec![(0, first.header.uid), (2, 9), (5, second.header.uid)],
    };
    let lineage = list.lineage("test");
    wal.append_group(&frames(&[
        Record::Peer(PeerRecord::Birth(list)),
        Record::Lineage(lineage),
        Record::Core(WalRecord::joined(0, 0)),
    ]))
    .unwrap();
    drop((wal, other));
    until_free(&a.wal_dir);
    until_free(&b.wal_dir);
    let mut refused = Vec::new();
    let (yes, text) = begin_again(&[a.wal_dir.clone(), b.wal_dir.clone()]);
    refused.extend((!yes).then_some(("begin-again", text)));
    let (mut wal, ..) = open(&a, &Status::new(&a)).unwrap();
    wal.append_group(&frames(&[Record::Core(WalRecord::Born)]))
        .unwrap();
    drop(wal);
    until_free(&a.wal_dir);
    let (opens, text) = info(&a.wal_dir);
    if opens {
        assert_eq!(line(&text, "first members"), "0, 2, 5");
    }
    refused.extend((!opens).then_some(("wal-info", text)));
    let mut meta = crate::basefile::tests::meta(1);
    (meta.cluster_name, meta.lineage) = ("test".to_owned(), lineage);
    if let (Err(error), _) = check_backup((&a.wal_dir, None), Some((&meta, [0; 32]))) {
        refused.push(("backup-verify", format!("{error:#}")));
    }
    if let Err(error) = recover_one(&a, "run", true, io::sink()) {
        refused.push(("recover-one", format!("{error:#}")));
    }
    let (opens, text) = info(&a.wal_dir);
    refused.extend((!opens).then_some(("wal-info after recover-one", text)));
    assert!(refused.is_empty(), "{refused:#?}");
}

#[test]
fn recovery_refusals_leave_every_file_alone() {
    use crate::node::tests::change;
    use valkeyraft_proto::Op;

    let lost = Record::Peer(PeerRecord::Lost { peer: 1, named: 9 });
    let remove = change(0, Op::Remove { id: 0 });
    let accepted = Record::Core(WalRecord::Accept {
        ballot: Ballot::implicit(0),
        owner: 0,
        from: 0,
        to: 1,
        values: vec![(0, remove.clone())],
    });
    let decided = Record::Core(WalRecord::Decided {
        values: vec![(0, remove)],
    });
    let refuse = |c: &Config, why: &str| {
        let before = files(&c.wal_dir);
        let mut out = Vec::new();
        let error = recover_one(c, "run", true, &mut out).unwrap_err();
        let text = format!("{error:#}");
        assert!(text.contains(why) && text.contains("salvage"), "{text}");
        assert!(out.is_empty() && files(&c.wal_dir) == before);
    };
    for (born, more, why) in [
        (false, None, "joined live data voter"),
        (true, Some(lost), "joined live data voter"),
        (true, Some(rolled(2, 4)), "joined live data voter"),
        (true, Some(accepted), "held change removes"),
        (true, Some(decided), "joined live data voter"),
        (true, None, ""),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config(&dir);
        let (mut wal, core, journal) = open(&c, &Status::new(&c)).unwrap();
        refuse(&c, "cannot lock");
        let list = Birth {
            first: First::of(core.table().0, None),
            uids: vec![(0, journal.header.uid), (1, 8), (2, 9)],
        };
        let lineage = list.lineage(&c.cluster_name);
        let mut records = vec![
            Record::Peer(PeerRecord::Birth(list)),
            Record::Lineage(lineage),
            Record::Core(WalRecord::joined(0, 0)),
        ];
        if born {
            records.push(Record::Core(WalRecord::Born));
        }
        records.extend(more);
        wal.append_group(&frames(&records)).unwrap();
        drop(wal);
        until_free(&c.wal_dir);
        if !why.is_empty() {
            refuse(&c, why);
            continue;
        }
        let before = files(&c.wal_dir);
        let mut out = Vec::new();
        let dry = recover_one(&c, "run", false, &mut out).unwrap_err();
        assert!(dry.to_string().contains("--accept-loss"));
        let text = String::from_utf8(out).unwrap();
        for warning in [
            "slots [0,",
            "only other nodes",
            "acknowledged",
            "still runs",
        ] {
            assert!(text.contains(warning), "{text}");
        }
        assert!(recover_one(&c, " ", true, io::sink()).is_err());
        assert!(recover_one(&c, "run", true, &mut [0u8; 1][..]).is_err());
        assert!(files(&c.wal_dir) == before);
        c.peers.pop();
        refuse(&c, "original node file");
    }
}

#[test]
fn a_backup_must_cover_even_an_accept_beyond_a_gap() {
    use valkeyraft_proto::EntryKind;
    let value = |slot, kind| {
        let mut entry = crate::node::tests::entry(slot, &["INCR", "k"]);
        entry.kind = kind;
        (slot, Value::Entry(entry.into()))
    };
    let mut records = vec![
        listed(),
        Record::Lineage([1; 16]),
        Record::Core(WalRecord::joined(0, 0)),
        Record::Core(WalRecord::Born),
        Record::Core(WalRecord::Decided {
            values: vec![
                value(0, EntryKind::Cmd),
                value(1, EntryKind::Reap),
                value(2, EntryKind::Barrier),
                (3, Value::Noop),
            ],
        }),
    ];
    let mut meta = crate::basefile::tests::meta(1);
    meta.cluster_name = "test".to_owned();
    meta.lineage = [1; 16];
    let (_dir, config) = log_with(&records);
    let before = files(&config.wal_dir);
    let (text, ok) = check_backup((&config.wal_dir, None), Some((&meta, [0; 32])))
        .0
        .unwrap();
    assert!(
        ok && text.contains("wal_reaps: 1") && text.contains("wal_barriers: 1"),
        "{text}"
    );
    assert!(files(&config.wal_dir) == before);
    records.push(Record::Core(WalRecord::Accept {
        ballot: Ballot::implicit(0),
        owner: 0,
        from: 6,
        to: 7,
        values: vec![value(6, EntryKind::Cmd)],
    }));
    let (_dir, config) = log_with(&records);
    let (text, ok) = check_backup((&config.wal_dir, None), Some((&meta, [0; 32])))
        .0
        .unwrap();
    assert!(
        !ok && text.contains("wal_writes: 1 first 6 last 6"),
        "{text}"
    );
    meta.lineage = [2; 16];
    assert!(
        check_backup((&config.wal_dir, None), Some((&meta, [0; 32])))
            .0
            .is_err()
    );
    meta.lineage = [1; 16];
    records.push(rolled(2, 4));
    let (_ended, ended) = log_with(&records);
    let (refusal, word) = check_backup((&ended.wal_dir, None), Some((&meta, [0; 32])));
    assert!(refusal.unwrap_err().to_string().contains("rolled back"));
    assert!(
        word.starts_with("no, the log: a lost or rolled back"),
        "{word}"
    );
    append(&segment(&config, 0), &[1]);
    let (refusal, word) = check_backup((&config.wal_dir, None), Some((&meta, [0; 32])));
    assert!(refusal.is_err() && word.starts_with("no, the log: the WAL has a torn end"));
}

const UNREAD: &str = "no, the list of refused files cannot be read: ";

/// one word for each action of an operator: the log is that of slots 2 to 4, with t_eff 7 below slot 3
#[test]
fn a_base_file_gets_the_word_of_an_open() {
    type Change = fn(&mut BaseMeta);
    let mut late = crate::node::tests::entry(2, &["INCR", "k"]);
    late.ts_ms = 7;
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir);
    let (mut wal, core, journal) = open(&config, &Status::new(&config)).unwrap();
    let list = Birth {
        first: First::of(core.table().0, None),
        uids: vec![(0, journal.header.uid), (1, 8), (2, 9)],
    };
    let lineage = list.lineage("test");
    let records = [
        Record::Peer(PeerRecord::Birth(list)),
        Record::Lineage(lineage),
        Record::Core(WalRecord::joined(0, 0)),
        Record::Core(WalRecord::Born),
        Record::Core(WalRecord::Decided {
            values: vec![(0, Value::Noop), (1, Value::Noop)],
        }),
        Record::Core(WalRecord::Base {
            base: 2,
            t_eff: Some(5),
            config: None,
        }),
        Record::Core(WalRecord::Decided {
            values: vec![(2, Value::Entry(late.into())), (3, Value::Noop)],
        }),
    ];
    wal.append_group(&frames(&records)).unwrap();
    drop(wal);
    until_free(&config.wal_dir);
    let word = |next, t_eff, change: Change| {
        let mut meta = crate::basefile::tests::meta(next);
        meta.cluster_name = "test".to_owned();
        meta.profile = valkeyraft_backend::PROFILE.to_owned();
        (meta.lineage, meta.t_eff) = (lineage, t_eff);
        meta.marker = Some((next - 1, t_eff));
        change(&mut meta);
        check_backup((&config.wal_dir, None), Some((&meta, [0; 32]))).1
    };
    for (next, t_eff) in [(2, 5), (3, 7), (4, 7)] {
        assert_eq!(word(next, t_eff, |_| ()), "yes, trusted", "{next}");
    }
    let suspect = word(3, 7, |meta| meta.needed_from = Some(1));
    assert_eq!(suspect, "yes, not trusted from slot 1");
    let below = word(1, 5, |_| ());
    assert_eq!(below, "no, the log begins at slot 2, above the file");
    let above = word(5, 7, |_| ());
    assert_eq!(above, "no, the log ends at slot 4, below the file");
    // at the base the log gives its own t_eff
    assert!(word(2, 6, |_| ()).contains("another t_eff"));
    let changes: [(u64, Change, &str); 4] = [
        (6, |_| (), "another t_eff"),
        (7, |meta| meta.lineage = [2; 16], "lineage"),
        (7, |meta| meta.cluster_name = "other".to_owned(), "cluster"),
        (7, |meta| meta.level = 9, "level 9"),
    ];
    for (t_eff, change, why) in changes {
        let word = word(3, t_eff, change);
        assert!(
            word.starts_with("no, this file: ") && word.contains(why),
            "{word}"
        );
    }

    // what this node refused before, by the list as an open reads it. the log alone rests on the list too
    let alone = |dir: Option<&Path>| check_backup((&config.wal_dir, dir), None).1;
    assert_eq!(alone(None), "no, the log begins at slot 2");
    let list = config.base_dir().join("refused");
    for (text, file, log) in [
        (
            format!("{:064}\n", 0),
            "no, this node refused it before",
            "no, the log begins",
        ),
        (format!("{:064}\n", 1), "yes, trusted", "no, the log begins"),
        (format!("{:064}", 1), UNREAD, UNREAD),
        (String::new(), UNREAD, UNREAD),
    ] {
        fs::write(&list, text).unwrap();
        let told = [word(3, 7, |_| ()), alone(None)];
        assert!(
            told[0].starts_with(file) && told[1].starts_with(log),
            "{told:?}"
        );
    }
    let other = tempfile::tempdir().unwrap();
    assert_eq!(alone(Some(other.path())), "no, the log begins at slot 2");
    let missing = alone(Some(&other.path().join("none")));
    assert!(
        missing.starts_with("no, this node has no base_dir "),
        "{missing}"
    );
    fs::remove_file(list).unwrap();

    // the files of the history before stay good, up to its end
    recover_one(&config, "run", true, io::sink()).unwrap();
    assert_eq!(word(3, 7, |_| ()), "yes, trusted");
    assert!(word(5, 7, |_| ()).starts_with("no, this file: lineage"));

    let (_whole, whole) = log_with(&[]);
    assert_eq!(
        check_backup((&whole.wal_dir, None), None).1,
        "yes, the whole log"
    );
}

#[test]
fn a_directory_says_how_it_joined_and_whose_logs_it_knows() {
    let (_dir, config) = log_with(&[]);
    let (opens, text) = info(&config.wal_dir);
    assert!(opens, "{text}");
    for (name, value) in [
        ("node", "none runs here"),
        ("cluster_name", "test"),
        ("node_id", "0"),
        ("nodes", "3"),
        ("profile", valkeyraft_backend::PROFILE),
        ("lineage", "none"),
        ("level", "none"),
        ("rolled_back", "none"),
        ("lost", "none"),
        ("birth", "none"),
        ("joined", "none"),
        ("born", "no"),
        ("said", "none"),
        ("voters", "0=not named, 1=not named, 2=not named"),
        ("votes", "0"),
        ("base", "0"),
        ("cursor", "0"),
        ("can_open", "yes"),
    ] {
        assert_eq!(line(&text, name), value, "{name}");
    }

    let asked = [PEER, listed()];
    let (_dir, config) = log_with(&asked);
    let (_, text) = info(&config.wal_dir);
    let PeerRecord::Birth(list) = birth() else {
        panic!("a birth list")
    };
    let first = format!(
        "epoch {} at slot {}, digest {:016x}, origin none",
        list.first.epoch, list.first.start, list.first.digest
    );
    assert_eq!(line(&text, "first"), first);
    let uids: Vec<_> = (list.uids.iter())
        .map(|(id, uid)| format!("{id}={uid:016x}"))
        .collect();
    let uids = uids.join(", ");
    assert_eq!(line(&text, "birth"), format!("{first}; {uids}"));
    assert_eq!(line(&text, "voters"), uids);
    assert_eq!(line(&text, "joined"), "none");
    assert_eq!(line(&text, "said"), "2=born");

    let values = vec![(0, Value::Noop), (1, Value::Noop)];
    let (_dir, config) = log_with(&[
        PEER,
        listed(),
        Record::Lineage([0x1f; 16]),
        Record::Core(JOINED),
        Record::Core(WalRecord::Born),
        Record::Core(WalRecord::Decided { values }),
    ]);
    let (opens, text) = info(&config.wal_dir);
    assert!(opens, "{text}");
    let joined = "fence 7, round 3";
    assert_eq!(line(&text, "joined"), joined);
    assert_eq!(line(&text, "born"), "yes");
    assert_eq!(line(&text, "lineage"), "1f".repeat(16));
    assert_eq!(line(&text, "cursor"), "2");
    assert_eq!(line(&text, "votes"), "2");
    // what it says is what a start finds
    let (_, core, journal) = open(&config, &Status::new(&config)).unwrap();
    assert_eq!((core.cursor(), core.life().joined), (2, true));
    let uid = format!("{:016x}", journal.header.uid);
    assert_eq!(line(&text, "uid"), uid);
}

#[test]
fn it_reads_beside_a_running_node_and_proves_nothing_of_it() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir);
    let (mut wal, ..) = open(&config, &Status::new(&config)).unwrap();
    let (opens, text) = info(&config.wal_dir);
    assert!(opens, "{text}");
    assert_eq!(line(&text, "node"), "runs and writes this log");
    let unproved = "unknown, none yet, but a node can write this log now";
    for name in ["birth", "said", "lost", "rolled_back"] {
        assert_eq!(line(&text, name), unproved, "{name}");
    }
    // it holds nothing that the node needs
    wal.append_group(&frames(&[listed()])).unwrap();
    assert!(line(&info(&config.wal_dir).1, "birth").contains("; 0="));
    // half of a record, as a read can find it
    append(&segment(&config, 0), &[0; 5]);
    let (opens, text) = info(&config.wal_dir);
    assert!(opens, "{text}");
    let half = "yes. the last 5 bytes are a record that the node still writes";
    assert_eq!(line(&text, "can_open"), half);
    // a record that this build does not take can be one that is half there
    let mut log = fs::read(segment(&config, 0)).unwrap();
    log.truncate(log.len() - 5);
    fs::write(segment(&config, 0), &log).unwrap();
    wal.append_group(&frames(&[rolled(9, 5)])).unwrap();
    let (opens, text) = info(&config.wal_dir);
    assert!(!opens);
    assert!(line(&text, "can_open").starts_with("unknown, because the node runs."));
    drop(wal);
    // the question gave the lock back
    until_free(&config.wal_dir);
}

/// rights that forbid every write, a segment that a rotation left, and a tail that a start would cut
#[test]
fn it_needs_no_right_to_write_and_leaves_what_a_start_removes() {
    let (_dir, config) = log_with(&[PEER]);
    append(&segment(&config, 0), &[7; 9]);
    let whole = fs::metadata(segment(&config, 0)).unwrap().len() - 9;
    fs::write(config.wal_dir.join("log/segment.tmp"), b"left").unwrap();
    let log = config.wal_dir.join("log");
    let rights = |mode| {
        for (path, ..) in files(&log) {
            fs::set_permissions(path, fs::Permissions::from_mode(mode & 0o666)).unwrap();
        }
        fs::set_permissions(&log, fs::Permissions::from_mode(mode)).unwrap();
        fs::set_permissions(&config.wal_dir, fs::Permissions::from_mode(mode)).unwrap();
    };
    rights(0o555);
    let answer = info(&config.wal_dir);
    rights(0o755);
    assert!(answer.0, "{}", answer.1);
    let cut = format!(
        "yes. a start cuts the last 9 bytes, from byte {whole} of segment 0000000000000000 on, which are no whole record"
    );
    assert_eq!(line(&answer.1, "can_open"), cut);
    // no list was synced in it, or it would be whole
    assert_eq!(line(&answer.1, "birth"), "none");
    // and the start does so
    drop(open(&config, &Status::new(&config)).unwrap());
    assert!(!log.join("segment.tmp").exists());
}

#[test]
fn a_whole_record_after_damage_is_told() {
    let (_dir, mut config) = log_with(&[PEER]);
    let whole = fs::read(segment(&config, 0)).unwrap();
    let mut wal = Wal::open(&config.wal_dir, Fsync::Always, |_| Ok(())).unwrap();
    wal.append_group(&frames(&[PEER, listed()])).unwrap();
    drop(wal);
    until_free(&config.wal_dir);
    let mut log = fs::read(segment(&config, 0)).unwrap();
    log[whole.len() + HEADER_LEN + 1] ^= 1;
    fs::write(segment(&config, 0), log).unwrap();
    let (opens, text) = info(&config.wal_dir);
    assert!(opens, "{text}");
    let told = line(&text, "can_open");
    assert!(told.contains("a whole record comes after them"), "{told}");
    assert_eq!(line(&text, "said"), "2=born");
    // the list was synced, and a peer can have it
    let unproved = "unknown, a whole record comes after damage";
    assert_eq!(line(&text, "birth"), unproved);
    config.fsync = Fsync::Never;
    assert!(open(&config, &Status::new(&config)).is_err());
}

#[test]
fn a_log_that_ended_opens_and_names_the_refusal() {
    let (_dir, config) = log_with(&[PEER, rolled(5, 9), listed()]);
    let (opens, text) = info(&config.wal_dir);
    assert!(opens, "{text}");
    let refused = "node 1 refused this log with 5 votes, it had heard of 9";
    assert_eq!(line(&text, "rolled_back"), refused);
    assert_eq!(line(&text, "lost"), "none");
    assert_eq!(line(&text, "said"), "2=born");
    assert_eq!(line(&text, "can_open"), "yes");
    assert_eq!(line(&text, "cursor"), "0");
    let (_, core, _) = open(&config, &Status::new(&config)).unwrap();
    let why = Why::Votes { had: 5, seen: 9 };
    let record = PeerRecord::RolledBack { peer: 1, why };
    assert_eq!(core.stopped(), Some(&record));

    let named = 0xcd;
    let (_dir, config) = log_with(&[Record::Peer(PeerRecord::Lost { peer: 1, named })]);
    let (opens, text) = info(&config.wal_dir);
    assert!(opens, "{text}");
    let lost = "node 1 names uid 00000000000000cd for this id";
    assert_eq!(line(&text, "lost"), lost);
    assert_eq!(line(&text, "rolled_back"), "none");
}

/// every record is good, and a start refuses the log all the same: `why` ends what both say
fn both_refuse(config: &Config, why: &str) {
    let (opens, text) = info(&config.wal_dir);
    assert!(!opens, "{text}");
    let told = line(&text, "can_open");
    // the error names a file, and no record is at fault
    assert!(told.starts_with("no, /") && told.ends_with(why), "{told}");
    let error = open(config, &Status::new(config)).err().expect(why);
    let error = format!("{error:#}");
    assert!(error.ends_with(why), "{error}");
}

#[test]
fn a_log_without_a_next_incarnation_or_segment_cannot_open() {
    let (_dir, config) = log_with(&[Record::Incarnation(u64::MAX - 1)]);
    assert!(info(&config.wal_dir).0);
    let (_dir, config) = log_with(&[Record::Incarnation(u64::MAX)]);
    both_refuse(&config, "node incarnation exhausted");

    let (_dir, config) = log_with(&[]);
    fs::rename(segment(&config, 0), segment(&config, u64::MAX)).unwrap();
    both_refuse(&config, "WAL segment numbers exhausted");
}

/// an open can neither lock the one nor remove the other. the look says so, and leaves it there
#[test]
fn a_directory_in_the_place_of_a_file_of_the_log_is_told() {
    for name in ["segment.tmp", "lock"] {
        let (_dir, config) = log_with(&[]);
        let path = config.wal_dir.join("log").join(name);
        let _ = fs::remove_file(&path);
        fs::create_dir(&path).unwrap();
        let (opens, text) = info(&config.wal_dir);
        assert!(!opens, "{text}");
        let told = line(&text, "can_open");
        assert!(told.ends_with(path.to_str().unwrap()), "{told}");
        assert!(open(&config, &Status::new(&config)).is_err(), "{name}");
        fs::remove_dir(&path).unwrap();
        assert!(info(&config.wal_dir).0);
        drop(open(&config, &Status::new(&config)).unwrap());
    }
}

/// the first segment is good, so its end is not the place of the damage
#[test]
fn a_segment_without_one_record_that_was_read_is_named_alone() {
    let dir = tempfile::tempdir().unwrap();
    let config = config(&dir);
    drop(closed_segments(&config, 2));
    until_free(&config.wal_dir);
    fs::write(segment(&config, 1), [7; 20]).unwrap();
    let (opens, text) = info(&config.wal_dir);
    assert!(!opens);
    let path = segment(&config, 1);
    let error = format!(
        "no, {}: corrupt WAL at byte 0: torn closed segment",
        path.display()
    );
    assert_eq!(line(&text, "can_open"), error);
}

/// each of these logs opens in no build, and the text says why
#[test]
fn a_log_that_cannot_open_says_why() {
    let told = |config: &Config| {
        let (opens, text) = info(&config.wal_dir);
        assert!(!opens, "{text}");
        text
    };
    // a damaged closed segment
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    drop(closed_segments(&c, 2));
    until_free(&c.wal_dir);
    let good = info(&c.wal_dir);
    assert!(good.0, "{}", good.1);
    assert_eq!(line(&good.1, "cursor"), "6");
    assert!(line(&good.1, "segments").starts_with("3, "));
    append(&segment(&c, 1), &[0; 3]);
    let text = told(&c);
    let why = line(&text, "can_open");
    assert!(
        why.starts_with("no, segment 0000000000000001, record "),
        "{why}"
    );
    assert!(why.ends_with("torn closed segment"), "{why}");

    // a segment that is gone
    fs::remove_file(segment(&c, 1)).unwrap();
    assert!(line(&told(&c), "can_open").contains("nonconsecutive WAL segments"));

    // each part is good, and they do not belong together: a start of a release build does not look
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (mut wal, mut journal) = closed_segments(&c, 1);
    let cfg = core_config(&c, journal.header.uid);
    let mut other = Core::recover(cfg, None, [WalRecord::joined(0, 1)]).checkpoint();
    other.0.max_round += 1;
    journal
        .rotate(&mut wal, &c, other, &Failpoints::new(false))
        .unwrap();
    drop(wal);
    until_free(&c.wal_dir);
    let why = line(&told(&c), "can_open").to_owned();
    assert!(
        why.ends_with("checkpoint disagrees with preceding log"),
        "{why}"
    );

    // an earlier format, and an identity that this build cannot read on from
    let identity = |first: Option<ConfigState>, profile: &str| Record::Identity {
        cluster_name: "a \"c\"\nborn: yes".into(),
        node_id: 0,
        uid: 7,
        first,
        profile: profile.into(),
    };
    let five = Some(ConfigState::genesis(5));
    let others = Some(ConfigState::first([1, 2, 3]));
    let format = Record::Format(FORMAT);
    let other = format!("this build reads format {FORMAT}");
    for (records, shown, why) in [
        (vec![Record::Format(FORMAT - 1), PEER], None, other.as_str()),
        (
            vec![format.clone(), identity(others, "p")],
            Some("3"),
            "the first members of the Identity are no first list: node 0 is no member of [1, 2, 3]",
        ),
        (
            vec![format.clone(), identity(None, "p")],
            Some("unknown"),
            "Identity",
        ),
        (vec![format, identity(five, "p")], Some("5"), "Identity"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = Wal::open(dir.path(), Fsync::Always, |_| Ok(())).unwrap();
        wal.append_group(&frames(&records)).unwrap();
        drop(wal);
        until_free(dir.path());
        let (opens, text) = info(dir.path());
        assert!(!opens);
        assert!(line(&text, "can_open").contains(why), "{text}");
        match shown {
            Some(nodes) => assert_eq!(line(&text, "nodes"), nodes),
            None => assert_eq!(line(&text, "identity"), "unknown"),
        }
        // nobody writes a line of his own into the answer
        let born = text.lines().filter(|told| told.starts_with("born"));
        assert_eq!(born.count(), 1, "{text}");
    }

    // no log
    let dir = tempfile::tempdir().unwrap();
    let (opens, text) = info(dir.path());
    assert!(!opens && text.contains("can_open: no, "), "{text}");
    fs::create_dir(dir.path().join("log")).unwrap();
    let (opens, text) = info(dir.path());
    assert!(!opens);
    assert_eq!(line(&text, "birth"), "unknown, there is no log");
    assert_eq!(
        line(&text, "node"),
        "none runs here, and the log has no lock file"
    );
}

/// the longest Identity, an arbiter, and a node without a first list
#[test]
fn the_log_names_its_first_members() {
    let mut dual = ConfigState::first([0, 2, 5]);
    dual.members[1].kind = Kind::Arbiter;
    let most: Vec<NodeId> = [0].into_iter().chain(65_473..65_535).collect();
    let shown: Vec<_> = most.iter().map(NodeId::to_string).collect();
    let joined = "none, this node joined a running cluster";
    for (list, nodes, named) in [
        (dual, "3", "0, 2 (arbiter), 5"),
        (ConfigState::first(most), "63", &shown.join(", ")),
        (ConfigState::genesis(0), "unknown", joined),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = config(&dir);
        config.cluster_name = "c".repeat(63);
        seed_list(&config, list);
        let (opens, text) = info(&config.wal_dir);
        assert!(opens, "{text}");
        assert_eq!(line(&text, "nodes"), nodes);
        assert_eq!(line(&text, "first members"), named);
        let (yes, text) = begin_again(std::slice::from_ref(&config.wal_dir));
        assert!(!yes, "{text}");
        let part = text.contains("node 0 joined a running cluster");
        assert_eq!(part, named == joined, "{text}");
    }
}
