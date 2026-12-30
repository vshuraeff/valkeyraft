//! the recorded log of level 1: what two nodes of one level have to do alike with
//! one log. level1.bin beside this file holds it, `record_level_1` below wrote it

use std::collections::HashMap;

use valkeyraft_cmd::script;
use valkeyraft_proto::SCRIPT_GUARD;
use valkeyraft_proto::script::{self as wire, Call, Code, Operation, Source, guard_id};
use valkeyraft_resp::{encode, frame_len, parse_bulk};

use super::*;
use crate::proposal;

const LOG: &[u8] = include_bytes!("level1.bin");

/// the time of slot 0, a second for each slot: every verdict of time comes from the log. it lies before
/// any wall clock of a replay, so a backend that expired by its own clock would not hold the held data
const T0: u64 = 1_700_000_000_000;

/// the slots whose transaction a watch aborts
const ABORTED: &[Slot] = &[2, 173, 176, 181, 183, 185, 186, 190, 202, 204];
/// DEBUG DIGEST of the backend after the log
const DIGEST: &str = "+07f78390ef15f999ed937242cf31a10c37f6771b\r\n";
/// db, key and PEXPIRETIME of each key with a time limit, then the HPEXPIRETIME of the fields that have
/// one, then what the slots with ts_ms < t_eff leave: `k` is gone, and `due` was counted from nothing
const DEADLINES: &str = "0 e 1710000058000\n\
    0 e2 1700010061000\n\
    0 e3 4102444800000\n\
    0 e4 4102444800123\n\
    0 far 4102444800000\n\
    0 g 1710000067000\n\
    0 inx 1710000039000\n\
    0 inx2 1700000043000\n\
    0 inx3 4102444800000\n\
    0 me1 1710000043000\n\
    0 me2 1710000043000\n\
    0 me3 4102444800000\n\
    0 psetex 1700010037000\n\
    0 rh2 1710000145000\n\
    0 setex 1710000036000\n\
    0 sk 1700010170000\n\
    0 unreaped 1700000013000\n\
    1 timed 4102444800000\n\
    15 timed 4102444800000\n\
    4 timed 4102444800000\n\
    6 timed 4102444800000\n\
    rh *2\\r\\n:4102444800000\\r\\n:-1\\r\\n\n\
    rh2 *2\\r\\n:4102444800000\\r\\n:-1\\r\\n\n\
    k due *2\\r\\n$-1\\r\\n$1\\r\\n1\\r\\n";
/// the slots with an error among their replies
const ERRORS: &[Slot] = &[158, 164];

const CHANGED: &str = "two nodes of level 1 would not do the same with one log any more. if the \
    change is meant: before 1.0.0 change the held value in the same commit, from 1.0.0 on level 1 is \
    fixed and the change needs a new level (see docs/decisions.md \
    section 11)";

/// the guard text that the record holds in the place of that of the build, which alone is longer than
/// the record may be. a replay puts the text of its build there
fn stand_in() -> Bytes {
    format!("{SCRIPT_GUARD}stand-in").into()
}

fn guard_of_the_build() -> Bytes {
    Bytes::from_static(script::guard_preamble().as_bytes())
}

/// the log with this guard in every script operation, and the identities that follow from it
fn with_guard(mut log: Vec<Value>, guard: &Bytes) -> Vec<Value> {
    let id = guard_id(guard).unwrap();
    let mut renamed = HashMap::new();
    for value in &mut log {
        let Value::Entry(entry) = value else { continue };
        for argv in &mut entry.cmds {
            let new = match Operation::parse(argv).unwrap() {
                None | Some(Operation::Flush) => continue,
                Some(Operation::Guard { .. }) => wire::guard(guard.clone()).unwrap(),
                Some(Operation::Record { code, persistent }) => {
                    let new = Code::new(id.clone(), code.read_only, code.source, code.function);
                    let new = new.unwrap();
                    renamed.insert(code.id, new.id.clone());
                    new.operation(persistent)
                }
                Some(Operation::Activate(old)) => wire::activate(&renamed[old]),
                Some(Operation::Call(call)) => Call {
                    id: &renamed[call.id],
                    ..call
                }
                .operation(),
            };
            *argv = new;
        }
    }
    log
}

/// how the author of a change of the encoding, or of the generator, writes the record again
const WRITE_AGAIN: &str = "before 1.0.0 write level1.bin again in the same commit: VR_VALKEY_TEST=1 \
    VR_RECORD=1 cargo test -p valkeyraft-server --lib record_level_1 -- --ignored, then put the \
    values that the tests of the record show into their constants";

fn recorded() -> Vec<Value> {
    let log = postcard::from_bytes(LOG);
    let log: Vec<Value> =
        log.unwrap_or_else(|e| panic!("the record does not decode: {e}. {WRITE_AGAIN}"));
    assert!(log.len() <= 300 && LOG.len() <= 100 * 1024);
    log
}

/// the verdicts of the rule of the store, without a backend
fn verdicts(log: &[Value]) -> Vec<Slot> {
    let (mut history, mut touches) = (History::new(0, 0), TouchTable::default());
    let aborted = (0..).zip(log).filter(|&(slot, value)| {
        let delivery = Delivery {
            value: value.clone(),
            ..increment(slot, 0, b"")
        };
        history.push(delivery).unwrap();
        touches.certify(value, slot, history.t_eff())
    });
    aborted.map(|(slot, _)| slot).collect()
}

/// the certification rule has no version: these verdicts are its guard
const RULE_CHANGED: &str = "a WATCH verdict changed, so the certification rule changed. if that is \
    meant: before 1.0.0 change ABORTED in the same commit, from 1.0.0 on the rule needs a new level (see \
    docs/decisions.md section 11). a change of the rule adds slots \
    for its case to the record, also when no held verdict changes";

#[test]
fn the_recorded_log_of_level_1_gets_the_held_verdicts() {
    assert_eq!(verdicts(&recorded()), ABORTED, "{RULE_CHANGED}");
}

async fn call<A: AsRef<[u8]>>(conn: &mut TcpStream, argv: &[A]) -> Bytes {
    let mut out = BytesMut::new();
    encode::command(&mut out, argv);
    conn.write_all(&out).await.unwrap();
    let mut reply = BytesMut::new();
    while frame_len(&reply).unwrap() != Some(reply.len()) {
        assert_ne!(conn.read_buf(&mut reply).await.unwrap(), 0);
    }
    reply.freeze()
}

async fn words_of(conn: &mut TcpStream, line: &str) -> Bytes {
    call(conn, &start::words(line)).await
}

async fn deadlines(addr: &str) -> String {
    let mut lines = timed(addr).await;
    let mut conn = TcpStream::connect(addr).await.unwrap();
    words_of(&mut conn, "CLIENT IMPORT-SOURCE ON").await;
    for key in ["rh", "rh2"] {
        let reply = words_of(&mut conn, &format!("HPEXPIRETIME {key} FIELDS 2 f g")).await;
        lines.push(format!("{key} {}", reply.escape_ascii()));
    }
    let left = words_of(&mut conn, "MGET k due").await;
    lines.push(format!("k due {}", left.escape_ascii()));
    lines.join("\n")
}

struct Replayed {
    aborted: Vec<Slot>,
    errors: Vec<Slot>,
    digest: String,
    deadlines: String,
}

/// the log through a store and its applier into an empty backend. `waited`: a client waits for each
/// reply and the slots come a few at a time. without it they come at once and no reply has a receiver,
/// which takes the other route of the applier
async fn replay(log: &[Value], waited: bool) -> Replayed {
    let lease = || valkeyraft_testbed::lease().expect("lease a backend");
    let backend = tokio::task::spawn_blocking(lease).await.unwrap();
    let backend = (backend, tempfile::tempdir().unwrap());
    let mut config = config_of(&backend.0.addr(), backend.1.path().to_str().unwrap());
    config.allow_insecure.insert("backend".into());
    config.lifecycle = crate::cluster_tests::container_feed();
    let core = log_of(0, []);
    let (mut store, mut events) = start::store_at(&config, &core).await;
    let slots: Vec<(Slot, &Value)> = (0..).zip(log).collect();
    for piece in slots.chunks(if waited { 5 } else { log.len() }) {
        let deliveries = piece.iter().map(|&(slot, value)| Delivery {
            value: value.clone(),
            reply_resp3: waited.then_some(false),
            ..increment(slot, 0, b"")
        });
        store
            .deliver(core.takes(deliveries.collect()))
            .await
            .unwrap();
    }
    let (mut aborted, mut errors, mut applied) = (Vec::new(), Vec::new(), 0);
    while applied < log.len() {
        match next_event(&mut events).await {
            StoreEvent::Applied { slot, replies, .. } => {
                applied += 1;
                match replies {
                    Some(AppliedReplies::WatchAborted) => aborted.push(slot),
                    Some(AppliedReplies::Backend(frames)) => {
                        if frames.iter().any(|frame| frame.starts_with(b"-")) {
                            errors.push(slot);
                        }
                    }
                    Some(_) => panic!("slot {slot}: a script was refused"),
                    None => assert!(!waited || log[slot as usize] == Value::Noop, "slot {slot}"),
                }
            }
            StoreEvent::Online { .. } => {}
            _ => panic!("the replay did not go through in one piece"),
        }
    }
    Replayed {
        aborted,
        errors,
        digest: digest(&backend).await,
        deadlines: deadlines(&backend.0.addr()).await,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker, VR_VALKEY_TEST=1"]
async fn the_recorded_log_of_level_1_gives_the_held_data() {
    if std::env::var("VR_VALKEY_TEST").as_deref() != Ok("1") {
        eprintln!("skipped: set VR_VALKEY_TEST=1");
        return;
    }
    let log = with_guard(recorded(), &guard_of_the_build());
    for waited in [true, false] {
        let got = replay(&log, waited).await;
        assert_eq!(got.aborted, ABORTED, "{CHANGED}");
        assert_eq!(got.deadlines, DEADLINES, "waited {waited}: {CHANGED}");
        assert_eq!(got.digest, DIGEST, "waited {waited}: {CHANGED}");
        if waited {
            assert_eq!(got.errors, ERRORS, "{CHANGED}");
        }
    }
}

/// writes the entries as their origin would make them
struct Origin {
    log: Vec<Value>,
    /// how far the clock of the next entry runs ahead of `now`
    ahead_ms: u64,
}

impl Origin {
    fn slot(&self) -> Slot {
        self.log.len() as Slot
    }

    /// the ts_ms of the next slot, which is its t_eff too, except behind `ahead`
    fn now(&self) -> u64 {
        T0 + 1000 * self.slot()
    }

    /// an entry from a clock 1010 ms ahead: the next slot has a ts_ms 10 ms before its t_eff. nobody
    /// waits for its bulk reply in the replay without clients, which so takes the silent route from here
    /// on, with reaps of its own
    fn ahead(&mut self) {
        self.ahead_ms = 1010;
        self.one(0, "INCRBYFLOAT ahead 1");
    }

    fn push(
        &mut self,
        db: u8,
        kind: EntryKind,
        commands: Vec<Vec<Bytes>>,
        watch: Vec<Watch>,
    ) -> Slot {
        let (slot, ts) = (self.slot(), self.now() + std::mem::take(&mut self.ahead_ms));
        let id = EntryId {
            origin: 0,
            incarnation: 1,
            seq: slot,
        };
        let commands = commands.into_iter().map(|argv| {
            // inside a transaction the proposal would drop a command that does not parse
            if kind != EntryKind::Reap {
                let checked = Command::new(argv.clone(), ts).normalize(ts, 0, db);
                checked.unwrap_or_else(|error| panic!("{argv:?}: {error}"));
            }
            Command::new(argv, ts)
        });
        let mode = Mode::Quorum;
        let commands = commands.collect();
        let (mut entry, _) = proposal::prepare(id, ts, db, mode, kind, commands).unwrap();
        entry.watch = watch;
        self.log.push(Value::Entry(entry.into()));
        slot
    }

    fn one(&mut self, db: u8, line: &str) -> Slot {
        self.push(db, EntryKind::Cmd, vec![start::words(line)], Vec::new())
    }

    /// one entry for each line
    fn all(&mut self, db: u8, lines: &str) {
        for line in lines.lines().map(str::trim).filter(|line| !line.is_empty()) {
            self.one(db, line);
        }
    }

    fn multi(&mut self, db: u8, lines: &[&str]) {
        let commands = lines.iter().map(|line| start::words(line)).collect();
        self.push(db, EntryKind::Txn, commands, Vec::new());
    }

    /// a transaction with one watch, which leaves its name in the data when it commits
    fn watched(&mut self, name: &str, db: u8, key: &str, from: Slot, seen_ms: u64, deadline: i64) {
        let watch = Watch {
            db,
            key: Bytes::copy_from_slice(key.as_bytes()),
            from,
            seen_ms,
            deadline,
        };
        let write = start::words(&format!("RPUSH verdicts {name}"));
        self.push(0, EntryKind::Txn, vec![write], vec![watch]);
    }

    /// one script operation or more in one entry
    fn script(&mut self, steps: Vec<Vec<Bytes>>) {
        let prepared = script::prepared_command(steps);
        self.push(0, EntryKind::Cmd, vec![prepared], Vec::new());
    }
}

/// the steps of an entry that brings a script its first time
fn carried(code: &Code) -> Vec<Vec<Bytes>> {
    let guard = wire::guard(guard_of_the_build()).unwrap();
    vec![guard, code.operation(false), wire::activate(&code.id)]
}

fn invocation(code: &Code, source: Source, numkeys: usize, input: &str) -> Vec<Bytes> {
    let input = start::words(input);
    let call = Call {
        id: &code.id,
        source,
        read_only: false,
        seed: 1,
        numkeys,
        input: &input,
    };
    call.operation()
}

async fn compile(conn: &mut TcpStream, body: &'static str) -> Code {
    let body = Bytes::from_static(body.as_bytes());
    let reply = call(conn, &script::prepare_code(&body).unwrap()).await;
    let function = parse_bulk(&reply).unwrap_or_else(|| panic!("{reply:?}"));
    script::prepared_code(body, Bytes::copy_from_slice(function)).unwrap()
}

/// the log with a script in the place of some of its commands and transactions, and of the touches right below
/// the starts. now and then it is one that every backend refuses
pub(super) async fn with_scripts(mut log: Vec<Value>, conn: &mut TcpStream) -> Vec<Value> {
    let count = compile(conn, "return redis.call('INCR',KEYS[1])").await;
    let unknown = Code {
        id: Bytes::from_static(&start::UNKNOWN),
        ..count.clone()
    };
    for (slot, value) in (0..).zip(&mut log) {
        let Value::Entry(entry) = value else { continue };
        let below_a_start = *entry.keys == [touches::PAIR[0]];
        let made = matches!(entry.kind, EntryKind::Cmd | EntryKind::Txn);
        if !made || !entry.touches.is_empty() || (slot % 8 != 0 && !below_a_start) {
            continue;
        }
        let key = std::str::from_utf8(&entry.keys[0]).unwrap();
        let steps = if slot % 16 == 0 && !below_a_start {
            let keys = format!("{key} refused{slot}");
            vec![invocation(&unknown, Source::Sha, 2, &keys)]
        } else {
            let mut steps = carried(&count);
            steps.push(invocation(&count, Source::Eval, 1, key));
            steps
        };
        let command = Command::new(script::prepared_command(steps), entry.ts_ms);
        let (id, ts_ms, db) = (entry.id, entry.ts_ms, entry.db);
        let made = proposal::prepare(id, ts_ms, db, Mode::Quorum, entry.kind, vec![command]);
        let watch = std::mem::take(&mut entry.watch);
        **entry = Entry {
            watch,
            ..made.unwrap().0
        };
    }
    log
}

/// the writes of the families of the command table, and what else a level fixes. `conn` is a backend
/// of the generator, for what an origin asks its own backend
async fn level_1(conn: &mut TcpStream) -> Vec<Value> {
    let o = &mut Origin {
        log: Vec::new(),
        ahead_ms: 0,
    };
    // FLUSHALL first, since nothing before it stays
    o.one(0, "SET gone v");
    let flushed = o.one(0, "FLUSHALL");
    o.watched("after-flushall", 0, "never", flushed, T0, -1);
    o.watched("past-flushall", 0, "never", flushed + 1, T0, -1);

    // what each kind of reap deletes: the last one of an entry, the first one, that of a boundary
    o.one(0, &format!("SET last v PXAT {T0}"));
    o.one(0, &format!("SET first 10 PXAT {}", o.now() + 1500));
    o.one(0, "SET background v PX 1000");
    o.one(1, "SET background1 v PX 1000");
    o.one(0, "INCR first");
    let now = o.now();
    o.multi(0, &[&format!("SET boundary 5 PXAT {now}"), "INCR boundary"]);
    o.push(
        0,
        EntryKind::Reap,
        vec![start::words("background")],
        Vec::new(),
    );
    o.push(
        1,
        EntryKind::Reap,
        vec![start::words("background1")],
        Vec::new(),
    );
    // due in the time of the log and named by nobody: it stays
    o.one(0, "SET unreaped v PX 1000");

    o.all(
        0,
        "SET s hello
         APPEND s world
         SETRANGE s 1 X
         SETBIT bits 7 1
         SETBIT bits2 3 1
         BITOP OR bits3 bits bits2
         BITFIELD bits SET u8 8 200
         INCR n
         INCRBY n 41
         DECRBY n 2
         DECR n
         INCRBYFLOAT fl 10.5
         INCRBYFLOAT fl -0.1
         MSET m1 a m2 b
         MSETNX m3 c m4 d
         SETNX m5 e
         GETSET m1 z
         GETDEL m2
         SET s2 v NX
         SET s2 w IFEQ v
         DELIFEQ s2 w
         SET s3 v
         DELEX s3 IFEQ v
         SETEX setex 10000000 v
         PSETEX psetex 10000000 v
         SET far v PXAT 4102444800000
         INCREX inx BYINT 5 EX 10000000
         INCREX inx BYINT 2
         INCREX inx2 BYFLOAT 1.5 PX 2000
         INCREX inx3 ENX EXAT 4102444800
         MSETEX 2 me1 a me2 b EX 10000000
         MSETEX 1 me3 c PXAT 4102444800000
         SET k1 v
         RENAME k1 k2
         RENAMENX k2 k3
         COPY k3 k4
         COPY k3 k5 DB 2
         SET mv v
         MOVE mv 3
         SET u v
         UNLINK u
         DEL k4
         SET p v PX 100000000
         PERSIST p
         SET e v
         EXPIRE e 10000000
         EXPIRE e 20000000 NX
         SET e2 v
         PEXPIRE e2 10000000
         SET e3 v
         EXPIREAT e3 4102444800
         SET e4 v
         PEXPIREAT e4 4102444800123
         SET g v
         GETEX g EX 10000000
         HSET h a 1 b 2
         HSETNX h c 3
         HINCRBY h a 10
         HINCRBYFLOAT h b 0.5
         HDEL h c
         HGETDEL h FIELDS 1 a
         HMSET h2 x 1 y 2
         PHSET ph a/b FNX FIELDS 2 f v g w
         PHMSET ph p FIELDS 1 f 2 q FIELDS 1 f 3
         PHDEL ph a/b f
         PHPATHDEL ph q
         RPUSH l a b c d e
         LPUSH l z
         LPUSHX l y
         RPUSHX l x
         LSET l 0 Z
         LINSERT l BEFORE a q
         LREM l 1 q
         LTRIM l 0 5
         LPOP l
         RPOP l
         LMOVE l l2 LEFT RIGHT
         RPOPLPUSH l l2
         LMPOP 1 l LEFT COUNT 1
         BLPOP l2 0
         BLMOVE l l2 LEFT RIGHT 0
         BRPOPLPUSH l2 l 0
         BLMPOP 0 1 l LEFT
         SADD set a b c d e f g h
         SREM set a
         SPOP set
         SPOP set 3
         SADD set2 q
         SMOVE set set2 b
         SADD set3 c d x
         SUNIONSTORE su set set3
         SINTERSTORE si set set3
         SDIFFSTORE sd set3 set
         ZADD z 1 a 2 b 3 c 4.5 d
         ZINCRBY z 2.5 a
         ZREM z b
         ZPOPMIN z
         ZPOPMAX z
         ZADD z2 1 a 5 e
         ZUNIONSTORE zu 2 z z2 WEIGHTS 2 3
         ZINTERSTORE zi 2 z z2
         ZDIFFSTORE zd 2 z2 z
         ZRANGESTORE zr z2 0 -1
         ZADD z3 1 a 2 b 3 c
         ZREMRANGEBYRANK z3 0 0
         ZREMRANGEBYSCORE z3 3 3
         ZADD z4 0 a 0 b 0 c 0 d
         ZREMRANGEBYLEX z4 [a [a
         ZMPOP 1 z4 MIN
         BZPOPMIN z4 0
         BZMPOP 0 1 z4 MAX
         RPUSH so 3 1 2
         SORT so STORE sorted
         GEOADD geo 13.361389 38.115556 Palermo 15.087269 37.502669 Catania 12.5 41.9 Rome
         GEOSEARCHSTORE gs geo FROMMEMBER Palermo BYRADIUS 500 km ASC STOREDIST
         GEORADIUS geo 15 37 200 km STOREDIST gr
         GEORADIUSBYMEMBER geo Palermo 600 km STORE gm
         PFADD hll a b c d
         PFADD hll2 c d e
         PFMERGE hll3 hll hll2
         PFCOUNT hll3
         XADD st * f v
         XADD st * f w
         XADD st 1800000000000-1 f x
         XADD st * f y
         XTRIM st MAXLEN ~ 3
         XDEL st 1800000000000-1
         XDELEX st IDS 1 1800000000000-2
         XSETID st 1900000000000-0
         PUBLISH ch message
         SPUBLISH sch message",
    );

    // the field f has a time limit, which only a payload can bring
    words_of(conn, "HSET source f v g w").await;
    words_of(conn, "HEXPIREAT source 4102444800 FIELDS 1 f").await;
    let dump = words_of(conn, "DUMP source").await;
    let dump = Bytes::copy_from_slice(parse_bulk(&dump).unwrap());
    for (key, ttl) in [("rh", "0"), ("rh2", "10000000000")] {
        let mut restore = start::words(&format!("RESTORE {key} {ttl}"));
        restore.push(dump.clone());
        o.push(0, EntryKind::Cmd, vec![restore], Vec::new());
    }

    for db in [1, 4, 5, 6, 15] {
        o.all(db, "SET in-db v\n SET timed v PXAT 4102444800000");
    }
    o.one(0, "SWAPDB 1 4");
    o.one(5, "FLUSHDB");
    o.multi(2, &["SET a 1", "INCR a", "HSET a f v", "LPUSH tl x y"]);
    o.push(0, EntryKind::Barrier, Vec::new(), Vec::new());
    o.log.push(Value::Noop);

    o.all(
        0,
        "ACL SETUSER alice on nopass ~a* +get
         ACL SETUSER bob on >secret ~* +@all
         ACL SETROLE readers ~r* +get
         ACL SETUSER eve <nothere
         ACL DELUSER bob
         ACL DELROLE readers",
    );

    let mixed = compile(
        conn,
        "redis.call('SET',KEYS[1],ARGV[1],'PX',10000000) local t=redis.call('TIME') \
         redis.call('RPUSH',KEYS[2],math.random(1,1000000),t[1],t[2]) \
         return redis.call('INCR',KEYS[3])",
    )
    .await;
    let pop = compile(conn, "return redis.call('SPOP',KEYS[1])").await;
    let mut steps = carried(&mixed);
    steps.push(invocation(&mixed, Source::Eval, 3, "sk sl sn one"));
    o.script(steps);
    o.script(vec![invocation(&mixed, Source::Sha, 3, "sk sl sn two")]);
    o.script(vec![wire::flush()]);
    let mut steps = carried(&mixed);
    steps.push(invocation(&mixed, Source::Eval, 3, "sk sl sn three"));
    o.script(steps);
    let mut steps = carried(&pop);
    steps.push(invocation(&pop, Source::Eval, 1, "set3"));
    o.script(steps);

    // the watches. from: the first slot whose writes count
    let at = o.one(0, "SET w1 1");
    o.watched("touched-at-from", 0, "w1", at, T0, -1);
    let at = o.one(0, "SET w2 1");
    o.watched("touched-before-from", 0, "w2", at + 1, T0, -1);
    let now = o.now() as i64;
    o.watched("due-at-t-eff", 0, "w3", o.slot(), T0, now);
    let now = o.now() as i64;
    o.watched("due-after-t-eff", 0, "w4", o.slot(), T0, now + 1);
    let seen = o.now() - 10;
    o.watched("due-when-seen", 0, "w5", o.slot(), seen, seen as i64);
    o.watched("absent", 0, "w6", o.slot(), T0, -2);
    let from = o.slot();
    o.one(7, "FLUSHDB");
    o.watched("flushed-db", 7, "w7", from, T0, -1);
    let from = o.slot();
    o.one(0, "SWAPDB 8 9");
    o.watched("swapped-db", 9, "w8", from, T0, -1);
    let from = o.slot();
    o.one(0, "COPY w1 w9 DB 10");
    o.watched("copied-to", 10, "w9", from, T0, -1);
    // the keys that a command names count in the db of its entry, whatever it writes there
    o.watched("copied-from-another-db", 0, "w9", from, T0, -1);
    let from = o.slot();
    o.one(1, "SET w10 1");
    o.watched("same-name-other-db", 0, "w10", from, T0, -1);
    // an aborted transaction touches nothing: the second of these commits
    let from = o.one(0, "SET w11 1");
    let abort = Watch {
        db: 0,
        key: "w11".into(),
        from,
        seen_ms: T0,
        deadline: -1,
    };
    let at = o.slot();
    o.push(
        0,
        EntryKind::Txn,
        vec![start::words("SET w12 1")],
        vec![abort],
    );
    o.watched("touched-by-an-abort", 0, "w12", at, T0, -1);
    // a reap is no touch
    o.one(0, "SET w13 v PX 1000");
    let from = o.one(0, "SET w14 v");
    o.push(0, EntryKind::Reap, vec![start::words("w13")], Vec::new());
    o.watched("only-reaped", 0, "w13", from, T0, -1);

    // ts_ms before t_eff (A10). the deadline that the entry itself sets is judged at its ts_ms inside it
    // and at its t_eff behind its last command: INCR answers 6 and no k stays
    o.ahead();
    o.multi(0, &["SET k 5 PX 5", "INCR k"]);
    // a deadline from before the entry is judged at its t_eff: INCR finds no key and leaves 1
    o.one(0, &format!("SET due 5 PXAT {}", o.now() + 2005));
    o.ahead();
    o.one(0, "INCR due");
    // and a watch judges the deadline at the t_eff of its transaction
    o.ahead();
    let deadline = o.now() as i64 + 5;
    o.watched("due-behind-ts", 0, "w15", o.slot(), T0, deadline);
    // two keys of one bucket (C13): a touch of the one is a touch of the other, and of no key in another db
    let [key, beside] = touches::PAIR;
    let at = o.one(0, &format!("SET {key} 1"));
    o.watched("same-bucket", 0, beside, at, T0, -1);
    o.watched("same-bucket-before-from", 0, beside, at + 1, T0, -1);
    o.watched("same-bucket-in-another-db", 1, beside, at, T0, -1);
    std::mem::take(&mut o.log)
}

#[tokio::test]
#[ignore = "writes level1.bin; needs docker: VR_VALKEY_TEST=1 VR_RECORD=1"]
async fn record_level_1() {
    if std::env::var("VR_RECORD").as_deref() != Ok("1") {
        eprintln!("skipped: set VR_RECORD=1");
        return;
    }
    let lease = || valkeyraft_testbed::lease().expect("lease a backend");
    let backend = tokio::task::spawn_blocking(lease).await.unwrap();
    let mut conn = TcpStream::connect(backend.addr()).await.unwrap();
    let log = with_guard(level_1(&mut conn).await, &stand_in());
    let bytes = postcard::to_allocvec(&log).unwrap();
    println!("{} slots, {} bytes", log.len(), bytes.len());
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/store/tests/valkey/level1.bin"
    );
    std::fs::write(path, bytes).unwrap();
}
