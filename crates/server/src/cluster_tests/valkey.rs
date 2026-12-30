//! waiting commands against valkey 9.2.2 itself: one node of this process over a real backend and a
//! native valkey get the same commands, and every reply and every silence is compared. ignored by
//! default; run with VR_VALKEY_TEST=1 cargo test -p valkeyraft-server -- --ignored (needs docker and
//! the image)
use valkeyraft_testbed::Kept;

use super::*;

fn enabled() -> bool {
    let on = std::env::var("VR_VALKEY_TEST").as_deref() == Ok("1");
    if !on {
        eprintln!("skipped: set VR_VALKEY_TEST=1");
    }
    on
}

async fn backend() -> Kept {
    tokio::task::spawn_blocking(|| valkeyraft_testbed::lease().expect("lease a backend"))
        .await
        .expect("backend lease task")
}
struct Pair {
    node: Cluster,
    native: Kept,
    _backend: Kept,
}

/// the same client connection on both
struct Both {
    node: Client,
    native: Client,
    /// how long nothing must come before a client counts as waiting
    quiet: Duration,
}

impl Pair {
    async fn start() -> Pair {
        // why a node lost its backend, should it ever. the same as in `Logs::capture` of the store tests,
        // because the first one stays
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        let (backend, native) = tokio::join!(backend(), backend());
        let node = Cluster::start_over(Some(&backend.addr())).await;
        Pair {
            node,
            native,
            _backend: backend,
        }
    }

    async fn both(&self, quiet: Duration) -> Both {
        Both {
            quiet,
            node: self.node.client(0).await,
            native: Client {
                stream: TcpStream::connect(self.native.addr()).await.unwrap(),
                input: BytesMut::new(),
                status: None,
            },
        }
    }
}

fn show(reply: Option<Bytes>) -> String {
    reply.map_or("closed".into(), |r| {
        String::from_utf8_lossy(&r).replace("\r\n", "~")
    })
}

const SILENT: &str = "no reply";

/// plays a comparison, and what differs once more with more patience: on a loaded host a client can
/// take longer than the first wait to park, and the next command then overtakes it
async fn difference(play: impl AsyncFn(Duration) -> Option<String>) -> Option<String> {
    let first = play(Duration::from_millis(60)).await?;
    eprintln!("played again with more patience: {first}");
    play(Duration::from_secs(1)).await
}

impl Both {
    async fn send(&mut self, line: &str) {
        self.node.send(line).await;
        self.native.send(line).await;
    }

    /// a command that does not wait, on both: their replies, the node's first. <o> stands for the
    /// payload DUMP gives for the key o
    async fn call(&mut self, line: &str) -> [String; 2] {
        let payload = if line.contains("<o>") {
            self.native.call("DUMP o").await
        } else {
            Bytes::new()
        };
        let args: Vec<&[u8]> = line
            .split(' ')
            .map(|arg| match arg {
                "<o>" => parse_bulk(&payload).expect("a payload"),
                arg => arg.as_bytes(),
            })
            .collect();
        self.node.send_args(&args).await;
        self.native.send_args(&args).await;
        let native = show(timeout(WAIT, self.native.reply()).await.expect("valkey"));
        let node = show(timeout(WAIT, self.node.reply()).await.expect("the node"));
        [node, native]
    }

    /// what a client that may be waiting has got by now
    async fn got(&mut self) -> [String; 2] {
        self.got_of([true; 2]).await
    }

    /// the same where it may wait on one side only, the node's first. once one of two has its reply,
    /// the other has the time a loaded host takes
    async fn got_of(&mut self, waiting: [bool; 2]) -> [String; 2] {
        let quiet = self.quiet;
        let next = async |client: &mut Client, waits: bool, patience: Duration| {
            let reply = if waits {
                timeout(patience, client.reply()).await.ok()
            } else {
                None
            };
            reply.map_or(SILENT.into(), show)
        };
        let mut got = tokio::join!(
            next(&mut self.node, waiting[0], quiet),
            next(&mut self.native, waiting[1], quiet)
        );
        if waiting == [true; 2] {
            if got.0 == SILENT && got.1 != SILENT {
                got.0 = next(&mut self.node, true, WAIT).await;
            } else if got.1 == SILENT && got.0 != SILENT {
                got.1 = next(&mut self.native, true, Duration::from_secs(1)).await;
            }
        }
        got.into()
    }
}

/// a waiting command, and the writes after it one by one
const CASES: &[(&str, &str)] = &[
    // a write of another type runs nothing
    ("BLPOP k 0", "SET k v | DEL k | RPUSH k x"),
    ("BRPOP k 0", "ZADD k 1 a | DEL k | RPUSH k x y"),
    ("BLMPOP 0 1 k LEFT", "HSET k f v | DEL k | RPUSH k x"),
    ("BLMOVE k d LEFT LEFT 0", "SET k v | DEL k | RPUSH k x"),
    ("BRPOPLPUSH k d 0", "SET k v | DEL k | RPUSH k x"),
    ("BZPOPMIN k 0", "RPUSH k a | DEL k | ZADD k 1 x"),
    ("BZPOPMAX k 0", "SET k a | DEL k | ZADD k 1 x"),
    ("BZMPOP 0 1 k MIN", "RPUSH k a | DEL k | ZADD k 1.5 x"),
    (
        "XREAD BLOCK 0 STREAMS k $",
        "RPUSH k a | DEL k | XADD k 1-1 f v",
    ),
    // a key of the awaited type runs the command, and the first key that exists decides
    ("BLPOP k k2 0", "SET k v | RPUSH k2 x"),
    ("BLPOP k2 k 0", "SET k v | RPUSH k2 x"),
    ("BLMPOP 0 2 k k2 LEFT", "SET k v | RPUSH k2 x"),
    (
        "BZMPOP 0 2 k k2 MAX COUNT 2",
        "SET k v | ZADD k2 1.5 x 2 y 3 z",
    ),
    (
        "BZPOPMIN k k2 0",
        "RPUSH k v | DEL k | ZADD k2 1.5 x 2 y 3 z",
    ),
    ("BLMOVE k d LEFT LEFT 0", "SET d v | RPUSH k x"),
    ("BRPOPLPUSH k d 0", "SET d v | RPUSH k x"),
    ("BLMOVE k k LEFT RIGHT 0", "RPUSH k x y"),
    (
        "XREAD BLOCK 0 STREAMS k st $ $",
        "SET k v | XADD st 5-6 f v",
    ),
    (
        "XREAD BLOCK 0 STREAMS st k $ $",
        "SET k v | XADD st 5-6 f v",
    ),
    // deleted, emptied and moved: nobody is served or refused before the next entry or element
    (
        "XREAD BLOCK 0 STREAMS st $",
        "DEL st | FLUSHDB | FLUSHALL | SWAPDB 0 1 | XADD st 5-6 f v",
    ),
    (
        "BLPOP k k2 0",
        "DEL k | FLUSHDB | FLUSHALL | SWAPDB 0 1 | RPUSH k2 x",
    ),
    // deleted, moved and made again
    (
        "XREAD BLOCK 0 STREAMS st $",
        "SET st v | DEL st | XADD st 9-9 f v",
    ),
    (
        "XREAD BLOCK 0 STREAMS st $",
        "DEL st | XADD st 1-1 f v | XADD st 5-6 f v",
    ),
    (
        "XREAD BLOCK 0 STREAMS st $",
        "RENAME st o | XADD st 5-5 f v | XADD st 5-6 f v",
    ),
    ("XREAD BLOCK 0 STREAMS k +", "XADD k 1-1 f v"),
    (
        "XREAD BLOCK 0 STREAMS k +",
        "XADD k MAXLEN 0 1-1 f v | XADD k 1-2 f v",
    ),
    (
        "XREAD BLOCK 0 STREAMS k 0",
        "XADD k MAXLEN 0 1-1 f v | XADD k 1-2 f v",
    ),
    (
        "XREAD BLOCK 0 STREAMS st 5-5",
        "XSETID st 7-0 | XADD st 7-1 f v",
    ),
    ("XREAD BLOCK 0 STREAMS st st $ 5-5", "XADD st 7-1 f v"),
    ("BLPOP k 0", "RPUSH o x | RENAME o k"),
    ("BLPOP k 0", "RPUSH o x | COPY o k"),
    ("BLPOP k 0", "RPUSH o x | LMOVE o k LEFT LEFT"),
    ("BLPOP k 0", "RPUSH o b a | SORT o ALPHA STORE k"),
    ("BZPOPMIN k 0", "ZADD o 1 x | ZUNIONSTORE k 1 o"),
    ("BZPOPMIN k 0", "ZADD o 1 x | ZRANGESTORE k o 0 -1"),
    ("BZPOPMIN k 0", "GEOADD k 1 1 x"),
    // on arrival
    ("BLPOP str 0", ""),
    ("BLPOP k str 0", ""),
    ("BZPOPMIN str 0", ""),
    ("BLMOVE str k LEFT LEFT 0", ""),
    ("BLMOVE k str LEFT LEFT 0", "RPUSH k a"),
    ("BLPOP k k k2 k 0", "RPUSH k a b"),
    ("BLPOP  0", "RPUSH  x"),
    ("XREAD BLOCK 0 STREAMS k str $ $", ""),
    ("XREAD BLOCK 0 STREAMS k st $ 0", ""),
    ("XREAD BLOCK 0 STREAMS k st $ >", ""),
    // timeouts and argument errors
    ("XREAD BLOCK 20 STREAMS k $", ""),
    ("XREAD BLOCK 1 STREAMS k", ""),
    ("XREAD BLOCK 1 COUNT x STREAMS k 0", ""),
    ("BLPOP k 0.02", ""),
    ("BLMOVE k d LEFT LEFT 0.02", ""),
    ("BZMPOP 0.02 1 k MIN", ""),
    ("BLPOP k -1", ""),
];

/// clients a, b and c wait, w writes; replies and silence are compared after every step
const SCRIPTS: &[&str] = &[
    // a key of another type replaced
    "a: BLPOP k 0 | w: SET k v | w: RPUSH o x | w: RENAME o k",
    "a: BLPOP k 0 | w: SET k v | w: RPUSH o x | w: COPY o k REPLACE",
    "a: XREAD BLOCK 0 STREAMS k $ | w: SET k v | w: XADD o 1-1 f v | w: RENAME o k",
    "a: XREAD BLOCK 0 STREAMS k $ | w: XADD o 1-1 f v | w: COPY o k",
    "a: XREAD BLOCK 0 STREAMS k $ | w: SET k v | w: XADD o 1-1 f v | w: RESTORE k 0 <o> REPLACE",
    "a: BZPOPMIN k 0 | w: SET k v | w: ZADD o 1 x | w: RENAME o k",
    "a: BZPOPMIN k 0 | w: SET k v | w: ZADD o 1 x | w: COPY o k REPLACE",
    "a: BZPOPMIN k 0 | w: SET k v | w: ZADD o 1 x | w: RESTORE k 0 <o> REPLACE",
    "a: BLPOP k 0 | w: SET k v | w: RPUSH o x | w: RESTORE k 0 <o> REPLACE",
    "a: BLPOP k 0 | w: RPUSH o x | w: RESTORE k 0 <o>",
    // a write that adds nothing to a stream: the client waits on, whatever its other key has become
    "w: XADD k 1-1 f v | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: XDEL k 1-1 | w: DEL d | w: XADD k 2-1 f v",
    "w: XADD k 1-1 f v | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: XDEL k 1-1 | w: DEL d | w: XADD d 2-1 f v",
    "w: XADD k 1-1 f v | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: XTRIM k MAXLEN 0 | w: ZADD k 1 m | w: XADD k 2-1 f v",
    "w: XADD k 1-1 f v | w: XADD d 1-1 f v | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: XDEL k 1-1 | w: DEL d | w: XADD k 2-1 f v",
    "w: XADD k 1-1 f v | w: XADD d 1-1 f v | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: XDEL k 1-1 | w: DEL d | w: XADD d 2-1 f v",
    "w: XADD k 1-1 f v | w: XADD d 1-1 f v | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: XDEL k 1-1 | w: XADD k 2-1 f v",
    // order of several waiters and of types
    "a: BLPOP k 0 | b: BLPOP k 0 | w: RPUSH k x | w: RPUSH k y",
    "a: BLPOP k 0 | b: BLPOP k 0 | c: BLPOP k 0 | w: RPUSH k x y z | w: LLEN k",
    "a: BZPOPMIN k 0 | b: BLPOP k 0 | w: RPUSH k x | w: ZADD k 1 y",
    "a: BLPOP k 0 | b: BZPOPMIN k 0 | w: ZADD k 1 y | w: RPUSH k x",
    "a: BLPOP k 0 | w: SET k v | b: BLPOP k 0 | w: DEL k | w: RPUSH k x",
    "a: BLPOP k 0 | w: ZADD k 1 x | b: BZPOPMAX k 0 | w: RPUSH k x",
    "a: BLPOP j k 0 | b: BLPOP k 0 | w: SET j v | w: RPUSH k x y | w: LLEN k",
    "a: BLPOP j 0 | w: SET j v | b: BLPOP k j 0 | w: DEL j | w: RPUSH j x y",
    "a: XREAD BLOCK 0 STREAMS k $ | b: BLPOP k 0 | w: RPUSH k x | w: XADD k 1-1 f v",
    "a: BLMOVE k d LEFT LEFT 0 | b: BLPOP d 0 | w: RPUSH k x | w: LLEN d",
    "a: BLPOP d 0 | b: BLMOVE k d LEFT LEFT 0 | w: RPUSH k x | w: LLEN d",
    "a: BLMOVE k d LEFT LEFT 0 | b: BLPOP k 0 | w: SET d v | w: RPUSH k x | w: LLEN k",
    "a: BLMOVE k d RIGHT LEFT 0 | b: BLMPOP 0 2 k d LEFT COUNT 2 | w: RPUSH k x y | w: LLEN d",
    // a transaction wakes with what it leaves
    "a: BLPOP k 0 | w: MULTI | w: RPUSH k x | w: LPOP k | w: EXEC | w: RPUSH k y",
    "a: BLPOP k 0 | w: MULTI | w: RPUSH k x | w: DEL k | w: SET k v | w: EXEC | w: DEL k | w: RPUSH k y",
    "a: BLPOP k j 0 | w: MULTI | w: RPUSH j x | w: SET k v | w: EXEC | w: LLEN j",
    // a waiter stays in the database it waits in
    "a: SELECT 3 | a: BLPOP k 0 | w: RPUSH k x | w: MOVE k 3",
    "a: SELECT 3 | a: BLPOP k 0 | w: RPUSH k x | w: COPY k k DB 3",
    "a: SELECT 3 | a: BZPOPMIN k 0 | w: ZADD k 1 x | w: SWAPDB 0 3",
    "a: SELECT 3 | a: XREAD BLOCK 0 STREAMS k $ | w: XADD k 1-1 f v | w: SWAPDB 0 3",
    "a: BLPOP k 0 | w: FLUSHDB | w: FLUSHALL | w: RPUSH k x",
    // and is served by what comes after a flush in its transaction, not by what came before it
    "a: BLPOP k 0 | w: MULTI | w: FLUSHDB | w: RPUSH k x | w: EXEC",
    "a: BLPOP k 0 | w: MULTI | w: RPUSH k x | w: FLUSHDB | w: EXEC | w: RPUSH k y",
    "a: XREAD BLOCK 0 STREAMS k $ | w: MULTI | w: FLUSHALL | w: XADD k 1-1 f v | w: EXEC",
    // a flush hides nothing that a swap in its transaction brings in
    "a: SELECT 3 | a: BLPOP k 0 | w: RPUSH k x | w: MULTI | w: SWAPDB 0 3 | w: FLUSHDB | w: EXEC",
    "a: SELECT 3 | a: BLPOP k 0 | w: RPUSH k x | w: MULTI | w: FLUSHDB | w: RPUSH k y | w: SWAPDB 0 3 | w: EXEC",
    "a: SELECT 3 | a: XREAD BLOCK 0 STREAMS k $ | w: XADD k 1-1 f v | w: MULTI | w: SWAPDB 0 3 | w: FLUSHDB | w: EXEC",
    // an expired key is missing
    "w: SET k v PX 1 | a: BLPOP k j 0 | w: RPUSH j x",
    // the permissions are those of the moment the command runs again
    "a: AUTH u x | a: BLPOP k 0 | w: ACL SETUSER u resetkeys | w: RPUSH k x | w: LLEN k",
    "a: AUTH u x | a: BLPOP k 0 | w: ACL SETUSER u -blpop | w: SET k x | w: DEL k | w: RPUSH k x | w: LLEN k",
    "a: AUTH u x | a: BZPOPMAX k 0 | w: ACL SETUSER u resetkeys %R~k | w: ZADD k 1 x | w: ZCARD k",
    "a: AUTH u x | a: BLMPOP 0 2 j k LEFT | w: ACL SETUSER u resetkeys ~k | w: RPUSH k x | w: LLEN k",
    "a: AUTH u x | a: BLMOVE k d LEFT LEFT 0 | w: ACL SETUSER u resetkeys ~k | w: RPUSH k x | w: LLEN k",
    "a: AUTH u x | a: BLPOP j k 0 | w: ACL SETUSER u resetkeys ~k | w: SET j v | w: RPUSH k x | w: LLEN k",
    "a: AUTH u x | a: XREAD BLOCK 0 STREAMS k $ | w: ACL SETUSER u resetkeys | w: XADD k 1-1 f v",
    "a: AUTH u x | a: BLPOP k 0 | w: ACL SETUSER u resetdbs db=1 | w: RPUSH k x | w: LLEN k",
    "a: AUTH u x | a: BLPOP k 0 | b: BLPOP k 0 | w: ACL SETUSER u resetkeys | w: RPUSH k x | w: LLEN k",
    "a: AUTH u x | a: BLPOP k 0 | w: ACL SETUSER u resetkeys | w: ACL SETUSER u ~k | w: RPUSH k x",
    "a: AUTH u x | a: BLPOP k 0 | w: ACL SETUSER u off | w: RPUSH k x",
    "a: AUTH u x | a: BLPOP k 0 | w: ACL SETUSER u resetpass >other | w: RPUSH k x",
    "a: AUTH u x | a: BLPOP k 0 | b: BLPOP k 0 | w: ACL DELUSER u | w: RPUSH k x",
    // a rule for a first argument is about the command as the client sent it, whatever the node reads or
    // orders for it: XREAD without BLOCK, a pop with timeout 0 and without the keys of earlier waiters
    "a: AUTH u x | a: XREAD BLOCK 0 STREAMS k $ | w: ACL SETUSER u -xread +xread|block | w: XADD k 1-1 f v",
    "a: AUTH u x | a: XREAD BLOCK 0 STREAMS k $ | w: ACL SETUSER u -xread +xread|streams | w: XADD k 1-1 f v",
    "a: AUTH u x | a: XREAD BLOCK 0 COUNT 1 STREAMS k $ | w: ACL SETUSER u -xread +xread|block | w: XADD k 1-1 f v",
    "a: AUTH u x | a: XREAD BLOCK 0 COUNT 1 STREAMS k $ | w: ACL SETUSER u -xread +xread|count | w: XADD k 1-1 f v",
    "a: AUTH u x | a: BLMPOP 90 1 k LEFT | w: ACL SETUSER u -blmpop +blmpop|90 | w: RPUSH k x",
    "a: AUTH u x | a: BLMPOP 90 1 k LEFT | w: ACL SETUSER u -blmpop +blmpop|0 | w: RPUSH k x",
    "a: BLPOP j 0 | b: AUTH u x | b: BLPOP j k 0 | w: ACL SETUSER u -blpop +blpop|j | w: RPUSH k x",
    "a: BLPOP j 0 | b: AUTH u x | b: BLPOP j k 0 | w: ACL SETUSER u -blpop +blpop|k | w: RPUSH k x",
    "w: XADD k 1-1 f v | a: AUTH u x | a: XREAD BLOCK 0 STREAMS k $ | w: ACL SETUSER u resetkeys | w: XDEL k 1-1 | w: XADD k 2-1 f v",
    "w: XADD k 1-1 f v | a: AUTH u x | a: XREAD BLOCK 0 STREAMS k $ | w: ACL SETUSER u resetkeys | w: XDEL k 1-1 | w: ACL SETUSER u ~k | w: XADD k 2-1 f v",
    "w: XADD k 1-1 f v | a: AUTH u x | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: ACL SETUSER u resetkeys ~k | w: XDEL k 1-1 | w: XADD k 2-1 f v",
    "w: XADD k 1-1 f v | a: AUTH u x | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: XDEL k 1-1 | w: DEL d | w: ACL SETUSER u -xread | w: XADD k 2-1 f v",
];

/// the same command waiting on many more keys, none of which anybody writes, before and behind its own:
/// more than a turn looks at. a command of one key only stays as it is
fn widened(command: &str) -> String {
    const PAD: usize = 80;
    let args: Vec<&str> = command.split(' ').collect();
    let (before, behind): (Vec<String>, Vec<String>) = (0..PAD)
        .map(|i| (format!("before{i}"), format!("behind{i}")))
        .unzip();
    let around = |keys: &[&str]| [before.join(" "), keys.join(" "), behind.join(" ")].join(" ");
    let last = args.len() - 1;
    match args[0] {
        "BLPOP" | "BRPOP" | "BZPOPMIN" | "BZPOPMAX" => {
            [args[0], &around(&args[1..last]), args[last]].join(" ")
        }
        "BLMPOP" | "BZMPOP" => {
            let n: usize = args[2].parse().unwrap();
            let (keys, rest) = args[3..].split_at(n);
            let head = format!("{} {} {}", args[0], args[1], n + 2 * PAD);
            [head, around(keys), rest.join(" ")].join(" ")
        }
        "XREAD" => {
            let first = args.iter().position(|arg| *arg == "STREAMS").unwrap() + 1;
            let (head, streams) = args.split_at(first);
            if !streams.len().is_multiple_of(2) {
                return command.into();
            }
            let (keys, ids) = streams.split_at(streams.len() / 2);
            let new = vec!["$"; PAD].join(" ");
            [
                &head.join(" "),
                &around(keys)[..],
                &new,
                &ids.join(" "),
                &new,
            ]
            .join(" ")
        }
        _ => command.into(),
    }
}

/// the STORE commands a waiter can profit from: what it waits in, the source, the command, and a
/// later write. over a key of another type, valkey wakes the waiter with neither of the two, and a
/// client that comes later gets the element; here the waiter gets it (docs/decisions.md B2)
const STORES: &[[&str; 4]] = &[
    [
        "BZPOPMIN k 0",
        "ZADD o 1 x",
        "ZUNIONSTORE k 1 o",
        "ZADD k 2 y",
    ],
    [
        "BZPOPMAX k 0",
        "ZADD o 1 x",
        "ZINTERSTORE k 1 o",
        "ZADD k 2 y",
    ],
    [
        "BZMPOP 0 1 k MIN",
        "ZADD o 1 x",
        "ZDIFFSTORE k 1 o",
        "ZADD k 2 y",
    ],
    [
        "BZPOPMIN k 0",
        "ZADD o 1 x",
        "ZRANGESTORE k o 0 -1",
        "ZADD k 2 y",
    ],
    [
        "BZPOPMIN k 0",
        "GEOADD o 1 1 x",
        "GEOSEARCHSTORE k o FROMLONLAT 1 1 BYRADIUS 1 km",
        "ZADD k 2 y",
    ],
    [
        "BZPOPMIN k 0",
        "GEOADD o 1 1 x",
        "GEORADIUS o 1 1 1 km STORE k",
        "ZADD k 2 y",
    ],
    [
        "BZPOPMIN k 0",
        "GEOADD o 1 1 x",
        "GEORADIUSBYMEMBER o x 1 km STOREDIST k",
        "ZADD k 2 y",
    ],
    [
        "BLPOP k 0",
        "RPUSH o x",
        "SORT o ALPHA STORE k",
        "RPUSH k y",
    ],
];

/// the other differences of B2: a script, and what the waiting clients get in valkey and here, with
/// the number of the step
const DEVIATIONS: &[(&str, &[&str], &[&str])] = &[
    // valkey runs a woken command over all its keys, so a waiter woken for one key takes from another
    // ahead of the older waiter of that one. here the older waiter goes first
    (
        "a: BLPOP k 0 | b: BLPOP k d 0 | w: MULTI | w: RPUSH d x | w: RPUSH k y z | w: EXEC",
        &["6a *2~$1~k~$1~z~", "6b *2~$1~k~$1~y~"],
        &["6a *2~$1~k~$1~y~", "6b *2~$1~k~$1~z~"],
    ),
    (
        "a: BLPOP d 0 | b: BLMOVE k d RIGHT LEFT 0 | c: BLPOP d k 0 | w: RPUSH k x y",
        &["4b $1~y~", "4c *2~$1~d~$1~y~"],
        &["4a *2~$1~d~$1~y~", "4b $1~y~", "4c *2~$1~k~$1~x~"],
    ),
    // an entry that its own XADD trims away, and a stream brought in with nothing newer than the
    // client waits from: valkey runs the XREAD, which has only an error to find
    (
        "w: XADD k 1-1 f v | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: XADD k MAXLEN 0 2-1 f v | w: DEL d | w: XADD k 3-1 f v",
        &["4a -WRONGTYPE Operation against a key holding the wrong kind of value~"],
        &["6a *1~*2~$1~k~*1~*2~$3~3-1~*2~$1~f~$1~v~"],
    ),
    (
        "a: XREAD BLOCK 0 STREAMS k d 5-5 $ | w: SET d v | w: XADD o 1-1 f v | w: RENAME o k | w: DEL d | w: XADD k 6-1 f v",
        &["4a -WRONGTYPE Operation against a key holding the wrong kind of value~"],
        &["6a *1~*2~$1~k~*1~*2~$3~6-1~*2~$1~f~$1~v~"],
    ),
    // an XADD below the id the client waits from, which was given or belonged to a stream since deleted
    (
        "a: XREAD BLOCK 0 STREAMS k d 9-1 $ | w: SET d v | w: XADD k 1-1 f v | w: DEL d | w: XADD k 9-2 f v",
        &["3a -WRONGTYPE Operation against a key holding the wrong kind of value~"],
        &["5a *1~*2~$1~k~*1~*2~$3~9-2~*2~$1~f~$1~v~"],
    ),
    (
        "w: XADD k 5-5 f v | a: XREAD BLOCK 0 STREAMS k d $ $ | w: SET d v | w: DEL k | w: XADD k 1-1 f v | w: DEL d | w: XADD k 6-1 f v",
        &["5a -WRONGTYPE Operation against a key holding the wrong kind of value~"],
        &["7a *1~*2~$1~k~*1~*2~$3~6-1~*2~$1~f~$1~v~"],
    ),
    (
        "w: XADD k 1-1 f v | a: AUTH u x | a: XREAD BLOCK 0 STREAMS k $ | w: ACL SETUSER u resetkeys | w: XADD k MAXLEN 0 2-1 f v | w: XADD k 3-1 f v",
        &["2a +OK~", "5a -NOPERM No permissions to access a key~"],
        &["2a +OK~", "6a -NOPERM No permissions to access a key~"],
    ),
];

/// runs a script on fresh connections: what each client got here and in valkey, as "step client
/// reply". <o> in a write is the payload DUMP gives for the key o
async fn play(pair: &Pair, script: &str, quiet: Duration) -> [Vec<String>; 2] {
    let mut writer = pair.both(quiet).await;
    writer.call("FLUSHALL").await;
    writer.call("ACL SETUSER u reset on nopass ~* +@all").await;
    let mut waiters = [
        pair.both(quiet).await,
        pair.both(quiet).await,
        pair.both(quiet).await,
    ];
    let mut waiting = [[false; 2]; 3];
    let mut got = [vec![], vec![]];
    for (n, step) in (1..).zip(script.split(" | ")) {
        let (client, command) = step.split_once(": ").expect("client: command");
        if client == "w" {
            let replies = writer.call(command).await;
            for (got, reply) in got.iter_mut().zip(replies) {
                got.push(format!("{n}w {reply}"));
            }
            if waiting == [[false; 2]; 3] {
                // nobody's silence is waited for, but a key that expires is there until the clock of each
                // backend has passed its deadline
                sleep(quiet).await;
            }
        } else {
            let i = usize::from(client.as_bytes()[0] - b'a');
            waiters[i].send(command).await;
            waiting[i] = [true; 2];
        }
        let [a, b, c] = &mut waiters;
        let replies = tokio::join!(
            a.got_of(waiting[0]),
            b.got_of(waiting[1]),
            c.got_of(waiting[2])
        );
        for ((replies, waiting), client) in <[_; 3]>::from(replies)
            .into_iter()
            .zip(&mut waiting)
            .zip("abc".chars())
        {
            for ((got, reply), waiting) in got.iter_mut().zip(replies).zip(waiting) {
                if reply != SILENT {
                    *waiting = false;
                    got.push(format!("{n}{client} {reply}"));
                }
            }
        }
    }
    got
}

/// one of CASES, up to the first reply: how the two differ
async fn wakeup(
    pair: &Pair,
    protocol: &str,
    (command, writes): (&str, &str),
    quiet: Duration,
) -> Option<String> {
    let mut writer = pair.both(quiet).await;
    for setup in ["FLUSHALL", "XADD st 5-5 f v", "SET str v"] {
        writer.call(setup).await;
    }
    let mut waiter = pair.both(quiet).await;
    waiter.call(protocol).await;
    waiter.send(command).await;
    let mut history = vec![format!("{protocol}: {command}")];
    for write in std::iter::once("").chain(writes.split(" | ")) {
        if !write.is_empty() {
            writer.call(write).await;
        }
        let [node, native] = waiter.got().await;
        history.push(format!("{write} -> {native}"));
        if node != native {
            return Some(format!("{history:#?}, but here {node}"));
        }
        if native != SILENT {
            break;
        }
    }
    None
}

/// single waiters in RESP2 and RESP3: what wakes them and what they get
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker, VR_VALKEY_TEST=1"]
async fn a_waiter_gets_what_valkey_gives_it() {
    if !enabled() {
        return;
    }
    let pair = Pair::start().await;
    let mut differences = Vec::new();
    for case in CASES {
        let (command, writes) = *case;
        let many = widened(command);
        for (protocol, command) in [
            ("HELLO 2", command),
            ("HELLO 3", command),
            ("HELLO 2", &many),
            ("HELLO 3", &many),
        ] {
            let case = (command, writes);
            differences
                .extend(difference(async |quiet| wakeup(&pair, protocol, case, quiet).await).await);
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// several waiters: the order they are served in, and the permissions they are served with
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker, VR_VALKEY_TEST=1"]
async fn waiters_are_served_in_valkeys_order_with_its_permissions() {
    if !enabled() {
        return;
    }
    let pair = Pair::start().await;
    let mut differences = Vec::new();
    for script in SCRIPTS {
        let wait = |step: &str| match step.split_once(": ") {
            Some((client, command)) if client != "w" => format!("{client}: {}", widened(command)),
            _ => step.into(),
        };
        let many: Vec<String> = script.split(" | ").map(wait).collect();
        for script in [*script, &many.join(" | ")] {
            let compare = async |quiet| {
                let [node, native] = play(&pair, script, quiet).await;
                (node != native).then(|| format!("{script}\nvalkey {native:#?}\nhere {node:#?}"))
            };
            differences.extend(difference(compare).await);
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// an ACL entry that the node applies after it judged an XREAD that arrives, and before the first read of it.
/// valkey does both at once, so there is nothing to compare: the reply follows the rules of that read
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker, VR_VALKEY_TEST=1"]
async fn the_first_read_of_an_xread_is_answered_under_the_rules_it_ran_under() {
    if !enabled() {
        return;
    }
    let backend = backend().await;
    let node = Cluster::start_over(Some(&backend.addr())).await;
    let memory = &node.nodes[0].memory;
    let mut writer = node.client(0).await;
    let command = "XREAD BLOCK 0 STREAMS k 0";
    for command in [command, &widened(command)] {
        for (first, answer) in [("block", "*1~*2~$1~k~"), ("streams", "-NOPERM ")] {
            writer.write("FLUSHALL").await;
            writer.write("ACL SETUSER u reset on nopass ~* +@all").await;
            writer.write("XADD k 1-1 f v").await;
            let mut reader = node.client(0).await;
            assert_eq!(reader.call("AUTH u x").await, b"+OK\r\n".as_slice());
            let held = memory.held.load(Ordering::SeqCst);
            memory.late.store(true, Ordering::SeqCst);
            reader.send(command).await;
            let until = Instant::now() + WAIT;
            while memory.held.load(Ordering::SeqCst) == held {
                assert!(Instant::now() < until, "it does not arrive");
                sleep(Duration::from_millis(5)).await;
            }
            let rule = format!("ACL SETUSER u -xread +xread|{first}");
            writer.write(&rule).await;
            memory.late.store(false, Ordering::SeqCst);
            let reply = show(timeout(WAIT, reader.reply()).await.expect("a reply"));
            assert!(reply.starts_with(answer), "{rule}: {command}: {reply}");
        }
    }
}

/// where this server differs from valkey on purpose, both sides are as docs/decisions.md B2 says
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker, VR_VALKEY_TEST=1"]
async fn waiters_differ_from_valkeys_only_as_stated() {
    if !enabled() {
        return;
    }
    let pair = Pair::start().await;
    // a script, and the replies of the waiting clients here and in valkey, each with its beginning
    // and, for a STORE command, the element in it
    let check = async |script: &str, ours: &[[&str; 2]], valkeys: &[[&str; 2]]| {
        let compare = async |quiet| {
            let got = play(&pair, script, quiet).await;
            let stated = got.iter().zip([ours, valkeys]).all(|(got, stated)| {
                let of_waiters = got.iter().filter(|reply| !reply[1..].starts_with('w'));
                of_waiters.clone().count() == stated.len()
                    && of_waiters
                        .zip(stated)
                        .all(|(got, [start, part])| got.starts_with(start) && got.contains(part))
            });
            (!stated).then(|| format!("{script}\nhere and in valkey {got:#?}"))
        };
        difference(compare).await
    };
    let mut differences = Vec::new();
    for [wait, source, store, write] in STORES {
        let script =
            format!("a: {wait} | w: SET k v | w: {source} | w: {store} | w: {write} | b: {wait}");
        differences.extend(check(&script, &[["4a ", "~x~"], ["6b ", "~y~"]], &[["6b ", ""]]).await);
    }
    for (script, valkeys, ours) in DEVIATIONS {
        let [ours, valkeys] =
            [ours, valkeys].map(|got| got.iter().map(|g| [*g, ""]).collect::<Vec<_>>());
        differences.extend(check(script, &ours, &valkeys).await);
    }
    // a pop with names too long to be ordered again and again is refused at once, and waits in valkey. the
    // longest that may wait does so in both
    let refused = [[
        "1a -ERR key and destination names of more than 8192 bytes",
        "",
    ]];
    let long = "n".repeat(8192);
    let moves = [["2a $1~x~", ""]];
    for (script, ours, valkeys) in [
        (
            format!("a: BLMOVE k {long} LEFT LEFT 0 | w: RPUSH k x"),
            &refused,
            &moves,
        ),
        (
            format!("a: BLMOVE k {} LEFT LEFT 0 | w: RPUSH k x", &long[1..]),
            &moves,
            &moves,
        ),
        (
            format!("a: BLPOP {long}n 0 | w: RPUSH {long}n x"),
            &refused,
            &[["2a *2~$8193~", "~x~"]],
        ),
    ] {
        differences.extend(check(&script, ours, valkeys).await);
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

/// a command that waits on up to three keys of any type. BLMOVE keeps its element where no other
/// client waits: DEVIATIONS says why
fn any_wait(rng: &mut Rng) -> String {
    let keys: Vec<&str> = (0..=rng.below(3)).map(|_| rng.pick(&KEYS)).collect();
    let (n, list) = (keys.len(), keys.join(" "));
    let end = rng.pick(&["LEFT", "RIGHT"]);
    match rng.below(7) {
        0 | 1 => format!("BLPOP {list} 0"),
        2 => format!(
            "BLMOVE {} {} {end} LEFT 0",
            keys[0],
            rng.pick(&["e", keys[0]])
        ),
        3 => format!("BLMPOP 0 {n} {list} {end} COUNT 2"),
        4 => format!("BZPOPMIN {list} 0"),
        5 => format!("BZMPOP 0 {n} {list} MAX"),
        _ => {
            let ids: Vec<&str> = (0..n).map(|_| rng.pick(&["$", "$", "0", "+"])).collect();
            format!("XREAD BLOCK 0 STREAMS {list} {}", ids.join(" "))
        }
    }
}

const KEYS: [&str; 4] = ["a", "b", "c", "d"];

/// a write that makes, changes, replaces or removes this key, in any type
fn any_write(rng: &mut Rng, n: usize, key: &str) -> String {
    let from = rng.pick(&KEYS);
    match rng.below(14) {
        0..=2 => format!("RPUSH {key} {n} {n}.1"),
        3 | 4 => format!("ZADD {key} {} {n}", rng.below(9)),
        5 | 6 => format!("XADD {key} {n}-1 f v"),
        7 => format!("SET {key} {n}"),
        8 => format!("RENAME {from} {key}"),
        9 => format!("COPY {from} {key} REPLACE"),
        10 => format!("LMOVE {from} {key} LEFT RIGHT"),
        11 => "FLUSHDB".into(),
        _ => format!("DEL {key}"),
    }
}

/// random waiting commands of four clients and random writes to the same four keys, in any type, up
/// to the first difference
async fn history(pair: &Pair, seed: u64, many: bool, quiet: Duration) -> Option<String> {
    let mut rng = Rng(seed * 0x9e37_79b9);
    let mut writer = pair.both(quiet).await;
    writer.call("FLUSHALL").await;
    let mut clients = [
        pair.both(quiet).await,
        pair.both(quiet).await,
        pair.both(quiet).await,
        pair.both(quiet).await,
    ];
    let mut waiting = [false; 4];
    let mut history = Vec::new();
    for n in 1..=30 {
        let idle: Vec<usize> = (0..4).filter(|&i| !waiting[i]).collect();
        let mut same = true;
        if !idle.is_empty() && rng.below(2) == 0 {
            let i = idle[rng.below(idle.len())];
            let mut command = any_wait(&mut rng);
            if many && rng.below(2) == 0 {
                command = widened(&command);
            }
            clients[i].send(&command).await;
            waiting[i] = true;
            history.push(format!("{i}: {command}"));
        } else {
            // now and then two writes of a key at once
            let several = rng.below(4) == 0;
            let key = rng.pick(&KEYS);
            let mut writes = vec![any_write(&mut rng, n, key)];
            if several {
                writes.push(any_write(&mut rng, n + 100, key));
                writes.insert(0, "MULTI".into());
                writes.push("EXEC".into());
            }
            for write in writes {
                let [node, native] = writer.call(&write).await;
                same &= node == native;
                history.push(format!("{write} -> {native} (here {node})"));
            }
        }
        let [a, b, c, d] = &mut clients;
        let (a, b, c, d) = tokio::join!(a.got(), b.got(), c.got(), d.got());
        for (i, [node, native]) in [a, b, c, d].into_iter().enumerate() {
            if native != SILENT || node != SILENT {
                waiting[i] = false;
                same &= node == native;
                history.push(format!("    {i} <- {native} (here {node})"));
            }
        }
        if !same {
            return Some(format!("seed {seed}: {history:#?}"));
        }
    }
    None
}

/// random histories of waiting clients. VR_HISTORIES sets how many run; a great number can meet a
/// difference of DEVIATIONS
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs docker, VR_VALKEY_TEST=1"]
async fn random_histories_match_valkey() {
    if !enabled() {
        return;
    }
    let histories = std::env::var("VR_HISTORIES").map_or(25, |n| n.parse().expect("a number"));
    let pair = Pair::start().await;
    let mut differences = Vec::new();
    for seed in 1..=histories {
        for many in [false, true] {
            let play = async |quiet| history(&pair, seed, many, quiet).await;
            differences.extend(difference(play).await);
        }
    }
    let shown = differences.len().min(3);
    assert!(
        differences.is_empty(),
        "{} of {histories} histories, each with few keys and with many, differ:\n{}",
        differences.len(),
        differences[..shown].join("\n")
    );
}
