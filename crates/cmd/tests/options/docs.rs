// documented options read only by valkey. each row names why the proxy may leave them opaque.
pub const BACKEND_WORDS: &[(&str, &str, &str)] = &[
    (
        "bitfield",
        "FAIL GET INCRBY OVERFLOW SAT SET WRAP",
        "fixed key and bit operations",
    ),
    (
        "bitop",
        "AND NOT OR XOR",
        "fixed destination and bit operations",
    ),
    (
        "delex",
        "IFEQ IFNE",
        "binary comparison against a fixed key",
    ),
    (
        "geoadd",
        "CH NX XX",
        "fixed key and coordinate/member updates",
    ),
    (
        "geosearchstore",
        "ANY ASC BYBOX BYPOLYGON BYRADIUS COUNT DESC FROMLONLAT FROMMEMBER FT KM M MI STOREDIST",
        "fixed destination and geospatial selection",
    ),
    ("hgetdel", "FIELDS", "fixed hash key and field selection"),
    (
        "linsert",
        "AFTER BEFORE",
        "fixed list key and insertion order",
    ),
    (
        "lmove",
        "LEFT RIGHT",
        "fixed source and destination and pop direction",
    ),
    (
        "lmpop",
        "COUNT LEFT RIGHT",
        "key count delimits keys before native pop direction and count",
    ),
    (
        "phmset",
        "FIELDS",
        "fixed path-hash key and field selection",
    ),
    (
        "phpathdel",
        "WITHSUBPATHS",
        "fixed path-hash key and path selection",
    ),
    (
        "phset",
        "FIELDS FNX FXX",
        "fixed path-hash key and field conditions",
    ),
    (
        "xdelex",
        "ACKED DELREF IDS KEEPREF",
        "fixed stream key and existing reference state",
    ),
    (
        "xsetid",
        "ENTRIESADDED MAXDELETEDID",
        "fixed stream key and explicit IDs/counters",
    ),
    (
        "zadd",
        "CH GT INCR LT NX XX",
        "fixed sorted set key and score updates",
    ),
    (
        "zinterstore",
        "AGGREGATE MAX MIN SUM WEIGHTS",
        "fixed destination and deterministic aggregation",
    ),
    (
        "zmpop",
        "COUNT MAX MIN",
        "key count delimits keys before native pop direction and count",
    ),
    (
        "zrangestore",
        "BYLEX BYSCORE LIMIT REV",
        "fixed destination and native range selection",
    ),
    (
        "zunionstore",
        "AGGREGATE MAX MIN SUM WEIGHTS",
        "fixed destination and deterministic aggregation",
    ),
];

// these forms are determined by the source grammar even when docs describe them as operands.
// sorted-set boundary markers stay native. XREAD '$' is interpreted only while it waits.
pub const SOURCE_MARKERS: &[(&str, &str, &str)] = &[
    (
        "xadd",
        "* ~ = <ms>-*",
        "automatic ID marker, trim operators and explicit millisecond ID",
    ),
    ("xtrim", "~ =", "exact and approximate trim operators"),
    (
        "xread",
        "$ +",
        "waiter resolves the arrival ID; native '+' reads the latest entry",
    ),
    (
        "zremrangebylex",
        "[ ( - +",
        "native lexicographic boundaries for a fixed key",
    ),
    (
        "zremrangebyscore",
        "( -inf +inf",
        "native numeric boundaries for a fixed key",
    ),
    (
        "zrangestore",
        "[ ( - + -inf +inf",
        "native lexicographic/numeric boundaries for a fixed destination",
    ),
    (
        "bitfield",
        "i u #",
        "native integer encoding and bit offsets for a fixed key",
    ),
];

// PUBLISH and SPUBLISH enter through the ordered table. The remaining pub/sub
// forms use local or read routes. All their operands are binary strings or patterns.
pub const PUBSUB_FORMS: &[&str] = &[
    "subscribe",
    "ssubscribe",
    "psubscribe",
    "unsubscribe",
    "sunsubscribe",
    "punsubscribe",
    "pubsub|channels",
    "pubsub|help",
    "pubsub|numsub",
    "pubsub|numpat",
    "pubsub|shardchannels",
    "pubsub|shardnumsub",
];

pub const SCRIPT_FENCES: &[&str] = &[
    "FCALL f 0",
    "FCALL_RO f 0",
    "FUNCTION LIST",
    "SCRIPT DEBUG NO",
    "SCRIPT KILL",
];
