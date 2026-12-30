//! lines of ACL rules and what valkey 9.2.2 and the origin say to them (probe of B6). the unit tests of
//! the grammar read them, and the docker test shows that valkey says the same

/// the answer to one line
#[derive(Clone, Copy, Debug)]
pub enum Want {
    Taken,
    /// refused by valkey and the origin, in valkey's words
    Valkey(&'static str),
    /// accepted by valkey, refused by the origin with the name of the form
    Form(&'static str),
    /// accepted by the origin, refused by valkey, which knows the stored roles and passwords
    Stored,
}

use Want::{Form, Stored, Taken, Valkey};

const SYNTAX: Want = Valkey("Syntax error");
const UNKNOWN: Want = Valkey("Unknown command or category name in ACL");
const ALL_KEYS: Want = Valkey(
    "Adding a pattern after the * pattern (or the 'allkeys' flag) is not valid and does not have any effect. Try 'resetkeys' to start with an empty list of patterns",
);
const ALL_CHANNELS: Want = Valkey(
    "Adding a pattern after the * pattern (or the 'allchannels' flag) is not valid and does not have any effect. Try 'resetchannels' to start with an empty list of channels",
);
const HASH: Want = Valkey(
    "The password hash must be exactly 64 characters and contain only lowercase hexadecimal characters",
);
const SUBCOMMAND: Want = Valkey("Allowing first-arg of a subcommand is not supported");
const DB: Want = Valkey("The provided database ID is out of range");
const NO_ROLE: Want = Valkey("The specified ACL role does not exist");
const ARGUMENT: Want =
    Form("a first argument (+command|argument) with a blank, a quote or byte 0xff");
const NUL: Want = Form("a rule with a NUL byte");
const QUOTE: Want = Form("a selector with an open quote");
const RAW: Want = Form("a selector with byte 0xff");
const PRINT: Want = Form(
    "a selector rule with a quote or byte 0xff, or with a ')' at its end before the last one, (write it outside the selector, or with ? for that byte)",
);

pub type Case = (&'static [&'static [u8]], Want);

/// lines for ACL SETUSER on a new user
pub const USER: &[Case] = &[
    // the rules of the user
    (&[b""], Taken),
    (&[b"on", b"OFF", b"nopass", b"resetpass", b"reset"], Taken),
    (
        &[b"sanitize-payload", b"Skip-Sanitize-Payload", b"resetroles"],
        Taken,
    ),
    (&[b">pw", b"<pw"], Taken),
    (&[b">", b"<", b">a\0b c\xff"], Taken),
    (
        &[b"#0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"],
        Taken,
    ),
    (
        &[b"#0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdeF"],
        HASH,
    ),
    (
        &[b"#0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde"],
        HASH,
    ),
    (
        &[b"!0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0"],
        HASH,
    ),
    (&[b"#"], HASH),
    (&[b"!x"], HASH),
    (&[b"<pw"], Stored),
    (&[b"secret"], SYNTAX),
    (&[b"on", b"secret", b"+nosuch"], SYNTAX),
    (&[b"on secret"], SYNTAX),
    (&[b" >secret"], SYNTAX),
    (&[b"on>secret"], SYNTAX),
    (&[b"nopass "], SYNTAX),
    (&[b"\0on"], SYNTAX),
    (&[b"sec\r\nret"], SYNTAX),
    (&[b"s\xe9cret"], SYNTAX),
    // a NUL hides the rest of a rule from valkey
    (&[b"on\0secret"], NUL),
    (&[b"resetpass\0"], NUL),
    (&[b"reset\0x"], NUL),
    (&[b"clearselectors\0x"], NUL),
    (&[b"~*\0x"], NUL),
    (&[b"&*\0x"], NUL),
    (&[b"allcommands\0x"], NUL),
    (&[b"+get\0x"], NUL),
    (&[b"-get\0x"], NUL),
    (&[b"+config|get\0x"], NUL),
    (&[b"+sort|a\0x"], NUL),
    (&[b"+@read\0x"], NUL),
    (&[b"db=1\x002"], NUL),
    (&[b"+g\0et"], UNKNOWN),
    (&[b"~a\0b"], SYNTAX),
    (&[b"&a\0"], SYNTAX),
    (&[b"%R\0~a"], SYNTAX),
    (&[b"(+get\0>secret)"], NUL),
    (&[b"(+get\0", b"~secret)"], NUL),
    (&[b"(+get", b"~a\0", b")"], NUL),
    (&[b"(+get", b"~a\0secret)"], SYNTAX),
    (&[b"(+get \"\\x3esecret\"\0)"], SYNTAX),
    (&[b"(\"+get\\x00secret\")"], NUL),
    // roles
    (&[b"role=r"], Taken),
    (&[b"ROLE=r,r"], Taken),
    (&[b"role="], SYNTAX),
    (&[b"role"], SYNTAX),
    (&[b"role=,r"], SYNTAX),
    (&[b"role=r,"], SYNTAX),
    (&[b"role=r,,r"], SYNTAX),
    (&[b"role=a b"], NO_ROLE),
    (&[b"role=a'b,,"], SYNTAX),
    (&[b"role=a'b,,r"], NO_ROLE),
    (&[b"role=r\0"], NO_ROLE),
    (&[b"role=nosuch"], Stored),
    // key and channel patterns
    (
        &[
            b"~a",
            b"~",
            b"~a>b",
            b"~a'b\"c\\",
            b"~a\xff*",
            b"~(a",
            b"~a)",
        ],
        Taken,
    ),
    (
        &[b"%R~a", b"%w~a<b", b"%rW~a", b"%R", b"%RW", b"%RW~*"],
        Taken,
    ),
    (&[b"%"], SYNTAX),
    (&[b"%~a"], SYNTAX),
    (&[b"%RR~a"], SYNTAX),
    (&[b"%R>secret"], SYNTAX),
    (&[b"%RX~a"], SYNTAX),
    (&[b"~a b"], SYNTAX),
    (&[b"~a\x0b"], SYNTAX),
    (&[b"~*", b"~a"], ALL_KEYS),
    (&[b"~*", b"%x"], ALL_KEYS),
    (&[b"AllKeys", b"~a b"], ALL_KEYS),
    (&[b"~a", b"~*", b"allkeys", b"resetkeys", b"~a"], Taken),
    (&[b"~*", b"reset", b"~a"], Taken),
    (&[b"~*", b"(~a +get)"], Taken),
    (&[b"(~* ~a)"], ALL_KEYS),
    (&[b"&a>b", b"&", b"&a\xff"], Taken),
    (&[b"&a\tb"], SYNTAX),
    (&[b"&*", b"&a"], ALL_CHANNELS),
    (&[b"allchannels", b"& a"], ALL_CHANNELS),
    (&[b"&a", b"&*", b"resetchannels", b"&a"], Taken),
    (&[b"&*", b"reset", b"&a"], Taken),
    // databases
    (
        &[
            b"alldbs",
            b"resetdbs",
            b"db=1,1,0",
            b"DB= \t+3",
            b"db=-0",
            b"db=2147483647,0000000000000001",
        ],
        Taken,
    ),
    (&[b"db="], SYNTAX),
    (&[b"db=1,"], SYNTAX),
    (&[b"db=,1"], SYNTAX),
    (&[b"db=1,,2"], SYNTAX),
    (&[b"db= "], SYNTAX),
    (&[b"db=+"], SYNTAX),
    (&[b"db=+-1"], SYNTAX),
    (&[b"db=0x1"], SYNTAX),
    (&[b"db=1 ,2"], SYNTAX),
    (&[b"db=-1"], DB),
    (&[b"db=2147483648"], DB),
    (&[b"db=99999999999999999999"], DB),
    (&[b"db=-99999999999999999999"], DB),
    (&[b"db=2147483648,x"], DB),
    (&[b"db=-1,"], SYNTAX),
    (&[b"db=x,2147483648"], SYNTAX),
    (&[b"db=-1x"], SYNTAX),
    // commands and categories
    (
        &[
            b"+get",
            b"-GET",
            b"+config|get",
            b"-Config|Get",
            b"+config",
            b"+xgroup|create",
        ],
        Taken,
    ),
    (
        &[
            b"+@all",
            b"-@READ",
            b"+@pathhash",
            b"allcommands",
            b"NoCommands",
        ],
        Taken,
    ),
    (&[b"+"], UNKNOWN),
    (&[b"-"], UNKNOWN),
    (&[b"+@"], UNKNOWN),
    (&[b"+@secret"], UNKNOWN),
    (&[b"+|a"], UNKNOWN),
    (&[b"+secret"], UNKNOWN),
    (&[b"+ get"], UNKNOWN),
    (&[b"+get "], UNKNOWN),
    (&[b"+get\xff"], UNKNOWN),
    (&[b"+ring"], UNKNOWN),
    (&[b"+config|secret"], UNKNOWN),
    (&[b"-config|"], UNKNOWN),
    (&[b"-get|a"], UNKNOWN),
    (&[b"+get|a|b"], UNKNOWN),
    (&[b"+config|get|x"], SUBCOMMAND),
    (&[b"+config|get|"], SUBCOMMAND),
    (&[b"+config|"], SYNTAX),
    (&[b"+get|"], SYNTAX),
    // first arguments
    (
        &[
            b"+select|0",
            b"+sort|a\\b",
            b"+sort|a\x0bb",
            b"+debug|object",
            b"+sort|\xc3\xa9",
        ],
        Taken,
    ),
    (&[b"+sort|a b"], ARGUMENT),
    (&[b"+sort|a -sort_ro"], ARGUMENT),
    (&[b"+get|x +sort"], ARGUMENT),
    (&[b"+sort|a "], ARGUMENT),
    (&[b"+sort| "], ARGUMENT),
    (&[b"+sort|a\t"], ARGUMENT),
    (&[b"+sort|a\nb"], ARGUMENT),
    (&[b"+sort|\r"], ARGUMENT),
    (&[b"+sort|a\"b"], ARGUMENT),
    (&[b"+sort|\"a\""], ARGUMENT),
    (&[b"+sort|\"a b\""], ARGUMENT),
    (&[b"+sort|'"], ARGUMENT),
    (&[b"+sort|\xff"], ARGUMENT),
    (&[b"+sort|a\xff"], ARGUMENT),
    (&[b"(\"+sort|a b\" ~k)"], ARGUMENT),
    (&[b"(\"+sort|a\\x22\")"], ARGUMENT),
    (&[b"(\"+sort|\\xff\")"], ARGUMENT),
    // what valkey refuses later in the line comes first
    (&[b"+sort|a b", b"on\0x", b"secret"], SYNTAX),
    (&[b"(\"+sort|a b\" secret)"], SYNTAX),
    (&[b"on\0x", b"+sort|a b"], NUL),
    // selectors
    (
        &[
            b"()",
            b"( )",
            b"(+get ~k*)",
            b"(%W~a>b +get)",
            b"(~a\xc3 +get)",
            b"(~(a +get)",
        ],
        Taken,
    ),
    (&[b"(+get", b"~k*)"], Taken),
    (&[b"(+get", b"", b"~k*", b")"], Taken),
    (&[b"(~a* \"+g\"et '&x')"], Taken),
    (&[b"(\"+g\\x65t\" db=1 clearselectors)"], SYNTAX),
    (&[b"(\"+g\\x65t\" db=1)", b"clearselectors"], Taken),
    (&[b"(+sort|a))"], Taken),
    (&[b"(\"\")"], SYNTAX),
    (&[b"(on)"], SYNTAX),
    (&[b"(>secret ~x* +get)"], SYNTAX),
    (&[b"(+get \"\\x3esecret\")"], SYNTAX),
    (&[b"(+get", b"'>secret')"], SYNTAX),
    (
        &[b"(#0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef)"],
        SYNTAX,
    ),
    (&[b"(role=r)"], SYNTAX),
    (&[b"((+get))"], SYNTAX),
    (&[b"(+get) (+set)"], UNKNOWN),
    (&[b")"], SYNTAX),
    (&[b"(\"~a\\x00b\")"], SYNTAX),
    (&[b"(+get \"secret)"], QUOTE),
    (&[b"(+get 'secret)"], QUOTE),
    (&[b"(+get", b"\"secret", b")"], QUOTE),
    (&[b"(+get \"a\0b\")"], QUOTE),
    (&[b"(+get\xff)"], RAW),
    (&[b"(~a\xff* +get)"], RAW),
    (&[b"(\"~a\\x27b\" +get)"], PRINT),
    (&[b"(\"&a\\x22b\" +get)"], PRINT),
    (&[b"(\"~a\\xffb\" +get)"], PRINT),
    (&[b"(~a) +get)"], PRINT),
    (&[b"(&a) +get)"], PRINT),
    (&[b"(+get ~a))"], PRINT),
    (&[b"(+sort|a) +get)"], PRINT),
];

/// lines for ACL SETROLE
pub const ROLE: &[Case] = &[
    (
        &[
            b"",
            b"clearselectors",
            b"(+get)",
            b"~a",
            b"&b",
            b"+get",
            b"db=1",
        ],
        Taken,
    ),
    (&[b"on"], SYNTAX),
    (&[b"OFF"], SYNTAX),
    (&[b"nopass"], SYNTAX),
    (&[b"resetpass"], SYNTAX),
    (&[b"reset"], SYNTAX),
    (&[b"reset\0"], SYNTAX),
    (&[b"sanitize-payload"], SYNTAX),
    (&[b"skip-sanitize-payload"], SYNTAX),
    (&[b"resetroles"], SYNTAX),
    (&[b"role=r"], SYNTAX),
    (&[b">secret"], SYNTAX),
    (&[b"<secret"], SYNTAX),
    (
        &[b"#0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"],
        SYNTAX,
    ),
    (&[b"!x"], SYNTAX),
    (&[b"secret"], SYNTAX),
    (&[b"+sort|a b"], ARGUMENT),
    (&[b"~*\0x"], NUL),
];

/// lines with a selector that nothing closes, and the argument that opens it
pub const OPEN: &[(&[&[u8]], usize)] = &[
    (&[b"("], 0),
    (&[b"on", b"(+get", b"~k*"], 1),
    (&[b"+nosuch", b"(+get", b"\"secret"], 1),
    (&[b"(+get)", b"(a\r\nb\0c", b">secret"], 1),
];

/// the names that valkey refuses for a user, and its text
pub const USER_NAMES: &[&[u8]] = &[
    b" ",
    b"a b",
    b"a\tb",
    b"a\nb",
    b"a\x0bb",
    b"a\x0cb",
    b"a\rb",
    b"a\0b",
    b"\0",
    b"z secret",
];
pub const USER_NAME: &str = "ERR Usernames can't contain spaces or null characters";

/// the names that valkey refuses for a role, with its text
pub const ROLE_NAMES: &[(&[u8], &str)] = &[
    (b"", "ERR Role names can't be empty"),
    (
        b"a b",
        "ERR Role names can only contain printable ASCII characters",
    ),
    (
        b"a\0",
        "ERR Role names can only contain printable ASCII characters",
    ),
    (
        b"a\x7f",
        "ERR Role names can only contain printable ASCII characters",
    ),
    (
        b"a\xc3\xa9",
        "ERR Role names can only contain printable ASCII characters",
    ),
    (b"a,b c", "ERR Role names can't contain commas"),
    (
        b"a\"b",
        "ERR Role names can't contain quotes or backslashes",
    ),
    (b"a'b", "ERR Role names can't contain quotes or backslashes"),
    (
        b"a\\b",
        "ERR Role names can't contain quotes or backslashes",
    ),
];
