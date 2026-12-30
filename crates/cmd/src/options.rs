use bytes::Bytes;
use valkeyraft_proto::CLIENT_DBS;

use crate::block::{GROUP, NOACK, multi_pop_direction};
use crate::normalize::{self, ParsedTtl};
use crate::{Reject, SYNTAX, eq, int_db, invalid, invalid_argument, parse_i64, quoted};

pub(crate) enum Options {
    None,
    DestinationDb(Option<i64>),
    Geo(Option<usize>),
    Sort(SortOptions),
    Xread {
        block: bool,
        streams: usize,
    },
    Stream(Vec<Bytes>, Option<usize>),
    Ttl(ParsedTtl),
    Restore {
        absolute: bool,
    },
    Flush {
        valid: bool,
    },
    Expire,
    /// the direction words and COUNT of a blocking pop
    Pop,
}

impl Options {
    pub(crate) fn parse(name: &str, argv: &[Bytes]) -> Result<Self, Reject> {
        Ok(match name {
            "copy" => copy_options(argv)?,
            "move" => {
                if argv.len() > 4 || argv.len() == 4 && !eq(word(&argv[3])?, "replace") {
                    return Err(invalid_argument(SYNTAX));
                }
                Self::DestinationDb(int_db(&argv[2]))
            }
            "sort" | "sort_ro" => {
                let opts = sort_options(argv, name == "sort");
                if let Some(error) = opts.error {
                    return Err(error);
                }
                Self::Sort(opts)
            }
            "georadius" | "georadius_ro" => Self::Geo(geo_store(argv, 6, name == "georadius")?),
            "georadiusbymember" | "georadiusbymember_ro" => {
                Self::Geo(geo_store(argv, 5, name == "georadiusbymember")?)
            }
            "xread" => xread_options(argv)?,
            "blmove" => {
                word(&argv[3])?;
                word(&argv[4])?;
                Self::Pop
            }
            "blmpop" | "bzmpop" => {
                multi_pop_words(argv)?;
                Self::Pop
            }
            "xadd" | "xtrim" => {
                let (args, star) = normalize::stream_args(argv, name == "xadd")?;
                Self::Stream(args, star)
            }
            "set" | "getex" | "increx" | "msetex" => Self::Ttl(normalize::parse_ttl(name, argv)?),
            "restore" => Self::Restore {
                absolute: restore_absolute(argv)?,
            },
            "expire" | "pexpire" | "expireat" | "pexpireat" => {
                expire_options(argv)?;
                Self::Expire
            }
            "flushall" | "flushdb" => {
                let valid = match argv {
                    [_] => true,
                    [_, arg] => {
                        let arg = word(arg)?;
                        eq(arg, "async") || eq(arg, "sync")
                    }
                    _ => false,
                };
                if name == "flushall" && !valid {
                    return Err(invalid_argument(SYNTAX));
                }
                Self::Flush { valid }
            }
            _ => Self::None,
        })
    }
}

fn expire_options(argv: &[Bytes]) -> Result<(), Reject> {
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for arg in &argv[3..] {
        let arg = word(arg)?;
        let flag = if eq(arg, "nx") {
            &mut nx
        } else if eq(arg, "xx") {
            &mut xx
        } else if eq(arg, "gt") {
            &mut gt
        } else if eq(arg, "lt") {
            &mut lt
        } else {
            return Err(invalid_argument(format!(
                "ERR Unsupported option {}",
                quoted(arg, usize::MAX)
            )));
        };
        *flag = true;
    }
    if nx && (xx || gt || lt) {
        return Err(invalid_argument(
            "ERR NX and XX, GT or LT options at the same time are not compatible",
        ));
    }
    if gt && lt {
        return Err(invalid_argument(
            "ERR GT and LT options at the same time are not compatible",
        ));
    }
    Ok(())
}

// valkey interprets these positions as C strings. keep data operands out of this check.
pub(crate) fn word(arg: &[u8]) -> Result<&[u8], Reject> {
    if arg.contains(&0) {
        Err(invalid(SYNTAX.into()))
    } else {
        Ok(arg)
    }
}

/// what valkey reads of an argument that it takes as a C string
pub(crate) fn c_string(arg: &[u8]) -> &[u8] {
    arg.split(|&b| b == 0).next().unwrap_or_default()
}

fn copy_options(argv: &[Bytes]) -> Result<Options, Reject> {
    let mut options = argv[3..].iter();
    let mut db = None;
    while let Some(option) = options.next() {
        let option = word(option)?;
        if eq(option, "replace") {
            continue;
        }
        if !eq(option, "db") {
            return Err(invalid_argument(SYNTAX));
        }
        let value = options.next().ok_or_else(|| invalid_argument(SYNTAX))?;
        let Some(value) = int_db(value).filter(|&n| n >= 0) else {
            // leave valkey's numeric and negative-db errors to the backend.
            return Ok(Options::None);
        };
        if value >= i64::from(CLIENT_DBS) {
            return Ok(Options::DestinationDb(Some(value)));
        }
        db = Some(value);
    }
    Ok(Options::DestinationDb(db))
}

#[derive(Default)]
pub(crate) struct SortOptions {
    pub(crate) store: Option<usize>,
    /// STORE keeps the order of weights that ALPHA compares without a tie break (sort.c)
    pub(crate) undefined_order: bool,
    pub(crate) denial: Option<&'static str>,
    error: Option<Reject>,
}

pub(crate) fn sort_options(argv: &[Bytes], writable: bool) -> SortOptions {
    let mut out = SortOptions::default();
    let (mut alpha, mut pattern, mut nosort) = (false, false, false);
    let mut i = 2;
    while i < argv.len() {
        let left = argv.len() - i - 1;
        let option = match word(&argv[i]) {
            Ok(option) => option,
            Err(error) => {
                out.error = Some(error);
                break;
            }
        };
        if eq(option, "asc") || eq(option, "desc") || eq(option, "alpha") {
            alpha |= eq(option, "alpha");
            i += 1;
        } else if eq(option, "limit") && left >= 2 {
            if parse_i64(&argv[i + 1]).is_none() || parse_i64(&argv[i + 2]).is_none() {
                // valkey stops here. a preceding BY/GET can still be denied by ACL.
                return out;
            }
            i += 3;
        } else if writable && eq(option, "store") && left >= 1 {
            out.store = Some(i + 1);
            i += 2;
        } else if eq(option, "by") && left >= 1 {
            // valkey uses strchr to decide whether an opaque BY operand is a pattern.
            let has_pattern = c_string(&argv[i + 1]).contains(&b'*');
            pattern |= has_pattern;
            nosort |= !has_pattern;
            if has_pattern {
                out.denial.get_or_insert(
                    "ERR BY option of SORT denied due to insufficient ACL permissions.",
                );
            }
            i += 2;
        } else if eq(option, "get") && left >= 1 {
            out.denial.get_or_insert(
                "ERR GET option of SORT denied due to insufficient ACL permissions.",
            );
            i += 2;
        } else {
            out.error = Some(invalid_argument(SYNTAX));
            break;
        }
    }
    // one BY without a pattern, in any position, keeps valkey from reading weights
    out.undefined_order = out.store.is_some() && alpha && pattern && !nosort;
    out
}

fn geo_store(argv: &[Bytes], start: usize, writable: bool) -> Result<Option<usize>, Reject> {
    word(&argv[start - 1])?; // distance unit
    let mut store = None;
    let mut i = start;
    while i < argv.len() {
        let option = word(&argv[i])?;
        if writable && (eq(option, "store") || eq(option, "storedist")) && i + 1 < argv.len() {
            store = Some(i + 1);
            i += 2;
        } else if eq(option, "count") && i + 1 < argv.len() {
            i += 2;
        } else if ["withdist", "withhash", "withcoord", "any", "asc", "desc"]
            .iter()
            .any(|name| eq(option, name))
        {
            i += 1;
        } else {
            return Err(invalid_argument(SYNTAX));
        }
    }
    Ok(store)
}

fn xread_options(argv: &[Bytes]) -> Result<Options, Reject> {
    let mut i = 1;
    let mut block = false;
    let error = loop {
        let Some(option) = argv.get(i) else {
            break SYNTAX;
        };
        let option = word(option)?;
        let more = argv.len() - i - 1;
        if (eq(option, "block") || eq(option, "count")) && more >= 1 {
            block |= eq(option, "block");
            i += 2;
        } else if eq(option, "streams") && more >= 1 {
            let streams = i + 1;
            // a waiter resolves `$` once, at its arrival. other ids stay operands of the backend
            if block {
                for id in &argv[streams + more / 2..] {
                    if c_string(id) == b"$" {
                        word(id)?;
                    }
                }
            }
            return Ok(Options::Xread { block, streams });
        } else if eq(option, "group") && more >= 2 {
            break GROUP;
        } else if eq(option, "noack") {
            break NOACK;
        } else {
            break SYNTAX;
        }
    };
    if block {
        // [crate::blocking] reports the error, after that of a timeout parsed before it
        return Ok(Options::Xread {
            block,
            streams: argv.len(),
        });
    }
    Err(invalid_argument(error))
}

/// the direction and COUNT of BLMPOP and BZMPOP, which follow the keys; other errors of their
/// arguments are [crate::blocking]'s to report
fn multi_pop_words(argv: &[Bytes]) -> Result<(), Reject> {
    let Ok(direction) = multi_pop_direction(argv) else {
        return Ok(());
    };
    word(&argv[direction])?;
    let mut i = direction + 1;
    while i < argv.len() && eq(word(&argv[i])?, "count") {
        i += 2;
    }
    Ok(())
}

fn restore_absolute(argv: &[Bytes]) -> Result<bool, Reject> {
    let mut absolute = false;
    let mut i = 4;
    while i < argv.len() {
        let option = word(&argv[i])?;
        if eq(option, "absttl") || eq(option, "replace") {
            absolute |= eq(option, "absttl");
            i += 1;
        } else if (eq(option, "idletime") || eq(option, "freq")) && i + 1 < argv.len() {
            i += 2;
        } else {
            return Err(invalid_argument(SYNTAX));
        }
    }
    Ok(absolute)
}
