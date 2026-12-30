//! every library function that a body can reach, called with every kind of argument by the guard and by
//! valkey: where one of them gives a value, the other gives the same, or docs/scripts.md says why not

use std::collections::BTreeSet;

use super::script_limits::{REACHABLE, invoke, native};
use super::{Valkey, enabled};

const VALUES: [&str; 14] = [
    "nil",
    "true",
    "0",
    "1",
    "2.5",
    "-1",
    "''",
    "'abc'",
    "'2'",
    "'%a'",
    "{}",
    "{3, 1, 2}",
    "{a = 1}",
    "f",
];

/// the functions of the shared cjson module that change it for every later script of a backend
const SETTINGS: &str = "cjson.decode_invalid_numbers cjson.decode_max_depth cjson.encode_invalid_numbers \
cjson.encode_keep_buffer cjson.encode_max_depth cjson.encode_number_precision cjson.encode_sparse_array";

/// a function with another outcome than in valkey, and the words of docs/scripts.md that say so
const STATED: [Stated; 4] = [
    ("tostring", is_address, "`tostring` of a table or function"),
    ("tostring", str::is_empty, "`tostring()` returns `nil`"),
    (
        "pcall",
        str::is_empty,
        "A library function treats a missing argument as nil",
    ),
    (
        "struct.size",
        is_odd_format,
        "A format of `struct` that is no string",
    ),
];

/// the function, the form of its arguments and the words
type Stated = (&'static str, fn(&str) -> bool, &'static str);

/// a table or a function first
fn is_address(args: &str) -> bool {
    args.starts_with(['{', 'f'])
}

/// a number first, or a text that is none of the options of struct
fn is_odd_format(args: &str) -> bool {
    args.starts_with(|first: char| first.is_ascii_digit() || first == '-')
        || ["'abc'", "'2'"].iter().any(|text| args.starts_with(text))
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn library_calls_match_valkey_or_the_documents() {
    if !enabled() {
        return;
    }
    let docs = include_str!("../../../../docs/scripts.md");
    let settings: Vec<_> = SETTINGS.split_whitespace().collect();
    // values, and functions whose result does not follow from their arguments
    let skipped = "ARGV KEYS _VERSION bit cjson cmsgpack math string struct table math.pi math.huge \
                   cjson.null math.random math.randomseed";
    let skipped: BTreeSet<_> = skipped.split_whitespace().collect();
    let names = REACHABLE
        .split_whitespace()
        .filter(|name| !skipped.contains(name) && !name.contains("._"))
        .filter(|name| !settings.contains(name))
        .chain([
            "redis.sha1hex",
            "redis.error_reply",
            "redis.status_reply",
            "redis.replicate_commands",
            "redis.setresp",
            "cjson.new().encode",
            "cjson.new().decode",
        ])
        .chain(settings.iter().copied());
    let mut calls = Vec::new();
    for name in names {
        let library = name.split('.').next().unwrap();
        let third = ["string", "table", "struct", "cmsgpack", "unpack"].contains(&library);
        calls.push((name, String::new()));
        for a in VALUES {
            calls.push((name, a.to_owned()));
            for b in VALUES {
                calls.push((name, format!("{a}, {b}")));
                if third {
                    calls.push((name, format!("{a}, {b}, 2")));
                    calls.push((name, format!("{a}, {b}, {{}}")));
                }
            }
        }
    }
    let head = "local out = {}
        local function f(...) return ... end
        local function show(v, depth)
          local kind = type(v)
          if kind == 'number' then return string.format('%.14g', v) end
          if kind == 'string' then return '<' .. v .. '>' end
          if kind ~= 'table' or depth > 2 then return kind == 'boolean' and tostring(v) or kind end
          local parts = {}
          for k, item in pairs(v) do parts[#parts + 1] = show(k, 3) .. '=' .. show(item, depth + 1) end
          table.sort(parts)
          return '{' .. table.concat(parts, ' ') .. '}'
        end
        local function run(call)
          local function all(...)
            local text = {}
            for i = 1, select('#', ...) do text[i] = show((select(i, ...)), 1) end
            return table.concat(text, ' ')
          end
          out[#out + 1] = all(pcall(call))
        end ";
    // valkey changes its shared cjson module, so the guard runs on another backend
    let vks = [Valkey::start(), Valkey::start()];
    let [mut plain, mut guarded] = vks.each_ref().map(Valkey::conn);
    let mut used = BTreeSet::new();
    let (mut wrong, mut same) = (Vec::new(), 0);
    for chunk in calls.chunks(40) {
        let runs: String = chunk
            .iter()
            .map(|(name, args)| {
                format!("run(function() local a, b, c, d = {name}({args}) return a, b, c, d end) ")
            })
            .collect();
        let body = format!("{head}{runs}return out");
        let expected = native(&mut plain, &body, &[], &[]);
        let actual = invoke(&mut guarded, &body, &[], &[], "");
        for (((name, args), valkey), guard) in
            chunk.iter().zip(expected.items()).zip(actual.items())
        {
            let (valkey, guard) = (valkey.text(), guard.text());
            let failed = |text: &str| text.starts_with("false ");
            same += usize::from(valkey == guard && !failed(&valkey));
            // the text of an error can name another argument, or line 1
            if valkey == guard || (failed(&valkey) && failed(&guard)) {
                continue;
            }
            if settings.contains(name) {
                let refused =
                    "false <ERR cjson configuration is not allowed in a ValkeyRaft script>";
                assert_eq!(guard, refused, "{name}({args})");
                continue;
            }
            let stated = STATED
                .iter()
                .find(|(stated, form, _)| stated == name && form(args));
            if let Some((_, _, words)) = stated {
                used.insert(*words);
            } else {
                wrong.push(format!(
                    "{name}({args})\n  guard  {guard}\n  valkey {valkey}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    assert!(same > 2000, "{same} calls gave a value");
    for (name, _, words) in STATED {
        assert!(used.contains(words), "{name} matches valkey now: {words}");
        assert!(docs.contains(words), "docs/scripts.md: {words}");
    }
}
