use super::{BUDGET, Conn, Reply, Valkey, enabled, load_guarded};

const PATTERNS: &str = r#"
local text = 'ab-12 AB-34'
local first, last, letters, digits = text:find('(%a+)%-(%d+)', 2)
local function pack(...)
  local n = select('#', ...)
  local out = {n}
  for i = 1, n do out[i + 1] = select(i, ...) end
  return out
end
local words = string.gmatch(text, '()%f[%a](%a+)')
local at1, word1 = words()
local at2, word2 = words()
local empty = string.gmatch('ab', '')
local called, count = string.gsub(text, '(%a+)%-(%d+)', function(word, number)
  if word == 'ab' then return number .. word end
  return false
end)
local mapped, mapped_count = string.gsub(text, '()%a+', {[1] = 'M'})
local escaped, escaped_count = string.gsub(text, '(%a+)%-(%d+)', '%2:%1:%0:%%', 1)
return {
  {first, last, letters, digits},
  pack(string.find('abc', '', 10)),
  pack(string.find('a+b', '+', -2, true)),
  pack(string.find('a\000+b', '\000+', 1)),
  pack(string.find('ab\255cd', 'b\255c', 1, true)),
  pack(string.match('ab\000cd', '(.%z.)')),
  pack(string.match('word:word', '(%a+):%1$')),
  pack(string.match('[_[x]]', '%b[]')),
  pack(string.match('a123b4b', 'a.-b')),
  pack(string.match('baaa', '^a*()$', 2)),
  pack(string.match(123, 23)),
  {at1, word1, at2, word2, select('#', words())},
  {empty(), empty(), empty(), select('#', empty())},
  pack(string.gmatch('x^ab', '^%a+')()),
  {called, count, mapped, mapped_count, escaped, escaped_count},
  pack(string.gsub('xy', '', '.', 2)),
  pack(string.gsub('abc', 'a', 12)),
  pack(string.gsub('a', 'a', 'x%')),
  pack(string.gsub('abc', '(%a+', 'x')),
  pack(string.gsub('a', 'a', 'x', 0)),
}
"#;

fn guarded(c: &mut Conn, sha: &str, id: &[u8], text: &str, entry: &str) -> Reply {
    c.call(&[
        b"EVALSHA".as_slice(),
        sha.as_bytes(),
        b"0",
        text.as_bytes(),
        b"0",
        b"42",
        b"1000",
        entry.as_bytes(),
        b"1",
        id,
    ])
}

fn account(c: &mut Conn, work: u64, memory: u64) {
    assert_eq!(c.call(&["SELECT", "16"]), Reply::Status("OK".into()));
    let response = c.call(&[
        "HSET",
        BUDGET,
        "entry",
        "pattern",
        "work",
        &work.to_string(),
        "memory",
        &memory.to_string(),
        "stopped",
        "0",
    ]);
    assert!(matches!(response, Reply::Int(_)), "{response:?}");
    assert_eq!(c.call(&["SELECT", "0"]), Reply::Status("OK".into()));
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn byte_patterns_match_stock_and_share_the_script_budget() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut c = vk.conn();
    let (id, sha) = load_guarded(&mut c, PATTERNS);
    let expected = c.call(&["EVAL_RO", PATTERNS, "0"]);
    assert!(matches!(expected, Reply::Array(Some(_))), "{expected:?}");
    assert_eq!(guarded(&mut c, &sha, &id, "", ""), expected);

    let (id, sha) = load_guarded(
        &mut c,
        "local ok, at = pcall(string.match, ARGV[1], '^%a+()$'); assert(ok); return at",
    );
    let (work, memory) = (8192, 65_536);
    account(&mut c, work, memory);
    assert_eq!(guarded(&mut c, &sha, &id, "ab", "pattern"), Reply::Int(3));
    assert_eq!(c.call(&["SELECT", "16"]), Reply::Status("OK".into()));
    let remaining = |c: &mut Conn, field| {
        c.call(&["HGET", BUDGET, field])
            .text()
            .parse::<u64>()
            .unwrap()
    };
    let used_work = work - remaining(&mut c, "work");
    let used_memory = memory - remaining(&mut c, "memory");
    assert!(used_work > 0 && used_memory > 0);
    assert_eq!(c.call(&["SELECT", "0"]), Reply::Status("OK".into()));

    let stopped = Reply::Error("ERR ValkeyRaft script budget exceeded".into());
    for (work, memory, text) in [(used_work, memory, "abcdef"), (work, used_memory - 1, "ab")] {
        account(&mut c, work, memory);
        assert_eq!(guarded(&mut c, &sha, &id, text, "pattern"), stopped);
        assert_eq!(guarded(&mut c, &sha, &id, "", "pattern"), stopped);
    }
}
