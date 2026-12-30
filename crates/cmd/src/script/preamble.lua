-- the origin prepares a function factory before ordering the record. the wrapper binds its
-- shadowed names and runs the factory under the budget selected by the private ARGV trailer.
-- the guard is one expression, called with the identity and the factory (Code::wrapper). it binds no
-- name around the factory: a body that could name the entry function would get the charging functions
return (function()
local R, type, error, select, unpack, tonumber, ipairs, pairs = redis, type, error, select, unpack, tonumber, ipairs, pairs
local floor, min, lower, format, match, byte, sort = math.floor, math.min, string.lower, string.format, string.match, string.byte, table.sort
local call, pcall_ = R.call, R.pcall
local rawget, rawequal, xpcall, char, concat, mp_pack = rawget, rawequal, xpcall, string.char, table.concat, cmsgpack.pack
__STATE__
local S = __SPECS__
local WR = __WRITES__
local function fail(raise, msg)
  if raise then error({err = msg}) end
  return {err = msg}
end
-- B3: the first backend reply with an infrastructure error code (the applier's set) is a
-- fault, and the script's reply carries it, also when the script handles it; an error the script
-- makes itself with such a code becomes ERR with its text, so the applier never takes it for a fault.
-- every call into the backend goes through back. fault keeps the text of the first such reply, a
-- string the script cannot change, while the script gets the error table
local INFRA = __INFRA__
local fault
local function infra(e)
  if type(e) ~= 'string' then return end
  -- valkey copies the Lua error as a C string and sanitizes line breaks for RESP
  local msg = match(e, '^[^%z]*')
  return INFRA[match(msg, '^[\r\n]*%-?([^ \t\n\r\v\f]*)')]
end
local function native_call(raise, ...)
  local r = pcall_(...)
  if type(r) == 'table' and r.err then
    if not fault then
      if infra(r.err) then
        fault = r.err
      else
        -- valkey's Lua engine gives an ACL refusal its own ERR prefix
        local acl = match(r.err, '^ERR (ACL failure in script: .*)')
        if acl then fault = 'NOPERM ' .. acl end
      end
    end
    if raise then error(r) end
  end
  return r
end
local function back(raise, ...)
  charge(8, 128)
  return native_call(raise, ...)
end
-- valkey's string2ll; beyond 18 digits the value is out of every range used here
local function int(s)
  if s == '0' then return 0 end
  if #s < 20 and match(s, '^%-?[1-9]%d*$') then return tonumber(s) end
end
-- redis.call accepts strings and numbers; numbers are formatted once, so the declared-key check
-- and the backend see the same bytes
local function str(v)
  local t = type(v)
  if t == 'string' then return v end
  if t == 'number' then
    charge(32, 256)
    return back(true, 'ECHO', v)
  end
end
-- valkey's getKeysUsingKeySpecs over a (a[1] is the command name), as keys_of in lib.rs. a port from
-- db.c of 9.2.2 (BSD-3-Clause, LICENSE-VALKEY)
local function keys_of(a, spec)
  local out, argc = {}, #a
  if type(spec) == 'number' then
    if spec > 0 and spec < argc then out[1] = a[spec + 1] end
    return out
  end
  for _, s in ipairs(spec) do
    local first, last, step = s[1], nil, s[4]
    if s[2] == 'r' then
      if s[3] >= 0 then
        last = first + s[3]
      else
        last = argc + s[3]
      end
    else
      local nk = a[first + s[3] + 1] and int(a[first + s[3] + 1])
      if nk and nk >= 0 then
        first, step = first + s[4], s[5]
        last = first + (min(nk, argc) - 1) * step
      else
        first = nil
      end
    end
    if first then
      local i = first
      while i <= last and i < argc do
        out[#out + 1] = a[i + 1]
        i = i + step
      end
    end
  end
  return out
end
local function set_of(...)
  local t = {}
  for _, v in ipairs({...}) do t[v] = true end
  return t
end
local function replace(a, out)
  for k = #a, 1, -1 do a[k] = nil end
  for k = 1, #out do a[k] = out[k] end
end
-- p > q for decimal texts without leading zeros
local function gt(p, q)
  if #p ~= #q then return #p > #q end
  return p > q
end
-- p + q for decimal texts without leading zeros, exact beyond 2^53
local function add(p, q)
  local out, carry, i, j = {}, 0, #p, #q
  while i > 0 or j > 0 or carry > 0 do
    local d = carry
    if i > 0 then d = d + byte(p, i) - 48 end
    if j > 0 then d = d + byte(q, j) - 48 end
    out[#out + 1] = char(48 + d % 10)
    carry = floor(d / 10)
    i, j = i - 1, j - 1
  end
  return string.reverse(concat(out))
end
-- valkey's string2ll: the sign ('' or '-') and the digits of a 64-bit integer text, or nil
local function ll(s)
  if s == '0' then return '', '0' end
  local sign, d = match(s, '^(%-?)([1-9]%d*)$')
  if not d or #d > 19 then return end
  if #d == 19 and gt(d, sign == '' and '9223372036854775807' or '9223372036854775808') then return end
  return sign, d
end
local LLMAX, T = '9223372036854775807', format('%d', ts)
-- only use this at positions interpreted as words, never at binary operand positions
local function word(s)
  if not match(s, '%z') then return lower(s) end
end
local SYNTAX = 'ERR syntax error'
-- a relative ttl s (unit 1000: seconds) as the deadline ts_ms + s * unit, with the checks of valkey
-- (getExpireMillisecondsOrReply for the set family, positive; expireGenericCommand otherwise) and
-- without its clock. nil when valkey refuses s, with true when it refuses s whatever its clock (the
-- command can go on with s, valkey fails it alike), false when only its clock decides (the caller
-- puts a value every clock refuses in its place)
local function relative(s, unit, positive)
  local sign, d = ll(s)
  if not sign or (positive and (sign == '-' or d == '0')) then return nil, true end
  if unit == 1000 and gt(d, '9223372036854775') then return nil, true end
  if unit == 1000 and d ~= '0' then d = d .. '000' end
  if sign == '-' then
    -- valkey makes a deadline before the epoch 0
    if gt(d, T) then return '0' end
    return format('%d', ts - tonumber(d))
  end
  d = add(d, T)
  if gt(d, LLMAX) then return nil, false end
  return d
end
-- valkey's parseExtendedCommandArgumentsOrReply (server.c) over a[j..] for SET ('set'), GETEX
-- ('get'), MSETEX ('mset') and INCREX ('increx'): the positions of its EX and PX tokens and of the
-- expire option that applies (the last one), or nil on its syntax error. a port from 9.2.2
-- (BSD-3-Clause, LICENSE-VALKEY)
local TIMED = set_of('ex', 'px', 'exat', 'pxat')
local function parse(a, kind, j)
  local f, rel, at, n = {}, {}, nil, #a
  local incr = kind == 'increx'
  while j <= n do
    local o, more, take = word(a[j]), j < n, false
    local timed = f.ex or f.px or f.exat or f.pxat
    if (o == 'nx' or o == 'xx') and kind ~= 'get' and not (f.ifeq or f.ifne)
      and not f[o == 'nx' and 'xx' or 'nx'] and not (incr and f[o]) then
      f[o] = true
    elseif (o == 'ifeq' or o == 'ifne') and kind == 'set' and more
      and not (f.nx or f.xx or f.ifeq or f.ifne) then
      f[o], take = true, true
    elseif o == 'get' and kind == 'set' then
      f.get = true
    elseif o == 'keepttl' and (kind == 'set' or kind == 'mset') and not f.persist and not timed then
      f.keepttl = true
    elseif o == 'persist' and (kind == 'get' or incr) and not timed and not f.keepttl and not f.enx
      and not (incr and f.persist) then
      f.persist = true
    elseif TIMED[o] and more and not f.keepttl and not f.persist and not (incr and f[o]) then
      for k in pairs(TIMED) do
        if k ~= o and f[k] then return end
      end
      f[o], take, at = true, true, j
      if o == 'ex' or o == 'px' then rel[#rel + 1] = j end
    elseif incr and (o == 'byint' or o == 'byfloat') and more and not f.byint and not f.byfloat then
      f[o], take = true, true
    elseif incr and (o == 'lbound' or o == 'ubound') and more and not f[o] then
      f[o], take = true, true
    elseif incr and o == 'saturate' and not f.saturate then
      f.saturate = true
    elseif incr and o == 'enx' and not f.persist and not f.enx then
      f.enx = true
    else
      return
    end
    j = j + 1
    if take then j = j + 1 end
  end
  return rel, at
end
-- SET, GETEX, MSETEX and INCREX from option a[j]: the EX or PX that applies becomes PXAT <deadline>
-- at the end, every EX and PX token dropped (each is a syntax error next to PXAT). valkey checks
-- the options first and the ttl right after (INCREX its increment and bounds between), so a parse
-- error is valkey's syntax error here, and a ttl it refuses goes on as one it refuses alike
local function timed(a, kind, j)
  local rel, at = parse(a, kind, j)
  if not rel then return 'ERR syntax error' end
  if #rel == 0 then return end
  local unit = 1
  if word(a[at]) == 'ex' then unit = 1000 end
  local d, fixed = relative(a[at + 1], unit, true)
  if not d then
    if not fixed then a[at + 1] = '0' end
    return
  end
  local out, skip = {}, {}
  for _, k in ipairs(rel) do skip[k], skip[k + 1] = true, true end
  for k = 1, #a do
    if not skip[k] then out[#out + 1] = a[k] end
  end
  out[#out + 1], out[#out + 2] = 'PXAT', d
  replace(a, out)
end
-- XADD/XTRIM trimming as stream_args in normalize.rs: '~' becomes '=', LIMIT is dropped; also
-- returns the position of a '*' id of XADD. a port of streamParseAddOrTrimArgsOrReply (t_stream.c) of
-- valkey 9.2.2 (BSD-3-Clause, LICENSE-VALKEY)
local function stream(a, xadd)
  charge(3 * #a, 256 + 96 * #a)
  local out, trim, threshold, approx, limits, star = {a[1], a[2]}, nil, nil, false, {}, nil
  local i, n = 3, #a
  while i <= n do
    local more, t = n - i, a[i]
    local o = word(t)
    if not o then return nil, SYNTAX end
    if xadd and t == '*' then
      star = #out + 1
      break
    end
    if (o == 'maxlen' or o == 'minid') and more >= 1 then
      if trim then return nil, 'ERR syntax error, MAXLEN and MINID options at the same time are not compatible' end
      trim = o
      out[#out + 1] = t
      local op = word(a[i + 1])
      if not op then return nil, SYNTAX end
      if more >= 2 and (op == '~' or op == '=') then
        approx = op == '~'
        out[#out + 1] = '='
        i = i + 1
      end
      if o == 'minid' and not word(a[i + 1]) then return nil, SYNTAX end
      threshold = a[i + 1]
      out[#out + 1] = a[i + 1]
      i = i + 2
    elseif o == 'limit' and more >= 1 then
      local sign = ll(a[i + 1])
      if not sign then return nil, 'ERR value is not an integer or out of range' end
      if sign == '-' then return nil, 'ERR The LIMIT argument must be >= 0.' end
      limits[#limits + 1] = #out + 1
      out[#out + 1] = t
      out[#out + 1] = a[i + 1]
      i = i + 2
    elseif xadd and o == 'nomkstream' then
      out[#out + 1] = t
      i = i + 1
    elseif xadd then
      -- only an explicit millisecond ID can end the option list here
      if not match(t, '^%s*%+?%d') then return nil, 'ERR Invalid stream ID specified as stream command argument' end
      break
    else
      return nil, SYNTAX
    end
  end
  for j = i, n do out[#out + 1] = a[j] end
  if approx then
    local target, limit = 1, 1
    for k = 1, #out do
      if limits[limit] == k then
        limit = limit + 1
      elseif limits[limit - 1] ~= k - 1 then
        out[target], target = out[k], target + 1
      end
    end
    for k = target, #out do out[k] = nil end
    if star then star = star - 2 * #limits end
  end
  return out, star, trim, threshold
end
-- argument rewrites before the call; a returned string is the error
local before = {}
-- EXPIRE/PEXPIRE key ttl [NX|XX|GT|LT ..] -> PEXPIREAT key deadline [..]. valkey checks the options
-- before the ttl, including for absolute deadlines
local EXPIRE_OPTS = set_of('nx', 'xx', 'gt', 'lt')
local function expire(unit)
  return function(a)
    if #a < 3 then return end
    local o = {}
    for i = 4, #a do
      local w = word(a[i])
      if not w then return SYNTAX end
      if not EXPIRE_OPTS[w] then return 'ERR Unsupported option ' .. a[i] end
      o[w] = true
    end
    if o.nx and (o.xx or o.gt or o.lt) then return 'ERR NX and XX, GT or LT options at the same time are not compatible' end
    if o.gt and o.lt then return 'ERR GT and LT options at the same time are not compatible' end
    if not unit then return end
    local d, fixed = relative(a[3], unit, false)
    if d then
      a[1], a[3] = 'PEXPIREAT', d
    elseif not fixed then
      a[3] = LLMAX
    end
  end
end
before.expire, before.pexpire = expire(1000), expire(1)
before.expireat = expire()
before.pexpireat = before.expireat
-- valkey defines a range by member for equal scores only. over others ZLEXCOUNT and a reverse read of
-- the same range do not agree. so the scores at both ends are compared first, before the guard
-- counts or reads anything of the range: returns the error
local settle_native
local lexical = {}
do
  local function endpoint(key, rank)
    local reserved = 2 * 448 + 256 + 128 * 4
    charge(32, reserved)
    local reply = back(false, 'ZRANGE', key, rank, rank, 'WITHSCORES')
    settle_native(reply, reserved)
    return reply[2]
  end
  local function equal_scores(a, key)
    if not a[key + 2] then return end
    local first = endpoint(a[key], 0)
    if first and first ~= endpoint(a[key], -1) then
      return 'ERR lexicographic range requires equal scores in a ValkeyRaft script'
    end
  end
  local function zrange_mode(a, key)
    local i, lex = key + 3, false
    while i <= #a do
      local option = word(a[i])
      if not option then return SYNTAX end
      if option == 'bylex' then lex = true end
      if option == 'limit' then i = i + 2 end
      i = i + 1
    end
    if lex then return equal_scores(a, key) end
  end
  for _, name in ipairs({'zlexcount', 'zrangebylex', 'zrevrangebylex', 'zremrangebylex'}) do
    lexical[name] = function(a) return equal_scores(a, 2) end
  end
  lexical.zrange = function(a) return zrange_mode(a, 2) end
  lexical.zrangestore = function(a) return zrange_mode(a, 3) end
end
before.geoadd = function(a)
  for i = 3, #a do
    local option = word(a[i])
    if not option then return SYNTAX end
    if option ~= 'nx' and option ~= 'xx' and option ~= 'ch' then return end
  end
end
before.pfcount = function(a)
  -- the single-key path writes the cached count into the string, even on a local read
  if #a == 2 then a[3] = a[2] end
end
before.set = function(a)
  if #a >= 3 then return timed(a, 'set', 4) end
end
before.getex = function(a)
  if #a >= 2 then return timed(a, 'get', 3) end
end
before.delex = function(a)
  for i = 3, #a, 2 do
    if not word(a[i]) then return SYNTAX end
  end
end
before.increx = function(a)
  if #a >= 2 then return timed(a, 'increx', 3) end
end
-- MSETEX numkeys key value [key value ..] [options]: numkeys in 1..INT_MAX, then the options
before.msetex = function(a)
  if #a < 4 then return end
  local sign, d = ll(a[2])
  if sign ~= '' or d == '0' or gt(d, '2147483647') then
    return 'ERR invalid numkeys value or out of range'
  end
  local from = 2 * tonumber(d) + 3
  if from > #a + 1 then return 'ERR syntax error' end
  return timed(a, 'mset', from)
end
local function setex(unit)
  return function(a)
    if #a ~= 4 then return end
    local d, fixed = relative(a[3], unit, true)
    if d then
      replace(a, {'SET', a[2], a[4], 'PXAT', d})
    elseif not fixed then
      a[3] = '0'
    end
  end
end
before.setex, before.psetex = setex(1000), setex(1)
-- RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME s] [FREQ f]: a relative ttl > 0 becomes an
-- ABSTTL deadline. valkey checks the options, then BUSYKEY, then the ttl; when the options do not
-- parse as valkey parses them, or the deadline is out of range, the ttl becomes one every clock
-- refuses, so valkey's own error is the reply
local function restore_opts(a)
  local i, absttl, idle, freq = 5, false, false, false
  while i <= #a do
    local o, more = word(a[i]), i < #a
    if not o then
      return nil, nil, SYNTAX
    elseif o == 'absttl' then
      absttl = true
    elseif o == 'idletime' and more and not freq then
      local sign = ll(a[i + 1])
      if sign ~= '' then return end
      idle, i = true, i + 1
    elseif o == 'freq' and more and not idle then
      local sign, d = ll(a[i + 1])
      if sign ~= '' or gt(d, '255') then return end
      freq, i = true, i + 1
    elseif o ~= 'replace' then
      return nil, nil, SYNTAX
    end
    i = i + 1
  end
  return true, absttl
end
before.restore = function(a)
  if #a < 4 then return end
  local parsed, absttl, err = restore_opts(a)
  if err then return err end
  local sign, d = ll(a[3])
  if sign ~= '' or d == '0' then return end
  if absttl then return end
  d = add(d, T)
  if not parsed or gt(d, LLMAX) then
    a[3] = LLMAX
    return
  end
  a[3], a[#a + 1] = d, 'ABSTTL'
end
local refused = "' with these arguments is not allowed in a ValkeyRaft script"
-- the database rule: an entry records one db, its declared keys and the touches the origin fills,
-- which WATCH certification (B1) and the reaps (A10) rely on, so a script reaches no other db and
-- no whole db. SELECT of the entry's own db is a no-op. true: answer +OK; a string: the error
local DBWIDE = set_of('move', 'swapdb', 'flushdb', 'flushall')
local function db_rule(name, a)
  if name == 'select' then
    if #a == 2 and int(a[2]) == db then return true end
    return 'ERR a ValkeyRaft script may only SELECT the database it runs in'
  end
  if DBWIDE[name] then
    return "ERR '" .. name .. refused
  end
end
-- grammar for commands whose option positions govern their database, keys, or reply
local positional = {}
positional.copy = function(a)
  for i = 4, #a do
    local o = word(a[i])
    if o == 'db' then return "ERR 'copy" .. refused end
    if o ~= 'replace' then return SYNTAX end
  end
end
local SORT_W = set_of('by', 'get')
local function sort_args(a, name)
  local i, destination = 3, nil
  while i <= #a do
    local o = word(a[i])
    if SORT_W[o] then return "ERR '" .. name .. refused end
    if o == 'limit' and i + 2 <= #a then
      i = i + 3
    elseif o == 'store' and name == 'sort' and a[i + 1] then
      destination, i = a[i + 1], i + 2
    elseif o == 'asc' or o == 'desc' or o == 'alpha' then
      i = i + 1
    else
      return SYNTAX
    end
  end
  return nil, {a[2], destination}
end
positional.sort, positional.sort_ro = sort_args, sort_args
positional.xread = function(a)
  local i = 2
  while i <= #a do
    local o = word(a[i])
    if o == 'streams' then
      local remaining = #a - i
      if remaining < 2 or remaining % 2 ~= 0 then return SYNTAX end
      local keys = {}
      for j = i + 1, i + remaining / 2 do keys[#keys + 1] = a[j] end
      for j = i + remaining / 2 + 1, #a do if not word(a[j]) then return SYNTAX end end
      return nil, keys
    end
    if o == 'block' then return "ERR 'xread" .. refused end
    if o ~= 'count' or i == #a then return SYNTAX end
    if not ll(a[i + 1]) then return 'ERR value is not an integer or out of range' end
    i = i + 2
  end
  return SYNTAX
end
local RADIUS_FLAGS = set_of('withdist', 'withhash', 'withcoord', 'any', 'asc', 'desc')
local function radius(from, store)
  return function(a)
    if a[from - 1] and not word(a[from - 1]) then return SYNTAX end
    local i, dest = from, nil
    while i <= #a do
      local o = word(a[i])
      if o == 'count' and i < #a then
        i = i + 2
      elseif store and (o == 'store' or o == 'storedist') and i < #a then
        dest, i = a[i + 1], i + 2
      elseif RADIUS_FLAGS[o] then
        i = i + 1
      else
        return SYNTAX
      end
    end
    return nil, {a[2], dest}
  end
end
positional.georadius, positional.georadius_ro = radius(7, true), radius(7, false)
positional.georadiusbymember, positional.georadiusbymember_ro = radius(6, true), radius(6, false)
positional.xpending = function(a)
  if #a > 3 then return "ERR 'xpending" .. refused end
end
-- answered from ts_ms instead of the backend clock; nil leaves the call to valkey (arity errors)
local answer = {}
answer.time = function(a)
  if #a == 1 then return {format('%d', floor(ts / 1000)), format('%d', (ts % 1000) * 1000)} end
end
local function ttl(ms)
  return function(a)
    if #a ~= 2 then return end
    local t = back(true, 'PEXPIRETIME', a[2])
    if t < 0 then return t end
    local left = t - ts
    if left < 0 then left = 0 end
    if ms then return left end
    return floor((left + 500) / 1000)
  end
end
answer.ttl, answer.pttl = ttl(false), ttl(true)
-- bytewise order, independent of the locale
local function less(p, q)
  for i = 1, min(#p, #q) do
    local c, d = byte(p, i), byte(q, i)
    if c ~= d then return c < d end
  end
  return #p < #q
end
-- charge a fixed upper bound so physical iteration order cannot change this budget
local function doublings(n)
  local width, passes = 1, 0
  while width < n do width, passes = width * 2, passes + 1 end
  return passes
end
local function order_values(values, compare, compare_cost)
  local n, width, passes = #values, 1, doublings(#values)
  if passes == 0 then return end
  charge(n * passes * (1 + floor(compare_cost / 16)), n * 64 + 128)
  local scratch = {}
  width = 1
  while width < n do
    for first = 1, n, width * 2 do
      local middle = min(first + width, n + 1)
      local last = min(first + width * 2, n + 1)
      local left, right = first, middle
      for at = first, last - 1 do
        if right == last or (left < middle and not compare(values[right], values[left])) then
          scratch[at], left = values[left], left + 1
        else
          scratch[at], right = values[right], right + 1
        end
      end
    end
    for i = 1, n do values[i] = scratch[i] end
    width = width * 2
  end
end
local function ok(r)
  return type(r) == 'table' and not r.err
end
-- reply rewrites after the call: replies in set or hash order become sorted, PUBLISH answers 0. a
-- hash is sorted whatever its encoding: a listpack keeps the order of the writes that made it,
-- which a hash restored from a dump or loaded from disk does not share (docs/decisions.md B3)
local after = {}
local function sorted(r)
  if ok(r) then
    local longest = 0
    for i = 1, #r do longest = math.max(longest, #r[i]) end
    order_values(r, less, longest)
  end
  return r
end
after.smembers, after.sinter, after.sunion, after.sdiff = sorted, sorted, sorted, sorted
-- HVALS and HGETALL share the same budget and field order over one native HGETALL reply
before.hvals = function(a)
  if #a == 2 then a[1] = 'HGETALL' end
end
local function fields(r, values_only)
  if not ok(r) or #r < 2 then return r end
  local pairs_, out = {}, {}
  local longest = 0
  charge(#r * 2 + 1, #r * 128 + 256)
  for i = 1, #r, 2 do
    longest = math.max(longest, #r[i])
    pairs_[#pairs_ + 1] = {r[i], r[i + 1]}
  end
  order_values(pairs_, function(p, q) return less(p[1], q[1]) end, longest)
  for _, p in ipairs(pairs_) do
    if not values_only then out[#out + 1] = p[1] end
    out[#out + 1] = p[2]
  end
  return out
end
after.hkeys = sorted
after.hvals = function(r) return fields(r, true) end
after.hgetall = function(r) return fields(r, false) end
-- SORT ALPHA without STORE compares up to the first NUL byte and leaves the order of equal members to
-- the hash seed of the process. the order of all their bytes, which STORE uses, agrees with it
-- everywhere else. native_budget.lua sets a.slice when a member holds a NUL, and takes LIMIT away
local function sort_slice(r, a)
  local slice = a.slice
  if not slice or not ok(r) then return r end
  sorted(r)
  local n, out = #r, {}
  local first = min(math.max(slice.offset, 0), n)
  local last = slice.count < 0 and n or min(n, first + slice.count)
  charge(last - first + 1, 64 * (last - first) + 128)
  for i = first + 1, last do out[i - first] = r[slice.descending and n + 1 - i or i] end
  return out
end
after.sort, after.sort_ro = sort_slice, sort_slice
local function published(r)
  if type(r) == 'table' and r.err then return r end
  return 0
end
after.publish, after.spublish = published, published
__NATIVE_BUDGET__
local function run(raise, ...)
  local cnt = select('#', ...)
  charge(32 + cnt * 8, 256 + cnt * 128)
  local a = {...}
  for i = 1, cnt do
    if type(a[i]) == 'string' then charge(bulk(#a[i]), #a[i] * 2) end
    a[i] = str(a[i])
    if not a[i] then return fail(raise, 'ERR Command arguments must be strings or integers') end
  end
  if cnt == 0 then
    if raise then return call() end
    return pcall_()
  end
  local name = word(a[1])
  if not name then return fail(raise, SYNTAX) end
  local rule = db_rule(name, a)
  if rule == true then return {ok = 'OK'} end
  if rule then return fail(raise, rule) end
  local spec = S[name]
  if spec == true then
    local sub = word(a[2] or '')
    if not sub then return fail(raise, SYNTAX) end
    name = name .. '|' .. sub
    spec = S[name]
  end
  if spec == nil then
    return fail(raise, "ERR '" .. string.gsub(name, '[^%w|_-]', '?') .. "' is not allowed in a ValkeyRaft script")
  end
  if readonly and WR[name] then
    return fail(raise, 'ERR Write commands are not allowed from read-only scripts.')
  end
  local keys
  if positional[name] then
    local e
    e, keys = positional[name](a, name)
    if e then return fail(raise, e) end
  end
  if not keys then
    if spec == false then return fail(raise, SYNTAX) end
    keys = keys_of(a, spec)
  end
  for i = 1, #keys do
    if not declared[keys[i]] then
      return fail(raise, 'ERR a ValkeyRaft script may only access keys declared in KEYS')
    end
  end
  if name == 'spop' then return set_pop(raise, a) end
  if stream_reads[name] then return stream_reads[name](raise, a, keys, name) end
  if path_reads[name] then return path_reads[name](raise, a) end
  if lexical[name] then
    local e = lexical[name](a)
    if e then return fail(raise, e) end
  end
  local reservation, refusal = reserve_native(name, a, keys)
  if not reservation then return fail(raise, refusal or 'ERR command form has no ValkeyRaft script budget') end
  if before[name] then
    local e = before[name](a)
    if e then return fail(raise, e) end
  end
  if answer[name] then
    local r = answer[name](a)
    if r ~= nil then
      settle_native(r, reservation)
      return r
    end
  end
  local writes = WR[name]
  if writes then charge(16 * #keys, 256 * #keys) end
  local r, late_work
  if controlled_writes[name] then
    r, late_work = controlled_writes[name](raise, a)
  else
    r = back(raise, unpack(a))
  end
  if writes and not (type(r) == 'table' and r.err) then
    for i = 1, #keys do
      local t = native_call(true, 'PEXPIRETIME', keys[i])
      if t >= 0 and t <= ts then native_call(true, 'DEL', keys[i]) end
    end
  end
  if late_work then
    charge(late_work, 0)
  else
    settle_native(r, reservation)
  end
  if after[name] then return after[name](r, a) end
  return r
end
local w = {
  REDIS_VERSION = R.REDIS_VERSION, REDIS_VERSION_NUM = R.REDIS_VERSION_NUM, SERVER_NAME = R.SERVER_NAME,
  VALKEY_VERSION = R.VALKEY_VERSION, VALKEY_VERSION_NUM = R.VALKEY_VERSION_NUM,
  LOG_DEBUG = R.LOG_DEBUG, LOG_VERBOSE = R.LOG_VERBOSE,
  LOG_NOTICE = R.LOG_NOTICE, LOG_WARNING = R.LOG_WARNING,
  REPL_NONE = R.REPL_NONE, REPL_AOF = R.REPL_AOF, REPL_REPLICA = R.REPL_REPLICA,
  REPL_SLAVE = R.REPL_SLAVE, REPL_ALL = R.REPL_ALL,
}
local error_reply, status_reply, sha1hex, setresp = R.error_reply, R.status_reply, R.sha1hex, R.setresp
local function charge_scalar(value, fixed)
  local bytes = type(value) == 'string' and #value or 64
  charge(1 + bulk(bytes), fixed + bytes * 4)
end
w.call = function(...) return run(true, ...) end
w.pcall = function(...) return run(false, ...) end
-- valkey counts the arguments of these itself
w.error_reply = function(...) charge_scalar((...), 256) return error_reply(...) end
w.status_reply = function(...) charge_scalar((...), 256) return status_reply(...) end
w.sha1hex = function(...) charge_scalar((...), 256) return sha1hex(...) end
w.setresp = function(...)
  -- valkey reads any number and cuts it to an integer
  local version = tonumber(operand((...)))
  if select('#', ...) == 1 and not (version and version >= 2 and version < 3) then
    error({err = 'ERR ValkeyRaft scripts use RESP2 replies only'})
  end
  return setresp(...)
end
w.replicate_commands = function() return true end
local m, s, plain = {}, {}, {bit = {}}
do
  -- how many numbers a function always reads: one, but for these
  local two = set_of('atan2', 'fmod', 'ldexp', 'mod', 'pow', 'arshift', 'lshift', 'rol', 'ror', 'rshift')
  local every = set_of('max', 'min', 'band', 'bor', 'bxor')
  local function library(v, k)
    if type(v) ~= 'function' then return v end
    if every[k] then return numeric(v, k) end
    return numeric(v, k, two[k] and 2 or 1)
  end
  for k, v in pairs(math) do m[k] = library(v, k) end
  for k, v in pairs(bit) do plain.bit[k] = library(v, k) end
end
__STRING_BUDGET__
if not x or x < 1 then x = 1 end
local function nxt()
  x = (x * 48271) % 2147483647
  return (x - 1) / 2147483646
end
m.random = function(l, u)
  local r = nxt()
  if l == nil then return r end
  l = integer_argument(l, 1, 'random', nil, true)
  local i = 2
  if u == nil then l, u, i = 1, l, 1 else u = integer_argument(u, 2, 'random', nil, true) end
  if l > u then error('bad argument #' .. i .. " to 'random' (interval is empty)", 2) end
  return l + floor(r * (u - l + 1))
end
m.randomseed = function(v) x = floor(tonumber(operand(v)) or 0) % 2147483646 + 1 end
plain.tonumber = function(...)
  local v, base = ...
  operand(v)
  operand(base)
  local n = tonumber(...)
  return n
end
do
  local function pass(...) return ... end
  plain.select = function(n, ...)
    operand(n)
    charge(1 + floor(select('#', ...) / 256), 0)
    return pass(select(n, ...))
  end
end
local function tostr(v)
  local t = type(v)
  if t == 'table' or t == 'function' or t == 'thread' or t == 'userdata' then
    error({err = 'ERR tostring of a ' .. t .. ' is not allowed in a ValkeyRaft script'})
  end
  charge_scalar(v, 128)
  return tostring(v)
end
local function user_error(value, level)
  local kind = type(value)
  if kind == 'function' or kind == 'thread' or kind == 'userdata' then
    error({err = 'ERR a ValkeyRaft script cannot raise a ' .. kind}, 0)
  end
  charge_scalar(value, 128)
  level = integer_argument(level, 2, 'error', 1, true)
  -- a level below 1 asks for no position. any other one counts this function too
  return error(value, level > 0 and level + 1 or 0)
end
local function user_assert(value, ...)
  if value then return value, ... end
  local message = ...
  if message == nil then message = 'assertion failed!' end
  if type(message) == 'number' then message = tostring(message) end
  check_type(message, 'string', 2, 'assert')
  charge_scalar(message, 128)
  -- valkey reads the text as a C string
  error(match(message, '^[^%z]*'), 2)
end
-- B3: pairs, next, table.foreach(i) and the maps of cmsgpack.pack and cjson.encode scan the whole table
-- first and raise for a key that is a table, function, userdata or thread (its hash order follows
-- its address); otherwise they follow one order: the sequence 1..n, then booleans, numbers and
-- strings, each ascending (strings bytewise)
local RANK = {boolean = 1, number = 2, string = 3}
local function ranked(p, q)
  local a, b = RANK[type(p)], RANK[type(q)]
  if a ~= b then return a < b end
  if a == 3 then return less(p, q) end
  if a == 2 then return p < q end
  return q and not p
end
-- the keys of t in that order, and the length of its sequence. a table with keys of several
-- refused types names the first of REFUSED it holds, whatever key the scan meets first
local REFUSED = {'table', 'function', 'userdata', 'thread'}
local function order(t)
  charge(1, 512)
  local n, out, rest, bad, longest = 0, {}, {}, {}, 0
  while rawget(t, n + 1) ~= nil do
    charge(1, 64)
    n = n + 1
    out[n] = n
  end
  for k in pairs(t) do
    charge(1, 128)
    local r = RANK[type(k)]
    if not r then
      bad[type(k)] = true
    elseif not (r == 2 and k >= 1 and k <= n and k == floor(k)) then
      rest[#rest + 1] = k
      if r == 3 then longest = math.max(longest, #k) end
    end
  end
  for _, kind in ipairs(REFUSED) do
    if bad[kind] then
      error({err = 'ERR iteration over a table with a ' .. kind .. ' key is not allowed in a ValkeyRaft script'})
    end
  end
  order_values(rest, ranked, longest + 1)
  for i = 1, #rest do
    charge(1, 64)
    out[n + i] = rest[i]
  end
  return out, n
end
-- a snapshot of t: {keys in order, key -> position}. a new traversal takes a new snapshot.
-- successors skip deleted keys but keep a removed key valid as a cursor
local function snapshot(t)
  local keys, at = order(t), {}
  for i = 1, #keys do
    charge(1, 128)
    at[keys[i]] = i
  end
  return {keys, at}
end
-- the position in snapshot s of t of the key after k (nil: the first) that t still holds, past
-- the end when there is none; nil when s does not hold k
local function succ(s, t, k)
  local i, keys = 0, s[1]
  if k ~= nil then
    i = s[2][k]
    if not i then return end
  end
  repeat
    charge(1, 0)
    i = i + 1
  until keys[i] == nil or rawget(t, keys[i]) ~= nil
  return i
end
-- one step from k in s, or in a new snapshot when s does not hold k (a key added since): the
-- snapshot used, then the next key and its value
local function step(s, t, k)
  local i = succ(s, t, k)
  if not i then
    s = snapshot(t)
    i = succ(s, t, k)
    if not i then error("invalid key to 'next'", 0) end
  end
  local r = s[1][i]
  if r == nil then return s end
  return s, r, rawget(t, r)
end
local snaps = setmetatable({}, {__mode = 'k'})
local table_state = setmetatable({}, {__mode = 'k'})
-- a key outside the sequence can make the table count and move all its slots, and can share its
-- hash with all of them, so its charge follows their number
local function crowd(slots)
  return floor(slots / 32)
end
local function record_slot(state, k)
  if not RANK[type(k)] then error({err = 'ERR unsupported table key in a ValkeyRaft script'}, 0) end
  if state.dense and k == state.entries + 1 then
    charge(1, 32)
    if k > state.capacity then
      local capacity = 1
      while capacity < k do capacity = capacity * 2 end
      charge(capacity, 128 * (state.capacity + capacity))
      state.capacity = capacity
    end
  else
    charge(1 + crowd(state.entries), 192)
    state.dense = false
  end
  state.entries = state.entries + 1
end
local function put_slot(t, k, v)
  if k == nil or (type(k) == 'number' and k ~= k) then rawset(t, k, v) return end
  local previous = rawget(t, k)
  if previous == nil and v == nil then return end
  local state = table_state[t]
  if state then
    if previous == nil and v ~= nil then
      record_slot(state, k)
    elseif previous ~= nil and v == nil then
      state.dense = state.dense and k == state.entries
      state.entries = state.entries - 1
    end
  end
  local s = snaps[t]
  if s and previous == nil and v ~= nil then s.first, s.initial = nil, nil end
  rawset(t, k, v)
end
local next_meta = {__newindex = put_slot}
local function charge_table(count)
  return charge(count + 1, 512 + count * 128)
end
local function track_table(t)
  if not table_state[t] then
    charge(1, 256)
    local live, last = 0, 0
    for _ in pairs(t) do
      charge(1, 0)
      live = live + 1
    end
    while last < live and rawget(t, last + 1) ~= nil do last = last + 1 end
    table_state[t] = {entries = live, capacity = 0, dense = last == live}
    setmetatable(t, next_meta)
  end
  return t
end
plain.collect = function(...)
  charge_table(select('#', ...))
  return track_table({...})
end
local function write_slot(t, k, value)
  if type(t) ~= 'table' then misuse('index', type(t)) end
  if k == nil or k ~= k then error('table index is ' .. (k == nil and 'nil' or 'NaN'), 2) end
  track_table(t)
  charge(2, 0)
  put_slot(t, k, value)
end
local function traversal(t)
  charge(1, 256)
  local s = {cursor = {}}
  snaps[t] = s
  return s
end
local function onext(t, k)
  check_type(t, 'table', 1, 'next')
  local s = snaps[t]
  if k == nil and not s and not table_state[t] and next(t) == nil then return nil end
  if not s then s = traversal(t) end
  if k == nil and (getmetatable(t) == nil or getmetatable(t) == next_meta) then
    if getmetatable(t) == nil then track_table(t) end
    if not s.initial then
      s.initial, s.first = snapshot(t), 1
    end
    local keys, value = s.initial[1], nil
    local r = keys[s.first]
    while r ~= nil do
      charge(1, 0)
      value = rawget(t, r)
      if value ~= nil then break end
      s.first = s.first + 1
      r = keys[s.first]
    end
    if r ~= nil then
      charge(1, 128)
      s.cursor[r], s.last = s.initial, s.initial
    end
    return r, value
  end
  -- a nested fresh traversal leaves the outer traversal's last returned cursor usable
  local current = k ~= nil and (s.cursor[k] or s.last) or snapshot(t)
  local used, r, v = step(current, t, k)
  if k ~= nil then s.cursor[k] = nil end
  if r ~= nil then
    charge(1, 128)
    s.cursor[r] = used
  end
  s.last = used
  return r, v
end
local function opairs(t)
  check_type(t, 'table', 1, 'pairs')
  local s = snapshot(t)
  -- next() accepts a key that this loop returned and the script then cleared
  local shared = snaps[t] or traversal(t)
  shared.last = s
  return function(u, k)
    if not rawequal(u, t) then return onext(u, k) end
    local r, v
    s, r, v = step(s, t, k)
    return r, v
  end, t, nil
end
local tb = {}
for k, v in pairs(table) do tb[k] = v end
-- group the first nil probe and its last non-nil predecessor, then bisect that interval
local function length(t)
  if type(t) == 'string' then return #t end
  if type(t) ~= 'table' then misuse('get length of', type(t)) end
  local lo, hi = 0, 1
  while rawget(t, hi) ~= nil do
    if hi == 1073741824 then error({err = 'ERR Lua table length exceeds the supported range'}) end
    lo, hi = hi, 2 * hi
  end
  while hi - lo > 1 do
    local mid = floor((lo + hi) / 2)
    if rawget(t, mid) == nil then hi = mid else lo = mid end
  end
  return lo
end
local function index(v, k)
  charge(1, 0)
  local kind = type(v)
  if kind == 'table' then return v[k] end
  if kind == 'string' then return s[k] end
  misuse('index', kind)
end
local function method(v, k)
  charge(1, 128)
  local kind = type(v)
  if kind ~= 'table' and kind ~= 'string' then misuse('index', kind) end
  local f = (kind == 'string' and s or v)[k]
  if type(f) ~= 'function' then
    error("attempt to call method '" .. k .. "' (a " .. type(f) .. ' value)', 2)
  end
  return function(...) return f(v, ...) end
end
local function bounded_unpack(t, first, last)
  check_type(t, 'table', 1, 'unpack')
  first = integer_argument(first, 2, 'unpack', 1, true)
  if last == nil then last = length(t) else last = integer_argument(last, 3, 'unpack', nil, true) end
  local count = math.max(0, last - first + 1)
  if count > 4096 then charge(math.huge, 0) end
  charge(count, count * 32)
  return unpack(t, first, last)
end
tb.maxn = function(t)
  check_type(t, 'table', 1, 'maxn')
  local max = 0
  for k in pairs(t) do
    charge(1, 0)
    if type(k) == 'number' and k > max then max = k end
  end
  return max
end
tb.getn = function(t)
  check_type(t, 'table', 1, 'getn')
  return length(t)
end
tb.concat = function(t, sep, first, last)
  check_type(t, 'table', 1, 'concat')
  first = integer_argument(first, 3, 'concat', 1, true)
  if last == nil then last = length(t) else last = integer_argument(last, 4, 'concat', nil, true) end
  local separator = type(sep) == 'string' and #sep or 64
  for i = first, last do
    local v = rawget(t, i)
    -- the native call raises its error at this element
    if type(v) ~= 'string' and type(v) ~= 'number' then break end
    local bytes = type(v) == 'string' and #v or 64
    charge(1 + bulk(bytes + separator), (bytes + separator) * 3)
  end
  return concat(t, sep, first, last)
end
tb.insert = function(...)
  local t, p, v = ...
  check_type(t, 'table', 1, 'insert')
  local n, count = length(t) + 1, select('#', ...)
  if count == 2 then
    charge(1, 128)
    write_slot(t, n, p)
  elseif count == 3 then
    p = integer_argument(p, 2, 'insert', nil, true)
    charge(1 + math.max(0, n - p), 128 * (1 + math.max(0, n - p)))
    for j = n, p + 1, -1 do write_slot(t, j, rawget(t, j - 1)) end
    write_slot(t, p, v)
  else
    error("wrong number of arguments to 'insert'", 2)
  end
end
tb.remove = function(t, p)
  check_type(t, 'table', 1, 'remove')
  local n = length(t)
  p = integer_argument(p, 2, 'remove', n, true)
  if p < 1 or p > n then return end
  charge(n - p + 1, 0)
  local v = rawget(t, p)
  for j = p, n - 1 do t[j] = rawget(t, j + 1) end
  write_slot(t, n, nil)
  return v
end
-- Lua 5.1 auxsort with the chosen bound and the same reads and swaps around comparator calls
-- Adapted from Lua 5.1.5 ltablib.c.
-- Copyright (C) 1994-2012 Lua.org, PUC-Rio. All rights reserved.
-- Permission is hereby granted, free of charge, to any person obtaining a copy of this software
-- and associated documentation files (the "Software"), to deal in the Software without
-- restriction, including without limitation the rights to use, copy, modify, merge, publish,
-- distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom
-- the Software is furnished to do so, subject to the following conditions:
-- The above copyright notice and this permission notice shall be included in all copies or
-- substantial portions of the Software.
-- THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING
-- BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
-- NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
-- DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
-- FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
local function sort_range(t, l, u, cmp)
  while l < u do
    charge(1, 0)
    local lo, hi = rawget(t, l), rawget(t, u)
    if cmp(hi, lo) then t[l], t[u] = hi, lo end
    if u - l == 1 then return end
    local mid = floor((l + u) / 2)
    local m = rawget(t, mid)
    lo = rawget(t, l)
    if cmp(m, lo) then
      t[mid], t[l] = lo, m
    else
      hi = rawget(t, u)
      if cmp(hi, m) then t[mid], t[u] = hi, m end
    end
    if u - l == 2 then return end
    local pivot = rawget(t, mid)
    t[mid], t[u - 1] = rawget(t, u - 1), pivot
    local i, j = l, u - 1
    while true do
      local a, b
      repeat
        charge(1, 0)
        i = i + 1
        a = rawget(t, i)
        if not cmp(a, pivot) then break end
        if i > u then error('invalid order function for sorting', 0) end
      until false
      repeat
        charge(1, 0)
        j = j - 1
        b = rawget(t, j)
        if not cmp(pivot, b) then break end
        if j < l then error('invalid order function for sorting', 0) end
      until false
      if j < i then break end
      t[i] = b
      t[j] = a
    end
    t[u - 1], t[i] = rawget(t, i), rawget(t, u - 1)
    if i - l < u - i then
      sort_range(t, l, i - 1, cmp)
      l = i + 1
    else
      sort_range(t, i + 1, u, cmp)
      u = i - 1
    end
  end
end
tb.sort = function(t, cmp)
  check_type(t, 'table', 1, 'sort')
  local n = length(t)
  if cmp ~= nil then check_type(cmp, 'function', 2, 'sort') end
  sort_range(t, 1, n, cmp or function(a, b) return operand(a) < operand(b) end)
end
tb.foreach = function(t, f)
  check_type(t, 'table', 1, 'foreach')
  check_type(f, 'function', 2, 'foreach')
  local keys = order(t)
  for i = 1, #keys do
    local v = rawget(t, keys[i])
    if v ~= nil then
      local r = f(keys[i], v)
      if r ~= nil then return r end
    end
  end
end
tb.foreachi = function(t, f)
  check_type(t, 'table', 1, 'foreachi')
  check_type(f, 'function', 2, 'foreachi')
  order(t)
  local n = length(t)
  for i = 1, n do
    local r = f(i, rawget(t, i))
    if r ~= nil then return r end
  end
end
-- an array or map header of n elements, as lua_cmsgpack writes it
local function header(n, fix, b16, b32)
  if n <= 15 then return char(fix + n) end
  if n <= 65535 then return char(b16, floor(n / 256), n % 256) end
  return char(b32, floor(n / 16777216) % 256, floor(n / 65536) % 256, floor(n / 256) % 256, n % 256)
end
-- lua_cmsgpack's encoder with its maps in the order above: a table nested 16 deep is nil, a table
-- whose keys are exactly 1..n (each below 2^31) an array, any other table a map; every other value
-- is encoded by the original. header, positions and pack are a port from lua_cmsgpack.c. Copyright (C)
-- 2012 Redis Ltd. All rights reserved. (MIT, LICENSE-LUA)
__CODEC_BUDGET__
-- the number of keys of t and the largest one, when all of them are integers from 1 to below 2^31. a
-- table or function as a key lies where its address puts it, so the walk pays for every key whatever
-- it finds: the price of a walk that stopped there would differ on each node
local function positions(t)
  local count, max, whole = 0, 0, true
  for k in pairs(t) do
    charge(1, 0)
    count = count + 1
    if type(k) ~= 'number' or k < 1 or k >= 2^31 or k ~= floor(k) then
      whole = false
    elseif k > max then
      max = k
    end
  end
  if whole then return count, max end
end
local function pack(v, level, out)
  local bytes = type(v) == 'string' and #v or 0
  charge(1 + bulk(bytes), 256 + bytes * 3)
  if type(v) ~= 'table' or level == 16 then
    if type(v) == 'table' then v = nil end
    out[#out + 1] = mp_pack(v)
    return
  end
  local count, max = positions(v)
  if count and count == max then
    out[#out + 1] = header(count, 0x90, 0xdc, 0xdd)
    for i = 1, count do pack(v[i], level + 1, out) end
    return
  end
  local keys = order(v)
  out[#out + 1] = header(#keys, 0x80, 0xde, 0xdf)
  for i = 1, #keys do
    pack(keys[i], level + 1, out)
    pack(v[keys[i]], level + 1, out)
  end
end
local mp = {}
for k, v in pairs(cmsgpack) do
  if type(v) ~= 'function' then mp[k] = v end
end
mp.unpack = function(text)
  text = string_argument(text, 1, 'unpack')
  msgpack_input(text, 0, math.huge)
  return cmsgpack.unpack(text)
end
-- both give the offset behind the last value first, or -1 at the end of the text, then the values.
-- valkey raises its own error for a negative number or an offset past the end
mp.unpack_one = function(text, offset)
  text = string_argument(text, 1, 'unpack_one')
  offset = integer_argument(offset, 2, 'unpack_one', 0)
  msgpack_input(text, offset, 1)
  return cmsgpack.unpack_one(text, offset)
end
mp.unpack_limit = function(text, count, offset)
  text = string_argument(text, 1, 'unpack_limit')
  count = integer_argument(count, 2, 'unpack_limit')
  offset = integer_argument(offset, 3, 'unpack_limit', 0)
  msgpack_input(text, offset, count == 0 and offset == 0 and math.huge or count)
  return cmsgpack.unpack_limit(text, count, offset)
end
mp.pack = function(...)
  local n, out = select('#', ...), {}
  if n == 0 then return cmsgpack.pack() end
  for i = 1, n do pack((select(i, ...)), 0, out) end
  return concat(out)
end
-- lua_cjson's encoder with its objects in the order above, for a cjson module table and the ones
-- its new() makes. the array test, the sparse and depth checks and lua_checkstack's limit (8000
-- slots: one per array level, two per object level) are lua_cjson's, its config read at each call
-- since a script may change a new() instance's; a key of 2^31 or more makes an object (the C
-- code's int conversion is undefined there). every scalar and key goes through the original, so
-- numbers and strings keep its bytes and error texts, and an error names the caller's line as the
-- original's does. length and put are a port from lua_cjson.c. Copyright (c) 2010-2012 Mark Pulford
-- (MIT, LICENSE-LUA)
-- keeps an error object as it is (valkey's pcall turns a table into its err text)
local function trap(e) return e end
local refused_config = 'ERR cjson configuration is not allowed in a ValkeyRaft script'
local function json(cj, shared)
  local encode, sparse, max_depth, new = cj.encode, cj.encode_sparse_array, cj.encode_max_depth, cj.new
  local convert, ratio, safe, deepest
  local function raise(msg) error({json = msg}) end
  local function scalar(v)
    local bytes = type(v) == 'string' and #v or 0
    charge(1 + bulk(bytes), 256 + bytes * 8)
    local ok, r = pcall(encode, v)
    if not ok then raise(r) end
    return r
  end
  local function length(t)
    local items, max = positions(t)
    if not items then return -1 end
    if ratio > 0 and max > items * ratio and max > safe then
      if not convert then raise('Cannot serialise table: excessively sparse array') end
      return -1
    end
    return max
  end
  local function put(v, depth, used, out)
    charge(1, 256)
    if type(v) ~= 'table' then
      out[#out + 1] = scalar(v)
      return
    end
    depth = depth + 1
    if depth > min(deepest, 32) or used + 3 > 8000 then
      raise('Cannot serialise, excessive nesting (' .. depth .. ')')
    end
    local n = length(v)
    if n > 0 then
      out[#out + 1] = '['
      for i = 1, n do
        if i > 1 then out[#out + 1] = ',' end
        put(rawget(v, i), depth, used + 1, out)
      end
      out[#out + 1] = ']'
      return
    end
    local keys = order(v)
    out[#out + 1] = '{'
    for i = 1, #keys do
      local k = keys[i]
      if i > 1 then out[#out + 1] = ',' end
      if type(k) == 'number' then
        out[#out + 1] = '"' .. scalar(k) .. '":'
      elseif type(k) == 'string' then
        out[#out + 1] = scalar(k) .. ':'
      else
        raise('Cannot serialise ' .. type(k) .. ': table key must be a number or string')
      end
      put(rawget(v, k), depth, used + 2, out)
    end
    out[#out + 1] = '}'
  end
  local t = {}
  for k, v in pairs(cj) do t[k] = type(v) == 'function' and numeric(v) or v end
  t.decode = function(...)
    if select('#', ...) ~= 1 then error("bad argument #1 to 'decode' (expected 1 argument)", 2) end
    local text = string_argument((...), 1, 'decode')
    json_input(text)
    return cj.decode(text)
  end
  t.encode = function(...)
    if select('#', ...) ~= 1 then error("bad argument #1 to 'encode' (expected 1 argument)", 2) end
    convert, ratio, safe = sparse()
    deepest = max_depth()
    local v, out = ..., {}
    local ok, e = xpcall(function() put(v, 0, 1, out) end, trap)
    if ok then return concat(out) end
    if type(e) == 'table' and e.json then error(e.json, 2) end
    error(e, 0)
  end
  t.new = function(...)
    charge(1, 1024)
    return json(new(...))
  end
  -- the shared module's settings are C state that outlives the script on its backend and is lost
  -- when the backend is rebuilt, so a script may read them and never change them: every function
  -- of the module but encode, decode and new is a setting, read without arguments (a nil argument
  -- may still change one) and refused with any. a new() instance keeps its settings to itself
  if shared then
    for k, f in pairs(cj) do
      if type(f) == 'function' and k ~= 'encode' and k ~= 'decode' and k ~= 'new' then
        t[k] = function(...)
          if select('#', ...) > 0 then error({err = refused_config}) end
          return f()
        end
      end
    end
  end
  return t
end
-- runs the body: a backend fault wins over whatever the script made of it
local function own(e)
  if type(e) == 'table' then
    local msg = rawget(e, 'err')
    if infra(msg) then return {err = 'ERR ' .. msg} end
  end
  return e
end
local function finish(ok, e)
  if fault then
    if ok then return {err = fault} end
    error({err = fault})
  end
  if ok then return own(e) end
  error(own(e), 0)
end
-- the body's values: SHADOW lists them in the order of NAMES (compile.lua)
__COMPILE__
local shared_json = json(cjson, true)
local SHADOW = {
  w, w, nil, nil, nil, nil, nil, nil, nil, s, m, nil, tostr, nil, nil, nil, nil,
  argv, opairs, onext, tb, mp, shared_json, bounded_unpack, checked_pcall, checked_xpcall,
  user_error, user_assert, nil, nil, nil, nil, nil, nil, nil, nil, nil, binary,
  plain.select, plain.tonumber, plain.bit,
  length, index, method, charge, concat_values, charge_table, track_table, write_slot, operand, plain.collect
}
local COUNT = select(2, string.gsub(NAMES, ',', '')) + 11
__RUN__
