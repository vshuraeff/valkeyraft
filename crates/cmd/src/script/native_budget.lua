local scalar = {
  get = true, getset = true, msetnx = true, setnx = true,
  strlen = true, getdel = true, incr = true, incrby = true,
  decr = true, decrby = true, expire = true, pexpire = true, expireat = true,
  pexpireat = true, expiretime = true, pexpiretime = true, persist = true,
  ttl = true, pttl = true, exists = true, type = true, time = true,
  getbit = true, hlen = true, llen = true, scard = true, zcard = true, xlen = true,
  dbsize = true, touch = true,
}
local containers = {
  hget = 'HLEN', hmget = 'HLEN', hgetdel = 'HLEN', hexists = 'HLEN', hstrlen = 'HLEN',
  hset = 'HLEN', hdel = 'HLEN', hgetall = 'HLEN', hkeys = 'HLEN', hvals = 'HLEN',
  hmset = 'HLEN', hsetnx = 'HLEN', hincrby = 'HLEN', hincrbyfloat = 'HLEN',
  lpush = 'LLEN', rpush = 'LLEN', lpushx = 'LLEN', rpushx = 'LLEN',
  lrange = 'LLEN', lindex = 'LLEN', ltrim = 'LLEN', lpop = 'LLEN', rpop = 'LLEN',
  lset = 'LLEN', linsert = 'LLEN', lrem = 'LLEN', lpos = 'LLEN',
  lmove = 'LLEN', rpoplpush = 'LLEN',
  sadd = 'SCARD', srem = 'SCARD', smembers = 'SCARD',
  sismember = 'SCARD', smismember = 'SCARD',
  zadd = 'ZCARD', zcount = 'ZCARD', zrem = 'ZCARD', zscore = 'ZCARD', zmscore = 'ZCARD',
  zrank = 'ZCARD', zrevrank = 'ZCARD', zincrby = 'ZCARD', zremrangebyrank = 'ZCARD',
  zpopmin = 'ZCARD', zpopmax = 'ZCARD',
  zremrangebyscore = 'ZCARD', zrange = 'ZCARD', zrangebyscore = 'ZCARD',
  zrevrange = 'ZCARD', zrevrangebyscore = 'ZCARD',
  zlexcount = 'ZCARD', zremrangebylex = 'ZCARD', zrangebylex = 'ZCARD', zrevrangebylex = 'ZCARD',
  geoadd = 'ZCARD', geodist = 'ZCARD', geohash = 'ZCARD', geopos = 'ZCARD',
}
-- these walk the elements of a container. the others go to a key, a rank or an end of it, which
-- is a walk only in a compact encoding: no larger one is loaded or made with the default settings
local walks = set_of('lrange', 'lindex', 'ltrim', 'lset', 'linsert', 'lrem', 'lpos', 'hgetall', 'hkeys', 'hvals',
  'smembers', 'zremrangebyrank', 'zremrangebyscore', 'zremrangebylex')
local compact = 512
local repeated_lookups = {
  hmget = true, hgetdel = true, hset = true, hmset = true, hdel = true,
  sadd = true, srem = true, smismember = true, zadd = true, zrem = true, zmscore = true,
  geoadd = true, geohash = true, geopos = true,
}
local string_scans = set_of('bitcount', 'bitpos', 'append', 'incrbyfloat', 'delex', 'delifeq', 'increx')
local string_replacements = set_of('set', 'setex', 'psetex', 'getex', 'mset', 'msetex')
local function quantity(command, ...)
  local result = back(false, command, ...)
  return type(result) == 'number' and result or 0
end
local object_sizes = {
  string = 'STRLEN', list = 'LLEN', hash = 'HLEN', set = 'SCARD', zset = 'ZCARD',
  stream = 'XLEN', pathhash = 'PHPATHCOUNT',
}
local function object_type(key)
  local kind = back(false, 'TYPE', key)
  return type(kind) == 'table' and kind.ok
end
local function removal_work(key, kind)
  kind = kind or object_type(key)
  if kind == 'none' then return 0 end
  local size = object_sizes[kind]
  if size then
    return floor((quantity(size, key) + 99) / 100)
  end
end
local function range_length(size, first, last)
  first, last = first and int(first), last and int(last)
  if not first or not last then return size end
  if first < 0 then first = first + size end
  if last < 0 then last = last + size end
  return math.max(0, min(size - 1, last) - math.max(0, first) + 1)
end
local function zset_range_elements(name, a, size)
  local data = name == 'zrangestore' and 4 or 3
  local ranks = name == 'zrange' or name == 'zrevrange' or name == 'zrangestore'
  local reversed, counter = name:sub(1, 4) == 'zrev', name:sub(-5) == 'bylex' and 'ZLEXCOUNT' or 'ZCOUNT'
  local i, multiplier, limit = data + 2, 1, size
  while i <= #a do
    local option = word(a[i])
    if not option or (name == 'zrangestore' and (option == 'withscores' or option == 'xx')) then
      return nil, SYNTAX
    end
    if option == 'byscore' or option == 'bylex' then ranks = false end
    if option == 'bylex' then counter = 'ZLEXCOUNT' end
    if option == 'rev' then reversed = true end
    if option == 'withscores' then multiplier = 2 end
    if option == 'limit' then
      limit = size
      local offset = a[i + 1] and int(a[i + 1])
      local count = a[i + 2] and int(a[i + 2])
      if offset and count and offset >= 0 and count >= 0 then
        limit = min(size, math.max(0, size - offset), count)
      end
      i = i + 2
    end
    i = i + 1
  end
  local count = limit
  if ranks then
    count = range_length(size, a[data], a[data + 1])
  elseif size > 0 and a[data + 1] then
    local first, last = a[data], a[data + 1]
    if reversed then first, last = last, first end
    count = min(limit, quantity(counter, a[data - 1], first, last))
  end
  return multiplier * count, multiplier == 2 and 128 * count or 0
end
local collection_bounds = {}
do
  -- the elements that a lookup by member can compare
  local function reach(size)
    return size > compact and 1 or size
  end
  -- the comparisons of adding members to a new container, which is compact at first
  local function building(size)
    return min(size, compact) * min(size, compact) + size * (doublings(size) + 1)
  end
  local set_store = set_of('sdiffstore', 'sinterstore', 'sunionstore')
  -- a fault stops every node at this entry for good, so only a reply of a kind that the command never
  -- gives is one. an answer that differs from the count before it is paid for and used
  local function measure_members(count, ...)
    -- measure one declared source at a time. its copied elements remain paid for after the probe.
    charge(count + 32, count * 448 + 256)
    local result = back(false, ...)
    if type(result) == 'table' and result.err then return nil, result.err end
    if type(result) ~= 'table' then
      fault = fault or 'VRFAULT invalid collection members reply'
      return nil, fault
    end
    local more = math.max(0, #result - count)
    charge(more, more * 448)
    local bytes, longest, zero = 0, 0, false
    for i = 1, #result do
      local length = #result[i]
      bytes, longest = bytes + length, math.max(longest, length)
      zero = zero or string.find(result[i], '\0', 1, true)
    end
    charge(bulk(bytes), bytes * 4)
    return #result, bytes, longest, zero
  end
  local function collection_dimensions(key, counter, reader)
    local count = back(false, counter, key)
    if type(count) == 'table' and count.err then return nil, count.err end
    if type(count) ~= 'number' then
      fault = fault or 'VRFAULT invalid collection size reply'
      return nil, fault
    end
    if count == 0 then return 0, 0, 0 end
    if reader == 'SMEMBERS' then return measure_members(count, reader, key) end
    return measure_members(count, reader, key, '0', '-1')
  end
  local function set_aggregate_limits(name, a, keys)
    local storing = set_store[name]
    local start = storing and 2 or 1
    local minimum, members, bytes, longest, lookup = math.huge, 0, 0, 0, #keys
    for i = start, #keys do
      local count, size, width = collection_dimensions(keys[i], 'SCARD', 'SMEMBERS')
      if not count then return nil, size end
      minimum, members = min(minimum, count), members + count
      bytes, longest, lookup = bytes + size, math.max(longest, width), lookup + reach(count)
    end
    if minimum == math.huge then minimum = 0 end
    local removal = 0
    if storing and keys[1] then
      removal = removal_work(keys[1])
      if not removal then return nil end
    end
    local tested, output = members, members
    if name == 'sinter' or name == 'sinterstore' or name == 'sintercard' then
      tested, output = minimum, minimum
    end
    -- include comparisons against compact sets and bytes copied during result construction.
    local comparisons = tested * lookup + building(output)
    local visits = comparisons * (longest + 16) + bytes + removal
    local scalar_result = storing or name == 'sintercard'
    local elements = scalar_result and 2 or 2 + output
    local scratch = 512 * (members + #keys) + 4 * bytes
    return visits, elements, scalar_result and 0 or bytes, scratch
  end
  local member_readers = {list = 'LRANGE', set = 'SMEMBERS', zset = 'ZRANGE'}
  local function zset_aggregate_limits(name, a, keys)
    local storing = name:sub(-5) == 'store'
    local start = storing and 2 or 1
    local entries = #keys - start + 1
    if entries <= 0 then return nil, SYNTAX end
    charge(entries, 128 * entries)
    local kinds = {}
    for i = start, #keys do
      local kind = object_type(keys[i])
      if kind ~= 'none' and kind ~= 'set' and kind ~= 'zset' then
        return nil, 'WRONGTYPE Operation against a key holding the wrong kind of value'
      end
      kinds[i] = kind
    end
    local smallest, first, members, bytes, longest, lookup = math.huge, 0, 0, 0, 0, entries
    for i = start, #keys do
      local key = keys[i]
      local kind = kinds[i]
      if kind ~= 'none' then
        local count, size, width = collection_dimensions(key, object_sizes[kind], member_readers[kind])
        if not count then return nil, size end
        if i == start then first = count end
        smallest, members = min(smallest, count), members + count
        bytes, longest, lookup = bytes + size, math.max(longest, width), lookup + reach(count)
      else
        smallest = 0
      end
    end
    local scores, i = false, 3 + #keys
    while i <= #a do
      local option = word(a[i])
      if option == 'withscores' then scores = true end
      if option == 'weights' then i = i + entries end
      if option == 'aggregate' or option == 'limit' then i = i + 1 end
      i = i + 1
    end
    local tested, output = members, members
    if name:sub(1, 6) == 'zinter' then
      tested, output = smallest, smallest
    elseif name:sub(1, 5) == 'zdiff' then
      output = first
    end
    local removal = 0
    if storing then
      removal = removal_work(keys[1])
      if not removal then return nil end
    end
    -- Native difference can visit every input and build the first set before deleting matches.
    -- The other forms probe or build an intermediate ordered index.
    local comparisons = tested * lookup + building(output) + entries * (entries + 1)
    local visits = comparisons * (longest + 32) + 4 * bytes + removal
    local cardinality = name == 'zintercard'
    local scratch = 256 * entries
    if not cardinality then scratch = scratch + 768 * output + 6 * bytes end
    if storing or cardinality then return visits, 2, 0, scratch end
    local payload = min(bytes, output * longest)
    return visits, 2 + output * (scores and 2 or 1), payload + (scores and 128 * output or 0), scratch
  end
  local function zrangestore_limits(name, a, keys)
    if #a < 5 or #keys ~= 2 then return nil, SYNTAX end
    local size = quantity('ZCARD', keys[2])
    local count, err = zset_range_elements(name, a, size)
    if not count then return nil, err end
    -- ZRANGE parses the same bounds as the store form. Read only its selected members.
    charge(32 + floor(size * (8 + #a[4] + #a[5]) / 32), 128 * #a)
    local output, bytes, longest = measure_members(count, 'ZRANGE', unpack(a, 3))
    if not output then return nil, bytes end
    local removal = removal_work(keys[1])
    if not removal then return nil end
    local visits = size + building(output) * (longest + 32) + 4 * bytes + removal
    return visits, 2, 0, 768 * output + 6 * bytes
  end
  local geo_operands = {count = 1, frommember = 1, fromlonlat = 2, byradius = 2, bybox = 3}
  local function geo_limits(name, a, keys)
    local search = name == 'geosearch' or name == 'geosearchstore'
    local storing = name == 'geosearchstore'
    local start = search and (storing and 4 or 3) or (name:sub(1, 17) == 'georadiusbymember' and 6 or 7)
    if #a < start - 1 or #keys < 1 then return nil, SYNTAX end
    local source, target = storing and keys[2] or keys[1], storing and keys[1] or keys[2]
    local limited, any, sorted, vertices, shape_memory = 0, false, false, 0, 0
    local coords, hash, distance = false, false, false
    local i = start
    while i <= #a do
      local option = word(a[i])
      if not option then return nil, SYNTAX end
      local operands = geo_operands[option] or 0
      if option == 'count' then
        limited = a[i + 1] and int(a[i + 1]) or 0
      elseif option == 'any' then
        any = true
      elseif option == 'asc' or option == 'desc' then
        sorted = true
      elseif option == 'withcoord' then
        coords = true
      elseif option == 'withhash' then
        hash = true
      elseif option == 'withdist' then
        distance = true
      elseif not search and (option == 'store' or option == 'storedist') then
        operands = 1
      elseif search and option == 'bypolygon' then
        local count = a[i + 1] and int(a[i + 1]) or 0
        -- Invalid vertex counts do not reach the native search or allocate a polygon.
        if count < 3 or count > floor((#a - i - 1) / 2) then break end
        operands, vertices = 1 + 2 * count, count
        shape_memory = shape_memory + 32 * count
      end
      i = i + 1 + operands
    end
    local members, bytes, longest = collection_dimensions(source, 'ZCARD', 'ZRANGE')
    if not members then return nil, bytes end
    local removal = 0
    if target then
      removal = removal_work(target)
      if not removal then return nil end
    end
    -- Each of nine score ranges can traverse the source. ANY stops the candidate array,
    -- while a normal COUNT can still construct and partially sort the entire array.
    local candidates = 9 * members
    if any and limited > 0 then candidates = min(candidates, limited) end
    local output = limited > 0 and min(candidates, limited) or candidates
    local candidate_bytes = min(9 * bytes, candidates * longest)
    local visits = 9 * (members + 1) * (96 + 48 * vertices) + 4 * candidate_bytes + removal
    if sorted or (limited > 0 and not any) then visits = visits + 16 * candidates * (doublings(candidates) + 1) end
    local scratch = 256 * candidates + 4 * candidate_bytes + shape_memory
    if target then
      visits = visits + building(output) * (longest + 32)
      return visits, 2, 0, scratch + 768 * output + 4 * min(candidate_bytes, output * longest)
    end
    local elements = coords and 7 or 1
    if hash or distance then elements = elements + (coords and 0 or 1) + (hash and 1 or 0) + (distance and 1 or 0) end
    local fixed = (coords and 256 or 0) + (distance and 128 or 0)
    return visits, 2 + elements * output, min(candidate_bytes, output * longest) + fixed * output, scratch
  end
  local function sort_limits(_, a, keys)
    if #keys < 1 or #keys > 2 then return nil, SYNTAX end
    local key = keys[1]
    local removal = 0
    if keys[2] then
      removal = removal_work(keys[2])
      if not removal then return nil end
    end
    local kind = object_type(key)
    local reader = member_readers[kind]
    if not reader then return removal, 2, 0, 0 end
    local members, bytes, longest, zero = collection_dimensions(key, object_sizes[kind], reader)
    if not members then return nil, bytes end
    local i, output, alpha, unlimited = 3, members, false, {a[1], a[2]}
    local slice = {offset = 0, count = -1, descending = false}
    while i <= #a do
      local option = word(a[i])
      if option == 'limit' then
        if not ll(a[i + 1]) or not ll(a[i + 2]) then
          -- valkey refuses the line for this LIMIT, whatever follows
          output, alpha = 0, false
          break
        end
        slice.offset, slice.count = tonumber(a[i + 1]), tonumber(a[i + 2])
        local remaining = math.max(0, members - math.max(slice.offset, 0))
        output = slice.count >= 0 and min(remaining, slice.count) or remaining
        i = i + 2
      else
        unlimited[#unlimited + 1] = a[i]
        if option == 'store' then i = i + 1 end
        alpha = alpha or option == 'alpha'
        if option == 'asc' or option == 'desc' then slice.descending = option == 'desc' end
      end
      i = i + 1
    end
    -- the guard orders and cuts the whole reply (sort_slice)
    if alpha and zero and not keys[2] then
      a.slice, output = slice, members
      replace(a, unlimited)
    end
    -- the native sort builds its candidate vector before slicing the result.
    local visits = members * (doublings(members) + 1) * (longest + 16) + 2 * bytes
    if keys[2] then return visits + removal, 2, 0, 512 * members + 8 * bytes end
    return visits, 2 + output, min(bytes, output * longest), 512 * members + 4 * bytes
  end
  for _, name in ipairs({'sdiff', 'sinter', 'sintercard', 'sunion', 'sdiffstore', 'sinterstore', 'sunionstore'}) do
    collection_bounds[name] = set_aggregate_limits
  end
  for _, name in ipairs({'zdiff', 'zdiffstore', 'zinter', 'zintercard', 'zinterstore', 'zunion', 'zunionstore'}) do
    collection_bounds[name] = zset_aggregate_limits
  end
  for _, name in ipairs({'georadius', 'georadius_ro', 'georadiusbymember', 'georadiusbymember_ro', 'geosearch', 'geosearchstore'}) do
    collection_bounds[name] = geo_limits
  end
  collection_bounds.smove = function(_, a, keys)
    if #a ~= 4 then return nil, SYNTAX end
    local visits = 0
    for _, key in ipairs(keys) do visits = visits + min(quantity('SCARD', key), compact) end
    return visits * (#a[4] + 16), 2, 0, 0
  end
  collection_bounds.zrangestore = zrangestore_limits
  collection_bounds.sort, collection_bounds.sort_ro = sort_limits, sort_limits
end
local overflow_modes = set_of('wrap', 'sat', 'fail')
local function bitfield_limits(a, readonly)
  local i, instructions, end_at = 3, 0, 0
  while i <= #a do
    local operation = word(a[i])
    if operation == 'overflow' then
      if not a[i + 1] or not overflow_modes[word(a[i + 1])] then
        return nil, 'ERR Invalid OVERFLOW type specified'
      end
      i = i + 2
    else
      local writes = operation == 'set' or operation == 'incrby'
      if (operation ~= 'get' and not writes) or not a[i + (writes and 3 or 2)] then
        return nil, SYNTAX
      end
      local encoding, position = a[i + 1], a[i + 2]
      local sign, width = encoding:sub(1, 1), int(encoding:sub(2))
      if not width or width < 1 or not ((sign == 'i' and width <= 64) or (sign == 'u' and width <= 63)) then
        return nil, 'ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.'
      end
      local indexed = position:sub(1, 1) == '#'
      local offset = int(indexed and position:sub(2) or position)
      if not offset or offset < 0 or offset >= 4294967296 / (indexed and width or 1) then
        return nil, 'ERR bit offset is not an integer or out of range'
      end
      if writes then
        if readonly then return nil, SYNTAX end
        end_at = math.max(end_at, floor(((indexed and offset * width or offset) + width - 1) / 8) + 1)
      end
      instructions = instructions + 1
      i = i + (writes and 4 or 3)
    end
  end
  return instructions, end_at
end
local hll_registers, hll_header = 16384, 16
local hll_dense_bytes = hll_header + hll_registers * 6 / 8
local function hll_size(key)
  local length = quantity('STRLEN', key)
  local dense = length == hll_dense_bytes and back(false, 'GETRANGE', key, '4', '4') == char(0)
  return length, dense
end
local function hll_update(size, count, dense)
  if dense then return 16 * count + size, size * 2 end
  -- one sparse update inserts at most three bytes. the array can convert to dense once.
  local length = min(math.max(hll_header + 2, size) + 3 * count, hll_dense_bytes)
  return count * (2 + floor(length / 16)) + 2 * hll_registers, 2 * (length + 300) + hll_dense_bytes
end
local zset_ranges = set_of('zrange', 'zrevrange', 'zrangebyscore', 'zrevrangebyscore', 'zrangebylex', 'zrevrangebylex')
local function list_position_elements(a, size)
  local limit = 1
  for i = 4, #a, 2 do
    local option = word(a[i])
    if not option then return nil end
    if option == 'count' then
      local count = a[i + 1] and int(a[i + 1])
      limit = count and count > 0 and min(count, size) or size
    end
  end
  return limit
end
local function multipop_reply(name, a, keys)
  local n = a[2] and int(a[2])
  if not n or n < 1 or n ~= #keys then return nil end
  local direction = 3 + n
  local side = a[direction] and word(a[direction])
  local sorted_set = name == 'zmpop'
  if sorted_set then
    if side ~= 'min' and side ~= 'max' then return nil end
  elseif side ~= 'left' and side ~= 'right' then
    return nil
  end
  local count = 1
  if #a > direction then
    if #a ~= direction + 2 or word(a[direction + 1]) ~= 'count' then return nil end
    count = int(a[direction + 2])
    if not count or count < 1 then return nil end
  end
  local largest, key_bytes = 0, 0
  for _, key in ipairs(keys) do
    largest = math.max(largest, quantity(sorted_set and 'ZCARD' or 'LLEN', key))
    key_bytes = math.max(key_bytes, #key)
  end
  count = min(count, largest)
  if sorted_set then return 8 + count * 6, key_bytes + count * 128, largest end
  return 8 + count, key_bytes, largest
end
local function reserve_native(name, a, keys)
  local elements, strings, visits, scratch = 2, 0, #a, 0
  if name == 'publish' or name == 'spublish' then
    if #a ~= 3 then return nil end
    charge(256, 16 * (#a[2] + #a[3]))
  elseif name == 'ping' or name == 'echo' then
    strings = a[2] and #a[2] or 4
  elseif name == 'mget' then
    elements = #a
    for _, key in ipairs(keys) do strings = strings + quantity('STRLEN', key) end
  elseif name == 'lmpop' or name == 'zmpop' then
    local count, bytes, scan = multipop_reply(name, a, keys)
    if not count then return nil, SYNTAX end
    elements, strings, visits = count, bytes, visits + scan
  elseif name == 'getrange' or name == 'substr' then
    if #a ~= 4 then return nil end
    local length = quantity('STRLEN', a[2])
    strings = range_length(length, a[3], a[4])
    visits = visits + strings
  elseif name == 'bitfield' or name == 'bitfield_ro' then
    local count, end_at = bitfield_limits(a, name == 'bitfield_ro')
    if not count then return nil, end_at end
    elements = elements + count
    -- valkey grows the instruction array one element at a time.
    visits = visits + 64 * count + 8 * count * count
    scratch = 128 * count
    if end_at > 0 then
      local capacity = math.max(end_at, quantity('STRLEN', a[2]))
      visits, scratch = visits + capacity, scratch + capacity * 3
    end
  elseif name == 'bitop' then
    if #a < 4 then return nil, SYNTAX end
    local destination, largest = removal_work(a[3]), 0
    if not destination then return nil end
    for i = 4, #a do largest = math.max(largest, quantity('STRLEN', a[i])) end
    visits = visits + destination + largest * (#a - 3)
    scratch = largest + (#a - 3) * 128
  elseif name == 'copy' then
    if #keys ~= 2 then return nil, SYNTAX end
    local kind = object_type(keys[1])
    if kind ~= 'none' and kind ~= 'string' then return nil end
    if kind == 'string' then
      local length = quantity('STRLEN', keys[1])
      local destination = 0
      if #a > 3 then
        destination = removal_work(keys[2])
        if not destination then return nil end
      end
      visits, scratch = visits + length + destination, length * 3
    end
  elseif name == 'del' or name == 'unlink' or name == 'rename' or name == 'renamenx' then
    -- Rename moves the source object. Deleting or replacing a destination may free its contents.
    local rename = name == 'rename' or name == 'renamenx'
    local first = rename and 2 or 1
    if rename and #keys ~= 2 then return nil end
    for i = first, #keys do
      local size = removal_work(keys[i])
      if not size then return nil end
      visits = visits + size
    end
  elseif name == 'pfcount' then
    visits = visits + hll_registers * (1 + math.max(2, #keys))
    for _, key in ipairs(keys) do visits = visits + quantity('STRLEN', key) end
    scratch = hll_registers + 256
  elseif name == 'pfadd' then
    if #keys ~= 1 then return nil end
    local size, dense = hll_size(keys[1])
    local work, bytes = hll_update(size, #a - 2, dense)
    visits, scratch = visits + work, bytes + 128 * #a
  elseif name == 'pfmerge' then
    if #keys == 0 then return nil end
    local target, dense, filled = 0, false, 0
    for i, key in ipairs(keys) do
      local size, is_dense = hll_size(key)
      if i == 1 then target = size end
      dense = dense or is_dense
      -- each sparse value byte describes no more than four nonzero registers.
      local nonzero = is_dense and hll_registers or min(hll_registers, 4 * math.max(0, size - hll_header))
      visits, filled = visits + size + nonzero, filled + nonzero
    end
    if dense then
      -- valkey compresses the register array directly when any operand is dense.
      visits = visits + 3 * hll_registers + target + hll_dense_bytes
      scratch = hll_registers + target + 2 * hll_dense_bytes
    else
      local work, bytes = hll_update(target, min(filled, hll_registers), false)
      visits, scratch = visits + hll_registers + work, hll_registers + bytes
    end
  elseif name == 'phpathexists' then
    if #a ~= 3 then return nil, SYNTAX end
    visits = visits + #a[3]
  elseif name == 'phpathcount' then
    -- without a prefix Valkey reads the radix tree's stored cardinality.
    if #a ~= 2 and not (#a == 4 and word(a[3]) == 'prefix' and a[4] == '') then return nil end
  elseif collection_bounds[name] then
    local scan, count, payload, temporary = collection_bounds[name](name, a, keys)
    if not scan then return nil, count end
    visits, elements, strings, scratch = visits + scan, count, payload, temporary
  elseif string_scans[name] then
    if not a[2] then return nil end
    local length = quantity('STRLEN', a[2])
    local first = name == 'bitcount' and 3 or name == 'bitpos' and 4
    if first and a[first + 1] then
      local unit = 'byte'
      if a[first + 2] then unit = word(a[first + 2]) end
      if not unit then return nil, SYNTAX end
      if unit == 'bit' then
        local bits = range_length(length * 8, a[first], a[first + 1])
        length = min(length, floor((bits + 14) / 8))
      else
        length = range_length(length, a[first], a[first + 1])
      end
    end
    visits = visits + length
    if name == 'incrbyfloat' then strings = 5 * 1024 end
    if name == 'increx' then
      elements = 4
      for i = 3, #a do
        if word(a[i]) == 'byfloat' then strings = 10 * 1024 end
      end
    end
  elseif name == 'setbit' or name == 'setrange' then
    if #a ~= 4 then return nil end
    local length = quantity('STRLEN', a[2])
    local sign = ll(a[3])
    local offset = sign == '' and tonumber(a[3]) or 0
    local end_at = length
    if name == 'setbit' then
      end_at = floor(offset / 8) + 1
    elseif #a[4] > 0 then
      end_at = offset + #a[4]
    end
    if end_at > length then visits = visits + end_at end
  elseif string_replacements[name] then
    for _, key in ipairs(keys) do
      local kind = object_type(key)
      local returned = name == 'getex'
      for i = 4, name == 'set' and #a or 0 do returned = returned or word(a[i]) == 'get' end
      if kind == 'string' and returned then
        strings = strings + quantity('STRLEN', key)
      elseif kind ~= 'none' and name ~= 'getex' then
        local removal = removal_work(key, kind)
        if not removal then return nil end
        visits = visits + removal
      end
    end
  elseif scalar[name] then
    if name == 'time' and #a ~= 1 then return nil end
    if name == 'get' or name == 'getdel' or name == 'getset' then
      if not a[2] then return nil end
      strings = quantity('STRLEN', a[2])
    end
  elseif containers[name] then
    if not a[2] then return nil end
    local cardinality = quantity(containers[name], a[2])
    local steps = walks[name] and cardinality or min(cardinality, compact)
    visits = visits + steps * (repeated_lookups[name] and (#a - 1) or 1)
    if name == 'lrange' then
      elements = 2 + range_length(cardinality, a[3], a[4])
    elseif name == 'lpos' then
      local bound = list_position_elements(a, cardinality)
      if not bound then return nil, SYNTAX end
      elements = 2 + bound
      if a[3] then visits = visits + cardinality * #a[3] end
    elseif name == 'linsert' or name == 'lrem' then
      if a[4] then visits = visits + cardinality * #a[4] end
    elseif name == 'lmove' or name == 'rpoplpush' then
      if a[3] then visits = visits + min(quantity('LLEN', a[3]), compact) end
    elseif zset_ranges[name] then
      local bound, sizes = zset_range_elements(name, a, cardinality)
      if not bound then return nil, sizes end
      elements = 2 + bound
      strings = sizes
    elseif name == 'hgetall' or name == 'hvals' then
      elements = 2 + cardinality * 2
    elseif name == 'hkeys' or name == 'smembers' then
      elements = 2 + cardinality
    elseif name == 'lpop' or name == 'rpop' then
      local count = #a == 3 and int(a[3]) or 1
      elements = 2 + min(cardinality, math.max(count or 0, 0))
    elseif name == 'zpopmin' or name == 'zpopmax' then
      local count = #a == 3 and int(a[3]) or 1
      count = min(cardinality, math.max(count, 0))
      elements, strings = 2 + count * 2, count * 128
    elseif name == 'hget' then
      if #a ~= 3 then return nil end
      strings = quantity('HSTRLEN', a[2], a[3])
    elseif name == 'hmget' then
      elements = #a
      for i = 3, #a do strings = strings + quantity('HSTRLEN', a[2], a[i]) end
    elseif name == 'hgetdel' then
      if not a[3] or word(a[3]) ~= 'fields' then return nil, SYNTAX end
      elements = #a - 2
      for i = 5, #a do strings = strings + quantity('HSTRLEN', a[2], a[i]) end
    elseif name == 'hset' or name == 'hmset' or name == 'hdel' then
      for i = 3, #a, name == 'hdel' and 1 or 2 do
        visits = visits + quantity('HSTRLEN', a[2], a[i])
      end
    elseif name == 'hincrby' or name == 'hincrbyfloat' then
      if #a ~= 4 then return nil end
      visits = visits + quantity('HSTRLEN', a[2], a[3])
      if name == 'hincrbyfloat' then strings = 5 * 1024 end
    elseif name == 'smismember' then
      elements = #a
    elseif name == 'zmscore' then
      elements, strings = #a, (#a - 2) * 128
    elseif name == 'zscore' or name == 'zrank' or name == 'zrevrank' or name == 'zincrby' then
      elements, strings = 4, 128
    elseif name == 'geodist' then
      strings = 128
    elseif name == 'geohash' then
      elements, strings = #a, (#a - 2) * 11
    elseif name == 'geopos' then
      elements, strings = 2 + (#a - 2) * 8, (#a - 2) * 256
    end
  else
    return nil
  end
  local reservation = elements * 448 + strings * 4 + 256
  if scratch > 0 then charge(0, scratch) end
  charge(32 + floor(visits / 32) + bulk(strings), reservation)
  return reservation
end
local function reply_shape(value)
  -- The pinned Lua reply converter checks these raw fields in this order.
  if type(rawget(value, 'err')) == 'string' then return 'err' end
  if type(rawget(value, 'ok')) == 'string' or type(rawget(value, 'double')) == 'number'
      or type(rawget(value, 'big_number')) == 'string' then return 'scalar' end
  local verbatim = rawget(value, 'verbatim_string')
  if type(verbatim) == 'table' and type(rawget(verbatim, 'format')) == 'string'
      and type(rawget(verbatim, 'string')) == 'string' then return 'scalar' end
  if type(rawget(value, 'map')) == 'table' then return 'map' end
  if type(rawget(value, 'set')) == 'table' then return 'set' end
  return 'array'
end
local function measured_reply(value, depth, wire)
  if depth > 32 then charge(math.huge, 0) end
  local kind = type(value)
  charge(1, 0)
  if kind == 'string' then return 192 + #value * 4 end
  if kind ~= 'table' then return 192 end
  local shape = (wire == 'root' or wire == 'reply') and reply_shape(value)
  local count, fields, changes = 0, 0, nil
  if shape == 'array' then
    while rawget(value, count + 1) ~= nil do
      charge(1, 0)
      count = count + 1
    end
  end
  local key_wire = (wire == 'map' or wire == 'set') and 'reply' or nil
  local bytes = 192
  for k, v in pairs(value) do
    local value_wire = wire == 'map' and 'reply' or nil
    if shape == 'array' and type(k) == 'number' and k >= 1 and k <= count and k == floor(k) then
      value_wire = 'reply'
    elseif (shape == 'map' or shape == 'set') and k == shape then
      value_wire = shape
    end
    local key_bytes, replacement_key = measured_reply(k, depth + 1, key_wire)
    local value_bytes, replacement_value = measured_reply(v, depth + 1, value_wire)
    bytes, fields = bytes + key_bytes + value_bytes, fields + 1
    if replacement_key or replacement_value then
      charge(1, 192)
      changes = changes or {}
      changes[#changes + 1] = {k, replacement_key or k, replacement_value or v}
    end
  end
  local flag_error = wire == 'reply' and shape == 'err' and infra(rawget(value, 'err'))
      and rawget(value, 'ignore_error_stats_update') ~= true
  if changes or flag_error then
    -- A table can be an error in one position and the backing map in another.
    -- Keep the original table intact, including any fields the converter does not visit.
    charge(1 + fields, 192 + 96 * fields)
    local result = {}
    for k, v in pairs(value) do result[k] = v end
    if changes then
      for _, change in ipairs(changes) do
        result[change[1]] = nil
        result[change[2]] = change[3]
      end
    end
    if flag_error then
      charge(1, 128)
      rawset(result, 'ignore_error_stats_update', true)
    end
    return bytes, result
  end
  return bytes
end
settle_native = function(value, reservation)
  local actual = measured_reply(value, 0)
  if actual > reservation then charge(bulk(actual - reservation), actual - reservation) end
end
local function set_pop(raise, a)
  if #a ~= 2 and #a ~= 3 then
    return fail(raise, "ERR wrong number of arguments for 'spop' command")
  end
  local count = 1
  if #a == 3 then
    local sign = ll(a[3])
    if not sign then return fail(raise, 'ERR value is not an integer or out of range') end
    if sign == '-' then return fail(raise, 'ERR value is out of range, must be positive') end
    count = tonumber(a[3])
  end
  local size = back(raise, 'SCARD', a[2])
  if type(size) ~= 'number' then return size end
  count = min(size, count)
  if count == 0 then
    if #a == 3 then return {} end
    return false
  end
  local reserved = size * 448 + 256
  charge(size * 2, reserved)
  local members = back(raise, 'SMEMBERS', a[2])
  if members.err then return members end
  settle_native(members, reserved)
  local longest = 0
  for i = 1, #members do longest = math.max(longest, #members[i]) end
  local seed = format('%d:', x)
  charge(size * (2 + bulk(longest + #seed)), size * (longest + 256))
  local function rank(member)
    return {R.sha1hex(seed .. member), member}
  end
  local function ranked(p, q)
    if p[1] == q[1] then return less(p[2], q[2]) end
    return p[1] < q[1]
  end
  local picked = {}
  if count == 1 then
    local best
    for i = 1, #members do
      local candidate = rank(members[i])
      if not best or ranked(candidate, best) then best = candidate end
    end
    picked[1] = best[2]
  else
    for i = 1, #members do members[i] = rank(members[i]) end
    order_values(members, ranked, longest + 41)
    for i = 1, count do picked[i] = members[i][2] end
  end
  local removed = back(raise, 'SREM', a[2], unpack(picked))
  if type(removed) ~= 'number' then return removed end
  if #a == 2 then return picked[1] end
  return picked
end
