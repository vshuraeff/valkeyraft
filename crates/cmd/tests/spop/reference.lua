local key, seed, many = KEYS[1], ARGV[1], ARGV[2] ~= ''
local n = redis.pcall('SCARD', key)
if type(n) == 'table' then return n end
local want, got, out, named = math.min(tonumber(many and ARGV[2] or 1), n), 0, {}, {}
if want == n then
  out = redis.call('SMEMBERS', key)
  table.sort(out)
  redis.call('DEL', key)
else
  local function take(m)
    if got < want and redis.call('SREM', key, m) == 1 then
      got = got + 1
      out[got] = m
    end
  end
  for i = 3, #ARGV do
    take(ARGV[i])
    named[ARGV[i]] = true
  end
  local need = want - got
  if need > 0 then
    local best, room, limit, cursor = {}, math.max(2 * need, 1000), 'g', '0'
    local function cut()
      local all, last = best, nil
      table.sort(all)
      best = {}
      for _, b in ipairs(all) do
        if b ~= last then best[#best + 1] = b end
        last = b
        if #best == need then
          limit = b
          break
        end
      end
    end
    repeat
      local page = redis.call('SSCAN', key, cursor, 'COUNT', 1000)
      cursor = page[1]
      for _, m in ipairs(page[2]) do
        local h = redis.sha1hex(seed .. m)
        if named[h] then h = string.rep('0', 40) end
        if h < limit then
          best[#best + 1] = h .. m
          if #best == room then cut() end
        end
      end
    until cursor == '0'
    cut()
    for _, b in ipairs(best) do take(string.sub(b, 41)) end
  end
end
return many and out or out[1] or false
