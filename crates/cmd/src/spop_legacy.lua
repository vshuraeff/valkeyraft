local m = redis.pcall('SMEMBERS', KEYS[1])
if m.err then return m end
local n = #m
local count = math.min(tonumber(ARGV[2] or '1'), n)
if count == 0 then
  if ARGV[2] then return {} end
  return false
end
table.sort(m, function(a, b)
  for i = 1, math.min(#a, #b) do
    local x, y = string.byte(a, i), string.byte(b, i)
    if x ~= y then return x < y end
  end
  return #a < #b
end)
local x = tonumber(ARGV[1])
for i = 1, count do
  x = (x * 48271) % 2147483647
  local j = i + x % (n - i + 1)
  m[i], m[j] = m[j], m[i]
end
for i = 1, count, 1000 do
  redis.call('SREM', KEYS[1], unpack(m, i, math.min(i + 999, count)))
end
