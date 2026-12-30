local n = #ARGV
local db, x, ts = tonumber(ARGV[n - 5]), tonumber(ARGV[n - 4]), tonumber(ARGV[n - 3])
local binding, readonly, expected = ARGV[n - 2], ARGV[n - 1] == '1', ARGV[n]
local account = '__ACCOUNT__'
local max_work, max_memory = __WORK_LIMIT__, __MEMORY_LIMIT__
local work, memory, stopped = max_work, max_memory, false
local ready = n >= 6 and db and db >= 0 and db < 16 and x and ts
local argv, declared = {}, {}
local sentinel = {}
local allocation_fault = false
local function debit(steps, bytes)
  -- a negative amount or NaN would add to the account, so it ends the script as well
  if stopped or not (steps >= 0 and steps <= work and bytes >= 0 and bytes <= memory) then
    stopped = true
    return false
  end
  work, memory = work - steps, memory - bytes
  return true
end
local function charge(steps, bytes)
  if not debit(steps, bytes) then error(sentinel, 0) end
  return true
end
if ready and binding ~= '' then
  call('SELECT', '16')
  local saved = call('HMGET', account, 'entry', 'work', 'memory', 'stopped')
  call('SELECT', db)
  ready = saved[1] == binding and (saved[4] == '0' or saved[4] == '1')
  work, memory = tonumber(saved[2]), tonumber(saved[3])
  stopped = saved[4] == '1'
  ready = ready and work and work >= 0 and work <= max_work
    and memory and memory >= 0 and memory <= max_memory
end
-- the work of copying or hashing that many bytes natively
local function bulk(bytes)
  return floor(bytes / 64)
end
local function save_budget()
  if binding == '' then return end
  call('SELECT', '16')
  call('HSET', account, 'work', work, 'memory', memory, 'stopped', stopped and '1' or '0')
  call('SELECT', db)
end
local function load_input()
  local size = 96 * (n - 6 + #KEYS)
  for i = 1, n - 6 do size = size + #ARGV[i] end
  for i = 1, #KEYS do size = size + #KEYS[i] end
  charge(n + #KEYS, size)
  for i = 1, n - 6 do argv[i] = ARGV[i] end
  for i = 1, #KEYS do declared[KEYS[i]] = true end
end
-- converting or comparing a string reads it to its end, natively and without a charge
local function operand(v)
  if type(v) == 'string' and #v > 255 then charge(floor(#v / 256), 0) end
  return v
end
-- valkey's message for a wrong argument of a library function. level: the client's call
local function bad_argument(i, name, want, got, level)
  error('bad argument #' .. i .. " to '" .. name .. "' (" .. want .. ' expected, got ' .. got .. ')', level)
end
-- the library function that the client called uses this and the next one itself
local function check_type(v, want, i, name)
  if type(v) ~= want then bad_argument(i, name, want, type(v), 4) end
end
-- a number as the C code of Valkey's Lua reads it: cut to a 64-bit integer, where amd64, the only
-- platform of the profile, makes the lowest one of NaN and of all that does not fit, and int: the low
-- 32 bits of that. a count that is charged and the native call both take the result, so neither can
-- see another number than the other
local function integer_argument(v, i, name, default, int)
  if v == nil and default then return default end
  local n = tonumber(operand(v))
  if not n then bad_argument(i, name, 'number', type(v), 4) end
  if not (n >= -2^63 and n < 2^63) then n = -2^63 end
  n = n < 0 and math.ceil(n) or floor(n)
  if not int then return n end
  n = n % 2^32
  return n < 2^31 and n or n - 2^32
end
-- a native function that converts its arguments to numbers. name: they have to be numbers, the first
-- ones of them (needs) or all, one at least
local function numeric(f, name, needs)
  return function(...)
    local count, values = select('#', ...), nil
    local a, b = ...
    if count < 3 then
      operand(a)
      operand(b)
    else
      charge(count, 32 * count)
      values = {...}
      for i = 1, count do operand(values[i]) end
    end
    if name then
      for i = 1, needs or math.max(count, 1) do
        local v = a
        if i == 2 then v = b elseif i > 2 then v = values[i] end
        if type(v) ~= 'number' and not tonumber(v) then
          bad_argument(i, name, 'number', i > count and 'no value' or type(v), 3)
        end
      end
    end
    return f(...)
  end
end
-- an error of an inserted function names the line of the client's expression that called it
local function misuse(doing, kind)
  error('attempt to ' .. doing .. ' a ' .. kind .. ' value', 3)
end
local function concat_values(a, b)
  charge(1, 128)
  local x = type(a) == 'number' and tostring(a) or a
  local y = type(b) == 'number' and tostring(b) or b
  if type(x) ~= 'string' then misuse('concatenate', type(x)) end
  if type(y) ~= 'string' then misuse('concatenate', type(y)) end
  local size = #x + #y
  charge(bulk(size), 2 * size)
  return a .. b
end
local function checked(handler_ran, ok, ...)
  if not ok and not handler_ran() and (...) == 'not enough memory' then allocation_fault = true end
  if stopped or allocation_fault then error(sentinel, 0) end
  return ok, ...
end
-- valkey's pcall gives the text of an error table. xpcall gives its handler the table
local function error_text(ok, ...)
  if ok then return ok, ... end
  local e = ...
  local text = type(e) == 'table' and rawget(e, 'err')
  if type(text) == 'string' or type(text) == 'number' then e = text end
  return ok, e
end
local function checked_pcall(f, ...)
  local count = select('#', ...)
  charge(1, 256 + 32 * count)
  if type(f) ~= 'function' then return false, 'attempt to call a ' .. type(f) .. ' value' end
  local args, ran = {...}, false
  return error_text(checked(function() return ran end, xpcall(
    function() return f(unpack(args, 1, count)) end,
    function(e) ran = true return e end)))
end
local function checked_xpcall(f, ...)
  charge(1, 192)
  if select('#', ...) == 0 then error("bad argument #2 to 'xpcall' (value expected)", 2) end
  local handler, ran = (...), false
  return checked(function() return ran end, xpcall(f, function(e)
    ran = true
    if stopped then return e end
    return handler(e)
  end))
end
