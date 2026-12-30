local function raised_reply_bytes(value)
  local kind = type(value)
  if kind == 'string' then return 192 + #value * 4 end
  if kind ~= 'table' then return 192 end
  -- Valkey copies these raw fields before formatting a raised table. Other fields
  -- do not reach the converter, and numeric fields have bounded decimal text.
  local bytes = 192
  for _, field in ipairs({'err', 'source', 'line'}) do
    local item = rawget(value, field)
    local kind = type(item)
    if kind == 'string' then bytes = bytes + #item * 4 end
    if kind == 'number' then bytes = bytes + 64 end
  end
  return bytes
end
return function(identity, factory)
  if not ready or identity ~= expected then return {err = 'VRFAULT invalid script invocation'} end
  if stopped then return {err = 'ERR ValkeyRaft script budget exceeded'} end
  local trapped = false
  local ok, value = xpcall(function()
    load_input()
    local body = factory(unpack(SHADOW, 1, COUNT))
    -- the tail call leaves no frame of the guard as the body's caller, where error(text, 2) looks
    local value = (function() return body() end)()
    local bytes, protected = measured_reply(value, 0, not fault and 'root' or nil)
    charge(bulk(bytes), bytes)
    return protected or value
  end, function(e)
    trapped = true
    return trap(e)
  end)
  if allocation_fault or (not ok and not trapped and value == 'not enough memory') then
    return {err = 'OOM ValkeyRaft Lua allocation failed'}
  end
  if not ok and not fault and not stopped then
    local bytes = raised_reply_bytes(value)
    debit(bulk(bytes), bytes)
  end
  save_budget()
  if fault then return finish(ok, value) end
  if stopped then return {err = 'ERR ValkeyRaft script budget exceeded'} end
  return finish(ok, value)
end
end)()
