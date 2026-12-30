local path_reads = {}
do
  local field_work = 8192
  local function field_count(text)
    local sign, digits = ll(text)
    if not sign then return nil, 'ERR value is not an integer or out of range' end
    if sign == '-' or digits == '0' then
      return nil, 'ERR value is out of range, value must between 1 and 9223372036854775807'
    end
    return tonumber(digits)
  end
  local function field_groups(a, stride)
    local groups, i = {}, 3
    charge(#a, 96 * #a)
    while i <= #a do
      if i + 2 > #a or word(a[i + 1]) ~= 'fields' then return nil, SYNTAX end
      local count, err = field_count(a[i + 2])
      if not count then return nil, err end
      if count > floor((#a - i - 2) / stride) then return nil, SYNTAX end
      groups[#groups + 1] = {i, i + 3, count}
      i = i + 3 + count * stride
    end
    return groups
  end
  local function read_fields(raise, a, grouped)
    if #a < (grouped and 6 or 4) then return back(raise, unpack(a)) end
    local groups, err
    if grouped then
      groups, err = field_groups(a, 1)
    else
      charge(1, 192)
      groups = {{3, 4, #a - 3}}
    end
    if not groups then return fail(raise, err) end
    local out = {}
    charge(1, 192)
    for _, group in ipairs(groups) do
      local path, first, count = a[group[1]], group[2], group[3]
      for j = first, first + count - 1 do
        charge(field_work + #a[2] + #path + #a[j], 704)
        local row
        if grouped then
          row = back(raise, 'PHMGET', a[2], path, 'FIELDS', '1', a[j])
        else
          row = back(raise, 'PHGET', a[2], path, a[j])
        end
        if not ok(row) then return row end
        local value = row[1]
        if #row ~= 1 or (value ~= false and type(value) ~= 'string') then
          fault = fault or 'VRFAULT invalid named path field reply'
          return fail(raise, fault)
        end
        if value then charge(bulk(#value), #value * 4) end
        out[#out + 1] = value
      end
    end
    return out
  end
  path_reads.phget = function(raise, a) return read_fields(raise, a, false) end
  path_reads.phmget = function(raise, a) return read_fields(raise, a, true) end
  path_reads.phgetall = function(raise, a)
    charge(32 + (a[3] and #a[3] or 0), 256)
    local reply = back(raise, unpack(a))
    if not ok(reply) then return reply end
    -- One exact stored path is unsettled; account for it before ordering its fields.
    settle_native(reply, 0)
    return fields(reply, false)
  end
  local function write_group(a, path, first, count)
    local bytes = #a[path]
    for j = first, first + 2 * count - 1 do bytes = bytes + #a[j] end
    charge(field_work * count + bulk(bytes), 320 * count + 4 * bytes)
  end
  collection_bounds.phset = function(_, a)
    local i = 4
    local option = a[i] and word(a[i])
    if option == 'fnx' or option == 'fxx' then
      i = i + 1
      option = a[i] and word(a[i])
    end
    if option ~= 'fields' or not a[i + 1] then return nil, SYNTAX end
    local count, err = field_count(a[i + 1])
    if not count then return nil, err end
    if count ~= (#a - i - 1) / 2 then return nil, SYNTAX end
    write_group(a, 3, i + 2, count)
    return 0, 2, 0, 0
  end
  collection_bounds.phmset = function(_, a)
    local groups, err = field_groups(a, 2)
    if not groups then return nil, err end
    for _, group in ipairs(groups) do write_group(a, group[1], group[2], group[3]) end
    return 0, 2, 0, 0
  end
  collection_bounds.phdel = function(_, a)
    if #a < 3 then return nil, SYNTAX end
    local bytes = #a[3]
    for i = 4, #a do bytes = bytes + #a[i] end
    charge(field_work * (#a - 3) + bulk(bytes), 4 * bytes)
    return 0, 2, 0, 0
  end
  collection_bounds.phpathdel = function(_, a)
    if #a == 3 then return 1 + #a[3], 2, 0, 0 end
    if #a ~= 4 or word(a[4]) ~= 'withsubpaths' then return nil, SYNTAX end
    -- The native handler keeps a 64 KiB batch of path copies, plus at most the last stored path.
    return #a[3] + 32, 2, 0, #a[3] > 0 and 128 * 1024 or 0
  end
  controlled_writes.phpathdel = function(raise, a)
    local reply = back(raise, unpack(a))
    if type(reply) == 'number' then
      return reply, #a == 4 and floor((reply + 99) / 100) or 0
    end
    return reply
  end
end
