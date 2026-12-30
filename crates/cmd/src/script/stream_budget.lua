local stream_reads, controlled_writes = {}, {}
do
  -- A wide primary record can make even a seek that returns nothing walk many stored fields.
  local stream_seek_work, stream_page_work = 1000, 500
  local stream_last_id = '18446744073709551615-18446744073709551615'
  local function stream_fault(raise)
    fault = fault or 'VRFAULT invalid stream record reply'
    return fail(raise, fault)
  end
  local function settle_stream_record(record)
    if type(record) ~= 'table' or type(record[1]) ~= 'string' or type(record[2]) ~= 'table' then
      return false
    end
    local fields = record[2]
    -- account for each member, including empty strings, before examining its bytes.
    charge(#fields, #fields * 448)
    local bytes = #record[1]
    for i = 1, #fields do
      if type(fields[i]) ~= 'string' then return false end
      bytes = bytes + #fields[i]
    end
    charge(bulk(bytes), bytes * 4)
    return true, #fields + bulk(bytes), #fields * 448 + bytes * 4
  end
  local function stream_range(raise, a, _, name)
    if #a < 4 then return back(raise, unpack(a)) end
    local key, first, last = a[2], a[3], a[4]
    -- appending COUNT 0 preserves the native parsing and type checks without a record.
    charge(stream_seek_work + #a + #key + #first + #last, 384 + #a * 32)
    local probe = {}
    for i = 1, #a do probe[i] = a[i] end
    probe[#a + 1], probe[#a + 2] = 'COUNT', '0'
    local checked = back(raise, unpack(probe))
    local limit = #a == 4 and math.huge or tonumber(a[#a])
    if (type(checked) == 'table' and checked.err) or not limit or limit <= 0 then return checked end
    -- a valid existing stream answers COUNT 0 with a null array; a missing key answers [].
    -- use the first page for either, preserving the native empty reply.
    local out = {}
    charge(1, 192)
    local terminal = name == 'xrange' and stream_last_id or '0-0'
    for i = 1, limit do
      charge(stream_page_work + #key + #first + #last, 4 * 448 + 256)
      local page = back(raise, name, key, first, last, 'COUNT', '1')
      if not ok(page) then return page end
      local record = page[1]
      if not record then break end
      if not settle_stream_record(record) then return stream_fault(raise) end
      out[i] = record
      if record[1] == terminal then break end
      first = '(' .. record[1]
    end
    return out
  end
  local function stream_read_id(raise, key, id)
    -- XREAD checks the type of each stream before parsing that stream's ID.
    local length = back(raise, 'XLEN', key)
    if type(length) ~= 'number' then return length end
    if id == '$' or id == '+' then return true end
    if id == '>' then
      return fail(raise, 'ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.')
    end
    if id == '-' or byte(id, 1) == 40 then
      return fail(raise, 'ERR Invalid stream ID specified as stream command argument')
    end
    -- the inclusive start parser accepts the same ordinary IDs with a default sequence of 0.
    local checked = back(raise, 'XRANGE', key, id, '+', 'COUNT', '0')
    if type(checked) == 'table' and checked.err then return checked end
    return true
  end
  local function stream_read(raise, a, keys)
    local first_key = #a - 2 * #keys + 1
    local first_id = first_key + #keys
    local count = 0
    for i = 2, first_key - 2, 2 do count = math.max(0, tonumber(a[i + 1])) end
    local limit = count > 0 and count or math.huge
    for i, key in ipairs(keys) do
      local id = a[first_id + i - 1]
      charge(stream_seek_work + #key + #id + 16, 192)
      local checked = stream_read_id(raise, key, id)
      if checked ~= true then return checked end
    end
    charge(1, 192)
    local out, empty = {}, nil
    for i, key in ipairs(keys) do
      local id = a[first_id + i - 1]
      local tail = id == '+'
      local records
      for j = 1, limit do
        charge(stream_page_work + #key + #id, 7 * 448 + #key * 4 + 256)
        local page = back(raise, 'XREAD', 'COUNT', '1', 'STREAMS', key, id)
        if page == nil or page == false then
          empty = page
          break
        end
        if not ok(page) then return page end
        local list = type(page[1]) == 'table' and page[1][2]
        local record = type(list) == 'table' and list[1]
        if not settle_stream_record(record) then return stream_fault(raise) end
        if not records then
          records = {}
          out[#out + 1] = {key, records}
        end
        records[j] = record
        id = record[1]
        if tail or id == stream_last_id then break end
      end
    end
    if #out > 0 then return out end
    return empty
  end

  stream_reads.xrange, stream_reads.xrevrange = stream_range, stream_range
  stream_reads.xread = stream_read

  local exhausted_order = 'ERR The ID specified in XADD is equal or smaller than the target stream top item'
  local max_sequence = '18446744073709551615'
  local function paid_first(raise, key)
    charge(stream_seek_work + stream_page_work, 4 * 448 + 256)
    local page = back(raise, 'XRANGE', key, '-', '+', 'COUNT', '1')
    if not ok(page) then return nil, page end
    if #page == 0 then return false, 0, 0 end
    local valid, work, memory = settle_stream_record(page[1])
    if not valid then return nil, stream_fault(raise) end
    return page[1][1], work, memory
  end
  local function next_generated_id(raise, key)
    local first_id, work, memory = paid_first(raise, key)
    if first_id == nil then return nil, work end
    -- XINFO without FULL emits fixed metadata and two endpoints. Its first endpoint is paid
    -- again using the dimensions of the same record. Only its last endpoint is unsettled.
    charge(2 * stream_seek_work + work, 24 * 448 + memory)
    local info = back(raise, 'XINFO', 'STREAM', key)
    if not ok(info) then return nil, info end
    local last, generated
    for i = 1, #info, 2 do
      if info[i] == 'last-entry' then last = info[i + 1] end
      if info[i] == 'last-generated-id' then generated = info[i + 1] end
    end
    if last and not settle_stream_record(last) then return nil, stream_fault(raise) end
    if type(generated) ~= 'string' then return nil, stream_fault(raise) end
    local ms, sequence = match(generated, '^(%d+)-(%d+)$')
    if not sequence then return nil, stream_fault(raise) end
    if sequence == max_sequence then return add(ms, '1') .. '-0' end
    return ms .. '-' .. add(sequence, '1')
  end
  local function stream_mutation(raise, a, adding)
    if #a < (adding and 5 or 4) then return back(raise, unpack(a)) end
    local args, wildcard, mode, threshold = stream(a, adding)
    if not args then return fail(raise, wildcard) end
    local size = 0
    if adding then
      for i = 3, #args do size = size + #args[i] end
      charge(100 + #args + bulk(size), 4096 + 4 * size + 96 * #args)
    end
    local old_length
    if mode == 'maxlen' then
      local maxlen = int(threshold)
      local removed = 0
      if maxlen and maxlen >= 0 then
        removed = math.max(0, quantity('XLEN', args[2]) + (adding and 1 or 0) - maxlen)
      end
      charge(100 + removed, 0)
    elseif mode == 'minid' then
      charge(stream_seek_work, 0)
      if adding then
        old_length = quantity('XLEN', args[2])
        -- Keep the post-write lookup inside the precharge.
        charge(8, 128)
      end
    end
    local reply
    if wildcard then
      args[wildcard] = T .. '-*'
      reply = back(false, unpack(args))
      if type(reply) == 'table' and reply.err == exhausted_order then
        local id, err = next_generated_id(raise, args[2])
        if not id then return err end
        -- The order error comes before append or trim. Pay for the retry as another call.
        charge(100 + #args + bulk(size), 4096 + 4 * size + 96 * #args)
        args[wildcard] = id
        reply = back(raise, unpack(args))
      elseif type(reply) == 'table' and reply.err and raise then
        error(reply)
      end
    else
      reply = back(raise, unpack(args))
    end
    if mode == 'minid' then
      local removed
      if not adding and type(reply) == 'number' then removed = reply end
      if adding and type(reply) == 'string' then
        local length = native_call(true, 'XLEN', args[2])
        if type(length) ~= 'number' then return stream_fault(raise) end
        removed = math.max(0, old_length + 1 - length)
      end
      if removed then return reply, floor((removed + 99) / 100) end
    end
    if reply == false or type(reply) == 'number' or type(reply) == 'string' then return reply, 0 end
    return reply
  end
  controlled_writes.xadd = function(raise, a) return stream_mutation(raise, a, true) end
  controlled_writes.xtrim = function(raise, a) return stream_mutation(raise, a, false) end
  collection_bounds.xadd = function() return 1, 2, 41, 0 end
  collection_bounds.xtrim = function() return 1, 2, 0, 0 end
  collection_bounds.xdel = function(_, a)
    charge(stream_seek_work * math.max(0, #a - 1), 96 * #a)
    return 0, 2, 0, 0
  end
  collection_bounds.xdelex = function(_, a)
    local option = a[3] and word(a[3])
    local ids = option == 'keepref' and 4 or 3
    if option == 'delref' or option == 'acked' then
      return nil, "ERR consumer-group XDELEX forms are not allowed in a ValkeyRaft script"
    end
    if not a[ids] or word(a[ids]) ~= 'ids' then return nil, SYNTAX end
    local count = math.max(0, #a - ids - 1)
    charge(stream_seek_work * (count + 1), 128 * count)
    return 0, 2 + count, 0, 0
  end
  collection_bounds.xsetid = function()
    charge(stream_seek_work, 256)
    return 0, 2, 0, 0
  end
end
