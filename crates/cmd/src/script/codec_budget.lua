local json_input, msgpack_input
do
  local function limit_codec()
    error({err = 'ERR data shape has no ValkeyRaft codec budget'}, 0)
  end
  -- the decoder fills an object or map without a guard: its keys can all share one hash
  local function pairs_of(count)
    charge(floor(count * count / 64), 0)
  end
  json_input = function(text)
    charge(#text + 1, #text * 48 + 256)
    local depth, quoted, escaped, members = 0, false, false, {}
    for i = 1, #text do
      local c = byte(text, i)
      if escaped then
        escaped = false
      elseif quoted then
        if c == 92 then escaped = true
        elseif c == 34 then quoted = false end
      elseif c == 34 then
        quoted = true
      elseif c == 123 or c == 91 then
        depth = depth + 1
        if depth > 32 then limit_codec() end
        members[depth] = 0
      elseif c == 58 and depth > 0 then
        members[depth] = members[depth] + 1
      elseif c == 125 or c == 93 then
        if depth == 0 then limit_codec() end
        pairs_of(members[depth])
        depth = depth - 1
      end
    end
  end
  local msgpack_numbers = {
    [0xca]=4, [0xcb]=8, [0xcc]=1, [0xcd]=2, [0xce]=4, [0xcf]=8,
    [0xd0]=1, [0xd1]=2, [0xd2]=4, [0xd3]=8,
  }
  local msgpack_strings = {[0xc4]=1, [0xc5]=2, [0xc6]=4, [0xd9]=1, [0xda]=2, [0xdb]=4}
  local msgpack_groups = {[0xdc]=2, [0xdd]=4, [0xde]=2, [0xdf]=4}
  -- pays for count values from an offset on, and for no byte that the native call does not read
  msgpack_input = function(text, offset, count)
    charge(1, 512)
    if offset < 0 or offset > #text then return end
    local at, top, left = offset + 1, 0, {}
    local function consume(size)
      if size > #text - at + 1 then limit_codec() end
      charge(size, 64 * size)
      at = at + size
    end
    local function length(size)
      local start, result = at, 0
      consume(size)
      for i = start, at - 1 do result = result * 256 + byte(text, i) end
      return result
    end
    while at <= #text and count > 0 do
      charge(1, 64)
      local marker = byte(text, at)
      at = at + 1
      if top > 0 then left[top] = left[top] - 1 end
      local children = 0
      if marker < 0x80 or marker >= 0xe0 or marker == 0xc0 or marker == 0xc2 or marker == 0xc3 then
      elseif marker < 0x90 then children = 2 * (marker - 0x80)
      elseif marker < 0xa0 then children = marker - 0x90
      elseif marker < 0xc0 then consume(marker - 0xa0)
      elseif msgpack_numbers[marker] then consume(msgpack_numbers[marker])
      elseif msgpack_strings[marker] then consume(length(msgpack_strings[marker]))
      elseif msgpack_groups[marker] then
        children = length(msgpack_groups[marker])
        if marker >= 0xde then
          pairs_of(children)
          children = 2 * children
        end
      else
        limit_codec()
      end
      if children > #text - at + 1 then limit_codec() end
      if children > 0 then
        top = top + 1
        if top > 32 then limit_codec() end
        left[top] = children
      else
        while top > 0 and left[top] == 0 do top = top - 1 end
        if top == 0 then count = count - 1 end
      end
    end
    if top > 0 then limit_codec() end
  end
end
