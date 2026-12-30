local function string_size(value)
  local kind = type(value)
  if kind == 'string' then return #value end
  if kind == 'number' then return 64 end
  return 0
end
local function refuse_string(msg)
  error({err = 'ERR ' .. msg .. ' in a ValkeyRaft script'}, 0)
end
-- the text of a string argument. the library function that the client called uses this itself
local function string_argument(value, i, name)
  local kind = type(value)
  if kind == 'string' then return value end
  if kind ~= 'number' then bad_argument(i, name, 'string', kind, 4) end
  charge(1, 128)
  return tostring(value)
end
for _, name in ipairs({'lower', 'upper', 'reverse'}) do
  local f = string[name]
  s[name] = function(text)
    text = string_argument(text, 1, name)
    charge(1 + bulk(#text), #text * 3 + 128)
    return f(text)
  end
end
s.sub = function(text, first, last)
  text = string_argument(text, 1, 'sub')
  charge(1 + bulk(#text), #text * 3 + 128)
  first = integer_argument(first, 2, 'sub')
  last = integer_argument(last, 3, 'sub', -1)
  return string.sub(text, first, last)
end
s.len = function(text)
  charge(1, 128)
  return #string_argument(text, 1, 'len')
end
s.char = numeric(function(...)
  local count = select('#', ...)
  charge(count + 1, count * 8 + 128)
  return string.char(...)
end)
s.byte = function(text, first, last)
  text = string_argument(text, 1, 'byte')
  local size = #text
  first = integer_argument(first, 2, 'byte', 1)
  last = integer_argument(last, 3, 'byte', first)
  local a, b = first, last
  if a < 0 then a = size + a + 1 end
  if b < 0 then b = size + b + 1 end
  local count = math.max(0, min(size, b) - math.max(1, a) + 1)
  if count > 4096 then charge(math.huge, 0) end
  charge(count + 1, count * 32 + 128)
  return string.byte(text, first, last)
end
s.rep = function(text, count)
  text = string_argument(text, 1, 'rep')
  count = integer_argument(count, 2, 'rep', nil, true)
  local size = (#text + 1) * math.max(count, 0)
  charge(1 + bulk(size), size * 3 + 128)
  return string.rep(text, count)
end
s.format = function(fmt, ...)
  fmt = string_argument(fmt, 1, 'format')
  if #fmt > 1024 then refuse_string('invalid string format') end
  local i, arg, size = 1, 0, #fmt
  charge(#fmt, 256)
  while i <= #fmt do
    local at = string.find(fmt, '%', i, true)
    if not at then break end
    if byte(fmt, at + 1) == 37 then
      i = at + 2
    else
      local from, last, width, precision, kind =
        string.find(fmt, '^[-+ #0]*(%d?%d?)(%.?%d?%d?)([sqdioxXuceEfgG])', at + 1)
      if not from then refuse_string('unsupported string format') end
      arg = arg + 1
      local value = select(arg, ...)
      local upper
      if kind == 's' then upper = string_size(value)
      elseif kind == 'q' then upper = 4 * string_size(value) + 2
      else
        operand(value)
        upper = 520
      end
      size = size + math.max(tonumber(width) or 0, upper)
      i = last + 1
    end
  end
  charge(bulk(size), size * 4 + 256)
  return string.format(fmt, ...)
end

local binary = {}
do
  local struct_widths = {b = 1, B = 1, h = 2, H = 2, l = 8, L = 8, T = 8, f = 4, d = 8, x = 1}
  local function struct_layout(fmt, mode, ...)
    if type(fmt) ~= 'string' or #fmt > 1024 or string.find(fmt, char(0), 1, true) then
      refuse_string('invalid struct format')
    end
    charge(#fmt, 128)
    local i, arg, fields, bytes, align, scans_input, dynamic = 1, 1, 0, 0, 1, false, false
    while i <= #fmt do
      local option = string.sub(fmt, i, i)
      i = i + 1
      local width = struct_widths[option]
      if option == 'i' or option == 'I' or option == 'c' or option == '!' then
        local digits = match(fmt, '^%d+', i)
        if digits then i = i + #digits end
        local explicit = digits and tonumber(digits)
        if option == '!' then
          align = explicit or 8
          if align < 1 or align >= 2147483648 then refuse_string('invalid struct alignment') end
        elseif option == 'c' then
          width = explicit or 1
          if width >= 2147483648 then refuse_string('invalid struct field width') end
        else
          width = explicit or 4
          if width < 1 or width > 8 then refuse_string('invalid struct integer width') end
        end
      elseif option == 's' then
        width = 0
      elseif not width and option ~= ' ' and option ~= '<' and option ~= '>' then
        refuse_string('invalid struct format option')
      end
      if width then
        local padding = (option == 'c' or width == 0) and 0 or min(width, align) - 1
        if width == 0 then
          if mode == 'unpack' then
            scans_input = true
            if option == 'c' then dynamic = true end
          elseif mode == 'pack' then
            width = string_size(select(arg, ...)) + (option == 's' and 1 or 0)
          else
            refuse_string('dynamic struct field without a proven bound')
          end
        elseif mode == 'pack' and option ~= 'c' and option ~= 'x' then
          local value = tonumber(operand((select(arg, ...))))
          if not value or value ~= value
              or (option == 'f' and math.abs(value) > 3.4028234663852886e38)
              or (option == 'd' and math.abs(value) == math.huge)
              or (option ~= 'f' and option ~= 'd' and (value < -2^63 or value >= 2^64)) then
            refuse_string('numeric struct field outside its supported range')
          end
        end
        bytes = bytes + padding + width
        if option ~= 'x' then fields, arg = fields + 1, arg + 1 end
      end
    end
    return bytes, fields, scans_input, dynamic
  end
  local function unpack_dynamic(fmt, data, start)
    -- Use the native decoder for fixed fields. Check a c0 length against the remaining
    -- data before converting it, including when the preceding field was a float or string.
    local i, endian, align, pos, output = 1, '', '', start, {}
    while i <= #fmt do
      local first, option = i, fmt:sub(i, i)
      i = i + 1
      if option == 'c' or option == 'i' or option == 'I' or option == '!' then
        local digits = match(fmt, '^%d+', i)
        if digits then i = i + #digits end
      end
      local token = fmt:sub(first, i - 1)
      if option == '<' or option == '>' then
        endian = token
      elseif option == '!' then
        struct.size(token)
        align = token
      elseif option == 'c' and tonumber(token:sub(2)) == 0 then
        local length = tonumber(output[#output])
        if not length then error("format 'c0' needs a previous size", 0) end
        if not (length > -1 and length < #data - pos + 2) then
          error("bad argument #2 to 'unpack' (data string too short)", 0)
        end
        length = math.max(0, floor(length))
        output[#output] = data:sub(pos, pos + length - 1)
        pos = pos + length
      elseif option == 'x' then
        pos = struct.unpack(endian .. align .. token, data, pos)
      elseif option ~= ' ' then
        local value
        value, pos = struct.unpack(endian .. align .. token, data, pos)
        output[#output + 1] = value
      end
    end
    output[#output + 1] = pos
    return unpack(output)
  end
  binary.pack = function(fmt, ...)
    local bytes, fields = struct_layout(fmt, 'pack', ...)
    charge(bulk(bytes) + fields, bytes * 4 + fields * 64 + 256)
    return struct.pack(fmt, ...)
  end
  binary.unpack = function(fmt, data, start)
    local bytes, fields, scans_input, dynamic = struct_layout(fmt, 'unpack')
    start = integer_argument(start, 3, 'unpack', 1)
    if start < 1 or start >= 2^31 then refuse_string('invalid struct offset') end
    local size = string_size(data)
    bytes = scans_input and math.max(0, size - start + 1) or min(bytes, size)
    charge(bulk(bytes) + fields, bytes * 3 + fields * 192 + 256)
    if dynamic then
      charge(16 * #fmt, 64 * #fmt)
      if type(data) == 'number' then data = tostring(data) end
      if type(data) ~= 'string' then return struct.unpack('', data, start) end
      return unpack_dynamic(fmt, data, start)
    end
    return struct.unpack(fmt, data, start)
  end
  binary.size = function(fmt)
    local _, fields = struct_layout(fmt, 'size')
    charge(fields + 1, 128)
    return struct.size(fmt)
  end
end
