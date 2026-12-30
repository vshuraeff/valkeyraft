-- Pattern control flow adapted from Lua 5.1.5 lstrlib.c.
-- Copyright (C) 1994-2012 Lua.org, PUC-Rio. All rights reserved.
-- Permission is hereby granted, free of charge, to any person obtaining a copy of this software
-- and associated documentation files (the "Software"), to deal in the Software without
-- restriction, including without limitation the rights to use, copy, modify, merge, publish,
-- distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom
-- the Software is furnished to do so, subject to the following conditions:
--
-- The above copyright notice and this permission notice shall be included in all copies or
-- substantial portions of the Software.
--
-- THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING
-- BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
-- NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
-- DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
-- FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
do
  local unfinished, position_capture = -1, -2
  local function class_end(pattern, at)
    local tag = byte(pattern, at)
    local i = at + 1
    if tag == 37 then
      if i > #pattern then error("malformed pattern (ends with '%')", 0) end
      return i + 1
    elseif tag == 91 then
      if byte(pattern, i) == 94 then i = i + 1 end
      repeat
        charge(1, 0)
        local b = byte(pattern, i)
        if not b then error("malformed pattern (missing ']')", 0) end
        i = i + 1
        if b == 37 and i <= #pattern then i = i + 1 end
      until byte(pattern, i) == 93
      return i + 1
    end
    return i
  end

  local function matcher(text, pattern, allow_anchor)
    charge(#pattern + 1, 1024)
    -- lua 5.1 patterns end at the first zero byte. plain find uses the whole needle.
    local zero = string.find(pattern, '\0', 1, true)
    if zero then
      charge(zero, 128 + 3 * zero)
      pattern = string.sub(pattern, 1, zero - 1)
    end
    local anchored = allow_anchor and byte(pattern, 1) == 94
    local origin, size = anchored and 2 or 1, #text
    local atoms, captures = {}, {}

    local function atom_end(p)
      local cached = atoms[p]
      if cached then return p + #cached - 2 end
      local last = class_end(pattern, p)
      local length = last - p
      if length > 1 then
        charge(length, 128 + 4 * length)
        atoms[p] = '^' .. string.sub(pattern, p, last - 1) .. '$'
      end
      return last
    end
    local function matches(p, character)
      local atom = atoms[p]
      if atom then
        -- the native call can only test one byte against one bounded class.
        charge(#atom + 1, 64)
        return string.find(char(character), atom) ~= nil
      end
      local tag = byte(pattern, p)
      charge(1, 0)
      return tag == 46 or tag == character
    end
    local function balanced(i, p)
      local open, close = byte(pattern, p + 2), byte(pattern, p + 3)
      if not close then error('unbalanced pattern', 0) end
      if byte(text, i) ~= open then return nil end
      local level = 1
      for at = i + 1, size do
        charge(1, 0)
        local character = byte(text, at)
        if character == close then
          level = level - 1
          if level == 0 then return at + 1 end
        elseif character == open then
          level = level + 1
        end
      end
    end
    local function captured(i, code)
      local capture = captures[code - 48]
      if not capture or capture[2] == unfinished then error('invalid capture index', 0) end
      local first, length = capture[1], capture[2]
      if length < 0 or length > size - i + 1 then return nil end
      charge(length, 0)
      for offset = 0, length - 1 do
        if byte(text, first + offset) ~= byte(text, i + offset) then return nil end
      end
      return i + length
    end
    local function here(i, p, depth)
      -- bound the lua stack even when the entry has work left.
      if depth > 128 then charge(math.huge, 0) end
      while true do
        charge(1, 0)
        local tag, next_byte = byte(pattern, p), byte(pattern, p + 1)
        if not tag then return i end
        if tag == 40 then
          if #captures == 32 then error('too many captures', 0) end
          local index, position = #captures + 1, next_byte == 41
          charge(1, 112)
          captures[index] = {i, position and position_capture or unfinished}
          local result = here(i, p + (position and 2 or 1), depth + 1)
          if not result then captures[index] = nil end
          return result
        elseif tag == 41 then
          local index = #captures
          charge(index, 0)
          while index > 0 and captures[index][2] ~= unfinished do index = index - 1 end
          if index == 0 then error('invalid pattern capture', 0) end
          local capture = captures[index]
          capture[2] = i - capture[1]
          local result = here(i, p + 1, depth + 1)
          if not result then capture[2] = unfinished end
          return result
        elseif tag == 36 and not next_byte then
          if i > size then return i end
          return nil
        elseif tag == 37 and next_byte == 98 then
          i, p = balanced(i, p), p + 4
          if not i then return nil end
        elseif tag == 37 and next_byte == 102 then
          local bracket = p + 2
          if byte(pattern, bracket) ~= 91 then error("missing '[' after '%f' in pattern", 0) end
          p = atom_end(bracket)
          if matches(bracket, byte(text, i - 1) or 0) or not matches(bracket, byte(text, i) or 0) then
            return nil
          end
        elseif tag == 37 and next_byte and next_byte >= 48 and next_byte <= 57 then
          i, p = captured(i, next_byte), p + 2
          if not i then return nil end
        else
          local after = atom_end(p)
          local repeat_byte = byte(pattern, after)
          local matched = i <= size and matches(p, byte(text, i))
          if repeat_byte == 63 then
            if matched then
              local result = here(i + 1, after + 1, depth + 1)
              if result then return result end
            end
            p = after + 1
          elseif repeat_byte == 42 or repeat_byte == 43 then
            if repeat_byte == 43 and not matched then return nil end
            local first, last = i + (repeat_byte == 43 and 1 or 0), i + (matched and 1 or 0)
            while last <= size and matches(p, byte(text, last)) do last = last + 1 end
            for at = last, first, -1 do
              local result = here(at, after + 1, depth + 1)
              if result then return result end
            end
            return nil
          elseif repeat_byte == 45 then
            while true do
              local result = here(i, after + 1, depth + 1)
              if result then return result end
              if i > size or not matches(p, byte(text, i)) then return nil end
              i = i + 1
            end
          else
            if not matched then return nil end
            i, p = i + 1, after
          end
        end
      end
    end
    return function(start)
      charge(#captures, 0)
      for i = #captures, 1, -1 do captures[i] = nil end
      return here(start, origin, 1), captures
    end, anchored
  end

  local function bounded_pattern(pattern)
    if #pattern > 1024 then refuse_string('string pattern exceeds the size limit') end
    return pattern
  end
  local function piece(text, first, ending)
    local length = ending - first
    charge(length + 1, 192 + 4 * length)
    return string.sub(text, first, ending - 1)
  end
  local function capture_value(captures, index, text, first, ending)
    local capture = captures[index]
    if not capture then
      if index == 1 and #captures == 0 then return piece(text, first, ending) end
      error('invalid capture index', 0)
    end
    local from, length = capture[1], capture[2]
    if length == unfinished then error('unfinished capture', 0) end
    if length == position_capture then return from end
    return piece(text, from, from + length)
  end
  local function capture_values(captures, text, first, ending)
    if #captures == 0 then
      if first then return piece(text, first, ending) end
      return
    end
    charge(#captures, 128 + 32 * #captures)
    local values = {}
    for i = 1, #captures do
      values[i] = capture_value(captures, i, text, first, ending)
    end
    return unpack(values)
  end
  local function literal_pattern(pattern)
    charge(#pattern + 1, 0)
    for i = 1, #pattern do
      local b = byte(pattern, i)
      if b == 0 then break end
      if b == 94 or b == 36 or b == 42 or b == 43 or b == 63
          or b == 46 or b == 40 or b == 91 or b == 37 or b == 45 then
        return false
      end
    end
    return true
  end
  local function literal_find(text, pattern, initial)
    charge(1, 0)
    for at = initial, #text - #pattern + 1 do
      local equal = true
      for offset = 1, #pattern do
        charge(1, 0)
        if byte(text, at + offset - 1) ~= byte(pattern, offset) then
          equal = false
          break
        end
      end
      if equal then return at, at + #pattern - 1 end
    end
    return nil
  end
  local function search(finding, text, pattern, initial, plain)
    if initial < 0 then initial = #text + initial + 1 end
    initial = min(#text + 1, math.max(1, initial))
    if finding and (plain or literal_pattern(pattern)) then return literal_find(text, pattern, initial) end
    local attempt, anchored = matcher(text, pattern, true)
    for at = initial, anchored and initial or #text + 1 do
      local ending, captures = attempt(at)
      if ending then
        if finding then return at, ending - 1, capture_values(captures, text) end
        return capture_values(captures, text, at, ending)
      end
    end
    return nil
  end
  for _, name in ipairs({'find', 'match'}) do
    s[name] = function(text, pattern, initial, plain)
      text = string_argument(text, 1, name)
      pattern = bounded_pattern(string_argument(pattern, 2, name))
      initial = integer_argument(initial, 3, name, 1)
      return search(name == 'find', text, pattern, initial, plain)
    end
  end
  s.gmatch = function(text, pattern)
    text = string_argument(text, 1, 'gmatch')
    pattern = bounded_pattern(string_argument(pattern, 2, 'gmatch'))
    local attempt = matcher(text, pattern, false)
    local next_start = 1
    return function()
      charge(1, 0)
      for at = next_start, #text + 1 do
        local ending, captures = attempt(at)
        if ending then
          next_start = math.max(at + 1, ending)
          return capture_values(captures, text, at, ending)
        end
      end
    end
  end
  s.gfind = s.gmatch

  local function append(out, value)
    if type(value) == 'number' then
      charge(1, 128)
      value = tostring(value)
    end
    -- reserve the piece's table slot and its eventual copy by concat.
    charge(#value + 1, 128 + 3 * #value)
    out[#out + 1] = value
  end
  local function replacement_text(out, replacement, captures, text, start, ending)
    local first, at = 1, 1
    charge(#replacement + 1, 0)
    while at <= #replacement do
      if byte(replacement, at) == 37 then
        if at > first then append(out, piece(replacement, first, at)) end
        local code = byte(replacement, at + 1) or 0
        if code == 48 then
          append(out, piece(text, start, ending))
        elseif code >= 49 and code <= 57 then
          append(out, capture_value(captures, code - 48, text, start, ending))
        else
          charge(1, 64)
          append(out, char(code))
        end
        at = at + 1
        first = at + 1
      end
      at = at + 1
    end
    if at > first then append(out, piece(replacement, first, at)) end
  end
  local function replace(out, replacement, kind, captures, text, start, ending)
    if kind == 'string' then
      replacement_text(out, replacement, captures, text, start, ending)
      return
    end
    local value
    if kind == 'table' then
      value = replacement[capture_value(captures, 1, text, start, ending)]
    else
      value = replacement(capture_values(captures, text, start, ending))
    end
    if not value then value = piece(text, start, ending) end
    local shape = type(value)
    if shape ~= 'string' and shape ~= 'number' then
      error('invalid replacement value (a ' .. shape .. ')', 0)
    end
    append(out, value)
  end
  s.gsub = function(text, pattern, replacement, limit)
    text = string_argument(text, 1, 'gsub')
    pattern = bounded_pattern(string_argument(pattern, 2, 'gsub'))
    limit = integer_argument(limit, 4, 'gsub', #text + 1, true)
    local kind = type(replacement)
    if kind == 'number' then
      replacement, kind = string_argument(replacement, 3, 'gsub'), 'string'
    end
    if kind ~= 'string' and kind ~= 'function' and kind ~= 'table' then
      error("bad argument #3 to 'gsub' (string/function/table expected)", 2)
    end
    if limit < 1 then return text, 0 end
    local attempt, anchored = matcher(text, pattern, true)
    charge(1, 256)
    local at, copied, count, out = 1, 1, 0, {}
    while at <= #text + 1 and count < limit do
      local ending, captures = attempt(at)
      if ending then
        if at > copied then append(out, piece(text, copied, at)) end
        replace(out, replacement, kind, captures, text, at, ending)
        count, copied = count + 1, ending
      end
      at = ending and math.max(at + 1, ending) or at + 1
      if anchored then break end
    end
    if count == 0 then return text, 0 end
    if copied <= #text then append(out, piece(text, copied, #text + 1)) end
    return concat(out), count
  end
end
