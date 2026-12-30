-- a token-preserving transform over the Lua 5.1 grammar. the native compiler has already
-- validated the source. a grammar difference or failed rewrite rejects the entire body.
local function transform(body)
  local find, sub, match = string.find, string.sub, string.match
  local concat = table.concat
  local function unsupported() error('unsupported Lua construct', 0) end
  local tokens, names = {}, {}
  local keywords = {
    ['and']=true, ['break']=true, ['do']=true, ['else']=true, ['elseif']=true, ['end']=true,
    ['false']=true, ['for']=true, ['function']=true, ['if']=true, ['in']=true, ['local']=true,
    ['nil']=true, ['not']=true, ['or']=true, ['repeat']=true, ['return']=true, ['then']=true,
    ['true']=true, ['until']=true, ['while']=true,
  }
  local function long(i)
    local level = match(body, '^%[(=*)%[', i)
    if level then
      local _, last = find(body, ']' .. level .. ']', i + #level + 2, true)
      if not last then unsupported() end
      return last
    end
  end
  local i = 1
  while i <= #body do
    local first, c = i, sub(body, i, i)
    local _, last = find(body, '^%s+', i)
    local kind
    if last then
      i = last + 1
    elseif sub(body, i, i + 1) == '--' then
      i = (long(i + 2) or (find(body, '[\r\n]', i + 2) or #body + 1) - 1) + 1
    elseif c == '"' or c == "'" then
      i = i + 1
      while i <= #body do
        local ch = sub(body, i, i)
        i = i + 1
        if ch == c then break end
        if ch == '\\' then i = i + 1 end
      end
      kind = 'string'
    elseif c == '[' and long(i) then
      i = long(i) + 1
      kind = 'string'
    elseif match(c, '[%a_]') then
      _, last = find(body, '^[%a_][%w_]*', i)
      i = last + 1
      local name = sub(body, first, last)
      names[name] = true
      kind = keywords[name] and name or 'name'
    elseif match(c, '%d') or (c == '.' and match(sub(body, i + 1, i + 1), '%d')) then
      _, last = find(body, '^[%d.]+', i)
      i = last + 1
      if match(sub(body, i, i), '[eE]') and match(sub(body, i + 1, i + 1), '[+-]') then
        i = i + 2
      end
      _, last = find(body, '^[%w_]*', i)
      i = last + 1
      kind = 'number'
    else
      kind = match(body, '^%.%.%.', i) or match(body, '^%.%.', i) or match(body, '^[=~<>]=', i) or c
      i = i + #kind
    end
    if kind then
      if #tokens == 16000 then unsupported() end
      tokens[#tokens + 1] = {kind = kind, first = first, last = i - 1}
    end
  end
  -- use names absent from the source so it can neither bind nor call the inserted helpers
  local function private(name)
    while names[name] do name = name .. '_' end
    return name
  end
  local len, index, method = private('__vr_len'), private('__vr_index'), private('__vr_method')
  local charge, cat = private('__vr_charge'), private('__vr_concat')
  local slots, tracked = private('__vr_slots'), private('__vr_track')
  local write, operand = private('__vr_write'), private('__vr_operand')
  local collect = private('__vr_collect')
  tokens[#tokens + 1] = {kind = 'eof', first = #body + 1, last = #body}
  i = 1
  local function peek()
    return tokens[i] and tokens[i].kind or 'eof'
  end
  local function take(kind)
    if peek() ~= kind then return end
    local at = i
    i = i + 1
    return at
  end
  local function need(kind)
    return take(kind) or unsupported()
  end
  local function open(at, value)
    local t = tokens[at]
    if not t.open then t.open = {} end
    t.open[#t.open + 1] = ' ' .. value .. '('
  end
  local function edit(at, value)
    tokens[at].edit = value
  end
  local function close(at)
    local t = tokens[at]
    t.close = (t.close or '') .. ')'
  end
  local function wrap(first, last, value)
    open(first, value)
    close(last)
  end
  -- a statement pays for its own tokens: they bound the operators and calls it runs. a vararg
  -- copies up to a full stack, so each one counts as 32 tokens. blocks inside a statement pay for
  -- themselves
  local varargs, inner = 0, 0
  local function weight()
    return i + varargs
  end
  local function meter(at)
    local t, cost = tokens[at], {tokens = 0}
    if not t.meters then t.meters = {} end
    t.meters[#t.meters + 1] = cost
    return cost
  end
  local function quoted(at)
    return "'" .. sub(body, tokens[at].first, tokens[at].last) .. "'"
  end
  local expr, block
  local function weighed(limit)
    local from, nested = weight(), inner
    expr(limit)
    return weight() - from - (inner - nested)
  end
  local depth = 0
  local function descend()
    if depth == 96 then unsupported() end
    depth = depth + 1
  end
  local function exprs()
    repeat expr(0) until not take(',')
  end
  -- true: what it makes is an operator, which needs parentheses inside an expression
  local function constructor()
    local first, count = i - 1, 0
    local expands, positional, separators = false, true, {}
    while peek() ~= '}' do
      count = count + 1
      local named = false
      if take('[') then
        expr(0)
        need(']')
        need('=')
        named = true
      elseif peek() == 'name' and tokens[i + 1] and tokens[i + 1].kind == '=' then
        i = i + 2
        named = true
      end
      local _, _, multiple = expr(0)
      expands, positional = multiple and not named, positional and not named
      local separator = take(',') or take(';')
      if not separator then break end
      separators[#separators + 1] = separator
    end
    -- a last call or ... adds an unknown number of values: a helper counts them as its arguments,
    -- which the constructor of a long or mixed list cannot become
    if expands and positional and count <= 50 then
      edit(first, ' ' .. collect .. '(')
      for n, at in ipairs(separators) do edit(at, n < count and ',' or '') end
      edit(need('}'), ')')
      return
    end
    if expands then count = count + 4096 end
    edit(first, ' ' .. slots .. '(' .. count .. ') and ' .. tracked .. '({')
    edit(need('}'), '})')
    return true
  end
  local function function_body()
    need('(')
    if peek() ~= ')' then
      repeat
        if take('...') then break end
        need('name')
      until not take(',')
    end
    need(')')
    block()
    need('end')
  end
  -- first: where the called expression starts. lua refuses a "(" that opens a line behind it, but
  -- takes a table there, and also a "(" behind the first name of an element of a constructor. the
  -- called expression then gets parentheses that end on the line of its arguments, which is the line
  -- that an error of the call names
  local function args(first)
    if take('string') then return end
    local apart = find(sub(body, tokens[i - 1].last + 1, tokens[i].first - 1), '[\r\n]')
    if apart then open(first, '') end
    if take('{') then
      open(i - 1, apart and ')' or '')
      constructor()
      close(i - 1)
      return
    end
    local at = need('(')
    if apart then edit(at, ')(') end
    if peek() ~= ')' then exprs() end
    need(')')
  end
  -- leave the last index pending so statement parsing can keep an assignment target native
  -- plain: the value is a parenthesized plain expression. helper: it is an inserted call's result.
  -- multiple: it is a call of the client and can have any number of results
  local function prefix()
    local first, plain, helper, multiple = i, false, false, false
    if not take('name') then
      need('(')
      plain = expr(0)
      need(')')
    end
    local left, right, field
    local function flush()
      if not left then return end
      open(first, index)
      edit(left, ',')
      edit(right, field and quoted(right) .. ')' or ')')
      left, helper = nil, true
    end
    while true do
      local kind = peek()
      if kind == '[' or kind == '.' or kind == ':' or kind == '(' or kind == '{' or kind == 'string' then
        plain, multiple = false, kind ~= '[' and kind ~= '.'
      end
      if kind == '[' then
        flush()
        left, field = need('['), false
        expr(0)
        right = need(']')
      elseif kind == '.' then
        flush()
        local dot, at = need('.'), need('name')
        left, right, field = dot, at, true
      elseif kind == ':' then
        flush()
        local colon, at = need(':'), need('name')
        open(first, method)
        edit(colon, ',')
        edit(at, quoted(at) .. ')')
        args(first)
        helper = false
      elseif kind == '(' or kind == '{' or kind == 'string' then
        flush()
        args(first)
        helper = false
      else
        return flush, function() return first, left, right, field end, function() return plain, helper, multiple end
      end
    end
  end
  local binary = {
    ['or']={1,1}, ['and']={2,2}, ['<']={3,3}, ['<=']={3,3}, ['>']={3,3}, ['>=']={3,3},
    ['==']={3,3}, ['~=']={3,3}, ['..']={5,4}, ['+']={6,6}, ['-']={6,6},
    ['*']={7,7}, ['/']={7,7}, ['%']={7,7}, ['^']={10,9},
  }
  local atoms = {['nil']=true, ['true']=true, ['false']=true, ['...']=true, string=true, number=true}
  local function numeric(first)
    if not expr(0) then wrap(first, i - 1, operand) end
  end
  -- arithmetic and ordered comparison read a string operand to its end, so an operand that can be a
  -- long string goes through a charged helper. returns plain: the value cannot be a long string,
  -- helper: the whole expression became the call of an inserted function, and multiple: it can have
  -- any number of values
  expr = function(limit)
    descend()
    local at, kind = i, peek()
    local plain, helper, multiple = true, false, kind == '...'
    if kind == '#' or kind == '-' or kind == 'not' then
      i = i + 1
      local safe = expr(8)
      if kind == '#' then
        edit(at, ' ' .. len .. '(')
        close(i - 1)
        helper = true
      elseif kind == '-' and not safe then
        wrap(at + 1, i - 1, operand)
      end
    elseif atoms[kind] then
      i = i + 1
      if kind == '...' then plain, varargs = false, varargs + 31 end
      if kind == 'string' then plain = tokens[at].last - tokens[at].first < 256 end
    elseif take('{') then
      if constructor() then wrap(at, i - 1, '') end
    elseif take('function') then
      function_body()
    else
      local flush, _, shape = prefix()
      flush()
      plain, helper, multiple = shape()
    end
    local power = binary[peek()]
    while power and power[1] > limit do
      local op, sign = i, peek()
      i = i + 1
      local safe = expr(power[2])
      helper, multiple = false, false
      if sign == '..' then
        open(at, cat)
        edit(op, ',')
        close(i - 1)
        plain, helper = false, true
      elseif sign == 'and' or sign == 'or' then
        plain = plain and safe
      else
        if sign ~= '==' and sign ~= '~=' then
          if not plain then wrap(at, op - 1, operand) end
          if not safe then wrap(op + 1, i - 1, operand) end
        end
        plain = true
      end
      power = binary[peek()]
    end
    depth = depth - 1
    return plain, helper, multiple
  end
  local ends = {['else']=true, ['elseif']=true, ['end']=true, ['until']=true, eof=true}
  block = function(condition)
    descend()
    local entered, outer, entry = weight(), inner, meter(i)
    entry.tokens = condition or 0
    while not ends[peek()] do
      local statement, from, nested = meter(i), weight(), inner
      if take('if') then
        repeat
          expr(0)
          need('then')
          block()
        until not take('elseif')
        if take('else') then block() end
        need('end')
      elseif take('while') then
        local condition = weighed(0)
        need('do')
        block(condition)
        need('end')
      elseif take('do') then
        block()
        need('end')
      elseif take('repeat') then
        local body = block()
        need('until')
        body.tokens = weighed(0)
      elseif take('for') then
        need('name')
        if take('=') then
          repeat numeric(i) until not take(',')
        else
          while take(',') do need('name') end
          need('in')
          exprs()
        end
        need('do')
        block()
        need('end')
      elseif take('function') then
        need('name')
        -- the last name is a write. an intermediate dump would need a guarded receiver lookup
        while take('.') do
          local at = need('name')
          if quoted(at) == "'dump'" and (peek() == '.' or peek() == ':') then unsupported() end
        end
        if take(':') then need('name') end
        function_body()
      elseif take('local') then
        if take('function') then
          need('name')
          function_body()
        else
          repeat need('name') until not take(',')
          if take('=') then exprs() end
        end
      elseif take('return') then
        if not ends[peek()] and peek() ~= ';' then
          local first = i
          local _, helper = expr(0)
          -- parentheses keep the caller's frame, whose line an inserted function reports
          if helper and peek() ~= ',' then wrap(first, i - 1, '') end
          while take(',') do expr(0) end
        end
      elseif not take('break') then
        local flush, target = prefix()
        if peek() == ',' then
          local _, left = target()
          if left then unsupported() end
          while take(',') do
            local _, other = prefix()
            local _, index_at = other()
            if index_at then unsupported() end
          end
          need('=')
          exprs()
        elseif peek() == '=' then
          local first, left, right, field = target()
          local equal = need('=')
          exprs()
          if left then
            open(first, write)
            edit(left, ',')
            edit(right, field and quoted(right) or '')
            edit(equal, ',')
            close(i - 1)
          end
        else
          flush()
        end
      end
      take(';')
      statement.tokens = weight() - from - (inner - nested)
    end
    inner = outer + weight() - entered
    depth = depth - 1
    return entry
  end
  block()
  if peek() ~= 'eof' then unsupported() end
  local out, at = {}, 1
  for _, t in ipairs(tokens) do
    if t.open or t.edit or t.close or t.meters then
      out[#out + 1] = sub(body, at, t.first - 1)
      for _, cost in ipairs(t.meters or {}) do
        out[#out + 1] = ' ' .. charge .. '(' .. 1 + (cost.tokens - cost.tokens % 16) / 16 .. ',64);'
      end
      if t.open then
        for j = #t.open, 1, -1 do out[#out + 1] = t.open[j] end
      end
      out[#out + 1] = t.edit or sub(body, t.first, t.last)
      if t.close then out[#out + 1] = t.close end
      at = t.last + 1
    end
  end
  out[#out + 1] = sub(body, at)
  return concat(out), concat({len, index, method, charge, cat, slots, tracked, write, operand, collect}, ', ')
end
