-- compiles a client body (its shebang line already removed) as the guard runs it; shared by the
-- preamble and the registry helpers in script.rs, so SCRIPT LOAD, the registry record of an EVAL and
-- EVAL itself accept and refuse the same bodies. valkey's own compile of the body alone comes
-- first so its syntax errors keep their native texts. transform refuses an unsupported construct
-- before execution. the guard compiles the rewritten body inside a chunk with guarded names bound
-- from the chunk's arguments: the body reaches them as upvalues, its locals keep the whole budget
-- of a function, and its varargs are its own, empty as in valkey. a body that compiles alone is a
-- whole block, so it cannot end that function early. only a body that uses its varargs gets a
-- vararg function, which Lua 5.1 gives a hidden local 'arg'; a body at the limits of a function
-- (200 locals with varargs, 60 upvalues) can still compile alone and be refused here, with the
-- text of the second compile
local NAMES = 'redis, server, _G, rawget, rawset, getmetatable, setmetatable, loadstring, load, string, math, os, tostring, collectgarbage, gcinfo, __redis__err__handler, __server__err__handler, ARGV, pairs, next, table, cmsgpack, cjson, unpack, pcall, xpcall, error, assert, debug, arg, print, require, package, coroutine, newproxy, getfenv, setfenv, struct, select, tonumber, bit'
local function compile(body)
  local f, e = loadstring(body, '@user_script')
  if not f then return nil, e end
  local ok, rewritten, names = pcall(transform, body)
  if not ok then return nil, 'unsupported Lua construct in a ValkeyRaft script' end
  local function inside(open)
    local source = 'local ' .. NAMES .. ', ' .. names .. ' = ...; return function(' .. open .. rewritten .. '\nend'
    local factory, problem = loadstring(source, '@user_script')
    if not factory then return nil, problem end
    return factory, nil, 'function(...) ' .. source .. '\nend'
  end
  local source
  f, e, source = inside(') ')
  if not f and string.find(e, 'outside a vararg function', 1, true) then return inside('...) ') end
  return f, e, source
end
