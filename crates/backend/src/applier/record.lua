local k = KEYS[#KEYS]
KEYS[#KEYS] = nil
local n = #ARGV
local token, pos = ARGV[n-1], ARGV[n]
ARGV[n], ARGV[n-1] = nil, nil
local prefix = token .. ':'
local function record()
    local selected = redis.call('SELECT', '16')
    if selected.ok ~= 'OK' then error('apply receipt db') end
    if redis.call('HGET', k, prefix .. 'attempt') ~= token
        or redis.call('HGET', k, prefix .. 'step') ~= pos then
        error('apply receipt order')
    end
    redis.call('HSET', k, prefix .. 'step', tostring(tonumber(pos) + 1))
end
