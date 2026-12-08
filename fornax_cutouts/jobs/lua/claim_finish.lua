-- Record a task result once and, only on insert.
-- Update its counters and optionally perform a side-effect (increment a counter or push to a list).
--
-- KEYS: 1 = batch results hash
--       2 = batch outstanding count
--       3 = executing count
--       4 = optional side-effect key
-- ARGV: 1 = task id
--       2 = result payload
--       3 = expire-at unix timestamp
--       4 = side effect ("incr", "rpush", or "")
--       5 = rpush payload
--
-- Returns {inserted, outstanding}.

local inserted = redis.call('HSETNX', KEYS[1], ARGV[1], ARGV[2])
redis.call('EXPIREAT', KEYS[1], ARGV[3])
if inserted == 0 then
    return {0, tonumber(redis.call('GET', KEYS[2])) or 0}
end

local remaining = redis.call('DECR', KEYS[2])
redis.call('DECR', KEYS[3])

local effect = ARGV[4]
if effect == 'incr' then
    redis.call('INCR', KEYS[4])
    redis.call('EXPIREAT', KEYS[4], ARGV[3])
elseif effect == 'rpush' then
    redis.call('RPUSH', KEYS[4], ARGV[5])
    redis.call('EXPIREAT', KEYS[4], ARGV[3])
end

return {1, remaining}
