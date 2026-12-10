-- Record a task result once and, only on insert.
-- Update its counters and optionally perform a side-effect (increment a counter or push to a list).
-- A closed batch is frozen: the result is dropped and no counter moves.
--
-- KEYS: 1 = batch closed marker
--       2 = batch results hash
--       3 = batch outstanding count
--       4 = executing count
--       5 = optional side-effect key
-- ARGV: 1 = task id
--       2 = result payload
--       3 = expire-at unix timestamp
--       4 = side effect ("incr", "rpush", or "")
--       5 = rpush payload
--
-- Returns {inserted, outstanding}.

if redis.call('EXISTS', KEYS[1]) == 1 then
    return {0, tonumber(redis.call('GET', KEYS[3])) or 0}
end

local inserted = redis.call('HSETNX', KEYS[2], ARGV[1], ARGV[2])
redis.call('EXPIREAT', KEYS[2], ARGV[3])
if inserted == 0 then
    return {0, tonumber(redis.call('GET', KEYS[3])) or 0}
end

local remaining = redis.call('DECR', KEYS[3])
redis.call('DECR', KEYS[4])

local effect = ARGV[4]
if effect == 'incr' then
    redis.call('INCR', KEYS[5])
    redis.call('EXPIREAT', KEYS[5], ARGV[3])
elseif effect == 'rpush' then
    redis.call('RPUSH', KEYS[5], ARGV[5])
    redis.call('EXPIREAT', KEYS[5], ARGV[3])
end

return {1, remaining}
