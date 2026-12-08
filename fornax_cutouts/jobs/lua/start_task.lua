-- Mark a task started once and, only on insert, move it from queued to executing.
--
-- KEYS: 1 = batch task started hash
--       2 = queued count
--       3 = executing count
-- ARGV: 1 = batch task id
--       2 = expire-at unix timestamp

local inserted = redis.call('HSETNX', KEYS[1], ARGV[1], '1')
redis.call('EXPIREAT', KEYS[1], ARGV[2])
if inserted == 0 then
    return 0
end

redis.call('DECR', KEYS[2])
redis.call('INCR', KEYS[3])
return 1
