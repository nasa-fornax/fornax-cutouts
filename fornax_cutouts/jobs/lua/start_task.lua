-- Mark a task started once and, only on insert, move it from queued to executing.
-- A closed batch is frozen: nothing is recorded and no counter moves.
--
-- KEYS: 1 = batch closed marker
--       2 = batch task started hash
--       3 = queued count
--       4 = executing count
-- ARGV: 1 = batch task id
--       2 = expire-at unix timestamp
--
-- Returns: -1 if the batch is closed
--           0 if the task was already started
--           1 if this call recorded the start and moved the counters

if redis.call('EXISTS', KEYS[1]) == 1 then
    return -1
end

local inserted = redis.call('HSETNX', KEYS[2], ARGV[1], '1')
redis.call('EXPIREAT', KEYS[2], ARGV[2])
if inserted == 0 then
    return 0
end

redis.call('DECR', KEYS[3])
redis.call('INCR', KEYS[4])
return 1
