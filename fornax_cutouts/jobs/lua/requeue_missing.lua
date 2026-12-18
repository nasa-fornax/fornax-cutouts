-- Requeue missing batch descriptors once, moving queued/executing counts with the pending list.
-- A second call is a no-op: the requeued marker is written in this same script.
--
-- KEYS: 1 = batch requeued marker
--       2 = pending tasks list
--       3 = queued count
--       4 = executing count
--       5 = batch started hash
-- ARGV: 1 = expire-at unix timestamp
--       2 = number of missing descriptors
--       then pairs of increment_id, descriptor JSON
--
-- Returns the number of descriptors pushed on this call, or 0 if already requeued.

if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end

local missing = tonumber(ARGV[2]) or 0
local requeued = 0
local argi = 3

for _ = 1, missing do
    local increment_id = ARGV[argi]
    local descriptor = ARGV[argi + 1]
    argi = argi + 2

    if redis.call('HEXISTS', KEYS[5], increment_id) == 1 then
        local executing = tonumber(redis.call('GET', KEYS[4])) or 0
        if executing > 0 then
            redis.call('DECR', KEYS[4])
        end
    else
        local queued = tonumber(redis.call('GET', KEYS[3])) or 0
        if queued > 0 then
            redis.call('DECR', KEYS[3])
        end
    end

    redis.call('RPUSH', KEYS[2], descriptor)
    requeued = requeued + 1
end

if requeued > 0 then
    redis.call('EXPIREAT', KEYS[2], ARGV[1])
end

redis.call('SET', KEYS[1], '1')
redis.call('EXPIREAT', KEYS[1], ARGV[1])
return requeued
