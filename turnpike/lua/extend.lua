-- Raise an open reservation, for a retry after an attempt whose cost is unknown, or a hedge.
-- KEYS: policy, ledger, holds   ARGV: reservation id, extra (nano-dollars)
-- Returns 1 if the budget covers it, 0 if not.
if redis.call('HEXISTS', KEYS[3], ARGV[1]) == 0 then return 0 end
local budget = tonumber(redis.call('HGET', KEYS[1], 'budget')) or 0
local ledger = redis.call('HMGET', KEYS[2], 'spent', 'reserved')
if (tonumber(ledger[1]) or 0) + (tonumber(ledger[2]) or 0) + tonumber(ARGV[2]) > budget then
  return 0
end
redis.call('HINCRBY', KEYS[2], 'reserved', ARGV[2])
redis.call('HINCRBY', KEYS[3], ARGV[1], ARGV[2])
return 1
