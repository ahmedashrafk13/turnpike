-- Close a reservation: replace the hold with the real cost and correct the token bucket.
-- KEYS: bucket, ledger, leases, holds
-- ARGV: reservation id, cost (nano-dollars), tokens taken at admission minus tokens used
-- Returns 1, or 0 if the reservation is already closed. That makes a retry safe.
local hold = redis.call('HGET', KEYS[4], ARGV[1])
if not hold then return 0 end
redis.call('HDEL', KEYS[4], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('HINCRBY', KEYS[2], 'reserved', string.format('%.0f', 0 - tonumber(hold)))
redis.call('HINCRBY', KEYS[2], 'spent', ARGV[2])
-- May go below zero when a reply used more than was taken. Later requests then wait longer.
-- The cap at the bucket size is applied at the next admission.
redis.call('HINCRBYFLOAT', KEYS[1], 'tokens', ARGV[3])
return 1
