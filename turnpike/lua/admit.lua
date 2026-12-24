-- Admit one request: rate limits and a budget reservation, all or nothing.
-- KEYS: policy, bucket, ledger, leases, holds   (one hash slot per team)
-- ARGV: now_ms (0 = server clock), lease_ms, reservation id, hold (nano-dollars), tokens
-- Returns {verdict, retry_after_ms, requests_left, tokens_left}
local now = tonumber(ARGV[1])
if now == 0 then
  local t = redis.call('TIME')
  now = t[1] * 1000 + math.floor(t[2] / 1000)
end
local hold, want = tonumber(ARGV[4]), tonumber(ARGV[5])

-- The client library resends a command when a connection drops. The first one may have run.
if redis.call('HEXISTS', KEYS[5], ARGV[3]) == 1 then return {'ok', 0, 0, 0} end

local policy = redis.call('HMGET', KEYS[1], 'rpm', 'tpm', 'budget')
local rpm, tpm, budget = tonumber(policy[1]), tonumber(policy[2]), tonumber(policy[3])
if not (rpm and tpm and budget) then return {'no_team', 0, 0, 0} end

-- A lease that ran out means a gateway died before settling. The provider may have done the
-- work, so the whole hold becomes spend. This over-counts. It never under-counts.
for _, id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', now)) do
  local amount = redis.call('HGET', KEYS[5], id)
  if amount then
    redis.call('HINCRBY', KEYS[3], 'spent', amount)
    redis.call('HINCRBY', KEYS[3], 'reserved', string.format('%.0f', 0 - tonumber(amount)))
    redis.call('HINCRBY', KEYS[3], 'expired', amount)
    redis.call('HDEL', KEYS[5], id)
  end
  redis.call('ZREM', KEYS[4], id)
end

local bucket = redis.call('HMGET', KEYS[2], 'requests', 'tokens', 'at')
local requests = math.min(tonumber(bucket[1]) or rpm, rpm)
local tokens = math.min(tonumber(bucket[2]) or tpm, tpm)
local elapsed = math.max(0, now - (tonumber(bucket[3]) or now))
requests = math.min(rpm, requests + elapsed * rpm / 60000)
tokens = math.min(tpm, tokens + elapsed * tpm / 60000)

local function reject(verdict, retry_ms)
  return {verdict, math.ceil(retry_ms), math.floor(requests), math.floor(math.max(0, tokens))}
end

if want > tpm then return reject('too_large', 0) end
if requests < 1 then return reject('requests', (1 - requests) * 60000 / rpm) end
if tokens < want then return reject('tokens', (want - tokens) * 60000 / tpm) end

local ledger = redis.call('HMGET', KEYS[3], 'spent', 'reserved')
local spent, reserved = tonumber(ledger[1]) or 0, tonumber(ledger[2]) or 0
if spent + hold > budget then return reject('budget', 0) end
-- Only other requests' holds are in the way, and most of each hold is about to be returned.
if spent + reserved + hold > budget then return reject('budget_held', 1000) end

requests, tokens = requests - 1, tokens - want
redis.call('HSET', KEYS[2], 'requests', string.format('%.6f', requests),
  'tokens', string.format('%.6f', tokens), 'at', string.format('%.0f', now))
redis.call('HINCRBY', KEYS[3], 'reserved', ARGV[4])
redis.call('HSET', KEYS[5], ARGV[3], ARGV[4])
redis.call('ZADD', KEYS[4], string.format('%.0f', now + tonumber(ARGV[2])), ARGV[3])
return {'ok', 0, math.floor(requests), math.floor(tokens)}
