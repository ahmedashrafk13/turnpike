# Design

## Budgets that hold under concurrency

The usual way to enforce a budget is to read the spend, call the provider, and add the cost afterwards. Every request that starts before the first one finishes sees the old number. In the race test, 500 callers with money for 100 calls all got through and spent five times the budget.

Turnpike reserves money before the call.

1. **Admit.** One Lua script checks the request bucket, the token bucket and the budget, and reserves the most the request can cost. It does all of this or nothing.
2. **Settle.** When the call ends, the reservation is replaced by the real cost.
3. **Expire.** A reservation carries a lease. If the gateway dies, the next request for that team finds the expired lease and turns the whole reservation into spend.

**The upper bound needs no tokenizer.** A byte-pair tokenizer never makes a token shorter than one byte, so the UTF-8 length of the prompt, plus an allowance for each message, is a bound on input tokens. The output bound is the limit sent to the provider, and the gateway always sends one. Requests whose cost cannot be bounded this way (images, audio, web search, priority tiers) are refused with 400. Against Azure the input bound was at least 2.3 times the real count, so the cost of this choice is that a nearly spent budget looks full early.

**Two kinds of "no".** If the budget is really spent, the reply says not to retry. If other requests hold the money for now, the reply is a 429 with `Retry-After`, because most of a reservation is given back. In the race test, callers that gave up at once used 23 to 41% of the budget, and callers that retried used 96%. Neither went over.

**Money is an integer** number of nano-dollars. A float sum, rounded up, once charged one unit too many on the Azure run. The regression test is in `tests/test_text.py`.

### What gets charged when usage is unknown

| Case | Charge |
|---|---|
| The provider reported usage | exact |
| The provider refused or failed before accepting | nothing |
| Timed out, abandoned, or lost to a hedge | the full bound, because the provider may have done the work |
| Stream cut short by the client or the provider | input estimate, plus output estimated from the text received |
| The gateway died | the full reservation |

So the ledger can be higher than the provider's bill. In the hanging-provider benchmark it was 15% higher with the breaker on, and 2.7 times as high without it. The dashboard has a panel for spend by how it is known.

An estimate can also be wrong in the other direction: a client that leaves early may have been billed for tokens still on their way.

## Once a stream has begun

Before the first chunk with content the gateway may retry, fall back or hedge, and the client never notices. After it, the request belongs to one provider for good. Switching models mid-sentence would produce text that no model wrote.

If the provider then fails, the client gets an SSE error event with the code `stream_interrupted` and no `[DONE]`. The official client raises an error for it. A stream that ends without a finish reason counts as a failure too, so a truncated reply never looks complete.

If the client leaves, the gateway cancels the provider call at once, even while the provider is silent, and settles what was used.

## Fallback, breakers and hedging

- 400, 413 and 422 go back to the client. Another provider would say the same.
- 401, 403, 404, 429, 5xx, timeouts and connection errors move on to the next target. Every target is tried once before any is tried twice, and only the second round waits, with jitter.
- If every provider is over its rate limit, the client gets a 429 with the provider's own wait.
- A breaker opens after five failures in a row, or when half the calls in 30 seconds fail. The first version had only the rate rule. The outage benchmark showed the flaw: successes from before the outage kept the rate low, and 180 of 402 requests still went to a dead provider. With both rules it is 13.
- Breakers live in each process. Every pod has to find an outage by itself, and in return the hot path has no shared state.
- Hedging is off by default, because the losing call is charged at its full bound.

## Redis

- All keys of a team share a hash slot, so the scripts would work on a cluster.
- Scripts use the Redis clock, so clock skew between pods does not matter.
- If Redis is down, requests fail with 503. The alternative is to serve without limits.
- Readiness needs Redis to have answered once, and is not withdrawn after that. A short Redis outage should cause errors, not remove every pod from the load balancer.
- Ledger keys never expire, and cached replies always do. With the `volatile-lru` policy, memory pressure can only evict the cache.
- Replication is asynchronous. A failover can lose the last moments of spend.

## Zero-drop rollouts

A pod that is being replaced gets SIGTERM at the same moment as the rest of the cluster learns that it is leaving. For a few seconds it still receives new connections.

1. After SIGTERM the server keeps accepting requests for `lameDuckSeconds`, and closes idle connections so that clients move.
2. Then it stops accepting, and open streams run to their end.
3. The chart computes the grace period from the config: lame duck + route timeout + longest stream + 10 seconds. Raising `stream_max_s` raises it too, and CI checks that.

`deploy/kind/check.py` tests this on a three-node cluster, with 30 clients that never retry and compare every stream with the text the provider sent. It fails if a stream is lost, or if no stream was finished by a pod that had already been told to stop, since then the test would have shown nothing.
