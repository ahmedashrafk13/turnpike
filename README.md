# Turnpike

[![ci](https://github.com/ahmedashrafk13/turnpike/actions/workflows/ci.yml/badge.svg)](https://github.com/ahmedashrafk13/turnpike/actions/workflows/ci.yml)

When several teams share access to language models, someone has to answer three questions: who is spending the money, what happens when a provider goes down, and how to deploy without cutting off replies that are half written. Turnpike is a gateway that sits between applications and providers and handles those three. It speaks the OpenAI chat completions API, so existing clients only change their base URL. It runs on Kubernetes and keeps its state in Redis or Valkey.

## Results

| Question | Result | Source |
|---|---|---|
| 500 callers at once, money for 100 calls. How much is spent? | Never more than the budget, in 5 of 5 trials: 96% of it when callers obey `Retry-After`, 23 to 41% when they give up at the first refusal. Checking the budget before each call and adding the cost after: 500% | [budget_race](results/budget_race.json) |
| Rolling restart under 30 streaming clients. How many streams are lost? | 0 of 366. 31 were finished by pods already told to stop | [kind](results/kind.json) |
| A gateway process is killed. What is lost? | The 10 streams open on that pod, and 7 new connections in the next 0.2 s. None on other pods. Ready again after 4 s | [kind](results/kind.json) |
| The first provider hangs for 20 s. What do clients see? | Without fallback 0 of 402 succeed. With fallback all do, at a median of 2.2 s. With the breaker too, 0.22 s, the same as normal | [outage](results/outage.json) |
| What does the gateway add at 200 requests/s? | Full reply: p50 1.4 ms, p95 1.8 ms, p99 2.4 ms. First chunk: 1.8, 3.1, 3.6 ms | [overhead](results/overhead.json) |
| Is a semantic cache safe? | No. At every threshold tested, at least 8% of hits on Quora questions were wrong. It is off by default | [study](docs/semantic-cache.md) |
| Is billing right against real models? | 15 of 15 calls on Azure OpenAI charged exactly. Total cost $0.0034 | [azure](docs/azure-run.md) |

The first five rows use a fake provider with fixed delays, on GitHub's Linux runners. The overhead depends on the machine: on a slower runner CPU, an earlier run measured p99 of 3.6 ms and 7.4 ms ([results](results/overhead_slower_cpu.json)). With 0 failures in 366 streams, the true loss rate could still be up to about 0.8% (95% confidence).

![Request times while the first provider hangs](docs/img/outage.png)

## Quick start

No account, key or Redis server needed. Python 3.11 or newer.

```bash
git clone https://github.com/ahmedashrafk13/turnpike && cd turnpike
pip install ".[demo]"
turnpike demo
```

This starts the gateway and two fake providers, and prints a key, a request to try, and a command that breaks the first provider so you can see the second one take over.

With real providers and Redis:

```bash
export TURNPIKE_REDIS_URL=redis://localhost:6379/0 OPENAI_API_KEY=... AZURE_OPENAI_API_KEY=... AZURE_OPENAI_BASE_URL=...
turnpike serve --config config.example.yaml
turnpike team set search --rpm 600 --tpm 200000 --budget-usd 50
turnpike key create search
```

```python
client = OpenAI(base_url="http://localhost:8080/v1", api_key="tp-...")
```

`docker compose up --build` starts a local stack with Prometheus and Grafana on port 3000.

## Architecture

```mermaid
flowchart LR
  app[Application<br/>OpenAI client] -->|virtual key| gw
  subgraph gw[Gateway pod]
    direction LR
    auth[Key and<br/>PII redaction] --> cache[Exact<br/>cache] --> admit[Admit:<br/>limits, reserve money] --> route[Route:<br/>fallback, breakers,<br/>hedging] --> settle[Settle:<br/>real cost]
  end
  admit <-->|Lua, atomic| redis[(Redis or Valkey)]
  settle --> redis
  route --> a[Provider A]
  route --> b[Provider B]
  gw --> obs[Prometheus metrics<br/>OpenTelemetry traces]
```

## Design decisions

**Reserve first, then call.** One atomic script checks both rate limits and the budget and sets aside the most the request can cost. The real cost replaces it afterwards. The trade-off: a nearly spent budget looks full early, and callers may have to retry while others hold money.

**When usage is unknown, charge the bound.** A call that timed out may still be billed by the provider. The ledger prefers to count too much. A stream that was cut short is estimated.

**Never switch provider inside a stream.** Fallback happens only before the first chunk. After that a failure is reported as an error event, so a truncated reply never looks finished.

**If Redis is down, refuse.** The gateway returns 503 and does not serve without limits.

**Let pods finish.** A stopping pod keeps serving for a few seconds, then finishes its open streams. The Helm chart computes the grace period from the longest allowed stream. The trade-off is slow rollouts.

**Breakers are local to each pod.** No shared state on the hot path, and each pod has to notice an outage itself.

[docs/design.md](docs/design.md) has the details, the failure table, and the mistakes the benchmarks exposed.

## Features

- `/v1/chat/completions` with streaming and tool calls, `/v1/models`, `/healthz`, `/readyz`, `/metrics`
- Virtual keys per team, stored as SHA-256 hashes. Request, token and dollar limits, the last by day, month or in total
- Ordered fallback, retries with jitter, circuit breakers, optional hedged requests, cancellation when the client leaves
- Exact cache per team, and an opt-in semantic cache
- Optional redaction of emails, phone numbers, card numbers, IBANs and API keys in prompts
- Metrics and traces named after the OpenTelemetry GenAI conventions (v0.1.0). Prompts are never recorded
- [Grafana dashboard](docs/img/dashboard.png), with a provider outage in the middle of the picture

## Deployment

- **Image:** multi-stage, non-root, read-only file system.
- **Helm chart** (`deploy/helm/turnpike`): probes, disruption budget, autoscaler, resource limits, network policy, optional External Secrets and ServiceMonitor.
- **Terraform** (`deploy/terraform`): EKS, ElastiCache for Valkey, Secrets Manager. About $222 a month before traffic. [docs/aws.md](docs/aws.md) has the cost table and why it is EKS and not ECS.

## Tests and CI

Every push runs lint and strict types, the test suite on Python 3.11 with an in-memory Redis, 3.13 with Redis 8 and 3.14 with Valkey 8, the quick start above, chart validation, `terraform test`, and the rollout and crash test on a three-node kind cluster.

The tests include a random state machine that compares the ledger with a simple model, a property test that no text can cost more than its reservation, and random provider faults after which the ledger must still balance.

## Reproduce the numbers

| Result | Command |
|---|---|
| overhead, outage, budget race | `uv run python -m bench.overhead` (`outage`, `budget_race`), with Redis at `TURNPIKE_REDIS_URL` |
| semantic cache | `uv run --extra semantic python -m bench.semantic_cache 0`, then `1` |
| rollout and crash | the `kind` job in [ci.yml](.github/workflows/ci.yml) |
| Azure | `uv run python -m bench.azure`, with `OPENAI_BASE_URL` and `OPENAI_API_KEY` |
| figures | `uv run --with matplotlib python -m bench.charts` |

The `bench` workflow runs the first two and takes the dashboard picture. Each result file records the CPU, the time and the run it came from.

## Limits

- **It has had no production use.** Load, outages and crashes were all created by tests.
- **The Terraform has never been applied to an AWS account.** It is validated and tested against a mocked provider only. The load balancer settings are untested.
- The rollout was tested with streams of about 6 seconds on kind. Longer streams follow the same path but were not run.
- The crash test kills the gateway process, not a node.
- Only text chat completions. No images, audio, embeddings or Responses API, because their cost is not bounded by the reservation.
- The ledger is an estimate for abandoned calls, and can lose the last moments of spend in a Redis failover. It is not an invoice.
- Redaction uses patterns. It does not find names or addresses, and does not touch replies.
- Limits belong to teams. Keys of one team share them. There is no admin API or interface, only the command line.
- Providers must offer an OpenAI-compatible endpoint.

MIT license.
