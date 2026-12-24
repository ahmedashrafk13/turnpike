"""A provider outage, with and without fallback and the circuit breaker.

Six gateways run side by side: three setups, each against a provider that answers 503 and one that
accepts requests and never answers. Each has its own pair of fake providers.
"""

from __future__ import annotations

import asyncio
from typing import Any

import aiohttp

from bench.common import (
    PRICE,
    Sample,
    gateway,
    ledger_state,
    new_team,
    open_loop,
    quantile_ms,
    save,
)
from turnpike.config import Price
from turnpike.fake import Behaviour, FakeProvider
from turnpike.pricing import Usage, cost_nano, nano_to_usd

RATE = 20
HEALTHY_S, OUTAGE_S, AFTER_S = 8, 20, 15
FIRST_CHUNK_TIMEOUT_S = 2.0
COOLDOWN_S = 5.0
LIMITS = ("min_calls", "consecutive_failures")
SETUPS = ("no fallback", "fallback", "fallback and breaker")
OUTAGES = {"errors": "503", "hangs": "hang"}


async def main() -> None:
    results = await asyncio.gather(
        *(run(setup, name, mode) for name, mode in OUTAGES.items() for setup in SETUPS)
    )
    save(
        "outage",
        {
            "rate_per_s": RATE,
            "healthy_s": HEALTHY_S,
            "outage_s": OUTAGE_S,
            "after_s": AFTER_S,
            "first_chunk_timeout_s": FIRST_CHUNK_TIMEOUT_S,
            "breaker_cooldown_s": COOLDOWN_S,
            "runs": results,
        },
    )


async def run(setup: str, outage: str, mode: str) -> dict[str, Any]:
    behaviour = Behaviour(first_chunk_ms=100, chunk_ms=5, chunks=20)
    fakes = {"primary": FakeProvider(behaviour), "backup": FakeProvider(behaviour)}
    started = [await fake.start("127.0.0.1", 0) for fake in fakes.values()]
    names = list(fakes)[: 1 if setup == "no fallback" else 2]
    provider = {"first_chunk_timeout_s": FIRST_CHUNK_TIMEOUT_S}
    settings = {
        "providers": {
            name: provider | {"base_url": f"http://127.0.0.1:{port}/v1"}
            for name, (_, port) in zip(fakes, started, strict=True)
        },
        "models": {
            "m": {
                "targets": [{"provider": n, "model": "m", "price": PRICE} for n in names],
                "rounds": 1,
                "max_output_tokens": 64,
            }
        },
        "breaker": {
            # A threshold that cannot be reached is the same as having no breaker.
            "cooldown_s": COOLDOWN_S,
        }
        | ({} if setup == "fallback and breaker" else dict.fromkeys(LIMITS, 10**9)),
    }
    team, key = await new_team(f"bench-outage-{outage}-{SETUPS.index(setup)}")
    primary = fakes["primary"]
    try:
        async with gateway(settings) as url, aiohttp.ClientSession() as http:

            async def send(index: int) -> tuple[int, str]:
                body = {
                    "model": "m",
                    "stream": True,
                    "messages": [{"role": "user", "content": f"question {index}"}],
                }
                async with http.post(
                    f"{url}/v1/chat/completions",
                    json=body,
                    headers={"authorization": f"Bearer {key}"},
                ) as response:
                    text = await response.read()
                    complete = text.endswith(b"data: [DONE]\n\n")
                    status = response.status if complete or response.status != 200 else 0
                    return status, response.headers.get("x-turnpike-target", "")

            calls_during = 0

            async def script() -> None:
                nonlocal calls_during
                await asyncio.sleep(0.1 + HEALTHY_S)
                primary.behaviour = Behaviour(mode=mode)
                before = primary.stats.calls
                await asyncio.sleep(OUTAGE_S)
                calls_during = primary.stats.calls - before
                primary.behaviour = behaviour

            samples, _ = await asyncio.gather(
                open_loop(RATE, HEALTHY_S + OUTAGE_S + AFTER_S, send, seed=7), script()
            )
            await asyncio.sleep(0.5)
            state = await ledger_state(team)
    finally:
        for runner, _ in started:
            await runner.cleanup()

    billed = sum(
        cost_nano(Price(**PRICE), Usage(f.stats.prompt_tokens, f.stats.completion_tokens))
        for f in fakes.values()
    )
    end = HEALTHY_S + OUTAGE_S
    during = [s for s in samples if HEALTHY_S <= s.at < end]
    back = [s.at for s in samples if s.at >= end and s.target.startswith("primary")]
    result = {
        "outage": outage,
        "setup": setup,
        "healthy": summary([s for s in samples if s.at < HEALTHY_S]),
        "during": summary(during),
        "calls_to_failed_provider": calls_during,
        "seconds_until_primary_is_used_again": round(back[0] - end, 2) if back else None,
        "ledger_usd": nano_to_usd(state.spent),
        "provider_billed_usd": nano_to_usd(billed),
        "open_holds": state.open_holds,
        "timeline": [
            [round(s.at, 2), round(s.latency, 3), s.status, s.target.split("/")[0]] for s in samples
        ],
    }
    print({k: v for k, v in result.items() if k != "timeline"})
    return result


def summary(samples: list[Sample]) -> dict[str, Any]:
    ok = [s.latency for s in samples if s.status == 200]
    return {
        "requests": len(samples),
        "succeeded": len(ok),
        "p50_ms": quantile_ms(ok, 0.5) if ok else None,
        "p99_ms": quantile_ms(ok, 0.99) if ok else None,
    }


if __name__ == "__main__":
    asyncio.run(main())
