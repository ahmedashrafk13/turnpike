"""Many callers, two gateways, and a budget for only some of the calls.

The comparison is the usual approach: read the spend, compare it with the budget, call, then add
the cost. Overspend is measured on the provider's side, not from the ledger under test.
"""

from __future__ import annotations

import asyncio
from typing import Any

import aiohttp

from bench.common import PRICE, REDIS_URL, gateway, ledger_state, new_team, save
from turnpike.cli import connect
from turnpike.config import Price
from turnpike.fake import Behaviour, FakeProvider
from turnpike.pricing import Usage, cost_nano, nano_to_usd, usd_to_nano

CALLERS = 500
TRIALS = 5
PAID_CALLS = 100
"""The budget is what this many calls cost."""
OUTPUT_TOKENS = 40
OUTPUT_LIMIT = 160
"""Callers ask for more than they use, as real ones do, so each hold is larger than its cost."""
BEHAVIOUR = Behaviour(first_chunk_ms=150, chunk_ms=0, chunks=OUTPUT_TOKENS)


def body(index: int) -> dict[str, Any]:
    question = f"Caller {index:04d} asks: which orders are late, and why? Answer briefly."
    return {
        "model": "m",
        "messages": [{"role": "user", "content": question}],
        "max_tokens": OUTPUT_LIMIT,
    }


def billed(fake: FakeProvider) -> int:
    return cost_nano(Price(**PRICE), Usage(fake.stats.prompt_tokens, fake.stats.completion_tokens))


async def main() -> None:
    probe = FakeProvider(BEHAVIOUR)
    runner, port = await probe.start("127.0.0.1", 0)
    url = f"http://127.0.0.1:{port}/v1/chat/completions"
    async with aiohttp.ClientSession() as http, http.post(url, json=body(0)):
        pass
    await runner.cleanup()
    budget = billed(probe) * PAID_CALLS
    trials = [await trial(number, budget) for number in range(TRIALS)]
    save(
        "budget_race",
        {
            "callers": CALLERS,
            "gateways": 2,
            "budget_usd": nano_to_usd(budget),
            "budget_in_calls": PAID_CALLS,
            "trials": trials,
        },
    )


async def trial(number: int, budget: int) -> dict[str, Any]:
    result = {
        "check_then_add": await check_then_add(budget),
        "turnpike": await turnpike(number, budget, patient=False),
        "turnpike_with_retries": await turnpike(number, budget, patient=True),
    }
    print(result)
    return result


def report(fake: FakeProvider, budget: int, served: int) -> dict[str, Any]:
    spent = billed(fake)
    return {
        "served": served,
        "provider_billed_usd": nano_to_usd(spent),
        "share_of_budget": round(spent / budget, 4),
    }


async def check_then_add(budget: int) -> dict[str, Any]:
    fake = FakeProvider(BEHAVIOUR)
    runner, port = await fake.start("127.0.0.1", 0)
    redis = connect(REDIS_URL)
    await redis.delete("bench:naive")
    price = Price(**PRICE)
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0)) as http:

        async def caller(index: int) -> bool:
            if int(await redis.get("bench:naive") or 0) >= budget:
                return False
            url = f"http://127.0.0.1:{port}/v1/chat/completions"
            async with http.post(url, json=body(index)) as response:
                usage = Usage.from_response((await response.json())["usage"])
            assert usage is not None
            await redis.incrby("bench:naive", cost_nano(price, usage))
            return True

        served = sum(await asyncio.gather(*(caller(i) for i in range(CALLERS))))
    await redis.aclose()
    await runner.cleanup()
    return report(fake, budget, served)


async def turnpike(number: int, budget: int, *, patient: bool) -> dict[str, Any]:
    """With patient set, callers obey Retry-After, as the official client does."""
    fake = FakeProvider(BEHAVIOUR)
    runner, port = await fake.start("127.0.0.1", 0)
    settings = {
        "providers": {"fake": {"base_url": f"http://127.0.0.1:{port}/v1"}},
        "models": {"m": {"targets": [{"provider": "fake", "model": "m", "price": PRICE}]}},
    }
    team, key = await new_team(f"bench-race-{number}", nano_to_usd(budget))
    assert usd_to_nano(team.budget_usd) == budget
    connector = aiohttp.TCPConnector(limit=0)
    async with (
        gateway(settings) as first,
        gateway(settings) as second,
        aiohttp.ClientSession(
            connector=connector, headers={"authorization": f"Bearer {key}"}
        ) as http,
    ):

        async def caller(index: int) -> bool:
            url = f"{(first, second)[index % 2]}/v1/chat/completions"
            for _ in range(12):
                async with http.post(url, json=body(index)) as response:
                    if response.status == 200:
                        return True
                    if response.status != 429:
                        raise RuntimeError(f"unexpected status {response.status}")
                    if not patient or response.headers.get("x-should-retry") != "true":
                        return False
                    pause = float(response.headers["retry-after"])
                await asyncio.sleep(pause)
            return False

        served = sum(await asyncio.gather(*(caller(i) for i in range(CALLERS))))
        await asyncio.sleep(0.5)
        state = await ledger_state(team)
    await runner.cleanup()
    return report(fake, budget, served) | {
        "ledger_equals_provider_bill": state.spent == billed(fake),
        "open_holds": state.open_holds,
    }


if __name__ == "__main__":
    asyncio.run(main())
