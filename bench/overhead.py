"""What the gateway adds to a call.

Direct calls and calls through the gateway are mixed at random in one open-loop run, so both see
the same machine conditions. The provider is a fake that answers after a fixed 20 ms.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import aiohttp

from bench.common import (
    PRICE,
    free_port,
    gateway,
    new_team,
    open_loop,
    process,
    quantile_gap_ms,
    quantile_ms,
    save,
)

RATES = (50, 200)
SECONDS = 20
CLOSED_LOOP_CLIENTS = 32
CLOSED_LOOP_SECONDS = 8
MESSAGES = [{"role": "user", "content": "Summarise this ticket for the on-call engineer. " * 8}]


async def main() -> None:
    _, key = await new_team("bench-overhead")
    port = free_port()
    fake = ("fake-provider", "--first-chunk-ms", "20", "--chunk-ms", "0", "--chunks", "20")
    async with process(*fake, port=port) as provider:
        settings = {
            "providers": {"fake": {"base_url": f"{provider}/v1"}},
            "models": {
                "m": {"targets": [{"provider": "fake", "model": "m", "price": PRICE}]},
            },
        }
        connector = aiohttp.TCPConnector(limit=0)
        async with (
            gateway(settings) as ours,
            aiohttp.ClientSession(
                connector=connector, headers={"authorization": f"Bearer {key}"}
            ) as http,
        ):
            urls = [f"{base}/v1/chat/completions" for base in (provider, ours)]
            runs = [
                await measure(http, urls, rate, stream)
                for stream in (False, True)
                for rate in RATES
            ]
            throughput = await saturate(http, urls[1])
    save("overhead", {"provider_delay_ms": 20, "runs": runs, "saturation": throughput})


async def call(http: aiohttp.ClientSession, url: str, stream: bool) -> float:
    """Return the moment the reply (or the first chunk of it) arrived."""
    body = {"model": "m", "messages": MESSAGES, "stream": stream, "max_tokens": 64}
    async with http.post(url, json=body) as response:
        response.raise_for_status()
        if not stream:
            await response.read()
            return time.perf_counter()
        await response.content.readline()
        first = time.perf_counter()
        await response.read()
        return first


async def measure(
    http: aiohttp.ClientSession, urls: list[str], rate: int, stream: bool
) -> dict[str, Any]:
    first_chunks: dict[int, float] = {}
    began: dict[int, float] = {}

    async def send(index: int) -> tuple[int, str]:
        began[index] = time.perf_counter()
        first_chunks[index] = await call(http, urls[index % 2], stream) - began[index]
        return 200, ""

    # Warm up connections and code paths.
    await open_loop(rate, 2, send, seed=1)
    first_chunks.clear()
    samples = await open_loop(rate * 2, SECONDS, send, seed=2)
    assert all(s.status == 200 for s in samples), "a benchmark request failed"
    direct = [v for i, v in first_chunks.items() if i % 2 == 0]
    ours = [v for i, v in first_chunks.items() if i % 2 == 1]
    result: dict[str, Any] = {
        "measure": "time to first chunk" if stream else "full response",
        "gateway_requests_per_s": rate,
        "samples_each": [len(direct), len(ours)],
    }
    for name, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99)):
        result[name] = {
            "direct_ms": quantile_ms(direct, q),
            "gateway_ms": quantile_ms(ours, q),
            "added": quantile_gap_ms(ours, direct, q),
        }
    print(result)
    return result


async def saturate(http: aiohttp.ClientSession, url: str) -> dict[str, Any]:
    """The most one gateway process can serve, with clients that send again at once."""
    stop = time.perf_counter() + CLOSED_LOOP_SECONDS
    done = 0

    async def client() -> None:
        nonlocal done
        while time.perf_counter() < stop:
            await call(http, url, stream=False)
            done += 1

    await asyncio.gather(*(client() for _ in range(CLOSED_LOOP_CLIENTS)))
    return {
        "clients": CLOSED_LOOP_CLIENTS,
        "seconds": CLOSED_LOOP_SECONDS,
        "requests_per_s": round(done / CLOSED_LOOP_SECONDS, 1),
        "ceiling_from_provider_delay": round(CLOSED_LOOP_CLIENTS / 0.020, 1),
    }


if __name__ == "__main__":
    asyncio.run(main())
