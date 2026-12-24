"""Sends mixed traffic to the compose stack, with an outage in the middle, to fill the dashboard."""

from __future__ import annotations

import asyncio
import json
import random
import subprocess
import sys
import time

import aiohttp

URL = "http://127.0.0.1:8080/v1/chat/completions"
TEAMS = {"support": (3000, 100.0), "search": (3000, 100.0), "intern-sandbox": (30, 0.02)}


def turnpike(*args: str) -> str:
    command = ["docker", "compose", "exec", "-T", "gateway", "turnpike", *args]
    return subprocess.run(command, check=True, capture_output=True, text=True).stdout


async def main(seconds: float) -> None:
    keys = []
    for team, (rpm, budget) in TEAMS.items():
        turnpike("team", "set", team, f"--rpm={rpm}", "--tpm=3000000", f"--budget-usd={budget}")
        keys.append(json.loads(turnpike("key", "create", team))["key"])
    rng = random.Random(3)
    started = time.monotonic()
    async with aiohttp.ClientSession() as http:

        async def one() -> None:
            topic = rng.choice(["refunds", "shipping", "invoices", "returns", "passwords"])
            body = {
                "model": "fast",
                "stream": rng.random() < 0.7,
                "messages": [{"role": "user", "content": f"Tell me about {topic}. " * 8}],
            }
            if rng.random() < 0.3:
                body["temperature"] = 0
            headers = {"authorization": f"Bearer {rng.choices(keys, [5, 3, 1])[0]}"}
            try:
                async with http.post(URL, json=body, headers=headers) as response:
                    if rng.random() < 0.05:
                        await response.content.readline()  # then hang up
                    else:
                        await response.read()
            except aiohttp.ClientError as exc:
                print(exc)

        async def provider_a(mode: str) -> None:
            async with http.post("http://127.0.0.1:9001/control", json={"mode": mode}):
                pass

        tasks = []
        broken = False
        while (elapsed := time.monotonic() - started) < seconds:
            if (outage := 0.45 < elapsed / seconds < 0.7) != broken:
                broken = outage
                await provider_a("503" if outage else "ok")
            tasks.append(asyncio.create_task(one()))
            await asyncio.sleep(rng.expovariate(12))
        await asyncio.gather(*tasks)


asyncio.run(main(float(sys.argv[1])))
