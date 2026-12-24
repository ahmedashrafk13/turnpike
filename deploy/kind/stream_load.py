"""Runs in a pod: keeps a fixed number of streams open and checks every one of them.

A stream counts as good only if its text is exactly what the provider sends and it ends with
[DONE]. Nothing is retried. Each stream uses a new connection, so kube-proxy picks a pod for it.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from typing import Any

import aiohttp

from turnpike.fake import reply_text

URL = os.environ["GATEWAY_URL"] + "/v1/chat/completions"
CONCURRENCY = int(os.environ["CONCURRENCY"])
SECONDS = float(os.environ["SECONDS_TO_RUN"])
CHUNKS = 60


async def one_stream(index: int) -> dict[str, Any]:
    body = {
        "model": "m",
        "stream": True,
        "messages": [{"role": "user", "content": f"question {index}"}],
    }
    record: dict[str, Any] = {"start": time.time(), "pod": "", "error": None}
    text, done = [], False
    try:
        async with (
            aiohttp.ClientSession(
                headers={"authorization": f"Bearer {os.environ['API_KEY']}"},
                timeout=aiohttp.ClientTimeout(total=40, connect=5),
            ) as http,
            http.post(URL, json=body) as response,
        ):
            record["pod"] = response.headers.get("x-turnpike-pod", "")
            if response.status != 200:
                raise RuntimeError(f"status {response.status}: {await response.text()}")
            async for line in response.content:
                if not line.startswith(b"data: "):
                    continue
                data = line[6:].strip()
                if data == b"[DONE]":
                    done = True
                    continue
                chunk = json.loads(data)
                if "error" in chunk:
                    raise RuntimeError(chunk["error"]["message"])
                text += [c["delta"].get("content") or "" for c in chunk["choices"]]
        if not done or "".join(text) != reply_text(body, CHUNKS):
            raise RuntimeError(f"incomplete after {len(text)} chunks")
    except Exception as exc:
        record["error"] = f"{type(exc).__name__}: {exc}"
    record["end"] = time.time()
    return record


async def main() -> None:
    stop = time.time() + SECONDS
    records: list[dict[str, Any]] = []

    async def client(number: int) -> None:
        await asyncio.sleep(6 * number / CONCURRENCY)  # spread the starts over one stream length
        turn = 0
        while time.time() < stop:
            records.append(await one_stream(number * 10_000 + turn))
            turn += 1

    await asyncio.gather(*(client(n) for n in range(CONCURRENCY)))
    json.dump(records, sys.stdout)


asyncio.run(main())
