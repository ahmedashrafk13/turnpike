"""Shared pieces of the benchmarks: processes, load generation and statistics.

All benchmarks need a real Redis at TURNPIKE_REDIS_URL and write JSON into results/.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import platform
import random
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiohttp
import numpy as np
import yaml

from turnpike.cli import connect
from turnpike.config import Settings
from turnpike.ledger import Ledger, LedgerState, Team

RESULTS = Path(__file__).parent.parent / "results"
REDIS_URL = os.environ.get("TURNPIKE_REDIS_URL", "redis://127.0.0.1:6379/0")
PRICE = {"input": 0.40, "output": 1.60}


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@contextlib.asynccontextmanager
async def process(*args: str, port: int) -> AsyncIterator[str]:
    """Run a turnpike command in its own process until the block ends."""
    child = subprocess.Popen(  # noqa: ASYNC220  (returns at once)
        [sys.executable, "-m", "turnpike", *args, "--port", str(port)],
        env=os.environ | {"TURNPIKE_REDIS_URL": REDIS_URL},
        stdout=subprocess.DEVNULL,
    )
    url = f"http://127.0.0.1:{port}"
    try:
        async with aiohttp.ClientSession() as http, asyncio.timeout(60):
            while True:
                if child.poll() is not None:
                    raise RuntimeError(f"{args[0]} exited with {child.returncode}")
                with contextlib.suppress(aiohttp.ClientError):
                    async with http.get(f"{url}/healthz") as response:
                        if response.status == 200:
                            break
                await asyncio.sleep(0.05)
        yield url
    finally:
        child.terminate()
        child.wait(timeout=20)


@contextlib.asynccontextmanager
async def gateway(settings: dict[str, Any]) -> AsyncIterator[str]:
    Settings.model_validate(settings)
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "config.yaml"
        path.write_text(yaml.safe_dump(settings), encoding="utf-8")
        async with process("serve", "--config", str(path), port=free_port()) as url:
            yield url


async def new_team(name: str, budget_usd: float = 1000.0) -> tuple[Team, str]:
    """A team with rate limits out of the way, and an empty ledger."""
    redis = connect(REDIS_URL)
    team = Team(name, rpm=10**7, tpm=10**10, budget_usd=budget_usd, period="total")
    if old := [key async for key in redis.scan_iter(f"tp:{{{name}}}:*")]:
        await redis.delete(*old)
    ledger = Ledger(redis, lease_s=0)
    await ledger.put_team(team)
    _, key = await ledger.create_key(name)
    await redis.aclose()
    return team, key


async def ledger_state(team: Team) -> LedgerState:
    redis = connect(REDIS_URL)
    try:
        return await Ledger(redis, lease_s=0).state(team)
    finally:
        await redis.aclose()


@dataclass(frozen=True, slots=True)
class Sample:
    at: float
    """Seconds from the start of the run to when the request was due."""
    latency: float
    """Seconds from when it was due, so a stall is charged to every request it delays."""
    status: int
    target: str = ""


async def open_loop(
    rate: float, seconds: float, send: Callable[[int], Awaitable[tuple[int, str]]], seed: int
) -> list[Sample]:
    """Send at random times with the given mean rate, whether or not earlier requests are done."""
    rng = random.Random(seed)
    start = time.perf_counter() + 0.1

    async def one(index: int, due: float) -> Sample:
        await asyncio.sleep(max(0.0, start + due - time.perf_counter()))
        try:
            status, target = await send(index)
        except (aiohttp.ClientError, TimeoutError):
            status, target = 0, ""
        return Sample(due, time.perf_counter() - start - due, status, target)

    tasks: list[asyncio.Task[Sample]] = []
    due = 0.0
    while (due := due + rng.expovariate(rate)) < seconds:
        tasks.append(asyncio.create_task(one(len(tasks), due)))
    return await asyncio.gather(*tasks)


def quantile_ms(samples: Sequence[float], q: float) -> float:
    return round(float(np.quantile(samples, q)) * 1000, 3)


def quantile_gap_ms(
    ours: Sequence[float], base: Sequence[float], q: float, resamples: int = 2000
) -> dict[str, float]:
    """Difference between two quantiles, with a 95% percentile-bootstrap interval."""
    rng = np.random.default_rng(0)
    a, b = np.asarray(ours), np.asarray(base)
    gaps = [
        np.quantile(rng.choice(a, a.size), q) - np.quantile(rng.choice(b, b.size), q)
        for _ in range(resamples)
    ]
    low, high = np.quantile(gaps, [0.025, 0.975])
    gap = np.quantile(a, q) - np.quantile(b, q)
    return {
        "ms": round(float(gap) * 1000, 3),
        "low": round(float(low) * 1000, 3),
        "high": round(float(high) * 1000, 3),
    }


def save(name: str, payload: dict[str, Any]) -> None:
    RESULTS.mkdir(exist_ok=True)
    environment = {
        "when": datetime.now(UTC).isoformat(timespec="seconds"),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "cpu": _cpu(),
        "cores": os.cpu_count(),
        "runner": "GitHub Actions" if os.environ.get("GITHUB_ACTIONS") else "local",
        "run_url": _run_url(),
    }
    path = RESULTS / f"{name}.json"
    path.write_text(json.dumps({"environment": environment} | payload, indent=2) + "\n", "utf-8")
    print(f"wrote {path}")


def _cpu() -> str:
    with contextlib.suppress(OSError):
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    return platform.processor()


def _run_url() -> str | None:
    env = os.environ
    if "GITHUB_RUN_ID" not in env:
        return None
    return (
        f"{env['GITHUB_SERVER_URL']}/{env['GITHUB_REPOSITORY']}/actions/runs/{env['GITHUB_RUN_ID']}"
    )
