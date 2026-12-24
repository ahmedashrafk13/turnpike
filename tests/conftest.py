"""Fixtures. Redis is fakeredis, or a real server when TURNPIKE_TEST_REDIS_URL is set.

The gateway runs on a real socket, because disconnects and streaming do not behave the same
through an in-process ASGI client.
"""

from __future__ import annotations

import asyncio
import os
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, cast

import aiohttp
import pytest
import uvicorn
from openai import AsyncOpenAI
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from redis.asyncio import Redis

from turnpike.app import create_app
from turnpike.cache import Embedder
from turnpike.cli import connect
from turnpike.config import Settings
from turnpike.fake import Behaviour, FakeProvider
from turnpike.gateway import Gateway
from turnpike.ledger import Ledger, LedgerState, Team
from turnpike.telemetry import Telemetry

REDIS_URL = os.environ.get("TURNPIKE_TEST_REDIS_URL")
PRICE = {"input": 1.0, "output": 4.0}


async def fresh_redis() -> Redis:
    if REDIS_URL is None:
        from fakeredis import FakeAsyncRedis

        return cast(Redis, FakeAsyncRedis(max_connections=1000))
    worker = int(os.environ.get("PYTEST_XDIST_WORKER", "gw0").removeprefix("gw"))
    redis = connect(f"{REDIS_URL}/{worker}")
    await redis.flushdb()
    return redis


@pytest.fixture
async def redis() -> AsyncIterator[Redis]:
    client = await fresh_redis()
    yield client
    await client.aclose()


async def eventually(check: Callable[[], Awaitable[bool]], timeout_s: float = 5.0) -> None:
    async with asyncio.timeout(timeout_s):
        while not await check():  # noqa: ASYNC110  (the state lives in another task or in Redis)
            await asyncio.sleep(0.01)


@dataclass
class Stack:
    """A gateway with two fake providers, A first and B as the fallback."""

    a: FakeProvider
    b: FakeProvider
    gateway: Gateway
    base_url: str
    key: str
    team: Team
    spans: InMemorySpanExporter
    http: aiohttp.ClientSession
    openai: AsyncOpenAI

    async def state(self) -> LedgerState:
        """The ledger once every request has finished. A client can see its last byte earlier."""

        async def idle() -> bool:
            return self.metric("turnpike_requests_in_flight") == 0

        await eventually(idle)
        await self.gateway.drain()
        return await self.gateway.ledger.state(self.team)

    async def post(self, body: dict[str, Any], **headers: str) -> aiohttp.ClientResponse:
        return await self.http.post(
            f"{self.base_url}/v1/chat/completions",
            json=body,
            headers={"authorization": f"Bearer {self.key}"}
            | {k.replace("_", "-"): v for k, v in headers.items()},
        )

    def metric(self, name: str, **labels: str) -> float:
        return self.gateway.telemetry.registry.get_sample_value(name, labels) or 0.0


@dataclass
class StackFactory:
    _cleanups: list[Callable[[], Awaitable[Any]]] = field(default_factory=list)

    async def __call__(
        self,
        *,
        model: dict[str, Any] | None = None,
        provider: dict[str, Any] | None = None,
        settings: dict[str, Any] | None = None,
        team: Team | None = None,
        behaviour: Behaviour | None = None,
        targets: int = 2,
        embedder: Embedder | None = None,
    ) -> Stack:
        fakes = {"a": FakeProvider(behaviour), "b": FakeProvider(behaviour)}
        providers = {}
        for name, fake in fakes.items():
            runner, port = await fake.start("127.0.0.1", 0)
            self._cleanups.append(runner.cleanup)
            providers[name] = {"base_url": f"http://127.0.0.1:{port}/v1"} | (provider or {})
        spec = {
            "targets": [
                {"provider": name, "model": f"m-{name}", "price": PRICE}
                for name in ("a", "b")[:targets]
            ],
            "max_output_tokens": 64,
        }
        config = Settings.model_validate(
            {
                "providers": providers,
                "models": {"m": spec | (model or {})},
                "backoff_base_s": 0.001,
                "backoff_max_s": 0.002,
            }
            | (settings or {})
        )
        redis = await fresh_redis()
        self._cleanups.append(redis.aclose)
        team = team or Team("acme", rpm=10_000, tpm=10_000_000, budget_usd=10)
        ledger = Ledger(redis, config.lease_s)
        await ledger.put_team(team)
        _, key = await ledger.create_key(team.name)

        spans = InMemorySpanExporter()
        tracing = TracerProvider()
        tracing.add_span_processor(SimpleSpanProcessor(spans))
        app = create_app(config, lambda: redis, telemetry=Telemetry(tracing), embedder=embedder)
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        server = uvicorn.Server(
            uvicorn.Config(app, ws="none", access_log=False, log_level="error", lifespan="on")
        )
        task = asyncio.create_task(server.serve(sockets=[sock]))
        while not server.started:
            assert not task.done(), "the gateway did not start"
            await asyncio.sleep(0.005)

        async def stop() -> None:
            server.should_exit = True
            await task

        base_url = f"http://127.0.0.1:{sock.getsockname()[1]}"
        http = aiohttp.ClientSession()
        client = AsyncOpenAI(base_url=f"{base_url}/v1", api_key=key, max_retries=0)
        self._cleanups += [stop, client.close, http.close]
        return Stack(
            fakes["a"], fakes["b"], app.state.gateway, base_url, key, team, spans, http, client
        )

    async def cleanup(self) -> None:
        for step in reversed(self._cleanups):
            await step()


@pytest.fixture
async def make_stack() -> AsyncIterator[StackFactory]:
    factory = StackFactory()
    yield factory
    await factory.cleanup()


@pytest.fixture
async def stack(make_stack: StackFactory) -> Stack:
    return await make_stack()


def chat(content: str = "hello there", **extra: Any) -> dict[str, Any]:
    return {"model": "m", "messages": [{"role": "user", "content": content}]} | extra
