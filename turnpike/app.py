"""HTTP surface."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import aiohttp
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis
from redis.exceptions import RedisError

from turnpike import __version__
from turnpike.cache import Embedder, FastEmbedder
from turnpike.config import Settings
from turnpike.errors import GatewayError
from turnpike.gateway import Gateway
from turnpike.telemetry import Telemetry

_MAX_SSE_LINE = 2**20


def create_app(
    settings: Settings,
    connect: Callable[[], Redis],
    *,
    telemetry: Telemetry | None = None,
    embedder: Embedder | None = None,
) -> FastAPI:
    metrics = telemetry or Telemetry()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        nonlocal embedder
        if embedder is None and any(m.cache and m.cache.semantic for m in settings.models.values()):
            embedder = await asyncio.to_thread(FastEmbedder)
        redis = connect()
        async with aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=0, keepalive_timeout=30),
            read_bufsize=_MAX_SSE_LINE,
            auto_decompress=True,
        ) as session:
            app.state.gateway = Gateway(settings, redis, session, metrics, embedder=embedder)
            app.state.redis = redis
            app.state.ready = False
            yield
            await app.state.gateway.drain()
        await redis.aclose()
        metrics.shutdown()

    app = FastAPI(
        title="Turnpike",
        version=__version__,
        lifespan=lifespan,
        openapi_url=None,
        telemetry={
            "tracer_provider": metrics.tracer_provider,
            "metrics": False,  # served by /metrics instead
            "logs": False,
            "operation_spans": False,
            "auto_configure": False,
            "exclude": lambda scope: not scope["path"].startswith("/v1/"),
        },
    )

    @app.post("/v1/chat/completions")
    async def chat(request: Request) -> Response:
        gateway: Gateway = request.app.state.gateway
        return await gateway.chat(request)

    @app.get("/v1/models")
    async def models(request: Request) -> Response:
        gateway: Gateway = request.app.state.gateway
        try:
            await gateway.authenticate(request.headers)
        except GatewayError as exc:
            return exc.response()
        data = [
            {"id": alias, "object": "model", "created": 0, "owned_by": "turnpike"}
            for alias in settings.models
        ]
        return JSONResponse({"object": "list", "data": data})

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    @app.get("/readyz")
    async def ready(request: Request) -> Response:
        # Redis has to answer once. After that a Redis outage must not fail readiness: it would
        # take every pod out of the Service together and turn clean 503s into refused connections.
        if not request.app.state.ready:
            try:
                async with asyncio.timeout(1):
                    await request.app.state.redis.ping()
            except (RedisError, OSError, TimeoutError):
                return JSONResponse({"status": "waiting for redis"}, status_code=503)
            request.app.state.ready = True
        return JSONResponse({"status": "ready"})

    @app.get("/metrics")
    async def metrics_page(request: Request) -> Response:
        gateway: Gateway = request.app.state.gateway
        return Response(generate_latest(gateway.telemetry.registry), media_type=CONTENT_TYPE_LATEST)

    return app
