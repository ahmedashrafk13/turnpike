"""Everything in one process: no Redis server, no provider account, no cost."""

from __future__ import annotations

from typing import cast

import uvicorn
from redis.asyncio import Redis

from turnpike.app import create_app
from turnpike.config import Settings
from turnpike.fake import Behaviour, FakeProvider
from turnpike.ledger import Ledger, Team

_BANNER = """
Turnpike demo: gateway on http://127.0.0.1:{port}/v1, model "demo", two fake providers.

  curl -N http://127.0.0.1:{port}/v1/chat/completions \\
    -H "authorization: Bearer {key}" -H "content-type: application/json" \\
    -d '{{"model": "demo", "stream": true, "messages": [{{"role": "user", "content": "hi"}}]}}'

Break the first provider, then send the request again. The second provider answers.

  curl http://127.0.0.1:{primary}/control -d '{{"mode": "503"}}'

Metrics are on http://127.0.0.1:{port}/metrics
"""


async def run_demo(port: int) -> None:
    from fakeredis import FakeAsyncRedis

    behaviour = Behaviour(first_chunk_ms=150, chunk_ms=40, chunks=20)
    primary, primary_port = await FakeProvider(behaviour).start("127.0.0.1", 0)
    backup, backup_port = await FakeProvider(behaviour).start("127.0.0.1", 0)
    price = {"input": 0.4, "output": 1.6}
    settings = Settings.model_validate(
        {
            "providers": {
                "primary": {"base_url": f"http://127.0.0.1:{primary_port}/v1"},
                "backup": {"base_url": f"http://127.0.0.1:{backup_port}/v1"},
            },
            "models": {
                "demo": {
                    "targets": [
                        {"provider": "primary", "model": "fake-a", "price": price},
                        {"provider": "backup", "model": "fake-b", "price": price},
                    ],
                    "max_output_tokens": 256,
                    "cache": {},
                }
            },
        }
    )
    redis = cast(Redis, FakeAsyncRedis(max_connections=1000))
    ledger = Ledger(redis, settings.lease_s)
    await ledger.put_team(Team("demo", rpm=60, tpm=100_000, budget_usd=0.05, period="day"))
    _, key = await ledger.create_key("demo")
    print(_BANNER.format(port=port, key=key, primary=primary_port), flush=True)
    server = uvicorn.Server(
        uvicorn.Config(
            create_app(settings, lambda: redis),
            host="127.0.0.1",
            port=port,
            ws="none",
            access_log=False,
            log_level="warning",
        )
    )
    try:
        await server.serve()
    finally:
        await primary.cleanup()
        await backup.cleanup()
