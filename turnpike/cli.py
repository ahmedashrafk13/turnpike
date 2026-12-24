"""Command line: run the gateway, and manage teams and keys."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import signal
from collections.abc import Awaitable, Callable
from dataclasses import asdict
from pathlib import Path

from redis.asyncio import BlockingConnectionPool, Redis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff
from redis.exceptions import ConnectionError as RedisConnectionError

from turnpike.ledger import Ledger, Team

_DEFAULT_REDIS = "redis://127.0.0.1:6379/0"


def connect(url: str) -> Redis:
    # Resending after a lost connection is safe: a repeated admit or settle has no effect, and a
    # repeated extend only reserves more, which settling gives back.
    pool = BlockingConnectionPool.from_url(
        url,
        # A burst waits for a connection for up to 'timeout'. The plain pool would fail instead.
        max_connections=64,
        timeout=2,
        socket_connect_timeout=1,
        socket_timeout=2,
        retry=Retry(ExponentialBackoff(cap=0.2, base=0.02), 2),
        retry_on_error=[RedisConnectionError],
    )
    return Redis.from_pool(pool)


def _redis_url() -> str:
    return os.environ.get("TURNPIKE_REDIS_URL", _DEFAULT_REDIS)


def _serve(args: argparse.Namespace) -> None:
    # Imported here so that the team and key commands start quickly.
    import uvicorn

    from turnpike.app import create_app
    from turnpike.config import load_settings

    settings = load_settings(args.config)
    url = _redis_url()
    uvicorn.run(
        create_app(settings, lambda: connect(url)),
        host=args.host,
        port=args.port,
        http="httptools",
        ws="none",
        access_log=False,
        log_level="info",
        # Longer than the 60 s idle timeout of common load balancers. If the gateway closed idle
        # connections first, a request sent at that moment would be lost.
        timeout_keep_alive=75,
        # After SIGTERM: keep serving while Kubernetes takes the pod out of the Service, then let
        # open streams finish. The chart's grace period is longer than the two together.
        timeout_lame_duck=args.lame_duck,
        timeout_graceful_shutdown=round(settings.route_timeout_s + settings.stream_max_s),
    )


def _with_ledger(action: Callable[[Ledger], Awaitable[object]]) -> None:
    async def run() -> None:
        redis = connect(_redis_url())
        try:
            print(json.dumps(await action(Ledger(redis, lease_s=0)), indent=2))
        finally:
            await redis.aclose()

    asyncio.run(run())


def _team_set(args: argparse.Namespace) -> None:
    team = Team(args.name, args.rpm, args.tpm, args.budget_usd, args.period, args.redact)

    async def action(ledger: Ledger) -> object:
        await ledger.put_team(team)
        return asdict(team)

    _with_ledger(action)


def _team_show(args: argparse.Namespace) -> None:
    async def action(ledger: Ledger) -> object:
        team = await ledger.get_team(args.name)
        if team is None:
            raise SystemExit(f"no team named {args.name}")
        return asdict(team) | (await ledger.state(team)).as_usd()

    _with_ledger(action)


def _key_create(args: argparse.Namespace) -> None:
    async def action(ledger: Ledger) -> object:
        try:
            key_id, key = await ledger.create_key(args.team)
        except ValueError as exc:
            raise SystemExit(str(exc)) from None
        return {"id": key_id, "key": key, "note": "shown once, only its hash is stored"}

    _with_ledger(action)


def _key_revoke(args: argparse.Namespace) -> None:
    async def action(ledger: Ledger) -> object:
        return {"revoked": await ledger.revoke_key(args.id)}

    _with_ledger(action)


def _fake_provider(args: argparse.Namespace) -> None:
    from turnpike.fake import Behaviour, FakeProvider

    behaviour = Behaviour(
        first_chunk_ms=args.first_chunk_ms, chunk_ms=args.chunk_ms, chunks=args.chunks
    )

    async def run() -> None:
        runner, port = await FakeProvider(behaviour).start(args.host, args.port)
        print(f"fake provider on port {port}", flush=True)
        stop = asyncio.Event()
        if os.name != "nt":
            for number in (signal.SIGTERM, signal.SIGINT):
                asyncio.get_running_loop().add_signal_handler(number, stop.set)
        try:
            await stop.wait()
        finally:
            await runner.cleanup()

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())


def _demo(args: argparse.Namespace) -> None:
    from turnpike.demo import run_demo

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run_demo(args.port))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="turnpike", description=__doc__)
    commands = parser.add_subparsers(required=True)

    serve = commands.add_parser("serve", help="run the gateway")
    serve.add_argument("--config", type=Path, required=True)
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8080)
    serve.add_argument("--lame-duck", type=int, default=0, metavar="SECONDS")
    serve.set_defaults(run=_serve)

    demo = commands.add_parser("demo", help="gateway, two fake providers and an in-memory Redis")
    demo.add_argument("--port", type=int, default=8080)
    demo.set_defaults(run=_demo)

    fake = commands.add_parser("fake-provider", help="a provider that costs nothing")
    fake.add_argument("--host", default="127.0.0.1")
    fake.add_argument("--port", type=int, default=9001)
    fake.add_argument("--first-chunk-ms", type=float, default=50)
    fake.add_argument("--chunk-ms", type=float, default=10)
    fake.add_argument("--chunks", type=int, default=20)
    fake.set_defaults(run=_fake_provider)

    team = commands.add_parser("team", help="limits and budgets").add_subparsers(required=True)
    team_set = team.add_parser("set", help="create or change a team")
    team_set.add_argument("name")
    team_set.add_argument("--rpm", type=int, required=True)
    team_set.add_argument("--tpm", type=int, required=True)
    team_set.add_argument("--budget-usd", type=float, required=True)
    team_set.add_argument("--period", choices=["day", "month", "total"], default="month")
    team_set.add_argument("--redact", action="store_true", help="remove PII from prompts")
    team_set.set_defaults(run=_team_set)
    team_show = team.add_parser("show", help="limits and current spend")
    team_show.add_argument("name")
    team_show.set_defaults(run=_team_show)

    key = commands.add_parser("key", help="virtual API keys").add_subparsers(required=True)
    key_create = key.add_parser("create")
    key_create.add_argument("team")
    key_create.set_defaults(run=_key_create)
    key_revoke = key.add_parser("revoke")
    key_revoke.add_argument("id")
    key_revoke.set_defaults(run=_key_revoke)
    return parser


def main() -> None:
    args = _parser().parse_args()
    args.run(args)
