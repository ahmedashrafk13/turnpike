"""A small run against real models on Azure OpenAI, through the official client.

Needs OPENAI_BASE_URL and OPENAI_API_KEY. The team's budget is the spending cap, so the gateway
under test also guards the bill. Redis is in memory, because this checks billing, not speed.
"""

from __future__ import annotations

import asyncio
import math
import os
import socket
import time
from collections.abc import Iterable
from fractions import Fraction
from typing import Any, cast

import uvicorn
from fakeredis import FakeAsyncRedis
from openai import AsyncOpenAI
from openai.types.chat import ChatCompletionMessageParam, ChatCompletionToolParam
from redis.asyncio import Redis

from bench.common import save
from turnpike.app import create_app
from turnpike.config import Settings
from turnpike.gateway import Gateway
from turnpike.ledger import Ledger, Team
from turnpike.pricing import Bounds, Usage, estimate_tokens, nano_to_usd

BUDGET_USD = 0.25
# Published list prices in dollars per million tokens, December 2026: docs/azure-run.md.
MINI = {"input": 0.40, "cached_input": 0.10, "output": 1.60}
SOL = {"input": 2.00, "cached_input": 0.20, "output": 10.00}
QUESTIONS = [
    "In two sentences, what does a circuit breaker do in a distributed system?",
    "Name three causes of tail latency. One line each.",
    "اردو میں ایک جملے میں بتائیں کہ بارش کیسے بنتی ہے؟",
    "Explain idempotency to a new developer in under 60 words.",
    "用一句话解释什么是负载均衡。",
    'Turn this into JSON with keys name and age: "Sara is 31 years old."',
    "Write a Python function that returns the median of a list. Code only.",
    "What is the difference between a mutex and a semaphore? Be brief.",
]
WEATHER: ChatCompletionToolParam = {
    "type": "function",
    "function": {
        "name": "get_weather",
        "description": "Current weather for a city",
        "parameters": {
            "type": "object",
            "properties": {"city": {"type": "string"}},
            "required": ["city"],
        },
    },
}


def settings() -> Settings:
    azure = {
        "base_url": "${OPENAI_BASE_URL}",
        "api_key_env": "OPENAI_API_KEY",
        "semconv_name": "azure.ai.openai",
    }
    mini = {"provider": "azure", "model": "gpt-4.1-mini", "price": MINI}
    sol = {
        "provider": "azure",
        "model": "gpt-6-sol",
        "price": SOL,
        "params": {"reasoning_effort": "none"},
    }
    missing = {"provider": "azure", "model": "no-such-deployment", "price": MINI}
    common = {"max_output_tokens": 300, "cache": {}}
    return Settings.model_validate(
        {
            "providers": {"azure": azure},
            "models": {
                "mini": common | {"targets": [mini]},
                "sol": common | {"targets": [sol]},
                "falls-back": common | {"targets": [missing, mini]},
            },
        }
    )


def ask(text: str) -> list[ChatCompletionMessageParam]:
    return [{"role": "user", "content": text}]


class Run:
    def __init__(self, client: AsyncOpenAI, gateway: Gateway, team: Team) -> None:
        self.client = client
        self.gateway = gateway
        self.team = team
        self.calls: list[dict[str, Any]] = []

    async def spent(self) -> int:
        registry = self.gateway.telemetry.registry
        while registry.get_sample_value("turnpike_requests_in_flight"):  # noqa: ASYNC110
            await asyncio.sleep(0.01)
        await self.gateway.drain()
        return (await self.gateway.ledger.state(self.team)).spent

    async def call(
        self,
        case: str,
        model: str,
        messages: list[ChatCompletionMessageParam],
        *,
        stream: bool,
        tools: Iterable[ChatCompletionToolParam] = (),
        leave_after: int | None = None,
    ) -> dict[str, Any]:
        """Make one call, and compare what the ledger charged with the usage the model reported."""
        before = await self.spent()
        started = time.perf_counter()
        extra: dict[str, Any] = {"tools": list(tools)} if tools else {}
        record: dict[str, Any] = {"case": case, "model": model, "stream": stream}
        usage: Usage | None = None
        text, chunks = "", 0
        if stream:
            raw = await self.client.chat.completions.with_raw_response.create(
                model=model,
                messages=messages,
                stream=True,
                stream_options={"include_usage": True},
                **extra,
            )
            events = raw.parse()
            async for chunk in events:
                if chunks == 0:
                    record["first_chunk_s"] = round(time.perf_counter() - started, 3)
                chunks += 1
                if chunk.usage:
                    usage = Usage.from_response(chunk.usage.model_dump())
                for choice in chunk.choices:
                    text += choice.delta.content or ""
                if leave_after is not None and chunks >= leave_after:
                    await events.close()
                    break
        else:
            raw_reply = await self.client.chat.completions.with_raw_response.create(
                model=model, messages=messages, **extra
            )
            raw = cast(Any, raw_reply)
            reply = raw_reply.parse()
            usage = Usage.from_response(reply.usage.model_dump() if reply.usage else None)
            message = reply.choices[0].message
            text = message.content or ""
            if message.tool_calls:
                record["tool_calls"] = [
                    c.function.model_dump() for c in message.tool_calls if c.type == "function"
                ]
        record["seconds"] = round(time.perf_counter() - started, 3)
        record["target"] = raw.headers.get("x-turnpike-target")
        record["attempts"] = raw.headers.get("x-turnpike-attempts")
        record["cache"] = raw.headers.get("x-turnpike-cache")
        charged = await self.spent() - before
        record["charged_usd"] = nano_to_usd(charged)
        body = {"messages": messages} | extra
        bounds = Bounds.of(body, 300, 1)
        if usage is not None:
            # Worked out here from the price list, not with the gateway's own arithmetic.
            price = {k: Fraction(str(v)) for k, v in (SOL if model == "sol" else MINI).items()}
            expected = 1000 * (
                (usage.prompt_tokens - usage.cached_tokens) * price["input"]
                + usage.cached_tokens * price["cached_input"]
                + usage.completion_tokens * price["output"]
            )
            record |= {
                "prompt_tokens": usage.prompt_tokens,
                "cached_tokens": usage.cached_tokens,
                "completion_tokens": usage.completion_tokens,
                "charge_matches_usage": charged == math.ceil(expected),
                "input_bound_tokens": bounds.input_max,
                "input_estimate_tokens": bounds.input_estimate,
                "output_estimate_tokens": estimate_tokens(len(text.encode())),
                "output_chunks": chunks,
            }
        self.calls.append(record)
        print({k: v for k, v in record.items() if k != "tool_calls"})
        return record


async def main() -> None:
    redis = cast(Redis, FakeAsyncRedis(max_connections=1000))
    config = settings()
    ledger = Ledger(redis, config.lease_s)
    team = Team("azure-run", rpm=600, tpm=1_000_000, budget_usd=BUDGET_USD, period="total")
    await ledger.put_team(team)
    _, key = await ledger.create_key(team.name)

    app = create_app(config, lambda: redis)
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, ws="none", access_log=False, log_level="warning"))
    serving = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:  # noqa: ASYNC110
        await asyncio.sleep(0.05)
    client = AsyncOpenAI(
        base_url=f"http://127.0.0.1:{sock.getsockname()[1]}/v1", api_key=key, max_retries=8
    )
    run = Run(client, app.state.gateway, team)
    try:
        for index, question in enumerate(QUESTIONS):
            await run.call("question", "mini", ask(question), stream=index % 2 == 0)
        for question in QUESTIONS[:3]:
            await run.call("question", "sol", ask(question), stream=True)
        for model in ("mini", "sol"):
            await run.call(
                "tool call", model, ask("What is the weather in Lahore?"),
                stream=False, tools=[WEATHER],
            )  # fmt: skip
        await run.call("fallback", "falls-back", ask("Say hello in French."), stream=True)
        long = ask("Write a detailed 250-word history of the bicycle.")
        full = await run.call("whole stream", "mini", long, stream=True)
        left = await run.call("client leaves", "mini", long, stream=True, leave_after=60)
        state = (await run.gateway.ledger.state(team)).as_usd()
    finally:
        await client.close()
        server.should_exit = True
        await serving
    with_usage = [c for c in run.calls if "prompt_tokens" in c]
    streamed = [c for c in with_usage if c["stream"] and c["completion_tokens"]]
    save(
        "azure",
        {
            "endpoint": "Azure OpenAI" if "azure" in os.environ["OPENAI_BASE_URL"] else "OpenAI",
            "prices_usd_per_million": {"gpt-4.1-mini": MINI, "gpt-6-sol": SOL},
            "totals": {
                "calls": len(run.calls),
                "prompt_tokens": sum(c["prompt_tokens"] for c in with_usage),
                "completion_tokens": sum(c["completion_tokens"] for c in with_usage),
                "ledger": state,
            },
            "checks": {
                "every_reported_usage_was_charged_exactly": all(
                    c["charge_matches_usage"] for c in with_usage
                ),
                "input_bound_always_held": all(
                    c["input_bound_tokens"] >= c["prompt_tokens"] for c in with_usage
                ),
                "smallest_bound_over_actual_input": round(
                    min(c["input_bound_tokens"] / c["prompt_tokens"] for c in with_usage), 2
                ),
                "chunks_over_output_tokens": [
                    round(c["output_chunks"] / c["completion_tokens"], 2) for c in streamed
                ],
                "charged_for_the_abandoned_stream_usd": left["charged_usd"],
                "charged_for_the_same_stream_in_full_usd": full["charged_usd"],
            },
            "calls": run.calls,
        },
    )


if __name__ == "__main__":
    asyncio.run(main())
