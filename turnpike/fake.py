"""A deterministic stand-in for an OpenAI-compatible provider.

Used by the tests, the benchmarks, the Kubernetes job and the demo. It can be told to fail in
each way a real provider fails, and it counts what it would have billed, so a test can compare
the gateway's ledger with the provider's side of the story.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import random
from dataclasses import asdict, dataclass, field, fields
from typing import Any

from aiohttp import web

_WORDS = [f"{a}{b}" for a in ("am", "bas", "ced", "del", "em") for b in ("ber", "in", "ar", "ta")]


@dataclass
class Behaviour:
    mode: str = "ok"
    """ok, hang, break_stream, error_stream, truncate_stream, or an HTTP status such as 503."""
    fail_rate: float = 1.0
    """Share of calls that get the failing mode."""
    first_chunk_ms: float = 0.0
    chunk_ms: float = 0.0
    chunks: int = 8
    break_after: int = 3


@dataclass
class Stats:
    calls: int = 0
    completed: int = 0
    failed: int = 0
    cancelled: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    last_body: dict[str, Any] = field(default_factory=dict)


class FakeProvider:
    def __init__(self, behaviour: Behaviour | None = None, seed: int = 0) -> None:
        self.behaviour = behaviour or Behaviour()
        self.stats = Stats()
        self._random = random.Random(seed)

    def app(self) -> web.Application:
        app = web.Application(client_max_size=8 * 2**20)
        app.router.add_post("/v1/chat/completions", self._chat)
        app.router.add_post("/control", self._control)
        app.router.add_get("/stats", self._stats)
        app.router.add_get("/healthz", self._health)
        return app

    async def start(self, host: str, port: int) -> tuple[web.AppRunner, int]:
        # Cancelling handlers is what makes a dropped connection visible, as real providers do.
        runner = web.AppRunner(
            self.app(), handler_cancellation=True, access_log=None, shutdown_timeout=0.5
        )
        await runner.setup()
        site = web.TCPSite(runner, host, port)
        await site.start()
        return runner, runner.addresses[0][1]

    async def _health(self, _: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def _stats(self, _: web.Request) -> web.Response:
        return web.json_response(asdict(self.stats))

    async def _control(self, request: web.Request) -> web.Response:
        changes = await request.json()
        known = {f.name for f in fields(Behaviour)}
        if not set(changes) <= known:
            return web.json_response({"error": f"known fields: {sorted(known)}"}, status=400)
        self.behaviour = Behaviour(**(asdict(self.behaviour) | changes))
        return web.json_response(asdict(self.behaviour))

    async def _chat(self, request: web.Request) -> web.StreamResponse:
        body = await request.json()
        self.stats.calls += 1
        self.stats.last_body = body
        behaviour = self.behaviour
        failing = behaviour.mode != "ok" and self._random.random() < behaviour.fail_rate
        mode = behaviour.mode if failing else "ok"
        try:
            if mode.isdigit():
                self.stats.failed += 1
                return web.json_response(
                    {"error": {"message": f"fake {mode}", "type": "fake", "code": mode}},
                    status=int(mode),
                    headers={"retry-after": "7"} if mode == "429" else None,
                )
            if mode == "hang":
                await asyncio.sleep(3600)
            self.stats.prompt_tokens += count_prompt_tokens(body)
            await asyncio.sleep(behaviour.first_chunk_ms / 1000)
            deltas, finish = _reply(body, behaviour.chunks)
            if body.get("stream"):
                return await self._send_stream(request, body, deltas, finish, mode)
            await asyncio.sleep(behaviour.chunk_ms / 1000 * len(deltas))
            self.stats.completion_tokens += len(deltas)
            self.stats.completed += 1
            return web.json_response(_completion(body, deltas, finish))
        except (asyncio.CancelledError, ConnectionResetError):
            self.stats.cancelled += 1
            raise

    async def _send_stream(
        self,
        request: web.Request,
        body: dict[str, Any],
        deltas: list[dict[str, Any]],
        finish: str,
        mode: str,
    ) -> web.StreamResponse:
        response = web.StreamResponse(headers={"content-type": "text/event-stream"})
        await response.prepare(request)
        head = _head(body) | {"object": "chat.completion.chunk"}
        options = body.get("stream_options") or {}

        async def send(payload: dict[str, Any]) -> None:
            await response.write(b"data: " + json.dumps(head | payload).encode() + b"\n\n")

        def choice(delta: dict[str, Any], reason: str | None = None) -> dict[str, Any]:
            return {"choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}

        await send(choice({"role": "assistant", "content": ""}))
        for index, delta in enumerate(deltas):
            if mode.endswith("_stream") and index == self.behaviour.break_after:
                self.stats.failed += 1
                if mode == "error_stream":
                    await response.write(b'data: {"error": {"message": "fake overload"}}\n\n')
                elif mode == "break_stream" and request.transport is not None:
                    await asyncio.sleep(0.05)  # abort() discards what is not sent yet
                    request.transport.abort()
                return response
            await asyncio.sleep(self.behaviour.chunk_ms / 1000)
            await send(choice(delta))
            self.stats.completion_tokens += 1
        await send(choice({}, finish))
        if options.get("include_usage"):
            await send({"choices": [], "usage": _usage(body, len(deltas))})
        await response.write(b"data: [DONE]\n\n")
        self.stats.completed += 1
        return response


def count_prompt_tokens(body: dict[str, Any]) -> int:
    """About four characters per token, as for English text."""
    return max(1, len(json.dumps(body["messages"])) // 4)


def reply_text(body: dict[str, Any], words: int) -> str:
    """The text a healthy fake gives for this body, so callers can check for lost chunks."""
    digest = hashlib.sha256(json.dumps(body["messages"], sort_keys=True).encode()).digest()
    rng = random.Random(digest)
    return " ".join(rng.choice(_WORDS) for _ in range(words))


def _reply(body: dict[str, Any], words: int) -> tuple[list[dict[str, Any]], str]:
    limit = body.get("max_completion_tokens") or body.get("max_tokens") or words
    if body.get("tools") and body["messages"][-1]["role"] != "tool":
        name = body["tools"][0]["function"]["name"]
        call: dict[str, Any] = {"index": 0, "id": "call_fake", "type": "function"}
        return [
            {"tool_calls": [call | {"function": {"name": name, "arguments": ""}}]},
            {"tool_calls": [{"index": 0, "function": {"arguments": '{"city": '}}]},
            {"tool_calls": [{"index": 0, "function": {"arguments": '"Lahore"}'}}]},
        ], "tool_calls"
    text = reply_text(body, words).split(" ")
    deltas = [{"content": w if i == 0 else f" {w}"} for i, w in enumerate(text)]
    return deltas[:limit], "length" if limit < len(deltas) else "stop"


def _head(body: dict[str, Any]) -> dict[str, Any]:
    return {"id": "chatcmpl-fake", "created": 1_760_000_000, "model": body["model"]}


def _usage(body: dict[str, Any], completion_tokens: int) -> dict[str, Any]:
    prompt_tokens = count_prompt_tokens(body)
    return {
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
        "prompt_tokens_details": {"cached_tokens": 0},
    }


def _completion(body: dict[str, Any], deltas: list[dict[str, Any]], finish: str) -> dict[str, Any]:
    message: dict[str, Any] = {"role": "assistant", "content": None}
    if finish == "tool_calls":
        function = {
            "name": deltas[0]["tool_calls"][0]["function"]["name"],
            "arguments": "".join(d["tool_calls"][0]["function"]["arguments"] for d in deltas),
        }
        message["tool_calls"] = [{"id": "call_fake", "type": "function", "function": function}]
    else:
        message["content"] = "".join(d["content"] for d in deltas)
    choice = {"index": 0, "message": message, "finish_reason": finish, "logprobs": None}
    return _head(body) | {
        "object": "chat.completion",
        "choices": [choice],
        "usage": _usage(body, len(deltas)),
    }
