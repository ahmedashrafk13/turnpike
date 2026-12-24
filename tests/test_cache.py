from __future__ import annotations

import numpy as np
import pytest
from numpy.typing import NDArray
from openai.types.chat import ChatCompletionUserMessageParam
from redis.asyncio import Redis

from tests.conftest import Stack, StackFactory, chat
from turnpike.cache import ResponseCache
from turnpike.config import CacheSpec, SemanticCacheSpec
from turnpike.ledger import Team

CACHED = {"cache": {"ttl_s": 60}}


class WordEmbedder:
    """Stands in for a model: texts that share words are similar."""

    def embed(self, text: str) -> NDArray[np.float32]:
        vector = np.zeros(64, dtype=np.float32)
        for word in text.lower().split():
            vector[sum(word.encode()) % 64] += 1
        return vector / np.linalg.norm(vector)


@pytest.fixture
async def cached(make_stack: StackFactory) -> Stack:
    return await make_stack(model=CACHED)


async def test_repeat_is_free_and_identical(cached: Stack) -> None:
    first = await cached.post(chat(temperature=0))
    spent = (await cached.state()).spent
    second = await cached.post(chat(temperature=0))
    assert first.headers["x-turnpike-cache"] == "miss"
    assert second.headers["x-turnpike-cache"] == "exact"
    assert await second.json() == await first.json()
    assert cached.a.stats.calls == 1
    assert (await cached.state()).spent == spent


async def test_a_stream_fills_the_cache_and_a_hit_can_be_streamed(cached: Stack) -> None:
    question: ChatCompletionUserMessageParam = {"role": "user", "content": "hi"}

    async def ask() -> str:
        stream = await cached.openai.chat.completions.create(
            model="m", messages=[question], temperature=0, stream=True
        )
        return "".join([c.choices[0].delta.content or "" async for c in stream])

    first = await ask()
    await cached.state()
    assert await ask() == first != ""
    plain = await cached.openai.chat.completions.create(
        model="m", messages=[question], temperature=0
    )
    assert plain.choices[0].message.content == first
    assert cached.a.stats.calls == 1


async def test_sampled_replies_are_not_reused_unless_asked(cached: Stack) -> None:
    for _ in range(2):
        await cached.post(chat())
    assert cached.a.stats.calls == 2
    for _ in range(2):
        await cached.post(chat(), x_turnpike_cache="on")
        await cached.gateway.drain()
    assert cached.a.stats.calls == 3
    await cached.post(chat(temperature=0), x_turnpike_cache="off")
    assert cached.a.stats.calls == 4


@pytest.mark.parametrize(
    "change",
    [{"max_tokens": 3}, {"seed": 1}, {"messages": [{"role": "user", "content": "other"}]}],
)
async def test_any_difference_in_the_request_misses(
    cached: Stack, change: dict[str, object]
) -> None:
    await cached.post(chat(temperature=0))
    await cached.gateway.drain()
    response = await cached.post(chat(temperature=0) | change)
    assert response.headers["x-turnpike-cache"] == "miss"


async def test_truncated_and_broken_replies_are_not_stored(cached: Stack) -> None:
    await cached.post(chat(temperature=0, max_tokens=2))  # finish_reason is length
    cached.a.behaviour.mode = "truncate_stream"
    await (await cached.post(chat(temperature=0, stream=True))).read()
    cached.a.behaviour.mode = "ok"
    await cached.gateway.drain()
    for body in (chat(temperature=0, max_tokens=2), chat(temperature=0, stream=True)):
        assert (await cached.post(body)).headers["x-turnpike-cache"] == "miss"


async def test_teams_do_not_share_entries(redis: Redis) -> None:
    cache, spec = ResponseCache(redis), CacheSpec()
    body = chat(temperature=0)
    await cache.put("one", spec, body, {"id": "x"})
    assert await cache.get("one", spec, body) is not None
    assert await cache.get("two", spec, body) is None


async def test_semantic_match_needs_the_same_context(redis: Redis) -> None:
    cache = ResponseCache(redis, WordEmbedder())
    spec = CacheSpec(semantic=SemanticCacheSpec(threshold=0.8, max_entries=2))
    asked = chat("how do I reset my password please")
    await cache.put("t", spec, asked, {"id": "answer"})

    hit = await cache.get("t", spec, chat("please how do I reset my password"))
    assert hit is not None
    assert (hit.kind, hit.completion) == ("semantic", {"id": "answer"})
    assert await cache.get("t", spec, chat("what is the capital of Peru")) is None

    system = {"role": "system", "content": "Answer in Urdu"}
    question = {"role": "user", "content": "please how do I reset my password"}
    other = {"model": "m", "messages": [system, question]}
    assert await cache.get("t", spec, other) is None
    with_tools = chat("please how do I reset my password", tools=[{"type": "function"}])
    assert await cache.get("t", spec, with_tools) is None


async def test_semantic_index_is_bounded_and_skips_expired_entries(redis: Redis) -> None:
    cache = ResponseCache(redis, WordEmbedder())
    spec = CacheSpec(semantic=SemanticCacheSpec(threshold=0.9, max_entries=2))
    for text in ("alpha beta gamma", "delta epsilon zeta", "eta theta iota"):
        await cache.put("t", spec, chat(text), {"id": text})
    assert await cache.get("t", spec, chat("gamma beta alpha")) is None  # pushed out
    assert await cache.get("t", spec, chat("zeta epsilon delta")) is not None
    async for key in redis.scan_iter("tp:*:cache:*"):
        await redis.delete(key)
    assert await cache.get("t", spec, chat("zeta epsilon delta")) is None


async def test_semantic_cache_end_to_end(make_stack: StackFactory) -> None:
    stack = await make_stack(
        model={"cache": {"semantic": {"threshold": 0.8}}},
        embedder=WordEmbedder(),
        team=Team("acme", rpm=100, tpm=100_000, budget_usd=1),
    )
    await stack.post(chat("tell me about river deltas", temperature=0))
    await stack.gateway.drain()
    response = await stack.post(chat("about river deltas tell me", temperature=0))
    assert response.headers["x-turnpike-cache"] == "semantic"
    assert stack.a.stats.calls == 1
