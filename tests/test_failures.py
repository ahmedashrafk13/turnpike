"""What happens when providers and clients misbehave."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import openai
import pytest

from tests.conftest import PRICE, Stack, StackFactory, chat, eventually
from turnpike.config import Price
from turnpike.fake import Behaviour
from turnpike.ledger import Team
from turnpike.pricing import Bounds, usd_to_nano

FAST = {
    "connect_timeout_s": 0.3,
    "first_chunk_timeout_s": 0.3,
    "idle_timeout_s": 0.3,
    "response_timeout_s": 0.3,
}


def bound(body: dict[str, Any], limit: int = 64) -> int:
    return Bounds.of(body, limit, 1).worst_cost(Price(**PRICE))


async def read_events(response: Any) -> list[Any]:
    events = []
    async for line in response.content:
        if line.startswith(b"data: "):
            data = line[6:].strip()
            events.append("DONE" if data == b"[DONE]" else json.loads(data))
    return events


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("mode", ["500", "503", "429", "401", "404"])
async def test_falls_back_and_charges_only_the_provider_that_answered(
    stack: Stack, mode: str, stream: bool
) -> None:
    stack.a.behaviour.mode = mode
    response = await stack.post(chat(stream=stream))
    assert response.status == 200
    assert response.headers["x-turnpike-target"] == "b/m-b"
    await response.read()
    state = await stack.state()
    assert (
        state.spent == stack.b.stats.prompt_tokens * 1000 + stack.b.stats.completion_tokens * 4000
    )


@pytest.mark.parametrize("stream", [False, True])
async def test_unanswered_attempt_is_charged_at_its_bound(
    make_stack: StackFactory, stream: bool
) -> None:
    """After a timeout nobody knows what the first provider did, so it is assumed to have billed."""
    stack = await make_stack(provider=FAST)
    stack.a.behaviour.mode = "hang"
    response = await stack.post(chat(stream=stream))
    assert response.status == 200
    await response.read()
    answered = stack.b.stats.prompt_tokens * 1000 + stack.b.stats.completion_tokens * 4000
    assert (await stack.state()).spent == bound(chat()) + answered


async def test_no_second_attempt_without_money_for_it(make_stack: StackFactory) -> None:
    budget = bound(chat()) * 1.5 / usd_to_nano(1)
    stack = await make_stack(
        provider=FAST, team=Team("acme", rpm=100, tpm=100_000, budget_usd=budget)
    )
    stack.a.behaviour.mode = "hang"
    response = await stack.post(chat())
    assert response.status == 429
    assert (await response.json())["error"]["code"] == "insufficient_quota"
    assert stack.b.stats.calls == 0
    assert (await stack.state()).spent == bound(chat())


async def test_a_bad_request_is_not_retried_elsewhere(stack: Stack) -> None:
    stack.a.behaviour.mode = "400"
    with pytest.raises(openai.BadRequestError, match="fake 400"):
        await stack.openai.chat.completions.create(
            model="m", messages=[{"role": "user", "content": "hi"}]
        )
    assert stack.b.stats.calls == 0
    assert (await stack.state()).spent == 0
    assert stack.gateway.breakers["a/m-a"].state == "closed"


async def test_provider_credentials_problem_is_not_shown(make_stack: StackFactory) -> None:
    stack = await make_stack(targets=1)
    stack.a.behaviour.mode = "401"
    response = await stack.post(chat())
    assert response.status == 502
    assert "fake 401" not in await response.text()


async def test_provider_rate_limit_is_passed_on_with_its_wait(make_stack: StackFactory) -> None:
    stack = await make_stack(targets=1)
    stack.a.behaviour.mode = "429"
    response = await stack.post(chat())
    assert response.status == 429
    assert response.headers["retry-after"] == "7"


async def test_retries_the_only_provider(make_stack: StackFactory) -> None:
    stack = await make_stack(targets=1, model={"rounds": 3})
    stack.a.behaviour.mode = "503"
    response = await stack.post(chat())
    assert response.status == 502
    assert stack.a.stats.calls == 3
    assert (await stack.state()).spent == 0


async def test_breaker_stops_calls_during_an_outage_and_recovers(make_stack: StackFactory) -> None:
    now = 0.0
    spec = {"min_calls": 4, "failure_rate": 0.5, "cooldown_s": 10}
    stack = await make_stack(settings={"breaker": spec})
    stack.gateway.breakers["a/m-a"]._clock = lambda: now
    stack.a.behaviour.mode = "503"
    for _ in range(10):
        assert (await stack.post(chat())).status == 200
    assert stack.a.stats.calls == 4
    assert stack.metric("turnpike_breaker_state", target="a/m-a") == 2
    stack.a.behaviour.mode = "ok"
    now = 10.0
    response = await stack.post(chat())
    assert response.headers["x-turnpike-target"] == "a/m-a"
    assert stack.metric("turnpike_breaker_state", target="a/m-a") == 0


async def test_all_breakers_open_fails_at_once(make_stack: StackFactory) -> None:
    breaker = {"min_calls": 1, "cooldown_s": 30}
    stack = await make_stack(targets=1, settings={"breaker": breaker})
    stack.a.behaviour.mode = "503"
    assert (await stack.post(chat())).status == 502
    response = await stack.post(chat())
    assert response.status == 503
    assert response.headers["retry-after"] == "30"
    assert stack.a.stats.calls == 1


@pytest.mark.parametrize("mode", ["break_stream", "error_stream", "truncate_stream"])
async def test_a_started_stream_never_switches_provider(stack: Stack, mode: str) -> None:
    stack.a.behaviour.mode = mode
    received = []
    stream = await stack.openai.chat.completions.create(
        model="m", messages=[{"role": "user", "content": "hi"}], stream=True
    )

    async def read() -> None:
        async for chunk in stream:
            received.append(chunk.choices[0].delta.content)

    with pytest.raises(openai.APIError, match="interrupted"):
        await read()
    assert len(received) == 1 + 3  # the role chunk, then what arrived before the failure
    assert stack.b.stats.calls == 0
    state = await stack.state()
    assert 0 < state.spent < bound(chat("hi"))
    assert state.reserved == 0


async def test_interrupted_stream_ends_without_done(stack: Stack) -> None:
    stack.a.behaviour.mode = "truncate_stream"
    events = await read_events(await stack.post(chat(stream=True)))
    assert "DONE" not in events
    assert events[-1]["error"]["code"] == "stream_interrupted"


async def test_a_stream_that_fails_before_output_does_switch(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def refuse(*_: object) -> Any:
        from aiohttp import web

        return web.Response(
            text='data: {"choices": [], "prompt_filter_results": []}\n\ndata: {"error": {}}\n\n',
            content_type="text/event-stream",
        )

    monkeypatch.setattr(stack.a, "_send_stream", refuse)
    response = await stack.post(chat(stream=True))
    assert response.headers["x-turnpike-target"] == "b/m-b"
    assert (await read_events(response))[-1] == "DONE"


async def test_a_stalled_stream_is_ended(make_stack: StackFactory) -> None:
    stack = await make_stack(provider=FAST, behaviour=Behaviour(chunks=3))
    stream = await stack.post(chat(stream=True))
    assert (await read_events(stream))[-1] == "DONE"
    stack.a.behaviour.chunk_ms = 2_000
    events = await read_events(await stack.post(chat(stream=True)))
    assert "idle_timeout" in events[-1]["error"]["message"]


async def test_stream_time_limit(make_stack: StackFactory) -> None:
    stack = await make_stack(
        settings={"stream_max_s": 0.2}, behaviour=Behaviour(chunks=60, chunk_ms=20)
    )
    events = await read_events(await stack.post(chat(stream=True)))
    assert "stream_max_duration" in events[-1]["error"]["message"]
    await eventually(lambda: _is(stack.a.stats.cancelled, 1, stack))


async def _is(_: int, expected: int, stack: Stack) -> bool:
    return stack.a.stats.cancelled == expected


async def test_client_leaving_mid_stream_cancels_the_provider_and_pays_for_part(
    make_stack: StackFactory,
) -> None:
    # The provider is silent for a long time after a few chunks. Waiting for the next write to
    # fail would not notice the disconnect.
    stack = await make_stack(behaviour=Behaviour(chunks=50, chunk_ms=5))
    response = await stack.post(chat(stream=True))
    for _ in range(8):
        await response.content.readline()
    stack.a.behaviour.chunk_ms = 60_000
    await asyncio.sleep(0.05)
    response.close()
    await eventually(lambda: _is(stack.a.stats.cancelled, 1, stack))
    await eventually(lambda: _no_holds(stack))
    state = await stack.state()
    assert 0 < state.spent < bound(chat())
    assert stack.metric("turnpike_streams_total", model="m", outcome="client_disconnected") == 1
    assert stack.metric("turnpike_requests_in_flight") == 0


async def _no_holds(stack: Stack) -> bool:
    return (await stack.state()).open_holds == 0


@pytest.mark.parametrize("stream", [False, True])
async def test_client_leaving_before_an_answer_cancels_the_provider(
    stack: Stack, stream: bool
) -> None:
    stack.a.behaviour.mode = "hang"
    pending = asyncio.create_task(stack.post(chat(stream=stream)))
    await eventually(lambda: _called(stack))
    pending.cancel()
    await eventually(lambda: _is(stack.a.stats.cancelled, 1, stack))
    await eventually(lambda: _no_holds(stack))
    assert stack.b.stats.calls == 0
    assert (await stack.state()).spent == bound(chat())
    # A client that hangs up says nothing about the provider's health.
    assert not stack.gateway.breakers["a/m-a"]._calls


async def _called(stack: Stack) -> bool:
    return stack.a.stats.calls == 1


async def test_hedge_answers_early_and_pays_for_both(make_stack: StackFactory) -> None:
    stack = await make_stack(model={"hedge_after_s": 0.05})
    stack.a.behaviour.mode = "hang"
    started = time.perf_counter()
    response = await stack.post(chat())
    assert time.perf_counter() - started < 1
    assert response.headers["x-turnpike-target"] == "b/m-b"
    await eventually(lambda: _is(stack.a.stats.cancelled, 1, stack))
    answered = stack.b.stats.prompt_tokens * 1000 + stack.b.stats.completion_tokens * 4000
    assert (await stack.state()).spent == bound(chat()) + answered


async def test_no_hedge_when_the_first_provider_is_quick(make_stack: StackFactory) -> None:
    stack = await make_stack(model={"hedge_after_s": 0.5})
    await stack.post(chat())
    assert stack.b.stats.calls == 0


async def test_hedging_does_not_hide_an_outage_from_the_breaker(make_stack: StackFactory) -> None:
    stack = await make_stack(
        model={"hedge_after_s": 0.02}, settings={"breaker": {"min_calls": 3, "cooldown_s": 30}}
    )
    stack.a.behaviour.mode = "hang"
    for _ in range(6):
        assert (await stack.post(chat())).status == 200
    assert stack.a.stats.calls == 3


async def test_time_limit_over_all_attempts(make_stack: StackFactory) -> None:
    stack = await make_stack(settings={"route_timeout_s": 0.2})
    stack.a.behaviour.mode = "hang"
    response = await stack.post(chat())
    assert response.status == 504
    assert (await stack.state()).open_holds == 0


async def test_settlement_survives_a_redis_blip(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    from redis.exceptions import ConnectionError as RedisDown

    settle, failures = stack.gateway.ledger.settle, 2

    async def flaky(*args: Any) -> bool:
        nonlocal failures
        if failures:
            failures -= 1
            raise RedisDown("blip")
        return await settle(*args)

    monkeypatch.setattr(stack.gateway.ledger, "settle", flaky)
    await stack.post(chat())
    state = await stack.state()
    assert state.reserved == 0
    assert state.spent > 0


async def test_random_faults_keep_the_books_balanced(make_stack: StackFactory) -> None:
    """Clients leaving and providers failing at random: every hold closes, none is undercharged."""
    stack = await make_stack(
        provider=FAST,
        behaviour=Behaviour(mode="break_stream", fail_rate=0.3, chunk_ms=1),
        settings={"breaker": {"min_calls": 1000}},
    )
    stack.b.behaviour.mode = "503"

    async def client(index: int) -> None:
        body = chat(f"question {index}", stream=index % 3 != 0)
        try:
            async with asyncio.timeout(0.004 * (index % 12) if index % 4 == 0 else 5):
                response = await stack.post(body)
                await response.read()
        except Exception:
            pass

    for start in range(0, 100, 25):
        await asyncio.gather(*(client(i) for i in range(start, start + 25)))
    await eventually(lambda: _no_holds(stack))
    state = await stack.state()
    assert state.reserved == 0
    assert state.spent >= stack.a.stats.completion_tokens * 4000 * 0.95
    assert stack.metric("turnpike_requests_in_flight") == 0
