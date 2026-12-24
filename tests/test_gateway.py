"""The public API, through the official OpenAI client."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from typing import Any

import openai
import pytest
from openai.types.chat import ChatCompletionToolParam

from tests.conftest import PRICE, Stack, StackFactory, chat
from turnpike.config import Price
from turnpike.fake import Behaviour, reply_text
from turnpike.ledger import Team
from turnpike.pricing import Usage, cost_nano, usd_to_nano

TOOL: ChatCompletionToolParam = {
    "type": "function",
    "function": {"name": "weather", "parameters": {"type": "object", "properties": {}}},
}


def provider_cost(stack: Stack) -> int:
    """What the fake providers would have billed, in nano-dollars."""
    prompt = stack.a.stats.prompt_tokens + stack.b.stats.prompt_tokens
    completion = stack.a.stats.completion_tokens + stack.b.stats.completion_tokens
    return cost_nano(Price(**PRICE), Usage(prompt, completion))


async def test_completion_and_exact_billing(stack: Stack) -> None:
    messages: list[Any] = [{"role": "user", "content": "hello there"}]
    reply = await stack.openai.chat.completions.create(model="m", messages=messages)
    assert reply.choices[0].message.content == reply_text({"messages": messages}, 8)
    state = await stack.state()
    assert state.spent == provider_cost(stack) > 0
    assert (state.reserved, state.open_holds) == (0, 0)


async def test_stream_matches_the_plain_reply_and_is_billed_the_same(stack: Stack) -> None:
    stream = await stack.openai.chat.completions.create(
        model="m", messages=[{"role": "user", "content": "hi"}], stream=True
    )
    chunks = [chunk async for chunk in stream]
    text = "".join(c.choices[0].delta.content or "" for c in chunks)
    assert text == reply_text({"messages": [{"role": "user", "content": "hi"}]}, 8)
    # The gateway asks for usage on its own account. The client did not, so it must not see it.
    assert all(c.usage is None and c.choices for c in chunks)
    assert (await stack.state()).spent == provider_cost(stack) > 0


async def test_stream_usage_is_passed_on_when_asked_for(stack: Stack) -> None:
    stream = await stack.openai.chat.completions.create(
        model="m",
        messages=[{"role": "user", "content": "hi"}],
        stream=True,
        stream_options={"include_usage": True},
    )
    chunks = [chunk async for chunk in stream]
    assert chunks[-1].usage is not None
    assert chunks[-1].usage.completion_tokens == 8


async def test_tool_calls_plain_and_streamed(stack: Stack) -> None:
    messages: list[Any] = [{"role": "user", "content": "weather?"}]
    reply = await stack.openai.chat.completions.create(model="m", messages=messages, tools=[TOOL])
    calls = reply.choices[0].message.tool_calls
    assert calls is not None
    assert calls[0].type == "function"
    assert calls[0].function.arguments == '{"city": "Lahore"}'

    async with stack.openai.chat.completions.stream(
        model="m", messages=messages, tools=[TOOL]
    ) as stream:
        final = await stream.get_final_completion()
    streamed = final.choices[0].message.tool_calls
    assert streamed is not None
    assert streamed[0].function.arguments == '{"city": "Lahore"}'

    messages += [
        reply.choices[0].message.model_dump(exclude_none=True),
        {"role": "tool", "tool_call_id": calls[0].id, "content": "31C"},
    ]
    after = await stack.openai.chat.completions.create(model="m", messages=messages, tools=[TOOL])
    assert after.choices[0].message.content


async def test_models_need_a_key(stack: Stack) -> None:
    assert [m.id async for m in stack.openai.models.list()] == ["m"]
    with pytest.raises(openai.AuthenticationError):
        await stack.openai.with_options(api_key="tp-wrong").models.list()


@pytest.mark.parametrize(
    ("change", "status", "code"),
    [
        ({"model": "nope"}, 404, "model_not_found"),
        ({"messages": []}, 400, "invalid_value"),
        ({"messages": "hi"}, 400, "invalid_value"),
        ({"max_tokens": 0}, 400, "invalid_value"),
        ({"max_tokens": 65}, 400, "max_tokens_too_large"),
        ({"n": 100}, 400, "invalid_value"),
        ({"prediction": {"type": "content", "content": "x"}}, 400, "unsupported_parameter"),
        (
            {"messages": [{"role": "user", "content": [{"type": "image_url", "image_url": {}}]}]},
            400,
            "unsupported_content",
        ),
    ],
)
async def test_bad_requests_never_reach_a_provider(
    stack: Stack, change: dict[str, Any], status: int, code: str
) -> None:
    response = await stack.post(chat() | change)
    assert response.status == status
    assert (await response.json())["error"]["code"] == code
    assert stack.a.stats.calls == 0
    assert (await stack.state()).open_holds == 0


async def test_body_size_limit(make_stack: StackFactory) -> None:
    stack = await make_stack(settings={"max_body_bytes": 1000})
    response = await stack.post(chat("x" * 2000))
    assert response.status == 413


async def test_output_is_always_capped_upstream(stack: Stack) -> None:
    await stack.post(chat())
    assert stack.a.stats.last_body["max_completion_tokens"] == 64
    await stack.post(chat(max_tokens=5))
    assert stack.a.stats.last_body["max_completion_tokens"] == 5
    assert "max_tokens" not in stack.a.stats.last_body


async def test_target_params_and_model_name_are_applied(make_stack: StackFactory) -> None:
    target = {
        "provider": "a", "model": "real-name", "price": PRICE,
        "params": {"reasoning_effort": "none"},
    }  # fmt: skip
    stack = await make_stack(model={"targets": [target]}, provider={"token_param": "max_tokens"})
    await stack.post(chat(reasoning_effort="high"))
    sent = stack.a.stats.last_body
    assert (sent["model"], sent["reasoning_effort"], sent["max_tokens"]) == (
        "real-name", "none", 64,
    )  # fmt: skip


async def test_rate_limit_errors_say_when_to_retry(make_stack: StackFactory) -> None:
    stack = await make_stack(team=Team("acme", rpm=1, tpm=100_000, budget_usd=1))
    first = await stack.post(chat())
    assert first.headers["x-ratelimit-remaining-requests"] == "0"
    second = await stack.post(chat())
    assert second.status == 429
    assert (await second.json())["error"]["code"] == "rate_limit_exceeded"
    assert 55 <= int(second.headers["retry-after"]) <= 60


async def test_spent_budget_stops_the_official_client_from_retrying(
    make_stack: StackFactory,
) -> None:
    stack = await make_stack(team=Team("acme", rpm=1000, tpm=100_000, budget_usd=0.0001))
    client = stack.openai.with_options(max_retries=3)
    with pytest.raises(openai.RateLimitError) as caught:
        await client.chat.completions.create(
            model="m", messages=[{"role": "user", "content": "hi"}]
        )
    assert caught.value.code == "insufficient_quota"
    assert stack.metric(
        "turnpike_admission_rejections_total", team="acme", reason="budget"
    ) == 1  # fmt: skip


async def test_budgets_are_per_team_and_shared_by_its_keys(stack: Stack) -> None:
    ledger = stack.gateway.ledger
    other = Team("other", rpm=1000, tpm=100_000, budget_usd=1)
    await ledger.put_team(other)
    _, second_key = await ledger.create_key("acme")
    _, other_key = await ledger.create_key("other")
    for key in (stack.key, second_key, other_key):
        assert (await replace(stack, key=key).post(chat())).status == 200
    mine = await stack.state()
    assert mine.spent == 2 * (await ledger.state(other)).spent


async def test_pii_is_removed_for_teams_that_ask(make_stack: StackFactory) -> None:
    team = Team("acme", rpm=1000, tpm=100_000, budget_usd=1, redact=True)
    stack = await make_stack(team=team)
    await stack.post(chat("I am ali@example.com"))
    assert stack.a.stats.last_body["messages"][0]["content"] == "I am [EMAIL]"
    assert stack.metric("turnpike_redactions_total", kind="EMAIL") == 1


async def test_redis_outage_fails_closed(stack: Stack, monkeypatch: pytest.MonkeyPatch) -> None:
    from redis.exceptions import ConnectionError as RedisDown

    async def down(*_: object, **__: object) -> None:
        raise RedisDown("gone")

    monkeypatch.setattr(stack.gateway.ledger, "authenticate", down)
    response = await stack.post(chat())
    assert response.status == 503
    assert (await response.json())["error"]["code"] == "ledger_unavailable"
    assert stack.a.stats.calls == 0


async def test_probes(stack: Stack) -> None:
    for path in ("/healthz", "/readyz"):
        async with stack.http.get(stack.base_url + path) as response:
            assert response.status == 200


async def test_many_clients_cannot_overspend(make_stack: StackFactory) -> None:
    """The race the ledger exists for, from outside: 150 callers, money for a few."""
    team = Team("acme", rpm=100_000, tpm=100_000_000, budget_usd=0.002)
    stack = await make_stack(team=team, behaviour=Behaviour(first_chunk_ms=20))
    responses = await asyncio.gather(*(stack.post(chat(f"q {i}")) for i in range(150)))
    served = sum(r.status == 200 for r in responses)
    assert 0 < served < 150
    state = await stack.state()
    assert state.spent == provider_cost(stack) <= usd_to_nano(0.002)
    assert state.reserved == 0


async def test_drain_ends_when_every_settlement_is_already_done(stack: Stack) -> None:
    async def settled() -> None:
        pass

    task = asyncio.create_task(settled())
    await task
    stack.gateway._background.add(task)
    await asyncio.wait_for(stack.gateway.drain(), timeout=1)
