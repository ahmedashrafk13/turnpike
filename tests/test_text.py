"""Redaction, pricing and stream assembly: pure functions over text."""

from __future__ import annotations

from collections import Counter
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from turnpike.chat import StreamAssembler, completion_as_chunks
from turnpike.config import Price
from turnpike.pricing import Bounds, Usage, cost_nano
from turnpike.redact import redact_body, redact_text


def redact(text: str) -> str:
    return redact_text(text, Counter())


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("mail ali.khan+x@mail.example.co.uk now", "mail [EMAIL] now"),
        ("card 4111 1111 1111 1111.", "card [CARD]."),
        ("card 4111-1111-1111-1111", "card [CARD]"),
        ("pay DE89 3704 0044 0532 0130 00 today", "pay [IBAN] today"),
        ("ssn 536-22-8145", "ssn [SSN]"),
        ("call +92 300 1234567 or (212) 555-0182", "call [PHONE] or [PHONE]"),
        ("call 0300-1234567", "call [PHONE]"),
        ("key sk-proj-abcdefghijklmnop1234", "key [API_KEY]"),
    ],
)
def test_redacts(text: str, expected: str) -> None:
    assert redact(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "order 4111 1111 1111 1112",  # fails the card checksum
        "DE89 3704 0044 0532 0130 01",  # fails the IBAN checksum
        "released on 2026-12-24 10:30:00",
        "version 3.11.4 took 12345 ms, 1,000,000 rows",
        "id 550e8400-e29b-41d4-a716-446655440000",
        "a @mention and user@host",
    ],
)
def test_leaves_ordinary_text_alone(text: str) -> None:
    assert redact(text) == text


@given(st.lists(st.integers(0, 9), min_size=12, max_size=18), st.sampled_from(["", " ", "-"]))
def test_any_number_with_a_valid_card_checksum_is_removed(digits: list[int], sep: str) -> None:
    total = sum(d * 2 - 9 * (d > 4) if i % 2 == 0 else d for i, d in enumerate(reversed(digits)))
    number = sep.join(str(d) for d in [*digits, -total % 10])
    assert not any(c.isdigit() for c in redact(f"n {number} n"))


def test_redaction_covers_parts_and_tool_arguments_and_keeps_the_original() -> None:
    call = {"id": "1", "function": {"name": "send", "arguments": '{"to": "a@b.io"}'}}
    body: dict[str, Any] = {
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": "a@b.io"}]},
            {"role": "assistant", "content": None, "tool_calls": [call]},
        ]
    }
    redacted, found = redact_body(body)
    assert "a@b.io" not in str(redacted)
    assert found == {"EMAIL": 2}
    assert str(body).count("a@b.io") == 2


@given(st.text(max_size=300), st.integers(1, 100), st.integers(1, 4))
def test_worst_cost_covers_any_tokenization(text: str, limit: int, choices: int) -> None:
    body = {"messages": [{"role": "user", "content": text}]}
    bounds = Bounds.of(body, limit, choices)
    price = Price(input=0.4, output=1.6)
    # The most tokens a byte-pair tokenizer can make is one for each byte.
    usage = Usage(len(text.encode("utf-8", "surrogatepass")), limit * choices)
    assert bounds.worst_cost(price) >= cost_nano(price, usage)


def test_cached_input_is_cheaper_and_prices_are_exact() -> None:
    price = Price(input=0.4, cached_input=0.1, output=1.6)
    assert cost_nano(price, Usage(1_000_000, 1_000_000, 0)) == 2_000_000_000
    assert cost_nano(price, Usage(1000, 0, 400)) == 600 * 400 + 400 * 100
    # In floating point this sum is a hair over 82,400 and rounds up to 82,401.
    assert cost_nano(price, Usage(22, 46)) == 82_400


def _split(draw: st.DrawFn, text: str) -> list[str]:
    cuts = sorted(draw(st.lists(st.integers(0, len(text)), max_size=6)))
    return [text[i:j] for i, j in zip([0, *cuts], [*cuts, len(text)], strict=True)]


@st.composite
def streams(draw: st.DrawFn) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """A completion, and one of the many ways a provider could cut it into chunks."""
    content = draw(st.text(min_size=1, max_size=40))
    arguments = draw(st.lists(st.text(min_size=1, max_size=20), max_size=3))
    deltas: list[dict[str, Any]] = [{"content": part} for part in _split(draw, content)]
    calls = []
    for index, text in enumerate(arguments):
        calls.append(
            {"id": f"c{index}", "type": "function", "function": {"name": "f", "arguments": text}}
        )
        opening = {"index": index, "id": f"c{index}", "function": {"name": "f", "arguments": ""}}
        deltas.append({"tool_calls": [opening]})
        deltas += [
            {"tool_calls": [{"index": index, "function": {"arguments": part}}]}
            for part in _split(draw, text)
        ]
    reason = "tool_calls" if calls else "stop"
    head = {"id": "x", "model": "m", "created": 1}
    chunks = [head | {"choices": [{"index": 0, "delta": d, "finish_reason": None}]} for d in deltas]
    chunks.append(head | {"choices": [{"index": 0, "delta": {}, "finish_reason": reason}]})
    message = {"role": "assistant", "content": content} | ({"tool_calls": calls} if calls else {})
    return chunks, {"index": 0, "logprobs": None, "message": message, "finish_reason": reason}


@given(streams())
def test_assembly_does_not_depend_on_where_chunks_are_cut(
    case: tuple[list[dict[str, Any]], dict[str, Any]],
) -> None:
    chunks, choice = case
    assembler = StreamAssembler()
    for chunk in chunks:
        assert not assembler.finished
        assembler.add(chunk)
    assert assembler.finished
    completion = assembler.completion()
    assert completion["choices"] == [choice]

    replayed = StreamAssembler()
    for chunk in completion_as_chunks(completion, include_usage=False):
        replayed.add(chunk)
    assert replayed.completion() == completion
