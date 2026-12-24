"""Money and token arithmetic.

Money is an integer number of nano-dollars. $0.40 per million tokens is 400 nano-dollars per
token, so published prices are exact, and Lua's doubles stay exact up to about $9 million.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import orjson

from turnpike.config import Price

NANO = 1_000_000_000

# Chat templates add a few tokens per message, for role markers and separators.
_MESSAGE_OVERHEAD = 16


def usd_to_nano(usd: float) -> int:
    return round(usd * NANO)


def nano_to_usd(nano: int) -> float:
    return nano / NANO


@dataclass(frozen=True, slots=True)
class Usage:
    prompt_tokens: int
    completion_tokens: int
    cached_tokens: int = 0

    @property
    def total(self) -> int:
        return self.prompt_tokens + self.completion_tokens

    @classmethod
    def from_response(cls, usage: Any) -> Usage | None:
        if not isinstance(usage, dict):
            return None
        prompt, completion = usage.get("prompt_tokens"), usage.get("completion_tokens")
        if not isinstance(prompt, int) or not isinstance(completion, int):
            return None
        details = usage.get("prompt_tokens_details")
        cached = details.get("cached_tokens") if isinstance(details, dict) else 0
        return cls(prompt, completion, cached if isinstance(cached, int) else 0)


def cost_nano(price: Price, usage: Usage) -> int:
    cached_price = price.input if price.cached_input is None else price.cached_input
    cached = min(usage.cached_tokens, usage.prompt_tokens)
    pico = (
        (usage.prompt_tokens - cached) * _pico_per_token(price.input)
        + cached * _pico_per_token(cached_price)
        + usage.completion_tokens * _pico_per_token(price.output)
    )
    return -(-pico // 1000)


def _pico_per_token(usd_per_million: float) -> int:
    """Whole numbers from here on: rounding up a sum of floats can charge a unit too much."""
    return round(usd_per_million * 1_000_000)


@dataclass(frozen=True, slots=True)
class Bounds:
    """What one attempt at a request can cost at most, and what it probably uses."""

    input_bytes: int
    input_max: int
    output_max: int

    @classmethod
    def of(cls, body: dict[str, Any], max_output: int, choices: int) -> Bounds:
        # A byte-pair tokenizer never makes a token shorter than one byte, so the UTF-8 length
        # is a bound on the text tokens for any vocabulary, without shipping a tokenizer.
        billed = {k: body[k] for k in ("messages", "tools", "response_format") if body.get(k)}
        size = len(orjson.dumps(billed))
        overhead = _MESSAGE_OVERHEAD * (len(body["messages"]) + 1)
        return cls(size, size + overhead, max_output * choices)

    @property
    def input_estimate(self) -> int:
        return estimate_tokens(self.input_bytes)

    def worst_cost(self, price: Price) -> int:
        return cost_nano(price, Usage(self.input_max, self.output_max))


def estimate_tokens(size_bytes: int) -> int:
    """Used only when no provider count exists. English is nearer four bytes per token."""
    return math.ceil(size_bytes / 3)
