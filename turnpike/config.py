"""Static configuration: which providers exist and how model aliases map to them.

Teams, keys and budgets are not here. They change at runtime and live in Redis.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Price(_Strict):
    """US dollars per million tokens, as providers publish them."""

    input: float = Field(ge=0)
    output: float = Field(ge=0)
    cached_input: float | None = Field(default=None, ge=0)


class Provider(_Strict):
    base_url: str
    api_key_env: str | None = None
    semconv_name: str = "openai"
    token_param: Literal["max_completion_tokens", "max_tokens"] = "max_completion_tokens"  # noqa: S105
    connect_timeout_s: float = Field(default=3.0, gt=0)
    first_chunk_timeout_s: float = Field(default=20.0, gt=0)
    idle_timeout_s: float = Field(default=20.0, gt=0)
    response_timeout_s: float = Field(default=120.0, gt=0)

    @field_validator("base_url")
    @classmethod
    def _expand_env(cls, value: str) -> str:
        def lookup(match: re.Match[str]) -> str:
            name = match.group(1)
            if name not in os.environ:
                raise ValueError(f"base_url refers to unset environment variable {name}")
            return os.environ[name]

        return re.sub(r"\$\{(\w+)\}", lookup, value).rstrip("/")


class TargetSpec(_Strict):
    provider: str
    model: str
    price: Price
    params: dict[str, Any] = Field(default_factory=dict)
    """Merged over the client's body, for provider quirks such as reasoning_effort."""


class SemanticCacheSpec(_Strict):
    threshold: float = Field(gt=0, le=1)
    """No default on purpose: see docs/semantic-cache.md for what each value costs."""
    max_entries: int = Field(default=200, ge=1, le=2000)


class CacheSpec(_Strict):
    ttl_s: int = Field(default=3600, ge=1)
    semantic: SemanticCacheSpec | None = None


class ModelSpec(_Strict):
    targets: list[TargetSpec] = Field(min_length=1)
    max_output_tokens: int = Field(default=4096, ge=1)
    """Ceiling on output per choice, and the value used when the client sends none."""
    rounds: int = Field(default=2, ge=1, le=5)
    """How many times to go through the target list before giving up."""
    hedge_after_s: float | None = Field(default=None, gt=0)
    cache: CacheSpec | None = None


class BreakerSpec(_Strict):
    """Opens after `consecutive_failures`, or when `failure_rate` of the calls in a window fail.

    The first rule catches a provider that is down. The rate alone would be slow to, because the
    successes from before the outage stay in the window. The second catches one that is flaky.
    """

    consecutive_failures: int = Field(default=5, ge=1)
    window_s: float = Field(default=30.0, gt=0)
    min_calls: int = Field(default=5, ge=1)
    failure_rate: float = Field(default=0.5, gt=0, le=1)
    cooldown_s: float = Field(default=10.0, gt=0)


class Settings(_Strict):
    providers: dict[str, Provider]
    models: dict[str, ModelSpec]
    breaker: BreakerSpec = BreakerSpec()
    route_timeout_s: float = Field(default=60.0, gt=0)
    """Time allowed to obtain a response, or the first chunk of a stream, over all attempts."""
    stream_max_s: float = Field(default=300.0, gt=0)
    """Hard cap on one stream. The drain period in the Helm chart must be longer than this."""
    lease_margin_s: float = Field(default=60.0, gt=0)
    backoff_base_s: float = Field(default=0.2, ge=0)
    backoff_max_s: float = Field(default=2.0, ge=0)
    max_body_bytes: int = Field(default=1_000_000, ge=1)

    @model_validator(mode="after")
    def _targets_exist(self) -> Settings:
        for alias, model in self.models.items():
            for target in model.targets:
                if target.provider not in self.providers:
                    raise ValueError(f"model {alias} uses unknown provider {target.provider}")
        return self

    @property
    def lease_s(self) -> float:
        """A reservation must outlive any request that can still be running."""
        return self.route_timeout_s + self.stream_max_s + self.lease_margin_s


def load_settings(path: str | Path) -> Settings:
    return Settings.model_validate(yaml.safe_load(Path(path).read_text(encoding="utf-8")))
