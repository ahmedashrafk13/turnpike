"""The chat completions protocol: request checks, and rebuilding a reply from its chunks."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Annotated, Any

import orjson
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from turnpike.config import ModelSpec, TargetSpec
from turnpike.errors import GatewayError
from turnpike.pricing import Usage

# Each of these can add cost that the token bound does not cover, so a hard budget could not hold.
_UNBOUNDED_PARAMS = ("audio", "prediction", "service_tier", "web_search_options")


class _Message(BaseModel):
    model_config = ConfigDict(extra="allow")
    role: str
    content: str | list[dict[str, Any]] | None = None


class _StreamOptions(BaseModel):
    model_config = ConfigDict(extra="allow")
    include_usage: bool | None = None


class _Body(BaseModel):
    model_config = ConfigDict(extra="allow")
    model: str
    messages: Annotated[list[_Message], Field(min_length=1)]
    stream: bool | None = None
    stream_options: _StreamOptions | None = None
    max_tokens: Annotated[int, Field(ge=1)] | None = None
    max_completion_tokens: Annotated[int, Field(ge=1)] | None = None
    n: Annotated[int, Field(ge=1, le=16)] | None = None


@dataclass(frozen=True, slots=True)
class ChatRequest:
    body: dict[str, Any]
    model: str
    stream: bool
    wants_usage: bool
    max_output: int | None
    choices: int

    @classmethod
    def parse(cls, raw: bytes) -> ChatRequest:
        try:
            body = orjson.loads(raw)
        except orjson.JSONDecodeError as exc:
            raise GatewayError(400, f"body is not valid JSON: {exc}", code="invalid_json") from None
        try:
            checked = _Body.model_validate(body)
        except ValidationError as exc:
            first = exc.errors()[0]
            param = ".".join(str(part) for part in first["loc"]) or None
            raise GatewayError(400, first["msg"], code="invalid_value", param=param) from None
        for name in _UNBOUNDED_PARAMS:
            if body.get(name) is not None:
                raise GatewayError(
                    400,
                    f"{name} is not supported: its cost cannot be bounded before the call",
                    code="unsupported_parameter",
                    param=name,
                )
        for index, message in enumerate(checked.messages):
            for part in message.content if isinstance(message.content, list) else ():
                if part.get("type") not in ("text", "refusal"):
                    raise GatewayError(
                        400,
                        "only text content is supported: other parts cannot be priced beforehand",
                        code="unsupported_content",
                        param=f"messages.{index}.content",
                    )
        limits = [v for v in (checked.max_tokens, checked.max_completion_tokens) if v is not None]
        options = checked.stream_options
        return cls(
            body=body,
            model=checked.model,
            stream=bool(checked.stream),
            wants_usage=bool(options and options.include_usage),
            max_output=min(limits) if limits else None,
            choices=checked.n or 1,
        )

    def output_limit(self, spec: ModelSpec) -> int:
        if self.max_output is not None and self.max_output > spec.max_output_tokens:
            raise GatewayError(
                400,
                f"{self.model} allows at most {spec.max_output_tokens} output tokens",
                code="max_tokens_too_large",
                param="max_completion_tokens",
            )
        return self.max_output or spec.max_output_tokens

    def upstream_body(
        self, source: dict[str, Any], target: TargetSpec, token_param: str, limit: int
    ) -> dict[str, Any]:
        """Build the provider's body from source, which is self.body after redaction."""
        body = {
            k: v
            for k, v in source.items()
            if k not in ("max_tokens", "max_completion_tokens", "stream_options")
        }
        body["model"] = target.model
        body[token_param] = limit
        if self.stream:
            # Always ask for usage. Without it a stream could only be billed by estimate.
            body["stream_options"] = {"include_usage": True}
        return body | target.params


class StreamAssembler:
    """Folds chunks into the completion they describe, for the cache and for billing."""

    def __init__(self) -> None:
        self.id = ""
        self.model = ""
        self.created = 0
        self.usage: Usage | None = None
        self.raw_usage: dict[str, Any] | None = None
        self.content_chunks = 0
        self.output_bytes = 0
        self._choices: dict[int, dict[str, Any]] = {}

    def add(self, chunk: dict[str, Any]) -> None:
        self.id = self.id or chunk.get("id") or ""
        self.model = chunk.get("model") or self.model
        self.created = self.created or chunk.get("created") or 0
        if isinstance(chunk.get("usage"), dict):
            self.raw_usage = chunk["usage"]
            self.usage = Usage.from_response(self.raw_usage)
        for part in chunk.get("choices") or ():
            choice = self._choices.setdefault(
                part.get("index", 0),
                {"message": {"role": "assistant", "content": None}, "finish_reason": None},
            )
            self._add_delta(choice["message"], part.get("delta") or {})
            choice["finish_reason"] = part.get("finish_reason") or choice["finish_reason"]

    def _add_delta(self, message: dict[str, Any], delta: dict[str, Any]) -> None:
        produced = 0
        for field in ("content", "refusal"):
            if delta.get(field):
                message[field] = (message.get(field) or "") + delta[field]
                produced += len(delta[field].encode())
        for part in delta.get("tool_calls") or ():
            calls = message.setdefault("tool_calls", [])
            while len(calls) <= part.get("index", 0):
                calls.append(
                    {"id": "", "type": "function", "function": {"name": "", "arguments": ""}}
                )
            call = calls[part.get("index", 0)]
            call["id"] = part.get("id") or call["id"]
            for field in ("name", "arguments"):
                text = (part.get("function") or {}).get(field) or ""
                call["function"][field] += text
                produced += len(text.encode())
        if produced:
            self.content_chunks += 1
            self.output_bytes += produced

    @property
    def finished(self) -> bool:
        return bool(self._choices) and all(c["finish_reason"] for c in self._choices.values())

    @property
    def finish_reasons(self) -> list[str]:
        return [c["finish_reason"] or "error" for _, c in sorted(self._choices.items())]

    def completion(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "object": "chat.completion",
            "created": self.created,
            "model": self.model,
            "choices": [
                {"index": index, "logprobs": None, **choice}
                for index, choice in sorted(self._choices.items())
            ],
            "usage": self.raw_usage,
        }


def cacheable(completion: dict[str, Any]) -> bool:
    """A truncated or filtered reply must not be served again as if it were whole."""
    choices = completion.get("choices") or []
    return bool(choices) and all(c.get("finish_reason") in ("stop", "tool_calls") for c in choices)


def completion_as_chunks(completion: dict[str, Any], include_usage: bool) -> list[dict[str, Any]]:
    """Replay a stored completion to a client that asked for a stream."""
    head = {
        "id": completion["id"],
        "object": "chat.completion.chunk",
        "created": completion.get("created") or int(time.time()),
        "model": completion["model"],
    }
    chunks: list[dict[str, Any]] = []
    for choice in completion["choices"]:
        delta = dict(choice["message"])
        if delta.get("tool_calls"):
            delta["tool_calls"] = [{"index": i, **c} for i, c in enumerate(delta["tool_calls"])]
        index = choice["index"]
        chunks.append(head | {"choices": [{"index": index, "delta": delta, "finish_reason": None}]})
        chunks.append(
            head
            | {"choices": [{"index": index, "delta": {}, "finish_reason": choice["finish_reason"]}]}
        )
    if include_usage:
        chunks.append(head | {"choices": [], "usage": completion.get("usage")})
    return chunks
