"""One attempt at one provider, and what its failure means for retries and for billing."""

from __future__ import annotations

import asyncio
import os
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import aiohttp
import orjson

from turnpike.config import Provider, TargetSpec

_MAX_ERROR_BYTES = 64_000


@dataclass(frozen=True, slots=True)
class Target:
    provider_name: str
    provider: Provider
    spec: TargetSpec

    @property
    def label(self) -> str:
        return f"{self.provider_name}/{self.spec.model}"

    @property
    def address(self) -> tuple[str, int]:
        url = urlsplit(self.provider.base_url)
        return url.hostname or "", url.port or (443 if url.scheme == "https" else 80)


class AttemptError(Exception):
    def __init__(
        self,
        kind: str,
        *,
        fallback: bool = True,
        billed: bool = False,
        status: int | None = None,
        body: dict[str, Any] | None = None,
        retry_after_s: float | None = None,
    ) -> None:
        super().__init__(kind if status is None else f"{kind} ({status})")
        self.kind = kind
        self.fallback = fallback
        """Whether another target could succeed. False means the request itself is at fault."""
        self.billed = billed
        """Whether the provider may have done the work, so its cost is unknown, not zero."""
        self.status = status
        self.body = body
        self.retry_after_s = retry_after_s


class UpstreamStream:
    """An open stream whose first real chunk has already arrived."""

    def __init__(self, response: aiohttp.ClientResponse, idle_timeout_s: float) -> None:
        self._response = response
        self._idle_timeout_s = idle_timeout_s
        self._events = _sse_data(response.content)
        self._buffered: deque[dict[str, Any]] = deque()

    async def prime(self) -> None:
        # Azure sends a chunk with no choices first, to report prompt filtering. It is not output,
        # so a failure right after it can still move to another provider.
        while True:
            chunk = await self._next(None)  # the caller holds the deadline
            if chunk is None:
                raise AttemptError("empty_stream", billed=True)
            self._buffered.append(chunk)
            if chunk.get("choices"):
                return

    async def _next(self, timeout_s: float | None) -> dict[str, Any] | None:
        try:
            async with asyncio.timeout(timeout_s):
                data = await anext(self._events, None)
        except TimeoutError:
            raise AttemptError("idle_timeout", billed=True) from None
        except (aiohttp.ClientError, ValueError) as exc:
            raise AttemptError("stream_broken", billed=True) from exc
        if data is None or data == b"[DONE]":
            return None
        try:
            chunk = orjson.loads(data)
        except orjson.JSONDecodeError:
            raise AttemptError("bad_chunk", billed=True) from None
        if not isinstance(chunk, dict) or chunk.get("error"):
            raise AttemptError("stream_error", billed=True)
        return chunk

    async def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        while self._buffered:
            yield self._buffered.popleft()
        while (chunk := await self._next(self._idle_timeout_s)) is not None:
            yield chunk

    def close(self) -> None:
        # close(), not release(): dropping the connection is what tells the provider to stop.
        self._response.close()


async def _sse_data(content: aiohttp.StreamReader) -> AsyncIterator[bytes]:
    """Yield the data field of each server-sent event."""
    data: list[bytes] = []
    async for line in content:
        line = line.rstrip(b"\r\n")
        if line.startswith(b"data:"):
            data.append(line[5:].removeprefix(b" "))
        elif not line and data:
            yield b"\n".join(data)
            data = []
    if data:
        yield b"\n".join(data)


class Upstream:
    def __init__(self, session: aiohttp.ClientSession) -> None:
        self._session = session

    async def complete(self, target: Target, body: dict[str, Any]) -> dict[str, Any]:
        deadline = asyncio.get_running_loop().time() + target.provider.response_timeout_s
        response = await self._send(target, body, deadline)
        try:
            async with asyncio.timeout_at(deadline):
                raw = await response.read()
            completion = orjson.loads(raw)
        except TimeoutError:
            raise AttemptError("response_timeout", billed=True) from None
        except (aiohttp.ClientError, orjson.JSONDecodeError) as exc:
            raise AttemptError("bad_response", billed=True) from exc
        finally:
            response.release()
        if not isinstance(completion, dict) or not completion.get("choices"):
            raise AttemptError("bad_response", billed=True)
        return completion

    async def stream(self, target: Target, body: dict[str, Any]) -> UpstreamStream:
        deadline = asyncio.get_running_loop().time() + target.provider.first_chunk_timeout_s
        response = await self._send(target, body, deadline)
        stream = UpstreamStream(response, target.provider.idle_timeout_s)
        try:
            async with asyncio.timeout_at(deadline):
                await stream.prime()
        except TimeoutError:
            stream.close()
            raise AttemptError("first_chunk_timeout", billed=True) from None
        except BaseException:
            stream.close()
            raise
        return stream

    async def _send(
        self, target: Target, body: dict[str, Any], deadline: float
    ) -> aiohttp.ClientResponse:
        provider = target.provider
        headers = {"content-type": "application/json"}
        if provider.api_key_env:
            headers["authorization"] = f"Bearer {os.environ.get(provider.api_key_env, '')}"
        try:
            async with asyncio.timeout_at(deadline):
                response = await self._session.post(
                    f"{provider.base_url}/chat/completions",
                    data=orjson.dumps(body),
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(
                        total=None, sock_connect=provider.connect_timeout_s
                    ),
                    allow_redirects=False,
                )
        except (aiohttp.ClientConnectorError, aiohttp.ConnectionTimeoutError) as exc:
            raise AttemptError("connect_error") from exc
        except TimeoutError:
            raise AttemptError("header_timeout", billed=True) from None
        except aiohttp.ClientError as exc:
            raise AttemptError("connection_lost", billed=True) from exc
        if response.status == 200:
            return response
        try:
            raise await _status_error(response)
        finally:
            response.close()


async def _status_error(response: aiohttp.ClientResponse) -> AttemptError:
    status = response.status
    if status in (400, 413, 422):
        # The client's request is wrong, and would be wrong for any provider.
        body: Any = None
        try:
            async with asyncio.timeout(5):
                body = orjson.loads(await response.content.read(_MAX_ERROR_BYTES))
        except (TimeoutError, aiohttp.ClientError, orjson.JSONDecodeError):
            body = None
        if not isinstance(body, dict) or "error" not in body:
            body = {"error": {"message": "invalid request", "type": "invalid_request_error"}}
        return AttemptError("rejected", fallback=False, status=status, body=body)
    if status in (401, 403, 404):
        # Our credentials or deployment name are wrong. Another provider may still work, and the
        # client must not see the detail.
        return AttemptError("misconfigured", status=status)
    if status == 429:
        seconds = response.headers.get("retry-after", "")
        return AttemptError(
            "rate_limited",
            status=status,
            retry_after_s=float(seconds) if seconds.isdecimal() else None,
        )
    return AttemptError("server_error", status=status)
