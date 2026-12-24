"""The life of a chat completion: authenticate, admit, route, relay, settle."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
import uuid
from collections.abc import AsyncGenerator, Callable, Coroutine, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal, TypeVar

import aiohttp
import orjson
from fastapi import Request
from fastapi.responses import Response
from opentelemetry import trace
from redis.asyncio import Redis
from redis.exceptions import RedisError
from starlette.types import Receive, Scope, Send

from turnpike.breaker import Breaker
from turnpike.cache import Embedder, ResponseCache
from turnpike.chat import ChatRequest, StreamAssembler, cacheable, completion_as_chunks
from turnpike.config import ModelSpec, Settings
from turnpike.errors import GatewayError, UpstreamRejected
from turnpike.ledger import Admission, Ledger, Principal, Reservation
from turnpike.pricing import Bounds, Usage, cost_nano, estimate_tokens, nano_to_usd
from turnpike.redact import redact_body
from turnpike.router import NoTargetAvailable, Policy, Route, Won
from turnpike.telemetry import Inference, Telemetry
from turnpike.upstream import AttemptError, Target, Upstream, UpstreamStream

log = logging.getLogger("turnpike")

_POD = os.environ.get("POD_NAME")

T = TypeVar("T")
Basis = Literal["reported", "estimated", "bound"]


class ClientGone(Exception):
    pass


class Hold:
    """The money set aside for one request. Implements router.Funds."""

    def __init__(
        self, ledger: Ledger, reservation: Reservation, bounds: Bounds, amount: int
    ) -> None:
        self._ledger = ledger
        self._reservation = reservation
        self._bounds = bounds
        self._held = amount
        self._in_flight = 0
        self.forfeited = 0
        self.forfeited_tokens = 0

    async def cover(self, target: Target) -> bool:
        worst = self._bounds.worst_cost(target.spec.price)
        self._in_flight += worst
        short = self.forfeited + self._in_flight - self._held
        if short <= 0:
            return True
        self._held += short
        try:
            covered = await self._ledger.extend(self._reservation, short)
        except RedisError:
            covered = False
        if not covered:
            self._held -= short
            self._in_flight -= worst
        return covered

    def forfeit(self, target: Target) -> None:
        worst = self._bounds.worst_cost(target.spec.price)
        self._in_flight -= worst
        self.forfeited += worst
        self.forfeited_tokens += self._bounds.input_estimate + self._bounds.output_max

    def refund(self, target: Target) -> None:
        self._in_flight -= self._bounds.worst_cost(target.spec.price)


@dataclass(slots=True)
class Exchange:
    """Everything known about one admitted request."""

    request: ChatRequest
    principal: Principal
    spec: ModelSpec
    body: dict[str, Any]
    bounds: Bounds
    reservation: Reservation
    hold: Hold
    inference: Inference
    use_cache: bool
    headers: dict[str, str]


@dataclass(slots=True)
class Outcome:
    """What to record about the HTTP request once it is over."""

    model: str = "unknown"
    cache: str = "off"
    status: int = 500
    started: float = field(default_factory=time.perf_counter)


class Gateway:
    def __init__(
        self,
        settings: Settings,
        redis: Redis,
        session: aiohttp.ClientSession,
        telemetry: Telemetry,
        *,
        embedder: Embedder | None = None,
        ledger: Ledger | None = None,
    ) -> None:
        self.settings = settings
        self.telemetry = telemetry
        self.ledger = ledger or Ledger(redis, settings.lease_s)
        self._cache = ResponseCache(redis, embedder)
        self._upstream = Upstream(session)
        self._background: set[asyncio.Task[None]] = set()
        self._targets = {
            alias: [
                Target(spec.provider, settings.providers[spec.provider], spec)
                for spec in model.targets
            ]
            for alias, model in settings.models.items()
        }
        self.breakers = {
            target.label: Breaker(settings.breaker)
            for targets in self._targets.values()
            for target in targets
        }
        telemetry.watch_breakers(self.breakers)

    async def drain(self) -> None:
        """Wait for settlements that are still being written."""
        while self._background:
            # Finished tasks are dropped here and not left to their callbacks. Waiting on tasks that
            # are all done may not give the event loop a turn, so the callbacks might never run.
            done, _ = await asyncio.wait(self._background)
            self._background -= done

    async def authenticate(self, headers: Mapping[str, str]) -> Principal:
        scheme, _, key = headers.get("authorization", "").partition(" ")
        principal = None
        if scheme.lower() == "bearer":
            with _redis_required():
                principal = await self.ledger.authenticate(key.strip())
        if principal is None:
            raise GatewayError(
                401,
                "missing or invalid API key",
                code="invalid_api_key",
                type_="authentication_error",
            )
        return principal

    async def chat(self, request: Request) -> Response:
        outcome = Outcome()
        self.telemetry.in_flight.inc()
        response: Response
        try:
            response = await self._chat(request, outcome)
        except GatewayError as exc:
            response = exc.response()
        except ClientGone:
            response = Response(status_code=499)
        except BaseException:
            self._finish(outcome)
            raise
        outcome.status = response.status_code
        trace.get_current_span().set_attribute("turnpike.cache", outcome.cache)
        response.headers["x-request-id"] = uuid.uuid4().hex
        if _POD:
            response.headers["x-turnpike-pod"] = _POD
        if isinstance(response, EventStream):
            response.on_close = lambda: self._finish(outcome)
        else:
            self._finish(outcome)
        return response

    def _finish(self, outcome: Outcome) -> None:
        self.telemetry.in_flight.dec()
        self.telemetry.requests.labels(outcome.model, outcome.status, outcome.cache).inc()

    async def _chat(self, http: Request, outcome: Outcome) -> Response:
        principal = await self.authenticate(http.headers)
        request = ChatRequest.parse(await self._read_body(http))
        spec = self.settings.models.get(request.model)
        if spec is None:
            raise GatewayError(
                404, f"model {request.model} does not exist", code="model_not_found", param="model"
            )
        outcome.model = request.model
        limit = request.output_limit(spec)
        body = request.body
        if principal.team.redact:
            body, found = redact_body(body)
            for kind, count in found.items():
                self.telemetry.redactions.labels(kind).inc(count)

        use_cache = spec.cache is not None and _wants_cache(http.headers, body)
        if use_cache:
            outcome.cache = "miss"
            if (cached := await self._from_cache(principal, request, spec, body)) is not None:
                outcome.cache = cached.headers["x-turnpike-cache"]
                return cached

        bounds = Bounds.of(body, limit, request.choices)
        targets = self._targets[request.model]
        amount = max(bounds.worst_cost(target.spec.price) for target in targets)
        with _redis_required():
            admission = await self.ledger.admit(
                principal.team, amount, bounds.input_estimate + bounds.output_max
            )
        reservation = self._check(admission, principal)
        exchange = Exchange(
            request=request,
            principal=principal,
            spec=spec,
            body=body,
            bounds=bounds,
            reservation=reservation,
            hold=Hold(self.ledger, reservation, bounds, amount),
            inference=self.telemetry.start_inference(request.model, body),
            use_cache=use_cache,
            headers={
                "x-ratelimit-remaining-requests": str(admission.requests_left),
                "x-ratelimit-remaining-tokens": str(admission.tokens_left),
                "x-turnpike-cache": outcome.cache,
            },
        )
        self.telemetry.overhead.observe(time.perf_counter() - outcome.started)
        if request.stream:
            return await self._stream(http, exchange, limit)
        return await self._complete(http, exchange, limit)

    async def _read_body(self, http: Request) -> bytes:
        body = bytearray()
        async for chunk in http.stream():
            body += chunk
            if len(body) > self.settings.max_body_bytes:
                raise GatewayError(413, "request body is too large", code="body_too_large")
        return bytes(body)

    def _check(self, admission: Admission, principal: Principal) -> Reservation:
        if admission.reservation is not None:
            return admission.reservation
        verdict, team = admission.verdict, principal.team
        self.telemetry.rejections.labels(team.name, verdict).inc()
        if verdict == "too_large":
            raise GatewayError(
                429,
                f"request needs more than the {team.tpm} tokens per minute of this team",
                code="rate_limit_exceeded",
                type_="tokens",
                retry=False,
            )
        if verdict in ("budget", "budget_held"):
            raise GatewayError(
                429,
                f"the {team.period} budget of ${team.budget_usd:g} cannot cover this request",
                code="insufficient_quota",
                type_="insufficient_quota",
                retry=verdict == "budget_held",
                retry_after_s=admission.retry_after_s if verdict == "budget_held" else None,
            )
        raise GatewayError(
            429,
            f"{verdict} per minute limit reached",
            code="rate_limit_exceeded",
            type_=verdict,
            retry_after_s=admission.retry_after_s,
        )

    # Cache

    async def _from_cache(
        self, principal: Principal, request: ChatRequest, spec: ModelSpec, body: dict[str, Any]
    ) -> Response | None:
        assert spec.cache is not None  # noqa: S101
        try:
            hit = await self._cache.get(principal.team.name, spec.cache, body)
        except RedisError:
            return None  # admission fails closed right after this if Redis is really down
        if hit is None:
            return None
        headers = {"x-turnpike-cache": hit.kind}
        if not request.stream:
            return Response(
                orjson.dumps(hit.completion), media_type="application/json", headers=headers
            )
        frames = [
            _frame(chunk) for chunk in completion_as_chunks(hit.completion, request.wants_usage)
        ]
        return Response(b"".join([*frames, _DONE]), media_type="text/event-stream", headers=headers)

    async def _store(self, exchange: Exchange, completion: dict[str, Any]) -> None:
        if exchange.use_cache and exchange.spec.cache is not None and cacheable(completion):
            try:
                await self._cache.put(
                    exchange.principal.team.name, exchange.spec.cache, exchange.body, completion
                )
            except RedisError as exc:
                log.warning("cache write failed: %s", exc)

    # Routing

    async def _route(
        self,
        http: Request,
        exchange: Exchange,
        call: Any,
        discard: Any,
    ) -> Won[Any]:
        """Find a target. On any failure the reservation is settled before raising."""
        settings, spec = self.settings, exchange.spec
        route: Route[Any] = Route(
            self._targets[exchange.request.model],
            self.breakers,
            Policy(
                spec.rounds, spec.hedge_after_s, settings.backoff_base_s, settings.backoff_max_s
            ),
            exchange.hold,
            exchange.inference,
            call,
            discard,
        )
        error = "cancelled"
        try:
            async with asyncio.timeout(settings.route_timeout_s):
                won = await _until_disconnect(http.receive, route.run())
        except TimeoutError:
            error = "timeout"
            raise GatewayError(
                504, "no provider answered in time", code="timeout", type_="server_error"
            ) from None
        except AttemptError as exc:  # the only kind that leaves the router is a rejection
            error = exc.kind
            raise UpstreamRejected(exc.status or 400, exc.body or {}) from None
        except NoTargetAvailable as exc:
            error = exc.last_error.kind if exc.last_error else "breaker_open"
            raise self._unavailable(exc) from None
        else:
            error = ""
            exchange.inference.committed(won.target)
            exchange.headers["x-turnpike-target"] = won.target.label
            exchange.headers["x-turnpike-attempts"] = str(won.attempts)
            return won
        finally:
            if error:
                exchange.inference.end(error=error)
                self._settle(exchange, None, None, "reported")

    def _unavailable(self, exc: NoTargetAvailable) -> GatewayError:
        if exc.over_budget:
            return GatewayError(
                429,
                "the remaining budget cannot cover another attempt",
                code="insufficient_quota",
                type_="insufficient_quota",
                retry=False,
            )
        if exc.last_error is None:
            return GatewayError(
                503,
                "every provider for this model is unavailable",
                code="breaker_open",
                type_="server_error",
                retry_after_s=self.settings.breaker.cooldown_s,
            )
        if exc.last_error.kind == "rate_limited":
            # Passed on as what it is, so clients back off for as long as the provider asked.
            return GatewayError(
                429,
                "every provider is over its rate limit",
                code="rate_limit_exceeded",
                type_="upstream_rate_limit",
                retry_after_s=exc.last_error.retry_after_s or 1,
            )
        return GatewayError(
            502,
            f"every provider failed, the last one with {exc.last_error.kind}",
            code=exc.last_error.kind,
            type_="server_error",
        )

    async def _complete(self, http: Request, exchange: Exchange, limit: int) -> Response:
        async def call(target: Target) -> dict[str, Any]:
            return await self._upstream.complete(target, self._body(exchange, target, limit))

        won = await self._route(http, exchange, call, lambda _: None)
        completion = won.result
        usage = Usage.from_response(completion.get("usage"))
        basis: Basis = "reported"
        if usage is None:
            basis = "estimated"
            size = len(orjson.dumps([c.get("message") for c in completion["choices"]]))
            usage = self._estimate(exchange, estimate_tokens(size))
        exchange.inference.end(
            usage=usage if basis == "reported" else None,
            response=completion,
            finish_reasons=[str(c.get("finish_reason")) for c in completion["choices"]],
        )
        self._settle(exchange, won.target, usage, basis)
        if exchange.use_cache:
            self._spawn(self._store(exchange, completion))
        return Response(
            orjson.dumps(completion), media_type="application/json", headers=exchange.headers
        )

    async def _stream(self, http: Request, exchange: Exchange, limit: int) -> Response:
        async def call(target: Target) -> UpstreamStream:
            return await self._upstream.stream(target, self._body(exchange, target, limit))

        won = await self._route(http, exchange, call, UpstreamStream.close)
        exchange.inference.first_chunk()
        return EventStream(_Relay(self, exchange, won), headers=exchange.headers)

    def _body(self, exchange: Exchange, target: Target, limit: int) -> dict[str, Any]:
        return exchange.request.upstream_body(
            exchange.body, target.spec, target.provider.token_param, limit
        )

    # Settlement

    def _estimate(self, exchange: Exchange, output_tokens: int) -> Usage:
        return Usage(exchange.bounds.input_estimate, min(output_tokens, exchange.bounds.output_max))

    def _settle(
        self, exchange: Exchange, target: Target | None, usage: Usage | None, basis: Basis
    ) -> None:
        cost = cost_nano(target.spec.price, usage) if target and usage else 0
        forfeited = exchange.hold.forfeited
        team, model = exchange.principal.team.name, exchange.request.model
        if cost:
            self.telemetry.cost.labels(team, model, basis).inc(nano_to_usd(cost))
        if forfeited:
            self.telemetry.cost.labels(team, model, "bound").inc(nano_to_usd(forfeited))
        tokens = (usage.total if usage else 0) + exchange.hold.forfeited_tokens
        self._spawn(self._write_settlement(exchange.reservation, cost + forfeited, tokens))

    async def _write_settlement(self, reservation: Reservation, cost: int, tokens: int) -> None:
        for pause in (0.1, 0.5, 2.0, None):
            try:
                await self.ledger.settle(reservation, cost, tokens)
                return
            except RedisError as exc:
                if pause is None:
                    # The lease will expire and charge the full hold, so spend stays covered.
                    log.error("settlement failed, leaving it to the lease: %s", exc)
                    self.telemetry.settle_failures.inc()
                else:
                    await asyncio.sleep(pause)

    def _spawn(self, work: Coroutine[Any, Any, None]) -> None:
        # Settling must survive the cancellation of the request it belongs to.
        task = asyncio.create_task(work)
        self._background.add(task)
        task.add_done_callback(self._background.discard)


class _Relay:
    """Copies one committed stream to the client and settles it, however it ends."""

    def __init__(self, gateway: Gateway, exchange: Exchange, won: Won[UpstreamStream]) -> None:
        self._gateway = gateway
        self._exchange = exchange
        self._won = won
        self._assembler = StreamAssembler()
        self._result = "client_disconnected"
        self._closed = False
        self.deadline = asyncio.get_running_loop().time() + gateway.settings.stream_max_s

    async def frames(self) -> AsyncGenerator[bytes, None]:
        wants_usage = self._exchange.request.wants_usage
        try:
            async for chunk in self._won.result:
                self._assembler.add(chunk)
                if not wants_usage and "usage" in chunk:
                    usage = chunk.pop("usage")
                    if usage and not chunk.get("choices"):
                        continue
                yield _frame(chunk)
                if asyncio.get_running_loop().time() > self.deadline:
                    raise AttemptError("stream_max_duration", billed=True)
            if not self._assembler.finished:
                raise AttemptError("stream_truncated", billed=True)
        except AttemptError as exc:
            # The client already has part of this answer. Another model would continue a different
            # one, so the stream ends with an error that the SDKs raise, and without [DONE].
            self._result = exc.kind
            yield _frame(
                {
                    "error": {
                        "message": f"the provider stream was interrupted: {self._result}",
                        "type": "server_error",
                        "param": None,
                        "code": "stream_interrupted",
                    }
                }
            )
            return
        self._result = "ok"
        yield _DONE

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._won.result.close()
        gateway, exchange, seen = self._gateway, self._exchange, self._assembler
        gateway.telemetry.streams.labels(exchange.request.model, self._result).inc()
        usage, basis = seen.usage, "reported"
        if usage is None:
            basis = "estimated"
            # Providers send about one token per chunk but may batch them, so take the larger.
            usage = gateway._estimate(
                exchange, max(seen.content_chunks, estimate_tokens(seen.output_bytes))
            )
        exchange.inference.end(
            error=None if self._result == "ok" else self._result,
            usage=seen.usage,
            response={"id": seen.id, "model": seen.model},
            finish_reasons=seen.finish_reasons,
        )
        gateway._settle(
            exchange, self._won.target, usage, "reported" if basis == "reported" else "estimated"
        )
        if self._result == "ok" and exchange.use_cache:
            gateway._spawn(gateway._store(exchange, seen.completion()))


class EventStream(Response):
    """A streaming response that notices a disconnect even while the provider is silent.

    Starlette's own only notices when it next writes, so a client that leaves during a pause
    would keep the provider generating.
    """

    media_type = "text/event-stream"

    def __init__(self, relay: _Relay, headers: Mapping[str, str]) -> None:
        self.status_code = 200
        self.background = None
        self._relay = relay
        self.on_close: Callable[[], None] = lambda: None
        self.init_headers({"cache-control": "no-cache", "x-accel-buffering": "no", **headers})

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await send(
                {
                    "type": "http.response.start",
                    "status": self.status_code,
                    "headers": self.raw_headers,
                }
            )
            with contextlib.suppress(ClientGone, OSError, TimeoutError):
                await _until_disconnect(receive, self._pump(send))
        finally:
            self._relay.close()
            self.on_close()

    async def _pump(self, send: Send) -> None:
        async with contextlib.aclosing(self._relay.frames()) as frames:
            async for frame in frames:
                # Send blocks when the client stops reading. Without a limit, one stalled client
                # could hold its provider connection and its budget for ever.
                async with asyncio.timeout_at(self._relay.deadline + _STALL_GRACE_S):
                    await send({"type": "http.response.body", "body": frame, "more_body": True})
        await send({"type": "http.response.body", "body": b"", "more_body": False})


_DONE = b"data: [DONE]\n\n"
_STALL_GRACE_S = 5.0


def _frame(payload: dict[str, Any]) -> bytes:
    return b"data: " + orjson.dumps(payload) + b"\n\n"


def _wants_cache(headers: Mapping[str, str], body: dict[str, Any]) -> bool:
    """Reuse replies only where the caller asked for repeatable output, or asked outright."""
    choice = headers.get("x-turnpike-cache", "").lower()
    return choice == "on" or (choice != "off" and body.get("temperature") == 0)


@contextlib.contextmanager
def _redis_required() -> Iterator[None]:
    try:
        yield
    except RedisError as exc:
        # Fail closed. Serving without the ledger would mean serving without a budget.
        log.error("redis is unavailable: %s", exc)
        raise GatewayError(
            503,
            "limits cannot be checked right now",
            code="ledger_unavailable",
            type_="server_error",
            retry_after_s=1,
        ) from None


async def _until_disconnect(receive: Receive, work: Coroutine[Any, Any, T]) -> T:
    """Run work, but cancel it and raise ClientGone if the client goes away first."""

    async def disconnected() -> None:
        while (await receive())["type"] != "http.disconnect":
            pass

    task = asyncio.create_task(work)
    watcher = asyncio.create_task(disconnected())
    try:
        await asyncio.wait({task, watcher}, return_when=asyncio.FIRST_COMPLETED)
        if not task.done():
            raise ClientGone
        return task.result()
    finally:
        watcher.cancel()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, watcher, return_exceptions=True)
