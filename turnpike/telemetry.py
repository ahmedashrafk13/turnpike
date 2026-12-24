"""Metrics and traces.

GenAI names follow the OpenTelemetry GenAI semantic conventions v0.1.0, the first release from
their own repository. It replaced gen_ai.client.operation.duration and gen_ai.client.token.usage,
so dashboards built on the older names need changing. Prompts and replies are never recorded.
FastAPI itself makes the HTTP server span that these spans hang from.
"""

from __future__ import annotations

import os
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from opentelemetry import context, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ALWAYS_OFF
from opentelemetry.trace import SpanKind, Status, StatusCode
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram
from prometheus_client.core import GaugeMetricFamily
from prometheus_client.registry import Collector

from turnpike import __version__
from turnpike.breaker import Breaker
from turnpike.pricing import Usage
from turnpike.upstream import AttemptError, Target

_SECONDS = (0.01, 0.02, 0.04, 0.08, 0.16, 0.32, 0.64, 1.28, 2.56, 5.12, 10.24, 20.48, 40.96, 81.92)
_TOKENS = (1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 262144, 1048576)
_OVERHEAD = (0.0005, 0.001, 0.002, 0.003, 0.005, 0.0075, 0.01, 0.02, 0.05, 0.1, 0.5)
_GENAI = ("gen_ai_operation_name", "gen_ai_provider_name", "gen_ai_request_model", "error_type")
_BREAKER_VALUE = {"closed": 0, "half_open": 1, "open": 2}


class _BreakerCollector(Collector):
    """Reads breaker state at scrape time, because an open breaker changes state by waiting."""

    def __init__(self, breakers: Mapping[str, Breaker]) -> None:
        self._breakers = breakers

    def collect(self) -> Iterator[GaugeMetricFamily]:
        family = GaugeMetricFamily(
            "turnpike_breaker_state", "0 closed, 1 half open, 2 open", labels=["target"]
        )
        for target, breaker in self._breakers.items():
            family.add_metric([target], _BREAKER_VALUE[breaker.state])
        yield family


class Telemetry:
    def __init__(self, tracer_provider: TracerProvider | None = None) -> None:
        self.registry = CollectorRegistry()
        self.tracer_provider = tracer_provider or _provider_from_env()
        self._tracer = self.tracer_provider.get_tracer("turnpike", __version__)

        def histogram(name: str, text: str, buckets: tuple[float, ...]) -> Histogram:
            return Histogram(name, text, _GENAI, buckets=buckets, registry=self.registry)

        self.duration = histogram(
            "gen_ai_client_inference_duration_seconds", "Inference duration", _SECONDS
        )
        self.first_chunk = histogram(
            "gen_ai_client_inference_time_to_first_chunk_seconds", "Time to first chunk", _SECONDS
        )
        self.input_tokens = histogram(
            "gen_ai_client_inference_operation_input_tokens", "Input tokens", _TOKENS
        )
        self.output_tokens = histogram(
            "gen_ai_client_inference_operation_output_tokens", "Output tokens", _TOKENS
        )
        self.requests = self._counter(
            "turnpike_requests", "Finished requests", "model", "status", "cache"
        )
        self.rejections = self._counter(
            "turnpike_admission_rejections", "Requests refused by a limit", "team", "reason"
        )
        self.attempts = self._counter(
            "turnpike_upstream_attempts", "Provider calls", "target", "outcome"
        )
        self.streams = self._counter(
            "turnpike_streams", "Streams that began, by how they ended", "model", "outcome"
        )
        self.cost = self._counter(
            "turnpike_cost_usd",
            "Cost charged to teams. 'basis' says how it is known",
            "team",
            "model",
            "basis",
        )
        self.settle_failures = self._counter(
            "turnpike_settle_failures", "Settlements left for the lease to close"
        )
        self.redactions = self._counter(
            "turnpike_redactions", "Values removed from prompts", "kind"
        )
        self.in_flight = Gauge(
            "turnpike_requests_in_flight", "Requests being served", registry=self.registry
        )
        self.overhead = Histogram(
            "turnpike_overhead_seconds",
            "Time from request to the first provider call: parsing, auth, limits and cache",
            buckets=_OVERHEAD,
            registry=self.registry,
        )

    def _counter(self, name: str, text: str, *labels: str) -> Counter:
        return Counter(name, text, labels, registry=self.registry)

    def watch_breakers(self, breakers: Mapping[str, Breaker]) -> None:
        self.registry.register(_BreakerCollector(breakers))

    def shutdown(self) -> None:
        self.tracer_provider.shutdown()

    def start_inference(self, model: str, body: Mapping[str, Any]) -> Inference:
        return Inference(self, self._tracer, model, body)


class Inference:
    """One logical model call, which can take several attempts. Ends exactly once."""

    def __init__(
        self,
        telemetry: Telemetry,
        tracer: trace.Tracer,
        model: str,
        body: Mapping[str, Any],
    ) -> None:
        self._telemetry = telemetry
        self._tracer = tracer
        self._model = model
        self._started = time.perf_counter()
        self._ended = False
        self._provider = "_OTHER"
        attributes: dict[str, Any] = {
            "gen_ai.operation.name": "chat",
            "gen_ai.request.model": model,
        }
        if body.get("stream"):
            attributes["gen_ai.request.stream"] = True
        for key in ("temperature", "top_p", "frequency_penalty", "presence_penalty", "seed"):
            if isinstance(body.get(key), int | float):
                attributes[f"gen_ai.request.{key}"] = body[key]
        self.span = tracer.start_span(
            f"chat {model}",
            kind=SpanKind.CLIENT,
            attributes=attributes,
        )

    @contextmanager
    def attempt(self, target: Target, number: int) -> Iterator[None]:
        host, port = target.address
        span = self._tracer.start_span(
            "POST",
            context=trace.set_span_in_context(self.span),
            kind=SpanKind.CLIENT,
            attributes={
                "http.request.method": "POST",
                "server.address": host,
                "server.port": port,
                "turnpike.target": target.label,
            },
        )
        if number > 1:
            span.set_attribute("http.request.resend_count", number - 1)
        outcome = "cancelled"
        token = context.attach(trace.set_span_in_context(span))
        try:
            yield
            outcome = "ok"
            span.set_attribute("http.response.status_code", 200)
        except AttemptError as exc:
            outcome = exc.kind
            if exc.status is not None:
                span.set_attribute("http.response.status_code", exc.status)
            span.set_attribute("error.type", exc.kind)
            span.set_status(Status(StatusCode.ERROR))
            raise
        finally:
            context.detach(token)
            span.end()
            self._telemetry.attempts.labels(target.label, outcome).inc()

    def committed(self, target: Target) -> None:
        self._provider = target.provider.semconv_name
        host, port = target.address
        self.span.set_attributes(
            {
                "gen_ai.provider.name": self._provider,
                "server.address": host,
                "server.port": port,
                "turnpike.target": target.label,
            }
        )

    def first_chunk(self) -> None:
        elapsed = time.perf_counter() - self._started
        self.span.set_attribute("gen_ai.response.time_to_first_chunk", elapsed)
        self._telemetry.first_chunk.labels(*self._labels("")).observe(elapsed)

    def end(
        self,
        *,
        error: str | None = None,
        usage: Usage | None = None,
        response: Mapping[str, Any] | None = None,
        finish_reasons: list[str] | None = None,
    ) -> None:
        if self._ended:
            return
        self._ended = True
        labels = self._labels(error or "")
        self._telemetry.duration.labels(*labels).observe(time.perf_counter() - self._started)
        # The conventions ask for 0 when a call has no reported usage, so counts match calls.
        self._telemetry.input_tokens.labels(*labels).observe(usage.prompt_tokens if usage else 0)
        self._telemetry.output_tokens.labels(*labels).observe(
            usage.completion_tokens if usage else 0
        )
        if usage:
            self.span.set_attribute("gen_ai.usage.input_tokens", usage.prompt_tokens)
            self.span.set_attribute("gen_ai.usage.output_tokens", usage.completion_tokens)
            if usage.cached_tokens:
                self.span.set_attribute("gen_ai.usage.cache_read.input_tokens", usage.cached_tokens)
        if response:
            for field in ("id", "model"):
                if response.get(field):
                    self.span.set_attribute(f"gen_ai.response.{field}", response[field])
        if finish_reasons:
            self.span.set_attribute("gen_ai.response.finish_reasons", finish_reasons)
        if error:
            self.span.set_attribute("error.type", error)
            self.span.set_status(Status(StatusCode.ERROR))
        self.span.end()

    def _labels(self, error: str) -> tuple[str, str, str, str]:
        return "chat", self._provider, self._model, error


def _provider_from_env() -> TracerProvider:
    names = ("OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
    exporting = any(os.environ.get(name) for name in names)
    provider = TracerProvider(
        # Without somewhere to send spans, recording them would only cost time.
        sampler=None if exporting else ALWAYS_OFF,
        resource=Resource.create({"service.name": "turnpike", "service.version": __version__}),
    )
    if exporting:
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    return provider
