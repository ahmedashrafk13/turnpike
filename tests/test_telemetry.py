from __future__ import annotations

import json
import re
from pathlib import Path

from opentelemetry.trace import SpanKind

from tests.conftest import Stack, chat

DASHBOARD = Path(__file__).parent.parent / "deploy" / "grafana" / "turnpike.json"
TRACE = "0af7651916cd43dd8448eb211c80319c"


async def test_one_trace_shows_the_request_the_call_and_each_attempt(stack: Stack) -> None:
    stack.a.behaviour.mode = "503"
    response = await stack.post(
        chat("a private question", temperature=0.5), traceparent=f"00-{TRACE}-b7ad6b7169203331-01"
    )
    await response.read()
    await stack.gateway.drain()
    first, second, inference, server = sorted(
        stack.spans.get_finished_spans(), key=lambda s: s.end_time or 0
    )
    assert {format(s.context.trace_id, "032x") for s in (first, second, inference, server)} == {
        TRACE
    }
    assert server.kind is SpanKind.SERVER
    assert inference.parent is not None
    assert inference.parent.span_id == server.context.span_id
    assert first.parent == second.parent == inference.context

    assert (inference.name, inference.kind) == ("chat m", SpanKind.CLIENT)
    attributes = inference.attributes or {}
    assert attributes["gen_ai.operation.name"] == "chat"
    assert attributes["gen_ai.provider.name"] == "openai"
    assert attributes["gen_ai.request.model"] == "m"
    assert attributes["gen_ai.request.temperature"] == 0.5
    assert attributes["gen_ai.response.model"] == "m-b"
    assert attributes["gen_ai.response.finish_reasons"] == ("stop",)
    assert attributes["gen_ai.usage.output_tokens"] == 8
    assert (first.attributes or {})["error.type"] == "server_error"
    assert (second.attributes or {})["http.request.resend_count"] == 1
    assert "private question" not in "".join(s.to_json() for s in stack.spans.get_finished_spans())


async def test_metrics_page_has_the_semantic_convention_names(stack: Stack) -> None:
    await (await stack.post(chat(stream=True))).read()
    await stack.gateway.drain()
    async with stack.http.get(f"{stack.base_url}/metrics") as response:
        page = await response.text()
    for name in (
        "gen_ai_client_inference_duration_seconds",
        "gen_ai_client_inference_time_to_first_chunk_seconds",
        "gen_ai_client_inference_operation_input_tokens",
        "gen_ai_client_inference_operation_output_tokens",
    ):
        assert re.search(
            rf'{name}_count{{.*gen_ai_provider_name="openai".*gen_ai_request_model="m".*}} 1.0',
            page,
        ), name
    assert stack.key not in page


async def test_the_dashboard_only_uses_metrics_that_exist(stack: Stack) -> None:
    async with stack.http.get(f"{stack.base_url}/metrics") as response:
        page = await response.text()
    families = set(re.findall(r"^# TYPE (\S+)", page, re.MULTILINE))
    families |= {name + end for name in families for end in ("_bucket", "_sum", "_count")}
    panels = json.loads(DASHBOARD.read_text(encoding="utf-8"))["panels"]
    queries = [t["expr"] for p in panels for t in p.get("targets", [])]
    used = {n for q in queries for n in re.findall(r"\b(?:turnpike|gen_ai_client)_\w+", q)}
    assert len(used) >= 10
    assert used <= families
