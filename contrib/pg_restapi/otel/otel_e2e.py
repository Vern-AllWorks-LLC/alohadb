"""End-to-end test of AlohaDB's OTLP receiver with the real OpenTelemetry SDK.

Env: OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, OTEL_EXPORTER_OTLP_HEADERS,
     optional OTEL_EXPORTER_OTLP_TRACES_COMPRESSION=gzip.
argv[1] = "json" (OTLP/JSON exporter) or "proto" (protobuf exporter, expected
          to be rejected), argv[2] = run label stored as an attribute.
Prints the trace ids it produced, one per line, and "EXPORT <result>".
"""
import sys
import time

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExportResult
from opentelemetry.trace import SpanKind, Status, StatusCode

mode, label = sys.argv[1], sys.argv[2]
if mode == "json":
    from opentelemetry.exporter.otlp.json.http.trace_exporter import OTLPSpanExporter
else:
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter


class Recording(OTLPSpanExporter):
    """Remember the last export result so the test can report it."""
    results = []

    def export(self, spans):
        r = super().export(spans)
        Recording.results.append(r)
        return r


provider = TracerProvider(resource=Resource.create({
    "service.name": "otel-e2e-agent",
    "service.version": "1.0.0",
    "deployment.environment": "test",
}))
provider.add_span_processor(SimpleSpanProcessor(Recording()))
tracer = provider.get_tracer("otel_e2e", "0.1")

trace_ids = []
for conv in range(2):
    with tracer.start_as_current_span(
            "invoke_agent research_bot", kind=SpanKind.INTERNAL,
            attributes={"gen_ai.operation.name": "invoke_agent",
                        "gen_ai.agent.name": "research_bot",
                        "gen_ai.agent.id": "agent-42",
                        "gen_ai.conversation.id": f"conv-{label}-{conv}",
                        "gen_ai.provider.name": "anthropic",
                        "test.run": label}) as root:
        trace_ids.append(format(root.get_span_context().trace_id, "032x"))
        with tracer.start_as_current_span(
                "chat claude-opus-5-5", kind=SpanKind.CLIENT,
                attributes={"gen_ai.operation.name": "chat",
                            "gen_ai.provider.name": "anthropic",
                            "gen_ai.request.model": "claude-opus-5-5",
                            "gen_ai.response.model": "claude-opus-5-5",
                            "gen_ai.usage.input_tokens": 1200,
                            "gen_ai.usage.output_tokens": 340,
                            "gen_ai.usage.cache_read.input_tokens": 800,
                            "gen_ai.request.temperature": 0.2,
                            "gen_ai.response.finish_reasons": ["tool_use"]}):
            time.sleep(0.01)
        with tracer.start_as_current_span(
                "execute_tool web_search", kind=SpanKind.INTERNAL,
                attributes={"gen_ai.operation.name": "execute_tool",
                            "gen_ai.tool.name": "web_search",
                            "gen_ai.tool.call.id": f"call-{conv}"}) as tool:
            tool.add_event("tool.result", {"result.count": 3})
            time.sleep(0.005)
        if conv == 1:
            with tracer.start_as_current_span(
                    "execute_tool fetch_url", kind=SpanKind.INTERNAL,
                    attributes={"gen_ai.operation.name": "execute_tool",
                                "gen_ai.tool.name": "fetch_url"}) as bad:
                try:
                    raise TimeoutError("upstream timed out after 30s")
                except TimeoutError as e:
                    bad.record_exception(e)
                    bad.set_status(Status(StatusCode.ERROR, str(e)))
        with tracer.start_as_current_span(
                "chat claude-haiku-5-5", kind=SpanKind.CLIENT,
                attributes={"gen_ai.operation.name": "chat",
                            "gen_ai.provider.name": "anthropic",
                            "gen_ai.request.model": "claude-haiku-5-5",
                            "gen_ai.usage.input_tokens": 400,
                            "gen_ai.usage.output_tokens": 120}):
            time.sleep(0.005)

provider.shutdown()
for t in trace_ids:
    print(t)
print("EXPORT", ",".join(r.name for r in Recording.results))
