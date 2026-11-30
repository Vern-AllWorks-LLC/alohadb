"""Check that OTLP/protobuf and OTLP/JSON exports (and, with
OTEL_GRPC_ENDPOINT, OTLP/gRPC exports) of the same spans store identical rows.

Builds a fixed set of spans with the SDK (every attribute type, arrays,
unicode, events, links, error status, all span kinds, scope attributes),
exports them once with the protobuf exporter and once with the JSON
exporter, and compares agenttrace.agenttrace_spans after each (all columns
except ingested_at).  Also sends a gzip-compressed protobuf export.  With
OTEL_GRPC_ENDPOINT=http://host:<pg_restapi.otlp_grpc_port> the same spans
are also exported with the gRPC exporter (opentelemetry-exporter-otlp-proto-grpc),
plain and gzip-compressed.

Env: OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, OTEL_EXPORTER_OTLP_HEADERS,
     PGHOST/PGPORT/PGUSER/PGDATABASE for psql (superuser; the spans table is
     truncated between exports).
Prints "EQUIVALENT <n> spans" and exits 0 on success.
"""
import json
import os
import subprocess
import sys

from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExportResult
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import Link, SpanKind, Status, StatusCode
from opentelemetry.exporter.otlp.json.http.trace_exporter import (
    OTLPSpanExporter as JsonExporter)
from opentelemetry.exporter.otlp.proto.http import Compression
from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
    OTLPSpanExporter as ProtoExporter)


def psql(sql):
    return subprocess.run(["psql", "-X", "-At", "-q", "-c", sql], check=True,
                          capture_output=True, text=True).stdout.strip()


SNAPSHOT = """
SELECT coalesce(jsonb_agg(to_jsonb(s) - 'ingested_at' ORDER BY trace_id, span_id), '[]')
FROM agenttrace.agenttrace_spans s
"""

mem = InMemorySpanExporter()
provider = TracerProvider(resource=Resource.create({
    "service.name": "pb-equiv",
    "service.version": "2.0.0",
    "host.cores": 8,
    "feature.enabled": True,
    "unicode.label": "café 日本 \U0001F680",
}))
provider.add_span_processor(SimpleSpanProcessor(mem))
tracer = provider.get_tracer("pb_equiv", "0.3", attributes={"scope.attr": "s1"})

with tracer.start_as_current_span(
        "invoke_agent planner", kind=SpanKind.INTERNAL,
        attributes={"gen_ai.operation.name": "invoke_agent",
                    "gen_ai.agent.name": "planner",
                    "gen_ai.conversation.id": "conv-pb-1"}) as root:
    with tracer.start_as_current_span(
            "chat claude-opus-5-5", kind=SpanKind.CLIENT,
            attributes={"gen_ai.operation.name": "chat",
                        "gen_ai.provider.name": "anthropic",
                        "gen_ai.request.model": "claude-opus-5-5",
                        "gen_ai.usage.input_tokens": 1234,
                        "gen_ai.usage.output_tokens": 56,
                        "gen_ai.request.temperature": 0.25,
                        "gen_ai.request.top_p": 1.0,
                        "big.int": 9007199254740993,
                        "neg.int": -42,
                        "min.int": -9223372036854775808,
                        "flag": False,
                        "empty": "",
                        "quote": 'he said "hi"\n\tand left \\ ok',
                        "str.list": ["a", "b", "ü"],
                        "int.list": [1, -2, 3],
                        "float.list": [0.5, -1.5e300, 3.0],
                        "bool.list": [True, False]}) as chat:
        chat.add_event("gen_ai.content.prompt",
                       {"gen_ai.prompt": "What is 2+2?", "n": 1, "ok": True})
        chat.add_event("no attributes")
    with tracer.start_as_current_span(
            "execute_tool search", kind=SpanKind.SERVER,
            attributes={"gen_ai.operation.name": "execute_tool",
                        "gen_ai.tool.name": "search",
                        "gen_ai.tool.call.id": "call_1"},
            links=[Link(root.get_span_context(), {"link.kind": "follows", "w": 2})]) as tool:
        tool.set_status(Status(StatusCode.ERROR, "tool timed out after 30s"))
        tool.set_attribute("error.type", "TimeoutError")
    for kind in (SpanKind.PRODUCER, SpanKind.CONSUMER):
        with tracer.start_as_current_span(f"queue {kind.name.lower()}", kind=kind):
            pass
    with tracer.start_as_current_span("ok span") as ok:
        ok.set_status(Status(StatusCode.OK))

spans = mem.get_finished_spans()
assert len(spans) == 6, len(spans)


def export(exporter):
    r = exporter.export(spans)
    if r != SpanExportResult.SUCCESS:
        sys.exit(f"export with {type(exporter).__name__} failed: {r}")
    return json.loads(psql(SNAPSHOT))


psql("TRUNCATE agenttrace.agenttrace_spans")
rows_pb = export(ProtoExporter())
psql("TRUNCATE agenttrace.agenttrace_spans")
rows_pbgz = export(ProtoExporter(compression=Compression.Gzip))
psql("TRUNCATE agenttrace.agenttrace_spans")
rows_json = export(JsonExporter())

others = [("protobuf+gzip", rows_pbgz), ("json", rows_json)]

grpc_endpoint = os.environ.get("OTEL_GRPC_ENDPOINT")
if grpc_endpoint:
    from grpc import Compression as GrpcCompression
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
        OTLPSpanExporter as GrpcExporter)
    psql("TRUNCATE agenttrace.agenttrace_spans")
    others.append(("grpc", export(GrpcExporter(endpoint=grpc_endpoint, insecure=True))))
    psql("TRUNCATE agenttrace.agenttrace_spans")
    others.append(("grpc+gzip", export(GrpcExporter(
        endpoint=grpc_endpoint, insecure=True, compression=GrpcCompression.Gzip))))

if len(rows_pb) != len(spans):
    sys.exit(f"protobuf export stored {len(rows_pb)} rows, expected {len(spans)}")
for label, rows in others:
    if rows != rows_pb:
        for a, b in zip(rows_pb, rows):
            for k in sorted(set(a) | set(b)):
                if a.get(k) != b.get(k):
                    print(f"{label} differs in span {a.get('name')!r} column {k}:\n"
                          f"  protobuf: {a.get(k)!r}\n  {label}: {b.get(k)!r}")
        sys.exit(f"MISMATCH between protobuf and {label}")
print(f"EQUIVALENT {len(rows_pb)} spans ({', '.join(['protobuf'] + [l for l, _ in others])})")
