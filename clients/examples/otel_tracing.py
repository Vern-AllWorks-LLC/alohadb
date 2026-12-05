"""Send an agent's OpenTelemetry traces to AlohaDB, then turn them into memory.

    pip install alohadb opentelemetry-sdk opentelemetry-exporter-otlp-proto-http
    export ALOHADB_URL=http://db-host:4318 ALOHADB_API_KEY=ak_... ALOHADB_OTLP_TOKEN=...
    python otel_tracing.py

The server side needs pg_restapi.otlp_traces_function = 'agenttrace.agenttrace_ingest_otlp'
(see the pg_agenttrace section of the AlohaDB README).
"""

import os

from alohadb import AlohaDB

db = AlohaDB()

# 1. Configure the standard OpenTelemetry exporter through its environment
#    variables, before the SDK is initialized.  protocol="http/json" and
#    protocol="grpc" (pg_restapi.otlp_grpc_port) work too.
db.traces.otel_config(os.environ.get("ALOHADB_OTLP_TOKEN"), service_name="my-agent", apply=True)

from opentelemetry import trace  # noqa: E402
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter  # noqa: E402
from opentelemetry.sdk.trace import TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import BatchSpanProcessor  # noqa: E402

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))   # reads the OTEL_* variables
trace.set_tracer_provider(provider)
tracer = trace.get_tracer("example")

with tracer.start_as_current_span("invoke_agent demo") as span:
    span.set_attribute("gen_ai.operation.name", "invoke_agent")
    span.set_attribute("gen_ai.conversation.id", "conv-1")
    span.set_attribute("user.id", "u42")
    with tracer.start_as_current_span("chat my-model") as chat:
        chat.set_attribute("gen_ai.operation.name", "chat")
        chat.set_attribute("gen_ai.request.model", "my-model")
        chat.set_attribute("gen_ai.input.messages",
                           '[{"role": "user", "content": "I just moved to Lisbon"}]')
        chat.set_attribute("gen_ai.usage.input_tokens", 12)
provider.shutdown()   # flush

# 2. Analyse (needs the agenttrace schema in pg_restapi.rpc_schemas and
#    agenttrace_grant_reader for the key's role).
for t in db.traces.recent(minutes=10):
    print(t["trace_id"], t["root_name"], t["span_count"], t["total_tokens"])

# 3. With AlohaDB Pro (alohadb_pro.AlohaDB), quiet traced conversations can be
#    queued for memory extraction: db.memory.enqueue_from_traces(idle="1 minute")
