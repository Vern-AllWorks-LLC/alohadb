"""A plain app instrumented only via the global API; exporter comes from
opentelemetry-instrument + env vars (zero-code setup). Emits N agent turns,
each with a chat span and a tool span, through the default BatchSpanProcessor."""
import sys
from opentelemetry import trace

n = int(sys.argv[1])
tracer = trace.get_tracer("batch_app")
for i in range(n):
    with tracer.start_as_current_span("invoke_agent batch_bot",
                                      attributes={"gen_ai.operation.name": "invoke_agent",
                                                  "gen_ai.agent.name": "batch_bot",
                                                  "gen_ai.conversation.id": f"batch-{i % 50}"}):
        with tracer.start_as_current_span("chat claude-sonnet-5-5",
                                          attributes={"gen_ai.operation.name": "chat",
                                                      "gen_ai.request.model": "claude-sonnet-5-5",
                                                      "gen_ai.usage.input_tokens": 100 + i % 7,
                                                      "gen_ai.usage.output_tokens": 20,
                                                      "gen_ai.input.messages": "x" * 2000}):
            pass
        with tracer.start_as_current_span("execute_tool calc",
                                          attributes={"gen_ai.operation.name": "execute_tool",
                                                      "gen_ai.tool.name": "calc"}):
            pass
