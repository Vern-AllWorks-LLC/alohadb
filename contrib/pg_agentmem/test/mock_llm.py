"""Mock LLM endpoint for testing pg_llm_complete() and agentmem_ingest()
without network access or API keys.

  python3 mock_llm.py <port> <log-file>

Serves POST /v1/messages (Anthropic shape), POST /v1/chat/completions
(OpenAI shape) and POST /generate (generic {"text": ...}).  Every request
body and header set is appended to <log-file> as one JSON line.

The reply text is chosen from the prompt (the last user message):
  MOCK_REPLY: <text to end of line>   reply with that text
  MOCK_REFUSAL                        stop_reason "refusal"
  MOCK_MAXTOK                         stop_reason "max_tokens"
  MOCK_HTTP_<code>                    that HTTP status with an error body
  MOCK_SLOW                           sleep 30 s first (cancellation tests)
otherwise "echo: <first 40 chars of the prompt>".
"""
import json
import re
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT, LOG = int(sys.argv[1]), sys.argv[2]


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, code, obj):
        b = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        with open(LOG, "a") as f:
            f.write(json.dumps({"path": self.path, "headers": dict(self.headers), "body": body}) + "\n")
        if self.path.endswith("/chat/completions"):
            prompt = body["messages"][-1]["content"]
        elif "messages" in body:
            prompt = body["messages"][-1]["content"]
        else:
            prompt = body.get("prompt", "")
        if "MOCK_SLOW" in prompt:
            time.sleep(30)
        m = re.search(r"MOCK_HTTP_(\d{3})", prompt)
        if m:
            return self.reply(int(m.group(1)), {"type": "error", "error": {"type": "mock", "message": "mock failure"}})
        m = re.search(r"MOCK_REPLY: (.*)", prompt)
        text = m.group(1) if m else "echo: " + prompt[:40]
        stop = "refusal" if "MOCK_REFUSAL" in prompt else "max_tokens" if "MOCK_MAXTOK" in prompt else "end_turn"
        if self.path.endswith("/messages"):
            out = {"type": "message", "role": "assistant", "model": body["model"],
                   "content": [{"type": "thinking", "thinking": "", "signature": "x"},
                               {"type": "text", "text": text[: len(text) // 2]},
                               {"type": "text", "text": text[len(text) // 2:]}],
                   "stop_reason": stop,
                   "stop_details": {"type": "refusal", "category": "cyber"} if stop == "refusal" else None}
        elif self.path.endswith("/chat/completions"):
            out = {"choices": [{"index": 0, "message": {"role": "assistant", "content": text},
                                "finish_reason": "length" if stop == "max_tokens" else "stop"}]}
        else:
            out = {"text": text}
        self.reply(200, out)


ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
