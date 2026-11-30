"""Protocol tests of the OTLP/gRPC receiver with a raw HTTP/2 client.

  otel_grpc_h2.py <grpc-port> <token>

Uses the python h2 library for well-formed traffic and hand-built frames for
malformed input: auth, unknown methods, size limits (needs
pg_restapi.max_body_size = 8MB), gzip, flow control in both directions,
concurrent streams, many/padded DATA frames, CONTINUATION, HPACK errors,
frame errors, stream limits.  Checks stored rows with psql (PGHOST/PGPORT/
PGUSER/PGDATABASE, superuser) and that the server is still alive at the end.
Needs: pip install h2 opentelemetry-proto
"""
import gzip
import os
import socket
import struct
import subprocess
import sys
import time

import h2.config
import h2.connection
import h2.events
import h2.settings
from hpack import Encoder
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest, ExportTraceServiceResponse)
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue
from opentelemetry.proto.resource.v1.resource_pb2 import Resource
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span

PORT = int(sys.argv[1])
TOKEN = sys.argv[2]
PATH = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
SERVICE = "grpc-h2-test"
MAX_BODY = 8 * 1024 * 1024
failed = 0


def check(name, expected, got):
    global failed
    if expected == got:
        print(f"ok   - {name}")
    else:
        print(f"FAIL - {name}: expected {expected!r}, got {got!r}")
        failed = 1


def psql(sql):
    return subprocess.run(["psql", "-X", "-At", "-q", "-c", sql], check=True,
                          capture_output=True, text=True).stdout.strip()


def count(tag):
    return int(psql("SELECT count(*) FROM agenttrace.agenttrace_spans "
                    f"WHERE service_name = '{SERVICE}' AND name LIKE '{tag}%'"))


_seq = [int(time.time())]


def request(tag, nspans=1, pad=0):
    """ExportTraceServiceRequest bytes with nspans spans named tag-<i>."""
    _seq[0] += 1
    now = time.time_ns()
    trace_id = struct.pack(">QQ", _seq[0], os.getpid())
    spans = []
    for i in range(nspans):
        s = Span(trace_id=trace_id, span_id=struct.pack(">Q", i + 1),
                 name=f"{tag}-{i}", kind=Span.SPAN_KIND_CLIENT,
                 start_time_unix_nano=now, end_time_unix_nano=now + 1000)
        if pad:
            s.attributes.append(KeyValue(key="pad", value=AnyValue(string_value="x" * pad)))
        spans.append(s)
    req = ExportTraceServiceRequest(resource_spans=[ResourceSpans(
        resource=Resource(attributes=[KeyValue(
            key="service.name", value=AnyValue(string_value=SERVICE))]),
        scope_spans=[ScopeSpans(spans=spans)])])
    return req.SerializeToString()


def frame(msg, compressed=False):
    return bytes([1 if compressed else 0]) + struct.pack(">I", len(msg)) + msg


def headers(token=TOKEN, path=PATH, method="POST", ctype="application/grpc",
            extra=()):
    h = [(":method", method), (":scheme", "http"), (":path", path),
         (":authority", f"127.0.0.1:{PORT}"), ("content-type", ctype),
         ("te", "trailers")]
    if token is not None:
        h.append(("authorization", f"Bearer {token}"))
    h.extend(extra)
    return h


class Client:
    """h2 client over a blocking socket; collects per-stream results."""

    def __init__(self, settings=None):
        self.sock = socket.create_connection(("127.0.0.1", PORT), timeout=30)
        cfg = h2.config.H2Configuration(client_side=True, header_encoding="utf-8")
        self.conn = h2.connection.H2Connection(config=cfg)
        self.conn.initiate_connection()
        if settings:
            self.conn.update_settings(settings)
        self.flush()
        self.results = {}
        self.terminated = None
        self.closed = False

    def flush(self):
        data = self.conn.data_to_send()
        if data:
            self.sock.sendall(data)

    def res(self, sid):
        return self.results.setdefault(sid, {"headers": {}, "data": b"",
                                             "trailers": {}, "ended": False,
                                             "reset": None})

    def pump(self, auto_ack=True):
        data = self.sock.recv(65536)
        if not data:
            self.closed = True
            return
        for ev in self.conn.receive_data(data):
            if isinstance(ev, h2.events.ResponseReceived):
                self.res(ev.stream_id)["headers"] = dict(ev.headers)
            elif isinstance(ev, h2.events.DataReceived):
                self.res(ev.stream_id)["data"] += ev.data
                if auto_ack:
                    self.conn.acknowledge_received_data(
                        ev.flow_controlled_length, ev.stream_id)
            elif isinstance(ev, h2.events.TrailersReceived):
                self.res(ev.stream_id)["trailers"] = dict(ev.headers)
            elif isinstance(ev, h2.events.StreamEnded):
                self.res(ev.stream_id)["ended"] = True
            elif isinstance(ev, h2.events.StreamReset):
                self.res(ev.stream_id)["reset"] = ev.error_code
            elif isinstance(ev, h2.events.ConnectionTerminated):
                self.terminated = ev.error_code
        self.flush()

    def send_body(self, sid, body, end=True, chunk=None):
        while body:
            win = self.conn.local_flow_control_window(sid)
            if win == 0:
                self.pump()
                if self.res(sid)["ended"] or self.res(sid)["reset"] is not None:
                    return False
                continue
            n = min(win, self.conn.max_outbound_frame_size, len(body))
            if chunk:
                n = min(n, chunk)
            self.conn.send_data(sid, body[:n], end_stream=(end and n == len(body)))
            body = body[n:]
            self.flush()
        return True

    def wait(self, sids, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline and not self.closed:
            if all(self.res(s)["ended"] or self.res(s)["reset"] is not None
                   for s in sids):
                return
            self.pump()

    def close(self):
        self.sock.close()


def status(r):
    """grpc-status from trailers, or from a trailers-only response."""
    v = r["trailers"].get("grpc-status", r["headers"].get("grpc-status"))
    return int(v) if v is not None else None


def call(body, hdrs=None, settings=None, chunk=None):
    c = Client(settings)
    sid = c.conn.get_next_available_stream_id()
    c.conn.send_headers(sid, hdrs or headers(), end_stream=(body is None))
    c.flush()
    if body is not None:
        c.send_body(sid, body, chunk=chunk)
    c.wait([sid])
    r = c.res(sid)
    c.close()
    return r


psql(f"DELETE FROM agenttrace.agenttrace_spans WHERE service_name = '{SERVICE}'")

# ---- happy path
tag = "ok"
r = call(frame(request(tag)))
check("export succeeds", 0, status(r))
check("response :status", "200", r["headers"].get(":status"))
check("response content-type", "application/grpc", r["headers"].get("content-type"))
check("response message is an empty ExportTraceServiceResponse",
      frame(ExportTraceServiceResponse().SerializeToString()), r["data"])
check("span stored", 1, count(tag))
r = call(frame(request("ok")))
check("resend ok", 0, status(r))

# ---- auth, routing, headers
r = call(frame(request("badtok")), headers(token="wrong"))
check("bad token -> UNAUTHENTICATED", 16, status(r))
r = call(frame(request("notok")), headers(token=None))
check("no token -> UNAUTHENTICATED", 16, status(r))
check("grpc-message", "missing or invalid bearer token",
      r["headers"].get("grpc-message"))
check("rejected spans not stored", 0, count("badtok") + count("notok"))
r = call(frame(request("x")), headers(
    path="/opentelemetry.proto.collector.metrics.v1.MetricsService/Export"))
check("unknown method -> UNIMPLEMENTED", 12, status(r))
r = call(None, headers(method="GET"))
check("GET -> HTTP 405", "405", r["headers"].get(":status"))
r = call(frame(request("x")), headers(ctype="application/json"))
check("non-gRPC content-type -> HTTP 415", "415", r["headers"].get(":status"))
r = call(frame(request("plus")), headers(ctype="application/grpc+proto"))
check("application/grpc+proto accepted", 0, status(r))
r = call(None)
check("no message -> INTERNAL", 13, status(r))
r = call(frame(b"\xff\xff\xff"))
check("invalid protobuf -> INVALID_ARGUMENT", 3, status(r))
check("invalid protobuf message", True,
      r["headers"].get("grpc-message", "").startswith("invalid OTLP protobuf request"))
r = call(frame(request("two")) + frame(request("two")))
check("two messages in a unary call -> INTERNAL", 13, status(r))
r = call(frame(request("tr"))[:-3])
check("truncated message -> INTERNAL", 13, status(r))

# ---- compression
tag = "gz"
r = call(frame(gzip.compress(request(tag)), compressed=True),
         headers(extra=[("grpc-encoding", "gzip")]))
check("gzip message", 0, status(r))
check("gzip span stored", 1, count(tag))
r = call(frame(b"not gzip", compressed=True), headers(extra=[("grpc-encoding", "gzip")]))
check("corrupt gzip -> INVALID_ARGUMENT", 3, status(r))
r = call(frame(gzip.compress(b"\0" * (MAX_BODY + 1)), compressed=True),
         headers(extra=[("grpc-encoding", "gzip")]))
check("gzip bomb -> RESOURCE_EXHAUSTED", 8, status(r))
r = call(frame(request("x")), headers(extra=[("grpc-encoding", "br")]))
check("unknown grpc-encoding -> UNIMPLEMENTED", 12, status(r))
r = call(frame(request("x"), compressed=True))
check("compressed flag without grpc-encoding -> INTERNAL", 13, status(r))
r = call(frame(request("uncomp")), headers(extra=[("grpc-encoding", "gzip")]))
check("uncompressed message with grpc-encoding gzip", 0, status(r))

# ---- size limits and flow control
big = request("big", nspans=3000, pad=400)       # ~1.4 MB
check("large request is over 1 MB", True, len(big) > 1024 * 1024)
r = call(frame(big))
check("large request (flow control)", 0, status(r))
check("large request stored", 3000, count("big"))
r = call(frame(b"\0" * (MAX_BODY + 1)))
check("oversize message -> RESOURCE_EXHAUSTED", 8, status(r))
check("oversize answered early with RST_STREAM(NO_ERROR) or full read", True,
      r["reset"] in (None, 0))
c = Client()
sid = c.conn.get_next_available_stream_id()
c.conn.send_headers(sid, headers())
c.flush()
c.send_body(sid, b"\0\x00\x90\x00\x00", end=False)   # declares 9 MB
c.wait([sid], timeout=10)
check("oversize declared length rejected early", 8, status(c.res(sid)))
c.close()

tag = "many"
msg = frame(request(tag, nspans=100))
r = call(msg, chunk=7)
check(f"request in {len(msg) // 7 + 1} DATA frames", 0, status(r))
check("many-frame spans stored", 100, count(tag))

# padded DATA + HEADERS split into CONTINUATION frames, hand-built


def raw_frame(ftype, flags, sid, payload):
    return struct.pack(">I", len(payload))[1:] + bytes([ftype, flags]) + \
        struct.pack(">I", sid) + payload


PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + raw_frame(4, 0, 0, b"")


def raw_session(data, read_for=3.0):
    """Send raw bytes, return the frames the server sent back."""
    s = socket.create_connection(("127.0.0.1", PORT), timeout=read_for)
    s.sendall(data)
    buf = b""
    try:
        while True:
            d = s.recv(65536)
            if not d:
                break
            buf += d
    except (socket.timeout, ConnectionResetError):
        pass
    s.close()
    frames = []
    while len(buf) >= 9:
        n = int.from_bytes(buf[:3], "big")
        if len(buf) < 9 + n:
            break
        frames.append((buf[3], buf[4], int.from_bytes(buf[5:9], "big") & 0x7fffffff,
                       buf[9:9 + n]))
        buf = buf[9 + n:]
    return frames


def goaway(frames):
    for t, f, s, p in frames:
        if t == 7:
            return int.from_bytes(p[4:8], "big")
    return None


def rst(frames, sid):
    for t, f, s, p in frames:
        if t == 3 and s == sid:
            return int.from_bytes(p[:4], "big")
    return None


def raw_grpc_status(frames, sid):
    from hpack import Decoder
    d = Decoder()
    st = None
    for t, f, s, p in frames:
        if t == 1:
            h = dict(d.decode(p))
            if s == sid and "grpc-status" in h:
                st = int(h["grpc-status"])
    return st


enc = Encoder()
tag = "padcont"
block = enc.encode(headers())
msg = frame(request(tag))
data = PREFACE
data += raw_frame(1, 0x08, 1, bytes([5]) + block[:10] + b"\0" * 5)   # HEADERS, padded
data += raw_frame(9, 0, 1, block[10:20])                              # CONTINUATION
data += raw_frame(9, 0x04, 1, block[20:])                             # CONTINUATION, END_HEADERS
half = len(msg) // 2
data += raw_frame(0, 0x08, 1, bytes([200]) + msg[:half] + b"\0" * 200)  # DATA, padded
data += raw_frame(0, 0x09, 1, bytes([0]) + msg[half:])                 # padded, END_STREAM
fr = raw_session(data)
check("padded HEADERS + CONTINUATION + padded DATA", 0, raw_grpc_status(fr, 1))
check("padded request stored", 1, count(tag))
check("PING answered", True, any(t == 6 and f == 1 and p == b"12345678" for t, f, s, p in
                                 raw_session(PREFACE + raw_frame(6, 0, 0, b"12345678"))))
check("SETTINGS acknowledged", True,
      any(t == 4 and f == 1 for t, f, s, p in raw_session(PREFACE)))

# peer window 0: the response DATA must wait for WINDOW_UPDATE
c = Client({h2.settings.SettingCodes.INITIAL_WINDOW_SIZE: 0})
sid = c.conn.get_next_available_stream_id()
c.conn.send_headers(sid, headers())
c.send_body(sid, frame(request("win0")))
deadline = time.time() + 3
c.sock.settimeout(0.5)
while time.time() < deadline:
    try:
        c.pump(auto_ack=False)
    except socket.timeout:
        pass
check("no response DATA while the client window is 0", (b"", False),
      (c.res(sid)["data"], c.res(sid)["ended"]))
c.conn.increment_flow_control_window(3, sid)
c.conn.increment_flow_control_window(3)
c.flush()
c.sock.settimeout(30)
while not c.res(sid)["data"]:
    c.pump(auto_ack=False)
check("partial DATA within a 3-byte window", 3, len(c.res(sid)["data"]))
c.conn.increment_flow_control_window(100, sid)
c.flush()
c.wait([sid])
check("response completes after WINDOW_UPDATE", 0, status(c.res(sid)))
c.close()

# concurrent streams, DATA interleaved
c = Client()
sids = []
msgs = {}
for i in range(10):
    sid = c.conn.get_next_available_stream_id()
    c.conn.send_headers(sid, headers())
    sids.append(sid)
    msgs[sid] = frame(request(f"conc{i:02d}x", nspans=5))
c.flush()
for k in range(0, max(len(m) for m in msgs.values()), 50):
    for sid in sids:
        piece = msgs[sid][k:k + 50]
        if piece:
            c.conn.send_data(sid, piece, end_stream=(k + 50 >= len(msgs[sid])))
    c.flush()
c.wait(sids)
check("10 concurrent streams", [0] * 10, [status(c.res(s)) for s in sids])
check("concurrent spans stored", 50, count("conc"))
c.close()

# SQL errors from the ingest function map like on /v1/traces
bad = ExportTraceServiceRequest(resource_spans=[ResourceSpans(scope_spans=[ScopeSpans(
    spans=[Span(trace_id=b"abc", span_id=b"\0" * 7 + b"\1", name="badid",
                start_time_unix_nano=time.time_ns())])])]).SerializeToString()
r = call(frame(bad))
check("ingest data error (bad trace id) -> INVALID_ARGUMENT", 3, status(r))
psql("REVOKE EXECUTE ON FUNCTION agenttrace.agenttrace_ingest_otlp(jsonb) FROM otlp_writer")
r = call(frame(request("noexec")))
psql("SELECT agenttrace.agenttrace_grant_writer('otlp_writer')")
check("default_role without EXECUTE -> PERMISSION_DENIED", 7, status(r))
check("grpc-message percent-encoded", True,
      "permission denied for function" in r["headers"].get("grpc-message", ""))

# more streams than SETTINGS_MAX_CONCURRENT_STREAMS (16): REFUSED_STREAM
enc = Encoder()
data = PREFACE
for i in range(17):
    data += raw_frame(1, 0x04, 1 + 2 * i, enc.encode(headers()))
fr = raw_session(data)
check("17th open stream refused", 7, rst(fr, 33))
check("no connection error for stream limit", None, goaway(fr))

# ---- malformed input
enc = Encoder()
good = enc.encode(headers())
cases = [
    ("HTTP/1.1 request -> GOAWAY PROTOCOL_ERROR", b"POST / HTTP/1.1\r\n\r\n", 1),
    ("no SETTINGS after preface", b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + raw_frame(6, 0, 0, b"x" * 8), 1),
    ("DATA on stream 0", PREFACE + raw_frame(0, 0, 0, b"x"), 1),
    ("DATA on idle stream", PREFACE + raw_frame(0, 0, 5, b"x"), 1),
    ("frame over 16384 bytes", PREFACE + raw_frame(0, 0, 1, b"x" * 16385), 6),
    ("HEADERS on even stream", PREFACE + raw_frame(1, 4, 2, good), 1),
    ("HPACK index out of range", PREFACE + raw_frame(1, 4, 1, b"\xff\x7f"), 9),
    ("HPACK truncated literal", PREFACE + raw_frame(1, 4, 1, b"\x00\x05ab"), 9),
    ("HPACK bad Huffman (EOS)", PREFACE + raw_frame(1, 4, 1, b"\x00\x84\xff\xff\xff\xff\x01a"), 9),
    ("HPACK table size update over limit", PREFACE + raw_frame(1, 4, 1, b"\x3f\xe1\x3f"), 9),
    ("HPACK size update after a field", PREFACE + raw_frame(1, 4, 1, b"\x82\x20"), 9),
    ("interleaved frame during CONTINUATION",
     PREFACE + raw_frame(1, 0, 1, good[:5]) + raw_frame(6, 0, 0, b"x" * 8), 1),
    ("CONTINUATION without HEADERS", PREFACE + raw_frame(9, 4, 1, good), 1),
    ("WINDOW_UPDATE of 0", PREFACE + raw_frame(8, 0, 0, b"\0\0\0\0"), 1),
    ("window overflow", PREFACE + raw_frame(8, 0, 0, b"\x7f\xff\xff\xff"), 3),
    ("PING with 7 bytes", PREFACE + raw_frame(6, 0, 0, b"x" * 7), 6),
    ("SETTINGS length 5", PREFACE + raw_frame(4, 0, 0, b"x" * 5), 6),
    ("SETTINGS_MAX_FRAME_SIZE too small", PREFACE + raw_frame(4, 0, 0, b"\0\x05\0\0\x10\0"), 1),
    ("PUSH_PROMISE", PREFACE + raw_frame(5, 4, 1, b"\0\0\0\2"), 1),
    ("padding over payload", PREFACE + raw_frame(1, 0x0c, 1, b"\x09abc"), 1),
    ("header block over 64 kB",
     PREFACE + raw_frame(1, 0, 1, b"\0" * 16384) + b"".join(
         raw_frame(9, 0, 1, b"\0" * 16384) for _ in range(4)), 0xb),
    # one 4 kB dynamic table entry referenced 20 times: 80 kB decoded
    ("header list over 64 kB",
     PREFACE + raw_frame(1, 4, 1, b"\x40\x01a\x7f\xa1\x1e" + b"v" * 4000 + b"\xbe" * 20), 0xb),
]
for name, data, code in cases:
    check(name, code, goaway(raw_session(data)))

stream_cases = [
    ("uppercase header name -> RST PROTOCOL_ERROR", headers(extra=[("X-Up", "1")]), 1),
    ("connection header -> RST PROTOCOL_ERROR", headers(extra=[("connection", "close")]), 1),
    ("missing :path -> RST PROTOCOL_ERROR", [h for h in headers() if h[0] != ":path"], 1),
    ("pseudo-header after regular -> RST PROTOCOL_ERROR", headers() + [(":method", "POST")], 1),
]
for name, hdrs, code in stream_cases:
    e = Encoder()
    e.huffman = False
    fr = raw_session(PREFACE + raw_frame(1, 5, 1, e.encode(hdrs)))
    check(name, code, rst(fr, 1))

# trailers from the client are accepted
e = Encoder()
msg = frame(request("trl"))
fr = raw_session(PREFACE + raw_frame(1, 4, 1, e.encode(headers()))
                 + raw_frame(0, 0, 1, msg)
                 + raw_frame(1, 5, 1, e.encode([("x-trailer", "1")])))
check("client trailers end the request", 0, raw_grpc_status(fr, 1))

# HPACK dynamic table across requests on one connection, with Huffman
c = Client()
for i in range(5):
    sid = c.conn.get_next_available_stream_id()
    c.conn.send_headers(sid, headers(extra=[("x-req", f"v{i}" * 50)]))
    c.send_body(sid, frame(request(f"dyn{i}")))
    c.wait([sid])
    check(f"request {i} on a reused connection", 0, status(c.res(sid)))
c.close()

# ---- still alive
r = call(frame(request("alive")))
check("server alive", 0, status(r))

print("# all tests passed" if not failed else "# FAILURES")
sys.exit(failed)
