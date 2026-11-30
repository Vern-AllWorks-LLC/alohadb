"""Generate seeds for h2_fuzz.c with the python h2/hpack libraries.

  make_seeds.py <outdir>

Writes
  *.h2            client byte streams (preface onwards) for "frames" mode
  *.hpack         sequences of header blocks for "hpack" mode
  hpackdiff.bin   header blocks with the fields they encode, for the
                  differential check ("hpackdiff" mode): every byte value in
                  names and values, Huffman on and off, indexing, never-indexed
                  fields, dynamic table size updates.
Needs: pip install h2 hpack
"""
import gzip
import os
import random
import struct
import sys

import h2.config
import h2.connection
import h2.settings
from hpack import Encoder, NeverIndexedHeaderTuple

out = sys.argv[1]
os.makedirs(out, exist_ok=True)
rnd = random.Random(20261130)
PATH = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"


def msg(n=40, compressed=False):
    body = bytes(rnd.randrange(256) for _ in range(n))
    if compressed:
        body = gzip.compress(body)
    return bytes([1 if compressed else 0]) + struct.pack(">I", len(body)) + body


def hdrs(extra=()):
    return [(":method", "POST"), (":scheme", "http"), (":path", PATH),
            (":authority", "127.0.0.1:4317"), ("content-type", "application/grpc"),
            ("te", "trailers"), ("authorization", "Bearer tok"),
            ("user-agent", "grpc-python/1.85 grpc-c/53.0")] + list(extra)


def client():
    c = h2.connection.H2Connection(h2.config.H2Configuration(client_side=True))
    c.initiate_connection()
    return c


def write(name, data):
    with open(os.path.join(out, name), "wb") as f:
        f.write(data)


seeds = {}

c = client()
c.send_headers(1, hdrs())
c.send_data(1, msg(), end_stream=True)
seeds["simple"] = c.data_to_send()

c = client()
c.send_headers(1, hdrs([("grpc-encoding", "gzip")]))
c.send_data(1, msg(300, True), end_stream=True)
seeds["gzip"] = c.data_to_send()

c = client()
for sid in (1, 3, 5):
    c.send_headers(sid, hdrs([("x-stream", str(sid))]))
m = msg(500)
for k in range(0, len(m), 100):
    for sid in (1, 3, 5):
        c.send_data(sid, m[k:k + 100], end_stream=(k + 100 >= len(m)))
seeds["concurrent"] = c.data_to_send()

c = client()
c.send_headers(1, hdrs(), priority_weight=200, priority_depends_on=0)
c.send_data(1, msg(100)[:50], pad_length=17)
c.send_data(1, msg(100)[50:], pad_length=255, end_stream=False)
c.send_headers(1, [("x-trailer", "yes")], end_stream=True)
seeds["padded_trailers"] = c.data_to_send()

c = client()
c.send_headers(1, hdrs([("x-big", "v" * 40000)]), end_stream=False)   # CONTINUATION
c.send_data(1, msg(10), end_stream=True)
seeds["continuation"] = c.data_to_send()

c = client()
c.update_settings({h2.settings.SettingCodes.INITIAL_WINDOW_SIZE: 0,
                   h2.settings.SettingCodes.HEADER_TABLE_SIZE: 0,
                   h2.settings.SettingCodes.MAX_FRAME_SIZE: 32768})
c.ping(b"12345678")
c.increment_flow_control_window(1000)
c.send_headers(1, hdrs())
c.increment_flow_control_window(5, 1)
c.send_data(1, msg(20), end_stream=True)
c.send_headers(3, hdrs())
c.reset_stream(3)
c.prioritize(5, weight=10)
c.send_headers(7, hdrs(), end_stream=True)
c.close_connection()
seeds["control"] = c.data_to_send()

# several requests reusing the dynamic table, with Huffman
c = client()
for i in range(6):
    sid = 1 + 2 * i
    c.send_headers(sid, hdrs([("x-req", "abc" * i), ("grpc-timeout", f"{i}S")]))
    c.send_data(sid, msg(30 + i), end_stream=True)
seeds["reuse"] = c.data_to_send()

# without Huffman / indexing
c = client()
c.encoder.huffman = False
c.send_headers(1, [NeverIndexedHeaderTuple(k, v) for k, v in hdrs()])
c.send_data(1, msg(), end_stream=True)
seeds["literal"] = c.data_to_send()

# error-ish requests: bad method, content type, path
c = client()
c.send_headers(1, [(":method", "GET"), (":scheme", "http"), (":path", "/x"),
                   (":authority", "a")], end_stream=True)
c.send_headers(3, hdrs()[:4] + [("content-type", "text/plain")], end_stream=True)
c.send_headers(5, [(k, v if k != ":path" else "/a.B/C") for k, v in hdrs()])
c.send_data(5, msg(5), end_stream=True)
seeds["errors"] = c.data_to_send()

# large requests: let the client believe the server's SETTINGS (1 MB stream
# window) and connection WINDOW_UPDATE, as a real server would send them
hello = (b"\x00\x00\x12\x04\x00\x00\x00\x00\x00" + b"\x00\x03\x00\x00\x00\x10"
         + b"\x00\x04\x00\x10\x00\x00" + b"\x00\x06\x00\x01\x00\x00"
         + b"\x00\x00\x04\x08\x00\x00\x00\x00\x00\x00\xff\x00\x00")
c = client()
c.receive_data(hello)
c.send_headers(1, hdrs())
m = msg(300000)
for k in range(0, len(m), 16384):
    c.send_data(1, m[k:k + 16384], end_stream=(k + 16384 >= len(m)))
seeds["big"] = c.data_to_send()
c = client()
c.receive_data(hello)
for sid in (1, 3, 5):
    c.send_headers(sid, hdrs())
m = msg(100000)
for k in range(0, len(m), 16384):
    for sid in (1, 3, 5):
        c.send_data(sid, m[k:k + 16384], end_stream=(k + 16384 >= len(m)))
seeds["big3"] = c.data_to_send()

for name, data in seeds.items():
    write(name + ".h2", data)

# ---- hpack block sequences and the differential corpus


def rand_bytes(maxlen, alphabet=None):
    n = rnd.choice([0, 1, 2, 5, 10, 30, rnd.randrange(maxlen + 1)])
    if alphabet:
        return bytes(rnd.choice(alphabet) for _ in range(n))
    return bytes(rnd.randrange(256) for _ in range(n))


common = [(b":method", b"POST"), (b":path", PATH.encode()), (b"content-type", b"application/grpc"),
          (b"authorization", b"Bearer tok"), (b":status", b"200"), (b"accept-encoding", b"gzip, deflate"),
          (b"cookie", b"a=b")]
lower = b"abcdefghijklmnopqrstuvwxyz-0123456789"

diff = bytearray()
for conn in range(400):
    enc = Encoder()
    enc.huffman = rnd.random() < 0.7
    blocks = []
    for b in range(rnd.randrange(1, 40)):
        if rnd.random() < 0.1:
            enc.header_table_size = rnd.choice([0, 100, 256, 1024, 4096])
        fields = []
        for _ in range(rnd.randrange(0, 12)):
            r = rnd.random()
            if r < 0.3:
                k, v = rnd.choice(common)
            elif r < 0.6:
                k, v = rand_bytes(20, lower), rand_bytes(100, lower)
            else:
                k, v = rand_bytes(40), rand_bytes(600)
            if rnd.random() < 0.15:
                fields.append(NeverIndexedHeaderTuple(k, v))
            else:
                fields.append((k, v))
        if rnd.random() < 0.3:
            enc.huffman = not enc.huffman
        block = enc.encode(fields)
        blocks.append(block)
        diff += struct.pack(">I", len(block)) + block + struct.pack(">I", len(fields))
        for k, v in fields:
            diff += struct.pack(">I", len(k)) + k + struct.pack(">I", len(v)) + v
    diff += struct.pack(">I", 0xffffffff)      # new decoder
    if conn < 40:
        write(f"seq{conn:02d}.hpack",
              b"".join(struct.pack(">I", len(b)) + b for b in blocks))
write("hpackdiff.bin", bytes(diff))
print(f"wrote {len(seeds)} .h2 seeds, 40 .hpack seeds, hpackdiff.bin ({len(diff)} bytes)")
