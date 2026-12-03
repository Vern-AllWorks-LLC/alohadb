#!/usr/bin/env python3
"""Several HTTP workers (pg_restapi.workers > 1): requests and Realtime.

    test_workers_http.py <host> <port> <worker-pids> <worker0-pid> [ca-file]

worker-pids: comma-separated PIDs of the pg_restapi workers (from
pg_stat_activity); worker0-pid: the one named "pg_restapi worker 0".
Driven by test_workers_http.sh.  Uses raw sockets (and ssl with a CA file),
no third-party packages.

Each of N connections first calls POST /rest/v1/rpc/workers_whoami (which
returns pg_backend_pid(), i.e. the worker that accepted the connection) and
then upgrades the same connection to the Realtime WebSocket, half of them
with the two requests pipelined in one write.  Checks:
  - the requests were served by more than one worker, all of them known;
  - clients accepted by different workers (handed to worker 0, relayed over
    TLS) join one channel and see each other's presence and broadcasts;
  - heartbeats and the close handshake work on handed-over connections.
Prints "ok - ..." / "FAIL - ..." lines; exits 1 on a failure.
"""
import base64
import json
import os
import socket
import ssl
import struct
import sys
import time

host, port = sys.argv[1], int(sys.argv[2])
worker_pids = {int(p) for p in sys.argv[3].split(',') if p}
worker0 = int(sys.argv[4])
ca = sys.argv[5] if len(sys.argv) > 5 else None
NCONN = int(os.environ.get('NCONN', '16'))
failed = False


def check(name, cond, detail=''):
    global failed
    if cond:
        print(f'ok   - {name}')
    else:
        failed = True
        print(f'FAIL - {name}' + (f': {detail}' if detail else ''))


class Conn:
    def __init__(self, idx):
        self.idx = idx
        s = socket.create_connection((host, port), timeout=10)
        if ca:
            ctx = ssl.create_default_context(cafile=ca)
            ctx.check_hostname = False
            s = ctx.wrap_socket(s)
        self.s = s
        self.buf = b''
        self.msgs = []
        self.pid = None
        self.ref = 0

    def fill(self, timeout=10):
        self.s.settimeout(timeout)
        data = self.s.recv(65536)
        if not data:
            raise EOFError('connection closed')
        self.buf += data

    def http_response(self):
        while b'\r\n\r\n' not in self.buf:
            self.fill()
        head, rest = self.buf.split(b'\r\n\r\n', 1)
        lines = head.decode('latin-1').split('\r\n')
        status = int(lines[0].split()[1])
        hdrs = {}
        for line in lines[1:]:
            k, _, v = line.partition(':')
            hdrs[k.strip().lower()] = v.strip()
        n = int(hdrs.get('content-length', '0'))
        while len(rest) < n:
            self.fill()
            rest = self.buf.split(b'\r\n\r\n', 1)[1]
        self.buf = rest[n:]
        return status, hdrs, rest[:n]

    # ---- WebSocket ----
    def send_frame(self, opcode, payload):
        mask = os.urandom(4)
        n = len(payload)
        if n < 126:
            hdr = struct.pack('!BB', 0x80 | opcode, 0x80 | n)
        elif n < 65536:
            hdr = struct.pack('!BBH', 0x80 | opcode, 0x80 | 126, n)
        else:
            hdr = struct.pack('!BBQ', 0x80 | opcode, 0x80 | 127, n)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.s.sendall(hdr + mask + masked)

    def send(self, topic, event, payload):
        self.ref += 1
        msg = {'topic': topic, 'event': event, 'payload': payload, 'ref': str(self.ref)}
        if event == 'phx_join':
            msg['join_ref'] = str(self.ref)
        self.send_frame(1, json.dumps(msg).encode())
        return str(self.ref)

    def read_frame(self, timeout):
        deadline = time.time() + timeout
        while True:
            if len(self.buf) >= 2:
                b0, b1 = self.buf[0], self.buf[1]
                n = b1 & 0x7f
                off = 2
                if n == 126 and len(self.buf) >= 4:
                    n = struct.unpack('!H', self.buf[2:4])[0]
                    off = 4
                elif n == 127 and len(self.buf) >= 10:
                    n = struct.unpack('!Q', self.buf[2:10])[0]
                    off = 10
                if (b1 & 0x7f) < 126 or off > 2:
                    if len(self.buf) >= off + n:
                        payload = self.buf[off:off + n]
                        self.buf = self.buf[off + n:]
                        return b0 & 0x0f, payload
            left = deadline - time.time()
            if left <= 0:
                raise TimeoutError('no frame')
            self.fill(left)

    def wait(self, pred, timeout=10):
        """Read messages until pred(msg) holds for one (kept in self.msgs)."""
        for m in self.msgs:
            if pred(m):
                return m
        deadline = time.time() + timeout
        while True:
            left = deadline - time.time()
            if left <= 0:
                return None
            try:
                op, payload = self.read_frame(left)
            except (TimeoutError, socket.timeout):
                return None
            if op == 1:
                m = json.loads(payload)
                self.msgs.append(m)
                if pred(m):
                    return m
            elif op == 8:
                self.msgs.append({'event': '__close__', 'payload': payload})
                return None


WHOAMI = (f'POST /rest/v1/rpc/workers_whoami HTTP/1.1\r\nHost: {host}\r\n'
          'Content-Type: application/json\r\nContent-Length: 2\r\n\r\n{}').encode()


def upgrade_req():
    key = base64.b64encode(os.urandom(16)).decode()
    return (f'GET /realtime/v1/websocket?vsn=1.0.0 HTTP/1.1\r\nHost: {host}\r\n'
            'Upgrade: websocket\r\nConnection: Upgrade\r\n'
            f'Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n').encode()


# ---- connections: one request, then the WebSocket upgrade ----
conns = []
for i in range(NCONN):
    c = Conn(i)
    if i % 2 == 0:
        c.s.sendall(WHOAMI + upgrade_req())		# pipelined
    else:
        c.s.sendall(WHOAMI)
    st, _, body = c.http_response()
    if st == 200:
        c.pid = json.loads(body)['pid']
    if i % 2 == 1:
        c.s.sendall(upgrade_req())
    st2, hdrs, _ = c.http_response()
    if st2 != 101:
        check(f'connection {i}: upgrade', False, f'status {st2}')
        continue
    conns.append(c)

pids = {c.pid for c in conns}
check(f'all {NCONN} connections upgraded', len(conns) == NCONN, f'{len(conns)}')
check('requests served by known workers', pids <= worker_pids, f'{pids} vs {worker_pids}')
if len(worker_pids) > 1:
    check(f'requests served by more than one worker ({len(pids)} of {len(worker_pids)})',
          len(pids) > 1, f'{pids}')
    check('some connections accepted by a worker other than worker 0',
          any(c.pid != worker0 for c in conns))
by_pid = {}
for c in conns:
    by_pid.setdefault(c.pid, []).append(c.idx)
print('#   connections per worker pid:', {p: len(v) for p, v in by_pid.items()})

topic = f'realtime:workers-{os.getpid()}'

# ---- join one channel from every connection ----
joined = 0
for c in conns:
    ref = c.send(topic, 'phx_join', {
        'config': {'broadcast': {'self': False, 'ack': True},
                   'presence': {'key': f'k{c.idx}'}, 'private': False}})
    r = c.wait(lambda m, ref=ref: m.get('event') == 'phx_reply' and m.get('ref') == ref)
    if r and r['payload'].get('status') == 'ok':
        joined += 1
check('every connection joined the channel', joined == len(conns), f'{joined}')

# ---- presence: everybody tracks, everybody sees everybody ----
for c in conns:
    c.send(topic, 'presence', {'type': 'presence', 'event': 'track', 'payload': {'n': c.idx}})
want = {f'k{c.idx}' for c in conns}


def seen_keys(c):
    keys = set()
    for m in c.msgs:
        if m.get('event') == 'presence_state':
            keys |= set(m['payload'].keys())
        elif m.get('event') == 'presence_diff':
            keys |= set(m['payload'].get('joins', {}).keys())
    return keys


bad = []
for c in conns:
    c.wait(lambda m, c=c: want - {f'k{c.idx}'} <= seen_keys(c), timeout=10)
    if not (want - {f'k{c.idx}'} <= seen_keys(c)):
        bad.append(c.idx)
check('presence of every client reaches every other client', not bad,
      f'missing at {bad}')

# ---- broadcasts: from worker 0's own client and from a handed-over one ----
senders = []
own = [c for c in conns if c.pid == worker0]
other = [c for c in conns if c.pid != worker0]
if own:
    senders.append(own[0])
if other:
    senders.append(other[-1])
for snd in senders:
    tag = f'from-{snd.idx}'
    ref = snd.send(topic, 'broadcast', {'type': 'broadcast', 'event': 'note', 'payload': {'tag': tag}})
    ack = snd.wait(lambda m, ref=ref: m.get('event') == 'phx_reply' and m.get('ref') == ref)
    missing = []
    for c in conns:
        if c is snd:
            continue
        m = c.wait(lambda m: m.get('event') == 'broadcast' and
                   m['payload'].get('payload', {}).get('tag') == tag)
        if m is None:
            missing.append(c.idx)
    where = 'worker 0' if snd.pid == worker0 else 'another worker'
    check(f'broadcast from a client accepted by {where} reaches all others',
          ack is not None and not missing, f'ack={ack is not None} missing={missing}')

# ---- heartbeat and close on a handed-over connection ----
closed = set()
if other:
    c = other[0]
    ref = c.send('phoenix', 'heartbeat', {})
    r = c.wait(lambda m: m.get('event') == 'phx_reply' and m.get('ref') == ref)
    check('heartbeat on a handed-over connection', r is not None)
    c.send_frame(8, struct.pack('!H', 1000))
    m = c.wait(lambda m: False, timeout=5)
    check('close handshake on a handed-over connection',
          any(x.get('event') == '__close__' for x in c.msgs))
    closed.add(c.idx)

# a client leaving is seen by the others (presence leave)
live = [c for c in conns if c.idx not in closed]
if len(live) > 2:
    gone = live[1]
    gone.s.close()
    w = live[0]
    m = w.wait(lambda m: m.get('event') == 'presence_diff' and
               f'k{gone.idx}' in m['payload'].get('leaves', {}), timeout=10)
    check('a disconnecting client leaves the presence of the others', m is not None)

for c in conns:
    try:
        c.s.close()
    except OSError:
        pass
sys.exit(1 if failed else 0)
