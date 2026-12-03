#!/usr/bin/env python3
"""HTTP/1.1 keep-alive and pipelining checks for pg_restapi (raw sockets).

    test_keepalive_http.py <phase> <host> <port> [ca-file]

Driven by test_keepalive_http.sh, which sets the server up for each phase:
  basic      default settings (keepalive_timeout 15 s)
  requests3  pg_restapi.keepalive_requests = 3
  timeout2   pg_restapi.keepalive_timeout = 2
  off        pg_restapi.keepalive_timeout = 0
  evict      pg_restapi.max_connections = 8
  slow       pg_restapi.request_timeout = 2 (slow and stalled clients)
With a CA file the connections use TLS (pg_restapi.ssl = on).
Prints "ok - ..." / "FAIL - ..." lines; exits 1 on a failure.
"""
import json
import socket
import ssl
import sys
import time

phase, host, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
ca = sys.argv[4] if len(sys.argv) > 4 else None
failed = False


def check(name, cond, detail=''):
    global failed
    if cond:
        print(f'ok   - {name}')
    else:
        failed = True
        print(f'FAIL - {name}' + (f': {detail}' if detail else ''))


def connect():
    s = socket.create_connection((host, port), timeout=10)
    if ca:
        ctx = ssl.create_default_context(cafile=ca)
        ctx.check_hostname = False
        s = ctx.wrap_socket(s, server_hostname=host)
    return s


class Conn:
    def __init__(self):
        self.s = connect()
        self.buf = b''

    def send(self, data):
        self.s.sendall(data)

    def _fill(self):
        d = self.s.recv(65536)
        if not d:
            raise EOFError
        self.buf += d

    def response(self, head=False):
        """(status, headers dict with lower-case names, body)"""
        while b'\r\n\r\n' not in self.buf:
            self._fill()
        hdr, self.buf = self.buf.split(b'\r\n\r\n', 1)
        lines = hdr.decode('latin-1').split('\r\n')
        status = int(lines[0].split()[1])
        headers = {}
        for line in lines[1:]:
            k, v = line.split(':', 1)
            headers[k.strip().lower()] = v.strip()
        n = 0 if head else int(headers.get('content-length', '0'))
        while len(self.buf) < n:
            self._fill()
        body, self.buf = self.buf[:n], self.buf[n:]
        return status, headers, body

    def closed(self, wait=5.0):
        """True if the server closes the connection (EOF) within wait seconds."""
        self.s.settimeout(wait)
        try:
            while True:
                d = self.s.recv(65536)
                if not d:
                    return True
                self.buf += d
        except (socket.timeout, TimeoutError):
            return False
        except (ConnectionResetError, ssl.SSLError, OSError):
            return True

    def close(self):
        try:
            self.s.close()
        except OSError:
            pass


def get(path, extra=''):
    return (f'GET {path} HTTP/1.1\r\nHost: {host}\r\n{extra}\r\n').encode()


def post(path, body, extra=''):
    b = body.encode()
    return (f'POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n'
            f'Content-Length: {len(b)}\r\n{extra}\r\n').encode() + b


def post_chunked(path, body):
    b = body.encode()
    mid = len(b) // 2
    chunks = b''.join(f'{len(c):x}\r\n'.encode() + c + b'\r\n' for c in (b[:mid], b[mid:]) if c)
    return (f'POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n'
            f'Transfer-Encoding: chunked\r\n\r\n').encode() + chunks + b'0\r\n\r\n'


ITEMS = '/rest/v1/kv_items?select=id&order=id'
ECHO = '/rest/v1/rpc/kv_echo'

if phase == 'basic':
    c = Conn()
    for i in range(3):
        c.send(get(ITEMS))
        st, h, b = c.response()
        check(f'request {i + 1} on one connection', st == 200 and json.loads(b) == [{'id': 1}, {'id': 2}],
              f'{st} {b[:80]!r}')
        check(f'response {i + 1} keeps the connection', h.get('connection') == 'keep-alive'
              and h.get('keep-alive') == 'timeout=15', str(h.get('connection')))
    c.close()

    # pipelining: five requests in one write, answered in order
    c = Conn()
    big = json.dumps({'pad': 'x' * 200000})
    c.send(get(ITEMS) + post(ECHO, '{"n": 2}') + post_chunked(ECHO, '{"n": 3, "s": "chunked"}')
           + (f'HEAD {ITEMS} HTTP/1.1\r\nHost: {host}\r\n\r\n').encode() + post(ECHO, big) + get(ITEMS))
    r = [c.response(), c.response(), c.response(), c.response(head=True), c.response(), c.response()]
    check('pipelined GET', r[0][0] == 200 and json.loads(r[0][2])[0]['id'] == 1, repr(r[0][:2]))
    check('pipelined POST (Content-Length)', r[1][0] == 200 and json.loads(r[1][2]) == {'n': 2}, repr(r[1][2][:80]))
    check('pipelined POST (chunked)', r[2][0] == 200 and json.loads(r[2][2]) == {'n': 3, 's': 'chunked'},
          repr(r[2][2][:80]))
    check('pipelined HEAD (no body)', r[3][0] == 200 and r[3][2] == b'' and 'content-range' in r[3][1],
          repr(r[3][:2]))
    check('pipelined large POST', r[4][0] == 200 and len(json.loads(r[4][2])['pad']) == 200000, str(r[4][0]))
    check('pipelined GET after the large POST', r[5][0] == 200, str(r[5][0]))
    check('nothing extra was sent', c.buf == b'', repr(c.buf[:80]))
    c.close()

    # Expect: 100-continue on a second request
    c = Conn()
    c.send(get(ITEMS))
    c.response()
    body = '{"n": 100}'
    c.send((f'POST {ECHO} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n'
            f'Content-Length: {len(body)}\r\nExpect: 100-continue\r\n\r\n').encode())
    st, _, _ = c.response()
    check('100 Continue on a reused connection', st == 100, str(st))
    c.send(body.encode())
    st, _, b = c.response()
    check('body after 100 Continue', st == 200 and json.loads(b) == {'n': 100}, f'{st} {b[:80]!r}')
    c.close()

    # Connection: close
    c = Conn()
    c.send(get(ITEMS, 'Connection: close\r\n'))
    st, h, _ = c.response()
    check('Connection: close is honoured', st == 200 and h.get('connection') == 'close', str(h.get('connection')))
    check('... and the server closes', c.closed())
    c.close()
    c = Conn()
    c.send(get(ITEMS, 'Connection: keep-alive, close\r\n'))
    st, h, _ = c.response()
    check('close wins in a Connection list', h.get('connection') == 'close' and c.closed(), str(h.get('connection')))
    c.close()

    # HTTP/1.0
    c = Conn()
    c.send((f'GET {ITEMS} HTTP/1.0\r\nHost: {host}\r\n\r\n').encode())
    st, h, _ = c.response()
    check('HTTP/1.0 closes by default', st == 200 and h.get('connection') == 'close' and c.closed(),
          str(h.get('connection')))
    c.close()
    c = Conn()
    c.send((f'GET {ITEMS} HTTP/1.0\r\nHost: {host}\r\nConnection: Keep-Alive\r\n\r\n').encode())
    st, h, _ = c.response()
    check('HTTP/1.0 with Connection: keep-alive persists', h.get('connection') == 'keep-alive', str(h))
    c.send((f'GET {ITEMS} HTTP/1.0\r\nHost: {host}\r\n\r\n').encode())
    st, h, _ = c.response()
    check('... second HTTP/1.0 request', st == 200 and h.get('connection') == 'close' and c.closed(), str(st))
    c.close()

    # errors close the connection
    c = Conn()
    c.send(get(ITEMS))
    c.response()
    c.send(b'BROKEN\r\n\r\n')
    st, h, _ = c.response()
    check('malformed request after a good one: 400 and close', st == 400 and h.get('connection') == 'close'
          and c.closed(), str(st))
    c.close()
    c = Conn()
    c.send((f'POST {ECHO} HTTP/1.1\r\nHost: {host}\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n'
            '0\r\n\r\n').encode())
    st, h, _ = c.response()
    check('ambiguous framing: 400 and close', st == 400 and h.get('connection') == 'close' and c.closed(), str(st))
    c.close()

    # header lines that a proxy might read differently: 400 and close
    for name, raw in [('space before the colon', b'GET /rest/v1/kv_items HTTP/1.1\r\nHost: x\r\nContent-Length : 5\r\n\r\n'),
                      ('bare CR in a header', b'GET /rest/v1/kv_items HTTP/1.1\r\nHost: x\rX-A: 1\r\n\r\n'),
                      ('bare LF line end', b'GET /rest/v1/kv_items HTTP/1.1\r\nHost: x\nX-A: 1\r\n\r\n'),
                      ('line without a colon', b'GET /rest/v1/kv_items HTTP/1.1\r\nHost: x\r\nbogus\r\n\r\n'),
                      ('folded header line', b'GET /rest/v1/kv_items HTTP/1.1\r\nHost: x\r\nX-A: 1\r\n  2\r\n\r\n')]:
        c = Conn()
        c.send(get(ITEMS))
        c.response()
        c.send(raw)
        st, h, _ = c.response()
        check(f'{name}: 400 and close', st == 400 and h.get('connection') == 'close' and c.closed(), str(st))
        c.close()

    # an API error response keeps the connection
    c = Conn()
    c.send(get('/rest/v1/no_such_table'))
    st, h, _ = c.response()
    c.send(get(ITEMS))
    st2, _, _ = c.response()
    check('a 404 keeps the connection', st == 404 and h.get('connection') == 'keep-alive' and st2 == 200,
          f'{st} {st2}')
    c.close()

    # a connection that was opened but never used is closed after the timeout too
    c = Conn()
    check('an idle connection stays open within the timeout', not c.closed(1.0))
    c.close()

elif phase == 'requests3':
    c = Conn()
    conns = []
    for i in range(3):
        c.send(get(ITEMS))
        st, h, _ = c.response()
        conns.append(h.get('connection'))
    check('keepalive_requests = 3: the third response closes', conns == ['keep-alive', 'keep-alive', 'close'],
          str(conns))
    check('... and the server closes', c.closed())
    c.close()

elif phase == 'timeout2':
    c = Conn()
    c.send(get(ITEMS))
    st, h, _ = c.response()
    check('keepalive_timeout = 2 is announced', h.get('keep-alive') == 'timeout=2', str(h.get('keep-alive')))
    time.sleep(1.0)
    c.send(get(ITEMS))
    st, _, _ = c.response()
    check('reused within the timeout', st == 200, str(st))
    t0 = time.time()
    check('idle connection closed after the timeout', c.closed(6.0))
    el = time.time() - t0
    check('... after about 2 s', 1.5 <= el <= 4.0, f'{el:.2f} s')
    c.close()
    c = Conn()
    t0 = time.time()
    check('unused connection closed after the timeout', c.closed(6.0) and time.time() - t0 <= 4.0)
    c.close()

elif phase == 'off':
    c = Conn()
    c.send(get(ITEMS))
    st, h, _ = c.response()
    check('keepalive_timeout = 0: Connection: close', st == 200 and h.get('connection') == 'close'
          and 'keep-alive' not in h, str(h.get('connection')))
    check('... and the server closes', c.closed())
    c.close()

elif phase == 'evict':
    idle = []
    for i in range(8):
        c = Conn()
        c.send(get(ITEMS))
        c.response()
        idle.append(c)
        time.sleep(0.05)
    n = Conn()
    n.send(get(ITEMS))
    st, _, _ = n.response()
    check('a new connection is served when all slots are taken by idle ones', st == 200, str(st))
    check('the longest-idle connection was closed for it', idle[0].closed(2.0))
    check('the others stay open', not idle[7].closed(0.5))
    idle[7].send(get(ITEMS))
    check('... and still work', idle[7].response()[0] == 200)
    for c in idle + [n]:
        c.close()

elif phase == 'slow':
    # headers trickling in: closed about 2 s after the first byte
    c = Conn()
    t0 = time.time()
    c.send(b'GET / HTTP/1.1\r\n')
    closed = False
    for i in range(12):
        time.sleep(0.5)
        try:
            c.send(b'X-Pad: 1\r\n')
        except OSError:
            closed = True
            break
    closed = closed or c.closed(2.0)
    el = time.time() - t0
    check('headers sent too slowly: connection closed', closed and el <= 5.0, f'{el:.2f} s')
    c.close()

    # body that stops arriving
    c = Conn()
    t0 = time.time()
    c.send((f'POST {ECHO} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n'
            f'Content-Length: 100\r\n\r\n{{"a": ').encode())
    check('stalled body: connection closed', c.closed(6.0) and time.time() - t0 <= 4.5,
          f'{time.time() - t0:.2f} s')
    c.close()

    # a body sent slowly but steadily is still received
    c = Conn()
    body = b'{"n": 1, "pad": "' + b'y' * 40 + b'"}'
    c.send((f'POST {ECHO} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n'
            f'Content-Length: {len(body)}\r\n\r\n').encode())
    for i in range(0, len(body), 12):
        time.sleep(0.6)
        c.send(body[i:i + 12])
    st, _, b = c.response()
    check('slow but steady body is served', st == 200 and json.loads(b)['n'] == 1, f'{st} {b[:60]!r}')
    c.close()

    # many tiny chunks are scanned in linear time: the worker stays responsive
    chunks = b'1\r\n \r\n' * 150000
    payload = b'{"n": 5}'
    c = Conn()
    c.send((f'POST {ECHO} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\n'
            f'Transfer-Encoding: chunked\r\n\r\n').encode())
    t0 = time.time()
    for i in range(0, len(chunks), 1400):
        c.send(chunks[i:i + 1400])
    c.send(f'{len(payload):x}\r\n'.encode() + payload + b'\r\n0\r\n\r\n')
    st, _, b = c.response()
    el = time.time() - t0
    check('150000 one-byte chunks', st in (200, 413), f'{st} {b[:80]!r}')
    check('... handled quickly', el < 10.0, f'{el:.2f} s')
    c.close()
    probe = Conn()
    probe.send(get(ITEMS))
    check('server still answers', probe.response()[0] == 200)
    probe.close()

else:
    sys.exit(f'unknown phase {phase}')

sys.exit(1 if failed else 0)
