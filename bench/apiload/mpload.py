#!/usr/bin/env python3
"""Cross-check for loadgen.py: a multi-process, blocking-socket client.

    mpload.py --port P --apikey KEY [--concurrency 4,16,64] [--keepalive on|off|both]
              [--duration 5]

Each connection is its own process doing GET /rest/v1/items?id=eq.<n>
(the rest_read scenario) in a closed loop, so the client is not limited
to one CPU and one event loop as loadgen.py is.  Prints one line per point.
"""
import argparse
import multiprocessing as mp
import socket
import time


def read_response(s, buf):
    while b'\r\n\r\n' not in buf:
        d = s.recv(65536)
        if not d:
            raise EOFError
        buf += d
    head, rest = buf.split(b'\r\n\r\n', 1)
    n = 0
    for line in head.split(b'\r\n'):
        if line.lower().startswith(b'content-length:'):
            n = int(line.split(b':')[1])
    while len(rest) < n:
        d = s.recv(65536)
        if not d:
            raise EOFError
        rest += d
    return rest[n:]


def client(port, apikey, keepalive, duration, q):
    end = time.time() + duration
    count, i, s, buf = 0, 1, None, b''
    while time.time() < end:
        if s is None:
            s, buf = socket.create_connection(('127.0.0.1', port)), b''
        req = (f'GET /rest/v1/items?id=eq.{i % 100000 + 1}&select=id,name,price,category HTTP/1.1\r\n'
               f'Host: 127.0.0.1\r\napikey: {apikey}\r\n'
               f'Connection: {"keep-alive" if keepalive else "close"}\r\n\r\n').encode()
        i += 7919
        try:
            s.sendall(req)
            buf = read_response(s, buf)
            count += 1
        except (EOFError, OSError):		# closed after keepalive_requests
            s.close()
            s = None
            continue
        if not keepalive:
            s.close()
            s = None
    q.put(count)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--port', type=int, required=True)
    ap.add_argument('--apikey', required=True)
    ap.add_argument('--concurrency', default='4,16,64')
    ap.add_argument('--keepalive', choices=['on', 'off', 'both'], default='both')
    ap.add_argument('--duration', type=float, default=5)
    a = ap.parse_args()
    for ka in {'on': [True], 'off': [False], 'both': [True, False]}[a.keepalive]:
        for c in [int(x) for x in a.concurrency.split(',')]:
            q = mp.Queue()
            ps = [mp.Process(target=client, args=(a.port, a.apikey, ka, a.duration, q)) for _ in range(c)]
            for p in ps:
                p.start()
            total = sum(q.get() for _ in ps)
            for p in ps:
                p.join()
            print(f"rest_read ka={'on' if ka else 'off'} c={c}: {total / a.duration:,.0f} req/s", flush=True)
            time.sleep(1)


if __name__ == '__main__':
    main()
