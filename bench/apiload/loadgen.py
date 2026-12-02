#!/usr/bin/env python3
"""Closed-loop HTTP/1.1 load generator for the pg_restapi server (stdlib only).

  loadgen.py --url http://127.0.0.1:8432 --keys keys.json
             [--scenarios rest_read,rest_list,rest_write,rpc,rest_rpc,auth_signin]
             [--concurrency 1,4,16,64] [--duration 4] [--keepalive both|on|off]
             [--signin-concurrency 1,4,16] [--settle 1] [--server-pid PID]
             [--out results.json]

Each of C connections (asyncio tasks) sends a request, reads the whole
response and immediately sends the next one.  After a short warm-up, the
responses completed during the next --duration seconds are counted.  With keep-alive the connection is reused; without it every
request opens a new TCP connection and sends `Connection: close`.

Reported per (scenario, keep-alive, concurrency): requests/s, latency
p50/p95/p99/max (ms, send to last byte), error count and HTTP statuses, the
server's CPU use (cores: CPU seconds of the postmaster and all its children
per wall second, from /proc) and the load generator's own CPU use.

keys.json (written by run.sh) holds the anon key, a user access token, an API
key and the sign-in credentials of the test users.
"""
import argparse
import asyncio
import json
import os
import random
import resource
import sys
import time
from urllib.parse import urlsplit

CLK = os.sysconf('SC_CLK_TCK')


# --------------------------------------------------------------------------
# requests per scenario: (method, path, headers, body)
# --------------------------------------------------------------------------

def make_scenarios(k, nitems):
    anon = {'apikey': k['anon']}
    user = {'apikey': k['anon'], 'Authorization': 'Bearer ' + k['user_token']}
    users = k['users']

    def rest_read():
        return ('GET', f'/rest/v1/items?id=eq.{random.randint(1, nitems)}&select=id,name,price,category',
                anon, None)

    def rest_list():
        return ('GET', f'/rest/v1/items?select=id,name,price&category=eq.c{random.randint(0, 99)}'
                       f'&order=price.desc&limit=20', anon, None)

    def rest_write():
        body = json.dumps({'kind': 'click', 'payload': {'item': random.randint(1, nitems)}})
        return ('POST', '/rest/v1/events', {**user, 'Content-Type': 'application/json',
                                             'Prefer': 'return=minimal'}, body)

    def rpc():      # function-call API with an API key
        body = json.dumps({'item_id': random.randint(1, nitems)})
        return ('POST', '/rpc/bench_lookup', {'Authorization': 'Bearer ' + k['api_key'],
                                              'Content-Type': 'application/json'}, body)

    def rest_rpc():  # the same function through /rest/v1/rpc
        body = json.dumps({'item_id': random.randint(1, nitems)})
        return ('POST', '/rest/v1/rpc/bench_lookup', {**anon, 'Content-Type': 'application/json'}, body)

    def auth_signin():
        u = random.choice(users)
        body = json.dumps({'email': u['email'], 'password': u['password']})
        return ('POST', '/auth/v1/token?grant_type=password', {**anon, 'Content-Type': 'application/json'}, body)

    return {f.__name__: f for f in (rest_read, rest_list, rest_write, rpc, rest_rpc, auth_signin)}


# --------------------------------------------------------------------------
# minimal HTTP/1.1 client
# --------------------------------------------------------------------------

def build(host, method, path, headers, body, keepalive):
    b = body.encode() if body is not None else b''
    lines = [f'{method} {path} HTTP/1.1', f'Host: {host}',
             'Connection: ' + ('keep-alive' if keepalive else 'close')]
    lines += [f'{k}: {v}' for k, v in headers.items()]
    if body is not None:
        lines.append(f'Content-Length: {len(b)}')
    return ('\r\n'.join(lines) + '\r\n\r\n').encode() + b


async def read_response(reader):
    head = await reader.readuntil(b'\r\n\r\n')
    lines = head.decode('latin-1').split('\r\n')
    status = int(lines[0].split(' ', 2)[1])
    hdrs = {}
    for ln in lines[1:]:
        if ':' in ln:
            a, b = ln.split(':', 1)
            hdrs[a.strip().lower()] = b.strip()
    if 'content-length' in hdrs:
        await reader.readexactly(int(hdrs['content-length']))
    elif hdrs.get('transfer-encoding', '').lower() == 'chunked':
        while True:
            size = int((await reader.readuntil(b'\r\n')).split(b';')[0], 16)
            await reader.readexactly(size + 2)
            if size == 0:
                break
    elif hdrs.get('connection', '').lower() == 'close':
        await reader.read()
    return status, hdrs.get('connection', '').lower() == 'close'


async def worker(u, gen, keepalive, window, lat, statuses, errors):
    """Send requests back to back until cancelled; record those that complete
    inside window = (start, end)."""
    host, port = u.hostname, u.port or 80
    reader = writer = None
    try:
        while True:
            method, path, headers, body = gen()
            req = build(f'{host}:{port}', method, path, headers, body, keepalive)
            t0 = time.perf_counter()
            try:
                if writer is None:
                    reader, writer = await asyncio.open_connection(host, port)
                writer.write(req)
                await writer.drain()
                status, closed = await read_response(reader)
                t1 = time.perf_counter()
                if not keepalive or closed:
                    writer.close()
                    reader = writer = None
            except (OSError, asyncio.IncompleteReadError, ValueError, IndexError):
                if writer is not None:
                    writer.close()
                reader = writer = None
                if window[0] <= time.perf_counter() <= window[1]:
                    errors[0] += 1
                await asyncio.sleep(0.01)
                continue
            if window[0] <= t1 <= window[1]:
                lat.append((t1 - t0) * 1000)
                statuses[status] = statuses.get(status, 0) + 1
    finally:
        if writer is not None:
            writer.close()


# --------------------------------------------------------------------------
# resource usage of the server process tree
# --------------------------------------------------------------------------

def tree_cpu(root):
    """CPU seconds (user+sys) of root and its descendants, and the largest RSS."""
    if not root:
        return 0.0, 0
    children, stats = {}, {}
    for d in os.listdir('/proc'):
        if not d.isdigit():
            continue
        try:
            with open(f'/proc/{d}/stat') as f:
                st = f.read()
        except OSError:
            continue
        fields = st[st.rindex(')') + 2:].split()
        pid, ppid = int(d), int(fields[1])
        children.setdefault(ppid, []).append(pid)
        stats[pid] = (int(fields[11]) + int(fields[12]), int(fields[21]) * os.sysconf('SC_PAGE_SIZE'))
    total, rss, todo = 0, 0, [root]
    while todo:
        p = todo.pop()
        if p in stats:
            total += stats[p][0]
            rss = max(rss, stats[p][1])
        todo += children.get(p, [])
    return total / CLK, rss


def pct(xs, p):
    if not xs:
        return None
    return xs[min(len(xs) - 1, int(p / 100 * len(xs)))]


async def run_point(u, gen, conc, keepalive, duration, warmup, server_pid):
    """Closed-loop load for warmup + duration seconds.  Throughput counts the
    responses completed during the measurement window; requests still in
    flight at its end are abandoned (their connections are closed)."""
    lat, statuses, errors = [], {}, [0]
    start = time.perf_counter()
    window = (start + warmup, start + warmup + duration)
    tasks = [asyncio.create_task(worker(u, gen, keepalive, window, lat, statuses, errors))
             for _ in range(conc)]
    await asyncio.sleep(warmup)
    s0, c0 = tree_cpu(server_pid), resource.getrusage(resource.RUSAGE_SELF)
    w0 = time.perf_counter()
    await asyncio.sleep(max(0.0, window[1] - w0))
    w1 = time.perf_counter()
    s1, c1 = tree_cpu(server_pid), resource.getrusage(resource.RUSAGE_SELF)
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    wall = w1 - w0
    lat.sort()
    ok = sum(v for s, v in statuses.items() if s < 400)
    return {
        'concurrency': conc, 'keepalive': keepalive, 'requests': len(lat), 'ok': ok,
        'errors': errors[0] + len(lat) - ok, 'statuses': {str(k): v for k, v in sorted(statuses.items())},
        'rps': round(len(lat) / duration, 1),
        'p50_ms': round(pct(lat, 50), 2) if lat else None, 'p95_ms': round(pct(lat, 95), 2) if lat else None,
        'p99_ms': round(pct(lat, 99), 2) if lat else None, 'max_ms': round(lat[-1], 2) if lat else None,
        'server_cpu_cores': round((s1[0] - s0[0]) / wall, 2) if server_pid else None,
        'server_max_rss_mb': round(s1[1] / 1048576, 1) if server_pid else None,
        'client_cpu_cores': round((c1.ru_utime + c1.ru_stime - c0.ru_utime - c0.ru_stime) / wall, 2),
    }


async def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--url', default='http://127.0.0.1:8432')
    ap.add_argument('--keys', required=True)
    ap.add_argument('--scenarios', default='rest_read,rest_list,rest_write,rpc,rest_rpc,auth_signin')
    ap.add_argument('--concurrency', default='1,4,16,64')
    ap.add_argument('--signin-concurrency', default='1,4,16',
                    help='concurrency levels for auth_signin (bcrypt-bound, so higher levels only queue)')
    ap.add_argument('--duration', type=float, default=4.0)
    ap.add_argument('--warmup', type=float, default=0.5)
    ap.add_argument('--settle', type=float, default=1.0,
                    help='pause after each point, so requests abandoned at its end do not spill into the next')
    ap.add_argument('--keepalive', choices=['both', 'on', 'off'], default='both')
    ap.add_argument('--nitems', type=int, default=100000)
    ap.add_argument('--server-pid', type=int, default=0, help='postmaster pid (for CPU/RSS sampling)')
    ap.add_argument('--out')
    args = ap.parse_args()

    keys = json.load(open(args.keys))
    scen = make_scenarios(keys, args.nitems)
    u = urlsplit(args.url)
    kas = {'both': [True, False], 'on': [True], 'off': [False]}[args.keepalive]
    points = []
    for name in args.scenarios.split(','):
        levels = args.concurrency
        if name == 'auth_signin':
            levels = args.signin_concurrency
        for ka in kas:
            for c in map(int, levels.split(',')):
                r = await run_point(u, scen[name], c, ka, args.duration, args.warmup, args.server_pid)
                r['scenario'] = name
                points.append(r)
                await asyncio.sleep(args.settle)
                print(f"{name:12s} ka={'on ' if ka else 'off'} c={c:<3d} {r['rps']:8.1f} req/s  "
                      f"p50={r['p50_ms']} p95={r['p95_ms']} p99={r['p99_ms']} ms  err={r['errors']} "
                      f"srv={r['server_cpu_cores']} cli={r['client_cpu_cores']} cores", file=sys.stderr)
    out = {'url': args.url, 'duration_s': args.duration, 'warmup_s': args.warmup,
           'machine': f"{os.cpu_count()} vCPU", 'points': points}
    if args.out:
        with open(args.out, 'w') as f:
            json.dump(out, f, indent=1)
    print(json.dumps(out))


if __name__ == '__main__':
    asyncio.run(main())
