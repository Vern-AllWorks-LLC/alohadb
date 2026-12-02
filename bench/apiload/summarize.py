#!/usr/bin/env python3
"""Markdown tables from loadgen.py output: summarize.py apiload.json [more.json ...]"""
import json
import sys

d = json.load(open(sys.argv[1]))
pts = [p for f in sys.argv[1:] for p in json.load(open(f))['points']]
print(f"Duration per point: {d['duration_s']} s after {d['warmup_s']} s warm-up · client and server "
      f"on the same {d['machine']} machine · latency = send to last byte\n")
for scen in dict.fromkeys(p['scenario'] for p in pts):
    print(f'**{scen}**\n')
    print('| keep-alive | conc. | req/s | p50 ms | p95 ms | p99 ms | errors | server CPU (cores) | client CPU (cores) |')
    print('|---|---:|---:|---:|---:|---:|---:|---:|---:|')
    for p in pts:
        if p['scenario'] != scen:
            continue
        err = p['errors']
        if err:
            bad = {k: v for k, v in p['statuses'].items() if int(k) >= 400}
            err = f"{err} {bad}" if bad else err
        rps = f"{p['rps']:,.0f}" if p['rps'] >= 10 else f"{p['rps']:.1f}"
        print(f"| {'on' if p['keepalive'] else 'off'} | {p['concurrency']} | {rps} | {p['p50_ms']} | "
              f"{p['p95_ms']} | {p['p99_ms']} | {err} | {p['server_cpu_cores']} | {p['client_cpu_cores']} |")
    print()
rss = max((p['server_max_rss_mb'] or 0) for p in pts)
print(f'Largest server process RSS seen: {rss} MB.')
