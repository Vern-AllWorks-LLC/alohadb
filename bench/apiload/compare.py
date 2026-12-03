#!/usr/bin/env python3
"""Side-by-side Markdown table of two or more loadgen.py runs.

    compare.py LABEL=run1.json LABEL=run2.json [...]

For every scenario, keep-alive setting and concurrency level present in
the first run: requests per second, p50 latency and server CPU of each run,
and the throughput of each later run relative to the first.
"""
import json
import sys

runs = []
for arg in sys.argv[1:]:
    label, _, path = arg.partition('=')
    d = json.load(open(path))
    runs.append((label, {(p['scenario'], p['keepalive'], p['concurrency']): p for p in d['points']}, d))

first = runs[0][2]
print(f"Duration per point: {first['duration_s']} s after {first['warmup_s']} s warm-up · client and "
      f"server on the same {first['machine']} machine · latency = send to last byte\n")
labels = [r[0] for r in runs]
for scen in dict.fromkeys(k[0] for k in runs[0][1]):
    print(f'**{scen}**\n')
    head = '| keep-alive | conc. | ' + ' | '.join(f'{lab} req/s | {lab} p50 ms | {lab} CPU' for lab in labels)
    head += ''.join(f' | {lab} / {labels[0]}' for lab in labels[1:]) + ' |'
    print(head)
    print('|---|---:|' + '---:|' * (3 * len(labels) + len(labels) - 1))
    for key, p0 in runs[0][1].items():
        if key[0] != scen:
            continue
        cells = []
        for _, pts, _ in runs:
            p = pts.get(key)
            if p is None:
                cells += ['', '', '']
                continue
            rps = f"{p['rps']:,.0f}" if p['rps'] >= 10 else f"{p['rps']:.1f}"
            err = f" ({p['errors']} err)" if p['errors'] else ''
            cells += [rps + err, str(p['p50_ms']), str(p['server_cpu_cores'])]
        for _, pts, _ in runs[1:]:
            p = pts.get(key)
            cells.append(f"{p['rps'] / p0['rps']:.2f}x" if p and p0['rps'] else '')
        print(f"| {'on' if key[1] else 'off'} | {key[2]} | " + ' | '.join(cells) + ' |')
    print()
