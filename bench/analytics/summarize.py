#!/usr/bin/env python3
"""Markdown summary of run.sh results: summarize.py RESULTS_DIR"""
import json
import math
import os
import sys

d = sys.argv[1]
runs = {}
for eng in ('heap', 'columnar'):
    p = os.path.join(d, eng + '.json')
    if os.path.exists(p):
        runs[eng] = json.load(open(p))
if not runs:
    sys.exit('no results in ' + d)


def cold(r):
    return r[0] if r and r[0] is not None else None


def hot(r):
    xs = [x for x in r[1:] if x is not None]
    return min(xs) if xs else None


def gmean(xs):
    # geometric mean with the usual 10 ms floor, so tiny times do not dominate
    xs = [max(x, 0.01) for x in xs]
    return math.exp(sum(map(math.log, xs)) / len(xs)) if xs else float('nan')


def fmt(x):
    return '—' if x is None else f'{x:.3f}'


def mib(b):
    return f'{b / 1048576:,.0f} MiB'


engs = list(runs)
first = runs[engs[0]]
print(f"Rows: {first['rows']:,} · machine: {first['machine']} · {first['date']} · "
      f"primary key: {'yes' if first['primary_key'] else 'no'} · cold runs: {'yes' if first['cold_runs'] else 'no'}\n")
print('| | ' + ' | '.join(runs[e]['system'] for e in engs) + ' |')
print('|---|' + '---:|' * len(engs))
print('| Load (COPY), s | ' + ' | '.join(f"{runs[e]['load_time']:.1f}" for e in engs) + ' |')
print('| VACUUM ANALYZE, s | ' + ' | '.join(f"{runs[e]['vacuum_analyze_time']:.1f}" for e in engs) + ' |')
if all('loadavg_before' in runs[e] for e in engs):
    print('| Load average during the queries (1/5/15 min, start → end) | ' + ' | '.join(
        f"{runs[e]['loadavg_before']} → {runs[e]['loadavg_after']}" for e in engs) + ' |')
print('| Table size | ' + ' | '.join(mib(runs[e]['data_size']) for e in engs) + ' |')
for label, f in (('cold', cold), ('hot', hot)):
    vals = []
    for e in engs:
        ts = [f(r) for r in runs[e]['result']]
        ok = [t for t in ts if t is not None]
        vals.append(f"{sum(ok):.1f} s total, geomean {gmean(ok):.3f} s"
                    + (f", {len(ts) - len(ok)} failed" if len(ok) < len(ts) else ''))
    print(f'| 43 queries, {label} | ' + ' | '.join(vals) + ' |')
print()

hdr = '| Query | ' + ' | '.join(f'{e} cold | {e} hot' for e in engs)
if len(engs) == 2:
    hdr += ' | hot speed-up |'
print(hdr if hdr.endswith('|') else hdr + ' |')
print('|---:|' + '---:|' * (2 * len(engs) + (1 if len(engs) == 2 else 0)))
for i in range(len(first['result'])):
    cells = []
    for e in engs:
        r = runs[e]['result'][i]
        cells += [fmt(cold(r)), fmt(hot(r))]
    line = f'| Q{i + 1} | ' + ' | '.join(cells)
    if len(engs) == 2:
        a, b = hot(runs[engs[0]]['result'][i]), hot(runs[engs[1]]['result'][i])
        line += ' | ' + (f'{a / b:.1f}x' if a and b else '—')
    print(line + ' |')
print('\nTimes in seconds; hot = best of the runs after the first; '
      'speed-up = heap hot / columnar hot.')
