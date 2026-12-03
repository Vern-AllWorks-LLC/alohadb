#!/usr/bin/env python3
"""Markdown summary of run.sh results: summarize.py RESULTS_DIR"""
import json
import math
import os
import sys

d = sys.argv[1]
runs = {}
for eng in ('heap', 'columnar', 'parquet'):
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
print('| Load (COPY; parquet: COPY + write_parquet), s | ' + ' | '.join(
    f"{runs[e]['load_time']:.1f}" for e in engs) + ' |')
print('| VACUUM ANALYZE (parquet: ANALYZE), s | ' + ' | '.join(
    f"{runs[e]['vacuum_analyze_time']:.1f}" for e in engs) + ' |')
if all('loadavg_before' in runs[e] for e in engs):
    print('| Load average during the queries (1/5/15 min, start → end) | ' + ' | '.join(
        f"{runs[e]['loadavg_before']} → {runs[e]['loadavg_after']}" for e in engs) + ' |')
print('| Table size (parquet: file size) | ' + ' | '.join(mib(runs[e]['data_size']) for e in engs) + ' |')
for label, f in (('cold', cold), ('hot', hot)):
    vals = []
    for e in engs:
        ts = [f(r) for r in runs[e]['result']]
        ok = [t for t in ts if t is not None]
        vals.append(f"{sum(ok):.1f} s total, geomean {gmean(ok):.3f} s"
                    + (f", {len(ts) - len(ok)} failed" if len(ok) < len(ts) else ''))
    print(f'| 43 queries, {label} | ' + ' | '.join(vals) + ' |')
print()

base = 'heap' if 'heap' in runs else None
others = [e for e in engs if e != base] if base else []
hdr = '| Query | ' + ' | '.join(f'{e} cold | {e} hot' for e in engs)
hdr += ''.join(f' | {e} hot speed-up' for e in others) + ' |'
print(hdr)
print('|---:|' + '---:|' * (2 * len(engs) + len(others)))
for i in range(len(first['result'])):
    cells = []
    for e in engs:
        r = runs[e]['result'][i]
        cells += [fmt(cold(r)), fmt(hot(r))]
    for e in others:
        a, b = hot(runs[base]['result'][i]), hot(runs[e]['result'][i])
        cells.append(f'{a / b:.1f}x' if a and b else '—')
    print(f'| Q{i + 1} | ' + ' | '.join(cells) + ' |')
print('\nTimes in seconds; hot = best of the runs after the first; '
      'speed-up = heap hot / engine hot.')

pq = runs.get('parquet', {}).get('parquet_skipping')
if pq:
    print('\nParquet scans that skipped data (row groups read / skipped by '
          'statistics / skipped by page index; pages skipped), from EXPLAIN ANALYZE:\n')
    print('| Query | row groups | pages skipped |')
    print('|---:|---|---:|')
    for q in pq:
        rg = q['row_groups'] or ''
        if q['pages_skipped'] or (rg and ', 0 skipped by statistics, 0 by page index' not in rg):
            print(f"| Q{q['query']} | {rg} | {q['pages_skipped']} |")
