#!/usr/bin/env python3
"""Markdown tables from agentmem_bench.py results: summarize.py RESULT.json ..."""
import json
import sys

for path in sys.argv[1:]:
    r = json.load(open(path))
    ks = r['k']
    print(f"### {r['dataset']}: {r['conversations']} histories, {r['questions']} questions "
          f"(`{path.rsplit('/', 1)[-1]}`)\n")
    print(f"Ingest `{r['ingest']}`, embedder `{r['embedder']}`: {r['turns_ingested']:,} turns → "
          f"{r['memories']:,} memories in {r['ingest_seconds']} s ({r['ingest_turns_per_s']} turns/s), "
          f"memory table {r['memory_table_bytes'] / 1048576:.1f} MiB.\n")
    cols = [f'turn_recall@{k}' for k in ks] + [f'session_recall@{k}' for k in ks] + \
           [f'session_hit@{ks[0]}']
    has_e2e = any(p.get('accuracy') is not None for p in r['presets'].values())
    print('| preset | ' + ' | '.join(c.replace('_', ' ') for c in cols) + ' | recall p50 / p95 ms |'
          + (' accuracy |' if has_e2e else ''))
    print('|---|' + '---:|' * (len(cols) + 1 + has_e2e))
    for name, p in r['presets'].items():
        o = p['overall']
        print(f'| {name} | ' + ' | '.join(f"{o.get(c, float('nan')):.3f}" for c in cols)
              + f" | {p['recall_ms_p50']} / {p['recall_ms_p95']} |"
              + (f" {p['accuracy']} |" if has_e2e else ''))
    best = next(iter(r['presets']))
    p = r['presets'][best]
    k = ks[len(ks) // 2]
    print(f"\nBy question category (`{best}`, k = {k}):\n")
    print(f'| category | questions | turn recall@{k} | session recall@{k} |')
    print('|---|---:|---:|---:|')
    for cat, v in p['by_category'].items():
        print(f"| {cat} | {v['n']} | {v.get(f'turn_recall@{k}', float('nan')):.3f} | "
              f"{v[f'session_recall@{k}']:.3f} |")
    print()
