# AlohaDB benchmarks

Reproducible benchmark suite. Each part has a runner, a README (method, how to
reproduce, dataset licence) and the results of a small-scale run in its
`results/` directory.

| Part | What it measures | Runner |
|---|---|---|
| [`analytics/`](analytics/README.md) | the public 43-query web-analytics benchmark on the `hits` dataset: heap tables vs `pg_columnar`, cold and hot runs, load time, size | `analytics/run.sh` |
| [`agentmem/`](agentmem/README.md) | long-term conversational memory with `pg_agentmem`: recall@k of the evidence turns and sessions of public long-memory QA datasets (no LLM), optional end-to-end answer accuracy with an LLM answerer and judge | `agentmem/agentmem_bench.py` |
| [`apiload/`](apiload/README.md) | HTTP load on the `pg_restapi` server: `/rest/v1` reads and writes, `/rpc`, `/auth/v1` sign-in, keep-alive on/off; throughput, p50/p95/p99 latency, CPU | `apiload/run.sh` |

## Common setup

All parts run against a private, throw-away cluster created by
[`common/cluster.sh`](common/cluster.sh) (`init`, `start`, `stop`, `restart`,
`destroy`), never against a production cluster. It is driven by three
environment variables:

| Variable | Meaning |
|---|---|
| `BENCH_BIN` | `bin/` directory of the AlohaDB installation to test (default: `pg_config --bindir`) |
| `BENCH_DATA` | data directory of the benchmark cluster (created if missing) |
| `BENCH_PORT` | port of the benchmark cluster (socket in `/tmp`, listens on 127.0.0.1 only, trust authentication) |

`initdb` refuses to run as root, so run the scripts as an ordinary user that
owns `BENCH_DATA`. The agent-memory harness needs Python 3.9+ with psycopg 3
(`python3 -m venv venv && venv/bin/pip install "psycopg[binary]"`); the other
two parts need only `psql`, `curl`, `bc` and the Python standard library.

Example (all three parts, each on its own cluster):

```sh
export BENCH_BIN=/usr/local/alohadb/bin
BENCH_DATA=/scratch/hits BENCH_PORT=55960 analytics/run.sh --rows 10000000
BENCH_DATA=/scratch/api  BENCH_PORT=55962 apiload/run.sh
BENCH_DATA=/scratch/am   BENCH_PORT=55961 common/cluster.sh init && \
  BENCH_DATA=/scratch/am BENCH_PORT=55961 common/cluster.sh start && \
  venv/bin/python agentmem/agentmem_bench.py --dsn "host=/tmp port=55961 user=postgres" \
      --dataset locomo --data locomo10.json --reset
```

## Results of the included small-scale runs

Run on 2026-12-02 on the project's 2 vCPU / 7.5 GiB x86-64 server (AlohaDB
21.7), with the benchmark processes niced, while the server was also serving
mail and web sites and, at times, other build jobs were running. Absolute numbers are
therefore pessimistic and noisy; the comparisons within one run (heap vs
columnar, keep-alive on vs off, recall presets) are the useful part. Details
in each part's README and `results/`.

| Part | Scale of the run | Synthetic / stubbed | Headline |
|---|---|---|---|
| analytics | first 2 M of the ~100 M `hits` rows (real data, streamed), 43 queries × 3 runs × 2 engines | nothing | `pg_columnar` 7.6x smaller (185 vs 1,410 MiB), 2.1x faster by geometric mean of the hot runs (2.4x cold), 1.7x slower to load; heap wins only `SELECT *` (Q24) |
| agentmem | LoCoMo: all 10 conversations, 1,536 questions; LongMemEval `_s`: first 100 questions (49,660 turns) | embeddings: a deterministic lexical hashing function instead of an embedding model; extraction: a deterministic one-memory-per-turn extractor instead of an LLM; no LLM answer/judge run | default (hybrid) preset: session recall@10 0.80 (LoCoMo) / 0.89 (LongMemEval), turn recall@10 0.48 / 0.68; the default fusion was not the best preset with these model-free signals; `agentmem_ingest()` has a large per-call cost on long inputs |
| apiload | 6 request types × keep-alive on/off × 1–64 connections × 4 s | nothing (real HTTP, real bcrypt) | one worker serves all HTTP: 1.6–2.1k point reads/s, ~500 inserts/s, ~15 password sign-ins/s per server; no errors; 58 MB RSS |

## Recommendations for a full-scale run

- **Hardware.** A dedicated, otherwise idle machine; client and server on
  separate machines for the API test. For the full 100 M-row `hits` table:
  heap needs about 75 GB of table plus indexes and `pg_columnar` about 10 GB;
  use 16 vCPU / 64–128 GB RAM / local NVMe (e.g. a cloud `*.4xlarge`
  general-purpose instance with an NVMe instance store), so the columnar table
  and the hot heap working set fit in memory. Raise `shared_buffers` (25 % of
  RAM), `work_mem` (1 GB) and `max_parallel_workers_per_gather` (8) in
  `analytics/postgresql.bench.conf`. Expect about 1 h of load (16 GB
  compressed download + `COPY`) and 2–4 h of queries for both engines with
  cold runs (heap full scans of 75 GB dominate); run `--pk` as a second
  configuration.
- **Cost.** At typical on-demand prices of about USD 0.8–1.5 per hour for such
  an instance, a full analytics run is about USD 5–10 and the API test a few
  dollars (an hour of two smaller instances). The agent-memory retrieval run
  is free apart from embeddings: LongMemEval `_s` (500 questions, ~250 k
  turns, ~60 M tokens) with a hosted small embedding model costs on the order
  of USD 1–5, or nothing with a local embedding server (`--embedder http`). The
  end-to-end mode adds two LLM calls per question (LoCoMo 1,536, LongMemEval
  500): with a small, inexpensive model and 10 recalled memories per answer,
  roughly USD 5–20 per full dataset; with `--ingest llm` add one extraction call
  per session (LoCoMo 272, LongMemEval `_s` ~25 k), which dominates the cost.
  Check current prices before running; the harness never calls an LLM unless
  `--mode e2e` or `--ingest llm` is given.
- **Agent memory.** Use a real embedding model (fix the vector dimension and
  add the HNSW index as described in the `pg_agentmem` docs), entities from an
  LLM extractor, the full LongMemEval `_s` (all 6 question types) and `_m`
  sets, and tune the recall weights per dataset before comparing with other
  memory systems.
- **API.** Run the load generator from a second machine (or several), with
  TLS on and off, longer points (30–60 s), and higher concurrency only for
  the cheap endpoints; sign-in is bounded by bcrypt at ~15/s per server.
