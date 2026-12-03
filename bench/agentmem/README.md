# Agent memory: long-term conversational memory with `pg_agentmem`

A harness for the public long-term-memory QA datasets: long multi-session
chat histories between a user and an assistant (or two people), with
questions whose answers sit somewhere in those sessions and **evidence
labels** that say which sessions and turns hold the answer. The harness
stores every history in `pg_agentmem`, asks every question through
`agentmem_recall()` (hybrid recall: vector, keyword, entity graph, recency,
importance fused with weighted Reciprocal Rank Fusion) and scores what comes
back.

## Method

**Loading.** Each conversation (one per sample in the 10-conversation set,
one haystack per question in the long-memory QA set) becomes one `user_id`
in tenant `bench`; each session is one `session_id`, dated with the session's
timestamp (`observed_at`), so recency and `as_of` behave as if the
conversation had happened at those dates. Three ingest paths:

| `--ingest` | How | Cost |
|---|---|---|
| `extractor` (default) | `agentmem_ingest()` once per session (≤ 200 turns per call) with a deterministic extractor, `bench.bench_turn_extractor`, that turns every line (turn) into one `add` action and capitalized mid-sentence words into entities (graph signal). Exercises the real ingest path (dedup, versioning, entity resolution, automatic embeddings) without a model. | none |
| `remember` | `agentmem_remember()` per turn | none |
| `llm` | `agentmem_ingest()` with the default LLM extractor (`pg_nl2sql`'s `pg_llm_complete()`), which writes facts instead of turns; each fact is attributed to the turn it shares most words with, so turn recall is approximate | **LLM calls** |

**Embeddings** (`--embedder`):

| | |
|---|---|
| `none` | no vectors; recall uses keyword, graph, recency and importance |
| `hash` (default) | `bench.bench_hash_embed(text)`: a deterministic, model-free "embedding" — feature hashing of the English-stemmed lexemes (stop words removed, log term frequency, signed buckets) into 512 dimensions, L2-normalized, registered as a `pg_embeddings` model and set with `agentmem_configure(embedding_model => 'bench_hash@v1')`, so memories and queries are embedded inside the database. It is a lexical baseline that exercises the vector path at no cost, **not** a semantic embedding model. |
| `http` | any HTTP embeddings endpoint in the common `POST /v1/embeddings` format (`{"model", "input"}` in, `{"data": [{"embedding", "index"}]}` out) (`--embed-url`, `--embed-model`, key in `BENCH_EMBED_KEY`), e.g. a local embedding server; vectors are computed client-side and passed to `agentmem_remember()` / `agentmem_recall()` (needs `--ingest remember`) |

**Retrieval metrics** (`--mode retrieval`, the default; no LLM). For each
question, `agentmem_recall(user_id, query => question, k => max(--k),
as_of => question date, read_only => true)`; each returned memory maps back
to the turn(s) it was made from. For each k in `--k` (default 5, 10, 20):

- `turn_recall@k`: share of the question's evidence turns among the top k
  memories, `turn_hit@k`: at least one evidence turn in the top k;
- `session_recall@k` / `session_hit@k`: the same for evidence sessions;

averaged over questions, overall and per question category (LoCoMo
categories are reported by their ids in the data file, `cat1`–`cat4`;
LongMemEval by question type), plus recall
latency p50/p95 and ingest throughput. `--presets` evaluates several weight
settings on the same loaded data: `hybrid` (the defaults of
`agentmem_default_weights()`), `keyword` (keyword only), `semantic` (vector
only), `no_graph`, `no_recency` (recency and importance off).

**End-to-end** (`--mode e2e`, **costs money**, not run here). After recall,
the top `--answer-k` memories (with their dates) and the question go to an
answering model, then a judge model compares the answer with the gold answer
(JSON `{"correct": bool}`); reported as `accuracy`. Both calls go through
`pg_llm_complete()`, so they use the endpoint, key and model configured for
`pg_nl2sql` in the database (`pg_nl2sql.endpoint`, `.api_key`,
`.api_format`, `.model`; `--llm-model` / `--judge-model` override the
model). Budget roughly 2 calls per question, plus one per session with
`--ingest llm`.

## How to reproduce

```sh
python3 -m venv venv && venv/bin/pip install "psycopg[binary]"
export BENCH_BIN=/path/to/alohadb/bin BENCH_DATA=/scratch/am BENCH_PORT=55961
../common/cluster.sh init && ../common/cluster.sh start
DSN="host=/tmp port=55961 user=postgres dbname=postgres"

# the 10-conversation set (2.8 MB)
curl -LO https://raw.githubusercontent.com/snap-research/locomo/main/data/locomo10.json
venv/bin/python agentmem_bench.py --dsn "$DSN" --dataset locomo --data locomo10.json --reset \
    --presets hybrid,keyword,semantic,no_graph,no_recency --out results/locomo_hash.json

# the long-memory QA set, first 100 questions read as a stream from the URL
venv/bin/python agentmem_bench.py --dsn "$DSN" --dataset longmemeval --limit 100 --reset \
    --data https://huggingface.co/datasets/xiaowu0162/longmemeval-cleaned/resolve/main/longmemeval_s_cleaned.json \
    --out results/longmemeval_s_100.json

# end-to-end with an LLM (costs money): configure pg_nl2sql first
#   ALTER SYSTEM SET pg_nl2sql.endpoint = '...'; ... api_key, model; SELECT pg_reload_conf();
venv/bin/python agentmem_bench.py --dsn "$DSN" --dataset locomo --data locomo10.json --skip-ingest \
    --out results/locomo_hash.json --mode e2e --limit 1
```

Options: `--limit` (conversations / questions), `--include-adversarial`
(the 10-conversation set's category 5, excluded by default as it has no
answer in the conversation), `--include-abstention` (the long-memory set's
`_abs` questions, which have no evidence), `--k-existing` (memories shown to
the extractor; the deterministic one ignores them, so default 0),
`--skip-ingest` (reuse a loaded database; needs the `*.memmap.json` written
next to `--out`), `--presets` as above.

## Datasets and licences

| Dataset | Content | Licence | Source |
|---|---|---|---|
| LoCoMo (`--dataset locomo`) | 10 very long two-person conversations (up to 35 sessions, ~600 turns each), 1,986 questions in 5 categories (single-hop, multi-hop, temporal, open-domain, adversarial) with evidence turn ids | CC BY-NC 4.0 | Maharana et al., *Evaluating Very Long-Term Conversational Memory of LLM Agents*, ACL 2024; <https://github.com/snap-research/locomo> |
| LongMemEval (`--dataset longmemeval`) | 500 questions, each with its own user–assistant chat history (`_s`: ~50 sessions / ~115k tokens; `_m`: ~500 sessions; `oracle`: evidence sessions only), 6 question types, evidence sessions and `has_answer` turns | MIT | Wu et al., *LongMemEval: Benchmarking Chat Assistants on Long-Term Interactive Memory*, ICLR 2025; <https://github.com/xiaowu0162/LongMemEval>, data <https://huggingface.co/datasets/xiaowu0162/longmemeval-cleaned> |

The datasets are not redistributed here; the harness reads them from a file
or URL.

## Results of the included run

Retrieval mode only (no LLM, no cost), `bench_hash_embed` vectors, on the
project's shared 2 vCPU server (AlohaDB 21.7, niced, other jobs running).
**No semantic embedding model was used**: AlohaDB has no built-in local
embedding model and every hosted one costs money, so `semantic` below means
the lexical hashing baseline. The numbers check the plumbing and give a
model-free baseline; they are not a measure of what `pg_agentmem` reaches
with a real embedding model and LLM-extracted entities. Tables:
[`results/summary.md`](results/summary.md); raw: `results/*.json`.

**LoCoMo, full set** (10 conversations, 272 sessions, 5,882 turns, 1,536
questions of categories 1–4; category 5 excluded), `--ingest extractor`
(`agentmem_ingest()` per session): 289 turns/s, 6.8 MiB.

| preset | turn recall@5 | @10 | @20 | session recall@5 | @10 | @20 | recall p50 / p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| hybrid (defaults) | 0.330 | 0.480 | 0.588 | 0.638 | 0.798 | 0.888 | 21.6 / 38.3 |
| keyword only | **0.487** | **0.574** | **0.654** | 0.725 | 0.810 | 0.884 | 12.1 / 29.2 |
| hash vector only | 0.326 | 0.405 | 0.495 | 0.625 | 0.747 | 0.871 | 10.2 / 22.6 |
| no graph | 0.465 | 0.546 | 0.620 | **0.731** | **0.829** | **0.901** | 17.3 / 37.0 |
| no recency / importance | 0.302 | 0.464 | 0.580 | 0.597 | 0.770 | 0.879 | 44.4 / 93.9 |

**LongMemEval `_s` (cleaned), first 100 non-abstention questions** (read as a
stream from the first 60 MB of the 277 MB file: 64 single-session-user and
36 multi-session questions, about 50 sessions and 500 turns each, 49,660
turns in all), `--ingest remember`: 453 turns/s, 127.5 MiB. With `remember`
there are no entities, so the graph signal is inactive (`no_graph` equals
`hybrid`).

| preset | turn recall@5 | @10 | @20 | session recall@5 | @10 | @20 | recall p50 / p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| hybrid (defaults) | 0.492 | 0.679 | 0.784 | 0.821 | 0.893 | **0.959** | 13.8 / 20.8 |
| keyword only | 0.190 | 0.339 | 0.560 | 0.756 | 0.875 | 0.967 | 8.3 / 13.9 |
| hash vector only | **0.641** | **0.755** | **0.812** | **0.832** | **0.913** | 0.941 | 7.8 / 10.0 |
| no recency / importance | 0.560 | 0.691 | 0.793 | 0.831 | 0.912 | 0.950 | 13.5 / 19.8 |

By type (hybrid, k = 10): single-session-user turn recall 0.859 / session
recall 0.953; multi-session 0.358 / 0.787.

Findings:

- With these model-free signals the default fusion is not the best preset on
  either dataset: on LoCoMo (short turns, questions that reuse the
  conversation's words) keyword alone wins; on LongMemEval (long assistant
  turns that match many query words) keyword alone is weak at turn level and
  the vector signal wins. Weight tuning per workload matters; re-measure with
  a real embedding model before changing defaults.
- The graph signal with heuristic entities (capitalized words) hurts on
  LoCoMo (turn recall@10 0.480 vs 0.546 without it): common names match many
  memories. Entities from an LLM extractor would be more selective.
- Recency/importance help on LoCoMo (the conversations are time-ordered and
  questions often concern recent events) and cost a little on LongMemEval.
- Recall latency is 8–22 ms p50 for about 500–600 memories per user (44 ms
  with recency and importance off on LoCoMo), without an HNSW index (the
  vectors of the user's scope are compared exhaustively).
- **Ingest cost.** `agentmem_remember()` takes about 2 ms per memory, but
  `agentmem_ingest()` has a fixed cost per call that grows with the length of
  the input text: about 0.3–0.5 s for one 10,000-character LongMemEval
  session (12 turns), even with `dry_run => true` and `k_existing => 0`, of
  which about 0.1 s is `agentmem__ngrams()` over the session text (entity
  matching). Through `agentmem_ingest()` that slice would have loaded at about
  25–35 turns/s instead of 453, which is why it was loaded with `remember`.
  Worth profiling before large back-fills.
