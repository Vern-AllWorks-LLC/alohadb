# AlohaDB

AlohaDB is an AI-native database built on PostgreSQL 19 (currently based on 19.0). It extends standard PostgreSQL with a suite of purpose-built extensions for modern application development — including real-time change notifications, in-database ML inference, vector search, time-travel queries, columnar storage, GraphQL and REST APIs, and encrypted audit logging. Every feature ships as a standard `CREATE EXTENSION` module, so it composes naturally with the PostgreSQL you already know. All AlohaDB extensions in this repository are MIT-licensed; LLM document extraction, agent memory and natural-language-to-SQL are licensed add-ons (see *AlohaDB Pro* below).

Since 21.0, AlohaDB uses the stock PostgreSQL program and file names (`postgres`, `psql`, `initdb`, `pg_ctl`, `postgresql.conf`, `pg_hba.conf`, ...), and every AlohaDB extension is named `pg_*`, so PostgreSQL tools, drivers, packaging scripts and tutorials work unchanged. Coming from AlohaDB 20.x? See [Names in AlohaDB 21 and upgrading from 20.x](#names-in-alohadb-21-and-upgrading-from-20x).

**How-to guides.** Step-by-step setup for the features that need more than a database connection — connecting an LLM, ingesting documents, RAG, agent memory, the key-value cache, connection pooling, the REST API, edge functions, jobs and change streams, object storage, replication, TLS, audit logging and secrets — is in [docs/howto](docs/howto/README.md) and at <https://vernallworks.com/docs-alohadb-howto.php>.

## AI, Vectors & Inference

### `pg_vector` — Vector type & ANN search

IVFFlat approximate nearest-neighbor indexes (k-means trained) and named distance functions on top of the built-in `vector` type, which ships in the AlohaDB core together with the `<->` (L2), `<=>` (cosine), `<#>` (negative inner product) and `<+>` (L1) operators.

The core also has built-in `hnsw` and `ivfflat` index access methods, so `CREATE INDEX ... USING hnsw (embedding vector_cosine_ops)` and `ORDER BY embedding <=> $1 LIMIT k` work out of the box: opclasses `vector_l2_ops`, `vector_ip_ops`, `vector_cosine_ops`, `vector_l1_ops` (hnsw), parallel builds, filtered search with iterative scans, and the `hnsw.ef_search`, `hnsw.iterative_scan`, `hnsw.max_scan_tuples`, `hnsw.scan_mem_multiplier`, `ivfflat.probes`, `ivfflat.iterative_scan` and `ivfflat.max_probes` settings. No extension is needed for these. `integer[]`, `real[]`, `double precision[]` and `numeric[]` values cast to `vector` (assignment casts, so arrays can be inserted into `vector(n)` columns directly; the dimension count is checked).

```sql
CREATE INDEX ON docs USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64);
SET hnsw.ef_search = 100;
SET hnsw.iterative_scan = relaxed_order;          -- keep filtered queries full
SELECT id FROM docs WHERE lang = 'en' ORDER BY embedding <=> $1 LIMIT 10;
```

```sql
CREATE EXTENSION pg_vector;
SELECT vector_index_create('emb_idx', 'docs', 'embedding', 'id', 100, 10, 'cosine');
SELECT vector_index_rebuild('emb_idx');            -- train the index
SELECT vector_index_insert('emb_idx', 'doc-1', '[0.1,0.2,0.3]'::vector);
SELECT * FROM vector_index_search('emb_idx', '[0.1,0.2,0.3]'::vector, 5);
-- or use distance operators directly:
SELECT a <=> b AS cosine_dist FROM embeddings;
```

**Use case:** Power semantic search and RAG retrieval by finding the nearest embeddings to a query vector.

### `pg_embeddings` — Embedding lifecycle & hybrid retrieval

Keeps embeddings in sync with your tables: it records which model and version produced each vector, re-embeds rows in the background when their content changes, keeps several model versions side by side until you promote one, and enforces each model's dimensions. A single SQL statement combines vector similarity, PostgreSQL full-text ranking (fused with Reciprocal Rank Fusion) and a relational filter, under the caller's privileges and row-level security. Embedding is pluggable through any SQL function `fn(text) → vector`; binary and int8 quantization helpers support two-stage search. Each tracked model gets an ANN index (`hnsw` by default, or `ivfflat`); `l1` models get one with `hnsw` only, because `ivfflat` has no L1 operator class.

```sql
CREATE EXTENSION pg_embeddings;
SELECT embedding_model_register('minilm', 'v1', 384, 'cosine', 'my_embed(text)');
SELECT embedding_track('docs', 'id', 'title || '' '' || body', 'minilm', 'v1');
SELECT embedding_process(500);                 -- schedule with pg_cronjobs
SELECT * FROM embedding_search_text('docs', 'reset my password', 5);
SELECT * FROM embedding_hybrid_search('docs', my_embed('reset password'),
       'reset password', 10, filter => $$lang = 'en'$$);
SELECT embedding_reembed('docs', 'minilm', 'v1', 'minilm', 'v2');
SELECT embedding_promote('docs', 'minilm@v2');
```

**Use case:** Run RAG retrieval and model upgrades without a separate pipeline: change a row and its embedding is refreshed; roll out a new model version next to the old one, then switch over.

### `pg_agenttrace` — AI agent traces (OpenTelemetry)

A trace store for AI agents. Spans arrive as OTLP/JSON (from any OpenTelemetry SDK through the `pg_restapi` receiver, or by calling `agenttrace_ingest_otlp(jsonb)` from your own code) and land in `agenttrace.agenttrace_spans`, a table RANGE-partitioned by UTC day. Trace ids are stored as `uuid` and span ids as `bigint`, both lossless (`agenttrace_trace_id()/agenttrace_trace_hex()` and `agenttrace_span_id()/agenttrace_span_hex()` convert to and from the OTLP hex form). The OpenTelemetry GenAI semantic conventions are pulled out into columns: operation, provider (`gen_ai.provider.name`, falling back to `gen_ai.system`), request/response model, input/output/cache-read tokens, tool name and call id, conversation id (`gen_ai.conversation.id` or `session.id`), agent name/id and error type. Everything else is kept as plain `jsonb` (attributes, resource, events, links, flattened from OTLP `AnyValue`s), lz4-compressed when the server supports it. Ingest is set-based (about 5,000 spans in 0.7 s on a 2-core server) and idempotent: a re-sent batch adds nothing.

Analysis is plain SQL: `agenttrace_tree(trace_id)` returns the span tree with depth, path, offsets and self time (span time not covered by its children); the `agenttrace_traces` view has one row per trace (root span, services, duration, span and error counts, tokens, estimated cost, models); `agenttrace_rollup(bucket, from, to)` gives per-bucket counts, error rate, p50/p95/p99 latency, tokens and cost per service, operation, model and tool. Costs come from `agenttrace_model_pricing`, which ships empty: add your own prices per 1M tokens, keyed by a `LIKE` pattern on the model name.

```sql
CREATE EXTENSION pg_agenttrace;                    -- creates schema agenttrace
SET search_path = agenttrace, public;
SELECT agenttrace_ingest_otlp(pg_read_file('/tmp/export.json')::jsonb);  -- or via HTTP, below
INSERT INTO agenttrace_model_pricing (model_pattern, input_per_mtok, output_per_mtok, cache_read_per_mtok)
VALUES ('my-model%', 1.00, 4.00, 0.10);            -- your prices, per 1M tokens
SELECT trace_id, root_name, duration_ms, span_count, has_error, total_tokens, est_cost, models
  FROM agenttrace_traces_between(now() - interval '1 hour', now()) ORDER BY est_cost DESC NULLS LAST;
SELECT depth, name, duration_ms, self_time_ms FROM agenttrace_tree('5b8efff798038103d269b633813fc60c');
SELECT * FROM agenttrace_rollup('5 minutes', now() - interval '1 day', now());
SELECT agenttrace_ingest_span('5b8efff798038103d269b633813fc60c', '00f067aa0ba902b7', 'chat my-model',
         now(), now() + interval '2 s', attributes => '{"gen_ai.usage.input_tokens": 812}');
```

**Receiving traces over HTTP or gRPC.** With `pg_restapi` preloaded, `POST /v1/traces` accepts OTLP/HTTP in both encodings, protobuf (`application/x-protobuf`, the OpenTelemetry SDK default) and JSON, optionally gzip-compressed, and calls the ingest function in its own transaction as `pg_restapi.default_role`. That setting is required, and it must not be a superuser role; otherwise the endpoint answers 403. Set `pg_restapi.otlp_grpc_port` to also accept OTLP/gRPC (`TraceService/Export`) on that port; it goes through the same conversion, role, token and limits. In `postgresql.conf`:

```
shared_preload_libraries = 'pg_restapi'
pg_restapi.database = 'appdb'                  # where pg_agenttrace is installed
pg_restapi.port = 4318                         # the usual OTLP/HTTP port
pg_restapi.otlp_grpc_port = 4317               # optional: OTLP/gRPC (restart to change)
pg_restapi.otlp_traces_function = 'agenttrace.agenttrace_ingest_otlp'
pg_restapi.otlp_token = 'long-random-secret'   # requires Authorization: Bearer <token>
pg_restapi.default_role = 'trace_writer'
pg_restapi.max_body_size = '16MB'
```

Then point the agent framework's OpenTelemetry exporter at it. Every OTLP protocol works: `http/protobuf` (the default of most SDKs), `http/json`, and `grpc`:

```
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://db-host:4318/v1/traces
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
OTEL_EXPORTER_OTLP_HEADERS=Authorization=Bearer%20long-random-secret
OTEL_SERVICE_NAME=my-agent
```

(`%20` is how the OTel spec encodes the space in that header value; most SDKs also accept a literal space.)

For gRPC, use the `pg_restapi.otlp_grpc_port` endpoint without a path. By default the receiver speaks cleartext HTTP/2, so use an `http://` endpoint (or `OTEL_EXPORTER_OTLP_INSECURE=true`). With `pg_restapi.ssl = on` (see *TLS* under *Application backend*) it speaks gRPC over TLS (ALPN `h2`): use an `https://` endpoint, and `OTEL_EXPORTER_OTLP_CERTIFICATE=<ca.crt>` for a private CA:

```
OTEL_EXPORTER_OTLP_PROTOCOL=grpc
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://db-host:4317
OTEL_EXPORTER_OTLP_HEADERS=authorization=Bearer%20long-random-secret
OTEL_EXPORTER_OTLP_TRACES_COMPRESSION=gzip     # optional
```

gRPC errors use the same mapping as the HTTP status codes: `INVALID_ARGUMENT` (bad data), `UNAUTHENTICATED`, `PERMISSION_DENIED`, `RESOURCE_EXHAUSTED` (over `pg_restapi.max_body_size`, compressed or not), `UNAVAILABLE` (retryable), `UNIMPLEMENTED` (other methods, such as metrics or logs), `INTERNAL`.

**Python SDK.** The standard exporters work as is (tested with SDK 1.45: protobuf with and without `OTEL_EXPORTER_OTLP_TRACES_COMPRESSION=gzip`, the JSON exporter `opentelemetry-exporter-otlp-json-http`, and the gRPC exporter `opentelemetry-exporter-otlp-proto-grpc` with and without gzip; all of them store identical rows). The Node.js gRPC exporter (`@opentelemetry/exporter-trace-otlp-grpc`) works too.

```
pip install opentelemetry-sdk opentelemetry-distro opentelemetry-exporter-otlp-proto-http
opentelemetry-instrument python my_agent.py
# or in code: from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
# gRPC: pip install opentelemetry-exporter-otlp-proto-grpc, OTEL_EXPORTER_OTLP_PROTOCOL=grpc
```

Responses use the request's encoding: an empty `ExportTraceServiceResponse` on success and a `google.rpc.Status` on errors (400 for malformed or invalid data, 401 bad token, 403 role problems, 413 too large, 503 retryable).

Agents that emit spans in bursts may need a larger SDK buffer (`OTEL_BSP_MAX_QUEUE_SIZE`, default 2048). Otherwise the SDK drops spans before sending them and logs "Queue full, dropping Span".

**Roles.** Nothing is granted to `PUBLIC`. `agenttrace_grant_writer(role)` allows ingest only (the ingest functions are `SECURITY DEFINER`, so writers never touch the table directly); `agenttrace_grant_reader(role)` allows querying spans, traces, pricing and the analysis functions.

```sql
CREATE ROLE trace_writer;  SELECT agenttrace.agenttrace_grant_writer('trace_writer');
CREATE ROLE trace_reader;  SELECT agenttrace.agenttrace_grant_reader('trace_reader');
```

**Partitions and retention.** Ingest creates a missing day's partition on demand (`agenttrace_spans_pYYYYMMDD`; there is no DEFAULT partition, and `SET agenttrace.auto_partition = off` turns the on-demand creation off). Pre-create days and drop old ones on a schedule, e.g. with `pg_cronjobs`: `agenttrace_ensure_partitions(current_date, current_date + 7)` and `agenttrace_drop_partitions('30 days')`; `agenttrace_partitions` lists ranges and sizes. To let `pg_tsmanage` manage them instead, run `SELECT pg_tsmanage_manage('agenttrace.agenttrace_spans', 'start_time', '1 day', '30 days')`: it uses the same names and UTC day boundaries, and ingest skips days it already covers. If another partition covers only part of a day, ingest creates partitions for just the uncovered hours (`agenttrace_spans_pYYYYMMDD_HH24MISS`). Because OTLP clients choose span timestamps, on-demand creation is limited. It only happens for days within `agenttrace.auto_partition_past_days` (default 31) before and `agenttrace.auto_partition_future_days` (default 2) after today, UTC, and for at most `agenttrace.auto_partition_max_new` (default 4) new days per batch. Batches outside those limits are rejected with HTTP 400; pre-create such days with `agenttrace_ensure_partitions()` (set the limits per role with `ALTER ROLE ... SET`). With `pg_dump`/`pg_restore`, the restore reports harmless "multiple primary keys" / "already exists" errors for the partition indexes (the parent table belongs to the extension, so attaching a partition already builds them); the data and indexes are restored correctly.

**Graph and cold storage (optional).** If `pg_graph` is installed, `agenttrace_register_graph('traces')` registers spans as vertices (label `span`) and parent-to-child links as edges (label `parent_of`) in side tables `agenttrace_span_vertices` / `agenttrace_span_edges`, which ingest then keeps up to date; map spans to vertex ids through `agenttrace_span_vertices`. If `pg_parquetio` is installed, `agenttrace_export_partition('agenttrace.agenttrace_spans_p20261128', '/tmp/spans_20261128.parquet')` writes a day to Parquet (the directory must be in `pg_parquetio.allowed_paths`); upload it with `pg_objectstore`, e.g. `objectstore_put('s3://bucket/spans/20261128.parquet', pg_read_binary_file('/tmp/spans_20261128.parquet'), 'prod')`, before dropping the partition.

**Use case:** Keep every agent run (LLM calls, tool calls, sub-agents, errors) in the database next to your application data, then answer "which conversations are slow or expensive, and why" with SQL.

### `pg_gpu` — GPU-offloaded vector ops

GPU-offloaded vector operations: batch distance, top-K, and matrix multiply for high-throughput embedding workloads.

```sql
CREATE EXTENSION pg_gpu;
SELECT pg_gpu_available();
SELECT * FROM pg_gpu_topk(
  '[0.1,0.2,0.3]'::vector,
  ARRAY['[0.1,0.0,0.2]'::vector, '[0.4,0.5,0.6]'::vector],
  1);
```

**Use case:** Accelerate large batch similarity searches by offloading distance math to the GPU.

### `pg_inference` — In-database ONNX inference

In-database ML inference using ONNX Runtime — load a model once and score rows without leaving SQL.

```sql
CREATE EXTENSION pg_inference;
SELECT pg_load_model('classifier', :model_bytes);
SELECT pg_infer('classifier', '[0.2,0.7,0.1]'::vector);
SELECT * FROM pg_list_models();
```

**Use case:** Run real-time fraud or churn scoring directly inside a query, co-located with the data.

### `pg_model_registry` — Model versioning & deployment

ML model versioning, deployment, and experiment tracking with rollback and metric comparison.

```sql
CREATE EXTENSION pg_model_registry;
SELECT model_register('churn', 'onnx', 'Churn predictor');
SELECT model_version_add('churn', :model_bytes, '{"auc":0.91}');
SELECT model_deploy('churn');
SELECT model_rollback('churn');
```

**Use case:** Track experiments and promote, compare, or roll back model versions in production.

### AlohaDB Pro — LLM document extraction, agent memory, natural language to SQL

Licensed extensions, **included in the AlohaDB packages since 22.2** (every platform) and switched on by a licence key, checked offline: the database server never contacts anyone. A free 30-day trial key, purchases and keys: https://vernallworks.com/account/ (questions: info@vernallworks.com). Their source is not part of this repository; the packages include their licence terms as `share/LICENSE-ALOHADB-PRO.txt`.

| Extension | What it does |
|---|---|
| `pg_docextract` | reads documents (PDF, Word, Excel, PowerPoint, legacy Office, OpenDocument, HTML, text, CSV, images) and has an LLM enter their data into your tables: the JSON schema is generated from the tables' columns, child tables are filled per parent row, long documents are split, processed documents are archived outside the database |
| `pg_agentmem` | long-term memory for AI agents: memories from conversations, hybrid recall (vector, keyword, entity graph, recency, importance), time versions, tenant-bound roles |
| `pg_nl2sql` | natural language to SQL, and `pg_llm_complete()` for LLM calls from SQL |

Install a key by saving it as `alohadb_pro.license` in the data directory (or set `alohadb_pro.license_key`, superuser-only); it is re-read within a minute. `SELECT nl2sql_license()` (or `agentmem_license()`, `docextract_license()`) shows the status (`none`, `valid`, `expiring`, `expired`), the kind (`trial` or `licence`), `days_left` and the licensed features, never the key. Without a key the extensions can be created, but their functions raise an error that says a licence is needed. **Expiry:** the Pro functions stop working on the expiry date of the key; sessions that use them are warned 14, 7 and 1 day(s) before (also in the server log). Data is never touched: tables filled by `pg_docextract` and memories stored by `pg_agentmem` stay readable with plain SQL.

`pg_agentmem` and `pg_nl2sql` were part of AlohaDB up to 21.10 (those releases remain available under the MIT licence). The `alohadb-pro` Python and `@alohadb/pro` TypeScript packages add `memory` and `extract` to the client SDKs and provide the MCP server.

### `pg_federated` — Federated learning

Federated learning with Flower framework integration, training a shared model across nodes without centralizing data.

```sql
CREATE EXTENSION pg_federated;
SET pg_federated.flower_server = 'localhost:8080';
SET pg_federated.fl_training_query = 'SELECT features, label FROM training_data';
SELECT pg_fl_start();
SELECT * FROM pg_fl_status();
```

**Use case:** Collaboratively train ML models across data silos while keeping raw data in place.

### `pg_learned_stats` — ML cardinality estimation

ML-assisted cardinality estimation using gradient-boosted trees to improve the query planner's row estimates.

```sql
CREATE EXTENSION pg_learned_stats;
SELECT pg_learned_stats_train();
SELECT * FROM pg_learned_stats_status();
```

**Use case:** Improve plan quality for complex queries where standard statistics misestimate cardinality.

## Knowledge, Context & Semantics

### `pg_ontology` — Triple-store context graph

Triple-store context graph for entity and relationship mapping, with cycle-safe subclass hierarchies, bidirectional graph traversal, and a change history of every assertion and retraction.

```sql
CREATE EXTENSION pg_ontology;
SELECT ontology_assert('Honolulu', 'capital_of', 'Hawaii');
SELECT ontology_subclass('City', 'Place');
SELECT * FROM ontology_query('Honolulu', NULL, NULL);
SELECT * FROM ontology_related('Hawaii', 2);        -- entity, via_predicate, hops, path
SELECT ontology_is_a('City', 'Place');
SELECT * FROM ontology_history('Honolulu');
```

**Use case:** Model domain knowledge as subject-predicate-object facts and traverse relationships for reasoning.

### `pg_graph` — Property graphs over ordinary tables

Turns ordinary tables into a property graph: register vertex and edge labels, enforce the graph schema with real foreign keys and CHECK constraints (and report violations in existing data), then run BFS, Dijkstra shortest paths, time-respecting earliest-arrival paths, PageRank, connected components and degree in C. Results are sets, so they compose with CTEs, joins and window functions, and edges are read as the calling user, so privileges and row-level security apply. Edge labels with `valid_from`/`valid_to` columns support point-in-time (`as_of`) traversal, and seeded GraphSAGE-style uniform neighbour sampling plus neighbour-feature aggregation build GNN training sets that never see future edges.

```sql
CREATE EXTENSION pg_graph;
SELECT graph_create('social');
SELECT graph_add_vertex_label('social', 'person', 'person');
SELECT graph_add_edge_label('social', 'follows', 'follows', 'src', 'person', 'dst', 'person',
                            valid_from_column => 'since', valid_to_column => 'until');
SELECT * FROM graph_bfs('social', 42, 2, as_of => '2025-06-01');
SELECT * FROM graph_pagerank('social') ORDER BY rank DESC LIMIT 10;
SELECT * FROM graph_sample_neighbors('social', ARRAY[42, 7], ARRAY[10, 5],
                                     as_of => '2025-06-01', seed => 1);
```

**Use case:** Fraud rings, recommendation and supply-chain graphs kept in normal tables, queried with SQL, and sampled at a point in time to build leak-free GNN training sets.

**OpenCypher (read-only subset, `pg_graph` 1.1).** `graph_cypher(graph, query, params jsonb DEFAULT '{}', as_of timestamptz DEFAULT NULL)` parses a Cypher query (hand-written C parser) and translates it into one SQL statement over the graph's registered vertex and edge tables; each result row is a `jsonb` object keyed by the `RETURN` aliases. `graph_cypher_sql(graph, query, params)` shows the generated SQL. Parameters are bound, never interpolated (`$name` becomes `$1->'name'` on the params `jsonb`), table and column names come from the pg_graph catalog and labels are checked against it, so queries are injection-safe; errors report the position in the query. With `as_of`, edge labels that have `valid_from`/`valid_to` columns only contribute edges valid at that time, as in `graph_bfs(..., as_of)`. `graph_cypher()` itself is read-only: write clauses are rejected there.

```sql
SELECT * FROM graph_cypher('social',
  'MATCH (a:person {name: $who})-[:follows*1..3]->(b:person)
   WHERE b.city STARTS WITH $prefix AND NOT b.name IN $exclude
   RETURN b.name AS name, count(*) AS paths ORDER BY paths DESC, name LIMIT 10',
  '{"who": "Ada", "prefix": "San", "exclude": ["Bob"]}', as_of => '2025-06-01');
--  {"name": "Grace", "paths": 3}
--  ...
SELECT * FROM graph_cypher('social', 'MATCH (p:person) OPTIONAL MATCH (p)-[f:follows]->(q)
                                      WITH p, count(q) AS out WHERE out > 10 RETURN p, out');
SELECT graph_cypher_sql('social', 'MATCH (a)-[:follows]->(b) RETURN a.name AS a, b.name AS b');
```

| Construct | Supported |
|---|---|
| Clauses | `MATCH` (comma-separated patterns), `OPTIONAL MATCH`, `WHERE`, `WITH` (projection, aggregation, `DISTINCT`, `ORDER BY`/`SKIP`/`LIMIT`, `WHERE`), `UNWIND`, `CALL ... YIELD` (1.3, see below), `RETURN`, `UNION` / `UNION ALL` |
| Node patterns | `(n)`, `(n:Label)`, `(:Label {prop: value})`, `{prop: $param}`; unlabeled nodes match every vertex label |
| Relationships | `-[r:TYPE]->`, `<-[r]-`, undirected `-[r]-`, `-->`, `--`, several types `[:A\|B]`, inline `{prop: value}`; undirected edge labels match either arrow |
| Variable length | `-[:T*]->`, `*2`, `*1..3`, `*..3`, `*2..`, `*0..2`; recursive CTE in which a relationship is never used twice (cycle-safe); unbounded upper limits are capped by `pg_graph.cypher_max_hops` (default 10); `r` is bound to the list of relationships |
| Uniqueness | relationships matched by one `MATCH` are pairwise distinct (Cypher relationship isomorphism) |
| Predicates | `=`, `<>`/`!=`, `<`, `<=`, `>`, `>=` (chainable: `a < b <= c` means `a < b AND b <= c`), `AND`, `OR`, `XOR`, `NOT`, `IS [NOT] NULL`, `IN` list or `$param`, `STARTS WITH`, `ENDS WITH`, `CONTAINS`, `=~` (whole-string POSIX regex), label tests `n:Label` / `r:TYPE`; openCypher precedence: `IN`, `STARTS WITH`, `ENDS WITH`, `CONTAINS`, `=~` and `IS [NOT] NULL` bind tighter than comparisons (`x IN $l = false` is `(x IN $l) = false`), which bind tighter than `NOT`, `AND`, `XOR`, `OR` |
| Expressions | literals (numbers, strings, booleans, `null`, lists, maps), `$params`, property access, `x[i]` / `m['key']`, `+ - * / % ^`, string and list `+`, `CASE` (simple and generic) |
| Functions | `id`, `labels`, `type`, `properties`, `keys`, `coalesce`, `size`, `length`, `toLower`, `toUpper`, `toString`, `toInteger`, `toFloat`, `toBoolean`, `abs`, `trim`, `head`, `last`, `exists`; 1.2: `nodes`, `relationships`; 1.3: see below |
| Aggregates | `count(*)`, `count(x)`, `collect`, `sum`, `avg`, `min`, `max` (with `DISTINCT`), implicit grouping by the non-aggregated items |
| Results | nodes as `{"id", "label", "properties"}`, relationships as `{"id", "type", "start", "end", "properties"}`; columns without `AS` are named by their expression text |
| Not supported | write clauses in `graph_cypher()` (use `graph_cypher_exec()`), pattern expressions and `EXISTS {}` subqueries, `CALL {}` subqueries, list slices, map projections |

Values follow Cypher semantics: comparing values of different types yields `null`, integer division truncates. Numbers, strings, booleans and lists are orderable; lists compare lexicographically element by element (`[2] < [1, 5]` is false, `[1] < [1, 0]` is true) and are incomparable (`null`) when an element pair before the first difference is (`[1, 2] < [1, null]`); maps, nodes and relationships are incomparable. `ORDER BY`, `min()` and `max()` use Cypher's global sort order (maps, nodes, relationships, lists, strings, booleans, numbers, then `null`). Every vertex a pattern matches is read as the calling user: an anonymous node such as `()` in `(p)-[:WORKS_AT]->()` is not joined when foreign keys guarantee it exists, but still probed with `EXISTS` on its vertex table, so table privileges and row-level security on that table apply. Inline property filters run on each row's JSON properties, so very large vertex tables are best entered through a selective `id(n) = $id` or a pattern that starts from an already-bound node.

**Writes, paths and shortest paths (`pg_graph` 1.2).** `graph_cypher_exec(graph, query, params jsonb DEFAULT '{}')` runs the same language plus write clauses. It is a separate function, so `graph_cypher()` stays read-only and safe for user-supplied queries, and `EXECUTE` on the write function can be granted or revoked on its own. Writes become ordinary `INSERT` / `UPDATE` / `DELETE` statements on the label tables, run as the caller, so privileges, row-level security, constraints, triggers, edge enforcement and property rules all apply. Writes need `SELECT` on those tables as well, and they are refused in read-only transactions and on standbys. A write query without `RETURN` returns one row of counters: `{nodes_created, nodes_deleted, relationships_created, relationships_deleted, properties_set}`.

- `CREATE (n:Label {props})`, and relationships between bound or new nodes. The vertex key comes from the key column's default or identity, or from a key property.
- `MERGE (n:Label {props})`, or `MERGE (a)-[r:TYPE {props}]->(b)` between bound nodes, with `ON CREATE SET` / `ON MATCH SET`. MERGE checks, then inserts: concurrent sessions need a unique constraint to stay idempotent.
- `SET n.p = expr`, `SET n += {map}`, `SET n = {map}`, and `REMOVE n.p` (sets the column to NULL). These work on relationships too.
- `DELETE` and `DETACH DELETE` of nodes, relationships, paths and lists of them. Deleting a node that still has relationships is an error; DETACH removes them first, across every edge label that references the vertex label.
- Named paths `p = (a)-[*]->(b)` return `{"nodes": [...], "relationships": [...]}`, with `length(p)`, `nodes(p)` and `relationships(p)`. List comprehensions `[x IN list WHERE pred | expr]` are supported.
- `shortestPath((a)-[:T*..6]->(b))` and `allShortestPaths(...)`: an unweighted breadth-first search that honours direction, types, `as_of` and row-level security (hidden vertices are skipped). The hop limit is the pattern's upper bound, else `pg_graph.cypher_max_hops`. Use `graph_shortest_path()` for weighted paths.

```sql
SELECT * FROM graph_cypher_exec('social', 'CREATE (:person {name: $n})', '{"n": "Ada"}');
SELECT * FROM graph_cypher_exec('social',
  'MATCH (a:person {name: "Ada"}), (b:person {name: "Bob"})
   MERGE (a)-[f:follows]->(b) ON CREATE SET f.since = 2026 RETURN f.since AS since');
SELECT * FROM graph_cypher_exec('social', 'MATCH (p:person {name: "Old"}) DETACH DELETE p');
SELECT * FROM graph_cypher('social',
  'MATCH p = shortestPath((a:person {name: "Ada"})-[:follows*..6]-(b:person {name: "Zed"}))
   RETURN length(p) AS hops, [n IN nodes(p) | n.name] AS via');
```

Not supported: MERGE of whole patterns with unbound nodes, multi-label nodes and label SET/REMOVE (a label is a table), and write clauses combined with `UNION`.

**Functions, `FOREACH` and `CALL` procedures (`pg_graph` 1.3).** `ALTER EXTENSION pg_graph UPDATE` adds the SQL helpers. Until then, a query that needs them fails with an error that says to update.

- List and string functions: `range(start, end [, step])`. It is inclusive and takes integers only. A negative step counts down, a range that is empty in the step's direction returns `[]`, a step of 0 is an error, and a range of more than 1,000,000 elements is an error. Also `reverse` (strings and lists), `tail`, `split` (an empty delimiter splits into characters), `substring(s, start [, length])` (0-based), `left`, `right`, `ltrim`, `rtrim`, `replace` and `isEmpty`.
- Numeric functions: `round(x [, precision])`, `ceil`, `floor`, `sqrt`, `sign`, `exp`, `log`, `log10`, `sin`, `cos`, `tan`, `cot`, `asin`, `acos`, `atan`, `atan2`, `degrees`, `radians`, `pi()`, `e()` and `rand()`. Out-of-domain arguments such as `sqrt(-1)` return `null`.
- Entity functions: `startNode(r)` and `endNode(r)` return the end nodes as node values. `elementId(x)` returns `"Label:key"` for nodes and the relationship id for relationships.
- Conversion and time functions: `toStringOrNull`, `toIntegerOrNull`, `toFloatOrNull` and `toBooleanOrNull` (the plain conversion functions already return `null` when they cannot convert), and `randomUUID()`. `timestamp()` returns milliseconds since the epoch. `date()` and `datetime()` return the current date or time, and `date(str)` and `datetime(str)` parse a string. All of these return ISO 8601 strings (`"2024-03-05"`, `"2024-03-05T10:11:12+00:00"`), and the current time is the transaction's.
- `FOREACH (x IN list | clauses)` (`graph_cypher_exec()` only) runs `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE` and nested `FOREACH` for every element and every incoming row. If every element is a node, or every element is a relationship, `x` is bound as one, so `FOREACH (n IN nodes(p) | SET n.seen = true)` and `FOREACH (a IN friends | CREATE (a)-[:KNOWS]->(b))` both work. `x` is not visible after the `FOREACH`, but changes made to entities inside it are. Each inner clause runs over all of the expanded rows in order before the next clause starts, which is the same clause-at-a-time model as the rest of `graph_cypher_exec()`. A `MERGE` therefore sees the nodes that earlier elements created. `graph_cypher()` rejects `FOREACH` like any other write.
- `CALL proc(args) [YIELD col [AS alias], ... | YIELD *] [WHERE pred]` can be followed by any clause (`MATCH`, `WITH`, `RETURN`, `ORDER BY`/`LIMIT`, and writes in `graph_cypher_exec()`). A query that ends with `CALL` returns the yielded columns. Without `YIELD`, that is every column. It works in `graph_cypher()`, `graph_cypher_exec()` and `graph_cypher_sql()`. Arguments are positional Cypher expressions, so they can be parameters or variables of earlier clauses, and trailing optional arguments can be left out. A node argument can be a node value or an integer vertex key. `relationshipTypes` is a type name or a list of them, and `null` means all types. Procedure names are case-insensitive. An unknown procedure, a wrong number of arguments or an unknown `YIELD` column is an error, and the unknown-procedure error lists the procedures that exist.
- Algorithm procedures run the algorithm functions above as the caller, with the query's `as_of` (except `temporalPaths`, which takes its own start time). A `node` or `neighbor` column is joined back to the vertex tables, so it is an ordinary node that later clauses can match from, as in `CALL algo.pageRank() YIELD node, score MATCH (node)-[:follows]->(m) RETURN ...`. Vertices the caller cannot read because of privileges or row-level security are dropped from the output. The algorithms traverse edges that the caller can read, and reading a table without privilege is an error. Output order is not guaranteed, so use `ORDER BY` (for example `ORDER BY step` for paths).

| Procedure | YIELD columns | Maps to |
|---|---|---|
| `algo.pageRank([dampingFactor [, iterations [, relationshipTypes]]])` | `node`, `score` | `graph_pagerank` (defaults 0.85, 20) |
| `algo.shortestPath(start, end [, relationshipTypes [, direction]])` | `step`, `node`, `cost` | `graph_shortest_path` (Dijkstra on the weight column, hop count without one; direction `'out'`, `'in'` or `'both'`, default `'out'`); no rows if `end` is unreachable |
| `algo.bfs(start [, maxDepth [, relationshipTypes [, direction]]])` | `node`, `depth`, `nodeIds` (vertex keys from `start`) | `graph_bfs` (default depth 3) |
| `algo.connectedComponents([relationshipTypes])` | `node`, `componentId` (smallest vertex key in the component) | `graph_connected_components` |
| `algo.degree([relationshipTypes])` | `node`, `inDegree`, `outDegree`, `degree` | `graph_degree` (degree centrality) |
| `algo.neighbors(node [, relationshipTypes [, direction]])` | `neighbor`, `relationshipType`, `direction`, `weight`, `validFrom`, `validTo` | `graph_neighbors` |
| `algo.temporalPaths(start, startTime [, maxHops [, relationshipTypes [, direction]]])` | `node`, `arrival`, `hops`, `nodeIds` | `graph_temporal_paths` (default 10 hops) |
| `pg_graph.labels()`, `db.labels()` | `label` | vertex labels of the graph |
| `pg_graph.relationshipTypes()`, `db.relationshipTypes()` | `relationshipType`, `startLabel`, `endLabel`, `directed` | edge labels of the graph |
| `pg_graph.propertyKeys()`, `db.propertyKeys()` | `propertyKey` | column names of the label tables |
| `pg_graph.procedures()` | `name`, `signature`, `yields` | this table |

```sql
SELECT * FROM graph_cypher('social',
  'CALL algo.pageRank(0.85, 20, ["follows"]) YIELD node, score
   MATCH (node)-[:follows]->(m) RETURN node.name AS who, score, count(m) AS follows
   ORDER BY score DESC LIMIT 5');
SELECT * FROM graph_cypher('social',
  'MATCH (a:person {name: $a}), (b:person {name: $b})
   CALL algo.shortestPath(a, b, "follows") YIELD step, node, cost
   RETURN step, node.name AS name, cost ORDER BY step', '{"a": "Ada", "b": "Zed"}');
SELECT * FROM graph_cypher('social', 'CALL db.labels()');
SELECT * FROM graph_cypher_exec('social',
  'MATCH (a:person {name: "Ada"}) FOREACH (i IN range(1, 3) | CREATE (a)-[:follows]->(:person {name: "bot" + i}))');
```

Procedure limits: there are no community-detection or betweenness/closeness procedures (pg_graph has none). Arguments are positional only, with no configuration maps. `graph_sample_neighbors` and `graph_node_features` are not exposed. Vertex keys are expected to be unique across labels, as `graph_validate()` checks. If two labels share a key, an algorithm row matches every vertex with that key.

### `pg_context` — Entity disambiguation & reranking

Entity disambiguation and context-aware search reranking. A term can have several registered senses; the surrounding text picks one by counting each sense's context cues (domain, type, keywords, and its `pg_ontology` neighbours). Requires `pg_ontology`.

```sql
CREATE EXTENSION pg_context CASCADE;   -- also installs pg_ontology
--                     term     entity          type        hint  prio domain    keywords
SELECT context_register('Apple', 'customer:42',   'customer', NULL, 100, 'sales',   ARRAY['invoice','contract']);
SELECT context_register('Apple', 'produce:apple', 'product',  NULL, 100, 'grocery', ARRAY['fruit','orchard']);
SELECT * FROM context_resolve('Apple', 'renew the Apple contract');   -- customer:42
SELECT * FROM context_rerank(:candidates, 'Apple invoice status');    -- boosts/penalises hits
```

**Use case:** Disambiguate homonyms and rerank search results based on contextual intent.

### `pg_intent` — Intent classification & why-indexing

Document intent classification and why-indexing — register intents, infer them from text, and auto-tag documents.

```sql
CREATE EXTENSION pg_intent;
SELECT intent_register('refund_request', 'Customer wants money back',
  ARRAY['refund','return','money back']);
SELECT * FROM intent_infer('I would like a refund please');
```

**Use case:** Classify incoming support tickets or documents by intent for routing and analytics.

### `pg_compat19` — kept for old dumps

AlohaDB releases based on PostgreSQL 18 shipped this extension with backports of PostgreSQL 19 functions: `error_on_null()`, `tid_block()`/`tid_offset()`, `random(min, max)` for date/timestamp/timestamptz, `range_minus_multi()`/`multirange_minus_multi()` and the `uuid` ⇄ `bytea` casts. They are now built in, so the extension is empty; it still exists so that dumps of databases that had it installed restore.

## Real-time, Streaming & Queues

### `pg_realtime` — Realtime change notifications

Trigger-based realtime change notifications built on LISTEN/NOTIFY, with subscriptions and event polling.

```sql
CREATE EXTENSION pg_realtime;
SELECT pg_realtime_subscribe('orders', 'status = ''shipped''');
SELECT * FROM pg_realtime_poll(0);
SELECT pg_realtime_cleanup('1 hour');
```

**Use case:** Push live updates to clients when rows change, powering dashboards and collaborative apps.

### `pg_queue` — Message queue with consumer groups

Durable message queue with consumer groups, visibility timeouts, acknowledgements, and retention. A received message that is not acked before its visibility timeout runs out is delivered again by the next `queue_receive()` (its `delivery_count` goes up). `queue_receive()` also deletes messages older than the queue's `retention_period` (up to 1000 per call); `queue_purge_expired(queue_name)` (all queues when NULL) does the same for queues that are not read regularly. See the [jobs, queues and change streams guide](docs/howto/jobs-queues-streaming.md).

```sql
CREATE EXTENSION pg_queue;
SELECT queue_create('jobs', '30 seconds', '7 days');
SELECT queue_send('jobs', '{"task":"resize"}');
SELECT * FROM queue_receive('jobs', 1);
SELECT queue_ack('jobs', 1);
SELECT queue_purge_expired();                       -- schedule for idle queues
```

**Use case:** Run a reliable background job queue without deploying a separate message broker.

### `pg_kafka` — Kafka and Kinesis stream consumer

Reads Kafka-protocol topics and Kinesis-API streams into the `pg_kafka_messages` table, where SQL can process them. One background worker runs every enabled consumer (`shared_preload_libraries = 'pg_kafka'`, consumers defined in the database named by `pg_kafka.database`). Delivery is at least once: records are committed to the database before the consumer's position moves on (Kafka offsets are committed to the broker after the insert commits; Kinesis sequence numbers are stored per shard in the same transaction), so a crash can repeat records but never loses them.

- **Kafka:** joins the consumer group (`consumer_group`, default `alohadb_<name>`), starts at `offset_reset` (`earliest` or `latest`) when the group has no committed offset, and stores the topic and partition, offset, key, headers and timestamp of each record. Client settings such as `security.protocol`, `sasl.mechanism`, `sasl.username`, `sasl.password` and `ssl.ca.location` go in `kafka_consumer_set_properties()`; settings that would load code or run commands in the server are refused.
- **Kinesis:** lists the stream's shards, reads them with signed (Signature Version 4) requests to the public JSON API and reads a split or merged shard's children only after their parents are finished. Credentials come from `kafka_consumer_set_properties(name, '{"access_key_id": ..., "secret_access_key": ..., "session_token": ...}')` or from a `pg_objectstore` credential named in `credential_label`; `endpoint` overrides the regional endpoint.
- **Payloads:** JSON records are stored as `jsonb`, other UTF-8 text as a JSON string, anything else in `payload_raw` (bytea).

Only superusers (or roles they grant) can define consumers. A consumer that fails (broker unreachable, bad credentials, a trigger rejecting the insert) records the error in `kafka_consumer_status()` and retries with a growing delay (1 s up to 60 s). Kafka consumers need the Kafka client library and Kinesis consumers need libcurl; the prebuilt packages include both.

```sql
CREATE EXTENSION pg_kafka;
SELECT kafka_consumer_create('orders', 'broker1:9092,broker2:9092', 'orders',
                             p_offset_reset => 'earliest');
SELECT kafka_consumer_set_properties('orders',
  '{"security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-512",
    "sasl.username": "alohadb", "sasl.password": "..."}');
SELECT kafka_consumer_start('orders');

SELECT kinesis_stream_create('clicks', 'arn:aws:kinesis:us-east-1:123456789012:stream/clicks',
                             'us-east-1', NULL, 'TRIM_HORIZON');   -- NULL: no pg_objectstore credential
SELECT kafka_consumer_set_properties('clicks',
  '{"access_key_id": "...", "secret_access_key": "..."}');
SELECT kafka_consumer_start('clicks');

SELECT msg_key, payload FROM kafka_messages_poll('orders', 1000);   -- marks them processed
SELECT * FROM kafka_consumer_status();
```

**Use case:** Ingest event streams directly into the database and process them with SQL, with no separate consumer service. See the [jobs, queues and change streams guide](docs/howto/jobs-queues-streaming.md).

### `pg_cdc_arrow` — Arrow IPC change data capture

Logical decoding output plugin that emits change data capture in the standard Arrow IPC streaming format. Every message is a complete Arrow IPC stream (schema, one record batch, end-of-stream marker) that any Arrow IPC stream reader can open on its own. A batch holds rows of one table; its columns are `_op` (`insert`, `update` or `delete`), `_table` (`schema.table`), `_lsn` and `_xid` (both int64), then the table's columns (`bool`, `int4`, `int8`, `float4`, `float8`, `bytea`, `timestamp`/`timestamptz` as microsecond timestamps, `timestamptz` in UTC, `vector` as a fixed-size list of float32, other types as UTF-8 text). Read it with the SQL functions (`pg_logical_slot_get_binary_changes()`) or stream it over the replication protocol (`pg_recvlogical`). Options: `batch_size` (rows per message, default 1000), `tables` (comma-separated `schema.table` or `table` names to decode; default all) and `format` (`arrow`, the default, or `legacy` for the 22.0 framing without the change columns). See the [jobs, queues and change streams guide](docs/howto/jobs-queues-streaming.md).

```sql
CREATE EXTENSION pg_cdc_arrow;
SELECT * FROM pg_create_logical_replication_slot('cdc_slot', 'pg_cdc_arrow');
SELECT * FROM pg_logical_slot_get_binary_changes('cdc_slot', NULL, NULL, 'tables', 'public.orders');
```

**Use case:** Stream row changes into Arrow-native analytics pipelines and data lakes with minimal serialization overhead.

### `pg_unified` — Unified streaming + batch model

Unified streaming and batch query model over the same relation — a view UNIONs the durable batch table with an unflushed event buffer.

```sql
CREATE EXTENSION pg_unified;
CREATE TABLE clicks_batch (url text);
SELECT unified_register('clicks', 'clicks_batch');
SELECT unified_ingest('clicks', '{"url":"/home"}');
SELECT * FROM clicks_unified;
SELECT unified_flush('clicks');
```

**Use case:** Query fresh streaming events and historical batch data through a single consistent relation.

## Storage, Formats & Tiering

### `pg_columnar` — Columnar table storage

Columnar table access method (`USING columnar`) for analytical tables. Rows are stored in stripes (default 150,000 rows) split into chunk groups (default 10,000 rows); inside a chunk group every column is an independently compressed chunk (`none`, `pglz`, `lz4` or `zstd` with a level — lz4/zstd when the server is built with them), so a scan reads and decompresses only the columns it references. Per-chunk min/max values let the `ColumnarScan` custom scan skip chunk groups that cannot satisfy simple `column <op> constant` quals (`EXPLAIN ANALYZE` shows `Columnar Chunk Groups Removed by Filter`), and the scan runs in parallel over stripes.

Stripe, chunk-group and chunk metadata live in ordinary heap tables (schema `aloha_columnar`), so columnar tables are fully transactional: rows of aborted transactions and rolled-back savepoints are invisible, and a transaction sees its own uncommitted rows. Per-chunk min/max values are tagged with the type and collation they were computed with and are ignored after an `ALTER COLUMN ... TYPE` that doesn't rewrite the table (binary-coercible type or collation-only changes), so skipping never hides rows.

**Row-level DML and locking.** `DELETE`, `UPDATE` (delete + insert of a new row version, with `RETURNING`) and row locks are recorded per row in `aloha_columnar.row_state` and use heap's own tuple locking on those records, so they behave like heap: operations on different rows never block each other or deadlock (also within one chunk group); `SELECT ... FOR UPDATE / NO KEY UPDATE / SHARE / KEY SHARE` follow heap's conflict rules, including `NOWAIT` and `SKIP LOCKED` at row granularity; foreign key checks (`FOR KEY SHARE`) block only deleting the referenced row. A writer that meets a row being changed by another transaction waits for it; if that transaction deleted the row it is skipped, and if it updated the row, `READ COMMITTED` follows the update chain to the new version and re-checks it (EvalPlanQual), while `REPEATABLE READ`/`SERIALIZABLE` raise a serialization failure; a row moved to another partition raises the usual error. Unique checks wait for in-progress inserters and deleters. Deletions whose transaction is visible to every snapshot are folded into compact per-chunk-group bitmaps by `VACUUM` (autovacuum does this too), which also removes unused lock records; until then each deleted row costs about 90 bytes of `row_state` and scans read those records (deleting 1M of 2M rows takes ~3.3 s and ~90 MB of `row_state`, scans run ~1.5x slower until the next `VACUUM` folds them, ~0.5 s). btree, hash, GiST and GIN indexes work (index, index-only and bitmap scans), including `PRIMARY KEY`/`UNIQUE` constraints that see other sessions' uncommitted inserts, `ON CONFLICT`, foreign keys and `CREATE INDEX CONCURRENTLY`; BRIN is not supported. Also supported: `COPY`, `CREATE TABLE AS`, materialized views, partitions and inheritance children, temporary/unlogged tables, `ALTER TABLE ... SET ACCESS METHOD columnar|heap`, `ADD/DROP COLUMN`, rewrites, `TABLESAMPLE`, `ANALYZE` and crash-safe WAL logging of all data pages.

Plain `VACUUM` folds deletions, updates statistics, freezes preserved transaction ids and truncates space left behind by aborted writes; `VACUUM FULL` (or `CLUSTER ... USING index`) rewrites the table and is the way to reclaim the space of deleted rows and compact small stripes. Like heap's, the rewrite is MVCC-safe: rows still visible to some snapshot are kept, and their original inserting and deleting transactions are preserved, so a snapshot taken before the rewrite sees exactly the same rows afterwards. Settings: `pg_columnar.compression`, `pg_columnar.compression_level`, `pg_columnar.stripe_row_limit` and `pg_columnar.chunk_group_row_limit` (defaults for newly written stripes), `pg_columnar.enable_custom_scan`, `pg_columnar.enable_chunk_group_filtering` and `pg_columnar.enable_parallel_scan`. Functions: `pg_columnar_set_options()`, `pg_columnar_reset_options()` and `pg_columnar_get_options()` for per-table overrides, `pg_columnar_info()`, `pg_columnar_stripes()`, `pg_columnar_chunk_groups()`, `pg_columnar_chunks()` and the `pg_columnar_tables` view for introspection.

Limitations: each `INSERT` statement (and each `UPDATE` statement, for the new row versions) writes at least one stripe, so load data in batches (`COPY`, `INSERT ... SELECT`, multi-row `VALUES`) and use `VACUUM FULL` to compact tables built by many small statements. An `UPDATE` always takes the strongest row lock on the old row (heap takes a weaker one when no key column changes), so it waits for concurrent foreign key checks on that row. Deleted rows' data stays in the file until `VACUUM FULL`. `TRUNCATE` and `ALTER TABLE` rewrites are not MVCC-safe (as with heap). Serializable transactions get no row-level predicate locks on columnar tables. Logical replication of columnar tables is not supported. Version 2.0 changes the on-disk format: tables written by 1.0 must be converted to heap with 1.0 before `ALTER EXTENSION pg_columnar UPDATE`.

```sql
CREATE EXTENSION pg_columnar;
CREATE TABLE events_col (id bigint PRIMARY KEY, ts timestamptz, payload jsonb) USING columnar;
SELECT pg_columnar_set_options('events_col', compression => 'zstd', compression_level => 9);
COPY events_col FROM '/data/events.csv' WITH (FORMAT csv);
SELECT count(*) FROM events_col WHERE ts >= now() - interval '1 day';  -- skips old chunk groups
DELETE FROM events_col WHERE payload->>'status' = 'test';
SELECT * FROM pg_columnar_info('events_col');      -- stripes, rows, deleted rows, compression ratio
SELECT * FROM pg_columnar_stripes('events_col');
VACUUM events_col;                                  -- fold deletions into bitmaps
VACUUM FULL events_col;                             -- reclaim space, compact stripes
ALTER TABLE legacy_events SET ACCESS METHOD columnar;
```

**Use case:** Store large analytical tables compressed, scan only the columns and chunk groups a query needs, and still correct, index and constrain them like ordinary tables.

### `pg_ndarray` — Chunked N-d arrays with server-side math

Zarr/HDF5-style N-dimensional arrays stored as ordinary tables: a regular grid of zstd-compressed, row-major chunks (float32/float64/int32/int64) where unwritten chunks read as a fill value. Slice with start/stop/step into `float8[]` or the core `tensor` type, write regions with row-level chunk locking, and run streaming reductions, per-axis reductions, elementwise map/binary ops and blocked matmul without materialising the whole array. Also adds `tensor_slice` / `tensor_index` for the core `tensor` type.

```sql
CREATE EXTENSION pg_ndarray;
SELECT ndarray_create('temps', 'float32', '{365,180,360}', '{30,90,90}', fill_value => 'NaN');
SELECT ndarray_write('temps', '{0,0,0}', :day0_grid);                  -- float8[] region
SELECT ndarray_read('temps', '{0,40,100}', '{31,50,120}', '{1,1,2}');  -- strided slice
SELECT ndarray_reduce('temps', 'mean', '{0,40,100}', '{31,50,120}');
SELECT ndarray_map('temps', 'temps_f', 'mul', 1.8);                   -- chunkwise into a new array
SELECT * FROM ndarray_storage('temps');                                -- chunks, bytes, ratio
```

**Use case:** Keep large scientific, imaging or ML feature arrays inside the database and compute slices and statistics where the data lives.

### `pg_parquetio` — Parquet, CSV & JSON reader; Parquet & Arrow writer; Parquet foreign tables

Read Parquet, CSV and JSON files directly, query Parquet files (local, HTTP(S) or S3) as typed tables with column and row-group skipping, and export any query straight to Parquet or a memory-mappable Arrow IPC file that ML dataloaders, dataframe libraries and lakehouse engines read without an ETL round trip. Writing requires `pg_write_server_files` and a directory listed in `pg_parquetio.allowed_paths`; `arrow_ipc_stream()` returns Arrow stream messages to the client instead.

```sql
CREATE EXTENSION pg_parquetio;
SELECT * FROM read_parquet('/data/sales.parquet');                 -- one jsonb per row
SELECT * FROM read_parquet_typed('/data/sales.parquet')            -- typed rows, only these columns are read
         AS t(id bigint, region text, amount numeric(12,2), sold_at timestamptz);
SELECT * FROM parquet_schema('/data/sales.parquet');               -- columns and the types they read as
SELECT * FROM read_csv('/data/import.csv', ',', true);
SELECT write_parquet('SELECT id, ts, embedding FROM events', '/data/events.parquet', 'zstd');
SELECT write_arrow('SELECT id, embedding FROM items', '/data/items.arrow');
```

**Use case:** Query files on disk or in object storage in place, with the column types and data skipping of a columnar engine, and hand query results to ML training and lakehouse tools as Parquet/Arrow without a separate ETL step.

#### Parquet foreign tables (`parquetio`)

The `parquetio` foreign data wrapper (extension version 1.4) turns one Parquet file, a directory, a glob pattern, an S3 prefix or an HTTP(S) URL into a typed foreign table. `IMPORT FOREIGN SCHEMA` reads the schema from the (first) file; a directory without `table_name` gives one table per `*.parquet` file and per subdirectory.

```sql
CREATE SERVER parquet_files FOREIGN DATA WRAPPER parquetio;
IMPORT FOREIGN SCHEMA ignored FROM SERVER parquet_files INTO public
  OPTIONS (filename '/data/sales', table_name 'sales');           -- /data/sales/year=2024/region=eu/*.parquet
CREATE FOREIGN TABLE events (id bigint, kind text, at timestamptz, tags text[])
  SERVER parquet_files OPTIONS (filename '/data/events/**/*.parquet');
SELECT region, sum(amount) FROM sales WHERE year = 2024 AND sold_at >= '2024-06-01' GROUP BY region;
```

- **Locations** (`filename`): a file; a directory (every `*.parquet` below it); a glob with `*` and `?` (within a path component), `[...]` and `**` (any number of directories); `s3://bucket/key`, `s3://bucket/prefix/` or an S3 glob; an `http://` / `https://` URL. Files and directories starting with `.` or `_` are ignored. All files must have the referenced columns.
- **Hive partitions:** `key=value` directories become columns (`hive_partitioning` `'auto'` by default, `'true'`, `'false'`); `IMPORT` types them `bigint`, `date` or `text`, and `__HIVE_DEFAULT_PARTITION__` reads as NULL.
- **Columns** are matched by name (exact, then case-insensitive); the column option `column_name` maps another name. A declared type other than the natural one below is converted with the usual cast.
- **Types:**

  | Parquet | PostgreSQL |
  |---|---|
  | BOOLEAN | `boolean` |
  | INT32 / INT(8,16) signed, INT(8) unsigned | `integer` / `smallint` |
  | INT(16) unsigned, INT(32) unsigned | `integer`, `bigint` |
  | INT64, INT(64) unsigned | `bigint`, `numeric(20,0)` |
  | FLOAT, DOUBLE, FLOAT16 | `real`, `double precision`, `real` |
  | DECIMAL(p,s) on INT32 / INT64 / FIXED_LEN_BYTE_ARRAY / BYTE_ARRAY | `numeric(p,s)` |
  | DATE | `date` |
  | TIME (millis, micros, nanos) | `time` (nanoseconds truncated) |
  | TIMESTAMP adjusted to UTC / local (millis, micros, nanos); legacy INT96 | `timestamptz` / `timestamp`; INT96 `timestamp` |
  | STRING / UTF8, ENUM | `text` |
  | JSON | `jsonb` |
  | UUID | `uuid` |
  | INTERVAL | `interval` |
  | other BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY, BSON | `bytea` |
  | LIST of a scalar (3-level or legacy repeated field) | array of the element type |
  | structs, maps, lists of lists or structs | `jsonb` |

- **Encodings and codecs:** PLAIN, PLAIN_DICTIONARY / RLE_DICTIONARY, RLE, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT; data pages v1 and v2; UNCOMPRESSED, SNAPPY, GZIP, ZSTD, LZ4 and LZ4_RAW (GZIP / ZSTD / LZ4 when the server is built with zlib / libzstd / liblz4). BROTLI, LZO and encrypted files are rejected with a clear error.

#### Skipping data

- **Projection:** only the column chunks of referenced columns are read; `count(*)` reads no column data at all.
- **Conditions** `=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN (...)`, `IS [NOT] NULL` and boolean columns, compared with a constant, a parameter or an outer-query value, are checked against each row group's min/max/null-count statistics, against the page index (per-page statistics, written by `write_parquet` and most writers) to read only the pages that can match, and against hive partition values to skip whole files. Every condition is still checked on the rows returned, so skipping never changes results. It is conservative: text ranges are used only under the `C` collation (Parquet orders strings by bytes; equality works with any deterministic collation), `>` / `>=` on floating-point columns never skip (NaN sorts high in PostgreSQL but is not in Parquet statistics), and statistics with an unknown sort order, legacy statistics of strings and unsigned values, and truncated-statistics edge cases are handled as the format specification prescribes.
- **Estimates:** row counts and sizes come from the file metadata (with row groups the constant conditions rule out subtracted), so joins plan sensibly without `ANALYZE`; `ANALYZE` samples rows for column statistics.
- **Late materialization:** the scan evaluates the filter as soon as the columns it references are read and decodes the other columns only for rows that pass; pages of those columns without a passing row are never decoded.
- **LIMIT:** the scan streams one row group at a time, so a `LIMIT` stops it after the first row group(s).
- **Parallel scans** split the row groups of all files among the workers.
- `EXPLAIN` shows what is read and skipped:

```text
-- the 2M-row analytics benchmark table (bench/analytics), 16 row groups
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT count(*) FROM hits
  WHERE CounterID = 62 AND EventDate BETWEEN '2013-07-14' AND '2013-07-15';
 Aggregate (actual rows=1.00 loops=1)
   ->  Foreign Scan on hits (actual rows=613490.00 loops=1)
         Filter: ((eventdate >= '2013-07-14'::date) AND (eventdate <= '2013-07-15'::date) AND (counterid = 62))
         Rows Removed by Filter: 606158
         Parquet Location: /data/hits.parquet
         Parquet Columns: eventdate, counterid
         Parquet Filter: (eventdate >= '2013-07-14'::date), (eventdate <= '2013-07-15'::date), (counterid = 62)
         Parquet Files: 1 read, 0 pruned
         Parquet Row Groups: 10 read, 6 skipped by statistics, 0 by page index
         Parquet Pages Skipped: 10
```

`SET pg_parquetio.enable_pushdown = off` (or `enable_page_index = off`) turns skipping off for comparisons.

#### Remote files: HTTP(S) and S3

Remote files are read with HTTP range requests (libcurl): the footer with one request for the file's tail, then only the column chunks (or pages) the query needs, with nearby ranges coalesced. Parsed footers are cached per session (`pg_parquetio.metadata_cache_entries`) and revalidated with one `HEAD` per statement (ETag / Last-Modified); local files by size and modification time. S3 requests are signed with AWS Signature Version 4; S3-compatible stores work with `endpoint` and `url_style`.

```sql
SET pg_parquetio.allowed_urls = 's3://lake/, https://data.example.org/';   -- superuser
CREATE SERVER lake FOREIGN DATA WRAPPER parquetio
  OPTIONS (region 'eu-north-1');                            -- endpoint 'https://objects.internal:9000', url_style 'path'
CREATE USER MAPPING FOR analyst SERVER lake
  OPTIONS (access_key_id '...', secret_access_key '...');  -- or OPTIONS (credential 'prod') from pg_objectstore
CREATE FOREIGN TABLE trips (vendor int, fare numeric(10,2), pickup timestamp, day date)
  SERVER lake OPTIONS (filename 's3://lake/trips/');       -- s3://lake/trips/day=2024-06-01/part-0.parquet ...
SELECT * FROM read_parquet_typed('https://data.example.org/t.parquet') AS t(id int, name text);
SELECT * FROM read_parquet_typed('s3://lake/t.parquet', '{"server": "lake"}') AS t(id int);
```

Server options: `region` (default `us-east-1`), `endpoint` (superuser only), `url_style` (`virtual` or `path`; path style is the default with an `endpoint`), `credential`. User mapping options: `access_key_id`, `secret_access_key`, `session_token`, `credential` (a label registered with `objectstore_credential_register()` of `pg_objectstore`, read with the querying user's privileges). Without credentials requests are unsigned (public buckets). The functions take the same settings in their `options` argument (`server`, `credential`, `region`, `url_style`, `endpoint`, `hive_partitioning`).

#### Security

- **Local files:** every file read must lie in `pg_parquetio.allowed_paths` (superuser setting; prefixes now match whole path components, and symbolic links are resolved first).
- **Remote files:** nothing is fetched unless the URL starts with an entry of `pg_parquetio.allowed_urls` (superuser setting, empty by default; `*` allows all). For S3 with an `endpoint`, the endpoint URL must be allowed too. Only `http` and `https` are used, redirects are not followed, connections time out after `pg_parquetio.remote_timeout` seconds without progress (default 30), `pg_parquetio.remote_max_mb` caps the bytes one scan reads, and `pg_parquetio.max_footer_mb` caps metadata size. Cancelling a query interrupts a transfer.
- **Who can read what:** as with `file_fdw`, only superusers and members of `pg_read_server_files` may set a foreign table's `filename` (or `IMPORT FOREIGN SCHEMA`); other roles read the tables they are granted `SELECT` on. `read_parquet_typed()` / `parquet_schema()` on a remote location also need superuser or `pg_read_server_files` (and `USAGE` on a `server` they name). Credentials live in user mappings (visible only to their user and superusers) or in `pg_objectstore`'s credential table; they are never written to the log, and signed query strings are not shown in messages.

#### Writing Parquet

`write_parquet(query, path, compression, row_group_rows, page_rows)` writes `snappy` (default), `gzip`, `zstd`, `lz4` (LZ4_RAW) or `none` pages of at most `page_rows` rows (default 20000), with column statistics and a page index (ColumnIndex and OffsetIndex) for page-level skipping by any reader.

**Tests:** `meson test --suite pg_parquetio` (regression tests on committed files from `data/gen_testfiles.py` covering every encoding, codec, logical type, nesting and statistics edge case); remote reads: `contrib/pg_parquetio/test_remote/test_remote.sh <port>` against a local HTTP / S3 fake that verifies SigV4 and counts the bytes transferred (optionally repeated against a second S3 emulator with request authentication).

### `pg_objectstore` — Object storage over the S3 API

Object storage reader and writer for the S3 API, with named credential sets. Requests are signed with standard SigV4 (with `session_token` when the credential has one). Without an `endpoint` a request goes to the regional S3 host for the credential's `region`; with an `endpoint` (a host, `host:port` or an `http://` or `https://` URL, for S3-compatible stores) path-style addressing is used (`endpoint/bucket/key`). Redirects are not followed. A failed request returns NULL (`objectstore_get`, `objectstore_get_text`) or raises an error (`objectstore_put`, `objectstore_delete`), with a `WARNING` that names the HTTP status. `objectstore_read_csv(uri, label, delimiter, has_header)` reads a CSV object as one `jsonb` per row, and `objectstore_parse_csv(content, delimiter, has_header)` parses CSV text in memory (RFC 4180). Every operation is recorded in `pg_objectstore_log`. Credentials are stored as plain JSON in `pg_objectstore_credentials`, readable only by its owner. The `gcs` and `azure` providers are untested. For Parquet files and SQL over many objects, use `pg_parquetio` (see the [object storage guide](docs/howto/object-storage-and-tiering.md)).

```sql
CREATE EXTENSION pg_objectstore;
SELECT objectstore_credential_register('s3', 'prod',
       '{"access_key_id":"...","secret_access_key":"...","region":"us-west-2"}');   -- optional: "endpoint", "session_token"
SELECT objectstore_put('s3://bucket/report.txt', 'hello'::bytea, 'prod');
SELECT objectstore_get_text('s3://bucket/report.txt', 'prod');
SELECT * FROM objectstore_list('s3://bucket/', 'prod');
SELECT * FROM objectstore_read_csv('s3://bucket/data.csv', 'prod');
```

**Use case:** Read and write backups, exports, and data files in cloud object storage from SQL.

### `pg_tiering` — Automatic storage tiering

Automatic storage tiering for partitioned tables, moving aged partitions to a colder tablespace by time-based rules. A background worker (`shared_preload_libraries = 'pg_tiering'`) checks the rules in `pg_tiering.database` (default `postgres`, restart) every `pg_tiering.check_interval` (default 3600 s; 0 turns periodic checks off; a reload also triggers a check). A partition moves when the upper bound of its range is at least `age_threshold` in the past. Tables in any schema work. Each rule is checked on its own: a failing rule is logged and recorded in `last_error`, and the other rules still run. `pg_tiering_check_now()` checks all enabled rules in the caller's transaction and returns the number of partitions moved (superuser-only by default). `pg_tiering_status()` shows each rule with `partitions_moved`, `last_check` and `last_error`. See the [object storage guide](docs/howto/object-storage-and-tiering.md).

```sql
CREATE EXTENSION pg_tiering;
INSERT INTO pg_tiering_rules(parent_table, age_threshold, target_tablespace)
  VALUES ('logs.events', '90 days', 'cold_ts');
SELECT pg_tiering_check_now();                  -- number of partitions moved
SELECT * FROM pg_tiering_status();              -- rule_id, parent_table, target_tablespace, enabled, partitions_moved, last_check, last_error
```

**Use case:** Keep hot data on fast storage while automatically demoting old partitions to cheaper disks.

### `pg_nosql` — Document database API

Document database API with flexible, optionally schema-validated JSON collections. Filters match exact values and arrays by containment, or use operator objects (`eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `like`, `contains`, `exists`); search options support `sort`, `fields`, `limit` and `offset`.

```sql
CREATE EXTENSION pg_nosql;
SELECT doc_create_collection('users');
SELECT doc_insert('users', '{"name":"Kai","city":"Hilo","age":31,"tags":["surf"]}');
SELECT * FROM doc_search('users', '{"city":"Hilo"}');
SELECT * FROM doc_search('users', '{"age":{"gte":21},"tags":["surf"]}',
                         '{"sort":{"age":"desc"},"fields":["name","age"],"limit":10}');
```

**Use case:** Build document-oriented features with a document-store API backed by PostgreSQL durability.

### `pg_cache` — Transactional shared-memory key-value cache

A key-value cache in shared memory that stays consistent with your transactions. A cache write made inside a transaction is applied when that transaction commits and thrown away if it rolls back (subtransactions included), so a table update and the cache entry that mirrors it change together or not at all. That removes the classic stale-cache bug of a database paired with a separate cache server, which cannot know when the database commits. The writing transaction sees its own pending writes.

- Values are `jsonb` (`cache_set` / `cache_get`) or `text` (`cache_set_text` / `cache_get_text`) of any size up to a quarter of the cache, with optional TTLs (`cache_expire`, `cache_ttl`, `cache_purge_expired`).
- Memory is hard-capped by `pg_cache.max_memory` (default 32MB) and `pg_cache.max_entries` (default 10000), so the cache never competes with `shared_buffers`. When full it evicts with SIEVE (NSDI '24), which keeps a higher hit ratio than LRU and lets cache hits run under a shared lock.
- `cache_add` (store if absent) and `cache_incr` (atomic counter) take effect immediately, like `nextval()`, so they work for locks, rate limits and idempotency keys.
- `cache_keys(pattern)` lists keys; `cache_stats()` reports entries, memory, hits, misses, evictions and expirations.
- `SET pg_cache.transactional = off` makes writes immediate (classic cache behaviour).
- Requires `shared_preload_libraries = 'pg_cache'`. The cache is shared by all databases of the server and is empty after a restart. Functions are revoked from `PUBLIC`; grant `EXECUTE` to the roles that need them.

```sql
CREATE EXTENSION pg_cache;
BEGIN;
UPDATE users SET name = 'Kai' WHERE id = 42;
SELECT cache_set('user:42', to_jsonb(u), '10 minutes') FROM users u WHERE id = 42;
COMMIT;                                        -- row and cache change together
SELECT cache_get('user:42');
SELECT cache_add('lock:job:7', 'worker-3', '30 seconds');   -- true for one caller only
SELECT cache_incr('hits:/home');
SELECT * FROM cache_stats();
```

**Use case:** Cache rendered objects, sessions and counters next to the data they come from, without cache invalidation bugs or a separate cache server.

### `pg_kv` — Key-value API on an unlogged table

A key-value API (`kv_set`, `kv_get`, `kv_get_many`, `kv_del`, `kv_add`, `kv_incr`, `kv_expire`, `kv_ttl`, `kv_keys`, `kv_purge_expired`, `kv_flush`) over an unlogged table. Writes skip the WAL, every operation is an ordinary transactional SQL statement, and the table is emptied after a crash, as a cache should be. No preloading is needed, data survives clean restarts, and there is no memory cap other than disk. It is slower than `pg_cache` under heavy update load (each write is a row version that vacuum has to clean up), which makes it a good fit for session stores, idempotency keys and feature flags at moderate rates.

```sql
CREATE EXTENSION pg_kv;
SELECT kv_set('session:9f2c', '{"user":7}', '30 minutes');
SELECT kv_get('session:9f2c');
SELECT kv_incr('signups:2026-11-18');
SELECT cron_schedule('*/5 * * * *', 'SELECT kv_purge_expired()');   -- pg_cronjobs
```

**Use case:** Durable-until-crash key-value data with TTLs, queried and joined with SQL, without running a separate store.

## Query, API & Interfaces

### `pg_gql` — Auto-generated GraphQL API

Auto-generated GraphQL API derived from the database schema, executed entirely in SQL.

```sql
CREATE EXTENSION pg_gql;
SELECT graphql_execute('{ users(limit: 5) { id name } }');
SELECT graphql_schema();
```

**Use case:** Expose your tables as a GraphQL endpoint without writing resolver code.

### `pg_restapi` — Auto-generated REST API

Auto-generated REST API served by a background-worker HTTP server (needs `shared_preload_libraries = 'pg_restapi'`; Linux, macOS and Windows), also callable from SQL. The same server can receive OpenTelemetry traces: set `pg_restapi.otlp_traces_function` (for example to `agenttrace.agenttrace_ingest_otlp`, see `pg_agenttrace`) and `POST /v1/traces` accepts OTLP/HTTP protobuf or JSON bodies, optionally gzip-compressed, behind an optional bearer token (`pg_restapi.otlp_token`). With `pg_restapi.otlp_grpc_port` set (default 0, off; changing it needs a restart), worker 0 (see *Several workers* below) also serves OTLP/gRPC on that port, over HTTP/2 (h2c with prior knowledge, what exporters use for `http://` endpoints, or gRPC over TLS with `pg_restapi.ssl = on`; no extra libraries). It accepts only `opentelemetry.proto.collector.trace.v1.TraceService/Export`, with optional gzip compression when the server is built with zlib, the bearer token in `authorization` metadata, and the same ingest path as `/v1/traces`. HTTP/2 connections stay open between exports and share worker 0's connection slots with HTTP clients (`pg_restapi.max_connections`, default 256 per worker; 56 on Windows); each allows 16 concurrent streams. Other settings: `pg_restapi.port`, `pg_restapi.listen_address` (`*`, `localhost` or an IPv4 address), `pg_restapi.database`, `pg_restapi.schema`, `pg_restapi.default_role` and `pg_restapi.max_body_size` (default 16MB). Table requests always run as an unprivileged role: `pg_restapi.default_role` (the table API is disabled while it is empty), or a role the client names in an `X-PG-Role` header, which must be listed in `pg_restapi.allowed_roles`. Superuser roles are refused. Set `pg_restapi.api_token` to require `Authorization: Bearer <token>` on `/api/` requests. A bearer token that is neither an API key nor a JWT is refused with 401 (`invalid bearer token`, or `missing or invalid bearer token` when it does not match a configured `pg_restapi.api_token`); such a request never runs as `pg_restapi.default_role`.

**Function-call API and API keys** (`pg_restapi` 1.1). `POST /rpc/<function>` calls a SQL function with the JSON body as named arguments, and `GET /rpc` lists the callable functions. Only schemas listed in `pg_restapi.rpc_schemas` are exposed (none by default), and only functions the caller may `EXECUTE`. `pg_restapi_create_key(name, role, expires_in)` issues an API key (`Authorization: Bearer ak_...`) that acts as one non-superuser role on `/rpc` and `/api`; only its SHA-256 hash is stored, and `pg_restapi_revoke_key(name)` revokes it. Errors come back as `{"error", "sqlstate", "detail", "hint"}` with 400, 401, 403, 404 or 503. See **Client SDKs and MCP server** below for the full contract, setup and the Python/TypeScript clients.

```sql
CREATE EXTENSION pg_restapi;
SELECT pg_restapi_create_key('acme-agent', 'acme_agent', '90 days');   -- shown once
SELECT pg_restapi_rpc('graph_cypher', '{"graph": "g", "query": "MATCH (n) RETURN n.name AS name"}');   -- same call from SQL
SELECT pg_restapi_handle('GET', '/api/users');
SELECT * FROM pg_restapi_endpoints();
SELECT * FROM pg_restapi_status();
```

**Use case:** Stand up a CRUD REST API over your schema with no application server, or an OTLP endpoint that writes agent traces straight into the database.

#### Application backend (`pg_restapi` 1.2, `pg_auth`, `pg_storage`)

The `pg_restapi` server provides a complete backend for web and mobile apps over HTTP: tables, authentication, file storage, realtime and functions. Standard JavaScript and Python clients for this REST/Auth/Storage/Realtime API work unchanged: point `createClient(url, key)` at the `pg_restapi` server and use one of its keys:

| Client call | AlohaDB endpoint | Provided by |
|---|---|---|
| `client.from()`, `.rpc()` | `/rest/v1` (table REST API) | `pg_restapi` |
| `client.auth.*` | `/auth/v1` (authentication API) | `pg_auth` |
| `client.storage.*` | `/storage/v1` | `pg_restapi` + `pg_storage` |
| `client.channel()` (postgres_changes, broadcast, presence) | `/realtime/v1/websocket` | `pg_restapi` |
| `client.functions.invoke()` | `/functions/v1/<name>`: database functions | `pg_restapi` |

```
shared_preload_libraries = 'pg_restapi, pg_auth'
wal_level = logical                                   # only for realtime postgres_changes
pg_restapi.port = 8432
pg_restapi.jwt_secret = '...at least 32 characters...'
pg_restapi.default_role = 'anon'
pg_restapi.functions_schema = 'functions'             # enables /functions/v1
pg_restapi.storage_path = '/var/lib/alohadb/storage'  # or storage_backend = 'database' / 's3'
```

```sql
CREATE EXTENSION pg_auth CASCADE;     -- also pgcrypto and pg_restapi; creates anon, authenticated, service_role
CREATE EXTENSION pg_storage;
SELECT auth.sign_api_key('anon');           -- the anon key for createClient()
SELECT auth.sign_api_key('service_role');   -- the service key: server-side only, bypasses RLS
```

**TLS (`https://`, `wss://`).** The `pg_restapi` server speaks TLS itself, with OpenSSL (part of every AlohaDB build): set `pg_restapi.ssl = on` and clients use `https://` URLs, Realtime uses `wss://`, and the OTLP/gRPC port (if any) speaks gRPC over TLS. No proxy is needed.

```
pg_restapi.ssl = on
pg_restapi.ssl_cert_file = '/etc/alohadb/api.crt'   # PEM chain; empty = the server's ssl_cert_file
pg_restapi.ssl_key_file = '/etc/alohadb/api.key'    # PEM, no passphrase; empty = the server's ssl_key_file
#pg_restapi.ssl_min_protocol_version = 'TLSv1.2'    # TLSv1, TLSv1.1, TLSv1.2 (default) or TLSv1.3
#pg_restapi.ssl_ciphers = 'HIGH:!aNULL'             # TLS 1.2 and older; TLS 1.3 uses OpenSSL's suites
#pg_restapi.ssl_groups = 'X25519MLKEM768:X25519:prime256v1'  # key exchange; '' = OpenSSL's defaults
#pg_restapi.ssl_handshake_timeout = 10s             # unfinished handshakes are closed after this
```

All of these settings take effect on reload (`SELECT pg_reload_conf()`). The certificate and key are read again at each reload, so a renewed certificate is used without a restart. Open connections, including Realtime WebSockets, keep their session; new connections get the new certificate. If the files cannot be loaded at a reload, the server logs a warning and keeps the previous certificate (or stays in cleartext if TLS was off). If they cannot be loaded when the worker starts, the worker stops with an error; it never falls back to cleartext. Relative paths are relative to the data directory. Only superusers can set the paths, and the key file must pass the server's own checks: owned by the database user with mode 0600 or less, or by root with 0640 or less. The main port negotiates ALPN `http/1.1` and the gRPC port `h2`; clients without ALPN are accepted. A cleartext HTTP request sent to the TLS port gets a 400 response that tells the client to use `https://`. Key exchange is hybrid post-quantum by default: `pg_restapi.ssl_groups` (like the server's `ssl_groups`) puts X25519 combined with ML-KEM-768 first, so traffic recorded today cannot be decrypted later with a quantum computer, for clients whose TLS library offers it (OpenSSL 3.5 and later, current browsers); other clients use X25519 or P-256. With an OpenSSL older than 3.5 the default falls back to `X25519:prime256v1`. Client renegotiation and TLS compression are disabled, and the server sends `close_notify` when it closes a connection. Connections are kept open between requests (see *Persistent connections* below), so a client pays for the TLS handshake once per connection rather than once per request; clients can also resume TLS sessions with tickets. If AlohaDB is built without OpenSSL, `pg_restapi.ssl = on` is rejected with an error. Behind a TLS-terminating proxy, leave `pg_restapi.ssl` off. Tests: `contrib/pg_restapi/test_tls_http.sh` (curl, openssl s_client, Python and the JavaScript client over https/wss, plus negative tests). The other end-to-end scripts accept an `https://` origin (`RESTAPI_URL`, `RT_URL`, `AUTH_BASE`, together with `CURL_CA_BUNDLE`, `NODE_EXTRA_CA_CERTS` and `SSL_CERT_FILE` for the CA); `KEEP_TLS=1 test_tls_http.sh` leaves TLS on and prints those settings.

**Persistent connections (keep-alive).** HTTP/1.1 connections stay open after a response and serve further requests, which saves the TCP and TLS handshakes; pipelined requests are answered in order. A connection is closed when it has been idle for `pg_restapi.keepalive_timeout` (default `15s`; the response announces it as `Keep-Alive: timeout=15`), after `pg_restapi.keepalive_requests` responses (default 1000), when the client sends `Connection: close` (or speaks HTTP/1.0 without `Connection: keep-alive`), and after a request that could not be read completely (malformed, too large). When all `pg_restapi.max_connections` slots are taken, the connection that has been idle longest is closed to make room for a new client. `pg_restapi.keepalive_timeout = 0` restores one request per connection. Both settings take effect on reload. Slow clients are closed too: a request's headers must arrive within `pg_restapi.request_timeout` (default `30s`, `0` = off, reloadable) of its first byte, and a request body being received or a response being sent must make progress within it, so clients that send or read very slowly cannot hold the connection slots (and their buffers) indefinitely. In a local test over TLS, keep-alive cut the time per request from 2.8 ms to 0.6 ms. Tests: `contrib/pg_restapi/test_keepalive_http.sh` (pipelining, chunked bodies, `Expect: 100-continue`, HTTP/1.0, idle timeout, request limit, eviction; set `TLS_CA` to run it over TLS).

**Several workers.** `pg_restapi.workers` (default `0` = automatic: the number of CPUs, at most 4 and at most a quarter of `max_worker_processes`; changing it needs a restart) sets how many HTTP worker processes run. Each listens on `pg_restapi.port` itself (`SO_REUSEPORT` on Linux, `SO_REUSEPORT_LB` on FreeBSD), the kernel spreads new connections over them, and each serves the requests of its connections with its own database session, so REST, RPC, `/auth/v1` (with its password hashing), storage and functions requests run in parallel instead of one at a time. Worker 0 also runs everything that must exist once: Realtime (a WebSocket upgrade that reaches another worker is handed to worker 0 over a Unix socket in the data directory's `pg_stat_tmp/`: a cleartext connection moves there as a file descriptor, a TLS connection stays with the worker that holds its TLS session, which relays the decrypted bytes), the OTLP/gRPC port, change polling for postgres_changes, `realtime.send()` delivery and the periodic clean-ups; the hourly storage clean-up runs in one worker. Every worker is a background worker counted in `max_worker_processes` (default 8, shared with parallel query, logical replication and the workers of other extensions): raise it by `pg_restapi.workers - 1` when you ask for more workers; workers that do not fit are not started (worker 0 always is) and the server log says so. Per worker are the `pg_restapi.max_connections` slots, the image transformation cache, the JWKS key cache (each worker fetches the key set itself) and TLS session tickets (a resumed session that lands on another worker gets a full handshake). `pg_stat_activity` lists the workers with `backend_type` `pg_restapi` and `application_name` `pg_restapi worker 0`, `pg_restapi worker 1`, ...; each reloads its configuration on `SIGHUP`, and a worker that exits with an error is restarted (after 60 s) while the others keep serving. While worker 0 is down, Realtime upgrades on the other workers are answered with `503`. The first worker to bind the port checks that no other process listens on it, so two servers configured with the same `pg_restapi.port` still fail to start instead of sharing the connections. Elsewhere (macOS, Windows) the kernel does not balance listen sockets shared this way, so one worker runs (logged at startup); `pg_restapi.workers = 1` is the single-worker server of earlier releases everywhere. Tests: `contrib/pg_restapi/test_workers_http.sh` (requests spread over the workers, presence and broadcasts between WebSocket clients accepted by different workers, also over TLS with `TLS_CA`, reload, a terminated worker).

**JSON Web Tokens.** Tokens are HS256, signed with `pg_restapi.jwt_secret`, or RS256 / ES256, signed by an identity provider whose public keys are listed in `pg_restapi.jwt_jwks` (see *Public-key tokens* below). Their `role` claim picks the database role, which must be listed in `pg_restapi.jwt_roles` (default `anon, authenticated, service_role`; superusers are always refused). `exp`, `nbf` and, if `pg_restapi.jwt_aud` is set, `aud` are enforced. Clients send the anon key in the `apikey` header and a user session in `Authorization: Bearer`, which wins when both are present. During the request, the claims are available to SQL as `request.jwt.claims`, `request.jwt.claim.sub`, `.role` and `.email`, and through `auth.uid()`, `auth.role()`, `auth.email()` and `auth.jwt()` when `pg_auth` is installed. `pg_restapi_jwt_sign()` and `pg_restapi_jwt_verify()` sign and check tokens from SQL; signing is not granted to `PUBLIC`.

**Public-key tokens (RS256, ES256).** Tokens issued by another identity provider (any provider that publishes a JWKS, or your own service) can be used directly. List the provider's JSON Web Key Sets and the accepted issuers:

```
pg_restapi.jwt_jwks = 'https://idp.example.com/.well-known/jwks.json, keys/local.json'
pg_restapi.jwt_issuers = 'https://idp.example.com/'   # required: the iss claims accepted for these tokens
pg_restapi.jwt_aud = 'my-api'                               # recommended when the provider serves several apps
#pg_restapi.jwt_jwks_refresh = 10min
```

- **Algorithms:** RS256 (RSA, 2048 to 4096 bits) and ES256 (P-256). Each key is bound to one algorithm when it is loaded; keys whose `alg`, `use` or `key_ops` say otherwise are ignored, and so are other key types. A token is checked only against keys of its own `alg` (and its `kid`, if it has one), so an HS256 token can never be checked with a public key. `none`, other algorithms and tokens with a `crit` header are refused.
- **Claims:** `iss` must be listed in `pg_restapi.jwt_issuers` (`*` accepts any issuer; use it only for keys you control, since the public keys of a shared provider also sign tokens for other applications). `exp`, `nbf`, `aud` and the `role` claim are checked as for HS256 tokens. Most providers need a custom claim to add `role` (for example `"role": "authenticated"`).
- **Key sources:** `https://` URLs are fetched with libcurl (`http://` only for localhost) every `pg_restapi.jwt_jwks_refresh` (default 10 minutes), and again when a token names a key id that is not known yet, so key rotations are picked up; a URL is fetched at most every 30 seconds, and at most every 5 minutes after a failed fetch. URLs with user info (`user@host`) are refused. Files (absolute, or relative to the data directory) are read again when they change; removing a file withdraws its keys. If a source cannot be fetched or parsed, its previous keys stay in use and the server log says why. Keys that cannot be used (an RSA key under 2048 or over 4096 bits, bad key material) are skipped with a warning; the rest of the set loads. A fetch runs while a request waits (5-second timeout), so prefer a file for an identity provider that is slow to answer.
- **SQL:** `pg_restapi_jwt_verify(token)` accepts these tokens too. `pg_restapi_jwt_verify_jwks(token, jwks)` checks a token's signature, `exp` and `nbf` against a key set given as `jsonb` and returns the claims, leaving the other checks to the caller. pg_auth uses it for `signInWithIdToken`.
- HS256 and public-key tokens can be used side by side. Public-key tokens need AlohaDB built with OpenSSL, which every release build is. Tests: `contrib/pg_restapi/test_jwks_http.py`.

**Functions.** `/functions/v1/<name>` calls `<functions_schema>.<name>(request jsonb)` as the caller's role, with dashes in `<name>` turned into underscores. The function can be written in SQL, PL/pgSQL, Python (`pg_python`) or JavaScript (`pg_js`, see below). The `request` argument holds `method`, `path`, `query`, `headers.content-type`, `body` (JSON or text), `claims` and `role`. The return type decides the response: `jsonb`/`json` gives JSON, `text` gives plain text, `bytea` gives binary, and `void` gives 204. Return `pg_restapi_http_response` (`status`, `headers`, `body`) to choose the status and Content-Type yourself.

**JavaScript edge functions.** A function in language `js` gets a fuller `request`: `headers` holds every request header except the credentials the server consumed (`Authorization`, `apikey`, `X-PG-Role`, `Proxy-Authorization`), plus `url` (the full request URL), `rawQuery` and, for a body that is not text, `bodyBase64` (with `body` null). Written as a module, its default export receives a web-platform `Request` and returns a `Response`, whose status, headers (except hop-by-hop, `Content-Length` and CORS headers, which the server sets) and bytes are sent as they are. `alohadb functions new|deploy|list|invoke|delete` manages them from `functions/<name>/index.js`. An exception that escapes the function gives 500 `{"error": "internal error"}` (the message goes to the server log); SQL errors keep their usual status.

```js
// functions/hello/index.js -- alohadb functions deploy hello
export default {
  async fetch(req, env, ctx) {
    const { name } = await req.json();
    const [row] = await sql`select count(*)::int as n from notes where owner = ${ctx.claims.sub}`;
    return Response.json({ hello: name, notes: row.n }, { headers: { 'cache-control': 'no-store' } });
  },
};
```

```sql
CREATE FUNCTION functions.hello(request jsonb) RETURNS jsonb LANGUAGE sql
  AS $$ SELECT jsonb_build_object('hello', request->'body'->>'name', 'user', request->'claims'->>'sub') $$;
-- client.functions.invoke('hello', { body: { name: 'Ada' } })
```

**Migrations and types.** The `alohadb` command (`pip install "alohadb[cli]"`, see `clients/python`) applies SQL migrations with checksums (`alohadb migration new|up|status|repair`), writes a migration from the differences between a database and the migrations (`alohadb db diff`, a catalog-based diff through a temporary shadow database) and deploys pending migrations to another database (`alohadb db push [--dry-run]`). It also generates the `Database` TypeScript type for `createClient<Database>()` (`alohadb gen types typescript`), signs keys (`alohadb gen keys`) and deploys JavaScript edge functions (`alohadb functions new|deploy|list|invoke|delete`).

**Container image and local stack.** `docker/Dockerfile` builds an AlohaDB image from the source tree (released as `ghcr.io/vern-allworks-llc/alohadb`); its entrypoint initializes the database on first start and can enable this backend (`ALOHADB_AUTH=on`, `ALOHADB_STORAGE=on`, `ALOHADB_REALTIME=on`, `ALOHADB_JWT_SECRET`). `docker/compose.yaml`, or `alohadb start|status|stop` with docker or podman, runs a local development stack with SQL on port 54320 and this HTTP API on port 8432. See `docker/README.md`.

**Implementation.** Each piece is a clean-room implementation written from public API documentation. **Not supported:**
- Auth: passkey sign-in (`signInWithPasskey`, `/passkeys`; WebAuthn works as an MFA factor), SAML encrypted assertions and Single Logout.
- A web dashboard.

The sections below list each API in detail.

#### REST API (`/rest/v1`)

`pg_restapi` also serves a table REST API at `/rest/v1`, so standard JavaScript and Python clients for it work unchanged (`client.from(...)`, `client.rpc(...)`). The sections below give its URL syntax, headers, status codes and JSON shapes. Each request runs as one transaction under the role chosen like for the other endpoints: a JWT (HS256, signed with `pg_restapi.jwt_secret`, its `role` claim listed in `pg_restapi.jwt_roles`) in `Authorization: Bearer` or `apikey`, an `ak_` API key, or else `pg_restapi.default_role` as the anonymous role, so table and column privileges and row-level security apply. A JWT's claims are visible as `request.jwt.claims` and `request.jwt.claim.sub`/`.role`/`.email`, so `USING (owner = current_setting('request.jwt.claim.sub', true))` works as an RLS policy. `request.method`, `request.path` and `request.headers` (JSON, lower-case names) are set too. Every identifier is double-quoted and every value is a query parameter, never part of the SQL text. Each read is one SQL statement: embeds become `LEFT JOIN LATERAL` subqueries and `json_agg` builds the response in the database.

```
shared_preload_libraries = 'pg_restapi'
pg_restapi.port = 8432
pg_restapi.jwt_secret = '...at least 32 characters...'   # JWT signing secret
pg_restapi.default_role = 'anon'              # requests without a token
pg_restapi.rest_schemas = 'public'            # exposed schemas; the first is the default ('' disables /rest/v1)
pg_restapi.rest_max_rows = 1000               # cap on rows per read (0 = none)
pg_restapi.rest_aggregates = off              # allow count()/sum()/avg()/min()/max() in select=
```

```js
const client = createClient('http://db-host:8432', ANON_KEY)   // ANON_KEY: a JWT with "role": "anon"
const { data, count } = await client.from('countries')
  .select('name, cities!inner(name, population)', { count: 'exact' })
  .gt('cities.population', 1000000).order('name').range(0, 9)
await client.from('todos').insert({ task: 'write docs' }).select().single()
await client.rpc('search_cities', { q: 'par' }).select('name').limit(5)
```

Supported:

| Area | Syntax |
|---|---|
| Resources | `GET/HEAD/POST/PATCH/PUT/DELETE /rest/v1/<table or view>`; `GET /rest/v1/` = OpenAPI 2.0 (Swagger) of the tables, views and functions the role can use |
| Schemas | `pg_restapi.rest_schemas`; `Accept-Profile` (GET/HEAD) / `Content-Profile` (others) pick one, otherwise 406 `PGRST106`; `Content-Profile` answers when several are exposed |
| `select=` | `*`, columns, `alias:col`, casts `col::text`, JSON paths `col->a->>b` / `col->0`, computed columns (functions taking the row type), quoted names `"a b"`, aggregates `count()`, `col.sum()`, `avg`, `min`, `max` (with `pg_restapi.rest_aggregates`; non-aggregated columns are grouped) |
| Embedding | many-to-one, one-to-many, one-to-one, many-to-many (junction table whose primary key holds both foreign keys), computed relationships (functions `f(parent) RETURNS SETOF other`), views (through the foreign keys of the table a view selects from, one level), `alias:rel(...)`, hints `rel!fk_name`, `rel!column`, `rel!junction`, `!inner` / `!left`, nested embeds, `rel()` (filter only), spread `...rel(cols)` for to-one, `rel=is.null` / `rel=not.is.null`; ambiguity gives 300 `PGRST201` with the candidates |
| Filters | `eq neq gt gte lt lte like ilike match imatch in is isdistinct fts plfts phfts wfts` (with `(config)`), `cs cd ov sl sr nxr nxl adj`, `not.`, quantifiers `eq(any).{a,b}` / `like(all).{...}`, on JSON paths too; `or=(...)`, `and=(...)`, `not.or=`, nested `and(...)`/`or(...)`, double-quoted values (`"a,b"`, `\"`); `like` takes `*` for `%`; embedded `rel.col=...`, `rel.or=(...)` |
| Order / paging | `order=col.desc.nullslast,data->>k`, `rel.order=`, `limit`, `offset`, `rel.limit`, `rel.offset`, `Range: 0-9` (+ `Range-Unit`), `Content-Range: 0-9/123`, 206 for partial results, 416 `PGRST103` past the end |
| `Prefer` | `count=exact\|planned\|estimated`, `return=minimal\|headers-only\|representation`, `resolution=merge-duplicates\|ignore-duplicates`, `missing=default`, `params=single-object`, `tx=rollback`, `handling=strict` + `max-affected=N` (`PGRST124`), `timezone=`; `Preference-Applied` echoes what was applied |
| Writes | insert of an object or array (`columns=`, otherwise all objects need the same keys: `PGRST102`), upsert with `on_conflict=` (default: primary key), `PATCH` / `DELETE` with filters (and `order` + `limit` on tables), `PUT` single-row upsert by the full primary key (`PGRST105`, `PGRST115`), `Location` for `return=headers-only`, `select=` (with embeds) on the returned rows |
| Accept | `application/json`, `application/vnd.pgrst.object+json` (exactly one row, else 406 `PGRST116`; mutations roll back), `application/vnd.pgrst.array+json`, `;nulls=stripped` on either, `text/csv` |
| RPC | `POST /rest/v1/rpc/<fn>` with named arguments, a single unnamed `json`/`jsonb` argument (or `Prefer: params=single-object`), variadic arguments; `GET`/`HEAD` with query-string arguments in a read-only transaction (writes give 405 `25006`); set-returning and table functions take `select`, filters, `order`, `limit` and embeds; scalar results come back as the value, `void` as 204; `response.status` / `response.headers` set by the function are applied; `RAISE SQLSTATE 'PGRST' USING message = '{"code":..,"message":..}', detail = '{"status":402,"headers":{..}}'` sets a custom error |
| Errors | `{"code","details","hint","message"}`: `PGRST100` parse errors (400), `PGRST2xx` schema cache misses (`PGRST205` unknown table, `PGRST202` unknown function: 404), SQLSTATEs mapped to HTTP statuses (`42501` 401 for the anonymous role / 403 otherwise, `23505`/`23503` 409, `42P01`/`42883` 404, `25006` 405, `P0001` 400, ...), JWT errors `PGRST301` (401) |

Limitations: no ordering by an embedded column (`order=rel(col)`), no `application/geo+json`, `application/vnd.pgrst.plan` (`explain()`) or `Prefer: params=multiple-objects` (array bodies for RPC); a single unnamed `text`/`bytea` RPC argument does not take the raw body; RPC only by `POST`/`GET`/`HEAD`; aggregates cannot be combined with `*` or embeds in the same level (`rel(count)` works); computed relationships are not available on the rows a mutation returns; CSV renders arrays and JSON values in JSON form; one level of views for relationship detection, by column name; pre-request hooks and role-specific settings are not applied. CORS preflight (`OPTIONS`) is answered for every path with a fixed list of allowed headers. The relationship and function lookups read the catalogs on every request (there is no schema cache to reload). Tests: `contrib/pg_restapi/test_postgrest_http.sh` (curl edge cases, then the JavaScript and Python client tests `postgrest/js_client_test.mjs` and `postgrest/py_client_test.py` against `postgrest/setup.sql`) and `contrib/pg_restapi/fuzz/run_pgrst_fuzz.sh` (parser unit tests and fuzzing, natively and under valgrind).

#### Realtime WebSocket endpoint (`pg_restapi` 1.2)

`GET /realtime/v1/websocket` speaks a realtime protocol of Phoenix channels over WebSocket (RFC 6455), so standard JavaScript clients for it work unchanged: `client.channel(...).on('postgres_changes', ...)`, `.on('broadcast', ...)`, `.send(...)`, presence `track()`/`untrack()`/`presenceState()`, private channels and token refresh. Both serializers are supported (`vsn=1.0.0` JSON objects and `vsn=2.0.0` JSON arrays plus binary broadcast frames, which current JavaScript clients use). It runs inside the same background worker as the REST API: no extra process or port.

```js
const client = createClient('http://db-host:8432', ANON_JWT, { accessToken: async () => userJwt })
await client.realtime.setAuth()            // join with the user's token, not just the apikey
client.channel('todos')
  .on('postgres_changes', { event: '*', schema: 'public', table: 'todos', filter: 'list_id=eq.7' },
      (p) => console.log(p.eventType, p.new, p.old))
  .subscribe()
const room = client.channel('room1', { config: { broadcast: { self: true, ack: true }, presence: { key: 'alice' } } })
room.on('broadcast', { event: 'cursor' }, (m) => draw(m.payload))
    .on('presence', { event: 'sync' }, () => show(room.presenceState()))
    .subscribe(async (s) => { if (s === 'SUBSCRIBED') { await room.track({ name: 'Alice' }); await room.send({ type: 'broadcast', event: 'cursor', payload: { x: 1 } }) } })
```

**Setup.** In `postgresql.conf`: `shared_preload_libraries = 'pg_restapi'`, `wal_level = logical` (only needed for postgres_changes), `pg_restapi.jwt_secret` (HS256, 32+ characters) and `pg_restapi.jwt_roles = 'anon, authenticated'`; then `CREATE EXTENSION pg_restapi` (or `ALTER EXTENSION pg_restapi UPDATE`). Sign tokens with `pg_restapi_jwt_sign('{"role": "authenticated", "sub": "<user id>", "exp": ...}')` or use your auth server's tokens with the same secret. The `apikey` URL parameter (the anon key) authenticates the connection; a channel's `access_token` (the JavaScript client sends the user session's token) overrides it. Authentication is the REST API's: a JWT (role from its `role` claim, claims available to SQL as `request.jwt.claims` and `request.jwt.claim.sub/role/email`), an `ak_` API key, or `pg_restapi.default_role`; superuser roles are refused. When a token's `exp` passes, its channels get a `system` error and are closed unless the client refreshed the token (`access_token` message, which the JavaScript client sends on `setAuth()`).

**Postgres changes.** Opt tables in by adding them to the publication: `ALTER PUBLICATION supabase_realtime ADD TABLE todos;` (the extension creates the publication; `pg_restapi.realtime_publication` names another). Subscriptions take `event` (`INSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, `*`), `schema`, `table` (or `*`) and an optional `filter` `column=op.value` with `eq`, `neq`, `lt`, `lte`, `gt`, `gte`, `in.(a,b)`, `like`, `ilike`, `is`, `match`, `imatch`, `isdistinct`, a `not.` prefix and several comma-separated conditions (AND); values are compared with the column's type. Payloads have the shape `{schema, table, commit_timestamp, eventType, new, old, errors}` with typed JSON values. Changes are captured by logical decoding: while anyone is subscribed the worker holds a *temporary* `pgoutput` replication slot (`pg_restapi_realtime_<pid>`, prefix `pg_restapi.realtime_slot`, dropped when the worker exits or after `pg_restapi.realtime_slot_idle_timeout`, default 60 s, without subscribers) and polls it every `pg_restapi.realtime_poll_interval` (default 100 ms) when WAL has moved. Changes arrive per transaction in commit order; changes made while nobody is subscribed are not replayed. Each change is checked for each subscriber identity (role + JWT claims) by evaluating the table's SELECT RLS policies for that role, the subscription filters and column privileges over the decoded row, as that role, in a rolled-back subtransaction: a subscriber only receives rows it could `SELECT`, and never columns it has no SELECT privilege on (a filter on such a column is refused at join). `old` carries what `REPLICA IDENTITY` provides (set it to `FULL` for complete old rows); with RLS in force it only carries the primary key, and deletes on RLS tables are only filtered by policy with `REPLICA IDENTITY FULL` (otherwise they go out with just the key to everyone who may read the table). **`TRUNCATE`** of a published table goes to subscriptions with event `TRUNCATE` or `*` on that table (in commit order with the other changes) whose role has `SELECT` on the table (or on any of its columns), with `eventType: 'TRUNCATE'`, empty `new`/`old` and the columns the role may see; no row data is involved, so RLS policies do not apply, and filtered subscriptions receive it too (the rows they were watching are gone). The JavaScript client dispatches it to `'*'` listeners and to `.on('postgres_changes', { event: 'TRUNCATE', ... })` (not in its TypeScript event type: cast it).

**Broadcast and presence** are kept in the memory of worker 0, which serves every Realtime session (one server; state is rebuilt when clients reconnect). Broadcast supports `self` and `ack`. From SQL, `realtime.send(payload jsonb, event text, topic text, private boolean DEFAULT true)` broadcasts to channel `topic` when the transaction commits (nothing is sent on rollback; not allowed in prepared transactions) and stores the message in `realtime.messages` (its `id` is the broadcast's `meta.id`); it is not granted to PUBLIC. `realtime.broadcast_changes(topic, event, operation, table, schema, new, old, level DEFAULT 'ROW')` sends a row change `{schema, table, operation, record, old_record}` from a trigger (to a private channel). **Private channels** (`config: { private: true }`) are authorised with RLS policies on `realtime.messages`: `SELECT` lets a user receive and `INSERT` lets it send, per `realtime.topic()` and `extension` (`'broadcast'` or `'presence'`):

```sql
CREATE POLICY members_read ON realtime.messages FOR SELECT TO authenticated
  USING (realtime.topic() = 'room:' || (current_setting('request.jwt.claims', true)::jsonb ->> 'team'));
CREATE POLICY members_write ON realtime.messages FOR INSERT TO authenticated
  WITH CHECK (realtime.topic() LIKE 'room:%' AND extension = 'broadcast');
```

**Broadcast replay.** A private channel can ask for the stored broadcasts of its topic when it joins: `client.channel('room:7', { config: { private: true, broadcast: { replay: { since: Date.now() - 3600_000, limit: 10 } } } })`. Right after the join reply it receives the newest `limit` messages (default and maximum 25) inserted since `since` (milliseconds since the Unix epoch), oldest first, as ordinary broadcasts with `meta: { replayed: true, id }`. The messages are read from `realtime.messages` as the joining user (its role, JWT claims and `realtime.topic()`), so the table's `SELECT` policies decide row by row what is replayed (a policy may look at `event` or `payload`); only `private` broadcast rows are replayed, and at most half of `pg_restapi.realtime_max_buffer` of them. Replay on a public channel is refused (the JavaScript client refuses it before sending; the server answers `UnableToReplayMessages`), as is an invalid `since`/`limit`. Messages come from `realtime.send()`/`realtime.broadcast_changes()` and from client broadcasts sent with `persist` (`channel.send({ type: 'broadcast', event, payload, persist: true })` or `persist: { ttl: seconds }`, vsn 2.0.0, JSON payloads, private channels whose user may `INSERT`; the error text is returned to `send()` otherwise; `httpSend()` is not available: there is no REST broadcast endpoint). Retention: about once a minute (and when the setting changes) the worker deletes messages older than `pg_restapi.realtime_message_retention` (default 3 days; 0 keeps them) and persisted messages past their ttl (`expires_at`), 10000 rows per batch. **`replication_ready`**: `config: { broadcast: { replication_ready: true } }` gets a `system` message `{ extension: 'system', status: 'ok', message: 'Replication connection established' }` after the join (database broadcasts reach the worker through shared memory, ready as soon as it runs).

**Compression.** permessage-deflate (RFC 7692) is negotiated when the client offers it (browsers, Node's built-in WebSocket and the `ws` package do) and pg_restapi was built with zlib; `pg_restapi.realtime_compression = off` disables it. The server always answers with `server_no_context_takeover; client_no_context_takeover` (and honours `server_max_window_bits`; offers below 9 bits, with unknown or repeated parameters are declined), so compression keeps no per-connection state: one inflate and one deflate stream serve every connection. Messages from 128 bytes are sent compressed when that makes them smaller (a broadcast fanned out to many connections is compressed once). Received compressed messages are limited by `pg_restapi.realtime_max_message_size` both compressed and decompressed: inflation stops at the limit and the connection is closed with 1009, so a decompression bomb costs at most that much memory; corrupt data, a client keeping its compression context, or invalid UTF-8 after decompression close it with 1007.

**Limits and settings** (all reloadable): `pg_restapi.max_connections` (default 256, read at worker start; WebSocket clients hold a slot of worker 0; Windows is limited to 56 by `WaitForMultipleObjects()`), `pg_restapi.realtime` (on), `pg_restapi.realtime_max_message_size` (1MB per received message), `pg_restapi.realtime_max_buffer` (4MB of unsent data per connection: a client that does not keep up is disconnected instead of slowing the worker), `pg_restapi.realtime_max_channels` (100 per connection), `pg_restapi.realtime_max_events_per_second` (100 messages per connection; excess is dropped), `pg_restapi.realtime_heartbeat_timeout` (60 s without any message closes the connection; the JavaScript client sends a heartbeat every 25 s), `pg_restapi.realtime_max_changes_per_poll` (1000), `pg_restapi.realtime_message_retention` (3 days), `pg_restapi.realtime_compression` (on) and `pg_restapi.realtime_max_record_size` (1MB; larger records are sent empty with `errors: "Error 413: Payload Too Large"`). With `pg_restapi.ssl = on` the endpoint is `wss://` (see *TLS* above). All Realtime sessions are served by worker 0 (see *Several workers*): each change costs one SQL check per distinct subscriber identity, so very large fan-outs of postgres_changes are better served by Broadcast from a trigger (`realtime.send`). Tests: `contrib/pg_restapi/realtime_test/test_realtime.sh` (JavaScript client end to end, 146 checks: postgres_changes incl. TRUNCATE, broadcast, presence, replay, persist, retention, compression, tokens, 270 sockets, slow clients, server restart), `contrib/pg_restapi/fuzz/run_ws_fuzz.sh` (frame parser, permessage-deflate negotiation and (de)compression fuzzing, also under valgrind).

### Client SDKs

Agents reach AlohaDB over HTTP through the `pg_restapi` function-call API: `POST /rpc/<function>` with a JSON object of named arguments calls a SQL function (set-returning functions answer with an array of row objects, scalar ones with the value), and `GET /rpc` lists the callable functions with their arguments. Only functions in the schemas listed in `pg_restapi.rpc_schemas` are reachable, and only those the caller's role may EXECUTE. Requests authenticate with an API key (`Authorization: Bearer ak_...`) that acts as one non-superuser role; only the key's SHA-256 hash is stored. Errors come back as `{"error", "sqlstate", "detail", "hint"}` with status 400 (bad input, or the function raised), 401 (bad key), 403 (privilege, or another tenant: SQLSTATE 42501), 404 (unknown function or no EXECUTE), 503 (retryable: serialization failure, deadlock, lock timeout) or 500. The SDKs in `clients/` wrap this API:

| Package | Contents |
|---|---|
| `clients/python` (`alohadb`) | sync and async client (Python 3.9+, one dependency: httpx) and the `alohadb` command-line tool for local development |
| `clients/typescript` (`@alohadb/client`) | TypeScript client with no runtime dependencies (global `fetch`, Node 18+), ESM + type declarations |
| `clients/examples` | OpenTelemetry setup for agents |

Both clients have the same surface: `rpc()` and `functions()`; `graph` (`graph_cypher` reads, `graph_cypher_exec` writes); `traces` (trace summaries, span tree, rollups, cost, and `otel_config()` for the OpenTelemetry exporter); typed errors by status and SQLSTATE; and automatic retries of 503 responses with exponential backoff. Agent memory (`memory`) and document extraction (`extract`) come with the AlohaDB Pro client packages, which extend these clients; on the open-source clients `db.memory` raises an error that says so.

**Server setup.** In `postgresql.conf` (the RPC API is off while `rpc_schemas` is empty; add `agenttrace` to expose the trace analysis functions):

```
shared_preload_libraries = 'pg_restapi'
pg_restapi.port = 8432
pg_restapi.rpc_schemas = 'public, agenttrace'
pg_restapi.default_role = ''                  # API keys only: no anonymous requests
```

Then create a role per application (or per tenant) with the privileges it needs, and issue a key. A key acts as that one role, so ordinary grants and row-level security decide what a client can reach.

```sql
CREATE EXTENSION pg_restapi;  CREATE EXTENSION pg_graph;  CREATE EXTENSION pg_agenttrace;
CREATE ROLE acme_agent;
SELECT agenttrace.agenttrace_grant_reader('acme_agent');     -- optional: trace analysis
SELECT pg_restapi_create_key('acme-prod', 'acme_agent');     -- returns ak_... once; optional expiry: , '90 days'
SELECT pg_restapi_revoke_key('acme-prod');                   -- later, to revoke it
```

Graph writes through `graph_cypher_exec` need ordinary table privileges on the label tables (`GRANT SELECT, INSERT, UPDATE, DELETE ON ... TO acme_agent`).

**Python:**

```
pip install alohadb
```

```python
from alohadb import AlohaDB

db = AlohaDB("http://db-host:8432", api_key="ak_...")   # or ALOHADB_URL / ALOHADB_API_KEY
db.rpc("my_function", x=1)                                         # any function in rpc_schemas
rows = db.graph.cypher("org", "MATCH (p:Person) RETURN p.name AS name LIMIT 5")
env = db.traces.otel_config("otlp-token", service_name="my-agent")   # OTEL_EXPORTER_OTLP_* variables
```

`AsyncAlohaDB` has the same methods as coroutines. Errors are `BadRequest`, `AuthenticationError`, `PermissionDenied`, `NotFound`, `RetryableError` and `ServerError`, with `.sqlstate`, `.detail` and `.hint`.

**TypeScript:**

```ts
import { AlohaDB } from "@alohadb/client";
const db = new AlohaDB({ baseUrl: "http://db-host:8432", apiKey: "ak_..." });
const rows = await db.graph.cypher("org", "MATCH (p:Person) RETURN p.name AS name LIMIT 5");
await db.rpc("my_function", { x: 1 });
```

Details: `clients/python/README.md`, `clients/typescript/README.md`.

### `pg_storage` — file storage (`/storage/v1`)

`pg_restapi` serves a file storage API at `/storage/v1`, so standard JavaScript clients for it work unchanged: `client.storage` bucket calls (`listBuckets`, `getBucket`, `createBucket`, `updateBucket`, `emptyBucket`, `deleteBucket`) and file calls (`upload` and `update` with strings, `Buffer`s, `Blob`s or `FormData`, `upsert`, `contentType`, `cacheControl`, `metadata`; `download`, `info`, `exists`, `list`, `listV2`, `move`, `copy`, `remove`, `createSignedUrl(s)`, `createSignedUploadUrl` / `uploadToSignedUrl`, `getPublicUrl`), including image transformations (`transform` options, `/render/image/...`; see below). It also answers HEAD, `Range` (single ranges, 206/416), `If-None-Match` (304), `download=<name>` and resumable uploads over the tus 1.0 protocol (`/storage/v1/upload/resumable`, with the creation, creation-defer-length, termination and concatenation extensions, so tus clients can defer the upload length and upload in parallel). It is a clean-room implementation written from public API documentation.

The schema comes from the SQL-only `pg_storage` extension: `storage.buckets` (`id`, `name`, `owner`, `owner_id`, `public`, `file_size_limit`, `allowed_mime_types`, `created_at`, `updated_at`), `storage.objects` (`id`, `bucket_id`, `name`, `owner`, `owner_id`, `metadata` with `size`, `mimetype`, `cacheControl`, `eTag`, `lastModified`, `contentLength`; `user_metadata`, `version`, `created_at`, `updated_at`, `last_accessed_at`, `path_tokens`) and the policy helpers `storage.foldername(name)`, `storage.filename(name)` and `storage.extension(name)`. Row-level security is on for both tables, and every request runs as its authenticated role (the `apikey` header and `Authorization: Bearer` JWT, an `ak_` API key, or `pg_restapi.default_role`, as for the rest of `pg_restapi`), so your policies decide everything; a role with `BYPASSRLS` (such as `service_role`) sees all. Superuser roles are refused. The JWT's claims are available as `request.jwt.claims` and `request.jwt.claim.sub` / `.role` / `.email`, and uploads record `sub` as the owner. What each call needs: upload `INSERT` (with `upsert` also `SELECT` and `UPDATE`), update and move `SELECT` and `UPDATE`, download, info, list and signing `SELECT`, remove `SELECT` and `DELETE`, copy `SELECT` on the source and `INSERT` on the target; bucket calls the same on `storage.buckets`.

```
shared_preload_libraries = 'pg_restapi'
pg_restapi.jwt_secret = '...at least 32 characters...'   # JWTs; also signs signed URLs
pg_restapi.storage_path = '/srv/alohadb-storage'         # absolute; the server must own it
pg_restapi.storage_max_file_size = '50MB'                # global object limit (default 50MB, max 512MB)
#pg_restapi.storage_backend = 'database'                 # bytes in storage.object_blobs instead of files
#pg_restapi.storage_image_transformation = off           # image transformations (default on)
#pg_restapi.storage_image_max_megapixels = 25            # largest source image transformed (1-110)
#pg_restapi.storage_image_max_source_size = '25MB'       # largest stored object transformed
#pg_restapi.storage_image_cache_size = '16MB'            # cache of transformed images; 0 disables it
```

Or keep the bytes in S3 or any S3-compatible object store; this needs a server built with libcurl:

```
pg_restapi.storage_backend = 's3'
pg_restapi.storage_s3_endpoint = 'https://s3.example.com'                     # empty: AWS (https://s3.<region>.amazonaws.com)
pg_restapi.storage_s3_region = 'auto'                    # signing region (default us-east-1)
pg_restapi.storage_s3_bucket = 'my-app-storage'
pg_restapi.storage_s3_prefix = 'prod'                    # optional key prefix
#pg_restapi.storage_s3_url_style = 'path'                # path, virtual or auto (virtual for AWS, else path)
pg_restapi.storage_s3_access_key_id = 'AKIA...'          # empty: AWS_ACCESS_KEY_ID of the server's environment
pg_restapi.storage_s3_secret_access_key = '...'          # empty: AWS_SECRET_ACCESS_KEY; always shown as ********
#pg_restapi.storage_s3_session_token = '...'             # temporary credentials (or AWS_SESSION_TOKEN)
#pg_restapi.storage_s3_timeout = '30s'                   # per S3 request (connecting: at most 10s)
#pg_restapi.storage_s3_part_size = '16MB'                # multipart part size (5MB-512MB)
```

```sql
CREATE ROLE anon NOLOGIN;  CREATE ROLE authenticated NOLOGIN;  CREATE ROLE service_role NOLOGIN BYPASSRLS;
CREATE EXTENSION pg_storage;      -- grants the three roles access to storage.buckets/objects (create them first)
SELECT pg_restapi_jwt_sign('{"role": "anon"}');           -- the "anon key" for createClient()
SELECT pg_restapi_jwt_sign('{"role": "service_role"}');   -- the service key (keep it secret)

-- every signed-in user owns the folder named after their user id
CREATE POLICY "read own" ON storage.objects FOR SELECT TO authenticated
  USING (bucket_id = 'avatars' AND (storage.foldername(name))[1] = (SELECT auth.uid())::text);
CREATE POLICY "upload own" ON storage.objects FOR INSERT TO authenticated
  WITH CHECK (bucket_id = 'avatars' AND (storage.foldername(name))[1] = (SELECT auth.uid())::text);
CREATE POLICY "delete own" ON storage.objects FOR DELETE TO authenticated
  USING (bucket_id = 'avatars' AND owner_id = (SELECT auth.uid())::text);
CREATE POLICY "list buckets" ON storage.buckets FOR SELECT TO anon, authenticated USING (true);
```

`auth.uid()` comes from `pg_auth`. Without it, `current_setting('request.jwt.claim.sub', true)` gives the same value.

```js
const client = createClient('http://db-host:8432', ANON_KEY);   // sign-in session or user JWT as Authorization
await client.storage.createBucket('avatars', { public: false, fileSizeLimit: '2MB', allowedMimeTypes: ['image/*'] }); // with the service key
await client.storage.from('avatars').upload(`${userId}/me.png`, file, { contentType: 'image/png', upsert: true });
const { data } = await client.storage.from('avatars').createSignedUrl(`${userId}/me.png`, 3600);
```

Bytes are stored under `pg_restapi.storage_path/<database oid>/<id prefix>/<object id>/<version>`: object names never reach the file system, so there is no path traversal; files are opened without following symlinks. A write stores the bytes first (temporary file, `fsync`, rename), then commits the row in the same request's transaction; the replaced or deleted version is removed after the commit, and a new file is removed if the transaction fails. A crash in between can only leave an unreferenced file, which `storage.gc(min_age interval)` (superusers; the worker also runs it about once an hour) deletes, together with unreferenced `storage.object_blobs` rows and abandoned resumable uploads (after a day). Because files are bound to the object's id, a user who may `UPDATE` a row cannot point it at another object's bytes. With `pg_restapi.storage_backend = 'database'` the bytes live in `storage.object_blobs` (uncompressed TOAST, so range reads stay cheap) and everything is transactional; that suits small deployments. Copies are hard links.

**S3 backend.** With `pg_restapi.storage_backend = 's3'` the bytes go to `pg_restapi.storage_s3_bucket` under the key `<storage_s3_prefix>/<database oid>/<id prefix>/<object id>/<version>`; metadata stays in `storage.objects` exactly as with the other backends, so listings, policies and signed URLs never touch S3. Requests are signed with AWS Signature Version 4 (implemented in `pg_restapi` on OpenSSL's SHA-256/HMAC) and sent with libcurl, path-style or virtual-hosted. Objects up to `storage_s3_part_size` are one `PutObject` (with `Content-MD5`), larger ones a multipart upload; downloads are `GetObject` with the requested `Range` (HEAD first, for the size), copies are server-side `CopyObject` (multipart copy above 5GB), moves only rename the row, and removing many objects is one `DeleteObjects` per 1000 keys. The `eTag` is the MD5 of the bytes, except for resumable uploads that reached S3 in several parts, which get S3's multipart ETag (`"<md5>-<parts>"`). Consistency: the database is the truth. Every write goes to a new, unique key and completes in S3 *before* the row that points at it commits; if the transaction then fails the new key is deleted, and the bytes a committed update or delete replaced are deleted after the commit. Whatever a crash, a timeout or an unreachable S3 leaves behind is only an unreferenced key or an abandoned multipart upload, never a row without bytes; `storage.gc()` (and the hourly pass of the worker) lists the database's key prefix, deletes keys no row references that are older than `min_age`, and aborts multipart uploads no resumable upload references (it lists at most 100,000 keys per call, 10,000 per hourly pass, and never touches keys outside `<prefix>/<database oid>/`). Each S3 request is bounded by `storage_s3_timeout` and aborted on shutdown, response bodies are capped, redirects are not followed; S3 being unreachable, timing out or answering 5xx/429 gives `503 StorageUnavailable` (retryable, logged), other S3 errors (such as a signature mismatch) `500` with S3's error code in the server log. The secret access key and session token always read `********` in `SHOW`/`pg_settings`, so a configuration reload never logs them either; they never appear in messages. Reads look for a version in the file store, then the database, then S3, so changing `storage_backend` keeps old objects readable. Without libcurl at build time the `s3` setting is accepted but requests answer `501 NotSupported`.

**Resumable uploads.** `POST /storage/v1/upload/resumable` with `Upload-Length` (or `Upload-Defer-Length: 1`, the length then comes with a later `PATCH`) and `Upload-Metadata` (`bucketName`, `objectName`, `contentType`, `cacheControl`, `metadata`; `x-upsert` header) creates an upload; `PATCH` appends a chunk at `Upload-Offset`, `HEAD` reports progress and `DELETE` terminates it. With `Upload-Concat: partial` an upload is one part of a parallel upload: it never becomes an object by itself (`bucketName`/`objectName` are optional; partial uploads without them are checked only against the global size limit, and together may hold at most `storage_max_file_size` per role and user). `Upload-Concat: final;<url> <url> ...` (with the bucket and object metadata, without a length) then creates the object from finished partial uploads in that order, and they are gone afterwards. Every request must come from the role and user that created the upload; size limits (global, bucket, `allowed_mime_types`) are checked at creation, on each chunk of a deferred-length upload and on the final concatenation, and the object is created as the uploader's role, so `storage.objects` policies apply exactly as for a plain upload. Each role and user may have 100 uploads in progress (429 beyond), and uploads expire after a day. The bytes collect where the backend chosen at creation keeps them: a file in `<storage_path>/<database oid>/uploads` (file), rows of `storage.resumable_upload_chunks` (database), or an S3 multipart upload whose parts are sent as chunks arrive (s3: only a tail under S3's 5MB part minimum waits in `resumable_upload_chunks`). Finishing never reads the whole object into memory: a file is hard-linked or streamed, an S3 upload is completed at the object's key, and an S3 concatenation copies parts server-side (`UploadPartCopy`) and gathers small pieces into parts of `storage_s3_part_size`.

**Limits.** Object names are 1-1024 bytes of valid text without control characters or backslashes, and `/`-separated segments that are not empty, `.` or `..`; bucket ids are 1-100 letters, digits, `.`, `_` or `-` and not one of the route words (`list`, `sign`, `public`, ...). Uploads are limited by `pg_restapi.storage_max_file_size` and the bucket's `file_size_limit` (413), and by its `allowed_mime_types` (`type/subtype` or `type/*`, 415). The HTTP worker buffers whole requests and responses in memory, so `/storage/v1/` requests may be as large as `storage_max_file_size` plus 1MB even above `pg_restapi.max_body_size`; keep that in mind with up to 64 concurrent connections, and prefer resumable uploads (each chunk is one request) for large files. Larger downloads can be fetched in parts with `Range`. Signed URLs and signed upload URLs (valid two hours) are HS256 tokens bound to bucket, path and expiry, signed with a key derived from `pg_restapi.jwt_secret` (so they are never valid login tokens, and rotating the secret revokes them); a signed upload creates the object with the signer as owner and the signer's upsert choice (signing with `upsert` for an existing object needs the signer's `SELECT` and `UPDATE` rights on it). Downloads carry `X-Content-Type-Options: nosniff`, `Content-Security-Policy: default-src 'none'; sandbox` and a `Content-Disposition` (`inline`, or `attachment` with `download`), so an uploaded HTML file cannot run script in the API's origin. Errors are `{"statusCode", "code", "error", "message"}` (e.g. 404 `NoSuchKey`, 409 `Duplicate`, 403 `AccessDenied`), as storage-js expects. Requests are served one at a time by the worker, like the rest of `pg_restapi`.

**Image transformations.** `getPublicUrl(path, { transform })`, `download(path, { transform })` and `createSignedUrl(path, expiresIn, { transform })` work as well. They use `GET /storage/v1/render/image/public/<bucket>/<path>`, `/render/image/authenticated/<bucket>/<path>` and `/render/image/sign/<bucket>/<path>?token=`. The transform parameters on `/object/public|authenticated/...` downloads are applied too. Access checks are the same as for the plain object routes: public buckets only for `public`, your row-level security policies for `authenticated`, and the signed token for `sign`. The transformation is part of a signed token, so it cannot be changed in the URL (400). A transform token does not fetch the original, and a plain token does not cover a transformation.

The parameters are:
- `width` and `height`: integers 1-3000.
- `resize`: `cover` (the default) fills the box and crops the centre, `contain` fits inside it, and `fill` stretches to exactly `width`×`height`. With only one dimension, the aspect ratio is kept. `cover`, `contain` and single-dimension requests never enlarge the image.
- `quality`: 20-100, default 80. It applies to JPEG and WebP output.
- `format`: `origin` keeps the source format. Without `format`, the result is WebP when the request's `Accept` header lists `image/webp` (as browsers send), otherwise the source format. `webp`, `jpeg` and `png` may also be named; JPEG output flattens transparency onto white.

Invalid parameters answer 400. Responses carry `Vary: Accept`, the object's `Cache-Control` and `Last-Modified`, and the same `nosniff`/CSP/`Content-Disposition` headers as downloads. Pixels are resampled with a separable Lanczos-3 filter on premultiplied alpha, so transparent pixels do not bleed colour. Large reductions first average integer blocks of pixels (alpha-weighted), and JPEGs are decoded at 1/2, 1/4 or 1/8 scale when that is enough. The EXIF orientation of JPEGs is applied. Metadata (EXIF including GPS, ICC profiles, text chunks) is not copied to the output.

**Formats and patents.** Only royalty-free formats are read and written: JPEG (baseline JPEG patents have expired; libjpeg-turbo, IJG/BSD licences), PNG (libpng) and WebP (libwebp, BSD licence with Google's royalty-free patent grant). AVIF, HEIF/HEIC and JPEG XL are refused on input and output: AVIF and HEIC are built on AV1 and HEVC video coding, which have patent pools and licensing claims around them. JPEG XL is not needed for compatibility. GIF, BMP, TIFF, SVG and animated WebP are also refused (415). Each codec library is optional at build time: meson uses `dependency(..., required: false)` and the PGXS Makefile uses pkg-config, or `make RESTAPI_IMAGE_CODECS=no` builds without codecs. A format whose library is missing answers 415, and a server without any codec answers 501.

**Safety.** The worker transforms one image at a time, inside the database server, so the limits are strict:
- **Size limits.** Objects above `pg_restapi.storage_image_max_source_size` (default 25MB) answer 413. So do images whose header declares more than `pg_restapi.storage_image_max_megapixels` (default 25; decoding takes 4 bytes per pixel) or a side over 65535. These checks run before any pixel memory is allocated, so a 400-megapixel PNG of a few kilobytes is refused at once.
- **Decoder bounds.** libpng's ancillary-chunk memory and count, libjpeg's working memory and its number of progressive scans are bounded.
- **Error handling.** Corrupt or truncated images answer 422 (`InvalidImage`). JPEGs with recoverable corrupt data are decoded like browsers do, up to 1000 warnings. libpng and libjpeg errors longjmp back to the codec function, which frees the library state and buffers. No PostgreSQL error is raised while library frames are on the stack, and allocations there do not throw.
- **Cache and switch.** Results are kept in a per-worker LRU cache of `pg_restapi.storage_image_cache_size`, keyed by object id and version, so they never go stale. `pg_restapi.storage_image_transformation = off` answers 501.
- **Cost.** A large output, such as 3000×3000 WebP at quality 100, takes about a second of a worker's time, and the other requests of that worker wait meanwhile. Put a caching proxy or CDN in front for heavy public traffic.

Tests: `contrib/pg_restapi/test_storage_image.sh <http-port> <node_modules> <python-with-Pillow>` (JavaScript client; every result is decoded to check its format and size) and `contrib/pg_restapi/fuzz/run_image_fuzz.sh <workdir> <python-with-Pillow>` (mutation fuzzing of the codecs, natively and under valgrind with leak checking, seeded with valid, truncated, corrupt, bomb and unsupported images).

**Not supported:** object versioning (`versionId`), the S3 protocol endpoint, bucket lifecycle rules, analytics and vector buckets, CDN cache purging, `last_accessed_at` updates on reads, multi-range requests (answered with the whole object), the tus `concatenation-unfinished`, `creation-with-upload`, `expiration` and `checksum` extensions, and S3 server-side encryption options (use the bucket's default encryption). `auth.uid()` is not provided by `pg_storage`; use `current_setting('request.jwt.claim.sub', true)` in policies. End-to-end tests: `contrib/pg_restapi/test_storage_http.sh <port> <node_modules> file|database|s3` (JavaScript client, raw tus requests, and `tus-js-client` when it is on the `NODE_PATH`), `contrib/pg_restapi/test_storage_s3.sh <port> <node_modules> <venv> <s3-port>` (the same suite and S3-specific checks against a local `moto_server`, `pip install "moto[server]"`, which verifies every request's signature); fuzzers in `contrib/pg_restapi/fuzz/`.

**Use case:** User uploads (avatars, attachments, exports) for a web or mobile app, with access rules written as ordinary Postgres policies next to the rest of the data.

### `pg_auth` — authentication

User accounts, sessions and sign-in for your application, served by `pg_restapi` at `/auth/v1`, so standard JavaScript and Python clients for this authentication API work unchanged (`client.auth.*`). Everything lives in the schema `auth` of your database: `auth.users`, `auth.identities`, `auth.sessions`, `auth.refresh_tokens`, `auth.mfa_factors` / `auth.mfa_challenges` / `auth.mfa_webauthn_credentials`, `auth.one_time_tokens`, `auth.flow_state`, `auth.audit_log_entries`, `auth.providers` and a mail outbox. Access tokens are HS256 JWTs signed with `pg_restapi.jwt_secret` (claims `sub`, `role`, `aud`, `email`, `phone`, `app_metadata`, `user_metadata`, `session_id`, `aal`, `amr`, `is_anonymous`, `iat`, `exp`, `iss`), so the same token authenticates the user on `pg_restapi`'s other endpoints, and `auth.uid()`, `auth.role()`, `auth.email()` and `auth.jwt()` return its claims in row-level security policies.

Features: e-mail + password sign-up (with or without confirmation) and sign-in, phone sign-up and SMS / WhatsApp one-time codes (Twilio, Twilio Verify, MessageBird, Vonage, Textlocal, a signed webhook or an SQL hook function), magic links and e-mail OTP codes, password recovery, e-mail and phone change, anonymous sign-in, refresh-token rotation, sign-out (`local`, `others`, `global`), PKCE for all redirect flows, OAuth 2.0 / OpenID Connect sign-in (GitHub, Google and any OIDC provider) with identity linking, sign-in with an ID token from a native or one-tap SDK (`signInWithIdToken`: Google, Apple and any OIDC provider), SAML 2.0 single sign-on (`signInWithSSO`) with the SSO provider admin API, multi-factor authentication (`aal1` → `aal2`) with TOTP, phone (SMS or WhatsApp codes) and WebAuthn (security keys, platform authenticators) factors, and the admin API for the `service_role` key (list, create, get, update, ban, delete users, generate links, invite). Not supported: Web3, passkey sign-in (WebAuthn as a first factor; WebAuthn MFA is supported), and recovery codes. The TOTP enrollment answer carries the `otpauth://` URI and secret but no QR code image (`qr_code` is empty; render the URI with any QR library).

**Setup.** pg_auth needs `pgcrypto` (bcrypt password hashes) and `pg_restapi` 1.3; `CREATE EXTENSION pg_auth CASCADE` installs both and creates the roles `anon`, `authenticated`, `service_role` (`BYPASSRLS`) and `auth_admin` when missing, all `NOLOGIN`. `/auth/v1` requests run as `auth_admin`, the only role besides superusers that can read the `auth` tables, so password hashes, TOTP secrets, OAuth client secrets and the SMTP and SMS provider credentials are not readable by other roles. In `postgresql.conf`:

```
shared_preload_libraries = 'pg_restapi, pg_auth'   # pg_auth here starts the mail worker
pg_restapi.database = 'appdb'                       # where pg_auth is installed
pg_restapi.jwt_secret = '...at least 32 random characters...'
pg_restapi.rpc_schemas = 'public'                   # optional: POST /rpc/<function> with user tokens
pg_auth.database = 'appdb'                          # the database whose mail the worker sends
```

```sql
CREATE EXTENSION pg_auth CASCADE;
SELECT auth.configure('site_url', 'https://app.example.com');            -- default redirect target
SELECT auth.configure('uri_allow_list', 'https://app.example.com/**, myapp://callback');
SELECT auth.configure('api_external_url', 'https://db.example.com');     -- public URL of pg_restapi
SELECT auth.sign_api_key('anon');           -- the "anon key" for createClient()
SELECT auth.sign_api_key('service_role');   -- the "service_role key": server-side only
SELECT * FROM auth.settings();              -- every setting and its value
```

```js
const client = createClient('https://db.example.com', ANON_KEY)   // the pg_restapi URL
await client.auth.signUp({ email: 'ann@example.com', password: 'correct horse' })
await client.auth.signInWithPassword({ email: 'ann@example.com', password: 'correct horse' })
```

Settings (`auth.configure(name, value)`, `NULL` resets; superusers only) include `disable_signup`, `mailer_autoconfirm` (no e-mail confirmation), `external_email_enabled`, `external_phone_enabled`, `external_anonymous_users_enabled`, `jwt_exp` (3600 s), `password_min_length` and `password_required_characters` (`lower,upper,digit,symbol`), `mailer_secure_email_change_enabled` (confirm on both addresses), `secure_password_change` (password change needs a `reauthenticate()` code), `refresh_token_reuse_interval`, `sessions_timebox`, `sessions_inactivity_timeout`, `mailer_otp_exp`, `mailer_otp_length`, `mfa_max_enrolled_factors`, the rate limits below and `trust_forwarded_for` (use `X-Forwarded-For` behind a trusted proxy: the rightmost entry, the one the proxy added, is the client address).

**E-mail.** Messages (confirmation, invite, magic link, recovery, e-mail change, reauthentication) go to `auth.email_outbox` and are delivered over SMTP by the pg_auth background worker every `pg_auth.mail_interval` seconds, or by `SELECT auth.process_outbox()` scheduled with `pg_cronjobs`; failed deliveries are retried with backoff. Templates are HTML with `{{ .ConfirmationURL }}`, `{{ .Token }}` (the numeric code), `{{ .TokenHash }}`, `{{ .SiteURL }}`, `{{ .Email }}`, `{{ .NewEmail }}` and `{{ .RedirectTo }}`; override them in `auth.email_templates`. Sent messages are cleared of their bodies (they contain live links). SMTP delivery and the OAuth code exchange use libcurl; a server built without it cannot deliver the outbox and has no OAuth sign-in.

```sql
SELECT auth.configure('smtp_url', 'smtps://smtp.example.com:465');   -- or smtp://host:587 with STARTTLS
SELECT auth.configure('smtp_user', 'apikey');
SELECT auth.configure('smtp_pass', 'secret');                         -- shown masked by auth.settings()
SELECT auth.configure('smtp_tls', 'require');                         -- require | try | off (smtp:// only)
SELECT auth.configure('smtp_admin_email', 'no-reply@example.com');
INSERT INTO auth.email_templates VALUES ('recovery', 'Reset your password',
  '<p><a href="{{ .ConfirmationURL }}">Choose a new password</a> or enter {{ .Token }}</p>');
```

**OAuth / OpenID Connect providers.** `auth.set_provider(name, client_id, client_secret, ...)` with `github` and `google` preset, or any OpenID Connect provider by issuer (`discover => true` reads its `/.well-known/openid-configuration`) or explicit endpoint URLs. Register `<api_external_url>/auth/v1/callback` as the redirect URI at the provider. pg_auth runs the authorization code flow with PKCE (S256), a random `state` and an OIDC `nonce`, exchanges the code server-side (libcurl), reads the profile from the userinfo endpoint (or the ID token received directly from the token endpoint), links to an existing account only when the provider says the e-mail address is verified, and hands the client a PKCE code or tokens on the redirect.

```sql
SELECT auth.set_provider('github', 'Iv1.abc', 'gh-secret');
SELECT auth.set_provider('google', '123.apps.googleusercontent.com', 'g-secret');
SELECT auth.set_provider('corp', 'app', 'corp-secret', issuer => 'https://sso.example.com/realms/main', discover => true);
-- Sign in with Apple from an app (ID tokens only, so no client secret)
SELECT auth.set_provider('apple', 'com.example.app', '', issuer => 'https://appleid.apple.com', discover => true);
```

**Sign-in with an ID token.** `client.auth.signInWithIdToken({ provider, token, nonce, access_token })` (`POST /token?grant_type=id_token`) signs in with an OpenID Connect ID token that the app got directly from the provider: Google Sign-In on Android, iOS or the web (One Tap), Sign in with Apple, or any OIDC provider. `provider` is the name given to `auth.set_provider`, optionally prefixed with `custom:`. Because the token comes from the client, pg_auth checks the following before it finds or creates the user, exactly as the OAuth flow does:
- **Signature:** RS256 or ES256, against the provider's published keys (`jwks_url`). These are set for `google` and found by `discover => true`; pass `jwks_url =>` otherwise. The keys are cached in `auth.jwks_cache` for an hour and fetched again when a token names an unknown key.
- **Claims:** the issuer (`issuer` of the provider), the audience (`client_id`, or one of `id_token_audiences`, for example `ARRAY['<ios-client-id>', '<android-client-id>']`), `exp`, and `at_hash` when an `access_token` is sent along (it is returned as `provider_token`).
- **Nonce:** the app passes the SHA-256 hex of a random nonce to the provider and the nonce itself to `signInWithIdToken`, which compares the two. A token that carries a nonce is refused without one, unless the provider was set up with `id_token_skip_nonce => true` (for SDKs that cannot pass the nonce on).

Errors are `bad_jwt` (with the reason) and `provider_disabled` (unknown provider, or no `jwks_url` or `issuer`). Needs libcurl.

**Phone sign-in and SMS providers.** Enable `external_phone_enabled` and choose `sms_provider`: `twilio` (Messages API; `sms_twilio_account_sid`, `sms_twilio_auth_token`, `sms_twilio_message_service_sid` = a Messaging Service SID `MG...` or a sender number), `twilio_verify` (Verify API; Twilio makes and checks the codes: `sms_twilio_verify_service_sid` plus the account SID and token), `messagebird` (`sms_messagebird_access_key`, `sms_messagebird_originator`), `vonage` (`sms_vonage_api_key`, `sms_vonage_api_secret`, `sms_vonage_from`), `textlocal` (`sms_textlocal_api_key`, `sms_textlocal_sender`), `webhook` (a JSON `POST` of `{"user": {"id", "phone"}, "sms": {"otp", "message", "phone", "kind", "channel"}}` to `sms_webhook_url`, signed like Standard Webhooks — headers `webhook-id`, `webhook-timestamp`, `webhook-signature: v1,<base64 HMAC-SHA256 of id.timestamp.body>` — when `sms_webhook_secret` (`v1,whsec_<base64 key>`) is set) or `hook`: an SQL function named by `sms_hook`, `(phone text, message text, kind text) RETURNS text` (message id), on which `auth_admin` needs EXECUTE (when only `sms_hook` is set, `hook` is the default). The HTTP providers use libcurl (`sms_send_failed` on a server built without it); `sms_provider_url` replaces the provider's base URL (a proxy, or a test double). Messages are sent while the request waits, so a slow provider holds the `pg_restapi` worker for up to `http_timeout_ms`. The WhatsApp channel (`signInWithOtp({ phone, options: { channel: 'whatsapp' } })`, `mfa.challenge({ channel: 'whatsapp' })`) works with `twilio` (`whatsapp:` addresses; the sender must be a WhatsApp-enabled number), `twilio_verify`, `webhook` and `hook` (the phone is passed as `whatsapp:+...`). Codes have `sms_otp_length` digits and expire after `sms_otp_exp` seconds (60); the text is `sms_template` (`{{ .Code }}`). A new code for the same purpose is refused within `smtp_max_frequency` seconds, wrong codes count against `otp_max_attempts`, and `rate_limit_sms_sent` (30) caps the texts sent per hour. Provider credentials are shown masked by `auth.settings()`, are readable only by superusers and `auth_admin`, and never appear in error messages or the server log (set them with `log_statement` off).

```sql
SELECT auth.configure('external_phone_enabled', 'true');
SELECT auth.configure('sms_provider', 'twilio');
SELECT auth.configure('sms_twilio_account_sid', 'AC...');
SELECT auth.configure('sms_twilio_auth_token', '...');                  -- masked by auth.settings()
SELECT auth.configure('sms_twilio_message_service_sid', 'MG...');       -- or a sender number
```

**Phone and WebAuthn MFA.** Besides TOTP, `client.auth.mfa` enrolls phone factors (`mfa.enroll({ factorType: 'phone', phone })`, then `mfa.challenge({ factorId, channel: 'sms' | 'whatsapp' })` texts a code — `mfa_phone_template`, `sms_otp_length` digits, valid `sms_otp_exp` seconds, new codes at most every `smtp_max_frequency` seconds — and `mfa.verify({ factorId, challengeId, code })`) and WebAuthn factors (`mfa.webauthn.register({ friendlyName })` and `mfa.webauthn.authenticate({ factorId })` in the browser, or `mfa.enroll({ factorType: 'webauthn' })` / `mfa.challenge` / `mfa.verify` with your own `navigator.credentials` calls). Each needs `mfa_phone_enroll_enabled` / `mfa_webauthn_enroll_enabled` to enroll and `mfa_phone_verify_enabled` / `mfa_webauthn_verify_enabled` to sign in with a verified factor (all off by default). A verified challenge raises the session to `aal2` with the `amr` method `mfa/phone` or `mfa/webauthn` (`totp` for TOTP). Once a user has a verified factor, enrolling another factor, completing an unverified one or removing a verified one needs an `aal2` session (`insufficient_aal`).

WebAuthn follows W3C Web Authentication Level 3 with the JSON option encoding. The challenge answer carries `PublicKeyCredentialCreationOptions` for a new factor (`pubKeyCredParams` ES256, EdDSA, RS256; `excludeCredentials` = the user's other keys; the user handle is the 16-byte user id) or `PublicKeyCredentialRequestOptions` for a verified one (`allowCredentials` = the factor's key). Settings: `mfa_webauthn_rp_id` (default: the host of `site_url`), `mfa_webauthn_rp_display_name` (default: `mfa_totp_issuer` or the RP ID), `mfa_webauthn_rp_origins` (comma-separated `scheme://host[:port]`, default: the origin of `site_url`; origins outside the RP ID's domain are ignored), `mfa_webauthn_user_verification` (`preferred`; `required` makes the UV flag mandatory) and `mfa_webauthn_attestation` (the conveyance requested, `none`). The `rpId` / `rpOrigins` that the client sends may only select from the configured values. The server checks, in C with OpenSSL: the client data `type`, the challenge (random 32 bytes, single-use — consumed by the first answer, successful or not — and expiring after `mfa_challenge_expiry`), the origin (exact match, no cross-origin `topOrigin`), the RP ID hash, the UP flag (and UV when required), the attested credential (credential IDs are unique across all users), the COSE key (ES256 on P-256, RS256 with 2048–4096-bit keys, EdDSA on Ed25519), the signature, the user handle, and that the signature counter grows (a counter that does not increase while either value is non-zero is rejected as a possible clone). Attestation formats: `none`, `packed` (self attestation, or full attestation whose `x5c` certificate requirements and signature are checked) and `fido-u2f`; certificates are **not** validated against a trust store or the FIDO Metadata Service, so attestation is recorded (`auth.mfa_webauthn_credentials.attestation_type`: `none`, `self` or `basic`) but does not prove the authenticator model. Other formats (`tpm`, `android-key`, `apple`, ...) are refused; browsers send `none` when `mfa_webauthn_attestation` is `none`. The CBOR decoder is strict and bounded (definite lengths only, no tags, no duplicate map keys, valid UTF-8, depth 16, 4096 items) and inputs are size-limited (64 kB attestation object, 16 kB authenticator data, 8 kB client data). Without OpenSSL, WebAuthn enrollment answers `mfa_webauthn_enroll_not_enabled`.

```sql
SELECT auth.configure('mfa_webauthn_enroll_enabled', 'true');
SELECT auth.configure('mfa_webauthn_verify_enabled', 'true');
SELECT auth.configure('mfa_webauthn_rp_id', 'example.com');
SELECT auth.configure('mfa_webauthn_rp_origins', 'https://app.example.com, https://example.com');
SELECT auth.configure('mfa_phone_enroll_enabled', 'true');
SELECT auth.configure('mfa_phone_verify_enabled', 'true');
```

```js
const { data, error } = await client.auth.mfa.webauthn.register({ friendlyName: 'Security key' })   // now aal2
// later, in a new aal1 session:
const { data: { webauthn } } = await client.auth.mfa.listFactors()
await client.auth.mfa.webauthn.authenticate({ factorId: webauthn[0].id })
```

**SAML 2.0 single sign-on.** Enterprise sign-in through any SAML 2.0 identity provider, with the SSO API: `client.auth.signInWithSSO({ domain })` or `({ providerId })` returns the identity provider's URL carrying an `AuthnRequest` (HTTP-Redirect binding); the provider posts its signed response to the assertion consumer service (HTTP-POST binding), which sends the browser back to `redirectTo` with a PKCE `code` (for `exchangeCodeForSession`) or with tokens in the URL fragment, like the OAuth flow. SAML needs pg_auth built with libxml2 and OpenSSL (detected automatically: meson `-Dlibxml` auto/enabled and `-Dssl=openssl`; `make` uses the server's `with_libxml`); without them the SAML endpoints answer `501` "SAML 2.0 is not available". XML parsing and signature checks are C (`auth_saml.c`); relay states, the replay cache and providers are tables in `auth` (`sso_providers`, `sso_domains`, `saml_providers`, `saml_relay_states`, `saml_assertions`).

```sql
SELECT auth.configure('saml_enabled', 'true');
SELECT auth.configure('api_external_url', 'https://db.example.com');   -- the SP entity ID and ACS URL derive from it
```

Give the identity provider the service provider metadata at `https://db.example.com/auth/v1/sso/saml/metadata` (`?download=true` for a file): entity ID `https://db.example.com/auth/v1/sso/saml/metadata` (or `saml_entity_id`), ACS URL `https://db.example.com/auth/v1/sso/saml/acs`, NameID e-mail address or persistent. Then register the provider with the `service_role` key, by metadata URL (https, fetched with libcurl and re-read on sign-in when older than `saml_metadata_refresh` seconds) or metadata XML:

```bash
curl -X POST https://db.example.com/auth/v1/admin/sso/providers \
  -H "apikey: $SERVICE_KEY" -H "Authorization: Bearer $SERVICE_KEY" -H 'Content-Type: application/json' \
  -d '{"type": "saml", "metadata_url": "https://idp.example.com/app/sso/saml/metadata",
       "domains": ["example.com"],
       "attribute_mapping": {"keys": {"email": {"name": "mail"}, "full_name": {"names": ["displayName", "cn"]},
                                      "groups": {"name": "memberOf", "array": true}, "plan": {"name": "plan", "default": "free"}}}}'
```

```js
const { data } = await client.auth.signInWithSSO({ domain: 'example.com', options: { redirectTo: 'https://app.example.com/cb' } })
// the browser goes to data.url, signs in at the identity provider and comes back to /cb?code=...
await client.auth.exchangeCodeForSession(code)
```

The admin API (`GET`/`POST /admin/sso/providers`, `GET`/`PUT`/`DELETE /admin/sso/providers/{id}`) takes `type: "saml"`, `metadata_xml` or `metadata_url`, `domains`, `attribute_mapping`, `name_id_format`, `resource_id` and `disabled`, and answers the provider as `{id, saml: {entity_id, metadata_xml, metadata_url, attribute_mapping, name_id_format}, domains: [{id, domain}], ...}`. A signed-in user gets the identity provider `sso:<provider id>` (also `app_metadata.provider`), `is_sso_user: true`, the NameID as identity id, and the mapped attributes (without a mapping: all attributes) in `user_metadata` and `user_metadata.custom_claims`, hence in the access token. The e-mail address comes from the `email` mapping, the usual e-mail attributes or an e-mail NameID. SSO accounts are never linked to an existing account with the same address (an identity provider cannot take over an account) and can sign in only through their provider (`user_sso_managed` for passwords, magic links, ...); the access token's `amr` is `sso/saml`.

Settings: `saml_enabled` (off), `saml_entity_id` (default: the metadata URL), `saml_allow_idp_initiated` (off: unsolicited responses are refused; when on, their `RelayState` is the redirect target if it passes `uri_allow_list`), `saml_allow_sha1` (off; an operating system crypto policy such as RHEL's may refuse SHA-1 signatures anyway), `saml_clock_skew` (60 s), `saml_max_response_size` (256 KiB of base64), `saml_relay_state_validity` (600 s), `saml_metadata_refresh` (86400 s, 0 = never), `saml_private_key` and `saml_certificate` (PEM, optional: AuthnRequests are then signed with RSA-SHA256 and the certificate is published in the metadata; the key is masked in `auth.settings()`).

What is checked: no DTD at all (a `DOCTYPE` or entity declaration is refused before and while parsing: no entity expansion, no XXE, no network access; the response is always parsed as UTF-8); the signature must be by one of the provider's configured certificates (a `KeyInfo` in the message is ignored; RSA keys below 2048 bits are refused), RSA-SHA256/384/512 or ECDSA-SHA256/384/512 with SHA-2 digests (SHA-1 only with `saml_allow_sha1`), exclusive c14n with only the enveloped-signature and exclusive c14n transforms; the response must carry exactly one assertion, directly inside it, and the signed element must be that assertion (or the whole response) with its single `Reference` pointing at its own ID, IDs unique in the document (signature wrapping); status `Success`; issuer = the provider's entity ID; `Destination` (required when the response is signed) and the bearer `SubjectConfirmation` `Recipient` = the ACS URL; `NotOnOrAfter` / `NotBefore` of the confirmation and of `Conditions` with `saml_clock_skew`; an `AudienceRestriction` naming this service; `InResponseTo` = an outstanding request of this browser's `RelayState` (single use, expires after `saml_relay_state_validity`); each assertion ID is accepted once (replay cache until it expires); NameID text is read whole (comments inside it do not truncate it); `RelayState` and `redirect_to` must pass `uri_allow_list`; the response size is limited. Encrypted assertions (and encrypted NameIDs) are refused with a clear message: configure the identity provider to sign, not encrypt (the assertion travels over TLS). Not supported: Single Logout, the HTTP-POST binding for requests, metadata signatures (metadata comes from the administrator or over https) and certificate expiry checks (the metadata's keys are pinned, as most service providers do). libxml2 runs inside the `pg_restapi` worker (via `auth.http_request`) or a backend; its process-global error handlers and entity loader are saved and restored around every call, and all its memory is freed on errors.

**Phone sign-in.** Set `sms_hook` to a function `(phone text, otp_message text, kind text) RETURNS text` that sends the text (with `pg_http`, a queue, ...) and returns a message id, grant `auth_admin` EXECUTE on it, and enable `external_phone_enabled`. Without a hook, phone requests answer `phone_provider_disabled` / `sms_send_failed`.

**Row-level security.** Requests to `pg_restapi` with a user's access token (`Authorization: Bearer <access_token>`) run as the token's role (`authenticated`) with its claims in `request.jwt.claims`:

```sql
CREATE TABLE notes (id serial PRIMARY KEY, owner uuid NOT NULL DEFAULT auth.uid(), body text);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_notes ON notes USING (owner = auth.uid()) WITH CHECK (owner = auth.uid());
CREATE POLICY mfa_only ON notes AS RESTRICTIVE USING (auth.jwt() ->> 'aal' = 'aal2');   -- optional step-up
GRANT SELECT, INSERT ON notes TO authenticated;
GRANT USAGE ON SEQUENCE notes_id_seq TO authenticated;
CREATE FUNCTION my_notes() RETURNS SETOF notes LANGUAGE sql AS 'SELECT * FROM notes';   -- POST /rpc/my_notes
```

A trigger on `auth.users` (for example one that creates a profile row) runs as `auth_admin`: make its function `SECURITY DEFINER`, or grant `auth_admin` the privileges it needs.

**Endpoints** (under `/auth/v1`): `GET /health`, `GET /settings`, `POST /signup` (also anonymous sign-in), `POST /token?grant_type=password|refresh_token|pkce|id_token`, `GET`/`PUT /user`, `POST /logout?scope=`, `POST /recover`, `POST /otp`, `POST /verify`, `GET /verify` (e-mailed links), `POST /resend`, `GET /reauthenticate`, `GET /authorize?provider=`, `GET /callback`, `GET /user/identities/authorize`, `DELETE /user/identities/{id}`, `POST /factors`, `POST /factors/{id}/challenge`, `POST /factors/{id}/verify`, `DELETE /factors/{id}`, `GET`/`POST /admin/users`, `GET`/`PUT`/`DELETE /admin/users/{id}`, `GET /admin/users/{id}/factors`, `DELETE /admin/users/{id}/factors/{factor}`, `POST /admin/generate_link`, `POST /invite`, `POST /sso`, `GET /sso/saml/metadata`, `POST /sso/saml/acs`, `GET`/`POST /admin/sso/providers`, `GET`/`PUT`/`DELETE /admin/sso/providers/{id}`, `GET /.well-known/jwks.json` (empty: tokens are HS256). Requests need the anon or service_role key in the `apikey` header, except the browser redirects (`GET /verify`, `/authorize`, `/callback`, `POST /sso/saml/acs`), `GET /sso/saml/metadata` and `/health`. Errors are `{"code": <status>, "error_code": "...", "msg": "..."}` with stable error codes (`invalid_credentials`, `email_not_confirmed`, `weak_password`, `otp_expired`, `refresh_token_already_used`, `session_not_found`, `over_request_rate_limit`, ...).

**Security.** Passwords are bcrypt hashes (pgcrypto, cost 10); refresh tokens, one-time links and codes are stored only as SHA-256 hashes, expire, and are single-use; codes are compared in constant time and voided after `otp_max_attempts` wrong guesses; TOTP codes cannot be replayed. Reusing a revoked refresh token after `refresh_token_reuse_interval` revokes the whole session. Redirect targets must be on the site URL's origin or match `uri_allow_list` (exact URL, URL prefix or glob), otherwise the site URL is used. Sign-up with an address that already has a confirmed account, password recovery and resend answer the same as for a new address. Per-client-address rate limits (`rate_limit_sign_in`, `rate_limit_token_refresh`, `rate_limit_verify`, `rate_limit_otp` per 5 minutes, `rate_limit_anonymous` per hour), a global `rate_limit_email_sent` per hour and `smtp_max_frequency` per user, and `password_max_failures` failed passwords per account and address (15 minutes) answer 429. The counters are fixed windows kept per server process and summed (since `pg_auth` 1.3), so concurrent requests from one address do not wait for each other; a burst can exceed a limit by at most the number of processes serving it. A password chosen before an address was proven is dropped when the owner first signs in through a magic link, invite, recovery or OAuth, or through an SMS code for a phone number; signing up again before confirming replaces the earlier password, for e-mail and phone alike. TOTP factors accept at most 10 wrong codes per 15 minutes, over all their challenges. In `uri_allow_list` globs, `*` and `**` in the scheme and host part match within the host only. Every sign-in, sign-out, refresh, revocation, sign-up and change is recorded in `auth.audit_log_entries`. Tokens are never issued for superuser roles, and `role` may be set (admin API) only to an existing non-superuser role listed in `pg_restapi.jwt_roles`.

Tests: `contrib/pg_auth/sql` (regression; `pg_auth_saml` checks the SAML verifier on pre-signed messages, `pg_auth_webauthn` covers the CBOR decoder and WebAuthn verification with fixed vectors and fuzzing) and `contrib/pg_auth/test` (end-to-end with the JavaScript and Python clients against a local SMTP sink, a fake OpenID Connect provider, a fake SMS gateway speaking the Twilio, Twilio Verify, MessageBird, Vonage, Textlocal and webhook APIs, and a software WebAuthn authenticator driving the JavaScript client's own `mfa.webauthn` API through a `navigator.credentials` stub; `sh test/run.sh`; with `SAML_PYTHON` set to a Python that has `signxml`, `lxml` and `cryptography` it also runs `saml_e2e.mjs`: `signInWithSSO` against a local identity provider, `saml_idp.py`, the provider admin API and a negative test for each SAML check).

**Use case:** Put sign-up, sign-in, MFA, social login and enterprise SSO in front of an app that talks to the database directly, with per-user row-level security and no separate auth server.

### `pg_http` — HTTP client

An HTTP client for PostgreSQL, supporting GET/POST/PUT/DELETE and arbitrary methods with headers and timeouts. `https://` URLs go through libcurl (part of the prebuilt packages), with certificate and host name verification against the system CA bundle; a build without libcurl refuses them with `HTTPS is not supported: this build has no libcurl`. Redirects are not followed, and responses are limited to 16 MB. The functions raise an error until a superuser sets `pg_http.enabled = on`; `pg_http.max_timeout_ms` (default 30 s) caps every request's timeout.

```sql
CREATE EXTENSION pg_http;
SELECT status, body FROM http_get('https://api.example.com/health');
SELECT status FROM http_post('https://api.example.com/hook', '{"x":1}');
```

**Use case:** Call external webhooks and APIs from triggers or scheduled jobs inside the database.

### `pg_ftsearch` — BM25, fuzzy, phonetic & geo search

Full-text relevance with BM25 scoring, fuzzy and phonetic matching, autocomplete, and geo proximity search.

```sql
CREATE EXTENSION pg_ftsearch;
SELECT search_bm25(to_tsvector(body), to_tsquery('database')) FROM articles;
SELECT search_fuzzy_match('alohadb', 'alohdb', 2);
SELECT * FROM search_nearby(21.3, -157.8, 5000, 'stores', 'lat', 'lon');
```

**Use case:** Build relevance-ranked, typo-tolerant, location-aware search over your tables.

### `pg_chart` — SVG charts from SQL

Generate SVG charts (bar, line, pie, scatter, area) directly from a SQL query.

```sql
CREATE EXTENSION pg_chart;
SELECT chart_bar('SELECT region, sum(amount) FROM sales GROUP BY region',
  'Sales by Region');
```

**Use case:** Embed ready-to-render charts in reports and emails without a charting library.

### `pg_vecexec` — Vectorized query acceleration

Analytical query acceleration using vectorized (batched) execution, with explain and benchmark helpers.

```sql
CREATE EXTENSION pg_vecexec;
SELECT * FROM vectorize_query('SELECT region, sum(amt) FROM sales GROUP BY region')
  AS t(region text, total numeric);
SELECT * FROM vectorize_benchmark('SELECT count(*) FROM sales', 10);
```

**Use case:** Speed up large aggregation queries by processing rows in batches.

## Time, Temporal & Series

### `pg_temporal` — System-versioned time-travel

SQL:2011-style system-versioned temporal tables with time-travel queries over historical row versions.

```sql
CREATE EXTENSION pg_temporal;
SELECT pg_enable_system_versioning('orders');
SELECT * FROM pg_as_of('orders', '2026-01-01') AS t(id int, status text);
SELECT * FROM pg_versions_between('orders', '2026-01-01', '2026-02-01')
  AS t(id int, status text);
```

**Use case:** Audit how a record looked at any past point in time without manual history tables.

### `pg_bitemporal` — Bitemporal tables

SQL:2011-style bitemporal tables that track two timelines per row: when a fact is true in the real world (`valid_from`/`valid_to`) and when the database recorded it (`sys_from`/`sys_to`, managed by triggers). Superseded versions move to a `<tbl>_history` table, overlapping valid periods per key are rejected, sequenced `FOR PORTION OF`-style updates and deletes split or trim periods automatically, and `bitemporal_as_of` answers "what did we believe on date X about date Y".

```sql
CREATE EXTENSION pg_bitemporal;
SELECT bitemporal_enable('price', ARRAY['product_id']);
INSERT INTO price (product_id, price, valid_from) VALUES (1, 100, '2024-01-01');
-- retroactive correction: the price was really 110 from Feb 1st
SELECT bitemporal_update('price', '{"product_id": 1}', '2024-02-01', NULL, '{"price": 110}');
-- what did we believe on 2024-01-20 about 2024-02-10?
SELECT * FROM bitemporal_as_of(NULL::price, '2024-02-10', '2024-01-20');
SELECT * FROM bitemporal_history('price', '{"product_id": 1}');
```

**Use case:** Auditable pricing, insurance, HR, lab and financial records where late corrections must not erase what was known when a decision was made.

### `pg_tsmanage` — Auto-partition management

Automatic partition management for time-series tables via a background worker, including pre-creation and retention.

```sql
CREATE EXTENSION pg_tsmanage;
SELECT pg_tsmanage_manage('metrics', 'ts', '1 day', '30 days');
SELECT pg_time_bucket('1 hour', now());
SELECT * FROM pg_tsmanage_status();
```

**Use case:** Keep a high-volume metrics table partitioned by day and auto-drop data past a retention window.

### `pg_contagg` — Continuous aggregates & hyperfunctions

Continuous aggregates and time-series hyperfunctions: gap-fill, moving averages, rates, deltas, and first/last.

```sql
CREATE EXTENSION pg_contagg;
SELECT analytics_create_cont_agg('hourly', 'readings',
  'SELECT time_bucket, avg(v) FROM readings GROUP BY 1', 'ts', '1 hour');
SELECT analytics_moving_avg(value, 7) OVER (ORDER BY ts) FROM readings;
```

**Use case:** Maintain rolled-up dashboards and smooth noisy time-series with windowed hyperfunctions.

### `pg_tsfunc` — Scientific time-series functions

Native functions for sensor and lab-instrument data: LTTB and min/max downsampling for charts, resampling of irregularly sampled series onto a regular grid (linear, LOCF, nearest or bucket mean, with a `max_gap` cut-off), as-of joins (a merge-based `ts_asof_join` over timestamp arrays plus a `ts_asof` row lookup for `LATERAL`), out-of-order cleanup with `ts_sort_dedup`, and standalone Gorilla-style codecs (delta-of-delta timestamps, XOR-packed floats) that store a whole series in one `bytea` value with bit-exact round trips — about 1 bit per regular timestamp.

```sql
CREATE EXTENSION pg_tsfunc;
SELECT sensor, ts_resample(ts, v, '1 minute', 'linear', NULL, '5 minutes')
  FROM readings GROUP BY sensor;
SELECT * FROM unnest((SELECT ts_lttb(ts, v, 500) FROM readings WHERE sensor = 7));
-- as-of join: latest quote at or before each trade
SELECT t.*, q.bid FROM trades t
LEFT JOIN LATERAL (SELECT bid FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts
                   ORDER BY q.ts DESC LIMIT 1) q ON true;
INSERT INTO daily_series SELECT sensor, day,
  ts_encode_timestamps(array_agg(ts ORDER BY ts)), ts_encode_floats(array_agg(v ORDER BY ts))
FROM raw GROUP BY sensor, day;
```

**Use case:** Align irregular instrument readings to a common grid, plot a million-point trace with 500 faithful points, and keep one compact row per sensor per day.

### `pg_approx` — Approximate query processing

Approximate query processing with HyperLogLog distinct counts and Count-Min Sketch frequency estimation.

```sql
CREATE EXTENSION pg_approx;
SELECT approx_count_distinct(user_id) FROM events;
SELECT cms_estimate(cms_add(cms_create(2048, 5), 'apple'), 'apple');
```

**Use case:** Get fast, memory-bounded distinct counts and frequency estimates over massive datasets.

## Scaling, Distribution & Pooling

### `pg_distributed` — Horizontal sharding

Horizontal sharding across worker nodes, with distributed tables, reference tables, and shard rebalancing.

```sql
CREATE EXTENSION pg_distributed;
SELECT add_node('worker1', '10.0.0.2', 5432);
SELECT distribute_table('orders', 'customer_id', 32);
SELECT create_reference_table('countries');
SELECT * FROM rebalance_shards();
```

**Use case:** Scale a large table across multiple nodes by sharding on a distribution key.

### `pg_pool` — Built-in connection pooling

A connection pooler inside the server (`shared_preload_libraries = 'pg_pool'`, restart). Clients connect to `pg_pool.port` (default 6432; TCP at `listen_addresses` and a Unix socket next to the server's) and run their queries on at most `pg_pool.size` server connections per database and role. In `transaction` mode (`pg_pool.mode`, the default) a server connection serves a client for one transaction at a time; in `session` mode for the whole session, reset with `DISCARD ALL` afterwards.

Clients are checked against the server's own `pg_hba.conf` and role passwords (`scram-sha-256` with channel binding, `password`, `trust`, `peer`), with TLS from the server's `ssl_*` settings. After a SCRAM login `pg_pool` logs in to the server as the same role with the client's SCRAM keys, never storing the password. In transaction mode it keeps each client's reported settings (`application_name`, `TimeZone`, `search_path`, ...) across server connections, keeps a client that uses named prepared statements or `LISTEN` on its own server connection, and forwards cancel requests. See the [pooling guide](docs/howto/pooling-and-scale-to-zero.md) for setup and for what transaction mode does not keep.

```sql
CREATE EXTENSION pg_pool;
SELECT * FROM pool_status();    -- pool_name, active/idle server connections, waiting and connected clients, total_served
SELECT * FROM pool_settings();
SELECT pool_reset('app/web');
```

**Use case:** Serve thousands of short-lived or idle client connections (web workers, serverless functions) with a few dozen server connections, without running a separate pooler.

### `pg_raft` — Raft consensus replication (automatic failover)

With `replication_mode = 'raft'`, three or more servers elect a leader among themselves with the Raft protocol. The leader is the primary, and the others are hot standbys streaming WAL from it. A commit is acknowledged only once a majority of the servers have it on disk. When the leader fails or is cut off, the others elect a new one and promote it, typically within two election timeouts. No external coordinator or witness is needed.

```
# postgresql.conf, the same on every node except raft_node_id
replication_mode = raft
raft_members = '1=db1:5432,2=db2:5432,3=db3:5432'
raft_node_id = 1
raft_conninfo = 'user=raft sslmode=verify-full'
```

```sql
CREATE EXTENSION pg_raft;          -- optional: status functions
SELECT * FROM pg_raft_status();    -- node_id, role, term, leader_id, ...
SELECT * FROM pg_raft_members;     -- every member as this node sees it
```

How it maps onto PostgreSQL:
- **The WAL is the Raft log.** A leader elected in term *T* promotes to timeline *T*, so a server's (timeline, flushed WAL position) is its Raft (last term, last index). A server votes at most once per term (kept in `raft.state` in the data directory). It votes only for a candidate whose WAL is at least as recent as its own.
- **Pre-vote and leader stickiness.** A server that still hears from a leader refuses to vote, so a returning node cannot depose a healthy leader.
- **Commits** wait for `ANY (majority − 1)` of the other members through synchronous replication. `synchronous_standby_names` is ignored. A transaction can still choose less with `synchronous_commit = local` or `off`.
- **Step-down and repair.** A leader that hears from no majority for `raft_election_timeout_ms`, or that learns of a newer term, restarts itself as a standby. Its client sessions end, and commits it never got acknowledged are not reported as successful. A server whose WAL went past the point where the leader's timeline history forked rewinds itself (`pg_rewind`) and rejoins. If the rewind is impossible, it copies the leader's data directory with `pg_basebackup`. In both cases the server keeps its own configuration files. A follower that cannot get the WAL it needs for two minutes does the same copy.
- **WAL for the followers.** The leader keeps a slot `raft_node_<id>` for each follower. Every follower keeps a slot `raft_retain` at the oldest position any member still needs, so the next leader can serve it. Limit what slots may hold with `max_slot_wal_keep_size`.

Every node starts as a standby, so `standby.signal`, `primary_conninfo` and `primary_slot_name` are not used, and `pg_promote()` is refused. Requirements: `hot_standby = on`, data checksums (the `initdb` default) or `wal_log_hints = on`, and a role (`raft_conninfo`) that may connect for replication and run `pg_rewind` and `pg_basebackup` on every node. Membership is fixed at startup: `raft_members` and `raft_node_id` need a restart. Change the members one node at a time. Setup, failure behaviour and limits: [replication how-to guide](docs/howto/replication.md#automatic-failover-with-raft).

### `pg_scale` — Scale-to-zero management

Scale-to-zero management that suspends an idle instance and tracks connection activity. A background worker (`shared_preload_libraries = 'pg_scale'`, connected to `pg_scale.database`, default `postgres`, restart) samples client connections every `pg_scale.check_interval` (default 10 s); running queries and sessions started since the last sample count as activity. With `pg_scale.auto_suspend = on`, after `pg_scale.suspend_after` without activity it suspends: it writes the marker file `pg_scale.marker_file` (default `pg_suspended` in the data directory; superuser-only setting, empty for none; never written through a symbolic link) and runs `pg_scale.suspend_command`, if set. New activity after a suspend clears the suspended state and removes the marker, and a stale marker is removed when the server starts. Values set with `scale_configure()` stay until the server restarts or the same setting changes in the configuration. See the [pooling and scale-to-zero guide](docs/howto/pooling-and-scale-to-zero.md).

```sql
CREATE EXTENSION pg_scale;
SELECT scale_configure(suspend_after => '5 min', min_connections => 0);
SELECT * FROM scale_activity();
SELECT scale_suspend();
```

**Use case:** Suspend dev or bursty databases when idle to cut compute costs.

### `pg_ratelimit` — Rate limiting & session store

Rate limiting (token bucket and sliding window) plus a TTL-based session key-value store. Buckets live in shared memory (`shared_preload_libraries = 'pg_ratelimit'`; `pg_ratelimit.max_entries`, default 10000, restart). When all of them are in use, idle buckets (fully refilled and with no requests in the sliding window) are removed to make room for a new key; if none is idle, the call fails with `pg_ratelimit: all N buckets are in use`. `ratelimit_remaining(key)` returns the tokens left, or NULL for a key that has not been seen.

```sql
CREATE EXTENSION pg_ratelimit;
SELECT ratelimit_check('ip:1.2.3.4', 100, 1, '1 second');
SELECT session_set('sess-9', 'cart', '{"items":3}', '24 hours');
SELECT session_get('sess-9', 'cart');
```

**Use case:** Throttle abusive API clients and store ephemeral session state at the database tier.

## Ops, Security & Audit

### `pg_audit` — Encrypted audit logging

DML and DDL audit logging with AES-256-GCM encryption of log records. By default it records `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `TRUNCATE` and `COPY ... FROM` statements, role changes, `GRANT`/`REVOKE` and `ALTER SYSTEM` (`pg_audit.operations`). Each entry holds only its own statement. Passwords in role statements, and the quoted literals of statements that set a secret setting or call `pg_vault_store()`, `pg_vault_rotate_key()` or `audit_decrypt_log()`, are replaced with `'***'` before the entry is written. See the [security how-to guide](docs/howto/security-tls-audit-vault.md).

```sql
CREATE EXTENSION pg_audit;
SELECT * FROM audit_log_status();
SELECT audit_decrypt_log(:encrypted_line, :key, true);
```

**Use case:** Maintain a tamper-resistant, encrypted record of who changed what for compliance.

### `pg_vault` — Encrypted secrets store

Encrypted secrets store built on pgcrypto, with row-level security, audit trail, and key rotation. Requires `pgcrypto`. Secrets are encrypted with AES-256 (OpenPGP symmetric encryption); secrets stored by releases before 21.9 used AES-128 and are still read, and `pg_vault_rotate_key(old, new)` re-encrypts every secret with AES-256 (pass the same passphrase twice to keep it). The passphrase is the superuser-only setting `pg_vault.passphrase`; keep it in a file readable only by the server (for example `include_if_exists = 'vault.conf'` with mode 600). A reload logs only that it changed, never the value, and statements that call `pg_vault_store()` or `pg_vault_rotate_key()` are not written to the server log. See the [security how-to guide](docs/howto/security-tls-audit-vault.md).

```sql
CREATE EXTENSION pg_vault CASCADE;   -- also installs pgcrypto
SELECT pg_vault_store('api_key', 'sk-123', 'Payments API key');
SELECT pg_vault_fetch('api_key');
SELECT * FROM pg_vault_list();
```

**Use case:** Safely store API keys and credentials that other in-database extensions need at runtime.

### `pg_postquantum` — Post-quantum cryptography

ML-KEM key encapsulation (FIPS 203), ML-DSA signatures (FIPS 204) and public-key encryption of stored data that stays confidential when quantum computers can break today's elliptic curves and RSA. Data encrypted with classical public keys today can be recorded now and decrypted later ("harvest now, decrypt later"); `pq_encrypt` protects against that. Requires AlohaDB built with OpenSSL 3.5 or later (all release packages and the Docker image are); `pq_available()` tells. Trusted: database owners can install it.

```sql
CREATE EXTENSION pg_postquantum;

-- Encrypt for a recipient: hybrid X25519 + ML-KEM-768 by default
CREATE TABLE keys AS SELECT * FROM pq_kem_keypair();          -- public_key, private_key
SELECT pq_encrypt('card 4111-...', public_key) FROM keys;      -- bytea envelope
SELECT pq_decrypt_text(:envelope, private_key) FROM keys;

-- Signatures
SELECT * FROM pq_sign_keypair('ML-DSA-65');
SELECT pq_sign(convert_to('payload', 'UTF8'), :private_key);
SELECT pq_verify(convert_to('payload', 'UTF8'), :signature, :public_key);

-- Raw KEM, to agree a 32-byte key with another program
SELECT * FROM pq_kem_encapsulate(:public_key, 'ML-KEM-1024'); -- ciphertext, shared_secret
SELECT pq_kem_decapsulate(:private_key, :ciphertext, 'ML-KEM-1024');
```

| Function | Algorithms (default first) |
|---|---|
| `pq_kem_keypair(alg)`, `pq_kem_encapsulate(public_key, alg)`, `pq_kem_decapsulate(private_key, ciphertext, alg)` | `X25519-ML-KEM-768`, `ML-KEM-768`, `ML-KEM-1024`, `ML-KEM-512` |
| `pq_sign_keypair(alg)`, `pq_sign(message, private_key, alg)`, `pq_verify(message, signature, public_key, alg)` | `ML-DSA-65`, `ML-DSA-44`, `ML-DSA-87` |
| `pq_encrypt(data, public_key)`, `pq_decrypt(data, private_key)`, `pq_decrypt_text(...)` | the key's: `X25519-ML-KEM-768`, `ML-KEM-768`, `ML-KEM-1024` |
| `pq_public_key(private_key, alg)` | any of the above |

`X25519-ML-KEM-768` combines ML-KEM-768 with X25519 using the X-Wing combiner (SHA3-256 over both shared secrets, the X25519 ciphertext and public key), so data stays protected as long as either algorithm holds. Keys are the raw FIPS encodings (hybrid: ML-KEM key followed by the 32-byte X25519 key). `pq_encrypt` encrypts with AES-256-GCM under a fresh key per message; the envelope is `PQE1`, a scheme byte, the KEM ciphertext, a 12-byte nonce, the ciphertext and a 16-byte tag, with everything before the nonce authenticated. Choose `ML-KEM-1024` / `ML-DSA-87` for CNSA 2.0. Private keys are as sensitive as passwords: keep them out of the database where possible (decrypt in the application), or store them with `pg_vault`. Tests: `contrib/pg_postquantum/sql`.

**Use case:** Encrypt personal or regulated data so that recordings of the database, its backups or its replication stream can't be decrypted years from now, and sign records with signatures that will stay unforgeable.

### `pg_query_store` — Query store & index advisor

Query Store with per-statement timing history plus an index advisor and unused-index detector.

```sql
CREATE EXTENSION pg_query_store;
SELECT * FROM query_store_entries() ORDER BY total_time DESC LIMIT 10;
SELECT * FROM index_advisor_recommend();
SELECT * FROM index_advisor_unused_indexes();
```

**Use case:** Find your slowest queries and get concrete index recommendations to fix them.

### `pg_remote_config` — Centralized configuration

Centralized configuration management, backing a fleet-wide management schema and control plane.

```sql
CREATE EXTENSION pg_remote_config;
SELECT * FROM remote_config_status();
```

**Use case:** Manage and push configuration to many AlohaDB servers from a central control plane.

## Developer, Schema & Automation

### `pg_branch` — Database branching

Lightweight database branching for testing migrations and experiments, optionally from a WAL LSN. Each branch is a separate server (created with `pg_basebackup`, started with `pg_ctl`) on its own port under `<data>/../branches/<name>`. Branches do not load port-binding or side-effecting workers (`pg_pool`, `pg_restapi`, `pg_cronjobs`, `pg_kafka`, `pg_scale`) and keep their audit logs separate.

```sql
CREATE EXTENSION pg_branch;
SELECT * FROM pg_create_branch('feature-x');
SELECT * FROM pg_list_branches();
SELECT pg_drop_branch('feature-x');
```

**Use case:** Spin up an isolated copy of the database to test a risky migration, then discard it.

### `pg_lineage` — Dataset snapshots, model lineage & zero-copy branches

Named, zero-copy snapshots of system-versioned (`pg_temporal`) or bitemporal tables: each records a timestamp plus per-table row counts and an order-independent content hash, and `lineage_verify` proves it can still be reproduced from history. Model versions link to the snapshot they were trained on, so "what did the dataset look like when model v3 was trained?" is one query. Git-like table branches overlay a delta table and tombstones on the base as of the branch point; the branch view is writable and can be diffed and merged back with conflict detection.

```sql
CREATE EXTENSION pg_lineage;
SELECT * FROM lineage_snapshot('train_v3', ARRAY['customers'::regclass], 'churn v3 training set');
SELECT lineage_link_model('churn', 'v3', 'train_v3', '{"auc": 0.91}');
SELECT * FROM lineage_read('customers', 'churn', 'v3');      -- rows as trained on
SELECT * FROM lineage_verify('train_v3');                    -- still reproducible?
SELECT lineage_branch_create('exp1', 'customers');           -- writable view customers__exp1
UPDATE customers__exp1 SET segment = 'vip' WHERE id = 3;
SELECT * FROM lineage_branch_diff('exp1', 'customers');
SELECT * FROM lineage_branch_merge('exp1', 'customers');
```

**Use case:** Reproducible ML training and safe what-if experiments on production tables without copying data.

### `pg_schema_change` — Online DDL

Online schema changes (DDL) performed via a copy-and-swap process to avoid long table locks.

```sql
CREATE EXTENSION pg_schema_change;
SELECT online_alter_table('ALTER TABLE orders ADD COLUMN note text');
SELECT * FROM online_alter_status();
```

**Use case:** Alter large production tables without blocking writes during the change.

### `pg_json_schema` — JSON Schema validation

JSON Schema Draft-07 validation, usable in CHECK constraints and via a named-schema registry.

```sql
CREATE EXTENSION pg_json_schema;
SELECT jsonschema_register('user', '{"type":"object","required":["name"]}');
SELECT jsonschema_validate_named('{"name":"Kai"}', 'user');
SELECT * FROM jsonschema_validate('{}', '{"required":["name"]}');
```

**Use case:** Enforce the shape of `jsonb` columns at write time with reusable schemas.

### `pg_cronjobs` — Cron job scheduling

Job scheduling with standard cron syntax, including named jobs and run history. The scheduler (`shared_preload_libraries = 'pg_cronjobs'`) reads the jobs in `pg_cronjobs.database` (default `postgres`; changing it needs a restart). Each due job runs in its own short-lived background worker that connects to the job's `database` as the job's `username` role, so it has exactly that role's privileges; the role needs `LOGIN` and `CONNECT` on the database. Both default to the role that scheduled the job and the scheduler's database. Non-superusers can only create, change or remove jobs that run as themselves. Run history is kept in `pg_cronjobs_job_run_details`. The 1.1 update gives jobs without a role the bootstrap superuser, so they keep running as before. See the [jobs, queues and change streams guide](docs/howto/jobs-queues-streaming.md).

```sql
CREATE EXTENSION pg_cronjobs;
SELECT cron_schedule_named('nightly_vacuum', '0 3 * * *', 'VACUUM ANALYZE');
UPDATE pg_cronjobs_jobs SET database = 'billing' WHERE jobname = 'nightly_vacuum';   -- run it in another database
SELECT * FROM cron_job_status();
```

**Use case:** Run recurring maintenance or data jobs on a schedule without an external scheduler.

### `pg_pipeline` — Task pipelines with dependencies

Runs multi-step jobs whose tasks depend on each other. A task is SQL, a function call or a registered `pg_python` script; dependencies say whether a task waits for another to succeed (`success`, the default), to fail (`failure`, for clean-up or alerting) or to finish either way (`any`). A background worker (`shared_preload_libraries = 'pg_pipeline'`, pipelines in the database named by `pg_pipeline.database`) runs ready tasks, up to `pg_pipeline.max_parallel` at a time, each in its own background worker **as the role that owns the pipeline**, with the task's `timeout_s`. A failed task is retried `max_retries` times, `retry_delay_s` apart; tasks whose dependencies can no longer be met are skipped; the run ends `succeeded`, or `failed` with the failing tasks named. `pipeline_cancel()` stops running tasks, and tasks interrupted by a restart are retried or failed.

Roles other than superusers can create, change, run and drop only their own pipelines (grant them access to the `pg_pipeline_*` tables); the owner needs `LOGIN`. Dependency cycles are refused.

```sql
CREATE EXTENSION pg_pipeline;
SELECT pipeline_create('nightly');
SELECT pipeline_task_add('nightly', 'extract',   'sql', 'CALL extract_orders()');
SELECT pipeline_task_add('nightly', 'transform', 'sql', 'CALL build_facts()',
                         p_max_retries => 2, p_retry_delay_s => 300, p_timeout_s => 3600);
SELECT pipeline_task_add('nightly', 'notify',    'function', p_task_function => 'notify_team(''nightly failed'')');
SELECT pipeline_task_depend('nightly', 'transform', 'extract');
SELECT pipeline_task_depend('nightly', 'notify', 'transform', 'failure');
SELECT cron_schedule('0 2 * * *', $$SELECT pipeline_run('nightly')$$);   -- with pg_cronjobs
SELECT * FROM pipeline_status(1);
```

**Use case:** Orchestrate multi-step ETL with dependencies, retries and timeouts entirely inside the database.

### `pg_python` — Managed Python execution

Python as a first-class workload with a script registry, environments, and managed execution. Code may `return` a value or assign `_result`; arguments are available as `args` (dict), `_args` (JSON text) and as plain variables named after each key. Requires PL/Python: the prebuilt packages include it together with their own Python runtime in `<install>/python`, [Xue](https://vernallworks.com/docs-xue.php) (CPython 3.15 plus the `xue` library: `Result`/`Option`, `Secret`, contracts, physical units, tensors, autodiff, sandboxed imports). Add libraries with `<install>/python/bin/python3 -m pip install ...` (Linux/macOS) or `<install>\python\python.exe -m pip install ...` (Windows). Source builds need `-Dplpython=enabled` and use whichever Python 3 they are built against.

```sql
CREATE EXTENSION pg_python CASCADE;   -- also installs plpython3u
SELECT python_eval('return {"sum": args["a"] + args["b"]}', '{"a":2,"b":3}');
SELECT python_register('normalize', 'return value.strip().lower()');
SELECT python_exec('normalize', '{"value":"  Hello "}');
```

**Use case:** Register and version reusable Python transforms and call them from SQL.

**Tip:** The `xue` modules are available to PL/Python and `pg_python` code, e.g. `from xue.units import meters` or `from xue.secret import Secret`. Xue's opt-in startup features follow the server's environment: setting `XUE_STRICT=1` for the server process (for example in its systemd unit) turns on runtime type checking of annotated Python functions.

### `pg_js` — JavaScript functions and edge functions

A trusted procedural language, `js`, on an embedded ES2023+ JavaScript engine built from vendored source (MIT licence, see `NOTICE`), with the web-platform APIs edge functions use: `Request`, `Response`, `Headers`, `URL`, `URLSearchParams`, `TextEncoder`/`TextDecoder`, `Blob`, `FormData` (URL-encoded), `AbortController`, `crypto.getRandomValues`/`randomUUID`/`subtle.digest`/HMAC `subtle.sign`/`verify`, `atob`/`btoa`, `structuredClone`, `setTimeout`/`setInterval`, `queueMicrotask`, `console.*` (to the server log at `pg_js.console_level`, default `log`) and `fetch()`. A function body is either the statements of an async function whose parameters are the SQL arguments (named, or `$1`, `$2`, ...), or an ES module whose default export is a function or an object with a `fetch(request, env, ctx)` method; a module function declared `(request jsonb)` is an edge function (see *JavaScript edge functions* under `pg_restapi`). Promises, timers and microtasks run to completion before the call returns.

```sql
CREATE EXTENSION pg_js;
CREATE FUNCTION add(a int, b int) RETURNS int LANGUAGE js AS $$ return a + b $$;
CREATE FUNCTION active_titles(min_votes int) RETURNS SETOF text LANGUAGE js AS $$
  const rows = await sql`select title from posts where votes >= ${min_votes}`;
  return rows.map((r) => r.title.toUpperCase());
$$;
CREATE FUNCTION stamp() RETURNS trigger LANGUAGE js AS $$ NEW.updated_by = TG.op + ' by ' + (await sql`select current_user u`)[0].u $$;
DO $$ console.log(new URL('/a?b=1', 'https://example.com').href) $$ LANGUAGE js;
```

- **Values.** `boolean`, numbers (`bigint` beyond 2^53 as `BigInt`), `numeric` (as a number; return a string for exact values), text types, `json`/`jsonb` (parsed), `bytea` (`Uint8Array`), `date`/`timestamp`/`timestamptz` (`Date`; `timestamp` is read as UTC), arrays (nested), composite types (objects) and `NULL` (`null`) convert both ways; other types arrive as their text form and can be returned as strings. Set-returning functions return an array or any iterable; triggers get `NEW`, `OLD` and `TG` (`op`, `when`, `level`, `name`, `table`, `schema`, `args`) and return a row object, `null` (skip) or nothing (keep `NEW`, changes included). `DO` blocks and polymorphic and `VARIADIC` arguments work.
- **SQL.** ``sql`select ... ${value}` `` (an array of row objects, with `count` and `command`) and `db.query(text, params)` (`{rows, rowCount, command}`) run parameterised statements with the caller's privileges and row-level security; parameter types are inferred like `PREPARE`. Each statement runs in a subtransaction, so a failed one throws a catchable `SqlError` (`sqlstate`, `detail`, `hint`) and rolls back alone. `STABLE` functions are read-only.
- **Secrets.** `env.get(name)` (or `env.NAME`) reads `pg_js_env`, filled with `pg_js_env_set(name, value)` or `pg_js_env_set_vault(name, vault_key)` (the value stays encrypted in `pg_vault`). A function reads secrets with its owner's privileges: grant `SELECT` on `pg_js_env` to the roles that deploy functions; callers need no access, and nobody else can read the table.
- **`fetch()`.** Outbound HTTP/HTTPS through libcurl, off by default: `pg_js.fetch_allowed_hosts` (superuser) lists `host`, `host:port`, `*.domain` or `*`, checked again on every redirect. `pg_js.fetch_timeout` (default 10s, also capped by the time left) and `pg_js.fetch_max_bytes` (default 10MB) bound each request. It is synchronous underneath: concurrent `fetch()` calls run one after another. Bodies are buffered (no streams). Builds without libcurl throw on `fetch()`.
- **Isolation and limits.** No file system, process, environment or module loading (`import` of anything fails). Each function gets one engine context per calling role, cached in the server process (`pg_js.max_contexts`, default 32 per process; `pg_js_contexts()` lists them, `pg_js_reset()` drops them): module-level state survives between calls of the same role in the same process, never across roles or functions, so do not keep per-user data in globals (many end users share the `authenticated` role); `pg_js.context_reuse = off` gives every call a fresh context. Each context's heap is limited by `pg_js.memory_limit` (default 64MB, superuser) and each call's time by `pg_js.time_limit` (default 10s, capped by the superuser setting `pg_js.max_time_limit`); query cancel and `statement_timeout` also stop a running script, and none of these can be caught by the script. The engine stack gets what the kernel stack limit leaves above `max_stack_depth`. A context is rebuilt after an error escapes a call, and when the function is replaced.
- **Trusted.** Any role with `USAGE` on the language may create functions: code can only reach SQL as the caller, the hosts a superuser allowed and the secrets its owner may read.

**Use case:** Webhooks, request validation, signature checks (`crypto.subtle`), response shaping and calls to external APIs next to the data, written in the language of the client.

### `pg_codefs` — Versioned virtual filesystem

A virtual filesystem with git-like versioning, branches, locks, and policies for AI-native development.

```sql
CREATE EXTENSION pg_codefs;
SELECT codefs_write('src/app.py', 'print("hi")', 'main', 'initial commit');
SELECT codefs_read('src/app.py');           -- paths are relative
SELECT * FROM codefs_history('src/app.py');
SELECT * FROM codefs_branch_merge('feature', 'main');
```

**Use case:** Give AI agents a versioned, branchable file workspace stored transactionally in the database.

### `pg_geo` — 2D geometry & spatial indexing

2D geometry types, spatial predicates, and GiST bounding-box indexing with familiar `ST_` functions.

```sql
CREATE EXTENSION pg_geo;
SELECT ST_DistanceSphere(ST_Point(-157.8, 21.3), ST_Point(-156.3, 20.8));
SELECT ST_Contains(poly, ST_Point(-157.8, 21.3)) FROM regions;
```

**Use case:** Store points and polygons and run distance and containment queries with bounding-box indexes.

### `pg_measure` — Units, uncertainty & provenance

A `measurement` column type that stores a value, its standard uncertainty and its SI unit together: error bars propagate through arithmetic and aggregates using the GUM first-order rules, incompatible units are rejected, and conversion covers SI prefixes plus common units (°C, mi, kWh, eV…). A W3C PROV-style provenance log records who wrote each row (graph edges included) and traces what each result was derived from; row-level security limits each role to provenance of tables it can access.

```sql
CREATE EXTENSION pg_measure;
CREATE TABLE runs (id int PRIMARY KEY, g measurement);
SELECT prov_track('runs', 'id', 'pendulum');
INSERT INTO runs VALUES (1, '9.81 ± 0.02 m/s^2'), (2, '9.79(3) m/s^2');
SELECT m_wmean(g), m_convert(m_wmean(g), 'ft/s^2') FROM runs;
SELECT '5 ± 0.1 kg'::measurement * '9.81 ± 0.02 m/s^2';
SELECT * FROM prov_lineage('runs', '1');
```

**Use case:** Keep scientific and engineering results qualified: units checked, error bars propagated, and the origin of every value traceable.

## Third-party extensions

`pg_install` installs extensions that are not part of AlohaDB from package files, removes extensions you do not use (built-in or third-party), and builds packages from extension source code.

```bash
pg_install http-1.6.zip               # install a package
pg_install --info http-1.6.zip        # show what it contains, install nothing
pg_install --list                      # every extension, its source and where it is used
pg_install --list --unused             # only the extensions no database uses
pg_install --remove pg_http            # set an unused extension aside (restorable)
pg_install --restore pg_http           # put it back
pg_install --delete pg_http            # delete it permanently
pg_install --remove --all-unused       # set aside every unused extension
```

`pg_install` works on the installation it belongs to (the one whose `bin/` it is in) and needs write access to it, like `make install`. Before changing anything it connects to the server that uses that installation (standard `-h`, `-p`, `-U`, `-d` options or `PGHOST` and friends; connect as a superuser) to check which extensions each database has created, which libraries the server loads on its own and what `extension_abi_compat` is set to. It refuses to remove or delete an extension that any database has created, whose library is in `shared_preload_libraries`, `session_preload_libraries` or `local_preload_libraries` (including values set with `ALTER DATABASE` or `ALTER ROLE`), in `archive_library` or used by a logical replication slot, or that another installed extension requires; drop it first with `DROP EXTENSION` or change the setting. Databases that do not allow connections cannot be checked, so they block removal unless you pass `--force`. `--offline` skips the server checks (not allowed with `--all-unused`). Built-in extensions that share a library (such as `jsonb_plperl` and `jsonb_plperlu`) are removed and restored together. `-n`/`--dry-run` shows what would happen, and `--delete` and `--all-unused` ask for confirmation unless `-y`/`--yes` is given.

Installing files does not create the extension: run `CREATE EXTENSION` in each database that needs it. Removed extensions are kept under `share/pg_install/removed/` until they are restored or deleted, and installed packages are recorded under `share/pg_install/packages/`. Keep that directory when you upgrade AlohaDB by copying a new release over the old one.

**Package format.** A package is a zip archive with a `manifest.json` and the extension's files:

```
manifest.json
extension/http.control            control and SQL script files
extension/http--1.6.sql
lib/linux-x86_64/http.so          libraries, one directory per platform
lib/windows-x86_64/http.dll
doc/http.md                       optional documentation
```

```json
{
  "format": 1,
  "name": "http",
  "version": "1.6",
  "abi": "alohadb-21",
  "description": "HTTP client for PostgreSQL",
  "files": {
    "extension/http.control": "<sha-256 hex>",
    "extension/http--1.6.sql": "<sha-256 hex>",
    "lib/linux-x86_64/http.so": "<sha-256 hex>"
  }
}
```

`abi` is `alohadb-NN` (the AlohaDB major version) for libraries built against AlohaDB or `postgresql-19` for libraries built against stock PostgreSQL 19. Platform names are `linux-x86_64`, `linux-aarch64`, `macos-x86_64`, `macos-arm64` and `windows-x86_64`. A package without `lib/` (pure SQL or PL/pgSQL) installs on every platform. Before installing, `pg_install` checks every file against its SHA-256 (this catches corrupt downloads; it does not prove who made the package, so install packages only from sources you trust), refuses files the manifest does not list, paths outside `extension/`, `lib/PLATFORM/` and `doc/`, and `extension/` files that are not the control or script files of the package's own extensions, checks that each library is for this CPU and that its magic block matches the declared ABI, and never overwrites a file that belongs to a built-in extension or another package. Reinstalling the same version needs `--force`; installing a newer version replaces the old one (keep the upgrade scripts in the package so `ALTER EXTENSION ... UPDATE` works) and refuses to drop an extension or library of the old version that is still in use. If an install fails part way (on Windows, for example, a library the server has loaded cannot be replaced), run it again with `--force` after fixing the cause, or remove the package with `--delete`.

**Building packages.** `pg_install --build SRCDIR` builds an extension with PGXS (`make USE_PGXS=1`) against this installation and writes `NAME-VERSION-alohadb-NN-PLATFORM.zip`; `--build SRCDIR --pg-config /path/to/postgresql-19/bin/pg_config` builds against stock PostgreSQL 19 instead and makes a `postgresql-19` package. `pg_install --pack DIR` packages files you already built, laid out as `extension/`, `lib/` (flat for the current platform, or one directory per platform) and `doc/`. `--name`, `--package-version`, `--abi`, `--platform` and `-o` override the defaults. Build one package per platform, or combine the `lib/PLATFORM/` directories of several builds into one package with `--pack`.

**PostgreSQL 19 libraries (`extension_abi_compat`).** AlohaDB is built on PostgreSQL 19.0, but it changes some internal structures, so by default the server refuses libraries built for PostgreSQL 19 (`incompatible library ... library is version 19`). Setting `extension_abi_compat = 'pg19'` (in `postgresql.conf` or with `ALTER SYSTEM`, then reload) also accepts them. Most extensions that add types, functions, operators or foreign data wrappers work this way. Extensions that reach into the executor or planner internals can misbehave or crash the server, and nothing can tell the two kinds apart when the library is loaded, so test such an extension before relying on it; rebuilding it against AlohaDB (`pg_install --build`) is always the safer choice. Libraries that call PostgreSQL functions AlohaDB has removed fail to load with an "undefined symbol" error. Libraries built for other PostgreSQL versions (17, 18, ...) are always refused. The old setting value `'pg18'` is still accepted in configuration files but no longer allows anything: PostgreSQL 18 libraries cannot work with a PostgreSQL 19-based server.

**Conflicting extensions.** A few well-known extensions define objects with the same names as part of AlohaDB. `pg_install` refuses to install them, and the server refuses `CREATE EXTENSION` and refuses to load their libraries, while the built-in extension they collide with is installed. Remove the built-in first (`pg_install --remove pg_http`), or do without the third-party extension. When the collision is with the core server, the extension cannot be used with AlohaDB.

| Third-party extension | Conflicts with | Why |
|---|---|---|
| `vector` | core server | AlohaDB has the `vector` type and the `hnsw` and `ivfflat` index methods built in, so you do not need it |
| `http` | `pg_http` | both define `http_get()`, `http_post()`, `http_put()` and `http_delete()` in `public` |
| `columnar` | `pg_columnar` | both define the `columnar` table access method |
| `citus_columnar`, `citus` | `pg_columnar` | both define the `columnar` table access method |

Installing a package whose extension has the same name as a built-in extension is refused the same way until the built-in is removed. `pg_install --restore` refuses to bring a built-in back while a conflicting extension is installed. A conflicting library listed in `shared_preload_libraries` does not stop the server from starting: it is skipped with a warning in the server log.

**After upgrading AlohaDB.** Copying a new release over an installation brings back the built-in extensions you removed. If you replaced one with a conflicting extension, the server refuses that extension again until you run `pg_install --remove` for the built-in once more (the new copy replaces the older removed one). Packages built for `alohadb-21` keep working across 21.x releases; a new major version (22) needs packages rebuilt for it.

## Building for macOS, Linux & Windows

AlohaDB builds from source with Meson + Ninja (the toolchain PostgreSQL 19 uses), producing the server plus the bundled `pg_*` extensions. Build natively on each OS. A few extensions depend on external native libraries (ONNX Runtime, Apache Arrow, librdkafka, OpenCL/CUDA): the core server builds everywhere, while full extension parity on Windows may require a reduced set.

### Linux

```sql
# build deps: meson, ninja, bison, flex, readline, zlib, openssl, icu
# optional, for Storage image transformations: libjpeg-turbo, libpng, libwebp
#   (Debian/Ubuntu: libjpeg-turbo8-dev or libjpeg-dev, libpng-dev, libwebp-dev;
#    Fedora/RHEL: libjpeg-turbo-devel, libpng-devel, libwebp-devel)
git clone https://github.com/Vern-AllWorks-LLC/alohadb.git
cd alohadb/alohadb-20.0
meson setup builddir --prefix=/opt/alohadb -Drpath=true -Dplpython=enabled   # plpython needs python3-devel
ninja -C builddir -j$(nproc)
sudo ninja -C builddir install
# or run the guided installer:  sudo bash install.sh
```

**Tip:** The bundled `install.sh` checks prerequisites, installs dependencies, builds, and initializes a data directory automatically.

### macOS

```sql
brew install meson ninja icu4c openssl readline
brew install jpeg-turbo libpng webp     # optional: Storage image transformations
git clone https://github.com/Vern-AllWorks-LLC/alohadb.git
cd alohadb/alohadb-20.0
meson setup builddir --prefix=/opt/alohadb -Drpath=true
ninja -C builddir
ninja -C builddir install
```

**Tip:** Export `PKG_CONFIG_PATH` for keg-only Homebrew formulae (icu4c, openssl, jpeg-turbo) so Meson can locate them.

### Windows

```sql
:: Visual Studio 2022 + Meson + Ninja (PG19 supports MSVC via Meson)
git clone https://github.com/Vern-AllWorks-LLC/alohadb.git
cd alohadb\alohadb-20.0
meson setup builddir --prefix=C:\alohadb
ninja -C builddir
ninja -C builddir install
```

**Tip:** Run from an "x64 Native Tools Command Prompt for VS 2022". Extensions needing ONNX/Arrow/CUDA may be excluded from Windows builds. With MSYS2/MinGW-w64, install `mingw-w64-x86_64-libjpeg-turbo`, `mingw-w64-x86_64-libpng` and `mingw-w64-x86_64-libwebp` for Storage image transformations.

### Automated builds (GitHub Actions)

A matrix of `ubuntu-latest`, `macos-14`, `macos-13` and `windows-latest` runners can run the Meson/Ninja build on each and publish the packaged server (tarball, `.pkg`, or `.msi`) as a release artifact.

**Use case:** Produce installable AlohaDB packages for all three platforms from one push, with optional notarization/signing steps.

## Names in AlohaDB 21 and upgrading from 20.x

AlohaDB 21 dropped its own program, file and extension names in favour of PostgreSQL's, so that PostgreSQL tooling (drivers, `pg_config`/PGXS builds, Patroni, packaging scripts, monitoring agents, tutorials) works without changes.

**Programs:** `alohadb` → `postgres`, `al_amcheck` → `pg_amcheck`, `al_archivecleanup` → `pg_archivecleanup`, `al_basebackup` → `pg_basebackup`, `al_checksums` → `pg_checksums`, `al_combinebackup` → `pg_combinebackup`, `al_config` → `pg_config`, `al_controldata` → `pg_controldata`, `al_createsubscriber` → `pg_createsubscriber`, `al_ctl` → `pg_ctl`, `al_dump` → `pg_dump`, `al_dumpall` → `pg_dumpall`, `al_isready` → `pg_isready`, `al_receivewal` → `pg_receivewal`, `al_recvlogical` → `pg_recvlogical`, `al_resetwal` → `pg_resetwal`, `al_restore` → `pg_restore`, `al_rewind` → `pg_rewind`, `al_test_fsync` → `pg_test_fsync`, `al_test_timing` → `pg_test_timing`, `al_upgrade` → `pg_upgrade`, `al_verifybackup` → `pg_verifybackup`, `al_waldump` → `pg_waldump`, `al_walsummary` → `pg_walsummary`, `albench` → `pgbench`, `alclusterdb` → `clusterdb`, `alcreatedb` → `createdb`, `alcreateuser` → `createuser`, `aldropdb` → `dropdb`, `aldropuser` → `dropuser`, `alinitdb` → `initdb`, `alreindexdb` → `reindexdb`, `alsql` → `psql`, `alvacuumdb` → `vacuumdb`. The server process title is `postgres: ...` and the default `syslog_ident` is `postgres`.

**Data directory files:** `alohadb.conf` → `postgresql.conf`, `alohadb.auto.conf` → `postgresql.auto.conf`, `al_hba.conf` → `pg_hba.conf`, `al_ident.conf` → `pg_ident.conf`, `alohadb.pid` → `postmaster.pid`, `alohadb.opts` → `postmaster.opts`.

**Extensions:** every AlohaDB extension is now `pg_<name>`. Where `pg_<name>` is already used by a well-known extension, a distinct name was chosen (for example `pg_cronjobs`, `pg_ftsearch`, `pg_gql`, `pg_json_schema`, `pg_parquetio`) so the other one can still be installed next to it.

| AlohaDB 20.x | AlohaDB 21 |
|---|---|
| `alohadb_analytics` | `pg_contagg` |
| `alohadb_approx` | `pg_approx` |
| `alohadb_audit` | `pg_audit` |
| `alohadb_bitemporal` | `pg_bitemporal` |
| `alohadb_branch` | `pg_branch` |
| `alohadb_cache` | `pg_cache` |
| `alohadb_cdc_arrow` | `pg_cdc_arrow` |
| `alohadb_chart` | `pg_chart` |
| `alohadb_codefs` | `pg_codefs` |
| `alohadb_columnar` | `pg_columnar` |
| `alohadb_context` | `pg_context` |
| `alohadb_cron` | `pg_cronjobs` |
| `alohadb_distributed` | `pg_distributed` |
| `alohadb_embeddings` | `pg_embeddings` |
| `alohadb_federated` | `pg_federated` |
| `alohadb_geo` | `pg_geo` |
| `alohadb_gpu` | `pg_gpu` |
| `alohadb_graph` | `pg_graph` |
| `alohadb_graphql` | `pg_gql` |
| `alohadb_http` | `pg_http` |
| `alohadb_inference` | `pg_inference` |
| `alohadb_intent` | `pg_intent` |
| `alohadb_jsonschema` | `pg_json_schema` |
| `alohadb_kafka` | `pg_kafka` |
| `alohadb_learned_stats` | `pg_learned_stats` |
| `alohadb_lineage` | `pg_lineage` |
| `alohadb_measure` | `pg_measure` |
| `alohadb_model_registry` | `pg_model_registry` |
| `alohadb_ndarray` | `pg_ndarray` |
| `alohadb_nl2sql` | `pg_nl2sql` |
| `alohadb_nosql` | `pg_nosql` |
| `alohadb_objectstore` | `pg_objectstore` |
| `alohadb_ontology` | `pg_ontology` |
| `alohadb_parquet` | `pg_parquetio` |
| `alohadb_pg19compat` | `pg_compat19` |
| `alohadb_pipeline` | `pg_pipeline` |
| `alohadb_pool` | `pg_pool` |
| `alohadb_python` | `pg_python` |
| `alohadb_query_store` | `pg_query_store` |
| `alohadb_queue` | `pg_queue` |
| `alohadb_ratelimit` | `pg_ratelimit` |
| `alohadb_realtime` | `pg_realtime` |
| `alohadb_remote_config` | `pg_remote_config` |
| `alohadb_restapi` | `pg_restapi` |
| `alohadb_scale` | `pg_scale` |
| `alohadb_schema_change` | `pg_schema_change` |
| `alohadb_search` | `pg_ftsearch` |
| `alohadb_temporal` | `pg_temporal` |
| `alohadb_tiering` | `pg_tiering` |
| `alohadb_timeseries` | `pg_tsmanage` |
| `alohadb_tsfunc` | `pg_tsfunc` |
| `alohadb_unified` | `pg_unified` |
| `alohadb_vault` | `pg_vault` |
| `alohadb_vector` | `pg_vector` |
| `alohadb_vectorize` | `pg_vecexec` |

**Inside the extensions:** functions, tables and types named `alohadb_<name>...` take the new extension name as prefix (`alohadb_vault_store()` → `pg_vault_store()`, `alohadb_cron_jobs` → `pg_cronjobs_jobs`, `alohadb_time_bucket()` → `pg_time_bucket()`), except the role `alohadb_vault_admin`, which is now `vault_admin` (role names starting with `pg_` are reserved). Settings moved under the extension's own prefix, as is the PostgreSQL convention: `alohadb.audit_enabled` → `pg_audit.enabled`, `alohadb.cron_database` → `pg_cronjobs.database`, `alohadb.cache_max_entries` → `pg_cache.max_entries`, `alohadb.remote_host` → `pg_remote_config.host`, and so on. Core functions `alohadb_apply_profile()` / `alohadb_detect_hardware()` are now `pg_apply_profile()` / `pg_detect_hardware()`. Functions without an `alohadb_` prefix (`cache_get`, `cron_schedule`, `read_parquet`, `search_bm25`, ...) are unchanged.

**Converting your SQL and scripts:** `pg_alohadb_convert_sql` rewrites SQL scripts, dumps, configuration files and shell scripts from the old names to the new ones. It changes only names AlohaDB defined, prints a report of every rename, and keeps `FILE.bak` copies.

```sql
pg_alohadb_convert_sql --check migrations/*.sql deploy.sh     # report only
pg_alohadb_convert_sql migrations/*.sql deploy.sh             # convert in place
pg_alohadb_convert_sql < old_dump.sql > new_dump.sql
```

**Before upgrading a 20.2 / 20.3 cluster that uses `alohadb_embeddings`:** its `embedding_model.embed_fn` column was a `regprocedure`, which `pg_upgrade` refuses to carry over. Change it to text on the old server first (`pg_embeddings` 1.1 stores it as text and re-qualifies the values):

```sql
ALTER TABLE embedding_model ALTER COLUMN embed_fn TYPE text USING embed_fn::text;
```

**Converting a database cluster:** upgrade with `pg_upgrade` as usual (it still finds the old `al_*` programs and `alohadb.conf` / `alohadb.pid` of the 20.x cluster, and the server still loads libraries and functions stored under their old names), then run `pg_alohadb_convert_db`. It renames the installed `alohadb_*` extensions in every database in place — tables, functions, types, indexes, constraints, roles, comments, `ALTER DATABASE/ROLE ... SET` settings and scheduled job commands — without copying or losing data, and updates them to their current versions (for example `pg_cache` 1.0 → 2.0). With `-D` it also renames and converts the configuration files.

```sql
pg_upgrade -b /old/bin -B /new/bin -d /old/data -D /new/data --copy
pg_alohadb_convert_db -D /new/data --config-only     # server stopped: conf files, shared_preload_libraries
pg_ctl -D /new/data start
pg_alohadb_convert_db -U postgres                     # every database (or -d DBNAME)
```

**Tip:** Application code that calls renamed functions (for example `alohadb_vault_fetch()`) or sets renamed settings needs the same conversion; run `pg_alohadb_convert_sql` over it. A dump taken from 20.x can be converted with `pg_alohadb_convert_sql` and restored into 21.

## Release notes

### 22.2.0 — December 2026

**Raft failover, a working connection pooler and Kafka/Kinesis consumers, and AlohaDB Pro in every package.** Still based on PostgreSQL **19.0**; no `pg_upgrade` is needed from 22.1. In existing databases run `ALTER EXTENSION pg_pool UPDATE;`, `ALTER EXTENSION pg_kafka UPDATE;` and `ALTER EXTENSION pg_pipeline UPDATE;` (new versions: `pg_pool` 1.2, `pg_kafka` 1.1, `pg_pipeline` 1.1) for each extension you use. 61 bundled extensions (new: `pg_raft`).

- **Automatic failover with Raft** (`replication_mode = 'raft'`, new extension `pg_raft`). Three or more servers elect a leader (pre-vote, persisted terms and votes); the leader takes writes, commits wait for a majority (synchronous replication with `ANY (majority - 1)`), and when it fails or loses its majority another member takes over within a few election timeouts. The WAL is the Raft log: each leadership is a new timeline, so a member that falls behind or diverged rejoins by itself (pg_rewind, or a fresh copy of the leader when that is not possible). Configure `raft_node_id`, `raft_members` (`id=host:port,...`) and `raft_conninfo`; `pg_promote()` is refused in Raft mode; `pg_raft_status()` and the `pg_raft_members` view show the state. Tested with leader crashes and freezes under load without losing an acknowledged commit. Streaming replication without Raft is unchanged. See *Automatic failover with Raft* in the replication guide.
- **`pg_pool` 1.2 is a working connection pooler.** Clients connect to `pg_pool.port` (TCP and Unix socket) and share server connections per database and role, in transaction (default) or session mode. Authentication follows `pg_hba.conf` (SCRAM-SHA-256 with channel binding, password, trust, peer; the pooler never sees SCRAM passwords), TLS from the server's `ssl_*` settings (also direct TLS), client settings follow the client from connection to connection, and named prepared statements, `PREPARE` and `LISTEN` keep their server connection. Cancel requests, `COPY` and pipelining pass through. New settings `pg_pool.listen_addresses`, `mode`, `max_client_connections`, `wait_timeout`, `idle_timeout`, `tls`, `server_host`; `pool_status()` shows `client_connections`.
- **`pg_kafka` 1.1: working Kafka and Kinesis consumers.** One long-lived client per Kafka consumer, offsets committed only after the rows are committed (at-least-once), TLS and SASL client settings (settings that load code or run commands are refused); Kinesis streams over the public API with Signature Version 4, per-shard progress and parent shards before their children. JSON payloads become `jsonb`; binary payloads go to `payload_raw`. Consumers back off after errors (1 s doubling to 60 s). Consumer definitions are superuser-only. The packages include the Kafka client library on every platform.
- **`pg_pipeline` 1.1: pipelines run.** The 1.0 worker never ran a task. Tasks now run in parallel up to `pg_pipeline.max_parallel`, as the role that owns the pipeline, with dependencies, failure handlers, retries and timeouts; `pipeline_cancel()` and `pipeline_drop()`; non-superusers manage only their own pipelines; dependency cycles are refused.
- **AlohaDB Pro is included in every package** (Linux, macOS and now Windows) and is switched on by a licence key; no separate download. New: **free 30-day trial keys** (https://vernallworks.com/account/trial.php), and monthly or annual licences per server. Expiry is now firm: the Pro functions stop on the expiry date, after warnings 14, 7 and 1 day(s) before (22.1 and earlier kept working for 30 days after it). The licence functions show `kind` and `days_left`.
- `pg_install`: built-in groups are named consistently on every file system, and `--restore` accepts any extension of a removed group.

### 22.1.0 — December 2026

**Fixes for the extensions that 22.0 listed as limited, and secrets kept out of the logs.** Still based on PostgreSQL **19.0**; no `pg_upgrade` is needed from 22.0. In existing databases run `ALTER EXTENSION pg_cronjobs UPDATE;`, `ALTER EXTENSION pg_queue UPDATE;`, `ALTER EXTENSION pg_tiering UPDATE;`, `ALTER EXTENSION pg_objectstore UPDATE;` and `ALTER EXTENSION pg_embeddings UPDATE;` (new versions: `pg_cronjobs` 1.1, `pg_queue` 1.1, `pg_tiering` 1.1, `pg_objectstore` 1.1, `pg_embeddings` 1.2) for each extension you use.

- **Secrets stay out of the server log.** A reload logs `parameter "pg_vault.passphrase" changed` without the value, an invalid value for a secret setting is reported without the value, and statements that name a secret setting or call `pg_vault_store()`, `pg_vault_rotate_key()` or `audit_decrypt_log()` are logged as `<hidden: the statement contains a secret>` (by `log_statement`, duration logging and `log_min_error_statement`), without bind parameters. The secret settings are `pg_vault.passphrase`, `pg_audit.encryption_key`, `alohadb_pro.license_key`, `pg_restapi.jwt_secret`, `pg_restapi.api_token`, `pg_restapi.otlp_token`, `pg_restapi.storage_s3_secret_access_key`, `pg_restapi.storage_s3_session_token` and `pg_remote_config.password`; all of them are superuser-only even before their library is loaded. `pg_remote_config.password`, `pg_restapi.api_token` and `pg_restapi.otlp_token` no longer appear in `SHOW ALL`.
- **`pg_audit`** redacts passwords and secret literals when it writes an entry (not only when decrypting), so the log files no longer hold them. `MERGE`, `TRUNCATE` and `COPY ... FROM` are now audited: new operations `merge`, `truncate` and `copy_from`, on by default. Each entry holds only its own statement, not the whole multi-statement string or extension script.
- **`pg_cronjobs` 1.1: jobs run as their own role in their own database.** Each job connects to the database in its `database` column as the role in its `username` column (by default the role that scheduled it, in the scheduler's database), so the role needs `LOGIN` and `CONNECT`. Jobs used to run as the bootstrap superuser whatever those columns said. Non-superusers can only create, change or remove their own jobs. The update gives existing jobs without a role or database the bootstrap superuser and the scheduler's database, so they keep running as before; existing jobs whose `username` names a role (the default was the role that scheduled them) now run as that role, so check `pg_cronjobs_jobs` after the update. `pg_cronjobs.database` now needs a restart.
- **`pg_queue` 1.1:** `queue_receive()` delivers a message again when its visibility timeout runs out without an ack (`delivery_count` goes up), and deletes messages older than the queue's `retention_period`. New `queue_purge_expired(queue_name)` for queues that are not read regularly. The helper cron jobs from the 22.0 guide are no longer needed.
- **`pg_cdc_arrow` writes standard Arrow IPC streams.** Every message is a complete Arrow IPC stream that any Arrow reader opens, with new leading columns `_op` (`insert`, `update`, `delete`), `_table` (`schema.table`), `_lsn` and `_xid`. Streaming clients such as `pg_recvlogical` work. New options `tables` (decode only these tables) and `format` (`legacy` for the 22.0 framing; consumers that decode the 22.0 format must switch to an Arrow reader or set `format = legacy`). Vector columns whose first rows in a batch were NULL shifted the values of later rows.
- **`pg_objectstore` 1.1 works with S3 and S3-compatible stores.** Every S3 call failed with `missing access_key_id`; requests are now signed with standard SigV4, and an `endpoint` (host, `host:port` or URL) uses path-style addressing and keeps the bucket. `objectstore_list()` no longer cuts the prefix to 7 characters, unescapes keys and fills in `last_modified`. `objectstore_read_csv()` works again (new `objectstore_parse_csv()` parses CSV in memory). `objectstore_get_text()` is logged and rejects bytes that are not valid in the database encoding.
- **`pg_tiering` 1.1:** `pg_tiering_check_now()` works (it runs in the caller's transaction, returns the number of partitions moved, superuser-only by default), `pg_tiering_status()` shows each rule's `partitions_moved`, `last_check` and `last_error`, and tables outside the `public` schema work. A failing rule is logged and recorded instead of stopping the worker in a crash loop; partition names in the log are no longer garbled; `pg_tiering.check_interval = 0` turns off periodic checks instead of checking continuously. `pg_tiering.database` now needs a restart.
- **`pg_scale`:** the suspend marker moved from `/tmp/pg_suspended` to `pg_suspended` in the data directory (new superuser setting `pg_scale.marker_file`; empty for none). It is no longer written through symbolic links, and a stale marker is removed when the server starts. New activity after a suspend clears the suspended state and removes the marker. `scale_configure()` values are no longer overwritten by every reload. New settings `pg_scale.check_interval` (default 10 s) and `pg_scale.database` (default `postgres`, restart); short sessions between two samples now count as activity.
- **`pg_ratelimit`:** when all `pg_ratelimit.max_entries` buckets are in use, idle buckets (fully refilled, no requests in the sliding window) are removed to make room; only if none is idle does the call fail, now with `pg_ratelimit: all N buckets are in use`. `ratelimit_remaining()` returns NULL for a key it has not seen (it returned 0).
- **`pg_restapi`:** a bearer token that is neither an API key nor a JWT, with `pg_restapi.api_token` unset, is refused with 401 `invalid bearer token`. It used to be ignored, and the request ran as `pg_restapi.default_role`.
- **`pg_http`** supports `https://` URLs (through libcurl, with certificate and host name checks against the system CA bundle; no redirects, the same 16 MB response limit).
- **`pg_embeddings` 1.2:** models with the `l1` metric get an HNSW index (`vector_l1_ops`); the update creates the missing indexes. `ivfflat` has no L1 operator class, so `l1` models on `ivfflat` are still searched without an index.
- AlohaDB Pro 22.1: a grant on `pg_llm_complete_content` is enough (no grant on `pg_llm_complete_content_c` needed), the LLM request size limit is the new setting `pg_nl2sql.max_request_size` (default 64 MB, was a fixed 8 MiB), and `agentmem_backfill_embeddings()` embeds memories stored before an embedding model was configured (`pg_nl2sql` 1.4, `pg_agentmem` 1.4).
- Fixed: `CREATE EXTENSION test_simulation` failed in production installations (the test-only extension's SQL files are no longer installed there).
- Still previews in 22.1: `pg_kafka`, `pg_pipeline` and the `pg_pool` connection proxy.

### 22.0.0 — December 2026

**Rebased on PostgreSQL 19.**

- Based on PostgreSQL **19.0** (from 18.7). This is a new PostgreSQL major version, hence AlohaDB 22: the catalog format changed, so existing clusters need `pg_upgrade` or dump/restore, and extension libraries (and `pg_install` packages, ABI `alohadb-22`) must be rebuilt. Existing `hnsw` / `ivfflat` indexes carry over unchanged.
- `pg_upgrade`, `pg_dump` and `psql` know that AlohaDB 20 and 21 are based on PostgreSQL 18, so they upgrade, dump and describe those servers correctly.
- `pg_compat19` is now empty: everything it backported is built in. It is kept so that dumps of databases that used it restore. Before a `pg_upgrade`, `DROP EXTENSION pg_compat19` (its objects would collide with the built-in ones) and re-create it afterwards if wanted.
- `extension_abi_compat = 'pg19'` replaces `'pg18'`: it allows libraries built for stock PostgreSQL 19. `pg_install` packages use the `postgresql-19` ABI. `'pg18'` is still accepted but allows nothing.
- The `lirs` buffer eviction strategy and the lock-free buffer mapping table were ported to PostgreSQL 19's buffer manager (64-bit buffer state, no freelist, victim buffers pinned by the strategy).
- `replication_mode = 'raft'` and the `raft_*` settings are accepted but have no effect yet (no leader election, automatic failover or commit quorum); use streaming replication with `synchronous_standby_names` (see the [replication how-to guide](docs/howto/replication.md)). Its shared memory, which was never allocated before, is now set up.
- Security fixes: `pg_vault.passphrase` could be read by any role (`SHOW`); NULL arguments to `pg_ratelimit` functions crashed the server and `session_touch()` always crashed; `ratelimit_reset_all()`, `scale_suspend()`, `scale_configure()` and `pool_reset()` were executable by every role (`pg_ratelimit`, `pg_scale` and `pg_pool` 1.1; run `ALTER EXTENSION ... UPDATE` in existing databases); `alohadb functions deploy --grant` left functions callable by `PUBLIC`.
- Fixed: `pg_realtime` failed on every change to a subscribed table (since 21.0). `pg_audit.encryption_key` now must be 64 hex digits; an invalid key used to be accepted and every entry was then written in plaintext. `session_get_all()` escapes keys; `ratelimit_sliding_window()` rejects windows over 60 seconds instead of silently shortening them.
- `pg_pool`: the connection proxy is not implemented yet, and the documentation and log now say so (the worker never opened its port).
- Fixed: `pg_cronjobs` day-of-week schedules (1–6 never ran, 0 ran every day; 7 is now accepted for Sunday) and jobs skipped when several were due at once; `objectstore_put()` crashed the server.
- The documentation now states known limitations of `pg_queue`, `pg_kafka`, `pg_cdc_arrow`, `pg_objectstore`, `pg_tiering` and `pg_pipeline`.
- Secret settings (`pg_vault.passphrase`, `pg_audit.encryption_key`, `alohadb_pro.license_key`) set in `postgresql.conf` are hidden from ordinary roles even before their library is loaded.
- Fixed: `pg_rewind` refused targets with xxHash3 data checksums unless `wal_log_hints` was on.
- Fixed: `pg_install --build` with `--pg-config` of a stock PostgreSQL 19 installation (it still expected 18).
- New step-by-step how-to guides in `docs/howto` (also on the website).

### 21.11.0 — December 2026

**LLM document extraction and AlohaDB Pro.**

- **AlohaDB Pro.** LLM-based extraction of data from files, agent memory and natural-language-to-SQL are now licensed add-on extensions, shipped separately and installed into AlohaDB with a licence key (checked offline):
  - **New: `pg_docextract`** reads PDF, Word, Excel, PowerPoint, legacy Office and OpenDocument files, HTML, text, CSV and images and has the LLM enter their data into ordinary tables, with the JSON schema generated from the table definitions, child tables filled per parent row, long documents split, and processed files archived to a dated directory outside the database.
  - **`pg_agentmem` and `pg_nl2sql` moved to AlohaDB Pro** and are no longer included in the AlohaDB packages. Releases up to 21.10 keep them under the MIT licence.
  - Details and licences: info@vernallworks.com.
- **Client SDKs split.** `alohadb` (Python) 0.2 and `@alohadb/client` (TypeScript) 0.2 keep `rpc()`, `functions()`, `graph`, `traces`, errors and retries, and the local development CLI. `memory` and the MCP server move to the AlohaDB Pro client packages (`alohadb-pro`, `@alohadb/pro`, with a new `extract`). On the open-source clients `db.memory` raises an error that names the Pro package.
- **Tests:** `contrib/pg_restapi/test_rpc_http.sh` now covers the RPC API and API keys with its own test functions.
- **Upgrading:** a binary swap from 21.10; databases that use neither extension need nothing. The 21.11 packages no longer contain `pg_agentmem` and `pg_nl2sql`: where a database uses them, install AlohaDB Pro into the new installation and run `ALTER EXTENSION pg_nl2sql UPDATE; ALTER EXTENSION pg_agentmem UPDATE` (or stay on 21.10); otherwise their functions fail after the upgrade.

### 21.10.0 — December 2026

**JavaScript edge functions, typed Parquet reads with pushdown, and post-quantum cryptography.**

- **JavaScript functions and edge functions (`pg_js`):** a new trusted procedural language, `js`, on an embedded ES2023+ engine built from vendored source, with web-platform APIs (`Request`, `Response`, `Headers`, `URL`, `TextEncoder`, Web Crypto digests and HMAC, timers, `console`, `fetch()` restricted by `pg_js.fetch_allowed_hosts`), SQL access as the caller (``sql`...` `` and `db.query`), secrets (`env.get`), per-function-and-role cached contexts and heap, time and stack limits. `/functions/v1/<name>` passes JavaScript functions the full request (headers, URL, binary bodies) and sends the `Response` they return. `alohadb functions new|deploy|list|invoke|delete` manages `functions/<name>/index.js`. See `pg_js`.
- **Typed Parquet reads (`pg_parquetio` 1.4):** the new `parquetio` foreign data wrapper and `read_parquet_typed()` query Parquet files (a file, a directory, a glob, hive-style `key=value` partitions, `https://` URLs and `s3://` objects) with real column types instead of `jsonb` rows: decimals, dates, times and timestamps in every unit, UUIDs, JSON, unsigned integers, lists as arrays and other nesting as `jsonb`, every common encoding (dictionary, RLE, DELTA_*, BYTE_STREAM_SPLIT, data page v2) and codec (Snappy, GZIP, ZSTD, LZ4). Only referenced columns are read; conditions skip row groups and pages by statistics and files by partition value, with results unchanged; estimates come from the file metadata; scans run in parallel over row groups; `EXPLAIN` shows files, row groups and pages read and skipped; `IMPORT FOREIGN SCHEMA` creates tables from the files. Remote files are read with HTTP range requests (S3 with AWS Signature V4, S3-compatible endpoints) and need `pg_parquetio.allowed_urls`. `write_parquet()` gains `gzip`, `zstd` and `lz4`, a `page_rows` argument and page indexes. `pg_parquetio.allowed_paths` prefixes now match whole path components (`/data` no longer allows `/data2`). See *Parquet foreign tables* under `pg_parquetio` and `bench/analytics` (Parquet variant of the analytics benchmark). Run `ALTER EXTENSION pg_parquetio UPDATE`.
- **Post-quantum cryptography (`pg_postquantum`):** a new trusted extension with ML-KEM key encapsulation (FIPS 203), ML-DSA signatures (FIPS 204) and `pq_encrypt`/`pq_decrypt`, public-key encryption of stored data with hybrid X25519 + ML-KEM-768 (X-Wing combiner) and AES-256-GCM, so data recorded today can't be decrypted later with a quantum computer. See `pg_postquantum`.
- **Post-quantum TLS in the Linux packages:** the Linux release packages bundled Ubuntu 22.04's OpenSSL 3.0, which has no ML-KEM, so the hybrid `X25519MLKEM768` default of 21.9 fell back to X25519 there. They now bundle OpenSSL 3.5 LTS (3.5.10), and every package's smoke test checks that the server negotiates `X25519MLKEM768`. macOS, Windows and the Docker image already had OpenSSL 3.5 or later.
- **`pgcrypto`:** `pgp_sym_encrypt` and `pgp_pub_encrypt` encrypt with AES-256 by default instead of AES-128 (Grover's algorithm halves the strength of symmetric keys against a quantum computer). Existing data decrypts as before; pass `cipher-algo=aes128` for the old behaviour.
- **Upgrading:** a binary swap from 21.9. Run `ALTER EXTENSION pg_parquetio UPDATE` in each database that has it; `CREATE EXTENSION pg_js` to use JavaScript functions and `CREATE EXTENSION pg_postquantum` for post-quantum cryptography.

### 21.9.0 — December 2026

**Several HTTP workers for `pg_restapi`.**

- **Parallel HTTP API:** `pg_restapi` serves HTTP with several background-worker processes (`pg_restapi.workers`, default automatic: the number of CPUs, at most 4 and at most a quarter of `max_worker_processes`; Linux and FreeBSD, one worker elsewhere). REST, RPC, `/auth/v1`, storage and functions requests now run in parallel instead of one at a time. Realtime, the OTLP/gRPC port and the periodic jobs stay in worker 0; WebSocket connections that reach another worker are handed to it (relayed when they use TLS), so presence and broadcasts work as before. `pg_restapi.max_connections` now counts per worker; raise `max_worker_processes` when you set more workers. `pg_restapi.workers = 1` keeps the single-worker server. See *Several workers* under `pg_restapi`.
- **Faster responses under load:** the HTTP server sends each response as soon as it is ready instead of after the other requests of its event-loop round, and picks up new connections after every busy round.
- **API keys:** requests authenticated with an `ak_` key no longer update the key's `last_used_at` every time (now at most once a minute), which made all requests with one key wait for each other and turned every read into a write.
- **`pg_auth` 1.3:** rate-limit counters are kept per server process, so sign-ins from one client address (or from behind one proxy) no longer wait for each other's password hashing. Run `ALTER EXTENSION pg_auth UPDATE`.
- **WAL group commit fix:** a committing backend that queued behind a WAL flush already collecting its followers could be left waiting until some other backend flushed WAL, stalling commits (and the requests waiting on their row locks) for seconds under light concurrency. It now flushes itself.
- **Benchmarks:** `bench/apiload` compares one and two workers (`results/workers.md`).
- **Post-quantum key exchange by default:** the server's `ssl_groups` default is now `X25519MLKEM768:X25519:prime256v1`, so TLS connections from clients with OpenSSL 3.5 or later (including `psql` and libpq built with it) use hybrid X25519 + ML-KEM-768 key exchange; older clients keep using X25519 or P-256. The new `pg_restapi.ssl_groups` setting does the same for the HTTPS API. With an OpenSSL older than 3.5 the defaults fall back to the classical groups. A `postgresql.conf` that sets `ssl_groups` explicitly keeps its value.
- **`pg_vault`:** new and updated secrets are encrypted with AES-256 instead of pgcrypto's default AES-128. Existing secrets are still read; `pg_vault_rotate_key(old, new)` re-encrypts them all with AES-256 (the same passphrase twice keeps it).
- **Upgrading:** a binary swap from 21.8. Run `ALTER EXTENSION pg_auth UPDATE` in each database that has it. Check `max_worker_processes` if you set `pg_restapi.workers` above the automatic value.

### 21.8.0 — December 2026

**Security fixes, a container image, a local development CLI and benchmarks.**

- **Security review fixes:** `pg_restapi` closes connections that send a request or read a response too slowly (`pg_restapi.request_timeout`, default 30 s), scans chunked bodies and headers in linear time, contains errors to the connection that caused them instead of restarting the worker (a deeply nested Realtime message could end it), returns `bytea` results of `/functions/v1` exactly, frees the identity replaced by a Realtime `access_token`, checks `realtime.messages` insert policies on persisted broadcasts as the sender, and limits a channel to 100 `postgres_changes` entries. Storage: a signed upload URL with `upsert` needs the right to update an existing object, and `move` into another bucket applies that bucket's size and type limits. pg_auth 1.2: phone sign-up pre-registration, a TOTP guess limit per factor, the rightmost `X-Forwarded-For` entry, and host-confined `uri_allow_list` globs (`ALTER EXTENSION pg_auth UPDATE`).
- **Container image:** `docker/Dockerfile` builds an image with every extension, and `docker/compose.yaml` starts a local stack (SQL on port 54320, HTTP API on 8432). Tagged releases publish `ghcr.io/vern-allworks-llc/alohadb` for amd64 and arm64. See `docker/README.md`.
- **Development CLI:** the Python package's `alohadb` command gains `start`, `stop` and `status` (the compose stack), `db diff` (writes a migration with what the database has and `migrations/` lacks, using a temporary shadow database) and `db push`.
- **SDK publishing:** the Python and TypeScript clients are published from tags (`sdk-python-v*`, `sdk-ts-v*`) with trusted publishing; see `clients/PUBLISHING.md`.
- **Benchmarks:** `bench/` holds reproducible runners and results for analytic queries (heap vs `pg_columnar`), long-term agent memory retrieval (`pg_agentmem`) and HTTP API load.
- **Upgrading:** a binary swap from 21.7. Run `ALTER EXTENSION pg_auth UPDATE` in each database that has it.

### 21.7.0 — December 2026

**Faster and more widely compatible `pg_restapi`.**

- **Persistent connections:** the HTTP server keeps connections open between requests (HTTP/1.1 keep-alive) and answers pipelined requests in order, for every endpoint (REST, auth, storage, functions, RPC, OTLP). Over TLS this saves a handshake per request. New settings `pg_restapi.keepalive_timeout` (default 15 s; `0` = one request per connection, as before) and `pg_restapi.keepalive_requests` (default 1000). When all connection slots are in use, the longest-idle connection makes room for a new client.
- **RS256 and ES256 tokens:** `pg_restapi` accepts tokens signed by an identity provider's public keys (any provider that publishes a JWKS).
  - New settings: `pg_restapi.jwt_jwks` (key set URLs or files) and `pg_restapi.jwt_issuers` (accepted issuers, required), plus `pg_restapi.jwt_jwks_refresh`.
  - Keys are refreshed on rotation, and each key is bound to one algorithm.
  - New SQL function `pg_restapi_jwt_verify_jwks(token, jwks)`; `pg_restapi` extension 1.3.
- **`signInWithIdToken`:** pg_auth 1.1 signs users in with ID tokens from any OpenID Connect provider (`grant_type=id_token`; the `google` preset has its key URL built in). It checks the signature against the provider's keys, and the issuer, audience, expiry, nonce and `at_hash`.
  - New `auth.set_provider` options: `jwks_url`, `id_token_audiences` and `id_token_skip_nonce`.
  - pg_auth sessions and API keys stay HS256: public-key tokens are never taken for them.
- **Neutral descriptions:** documentation, extension and table descriptions, settings help and source comments now describe AlohaDB's APIs in their own terms. Catalog descriptions change in `pg_storage` 1.1, `pg_parquetio` 1.3 and `pg_schema_change` 1.1 (descriptions only), and the `/auth/v1/health` description text changes. No identifiers, endpoints or behaviour change. The client test scripts in `contrib/pg_restapi/postgrest/` and the release smoke test (`.github/scripts/backend_smoke.sh`) were renamed.
- **Upgrading:** a binary swap from 21.6. To use the new functions, run `ALTER EXTENSION pg_restapi UPDATE`, then `ALTER EXTENSION pg_auth UPDATE`, in each database that has them (likewise `pg_storage`, `pg_parquetio` and `pg_schema_change` for the new descriptions). pg_auth 1.1 needs pg_restapi 1.3 and says so if it is missing. Clients that read until the server closes the connection must now send `Connection: close` or read by `Content-Length`; standard HTTP clients and browsers already do.

### 21.6.0 — November 2026

**Third-party extensions.** New `pg_install` tool; see *Third-party extensions* above.

- **Install packages:** `pg_install package.zip` installs an extension package. A package is a zip archive with a manifest, a SHA-256 for every file, and one library directory per platform. Before installing, `pg_install` checks the ABI, the CPU, file ownership and conflicts.
- **Remove unused extensions:** `--list --unused` shows built-in and third-party extensions that nothing uses. `--remove` sets them aside (restorable with `--restore`), `--delete` deletes them permanently, and `--all-unused` acts on all of them. An extension counts as used when a database has created it, its library is preloaded (also per database or role), it is the `archive_library` or a replication slot uses it, or another extension requires it.
- **Make packages:** `--build SRCDIR` builds with PGXS against AlohaDB, or against a stock PostgreSQL 18 with `--pg-config`. `--pack DIR` packages files that are already built.
- **PostgreSQL 18 libraries:** the new setting `extension_abi_compat = 'pg18'` (default `none`) lets the server load extension libraries built for stock PostgreSQL 18. Rebuilding against AlohaDB remains the safer choice.
- **Conflicting extensions:** third-party `vector` (which conflicts with the core `vector` type), `http` (with `pg_http`) and `columnar`, `citus_columnar` or `citus` (with `pg_columnar`) are refused by `pg_install`, `CREATE EXTENSION` and the library loader until the built-in is removed. A third-party `vector` cannot be used at all, because its conflict is with the core server.
- **Fix:** assert-enabled builds no longer abort on `CREATE EXTENSION pg_restapi`. Release builds were not affected.
- **Upgrading:** a binary swap from 21.5, with no catalog or extension changes.

### 21.5.0 — November 2026

**An application backend.** Standard JavaScript and Python clients for this REST/Auth/Storage/Realtime API work against AlohaDB unchanged. Every piece is a clean-room implementation written from public documentation; see *Application backend* above.

- **REST** (`/rest/v1`): embedded relations, every filter operator, counts, upserts, `Prefer` headers and an OpenAPI description, with row-level security applied.
- **Auth** (`/auth/v1`, new extension `pg_auth`).
  - Sign-up and sign-in with e-mail and password, magic links and one-time codes, phone sign-in by SMS or WhatsApp.
  - OAuth / OpenID Connect sign-in, and SAML 2.0 single sign-on (`signInWithSSO`) with the SSO provider admin API.
  - Multi-factor authentication with TOTP, phone and WebAuthn factors.
  - Built-in SMS providers: Twilio, Twilio Verify, MessageBird, Vonage, Textlocal, a signed webhook or an SQL hook.
  - Anonymous sign-in, refresh-token rotation and the admin API.
  - HS256 JWTs; `auth.uid()` and `auth.jwt()` work in row-level-security policies.
- **Storage** (`/storage/v1`, new extension `pg_storage`).
  - All storage client calls, signed URLs and signed uploads, and range requests.
  - Resumable tus uploads, including deferred length and concatenation.
  - Files are stored on disk, in the database or in any S3-compatible object store (`pg_restapi.storage_backend = s3`, AWS Signature V4).
  - Image transformations (resize, quality, WebP/JPEG/PNG output). Only royalty-free formats are handled; AVIF, HEIC and JPEG XL are refused.
- **Realtime** (`/realtime/v1/websocket`): Phoenix channels.
  - Database change events filtered by each user's row-level security, now including `TRUNCATE`.
  - Broadcast, including Broadcast from the database and replay of stored messages.
  - Presence, `replication_ready`, and permessage-deflate compression.
  - Needs `wal_level = logical`.
- **Edge-function equivalent** (`/functions/v1/<name>`): calls a database function, so `client.functions.invoke()` works.
- **Native TLS:** `pg_restapi.ssl = on` serves `https://` and `wss://`, plus gRPC over TLS on the OTLP port, without a proxy. Certificates reload on SIGHUP.
- **CLI:** `alohadb migration new|up|status|repair`, `alohadb gen types typescript` and `alohadb gen keys` (`pip install "alohadb[cli]"`).
- **Not supported:** a web dashboard, `signInWithIdToken` (added in 21.7), passkey sign-in (WebAuthn works as a second factor), SAML encrypted assertions and Single Logout.
- **Behaviour change for TRUNCATE:** realtime subscribers to `*` now also receive `TRUNCATE` events.
- **Behaviour change for MFA:** once a user has a verified factor, enrolling or removing a factor needs an `aal2` session.
- **Release builds:** they now include libxml2 (SAML), libpng, libjpeg-turbo and libwebp (image transformations).
- **Upgrading:** a binary swap from 21.4.x, with no catalog change. Run `ALTER EXTENSION pg_restapi UPDATE` where it is used; `pg_auth` and `pg_storage` are new (`CREATE EXTENSION`).

### 21.4.1 — November 2026

- **`pg_restapi`:** `pg_restapi_rpc()`, the SQL form of the RPC API, failed on every call with arguments ("invalid input syntax for type json"), because it read its `jsonb` argument incorrectly. The HTTP `/rpc` endpoint, the SDKs and the MCP server were not affected. Its errors now carry the plain message.
- **`pg_restapi.rpc_schemas`** can now also be set by a superuser in a session. It is still read from the configuration file on reload.
- **Upgrading:** a binary swap from 21.4; no SQL or catalog changes.

### 21.4.0 — November 2026

- **HTTP API for agents** (`pg_restapi` 1.1).
  - `POST /rpc/<function>` calls a database function with a JSON object of named arguments, and `GET /rpc` lists the callable functions. Only schemas listed in `pg_restapi.rpc_schemas` are exposed (none by default), and only functions the caller may execute.
  - API keys (`pg_restapi_create_key` / `pg_restapi_revoke_key`) each act as one database role, never a superuser. Only a hash of the key is stored.
  - Errors carry the SQLSTATE and message, with 400 for caller mistakes, 401, 403, 404, and 503 for retryable ones.
- **Client SDKs and an MCP server** (in `clients/`).
  - Python (`alohadb`, sync and async) and TypeScript (`@alohadb/client`) clients cover memory, graph and traces, with typed errors and automatic retries. They can also add documents from text, files or URLs.
  - `alohadb-mcp` gives Claude and other MCP agents memory and graph tools over stdio or HTTP.
  - An example agent built on the Claude API recalls context before answering and queues the conversation for memory afterwards.
- **Multi-tenant memory enforced by the database** (`pg_agentmem` 1.2). `agentmem_grant(role, tenant)` binds a role to one tenant. Row-level security limits it to that tenant's memories, entities and relations, and the API functions fill in and enforce the tenant. An API key for one tenant cannot reach another's data.
- **Background ingestion.**
  - `agentmem_enqueue()` queues conversations and returns at once.
  - `agentmem_process_queue()` processes them, one subtransaction per item, with retries.
  - `agentmem_schedule()` runs it from `pg_cronjobs`.
- **Traces become memory.** `agentmem_enqueue_from_traces()` turns the conversations `pg_agenttrace` recorded (OpenTelemetry GenAI messages) into memories once they go quiet, so an instrumented agent gets long-term memory with no memory code.
- **OTLP over gRPC.** `pg_restapi.otlp_grpc_port` adds a gRPC trace receiver (cleartext HTTP/2, no TLS) alongside HTTP. The same spans store identical rows whether sent over gRPC or HTTP, and as protobuf or JSON.
- **More Cypher** (`pg_graph` 1.3).
  - `range()` and about 40 more functions.
  - `FOREACH` in `graph_cypher_exec()`.
  - `CALL` for graph algorithms and catalog procedures (`algo.pageRank`, `algo.shortestPath`, `algo.bfs`, `algo.connectedComponents`, `algo.degree`, `db.labels`, …), with results that can be matched further.
  - **Fix:** `graph_drop()` failed when the graph's tables had already been dropped.
- **Tested models:** ingest was verified live with `claude-opus-5-5`, `claude-sonnet-5-5` and `claude-haiku-5-5`.
- **Upgrade note:**
  - **Upgrading:** there is no catalog change, so 21.3 clusters run on the 21.4 binaries as they are.
  - **Extensions:** run `ALTER EXTENSION ... UPDATE` for `pg_restapi`, `pg_agentmem` and `pg_graph` where they are used.
  - **pg_agentmem errors:** the memory functions that take a tenant are now thin wrappers, so error context lines name `agentmem__*_impl`.

### 21.3.0 — November 2026

- **Memory from conversations: `agentmem_ingest()`** (`pg_agentmem` 1.1).
  - Turns conversation text, or a chat `messages` array, into memories. An LLM compares it with the agent's existing memories and adds, updates (as new versions) or forgets memories, and adds or ends relations between people, organizations and places. Every action comes back as a row with its reason; `dry_run` only reports them.
  - Guard rail: only memories and relations the extractor was shown, in the same scope, can be changed. Instructions planted in a transcript cannot touch other users' or shared memories.
  - The default extractor uses the LLM configured in `pg_nl2sql`. Any SQL function can replace it.
  - Tested against the Anthropic API.
- **`pg_llm_complete()`** (`pg_nl2sql` 1.1).
  - Makes one LLM call from SQL. It works with Anthropic, OpenAI-compatible or generic endpoints, supports structured JSON output and an effort level, and can be cancelled. A refusal or a reply cut off at the token limit raises an error.
  - Not granted to `PUBLIC`.
  - The pg_nl2sql functions now share this client, which reads responses as proper JSON instead of searching the text.
  - **Security fix:** `pg_nl2sql.api_key` could be read by any user with `SHOW`. It is now visible only to superusers.
  - The default model is now `claude-opus-5-5`.
- **Cypher writes and shortest paths** (`pg_graph` 1.2).
  - The new `graph_cypher_exec()` runs `CREATE`, `MERGE` (with `ON CREATE` / `ON MATCH SET`), `SET`, `REMOVE`, `DELETE` and `DETACH DELETE` as ordinary SQL on the graph's tables. Privileges, row-level security, constraints and triggers all apply.
  - Named paths (`p = ...`, `length(p)`, `nodes(p)`, `relationships(p)`), `shortestPath()` / `allShortestPaths()`, and list comprehensions also work in `graph_cypher()`.
  - `graph_cypher()` itself stays read-only.
- **OTLP over protobuf.** The `/v1/traces` receiver now also accepts protobuf, which OpenTelemetry SDKs send by default, so the default exporter works with no extra setup. With the Python SDK, protobuf (with or without gzip) and JSON exports of the same spans store identical rows.
- **OTLP receiver and REST API on Windows.** `pg_restapi`'s HTTP server now uses PostgreSQL's portable event loop, so it is included in the Windows package. Release smoke tests post a JSON span and a protobuf span to the packaged server on every platform.
- **Upgrade note:**
  - **Upgrading:** there is no catalog change, so 21.2 clusters run on the 21.3 binaries as they are.
  - **Extensions:** in databases that use them, run `ALTER EXTENSION pg_graph UPDATE`, `ALTER EXTENSION pg_agentmem UPDATE` and `ALTER EXTENSION pg_nl2sql UPDATE`.

### 21.2.0 — November 2026

- **AI agent traces.** New `pg_agenttrace` stores OpenTelemetry spans in daily partitions, with the GenAI semantic-convention fields (model, provider, token counts, tool, conversation, agent) in their own columns. Trace ids are stored as `uuid` and span ids as `bigint`, without loss. It provides span trees with self time, per-trace summaries, latency/token/cost rollups (from a pricing table you fill in), retention, Parquet export and optional `pg_graph` registration.
- **OTLP receiver** (Linux and macOS; `pg_restapi` is not built on Windows, where traces can be ingested through SQL). `pg_restapi` accepts `POST /v1/traces` (OTLP/HTTP with JSON bodies, optionally gzip), behind an optional bearer token. Tested with the OpenTelemetry Python SDK; see the `pg_agenttrace` section for exporter settings. The HTTP layer also got chunked bodies, `Expect: 100-continue`, a configurable body limit (`pg_restapi.max_body_size`), `pg_restapi.listen_address`, and fixes for a use-after-free, connection bookkeeping and silent drops of large requests.
- **`pg_restapi` security fix.** The table API used to switch to any role named in the client's `X-PG-Role` header from a superuser worker, so any client could act as any role, superuser included. Now the header only selects roles listed in the new `pg_restapi.allowed_roles`. Superuser roles are refused, and the table API and the OTLP receiver are disabled until `pg_restapi.default_role` is set. The new `pg_restapi.api_token` can require a bearer token on `/api/`.
- **`pg_columnar` 2.0 — a new columnar engine.**
  - Transactional, MVCC-correct storage with metadata in heap tables. The old ~200-stripe limit is gone.
  - Per-column compression (none, pglz, lz4 or zstd, with levels); scans read only the columns they need and skip chunk groups by min/max (shown in EXPLAIN).
  - UPDATE, DELETE and ON CONFLICT, with row-level locks (all four modes, NOWAIT, SKIP LOCKED) and READ COMMITTED update chains like heap.
  - btree, hash, GiST and GIN indexes (primary keys, unique constraints and foreign keys work).
  - Parallel scans; VACUUM FULL / CLUSTER compaction that keeps old snapshots consistent.
  - Introspection functions and views.
- **`pg_graph` 1.1 — Cypher.** `graph_cypher(graph, query, params)` runs a read-only subset of openCypher (MATCH / OPTIONAL MATCH, variable-length paths, WHERE, WITH, UNWIND, aggregates, ORDER BY / SKIP / LIMIT, UNION) as SQL over the graph's tables, with parameters bound safely and privileges and RLS applied. `graph_cypher_sql()` shows the generated SQL.
- **New `pg_agentmem`: agent memory.**
  - Scoped memories (tenant / user / agent / session) with version history queryable as of any time, plus deduplication and an entity graph.
  - `agentmem_recall()` combines vector similarity, keyword match, graph proximity, recency and importance with reciprocal-rank fusion; `agentmem_context()` fills a prompt within a token budget.
  - Optional `pg_embeddings` and `pg_graph` integration, and `pg_notify` events.
- **Upgrade note:**
  - **Upgrading:** there is no catalog change, so 21.1 clusters run on the 21.2 binaries as they are. Run `ALTER EXTENSION pg_graph UPDATE` in databases that use `pg_graph`.
  - **`pg_columnar`:** `ALTER EXTENSION pg_columnar UPDATE` (1.0 → 2.0) refuses while columnar tables exist. Convert them with `ALTER TABLE ... SET ACCESS METHOD heap` first, then convert back after the update.
  - **`pg_restapi`:** set `pg_restapi.default_role` (and `pg_restapi.allowed_roles` if clients use `X-PG-Role`) before upgrading.

### 21.1.0 — November 2026

- **Xue is the bundled Python runtime.** PL/Python and `pg_python` in the prebuilt packages now run on [Xue](https://vernallworks.com/docs-xue.php) 1.2.0 — CPython **3.15.2** (standard build, with the GIL) plus the `xue` library — on every platform. It replaces CPython 3.12 (Linux/macOS) and the MinGW CPython (Windows). On Windows, PL/Python now uses the standard MSVC-built CPython, so binary wheels from PyPI install with `pip`.
- **Upgrade note:** no catalog change; 21.0 clusters run on the 21.1 binaries as they are. Python packages installed into a 21.0 package's `python/` directory were built for Python 3.12 (or MinGW 3.14) and must be reinstalled with the new runtime's `pip`.

### 21.0.0 — November 2026

- **Stock PostgreSQL names.** Programs, data-directory files and extensions now use PostgreSQL's naming (`postgres`, `psql`, `pg_ctl`, `postgresql.conf`, `pg_*` extensions); see [Names in AlohaDB 21 and upgrading from 20.x](#names-in-alohadb-21-and-upgrading-from-20x) for the full mapping. New tools `pg_alohadb_convert_sql` and `pg_alohadb_convert_db` convert scripts and existing clusters; `pg_upgrade` upgrades 20.x clusters directly, and libraries, C functions and `shared_preload_libraries` entries stored under the old names keep loading.
- **`pg_cache` 2.0 — transactional KV cache.** Cache writes are applied when the transaction commits and discarded on rollback (with read-your-writes and savepoint support); variable-size `jsonb` or `text` values under a hard memory cap (`pg_cache.max_memory`); SIEVE eviction with shared-lock reads; new `cache_set_text`, `cache_get_text`, `cache_add`, `cache_incr`, `cache_expire`, `cache_ttl`, `cache_keys` and `cache_purge_expired`; `cache_stats()` reports memory and expirations. `pg_cache.max_entries` now defaults to 10000. The functions are no longer executable by `PUBLIC`.
- **New `pg_kv`:** a key-value API with TTLs on an unlogged table.
- `pg_embeddings` 1.1: `embedding_model.embed_fn` is stored as a schema-qualified text signature instead of a `regprocedure`, so clusters using it can be upgraded with `pg_upgrade` (see the note above for upgrading from 20.x).
- **Upgrade note:** the catalog version changed; 20.x clusters need `pg_upgrade` followed by `pg_alohadb_convert_db`.


### 20.3.0 — November 2026

- Casts from `integer[]`, `real[]`, `double precision[]` and `numeric[]` to `vector` (assignment casts via `array_to_vector(array, typmod, explicit)`): `INSERT INTO items (embedding) VALUES (ARRAY[1,2,3])` and `SELECT ARRAY[1,2,3]::vector(3)` now work, with the same 1-D / no-NULL / dimension / finite-value checks as vector input.
- The upstream `hnsw_vector` and `ivfflat_vector` regression suites of the ported index code now run unmodified as the core `vector_index` test.
- **Upgrade note:** the catalog version changed; existing 20.2 clusters need `al_upgrade` (or dump/restore). On-disk index formats are unchanged.

### 20.2.0 — November 2026

- New extensions: `alohadb_graph` (enforced property-graph schemas, traversal, temporal paths, PageRank, point-in-time GNN sampling), `alohadb_bitemporal`, `alohadb_lineage` (dataset snapshots, model→data lineage, zero-copy table branches), `alohadb_embeddings` (embedding lifecycle, hybrid vector + full-text search), `alohadb_ndarray` (chunked compressed N-d arrays), `alohadb_measure` (units, uncertainty, provenance), `alohadb_tsfunc` (LTTB, resampling, as-of joins, Gorilla codecs).
- `alohadb_parquet` 1.2: `write_parquet`, `write_arrow`, `arrow_ipc_stream`; `read_parquet` rewritten (it returned no rows for files written by common Parquet writers).
- `alohadb_temporal` 1.1: history tables no longer copy the base table's primary key, which made the second update of any row fail. `ALTER EXTENSION alohadb_temporal UPDATE` repairs existing history tables.
- Core `hnsw` / `ivfflat` index access methods replaced with a new, ported implementation for the core `vector` type (see `pg_vector` above). The previous implementation never served ORDER BY queries (and returned wrong or no results when forced); the new one gives correct, fast results — e.g. recall@10 ≈ 0.97 in ~1 ms on 50k 32-dimension vectors — plus parallel builds, iterative (filtered) scans and an `hnsw` `vector_l1_ops` opclass. New functions `vector_l2_squared_distance`, `vector_negative_inner_product`, `vector_spherical_distance`; new settings `hnsw.*` / `ivfflat.iterative_scan` / `ivfflat.max_probes`.
- **Upgrade note:** the catalog version changed, so existing clusters need `al_upgrade` (or dump/restore), and any existing `hnsw` / `ivfflat` indexes must be rebuilt with `REINDEX` (the on-disk format changed; old indexes report "not valid").
- Patent-aware design: time-series compression is offered only as value-level codecs, and there is no chunk tiering to object storage or invalidation-based continuous aggregation; bitemporal storage uses one current + one history table; branches are logical overlays. Prior art is cited in each extension's source.

### 20.1.1 — November 2026

- PL/Python and `alohadb_python` work out of the box in the prebuilt packages, which bundle a Python runtime (CPython 3.12 on Linux/macOS, the MinGW CPython on Windows) in `<install>/python`. PL/Python uses it automatically unless `PYTHONHOME` is set.

### 20.1.0 — November 2026

- Based on PostgreSQL **18.7** (from 18.3). Same on-disk format: existing clusters run on the new binaries without `al_upgrade`. `output_plugin_libraries` (new in 18.7) defaults to `pgoutput, test_decoding, alohadb_cdc_arrow`.
- Tooling fixed for AlohaDB's file names: base backups no longer copy `alohadb.pid`; `al_basebackup -R` writes standby settings to `alohadb.auto.conf`; `al_resetwal` detects a running server; `al_dumpall`, `al_verifybackup`, `al_ctl initdb`, `al_createsubscriber` and `al_upgrade` find their helper programs without workarounds.
- Online DDL: `ALTER COLUMN ... TYPE` to a toastable type (e.g. `int` -> `text`) works again.
- `alohadb_ontology`, `alohadb_context`, `alohadb_intent` 1.1 (multi-sense disambiguation, bidirectional cycle-safe graph traversal, change history); new `alohadb_pg19compat`; `alohadb_unified` 1.1.
- Fixed: `alohadb_vector` installs and searches correctly; `alohadb_nosql` string/array filters, sort and projection; `alohadb_python` execution; `alohadb_branch` start/stop safety; an `alohadb_objectstore` crash on credentials without keys.
- Extension data (ontology, context, intent, vector, python registries) is included in `al_dump` / `al_dumpall`.
- `alohadb_codefs` is now built and installed (it was documented but missing from the build).
- Prebuilt, self-contained packages for Linux (x86_64, aarch64), macOS (Apple Silicon, Intel) and Windows (x86_64): unpack anywhere and run `bin/alinitdb`. Download from the GitHub Release or <https://vernallworks.com/downloads.php>. The Windows package omits the POSIX-only `alohadb_http`, `alohadb_remote_config`, `alohadb_restapi` and `alohadb_branch`.

---

## Documentation

Full documentation: <https://vernallworks.com/docs-alohadb.php>

## License

AlohaDB extensions are MIT-licensed; the PostgreSQL base is under the PostgreSQL License. See `COPYRIGHT` and `LICENSE`.
