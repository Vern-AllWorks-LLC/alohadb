# Agent memory store

Give AI agents durable, per-tenant and per-user memory with `pg_agentmem` (AlohaDB Pro): store and version memories, extract them from conversations with an LLM, recall them by meaning, keywords, related entities, recency and importance, and serve them over HTTP, to SDKs and to MCP clients, with agent traces turned into memories automatically.

## What you need

- AlohaDB 22.1 unpacked in `/opt/alohadb`, data directory `/opt/alohadb/data`, a database `app` and a superuser connection (`psql -p 5432 -d app`).
- **AlohaDB Pro**, the licensed add-on that contains `pg_agentmem` and `pg_nl2sql`: the Pro package for your platform from https://vernallworks.com/pro.php and a licence key from Vern AllWorks (info@vernallworks.com) with the `agentmem` feature (and `nl2sql` for LLM extraction).
- For extracting memories from conversations: an LLM endpoint configured for `pg_nl2sql` as described in [Connect AlohaDB to an LLM](connect-an-llm.md).
- Optional, for semantic recall: an embedding function registered with `pg_embeddings`, as in Step 3 of [Retrieval-augmented generation (RAG) in AlohaDB](rag.md).
- Optional: `pg_restapi` (HTTP API, API keys, OTLP trace receiver), `pg_agenttrace` (trace store) and `pg_cronjobs` (background work). These are part of the public AlohaDB build; the first and last need `shared_preload_libraries` and a restart.

## Step 1 — Install AlohaDB Pro and create the extensions

Install the Pro package into AlohaDB and put the licence file in the data directory, readable only by the server's operating-system user (details in [Connect AlohaDB to an LLM](connect-an-llm.md#step-1--install-alohadb-pro-and-the-licence)):

```sh
alohadb-pro-<version>-linux-x86_64/install.sh /opt/alohadb
cp alohadb_pro.license /opt/alohadb/data/alohadb_pro.license
chmod 600 /opt/alohadb/data/alohadb_pro.license
```

The key can also go in `postgresql.conf` as `alohadb_pro.license_key = '...'`. It is checked offline and re-read within a minute when it changes. Then, in `app`:

```sql
CREATE EXTENSION pg_nl2sql;       -- LLM calls for agentmem_ingest()
CREATE EXTENSION pg_agentmem;
SELECT agentmem_license();
```

```sh
{"status": "valid", "feature": "agentmem", "licence": {"id": "...", "issued": "...", "expires": "...", "customer": "...", "features": ["agentmem", "nl2sql"]}}
```

The extension creates its tables in `public`: `agentmem_memories`, `agentmem_entities`, `agentmem_entity_relations`, `agentmem_memory_entities`, `agentmem_ingest_queue`, `agentmem_role_tenants`, `agentmem_settings` and `agentmem_trace_conversations`.

## Step 2 — Turn on semantic recall (optional)

Without embeddings, recall uses keywords, the entity graph, recency and importance. To add vector similarity, register an embedding model with `pg_embeddings` and tell `pg_agentmem` to use it. Memories and queries that come without a vector are then embedded automatically. Memories stored before that have no embedding and take no part in semantic recall until you embed them with `agentmem_backfill_embeddings()` (below).

```sql
CREATE EXTENSION pg_http;
CREATE EXTENSION pg_embeddings;
-- create rag_embed(text) as in Step 3 of the RAG guide, then:
SELECT embedding_model_register('mem-embed', 'v1', 1536, 'cosine', 'rag_embed(text)');
SELECT agentmem_configure(embedding_model => 'mem-embed@v1');
```

```sh
{"notify": "off", "extractor": null, "extract_model": null, "embedding_model": "mem-embed@v1"}
```

The `embedding` column accepts any dimension. Once you have settled on one model, fix the dimension and add an HNSW index:

```sql
ALTER TABLE agentmem_memories ALTER COLUMN embedding TYPE vector(1536);
CREATE INDEX ON agentmem_memories USING hnsw (embedding vector_cosine_ops);
```

Use your model's dimension instead of `1536`. You can also pass vectors yourself (`embedding =>` and `query_embedding =>` arguments) and skip this step.

If memories were stored before the embedding model was configured, embed them in batches. `agentmem_backfill_embeddings(batch_size DEFAULT 1000)` embeds up to `batch_size` memories that have no embedding (current ones first, then forgotten and superseded versions) and returns how many it embedded. Call it until it returns 0, or schedule it with `pg_cronjobs`:

```sql
SELECT agentmem_backfill_embeddings(500);      -- 500, 500, ..., then 0
```

Each call is one transaction and one embedding call per memory, so keep the batch moderate when the embeddings service is slow. Only superusers may call it unless you grant it. Databases that created `pg_agentmem` before AlohaDB Pro 22.1 need `ALTER EXTENSION pg_agentmem UPDATE;` (1.4) first.

## Step 3 — Create a tenant-bound role

Each application or tenant gets its own role. `agentmem_grant(role, tenant_id)` gives it access and binds it to one tenant: row-level security limits it to that tenant's rows (plus read-only access to global rows with `tenant_id` NULL), the functions fill in `tenant_id` from the binding and refuse any other tenant. Nothing else is needed for SQL access; the LLM and embedding functions need their own grants:

```sql
CREATE ROLE acme_agent LOGIN;
SELECT agentmem_grant('acme_agent', 'acme');                 -- read_only => true for reads only
GRANT EXECUTE ON FUNCTION pg_llm_complete TO acme_agent;     -- for agentmem_ingest()
GRANT EXECUTE ON FUNCTION rag_embed(text) TO acme_agent;     -- only with Step 2
```

`agentmem_revoke('acme_agent')` removes the access and the binding. Unbound roles and the extension owner are not restricted to a tenant. The examples below run as `acme_agent` (`SET ROLE acme_agent;`), so they leave `tenant_id` out.

## Step 4 — Store, update and forget memories

Memories are scoped by `tenant_id`, `user_id`, `agent_id` and `session_id`. A NULL level means "shared at the broader level": a user sees their own memories and the tenant's shared ones.

```sql
SET ROLE acme_agent;
SELECT agentmem_remember(user_id => 'u42', content => 'Ada prefers morning meetings',
                         kind => 'preference', entities => '["Ada"]', importance => 0.8);
SELECT agentmem_remember(user_id => 'u42', content => 'Ada Lovelace leads the Apollo project',
                         entities => '[{"name": "Ada Lovelace", "kind": "person", "aliases": ["Ada"]},
                                       {"name": "Apollo", "kind": "project"}]');
SELECT agentmem_link('Ada Lovelace', 'works_on', 'Apollo');
SELECT agentmem_remember(content => 'The office is closed on public holidays');   -- shared by all users of acme
```

Storing the same content again in the same scope (compared after normalizing case and spacing) returns the existing id and bumps its access count and importance instead of adding a duplicate.

Memories are versioned in time. `agentmem_update()` closes the old version and creates a new one; `agentmem_forget()` closes the current version (still visible to `as_of` queries), and `hard => true` deletes every version:

```sql
SELECT agentmem_update(1, 'Ada prefers afternoon meetings');
SELECT version, memory_id, content, is_current FROM agentmem_history(1);
```

```sh
 version | memory_id |            content             | is_current
---------+-----------+--------------------------------+------------
       1 |         1 | Ada prefers morning meetings   | f
       2 |         7 | Ada prefers afternoon meetings | t
```

## Step 5 — Recall

`agentmem_recall()` ranks memories with weighted Reciprocal Rank Fusion over five signals and returns each signal's score:

```sql
SELECT id, content, round(score::numeric, 4) AS score, semantic, keyword, graph,
       round(recency::numeric, 3) AS recency, importance
  FROM agentmem_recall(user_id => 'u42', query => 'When should I meet Ada?', k => 5);
```

```sh
 id |                content                | score  | semantic | keyword | graph | recency | importance
----+---------------------------------------+--------+----------+---------+-------+---------+------------
  7 | Ada prefers afternoon meetings        | 0.0374 |          |     0.2 |     1 |   1.000 |        0.8
  3 | Ada Lovelace leads the Apollo project | 0.0374 |          |     0.1 |   1.5 |   1.000 |        0.5
```

(`semantic` is filled when Step 2 is set up.) The graph signal finds "Ada" by name or alias and follows relations up to `graph_hops` hops. Useful arguments:

- `filters => '{"kinds": ["preference"], "metadata": {"project": "apollo"}, "min_importance": 0.5}'`; also `from`/`to`, `entities` and `scope` (`exact` matches every scope level exactly instead of inheriting).
- `weights => '{"graph": 1.5, "recency": 0, "half_life_hours": 72}'`: defaults come from `SELECT agentmem_default_weights();` (`semantic` 1.0, `keyword` 1.0, `graph` 0.8, `recency` 0.3, `importance` 0.2, `rrf_k` 60, `half_life_hours` 168, `graph_hops` 2, `graph_decay` 0.5); 0 switches a signal off.
- `as_of => '2026-11-01'`: what was known at that time.
- `read_only => true`: do not update `access_count`/`last_accessed` (required for roles granted `read_only`).

For the prompt, `agentmem_context()` formats the top memories as one text block within an approximate token budget (about 4 characters per token):

```sql
SELECT agentmem_context(user_id => 'u42', query => 'Ada', token_budget => 500);
```

```sh
 - Ada prefers afternoon meetings (preference, 2026-12-14)
 - Ada Lovelace leads the Apollo project (fact, 2026-12-14)
 ...
```

## Step 6 — Extract memories from conversations

`agentmem_ingest()` sends the conversation and the most relevant existing memories (`k_existing`, default 20) to the LLM through `pg_llm_complete()`. The model proposes actions (add, update, delete or leave memories; add or end relations), which are applied with the normal functions. It returns one row per action:

```sql
RESET ROLE;                                                       -- settings need the extension owner
SELECT agentmem_configure(extract_model => 'claude-haiku-5-5');   -- default: pg_nl2sql.model
SET ROLE acme_agent;
SELECT action, memory_id, kind, content, reason
  FROM agentmem_ingest(messages => '[{"role": "user", "content": "I moved to Berlin and now work at Initech."},
                                     {"role": "assistant", "content": "Congratulations!"}]',
                       user_id => 'u42', source => '{"conversation": "c-981"}');
```

```sh
 action | memory_id | kind |          content          |   reason
--------+-----------+------+---------------------------+------------
 add    |         8 | fact | The user lives in Berlin  | user moved
 add    |        10 | fact | The user works at Initech | new job
```

The exact memories depend on the model. `dry_run => true` reports the actions without applying them, `instructions => '...'` adds guidance, and plain text works instead of `messages` as the first argument. The model can only change or delete memories it was shown that belong to exactly this scope, so text inside a transcript cannot touch other users' or shared memories (such actions come back as `skipped`). To use your own extractor, write a function `(input text, context jsonb) RETURNS jsonb` with the shape of `agentmem_extraction_schema()` and set `agentmem_configure(extractor => 'my_extractor')`.

**In the background.** `agentmem_enqueue()` takes the same arguments and returns a queue id at once, so the agent does not wait for the LLM. `agentmem_process_queue()` works through due items (each in its own subtransaction; failures retry after 2, 4, 8 ... minutes, then become `failed`):

```sql
SELECT agentmem_enqueue(messages => '[{"role": "user", "content": "I have a cat named Miso."}]', user_id => 'u42');
SELECT * FROM agentmem_process_queue(max_items => 10);
SELECT * FROM agentmem_queue_stats();
```

```sh
 queue_id | status | actions | error
----------+--------+---------+-------
        1 | done   |       1 |
```

With `pg_cronjobs` loaded (`shared_preload_libraries = 'pg_cronjobs'` and `pg_cronjobs.database = 'app'` in `postgresql.conf`, restart), `agentmem_schedule()` creates the job `agentmem_ingest` that runs every minute as the role that called it; `SELECT agentmem_purge_queue('7 days');` removes old finished items:

```sql
RESET ROLE;
CREATE EXTENSION pg_cronjobs;
SELECT agentmem_schedule('* * * * *', max_items => 20);
```

## Step 7 — Serve memory over HTTP, SDKs and MCP

`pg_restapi` exposes SQL functions as `POST /rpc/<function>` with API keys. Each key acts as one role, so a key for `acme_agent` can only reach tenant `acme`, whatever arguments the client sends. In `postgresql.conf` (restart):

```ini
shared_preload_libraries = 'pg_restapi, pg_cronjobs'
pg_restapi.database = 'app'
pg_restapi.port = 8432
pg_restapi.rpc_schemas = 'public'          # where pg_agentmem's functions are
pg_restapi.default_role = ''               # API keys only (Step 8 changes this for traces)
```

```sql
CREATE EXTENSION pg_restapi;
SELECT pg_restapi_create_key('acme-prod', 'acme_agent');     -- returns ak_... once; optional expiry: , '90 days'
```

Store the key in your agent's secret store; only its hash is kept in the database, and `pg_restapi_revoke_key('acme-prod')` revokes it.

```sh
curl -s http://db-host:8432/rpc/agentmem_remember -H "Authorization: Bearer $ALOHADB_API_KEY" \
     -H 'Content-Type: application/json' \
     -d '{"user_id": "u42", "content": "Ada drinks jasmine tea", "kind": "preference", "entities": ["Ada"]}'
curl -s http://db-host:8432/rpc/agentmem_recall -H "Authorization: Bearer $ALOHADB_API_KEY" \
     -H 'Content-Type: application/json' -d '{"user_id": "u42", "query": "tea", "k": 3, "read_only": true}'
```

The first call returns the new id, the second a JSON array of rows (`id`, `content`, `score`, `semantic`, `keyword`, `graph`, `recency`, `importance`, ...). Asking for another tenant answers 403 with `{"error": "role \"acme_agent\" is bound to tenant \"acme\"", "sqlstate": "42501"}`.

**Client SDKs.** The Pro clients ship with AlohaDB Pro: `alohadb-pro` for Python (`pip install alohadb-pro`, or `'alohadb-pro[mcp]'` with the MCP server) and `@alohadb/pro` for TypeScript (`npm install @alohadb/pro`). Both read `ALOHADB_URL` and `ALOHADB_API_KEY` when not given:

```js
import { AlohaDB } from "@alohadb/pro";

const db = new AlohaDB({ baseUrl: "http://db-host:8432", apiKey: process.env.ALOHADB_API_KEY, userId: "u42" });
const id = await db.memory.remember("Ada prefers green tea", { kind: "preference", entities: ["Ada"], importance: 0.8 });
for (const hit of await db.memory.recall("What tea does Ada like?", { k: 3 })) console.log(hit.score, hit.content);
const block = await db.memory.context("Ada", { tokenBudget: 500 });
await db.memory.enqueue(undefined, { messages: [{ role: "user", content: "I moved to Berlin." }] });
```

```python
from alohadb_pro import AlohaDB

db = AlohaDB("http://db-host:8432", api_key="ak_...", user_id="u42")
db.memory.remember("Ada prefers green tea", kind="preference", entities=["Ada"])
hits = db.memory.recall("What tea does Ada like?", k=3)
block = db.memory.context("Ada", token_budget=500)
db.memory.enqueue(messages=[{"role": "user", "content": "I moved to Berlin."}])
```

**MCP server.** `alohadb-pro-mcp` (from `alohadb-pro[mcp]`, Python 3.10+) offers the tools `remember`, `recall`, `get_context`, `ingest_conversation`, `forget`, `update_memory`, `memory_history`, `link_entities`, `add_document`, `graph_query` and `extract_document` to any MCP client. It is configured with `ALOHADB_URL`, `ALOHADB_API_KEY`, `ALOHADB_USER_ID`, `ALOHADB_AGENT_ID` and optionally `ALOHADB_GRAPH`. A client configuration for a stdio server:

```json
{
  "mcpServers": {
    "alohadb": {
      "command": "alohadb-pro-mcp",
      "args": [],
      "env": {
        "ALOHADB_URL": "http://db-host:8432",
        "ALOHADB_API_KEY": "ak_replace_with_your_key",
        "ALOHADB_USER_ID": "u42",
        "ALOHADB_AGENT_ID": "support-bot"
      }
    }
  }
}
```

`alohadb-pro-mcp --transport streamable-http --host 0.0.0.0 --port 8765` serves it over HTTP at `/mcp` instead. That mode has no authentication of its own (every client acts with the configured key), so keep it on a private network.

## Step 8 — Turn agent traces into memories

`pg_agenttrace` stores OpenTelemetry spans; `pg_restapi` receives them over OTLP/HTTP at `/v1/traces` on its own port and, if you set a port, over OTLP/gRPC. The receiver calls the ingest function as `pg_restapi.default_role`, which must be a non-superuser role; give it only trace-writing rights:

```sql
CREATE EXTENSION pg_agenttrace;            -- schema agenttrace
CREATE ROLE trace_writer;
SELECT agenttrace.agenttrace_grant_writer('trace_writer');
```

```ini
pg_restapi.default_role = 'trace_writer'
pg_restapi.otlp_traces_function = 'agenttrace.agenttrace_ingest_otlp'
pg_restapi.otlp_token = 'LONG-RANDOM-SECRET'        # Authorization: Bearer <token> on /v1/traces
pg_restapi.otlp_grpc_port = 4317                    # optional; 0 (default) = no gRPC receiver
```

`otlp_grpc_port` takes effect at restart, the other settings at a reload (`SELECT pg_reload_conf();`). With `default_role` set, requests without an API key run as `trace_writer`, which can write traces and nothing else. Point the agent's OpenTelemetry exporter at the server:

```sh
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://db-host:8432/v1/traces
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
OTEL_EXPORTER_OTLP_HEADERS=Authorization=Bearer%20LONG-RANDOM-SECRET
OTEL_SERVICE_NAME=support-bot
# gRPC instead: OTEL_EXPORTER_OTLP_PROTOCOL=grpc, OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://db-host:4317
```

`agentmem_enqueue_from_traces()` queues every traced conversation (`gen_ai.conversation.id`) that has been quiet for `idle` (default 10 minutes). It reads the messages from the conversation's last chat span (`gen_ai.input.messages` + `gen_ai.output.messages`, or the older `gen_ai.prompt.N.*` / `gen_ai.completion.N.*` attributes) and the user from `user.id` or `enduser.id`. New spans in a conversation queue it again, and ingest then updates rather than duplicates. Schedule both steps together, as a superuser (the job reads the trace tables):

```sql
SELECT agentmem_schedule('* * * * *', max_items => 20, from_traces => true, tenant_id => 'acme');
```

Each resulting memory records its origin in `source` (`conversation_id`, `trace_id`, `span_id`, `queue_id`).

## Check that it works

As `acme_agent`, store a memory, recall it, and look at its history:

```sql
SET ROLE acme_agent;
SELECT agentmem_remember(user_id => 'check', content => 'Check memory: blue umbrella') AS id \gset
SELECT content, keyword > 0 AS keyword_hit FROM agentmem_recall(user_id => 'check', query => 'umbrella', k => 1);
SELECT agentmem_forget(:id, hard => true);
```

```sh
           content           | keyword_hit
-----------------------------+-------------
 Check memory: blue umbrella | t
```

Then check the other parts:

- **LLM extraction:** `SELECT * FROM agentmem_ingest('I prefer tea over coffee.', user_id => 'check', dry_run => true);` returns at least one `add` row.
- **HTTP:** the `curl` recall from Step 7 answers 200 with a JSON array; the same call without the header answers 403.
- **Traces:** after the agent has run, `SELECT trace_id, root_name, span_count FROM agenttrace.agenttrace_traces;` lists its traces; a `POST /v1/traces` without the token answers 401 `{"code": 16, "message": "missing or invalid bearer token"}`.
- **Background jobs:** `SELECT jobname, last_run, last_status FROM cron_job_status();` shows `agentmem_ingest` with `succeeded`, and `SELECT * FROM agentmem_queue_stats();` shows no old `pending` items.

## Troubleshooting

| Message | Cause and fix |
|---|---|
| `ERROR: this function requires an AlohaDB Pro licence (feature "agentmem")` | No valid licence: check `SELECT agentmem_license();` and the licence file's location and permissions. |
| `ERROR: role "acme_agent" is bound to tenant "acme"` (HTTP 403, SQLSTATE 42501) | The call named another tenant. Leave `tenant_id` out or use the role's own. |
| `ERROR: permission denied for function pg_llm_complete` | Grant `EXECUTE` on `pg_llm_complete` to the role that ingests (Step 3). |
| `ERROR: permission denied for function rag_embed` | `embedding_model` is set: grant `EXECUTE` on the embed function to every agent role. |
| `ERROR: embedding_model must be given as name@version` | Use `agentmem_configure(embedding_model => 'mem-embed@v1')`; `''` clears it. |
| `ERROR: no embedding model is configured` from `agentmem_backfill_embeddings()` | Run `SELECT agentmem_configure(embedding_model => 'mem-embed@v1');` first. |
| Older memories never appear in semantic recall | They were stored before the embedding model was configured. Run `agentmem_backfill_embeddings()` (Step 2). |
| `ERROR: the LLM extractor did not return JSON` | The model answered with prose only; check the model in `extract_model`/`pg_nl2sql.model` and retry. |
| `ERROR: LLM declined the request (stop_reason "refusal", ...)` | The model refused the transcript; the queue marks such items `failed` after the retries. |
| `ERROR: agentmem_schedule needs the pg_cronjobs extension in this database` | `CREATE EXTENSION pg_cronjobs` (with it preloaded), or call `agentmem_process_queue()` from your own scheduler. |
| HTTP 403 `permission denied for table agentmem_role_tenants` | The request had no API key and ran as `pg_restapi.default_role`. Send `Authorization: Bearer ak_...`. |
| OTLP 401 `missing or invalid bearer token` | The exporter does not send `pg_restapi.otlp_token`. Check `OTEL_EXPORTER_OTLP_HEADERS`. |
| OTLP 403 `OTLP receiver disabled: set pg_restapi.default_role` | Set `default_role` to a non-superuser trace writer and reload. |
| HTTP 403 `RPC API disabled: set pg_restapi.default_role or use an API key` | The request had no API key while `default_role` is empty. Send `Authorization: Bearer ak_...`. |

## Reference

### Settings

| Name | Default | When it takes effect | Meaning |
|---|---|---|---|
| `alohadb_pro.license_key` | empty | within a minute | licence key, if not in `$PGDATA/alohadb_pro.license` |
| `pg_nl2sql.endpoint`, `pg_nl2sql.api_key` | empty | reload | LLM endpoint used by `agentmem_ingest()` (see [Connect AlohaDB to an LLM](connect-an-llm.md)) |
| `pg_nl2sql.model` | `claude-opus-5-5` | `SET` or reload | default model; `agentmem_configure(extract_model => ...)` overrides it for ingest |
| `pg_restapi.port` | 8432 | restart | HTTP API and OTLP/HTTP `/v1/traces` |
| `pg_restapi.database` | `postgres` | restart | database the HTTP workers serve |
| `pg_restapi.rpc_schemas` | empty (RPC off) | reload | schemas callable through `/rpc` |
| `pg_restapi.default_role` | empty | reload | role for requests without credentials; required for OTLP |
| `pg_restapi.otlp_traces_function` | empty (off) | reload | e.g. `agenttrace.agenttrace_ingest_otlp` |
| `pg_restapi.otlp_token` | empty (no auth) | reload | bearer token required on `/v1/traces` and gRPC |
| `pg_restapi.otlp_grpc_port` | 0 (off) | restart | OTLP/gRPC receiver port |
| `pg_cronjobs.database` | `postgres` | restart | database the cron worker runs jobs in |

`agentmem_configure(notify, embedding_model, extractor, extract_model)` stores the extension's own settings in `agentmem_settings`; `notify => true` sends `pg_notify('agentmem', ...)` with ids and scope (never content) at commit.

### Functions

| Function | Purpose |
|---|---|
| `agentmem_remember(tenant_id, user_id, agent_id, session_id, content, kind, metadata, entities, embedding, importance, supersedes, source, observed_at)` | store a memory (deduplicated per scope) |
| `agentmem_update(id, content, metadata, embedding, importance, kind, entities, source)` | new version; history kept |
| `agentmem_forget(id, hard)`, `agentmem_history(id)` | close or delete; list versions |
| `agentmem_entity(...)`, `agentmem_link(src, relation, dst, weight, tenant_id, ...)`, `agentmem_unlink(...)` | entities and time-versioned relations |
| `agentmem_recall(tenant_id, user_id, agent_id, session_id, query, query_embedding, k, filters, as_of, weights, read_only)` | hybrid recall with per-signal scores |
| `agentmem_context(..., query, token_budget, k, ...)` | prompt-ready text block |
| `agentmem_ingest(input, tenant_id, user_id, agent_id, session_id, messages, source, observed_at, instructions, k_existing, dry_run)` | LLM extraction of memories |
| `agentmem_enqueue(...)`, `agentmem_process_queue(max_items, max_attempts, max_seconds)`, `agentmem_queue_stats()`, `agentmem_purge_queue(older_than, include_failed)` | background ingestion |
| `agentmem_schedule(schedule, max_items, from_traces, tenant_id)` | `pg_cronjobs` job `agentmem_ingest` |
| `agentmem_enqueue_from_traces(tenant_id, idle, lookback, max_conversations, service_name)` | queue traced conversations |
| `agentmem_grant(role, tenant_id, read_only)`, `agentmem_revoke(role)` | access and tenant binding |
| `agentmem_configure(...)`, `agentmem_default_weights()`, `agentmem_register_graph(graph_name)`, `agentmem_license()` | settings, graph registration (needs `pg_graph`), licence status |
| `agentmem_backfill_embeddings(batch_size DEFAULT 1000)` | embed memories stored without an embedding; returns the number embedded (superuser only by default; 1.4) |
| `pg_restapi_create_key(name, role, expires_in)`, `pg_restapi_revoke_key(name)` | API keys |
| `agenttrace.agenttrace_grant_writer(role)`, `agenttrace.agenttrace_grant_reader(role)` | trace store access |
