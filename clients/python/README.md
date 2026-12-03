# alohadb — Python SDK and MCP server

Client for the AlohaDB HTTP API (`pg_restapi` RPC): long-term agent memory (`pg_agentmem`), OpenCypher graphs (`pg_graph`) and agent traces (`pg_agenttrace`), plus `alohadb-mcp`, an MCP server that gives Claude and other MCP clients memory tools.

```
pip install alohadb            # client: Python 3.9+, one dependency (httpx)
pip install 'alohadb[mcp]'     # + MCP server (Python 3.10+, MCP Python SDK 2.x)
```

The server side (roles, API keys, `pg_restapi.rpc_schemas`) is described in the AlohaDB README, section "Client SDKs and MCP server".

## Quick start

```python
from alohadb import AlohaDB

db = AlohaDB("http://db-host:8432", api_key="ak_...", user_id="u42")   # or ALOHADB_URL / ALOHADB_API_KEY

mid = db.memory.remember("Ada prefers morning meetings", kind="preference", entities=["Ada"], importance=0.8)
for hit in db.memory.recall("When should I meet Ada?", k=5):
    print(f"{hit.score:.4f} {hit.content}  {hit.scores}")      # semantic / keyword / graph / recency / importance
prompt_block = db.memory.context("When should I meet Ada?", token_budget=500)

db.memory.update(mid, "Ada prefers afternoon meetings")         # new version, history kept
print([v.content for v in db.memory.history(mid)])
db.memory.forget(mid)                                           # soft; hard=True deletes every version
```

With a tenant-bound key (`agentmem_grant(role, tenant)` on the server) the tenant is filled in server-side: leave `tenant_id` out. Asking for another tenant raises `PermissionDenied` (SQLSTATE 42501).

### Scope

`tenant_id`, `user_id`, `agent_id` and `session_id` given to the constructor are the default scope of `db.memory`. `scoped()` returns a narrower view, and arguments to a call override the view:

```python
session = db.memory.scoped(session_id="chat-981")       # sees the user's memories too (a NULL level is inherited)
session.remember("We are debugging the CSV importer")
session.recall("importer", user_id="u7")                 # one-off override
```

### Conversations and the ingest queue

```python
msgs = [{"role": "user", "content": "I moved to Berlin and now work at Initech."},
        {"role": "assistant", "content": "Congratulations!"}]
actions = db.memory.ingest(messages=msgs, dry_run=True)   # extract now; dry_run only reports
qid = db.memory.enqueue(messages=msgs, source={"conversation": "c-981"})   # background (cheap, returns at once)
db.memory.queue_stats().pending
db.memory.process_queue(max_items=20)       # normally agentmem_schedule() runs this in the database
db.memory.enqueue_from_traces(idle="10 minutes")   # conversations recorded by pg_agenttrace
```

`ingest` returns `IngestAction`s (`add`, `duplicate`, `update`, `unchanged`, `delete`, `none`, `link`, `unlink`, `skipped`). Extraction uses the server's extractor (an LLM through `pg_llm_complete()` by default, or any SQL function set with `agentmem_configure(extractor => ...)`).

### Documents

```python
res = db.memory.add_document(path="handbook.md")                       # or text=..., or url=...
res = db.memory.add_document(url="https://example.com/policy.html", chunk_chars=1500,
                             instructions="Only remember policies and deadlines", metadata={"team": "ops"})
print(res.chunks, res.queue_ids)
```

Text, Markdown and HTML are supported (HTML is reduced to text with the standard library; `<title>` or a leading `# Heading` becomes the title). The text is split on paragraph boundaries into chunks of at most `chunk_chars` with `overlap_chars` of whole-paragraph overlap, and each chunk is queued with `agentmem_enqueue` (or extracted at once with `enqueue=False`). Each chunk's `source` is `{"document", "chunk", "chunks", "title", "url"}` plus `metadata`. There is no PDF/DOCX support (the SDK stays dependency-free): extract the text first and pass `text=`. URLs are fetched without the API key.

### Entities, relations and graphs

```python
db.memory.entity("Ada Lovelace", kind="person", aliases=["Ada"])
db.memory.link("Ada Lovelace", "works_on", "Apollo", weight=0.9)
db.memory.unlink("Ada Lovelace", "works_on", "Apollo")

rows = db.graph.cypher("memory", "MATCH (m:Memory)-[:MENTIONS]->(:Entity {name: $e}) RETURN m.content AS memory",
                       {"e": "Ada"})
db.graph.cypher_exec("org", "CREATE (a:Person {name: $n})", {"n": "Grace"})   # writes; returns counters
```

### Traces

The analysis functions live in the `agenttrace` schema: add it to `pg_restapi.rpc_schemas` and run `agenttrace.agenttrace_grant_reader(role)`.

```python
for t in db.traces.recent(minutes=60):
    print(t["trace_id"], t["root_name"], t["duration_ms"], t["total_tokens"], t["est_cost"])
tree = db.traces.tree("5b8efff798038103d269b633813fc60c")       # depth, offsets, self time per span
db.traces.rollup("5 minutes", "2026-11-30", "2026-12-01")       # latency percentiles, errors, tokens, cost

# OpenTelemetry exporter settings for the OTLP receiver (POST /v1/traces, Bearer pg_restapi.otlp_token)
env = db.traces.otel_config("otlp-token", service_name="my-agent")                   # http/protobuf
env = db.traces.otel_config("otlp-token", protocol="grpc", grpc_port=4317, apply=True)  # sets os.environ
```

`otel_config()` returns the `OTEL_EXPORTER_OTLP_*` variables (endpoint, protocol, `Authorization=Bearer%20<token>` header, service name); `apply=True` also writes them to `os.environ`, which must happen before the OpenTelemetry SDK is initialized. `alohadb.otel_config(base_url, ...)` is the same without a client.

### Any function

```python
db.rpc("agentmem_recall", user_id="u42", query="tea", k=3)    # raw JSON (rows as dicts)
db.functions()                                                 # GET /rpc: callable functions and their arguments
```

The typed methods leave out arguments you do not pass, so the SQL defaults apply; `rpc()` sends exactly what you give (`None` is SQL NULL).

### Async

```python
from alohadb import AsyncAlohaDB

async with AsyncAlohaDB("http://db-host:8432", api_key="ak_...", user_id="u42") as db:
    hits = await db.memory.recall("tea")
    await db.memory.add_document(url="https://example.com/faq.html")
```

## Errors and retries

| HTTP | Exception | Typical cause |
|---|---|---|
| 400 | `BadRequest` | bad argument value or name, or the function raised (e.g. SQLSTATE `P0001`) |
| 401 | `AuthenticationError` | unknown, expired or revoked API key |
| 403 | `PermissionDenied` | missing privilege, other tenant (`42501`) |
| 404 | `NotFound` | unknown function, or no EXECUTE privilege |
| 503 | `RetryableError` | serialization failure, deadlock, lock timeout, out of resources |
| 5xx | `ServerError` | anything else (details are not exposed by the server) |

All are `APIError`s with `.status`, `.sqlstate`, `.detail`, `.hint`, `.function` and `.body`; network failures raise `AlohaDBConnectionError`; everything derives from `AlohaDBError`. 503 responses and connection failures where the request never reached the server are retried `retries` times (default 3) with exponential backoff and jitter (`backoff=0.5` s doubling, capped at `max_backoff=8` s, `Retry-After` honoured). Timeouts while waiting for a response are not retried, because the call may have run.

## MCP server

`alohadb-mcp` serves memory tools over stdio (default) or streamable HTTP (`--transport streamable-http --host 127.0.0.1 --port 8765`, endpoint `/mcp`). Configuration comes from the environment:

| Variable | Meaning |
|---|---|
| `ALOHADB_URL` | pg_restapi base URL (required) |
| `ALOHADB_API_KEY` | API key of a tenant-bound role |
| `ALOHADB_USER_ID`, `ALOHADB_AGENT_ID`, `ALOHADB_SESSION_ID`, `ALOHADB_TENANT_ID` | default memory scope |
| `ALOHADB_GRAPH` | default graph for `graph_query` |
| `ALOHADB_MCP_ALLOW_FILES` | `1`/`0`: let `add_document` read local files (default: on for stdio, off for streamable HTTP, where clients are remote) |

Tools: `remember`, `recall`, `get_context`, `ingest_conversation` (queued by default, `now=true` runs `agentmem_ingest`), `forget`, `update_memory`, `memory_history`, `link_entities` (`end=true` ends a relation), `add_document` (text, URL or local path), `graph_query` (read-only Cypher). Also a resource `alohadb://memory/queue` (ingest queue status) and a prompt `answer_with_memory`. Read-only tools carry `readOnlyHint`, `forget` carries `destructiveHint`. Database errors come back as tool errors with the SQLSTATE, so the model can read them.

Claude Code:

```
claude mcp add alohadb -e ALOHADB_URL=http://db-host:8432 -e ALOHADB_API_KEY=ak_... -e ALOHADB_USER_ID=u42 -- alohadb-mcp
```

Claude Desktop (`claude_desktop_config.json`) and project `.mcp.json`: see `clients/examples/mcp.json`. In code, `alohadb.mcp_server.create_server(client)` builds the server around your own `AsyncAlohaDB`.

## Development

```
pip install -e '.[mcp,test]'
pytest                                   # unit tests (mocked transport) + MCP tests + CLI tests
ALOHADB_TEST_PG="host=/tmp port=5432 dbname=postgres" pytest tests/test_cli.py   # db diff / push against a server
ALOHADB_TEST_URL=http://127.0.0.1:8432 ALOHADB_TEST_KEY=ak_... pytest tests/test_integration.py
```

The integration tests need a tenant-bound key; optional variables enable more of them (`ALOHADB_TEST_OTHER_KEY`, `ALOHADB_TEST_INGEST=1`, `ALOHADB_TEST_GRAPH`, `ALOHADB_TEST_TRACES=1`, see the module docstring).

Why httpx: one dependency gives both the sync and the async client the same API, timeouts, connection pooling and a mock transport for tests; the standard library has no async HTTP client.

## Command-line tool

`pip install "alohadb[cli]"` adds the `alohadb` command (it needs psycopg 3 and a database connection from `--db`, `ALOHADB_DB_URL` or `DATABASE_URL`):

```
alohadb migration new add_profiles         # migrations/<UTC timestamp>_add_profiles.sql
alohadb migration up                       # apply pending migrations in order, one transaction each
alohadb migration status                   # applied / pending / CHANGED after it was applied
alohadb migration repair 20261130085214 --status applied   # record an edited migration as applied
alohadb gen types typescript --out database.types.ts       # Database type for createClient<Database>()
alohadb gen keys                           # anon and service_role API keys (superuser connection)

alohadb start                              # local stack: database + HTTP API (docker or podman compose)
alohadb status                             # its URLs and anon / service_role keys
alohadb stop [--remove-data]               # stop it (keeps the data volume unless --remove-data)

alohadb db diff --name add_todos           # migration with what the database has and migrations/ lacks
alohadb db diff --schema public --schema app --stdout     # print instead of writing a file
alohadb db push --db-url "$PROD_URL" --dry-run            # list, then apply, pending migrations

alohadb functions new hello                # functions/hello/index.js from a template
alohadb functions deploy [hello ...] [--grant authenticated]   # create or replace, all by default
alohadb functions list                     # what /functions/v1 serves
alohadb functions invoke hello --data '{"name": "Ada"}'        # call through SQL, without HTTP
alohadb functions delete hello
```

Applied migrations are recorded with a SHA-256 checksum in `alohadb_migrations.schema_migrations`; `up` refuses to run while an applied file has changed, and a failing migration is rolled back. The generated TypeScript uses the common `Database` type layout (Tables with Row/Insert/Update and Relationships, Views, Functions, Enums), so a typed client (`createClient<Database>()`) infers column, embedded-relation and RPC types from it; identity-always and generated columns are typed `never` on insert.

**Local stack.** `alohadb start` runs the AlohaDB container image with the HTTP API (REST, auth, storage, realtime, functions) through `docker compose` or `podman compose`, whichever is installed (`ALOHADB_COMPOSE` names another command, for example `podman-compose`). The first run writes `.alohadb/compose.yaml` in the current directory (edit it freely; it is not overwritten), then waits until the database accepts connections and prints the database URL (`postgresql://postgres:postgres@localhost:54320/postgres`), the API URL (`http://localhost:8432`) and the anon and service_role keys. `ALOHADB_DB_PORT`, `ALOHADB_API_PORT`, `ALOHADB_PASSWORD`, `ALOHADB_JWT_SECRET` and `ALOHADB_IMAGE` change the defaults. `--file` uses another compose file (such as `docker/compose.yaml` in the AlohaDB source tree, which builds the image from source). See `docker/README.md`.

**Schema diff.** `alohadb db diff` creates a temporary shadow database (on the `--db` server, or the server given by `--shadow-db`; the role needs `CREATEDB`), applies `migrations/` to it, compares its catalog with the `--db` database for the schemas given by `--schema` (default `public`) and writes the differences as a new migration, `migrations/<timestamp>_<name>.sql`; the shadow database is always dropped. The live database is only read. Compared: schemas, extensions, enum types, sequences, tables (columns with type, collation, `NOT NULL`, default, identity and generated expressions; partitioning, access method, storage parameters, row-level security), constraints, indexes, views and materialized views, functions and procedures, triggers, policies, privileges (`GRANT`/`REVOKE` on schemas, tables, views, sequences and functions) and the tables of publications the migrations create. Definitions come from the server's own deparsers, so they are exact. Not compared: column-level privileges, default privileges, owners, comments, domains, composite and range types, aggregates, operators, casts, collations, rules, event triggers, foreign servers, inheritance outside partitioning, statistics objects, publications themselves and sequence values; renames show up as a drop plus a create, a removed or reordered enum label is reported as a comment, and a changed column type is converted with `USING col::newtype`. Objects that belong to an extension are left out (the extension itself is compared). Always review the file: drops of tables and columns are marked `-- WARNING`. Known limits of the generated SQL: it sets `check_function_bodies = off` so functions can be created before the tables they use, but a column default that calls a function created in the same migration fails; a new enum label cannot be used in the same migration (a server rule for uncommitted enum values).

**Edge functions.** `alohadb functions deploy` reads `functions/<name>/index.js` (one ES module per function; `import` is not available) and creates or replaces `<schema>.<name>(request jsonb)` in language `js` (`--schema`, default `functions`, which should match `pg_restapi.functions_schema`; dashes in `<name>` become underscores), installing `pg_js` first when the role may. It warns when the server serves another schema, and `--grant ROLE` also grants `USAGE` on the schema and `EXECUTE` on each function. A function that does not compile is reported and the deployed version is kept. `invoke` builds the `request` object the HTTP server would pass and prints the function's result (a `Response` comes back as `{status, headers, body}`). See `pg_js` in the main README.

**Deploying.** `alohadb db push` applies pending migrations to `--db-url` (or `--db`), in order, each in its own transaction, with the same checksum checks as `migration up`; `--dry-run` lists them without changing the target (it does not even create the tracking table). Migrations recorded on the target but missing locally are reported.
