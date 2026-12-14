# alohadb — Python SDK

Client for the AlohaDB HTTP API (`pg_restapi` RPC): any function by name, OpenCypher graphs (`pg_graph`) and agent traces (`pg_agenttrace`), plus `alohadb`, a command-line tool for local development.

```
pip install alohadb            # client: Python 3.9+, one dependency (httpx)
pip install 'alohadb[cli]'     # + the command-line tool's database commands
```

The server side (roles, API keys, `pg_restapi.rpc_schemas`) is described in the AlohaDB README, section "Client SDKs".

**AlohaDB Pro.** Agent memory (`db.memory`: remember, recall, context, conversation ingest, documents) and LLM document extraction into tables (`db.extract`) are AlohaDB Pro features; the `alohadb-pro` package extends these clients with them and provides the MCP server. On this client, `db.memory` raises an `AttributeError` that says so.

## Quick start

```python
from alohadb import AlohaDB

db = AlohaDB("http://db-host:8432", api_key="ak_...")   # or ALOHADB_URL / ALOHADB_API_KEY
print(db.rpc("my_function", x=1))
for f in db.functions():
    print(f["name"], [a["name"] for a in f["args"]])
```

### Graphs

```python
rows = db.graph.cypher("org", "MATCH (p:Person)-[:KNOWS]->(q:Person {name: $n}) RETURN p.name AS name",
                       {"n": "Ada"})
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
db.rpc("my_rows", k=3)                                        # raw JSON (rows as dicts)
db.functions()                                                 # GET /rpc: callable functions and their arguments
```

The typed methods leave out arguments you do not pass, so the SQL defaults apply; `rpc()` sends exactly what you give (`None` is SQL NULL).

### Async

```python
from alohadb import AsyncAlohaDB

async with AsyncAlohaDB("http://db-host:8432", api_key="ak_...") as db:
    rows = await db.graph.cypher("org", "MATCH (p:Person) RETURN p.name AS name")
    tree = await db.traces.tree("5b8efff798038103d269b633813fc60c")
```

## Errors and retries

| HTTP | Exception | Typical cause |
|---|---|---|
| 400 | `BadRequest` | bad argument value or name, or the function raised (e.g. SQLSTATE `P0001`) |
| 401 | `AuthenticationError` | unknown, expired or revoked API key |
| 403 | `PermissionDenied` | missing privilege, e.g. SQLSTATE `42501` |
| 404 | `NotFound` | unknown function, or no EXECUTE privilege |
| 503 | `RetryableError` | serialization failure, deadlock, lock timeout, out of resources |
| 5xx | `ServerError` | anything else (details are not exposed by the server) |

All are `APIError`s with `.status`, `.sqlstate`, `.detail`, `.hint`, `.function` and `.body`; network failures raise `AlohaDBConnectionError`; everything derives from `AlohaDBError`. 503 responses and connection failures where the request never reached the server are retried `retries` times (default 3) with exponential backoff and jitter (`backoff=0.5` s doubling, capped at `max_backoff=8` s, `Retry-After` honoured). Timeouts while waiting for a response are not retried, because the call may have run.

## Development

```
pip install -e '.[cli,test]'
pytest                                   # unit tests (mocked transport) + CLI tests
ALOHADB_TEST_PG="host=/tmp port=5432 dbname=postgres" pytest tests/test_cli.py   # db diff / push against a server
ALOHADB_TEST_URL=http://127.0.0.1:8432 ALOHADB_TEST_KEY=ak_... pytest tests/test_integration.py
```

Optional variables enable more integration tests (`ALOHADB_TEST_GRAPH`, `ALOHADB_TEST_TRACES=1`, see the module docstring).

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

**Edge functions.** `alohadb functions deploy` reads `functions/<name>/index.js` (one ES module per function; `import` is not available) and creates or replaces `<schema>.<name>(request jsonb)` in language `js` (`--schema`, default `functions`, which should match `pg_restapi.functions_schema`; dashes in `<name>` become underscores), installing `pg_js` first when the role may. It warns when the server serves another schema, and `--grant ROLE` makes each function callable only by the listed roles: it revokes `EXECUTE` from `PUBLIC` and grants `USAGE` on the schema and `EXECUTE` on the function to each role. A function that does not compile is reported and the deployed version is kept. `invoke` builds the `request` object the HTTP server would pass and prints the function's result (a `Response` comes back as `{status, headers, body}`). See `pg_js` in the main README.

**Deploying.** `alohadb db push` applies pending migrations to `--db-url` (or `--db`), in order, each in its own transaction, with the same checksum checks as `migration up`; `--dry-run` lists them without changing the target (it does not even create the tracking table). Migrations recorded on the target but missing locally are reported.
