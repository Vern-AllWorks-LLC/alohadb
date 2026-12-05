# @alohadb/client — TypeScript SDK

Zero-dependency client for the AlohaDB HTTP API (`pg_restapi` RPC): any exposed SQL function, OpenCypher graphs (`pg_graph`) and agent traces (`pg_agenttrace`). ESM with type declarations, uses the global `fetch` (Node 18+, Deno, Bun, browsers, edge runtimes).

```
npm install @alohadb/client
```

The server side (roles, API keys, `pg_restapi.rpc_schemas`) is described in the AlohaDB README, section "Client SDKs and MCP server".

## Quick start

```ts
import { AlohaDB } from "@alohadb/client";

const db = new AlohaDB({ baseUrl: "http://db-host:8432", apiKey: "ak_..." }); // or ALOHADB_URL / ALOHADB_API_KEY

await db.rpc("my_function", { customer_id: 42, since: new Date("2026-11-01") });
await db.functions();     // GET /rpc: the functions this key may call
```

`rpc()` returns the decoded JSON: an array of row objects for set-returning functions, the value for scalar ones, `null` for void. `null` arguments are sent as SQL NULL; leave an argument out (or `undefined`) to use the function's default. Result rows keep the server's column names and timestamps are ISO strings.

### Graphs and traces

```ts
const rows = await db.graph.cypher("org", "MATCH (p:Person)-[:WORKS_ON]->(:Project {name: $p}) RETURN p.name AS name", { p: "Apollo" });
await db.graph.cypherExec("org", "CREATE (a:Person {name: $n})", { n: "Grace" });

await db.traces.recent(60);                                       // agenttrace_traces rows
await db.traces.tree("5b8efff798038103d269b633813fc60c");
await db.traces.rollup("5 minutes", "2026-11-30", "2026-12-01");
db.traces.otelConfig({ token: "otlp-token", serviceName: "my-agent", protocol: "http/protobuf" });  // OTEL_* env vars
```

The trace functions are in the `agenttrace` schema: add it to `pg_restapi.rpc_schemas` and grant `agenttrace.agenttrace_grant_reader(role)`. `otelConfig({ protocol: "grpc", grpcPort })` targets `pg_restapi.otlp_grpc_port`; `apply: true` writes the variables to `process.env`. Span ids are 64-bit and usually exceed `Number.MAX_SAFE_INTEGER`, so `span_id`, `parent_span_id` and `path` in `tree()` rows lose precision in JavaScript; use them for display and the tree shape (`ord`, `depth`), not as exact keys (the Python SDK keeps them exact).

## AlohaDB Pro

Agent memory (`pg_agentmem`: `db.memory`, including `addDocument`) and document extraction into tables (`pg_docextract`: `db.extract`) are AlohaDB Pro features. Install `@alohadb/pro` and import `AlohaDB` from it; it extends this client, so everything above works the same. On this package `db.memory` and `db.extract` throw an error saying so. The `tenantId`, `userId`, `agentId` and `sessionId` constructor options are the default scope for those APIs.

## Errors and retries

Errors are `APIError` subclasses named after the status: `BadRequest` (400), `AuthenticationError` (401), `PermissionDenied` (403, SQLSTATE 42501 for another tenant), `NotFound` (404), `MethodNotAllowed` (405), `RetryableError` (503), `ServerError` (other 5xx), each with `status`, `sqlstate`, `detail`, `hint`, `functionName` and `body`. Network failures throw `AlohaDBConnectionError`. HTTP 503 and connection failures before the request was sent (`ECONNREFUSED`, DNS) are retried `retries` times (default 3) with exponential backoff and jitter; `timeoutMs` (default 30000) bounds each request.

## Development

```
npm install
npm test                     # builds with tsc, runs node:test (unit tests with a fake fetch)
ALOHADB_TEST_URL=http://127.0.0.1:8432 ALOHADB_TEST_KEY=ak_... npm test   # + integration tests
```

Optional integration variables: `ALOHADB_TEST_GRAPH`, `ALOHADB_TEST_TRACES=1`.

Extension packages subclass `AlohaDB` and use `call()` (POST with `undefined`/`null` arguments dropped), the protected `fetchImpl` and `timeoutMs`, and `mergeScope()` / `scopeArgs()` for the default scope.
