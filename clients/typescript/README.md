# @alohadb/client — TypeScript SDK

Zero-dependency client for the AlohaDB HTTP API (`pg_restapi` RPC): long-term agent memory (`pg_agentmem`), OpenCypher graphs (`pg_graph`) and agent traces (`pg_agenttrace`). ESM with type declarations, uses the global `fetch` (Node 18+, Deno, Bun, browsers, edge runtimes; reading local files in `addDocument` needs Node).

```
npm install @alohadb/client
```

The server side (roles, API keys, `pg_restapi.rpc_schemas`) is described in the AlohaDB README, section "Client SDKs and MCP server".

## Quick start

```ts
import { AlohaDB } from "@alohadb/client";

const db = new AlohaDB({ baseUrl: "http://db-host:8432", apiKey: "ak_...", userId: "u42" }); // or ALOHADB_URL / ALOHADB_API_KEY

const id = await db.memory.remember("Ada prefers morning meetings", { kind: "preference", entities: ["Ada"], importance: 0.8 });
for (const hit of await db.memory.recall("When should I meet Ada?", { k: 5 })) {
  console.log(hit.score, hit.content, hit.semantic, hit.keyword, hit.graph, hit.recency, hit.importance);
}
const block = await db.memory.context("When should I meet Ada?", { tokenBudget: 500 });

await db.memory.update(id, "Ada prefers afternoon meetings");    // new version, history kept
await db.memory.history(id);
await db.memory.forget(id);                                       // { hard: true } deletes every version
```

Options use camelCase; result rows keep the server's column names (`valid_from`, `memory_id`, ...) and timestamps are ISO strings.

### Scope

`tenantId`, `userId`, `agentId` and `sessionId` in the constructor are the default scope; `scoped()` returns a narrower view and per-call options override it. With a tenant-bound key the tenant is filled in server-side.

```ts
const session = db.memory.scoped({ sessionId: "chat-981" });
await session.remember("We are debugging the CSV importer");
await session.recall("importer", { userId: "u7" });
```

### Conversations, queue, documents

```ts
const messages = [{ role: "user", content: "I moved to Berlin." }, { role: "assistant", content: "Nice!" }];
await db.memory.ingest(undefined, { messages, dryRun: true });   // extract now
await db.memory.enqueue(undefined, { messages, source: { conversation: "c-981" } });   // background
await db.memory.queueStats();                                     // { pending, done, failed, total, statuses }
await db.memory.processQueue({ maxItems: 20 });

await db.memory.addDocument({ url: "https://example.com/policy.html", chunkChars: 1500, instructions: "policies only" });
await db.memory.addDocument({ path: "./handbook.md" });          // Node
await db.memory.addDocument({ text: markdown, title: "Notes", enqueue: false });   // extract now
```

`addDocument` reads text, Markdown or HTML (tags stripped without dependencies), splits it into overlapping chunks on paragraph boundaries and queues each chunk with `agentmem_enqueue`; each chunk's `source` is `{document, chunk, chunks, title, url}` plus `metadata`. PDF and other binary formats are not supported: extract the text first. URLs are fetched without the API key.

### Graphs and traces

```ts
await db.memory.link("Ada Lovelace", "works_on", "Apollo", { weight: 0.9 });
const rows = await db.graph.cypher("memory", "MATCH (m:Memory)-[:MENTIONS]->(:Entity {name: $e}) RETURN m.content AS memory", { e: "Ada" });
await db.graph.cypherExec("org", "CREATE (a:Person {name: $n})", { n: "Grace" });

await db.traces.recent(60);                                       // agenttrace_traces rows
await db.traces.tree("5b8efff798038103d269b633813fc60c");
await db.traces.rollup("5 minutes", "2026-11-30", "2026-12-01");
db.traces.otelConfig({ token: "otlp-token", serviceName: "my-agent", protocol: "http/protobuf" });  // OTEL_* env vars
```

The trace functions are in the `agenttrace` schema: add it to `pg_restapi.rpc_schemas` and grant `agenttrace.agenttrace_grant_reader(role)`. `otelConfig({ protocol: "grpc", grpcPort })` targets `pg_restapi.otlp_grpc_port`; `apply: true` writes the variables to `process.env`. Span ids are 64-bit and usually exceed `Number.MAX_SAFE_INTEGER`, so `span_id`, `parent_span_id` and `path` in `tree()` rows lose precision in JavaScript; use them for display and the tree shape (`ord`, `depth`), not as exact keys (the Python SDK keeps them exact).

### Any function

```ts
await db.rpc("agentmem_recall", { user_id: "u42", query: "tea", k: 3 });
await db.functions();     // GET /rpc
```

## Errors and retries

Errors are `APIError` subclasses named after the status: `BadRequest` (400), `AuthenticationError` (401), `PermissionDenied` (403, SQLSTATE 42501 for another tenant), `NotFound` (404), `MethodNotAllowed` (405), `RetryableError` (503), `ServerError` (other 5xx), each with `status`, `sqlstate`, `detail`, `hint`, `functionName` and `body`. Network failures throw `AlohaDBConnectionError`. HTTP 503 and connection failures before the request was sent (`ECONNREFUSED`, DNS) are retried `retries` times (default 3) with exponential backoff and jitter; `timeoutMs` (default 30000) bounds each request.

## Development

```
npm install
npm test                     # builds with tsc, runs node:test (unit tests with a fake fetch)
ALOHADB_TEST_URL=http://127.0.0.1:8432 ALOHADB_TEST_KEY=ak_... npm test   # + integration tests
```

Optional integration variables: `ALOHADB_TEST_OTHER_KEY`, `ALOHADB_TEST_INGEST=1`, `ALOHADB_TEST_GRAPH`, `ALOHADB_TEST_TRACES=1`.
