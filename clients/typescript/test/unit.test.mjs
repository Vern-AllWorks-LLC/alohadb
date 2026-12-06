// Unit tests with a fake fetch (no server needed).  Run: npm test
import { test } from "node:test";
import assert from "node:assert/strict";

import {
  AlohaDB, AlohaDBConnectionError, APIError, AuthenticationError, BadRequest, NotFound, PermissionDenied,
  RetryableError, ServerError, mergeScope, otelConfig, scopeArgs,
} from "../dist/index.js";

/** A scripted pg_restapi. */
function fakeServer() {
  const s = {
    requests: [],
    handlers: {},
    queue: [],
    on(fn, result, status = 200) {
      s.handlers[fn] = typeof result === "function" ? result : () => json(result, status);
    },
    calls(fn) {
      return s.requests.filter((r) => r.url.endsWith(`/rpc/${fn}`)).map((r) => r.body);
    },
    last() {
      return s.requests.at(-1).body;
    },
    fetch: async (url, init = {}) => {
      const headers = Object.fromEntries(Object.entries(init.headers ?? {}).map(([k, v]) => [k.toLowerCase(), v]));
      const body = init.body ? JSON.parse(init.body) : undefined;
      s.requests.push({ url, method: init.method ?? "GET", headers, body });
      if (s.queue.length) {
        const q = s.queue.shift();
        if (q instanceof Error) throw q;
        return q;
      }
      const u = new URL(url);
      if (u.pathname === "/rpc") return (s.handlers.__list__ ?? (() => json([])))();
      if (u.pathname.startsWith("/rpc/")) {
        const fn = decodeURIComponent(u.pathname.slice(5));
        const h = s.handlers[fn];
        return h ? h(body) : json({ error: `function ${fn} not found`, sqlstate: "42883" }, 404);
      }
      return (s.handlers.__other__ ?? (() => new Response("nf", { status: 404 })))(url);
    },
  };
  return s;
}

function json(v, status = 200, headers = {}) {
  return new Response(v === undefined ? "" : JSON.stringify(v), {
    status, headers: { "content-type": "application/json", ...headers },
  });
}

function client(s, extra = {}) {
  return new AlohaDB({ baseUrl: "http://db.test:8432/", apiKey: "ak_test", fetch: s.fetch, backoffMs: 0, retries: 2, ...extra });
}

// ------------------------------------------------------------------ transport

test("rpc request shape", async () => {
  const s = fakeServer();
  s.on("agentmem_context", "hello");
  const db = client(s);
  assert.equal(await db.rpc("agentmem_context", { query: "x", k: null, skip: undefined }), "hello");
  const r = s.requests[0];
  assert.equal(r.method, "POST");
  assert.equal(r.url, "http://db.test:8432/rpc/agentmem_context");
  assert.equal(r.headers.authorization, "Bearer ak_test");
  assert.equal(r.headers["content-type"], "application/json");
  assert.deepEqual(r.body, { query: "x", k: null });
});

test("functions() and env defaults", async () => {
  const s = fakeServer();
  s.on("__list__", [{ schema: "public", name: "agentmem_recall", args: [], returns: "record", set: true, description: null }]);
  process.env.ALOHADB_URL = "http://env.test:1";
  process.env.ALOHADB_API_KEY = "ak_env";
  try {
    const db = new AlohaDB({ fetch: s.fetch });
    assert.equal((await db.functions())[0].name, "agentmem_recall");
    assert.equal(s.requests[0].method, "GET");
    assert.equal(s.requests[0].url, "http://env.test:1/rpc");
    assert.equal(s.requests[0].headers.authorization, "Bearer ak_env");
  } finally {
    delete process.env.ALOHADB_URL;
    delete process.env.ALOHADB_API_KEY;
  }
  assert.throws(() => new AlohaDB({ fetch: s.fetch }), /baseUrl is required/);
});

test("invalid function name", async () => {
  await assert.rejects(client(fakeServer()).rpc("a/b"), TypeError);
});

// ------------------------------------------------------------------ errors

for (const [status, Cls, sqlstate] of [[400, BadRequest, "P0001"], [401, AuthenticationError, null],
  [403, PermissionDenied, "42501"], [404, NotFound, "42883"], [500, ServerError, "XX000"], [502, ServerError, null]]) {
  test(`HTTP ${status} -> ${Cls.name}`, async () => {
    const s = fakeServer();
    s.on("f", { error: "boom", sqlstate, detail: "the detail", hint: "a hint" }, status);
    const err = await client(s).rpc("f").catch((e) => e);
    assert.ok(err instanceof Cls && err instanceof APIError);
    assert.equal(err.status, status);
    assert.equal(err.sqlstate, sqlstate);
    assert.equal(err.detail, "the detail");
    assert.equal(err.hint, "a hint");
    assert.equal(err.functionName, "f");
    assert.equal(err.message, "boom");
    assert.equal(err.name, Cls.name);
    assert.match(String(err), /DETAIL: the detail/);
  });
}

test("503 is retried, then succeeds", async () => {
  const s = fakeServer();
  s.queue.push(json({ error: "deadlock detected", sqlstate: "40P01" }, 503), json({ error: "x", sqlstate: "40001" }, 503));
  s.on("f", 42);
  assert.equal(await client(s).rpc("f"), 42);
  assert.equal(s.requests.length, 3);
});

test("503 retries exhausted -> RetryableError", async () => {
  const s = fakeServer();
  s.on("f", { error: "lock timeout", sqlstate: "55P03" }, 503);
  const err = await client(s).rpc("f").catch((e) => e);
  assert.ok(err instanceof RetryableError);
  assert.equal(s.requests.length, 3);
});

test("400 not retried", async () => {
  const s = fakeServer();
  s.on("f", { error: "bad", sqlstate: "22P02" }, 400);
  await assert.rejects(client(s).rpc("f"), BadRequest);
  assert.equal(s.requests.length, 1);
});

test("connection refused retried, other network errors not", async () => {
  const s = fakeServer();
  const refused = () => Object.assign(new TypeError("fetch failed"), { cause: { code: "ECONNREFUSED" } });
  s.queue.push(refused(), refused(), refused());
  await assert.rejects(client(s).rpc("f"), AlohaDBConnectionError);
  assert.equal(s.requests.length, 3);
  const s2 = fakeServer();
  s2.queue.push(Object.assign(new TypeError("fetch failed"), { cause: { code: "ECONNRESET" } }));
  await assert.rejects(client(s2).rpc("f"), AlohaDBConnectionError);
  assert.equal(s2.requests.length, 1);
});

test("non-JSON error body", async () => {
  const s = fakeServer();
  s.on("f", () => new Response("proxy exploded", { status: 500 }));
  await assert.rejects(client(s).rpc("f"), (e) => e instanceof ServerError && e.message === "proxy exploded");
});

// ------------------------------------------------------------------ AlohaDB Pro / extensions

test("db.memory and db.extract need AlohaDB Pro", () => {
  const db = client(fakeServer());
  assert.throws(() => db.memory, { message: "db.memory needs AlohaDB Pro: install @alohadb/pro and import AlohaDB from it" });
  assert.throws(() => db.extract, { message: "db.extract needs AlohaDB Pro: install @alohadb/pro and import AlohaDB from it" });
  assert.equal(Object.keys(db).includes("memory"), false);
});

test("a subclass can define memory and use the extension helpers", async () => {
  const s = fakeServer();
  s.on("ext_fn", 3);
  class Extended extends AlohaDB {
    get memory() {
      return { scope: this.scope, ping: () => this.call("ext_fn", { ...scopeArgs(this.scope, {}), skip: null }) };
    }
  }
  const db = new Extended({ baseUrl: "http://db.test:8432", fetch: s.fetch, userId: "u1", tenantId: "t1" });
  assert.equal(await db.memory.ping(), 3);
  assert.deepEqual(s.last(), { tenant_id: "t1", user_id: "u1" });
  assert.deepEqual(mergeScope({ userId: "u1", agentId: "a1" }, { userId: "u2", sessionId: null }), { userId: "u2", agentId: "a1" });
  assert.deepEqual(scopeArgs({ tenantId: "t", userId: "u" }, { agentId: "a" }, ["tenantId", "agentId"]), { tenant_id: "t", agent_id: "a" });
});

// ------------------------------------------------------------------ graph / traces / otel

test("graph and traces", async () => {
  const s = fakeServer();
  s.on("graph_cypher", [{ a: "x" }]);
  s.on("graph_cypher_exec", [{ nodes_created: 1 }]);
  s.on("agenttrace_tree", [{ ord: 1, name: "root" }]);
  s.on("agenttrace_traces_between", [{ trace_id: "t" }]);
  s.on("agenttrace_rollup", []);
  s.on("agenttrace_estimate_cost", "0.0123");
  const db = client(s);
  assert.deepEqual(await db.graph.cypher("g", "MATCH (a) RETURN a.name AS a", { n: 1 }), [{ a: "x" }]);
  assert.deepEqual(s.last(), { graph: "g", query: "MATCH (a) RETURN a.name AS a", params: { n: 1 } });
  assert.equal((await db.graph.cypherExec("g", "CREATE (:P)"))[0].nodes_created, 1);
  assert.equal((await db.traces.tree(" 5b8efff798038103d269b633813fc60c "))[0].name, "root");
  assert.deepEqual(s.last(), { trace: "5b8efff798038103d269b633813fc60c" });
  assert.equal((await db.traces.recent(5)).length, 1);
  await db.traces.rollup(300, "2026-01-01", "2026-02-01");
  assert.equal(s.last().bucket, "300 seconds");
  assert.equal(await db.traces.estimateCost("m", 10, 20), 0.0123);
});

test("otelConfig", () => {
  const e = otelConfig("http://db.test:4318/", { token: "s3cret", serviceName: "agent" });
  assert.equal(e.OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, "http://db.test:4318/v1/traces");
  assert.equal(e.OTEL_EXPORTER_OTLP_TRACES_PROTOCOL, "http/protobuf");
  assert.equal(e.OTEL_EXPORTER_OTLP_TRACES_HEADERS, "Authorization=Bearer%20s3cret");
  assert.equal(e.OTEL_SERVICE_NAME, "agent");
  const g = otelConfig("https://db.test:4318", { protocol: "grpc", grpcPort: 4319 });
  assert.equal(g.OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, "https://db.test:4319");
  assert.equal(g.OTEL_EXPORTER_OTLP_TRACES_INSECURE, undefined);
  assert.equal(otelConfig("http://db.test", { protocol: "grpc" }).OTEL_EXPORTER_OTLP_TRACES_INSECURE, "true");
  assert.throws(() => otelConfig("http://x", { protocol: "thrift" }), RangeError);
  const db = client(fakeServer());
  const applied = db.traces.otelConfig({ serviceName: "svc-ts", apply: true, protocol: "http/json" });
  assert.equal(process.env.OTEL_SERVICE_NAME, "svc-ts");
  assert.equal(applied.OTEL_EXPORTER_OTLP_TRACES_ENDPOINT, "http://db.test:8432/v1/traces");
  for (const k of Object.keys(applied)) delete process.env[k];
});
