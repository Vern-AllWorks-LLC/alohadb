// Unit tests with a fake fetch (no server needed).  Run: npm test
import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  AlohaDB, AlohaDBConnectionError, APIError, AuthenticationError, BadRequest, NotFound, PermissionDenied,
  RetryableError, ServerError, UnsupportedDocument, htmlToText, otelConfig, splitText,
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

const RECALL_ROW = { id: 7, kind: "preference", content: "Ann prefers jasmine tea", metadata: {},
  valid_from: "2026-11-30T08:00:00+00:00", score: 0.03, semantic: null, keyword: 0.2, graph: 0.5, recency: 0.99,
  importance: 0.8 };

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
  s.on("agentmem_remember", 42);
  assert.equal(await client(s).memory.remember("x"), 42);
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

// ------------------------------------------------------------------ memory

test("scope defaults, overrides and scoped()", async () => {
  const s = fakeServer();
  s.on("agentmem_remember", 1);
  const db = client(s, { userId: "u1", agentId: "a1" });
  await db.memory.remember("fact one");
  assert.deepEqual(s.last(), { user_id: "u1", agent_id: "a1", content: "fact one" });
  await db.memory.remember("fact two", { userId: "u2", sessionId: "s9", kind: "event", importance: 0.9 });
  assert.deepEqual(s.last(), { user_id: "u2", agent_id: "a1", session_id: "s9", content: "fact two", kind: "event", importance: 0.9 });
  const v = db.memory.scoped({ sessionId: "s1" });
  await v.scoped({ userId: "u3" }).remember("fact three");
  assert.deepEqual(s.last(), { user_id: "u3", agent_id: "a1", session_id: "s1", content: "fact three" });
  assert.equal(db.memory.scope.sessionId, undefined);
});

test("tenant-only functions", async () => {
  const s = fakeServer();
  s.on("agentmem_link", 5);
  s.on("agentmem_entity", 6);
  const db = client(s, { tenantId: "t1", userId: "u1" });
  assert.equal(await db.memory.link("Ann", "works_at", "Acme", { weight: 0.5, dstKind: "org" }), 5);
  assert.deepEqual(s.last(), { tenant_id: "t1", src: "Ann", relation: "works_at", dst: "Acme", weight: 0.5, dst_kind: "org" });
  await db.memory.entity("Ann Lee", { kind: "person", aliases: ["Ann", "A. Lee"] });
  assert.deepEqual(s.last(), { tenant_id: "t1", name: "Ann Lee", kind: "person", aliases: ["Ann", "A. Lee"] });
});

test("recall / context / embedding / dates", async () => {
  const s = fakeServer();
  s.on("agentmem_recall", [RECALL_ROW]);
  s.on("agentmem_context", null);
  const db = client(s);
  const hits = await db.memory.recall("tea", { k: 3, kinds: ["preference"], filters: { min_importance: 0.2 }, readOnly: true });
  assert.equal(hits[0].content, "Ann prefers jasmine tea");
  assert.equal(hits[0].graph, 0.5);
  assert.deepEqual(s.last(), { query: "tea", k: 3, filters: { min_importance: 0.2, kinds: ["preference"] }, read_only: true });
  await db.memory.recall(undefined, { queryEmbedding: [0.5, 1, -2.25] });
  assert.deepEqual(s.last(), { query_embedding: "[0.5,1,-2.25]" });
  assert.equal(await db.memory.context("tea", { asOf: new Date("2026-01-01T00:00:00Z"), tokenBudget: 100 }), "");
  assert.deepEqual(s.last(), { query: "tea", token_budget: 100, as_of: "2026-01-01T00:00:00.000Z" });
});

test("ingest / enqueue / update / forget / history / queue", async () => {
  const s = fakeServer();
  s.on("agentmem_ingest", [{ action: "add", memory_id: null, previous_id: null, kind: "fact", content: "c", importance: 0.5, reason: "r" }]);
  s.on("agentmem_enqueue", 11);
  s.on("agentmem_update", 12);
  s.on("agentmem_forget", true);
  s.on("agentmem_history", [{ version: 1, memory_id: 7 }]);
  s.on("agentmem_queue_stats", [{ status: "done", items: 3 }, { status: "pending", items: 2 }]);
  s.on("agentmem_process_queue", [{ queue_id: 1, status: "done", actions: 2, error: null }]);
  s.on("agentmem_enqueue_from_traces", 2);
  const db = client(s);
  const msgs = [{ role: "user", content: "I moved to Rome" }];
  assert.equal((await db.memory.ingest(undefined, { messages: msgs, dryRun: true }))[0].action, "add");
  assert.deepEqual(s.last(), { messages: msgs, dry_run: true });
  assert.equal(await db.memory.enqueue("text", { instructions: "only travel" }), 11);
  assert.deepEqual(s.last(), { input: "text", instructions: "only travel" });
  assert.equal(await db.memory.update(7, "new", { importance: 0.9 }), 12);
  assert.deepEqual(s.last(), { id: 7, content: "new", importance: 0.9 });
  assert.equal(await db.memory.forget(7), true);
  assert.deepEqual(s.last(), { id: 7 });
  await db.memory.forget(7, { hard: true });
  assert.deepEqual(s.last(), { id: 7, hard: true });
  assert.equal((await db.memory.history(7))[0].memory_id, 7);
  const st = await db.memory.queueStats();
  assert.deepEqual([st.pending, st.done, st.failed, st.total], [2, 3, 0, 5]);
  assert.equal((await db.memory.processQueue({ maxItems: 5 }))[0].actions, 2);
  assert.deepEqual(s.last(), { max_items: 5 });
  assert.equal(await db.memory.enqueueFromTraces({ idle: 300, lookback: "1 day" }), 2);
  assert.deepEqual(s.last(), { idle: "300 seconds", lookback: "1 day" });
  await assert.rejects(db.memory.enqueue(), TypeError);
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

// ------------------------------------------------------------------ documents

const HTML = `<!DOCTYPE html><html><head><title>Team  Handbook</title><style>p{color:red}</style>
<script>var x = "<p>not text</p>";</script></head>
<body><h1>Welcome</h1><p>Ada leads the <b>Apollo</b> project.</p>
<p>Meetings are on&nbsp;Tuesdays &amp; Thursdays &#8212; ok.</p><ul><li>one</li><li>two</li></ul></body></html>`;

test("htmlToText", () => {
  const { text, title } = htmlToText(HTML);
  assert.equal(title, "Team Handbook");
  assert.ok(!text.includes("var x") && !text.includes("color:red"));
  assert.ok(text.includes("# Welcome"));
  assert.ok(text.includes("Ada leads the Apollo project."));
  assert.ok(text.includes("Meetings are on Tuesdays & Thursdays — ok."), text);
  assert.ok(text.includes("- one\n- two"), text);
});

const pars = (n) => Array.from({ length: n }, (_, i) => `Paragraph ${i}. ` + "word ".repeat(30).trim());

test("splitText bounds, coverage and overlap", () => {
  const ps = pars(40);
  const chunks = splitText(ps.join("\n\n"), 1000, 200);
  assert.ok(chunks.length > 1);
  assert.ok(chunks.every((c) => c.length <= 1000));
  const joined = chunks.join("\n\n");
  for (const p of ps) assert.ok(joined.includes(p));
  for (let i = 1; i < chunks.length; i++) {
    assert.equal(chunks[i].split("\n\n")[0], chunks[i - 1].split("\n\n").at(-1));
  }
  const long = Array.from({ length: 200 }, (_, i) => `Sentence number ${i} is here.`).join(" ");
  const lc = splitText(long, 300, 0);
  assert.ok(lc.every((c) => c.length <= 300 && c.endsWith(".")));
  assert.deepEqual(splitText("just one line"), ["just one line"]);
  assert.throws(() => splitText("x", 10), RangeError);
});

test("addDocument(text) enqueues chunks with provenance", async () => {
  const s = fakeServer();
  let n = 100;
  s.on("agentmem_enqueue", () => json(n++));
  const db = client(s, { userId: "u1" });
  const res = await db.memory.addDocument({ text: "# Handbook\n\n" + pars(30).join("\n\n"), chunkChars: 1200,
    instructions: "team facts", metadata: { team: "apollo" } });
  const calls = s.calls("agentmem_enqueue");
  assert.equal(res.chunks, calls.length);
  assert.ok(res.chunks > 1);
  assert.deepEqual(res.queueIds, calls.map((_, i) => 100 + i));
  assert.equal(res.title, "Handbook");
  assert.match(res.document, /^sha1:[0-9a-f]{16}$/);
  assert.equal(calls[0].user_id, "u1");
  assert.equal(calls[0].instructions, "team facts");
  assert.ok(calls[0].input.startsWith("Document: Handbook\n\n"));
  assert.deepEqual(calls[0].source, { team: "apollo", document: res.document, chunk: 0, chunks: calls.length, title: "Handbook" });
});

test("addDocument(url) sends no API key and strips HTML; rejects PDF", async () => {
  const s = fakeServer();
  s.on("agentmem_enqueue", 1);
  s.on("__other__", (url) => url.endsWith(".pdf")
    ? new Response("%PDF-1.7", { headers: { "content-type": "application/pdf" } })
    : new Response(HTML, { headers: { "content-type": "text/html; charset=utf-8" } }));
  const db = client(s);
  const res = await db.memory.addDocument({ url: "https://docs.example/handbook.html" });
  const fetchReq = s.requests.find((r) => r.url.startsWith("https://docs.example"));
  assert.equal(fetchReq.headers.authorization, undefined);
  assert.equal(res.title, "Team Handbook");
  assert.equal(s.calls("agentmem_enqueue")[0].source.url, "https://docs.example/handbook.html");
  await assert.rejects(db.memory.addDocument({ url: "https://docs.example/x.pdf" }), UnsupportedDocument);
});

test("addDocument(path) and enqueue:false", async () => {
  const s = fakeServer();
  s.on("agentmem_ingest", [{ action: "add", memory_id: 1, previous_id: null, kind: "fact", content: "c", importance: 0.5, reason: "r" }]);
  const dir = await mkdtemp(join(tmpdir(), "alohadb-"));
  const p = join(dir, "notes.md");
  await writeFile(p, "Para one.\n\nPara two.");
  const db = client(s);
  const res = await db.memory.addDocument({ path: p, enqueue: false });
  assert.equal(res.title, "notes.md");
  assert.equal(res.document, p);
  assert.equal(res.actions.length, 1);
  assert.equal(s.calls("agentmem_ingest")[0].input, "Document: notes.md\n\nPara one.\n\nPara two.");
  const pdf = join(dir, "x.pdf");
  await writeFile(pdf, "%PDF-1.4 ...");
  await assert.rejects(db.memory.addDocument({ path: pdf }), UnsupportedDocument);
  await assert.rejects(db.memory.addDocument({}), TypeError);
  await assert.rejects(db.memory.addDocument({ text: "x", url: "http://y" }), TypeError);
});
