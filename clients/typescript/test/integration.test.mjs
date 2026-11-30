// Integration tests against a live server; skipped unless ALOHADB_TEST_URL and
// ALOHADB_TEST_KEY are set.  Optional: ALOHADB_TEST_OTHER_KEY, ALOHADB_TEST_INGEST=1,
// ALOHADB_TEST_GRAPH, ALOHADB_TEST_TRACES=1 (see clients/python/tests/test_integration.py).
import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import { AlohaDB, AuthenticationError, BadRequest, NotFound, PermissionDenied } from "../dist/index.js";

const URL_ = process.env.ALOHADB_TEST_URL;
const KEY = process.env.ALOHADB_TEST_KEY;
const OTHER = process.env.ALOHADB_TEST_OTHER_KEY;
const INGEST = process.env.ALOHADB_TEST_INGEST === "1";
const GRAPH = process.env.ALOHADB_TEST_GRAPH;
const TRACES = process.env.ALOHADB_TEST_TRACES === "1";
const skip = !(URL_ && KEY) && "ALOHADB_TEST_URL / ALOHADB_TEST_KEY not set";

const newUser = () => "ts-" + randomUUID().slice(0, 10);
const connect = (userId) => new AlohaDB({ baseUrl: URL_, apiKey: KEY, userId, agentId: "node-test" });

test("functions listing", { skip }, async () => {
  const names = new Set((await connect().functions()).map((f) => f.name));
  for (const n of ["agentmem_recall", "agentmem_remember", "agentmem_enqueue", "graph_cypher"]) assert.ok(names.has(n), n);
});

test("memory roundtrip", { skip }, async () => {
  const user = newUser();
  const m = connect(user).memory;
  const id = await m.remember(`${user} prefers jasmine tea`, { kind: "preference", entities: [user], importance: 0.8 });
  assert.equal(typeof id, "number");
  assert.equal(await m.remember(`${user} prefers jasmine tea`, { kind: "preference" }), id);
  const hits = await m.recall("jasmine tea", { k: 5 });
  assert.equal(hits[0].id, id);
  assert.ok(hits[0].keyword > 0 && hits[0].score > 0);
  assert.match(await m.context("tea", { tokenBudget: 200 }), /jasmine/);
  const newId = await m.update(id, `${user} prefers oolong tea`);
  const hist = await m.history(newId);
  assert.deepEqual(hist.map((h) => h.memory_id), [id, newId]);
  assert.equal(await m.forget(newId), true);
  assert.equal(await m.forget(newId), false);
  assert.deepEqual(await m.recall("oolong"), []);
  assert.equal((await m.recall("oolong", { asOf: hist[1].valid_from }))[0].id, newId);
  const s = m.scoped({ sessionId: "sess-1" });
  const sid = await s.remember(`${user} is debugging the parser`);
  assert.equal((await s.recall("parser"))[0].id, sid);
  assert.deepEqual(await m.scoped({ sessionId: "sess-2" }).recall("parser"), []);
  assert.equal(typeof (await m.link(`${user} Lee`, "works_at", `Acme-${user}`, { weight: 0.9 })), "number");
  assert.equal(await m.unlink(`${user} Lee`, "works_at", `Acme-${user}`), 1);
});

test("errors", { skip }, async () => {
  const db = connect(newUser());
  await assert.rejects(new AlohaDB({ baseUrl: URL_, apiKey: "ak_" + "0".repeat(64) }).memory.recall("x"), AuthenticationError);
  await assert.rejects(db.rpc("no_such_function_xyz"), NotFound);
  await assert.rejects(db.rpc("agentmem_recall", { k: "many" }), (e) => e instanceof BadRequest && e.sqlstate === "22P02");
  await assert.rejects(db.rpc("agentmem_history"), BadRequest);
  await assert.rejects(db.memory.remember("   "), (e) => e instanceof BadRequest && e.sqlstate === "P0001");
  await assert.rejects(db.memory.remember("sneaky", { tenantId: "definitely-not-mine" }),
    (e) => e instanceof PermissionDenied && e.sqlstate === "42501");
});

test("tenant isolation", { skip: skip || (!OTHER && "ALOHADB_TEST_OTHER_KEY not set") }, async () => {
  const user = newUser();
  const id = await connect(user).memory.remember(`${user} secret plan`);
  const other = new AlohaDB({ baseUrl: URL_, apiKey: OTHER, userId: user });
  assert.deepEqual(await other.memory.recall("secret plan"), []);
  assert.deepEqual(await other.memory.history(id), []);
  assert.equal(await other.memory.forget(id), false);
});

test("ingest, queue and documents", { skip: skip || (!INGEST && "ALOHADB_TEST_INGEST not set") }, async () => {
  const user = newUser();
  const m = connect(user).memory;
  const acts = await m.ingest(`${user} bought a red bicycle`, { dryRun: true });
  assert.equal(acts[0].action, "add");
  const qid = await m.enqueue(undefined, { messages: [{ role: "user", content: `${user} learned to sail` }] });
  assert.ok((await m.queueStats()).pending >= 1);
  const html = `<html><head><title>${user} handbook</title></head><body>` +
    Array.from({ length: 40 }, (_, i) => `<p>Rule ${i}: ${user} team members water plant number ${i}.</p>`).join("") +
    "</body></html>";
  const res = await m.addDocument({ text: html, chunkChars: 600 });
  assert.equal(res.title, `${user} handbook`);
  assert.equal(res.queueIds.length, res.chunks);
  const done = await m.processQueue({ maxItems: 100 });
  assert.ok(done.some((p) => p.queue_id === qid && p.status === "done"));
  assert.ok((await m.recall("sail")).some((h) => h.content.includes("sail")));
  const mine = (await m.recall(undefined, { k: 200 })).filter((h) => h.content.startsWith(`Document: ${user} handbook`));
  assert.equal(mine.length, res.chunks);
});

test("graph", { skip: skip || (!GRAPH && "ALOHADB_TEST_GRAPH not set") }, async () => {
  const user = newUser();
  const db = connect(user);
  const out = await db.graph.cypherExec(GRAPH, "CREATE (a:Person {name: $a})-[:KNOWS]->(b:Person {name: $b})",
    { a: `${user}-a`, b: `${user}-b` });
  assert.equal(out[0].nodes_created, 2);
  const rows = await db.graph.cypher(GRAPH, "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.name = $a RETURN b.name AS b",
    { a: `${user}-a` });
  assert.deepEqual(rows, [{ b: `${user}-b` }]);
});

test("traces", { skip: skip || (!TRACES && "ALOHADB_TEST_TRACES not set") }, async () => {
  const db = connect();
  const all = await db.traces.between("2000-01-01", "2100-01-01");
  assert.ok(all.length && all[0].trace_id);
  const tree = await db.traces.tree(all[0].trace_id);
  assert.equal(tree[0].depth, 0);
  assert.ok(Array.isArray(await db.traces.rollup("1 day", "2000-01-01", "2100-01-01")));
});
