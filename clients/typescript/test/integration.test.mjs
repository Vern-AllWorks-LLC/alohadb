// Integration tests against a live server; skipped unless ALOHADB_TEST_URL and
// ALOHADB_TEST_KEY are set.  Optional: ALOHADB_TEST_GRAPH, ALOHADB_TEST_TRACES=1
// (see clients/python/tests/test_integration.py).  The memory tests are in
// @alohadb/pro.
import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

import { AlohaDB, AuthenticationError, NotFound } from "../dist/index.js";

const URL_ = process.env.ALOHADB_TEST_URL;
const KEY = process.env.ALOHADB_TEST_KEY;
const GRAPH = process.env.ALOHADB_TEST_GRAPH;
const TRACES = process.env.ALOHADB_TEST_TRACES === "1";
const skip = !(URL_ && KEY) && "ALOHADB_TEST_URL / ALOHADB_TEST_KEY not set";

const newUser = () => "ts-" + randomUUID().slice(0, 10);
const connect = (userId) => new AlohaDB({ baseUrl: URL_, apiKey: KEY, userId, agentId: "node-test" });

test("functions listing", { skip }, async () => {
  const names = new Set((await connect().functions()).map((f) => f.name));
  assert.ok(names.has("graph_cypher"), "graph_cypher");
});

test("errors", { skip }, async () => {
  await assert.rejects(new AlohaDB({ baseUrl: URL_, apiKey: "ak_" + "0".repeat(64) }).functions(), AuthenticationError);
  await assert.rejects(connect().rpc("no_such_function_xyz"), NotFound);
  assert.throws(() => connect().memory, /needs AlohaDB Pro/);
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
