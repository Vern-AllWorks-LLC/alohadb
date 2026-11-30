"""Integration tests against a live AlohaDB server.

Skipped unless ALOHADB_TEST_URL and ALOHADB_TEST_KEY are set.  The key's
role should be tenant-bound (agentmem_grant(role, tenant)).  Optional:

  ALOHADB_TEST_OTHER_KEY  key of a role bound to a different tenant (isolation tests)
  ALOHADB_TEST_INGEST=1   an extractor is configured (agentmem_configure(extractor => ...)),
                          so ingest / queue processing can run without an LLM
  ALOHADB_TEST_GRAPH      a pg_graph graph with vertex label Person(name) and edge
                          label KNOWS that the key may read and write
  ALOHADB_TEST_TRACES=1   agenttrace is in pg_restapi.rpc_schemas, the role has
                          agenttrace_grant_reader, and at least one trace exists
"""

import os
import sys
import uuid

import pytest

from alohadb import (AlohaDB, AsyncAlohaDB, AuthenticationError, BadRequest, NotFound, PermissionDenied)

URL = os.environ.get("ALOHADB_TEST_URL")
KEY = os.environ.get("ALOHADB_TEST_KEY")
OTHER = os.environ.get("ALOHADB_TEST_OTHER_KEY")
INGEST = os.environ.get("ALOHADB_TEST_INGEST") == "1"
GRAPH = os.environ.get("ALOHADB_TEST_GRAPH")
TRACES = os.environ.get("ALOHADB_TEST_TRACES") == "1"

pytestmark = [pytest.mark.integration,
              pytest.mark.skipif(not (URL and KEY), reason="ALOHADB_TEST_URL / ALOHADB_TEST_KEY not set")]


@pytest.fixture
def user() -> str:
    return "it-" + uuid.uuid4().hex[:10]


@pytest.fixture
def db(user):
    with AlohaDB(URL, KEY, user_id=user, agent_id="pytest") as c:
        yield c


def test_functions_listing(db):
    names = {f["name"] for f in db.functions()}
    assert {"agentmem_recall", "agentmem_remember", "agentmem_enqueue", "graph_cypher"} <= names


def test_memory_roundtrip(db, user):
    m = db.memory
    mid = m.remember(f"{user} prefers jasmine tea", kind="preference", entities=[user], importance=0.8,
                     metadata={"src": "pytest"})
    assert isinstance(mid, int)
    assert m.remember(f"{user} prefers jasmine tea", kind="preference") == mid      # deduplicated
    hits = m.recall("jasmine tea", k=5)
    assert hits and hits[0].id == mid and hits[0].kind == "preference"
    assert hits[0].keyword and hits[0].score > 0 and hits[0].metadata == {"src": "pytest"}
    assert "jasmine" in m.context("tea", token_budget=200)
    assert m.recall("jasmine", user_id="someone-else-" + user) == []

    new = m.update(mid, f"{user} prefers oolong tea")
    hist = m.history(new)
    assert [h.memory_id for h in hist] == [mid, new]
    assert hist[0].superseded_by == new and hist[1].is_current
    assert m.forget(new) is True
    assert m.forget(new) is False
    assert m.recall("oolong") == []
    assert m.recall("oolong", as_of=hist[1].valid_from)[0].id == new        # time travel


def test_scoped_view(db, user):
    s = db.memory.scoped(session_id="sess-1")
    mid = s.remember(f"{user} is debugging the parser")
    assert s.recall("parser")[0].id == mid
    assert db.memory.scoped(session_id="sess-2").recall("parser") == []


def test_entities_and_relations(db, user):
    m = db.memory
    eid = m.entity(f"{user} Lee", kind="person", aliases=[user])
    assert isinstance(eid, int)
    rid = m.link(f"{user} Lee", "works_at", f"Acme-{user}", weight=0.9, dst_kind="org")
    assert isinstance(rid, int)
    assert m.unlink(f"{user} Lee", "works_at", f"Acme-{user}") == 1


def test_errors(db, user):
    with pytest.raises(AuthenticationError):
        AlohaDB(URL, "ak_" + "0" * 64).memory.recall("x")
    with pytest.raises(NotFound):
        db.rpc("no_such_function_xyz")
    with pytest.raises(BadRequest) as ei:
        db.rpc("agentmem_recall", k="many")
    assert ei.value.sqlstate == "22P02"
    with pytest.raises(BadRequest):
        db.rpc("agentmem_history")                               # missing required argument
    with pytest.raises(BadRequest) as ei:
        db.memory.remember("   ")
    assert ei.value.sqlstate == "P0001"


@pytest.mark.skipif(not OTHER, reason="ALOHADB_TEST_OTHER_KEY not set")
def test_tenant_isolation(db, user):
    mid = db.memory.remember(f"{user} secret plan")
    with AlohaDB(URL, OTHER, user_id=user) as other:
        assert other.memory.recall("secret plan") == []
        assert other.memory.history(mid) == []
        assert other.memory.forget(mid) is False
    tenant_err = None
    try:
        db.memory.remember("sneaky", tenant_id="definitely-not-mine")
    except PermissionDenied as e:
        tenant_err = e
    assert tenant_err is not None and tenant_err.sqlstate == "42501"


@pytest.mark.skipif(not INGEST, reason="ALOHADB_TEST_INGEST not set")
def test_ingest_and_queue(db, user):
    m = db.memory
    acts = m.ingest(f"{user} bought a red bicycle", dry_run=True)
    assert acts and acts[0].action == "add"
    qid = m.enqueue(messages=[{"role": "user", "content": f"{user} learned to sail"}])
    assert isinstance(qid, int)
    assert m.queue_stats().pending >= 1
    done = m.process_queue(max_items=50)
    assert any(p.queue_id == qid and p.status == "done" for p in done)
    assert any("sail" in h.content for h in m.recall("sail"))


@pytest.mark.skipif(not INGEST, reason="ALOHADB_TEST_INGEST not set")
def test_add_document_end_to_end(db, user):
    m = db.memory
    html = (f"<html><head><title>{user} handbook</title></head><body>"
            + "".join(f"<p>Rule {i}: {user} team members water the plant number {i} on day {i}.</p>"
                      for i in range(40)) + "</body></html>")
    res = m.add_document(html, chunk_chars=600, instructions="team rules")
    assert res.title == f"{user} handbook" and res.chunks > 1 and len(res.queue_ids) == res.chunks
    m.process_queue(max_items=100)
    mine = [h for h in m.recall(k=200) if h.content.startswith(f"Document: {user} handbook")]
    assert len(mine) == res.chunks           # the test extractor makes one memory per chunk
    assert m.recall("plant", k=3)
    res2 = m.add_document(f"{user} keeps the spare key under the blue pot.", enqueue=False, title="note")
    assert res2.actions and res2.actions[0].action in ("add", "duplicate")


@pytest.mark.skipif(not GRAPH, reason="ALOHADB_TEST_GRAPH not set")
def test_graph(db, user):
    out = db.graph.cypher_exec(GRAPH, "CREATE (a:Person {name: $a})-[:KNOWS]->(b:Person {name: $b})",
                               {"a": f"{user}-a", "b": f"{user}-b"})
    assert out[0]["nodes_created"] == 2
    rows = db.graph.cypher(GRAPH, "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.name = $a RETURN b.name AS b",
                           {"a": f"{user}-a"})
    assert rows == [{"b": f"{user}-b"}]


@pytest.mark.skipif(not TRACES, reason="ALOHADB_TEST_TRACES not set")
def test_traces(db):
    recent = db.traces.between("2000-01-01", "2100-01-01")
    assert recent and "trace_id" in recent[0]
    tree = db.traces.tree(recent[0]["trace_id"])
    assert tree and tree[0]["depth"] == 0
    assert isinstance(db.traces.rollup("1 day", "2000-01-01", "2100-01-01"), list)


async def test_async_client(user):
    async with AsyncAlohaDB(URL, KEY, user_id=user) as db:
        mid = await db.memory.remember(f"{user} drinks espresso")
        hits = await db.memory.recall("espresso")
        assert hits[0].id == mid
        assert await db.memory.forget(mid, hard=True) is True


# ------------------------------------------------------------------ MCP server

mcp_ok = True
try:
    from importlib.metadata import version
    mcp_ok = int(version("mcp").split(".")[0]) >= 2
except Exception:
    mcp_ok = False


@pytest.mark.skipif(not mcp_ok, reason="MCP Python SDK 2.x not installed")
async def test_mcp_in_process(user):
    from mcp import Client

    from alohadb.mcp_server import create_server
    srv = create_server(AsyncAlohaDB(URL, KEY, user_id=user, agent_id="mcp-test"), default_graph=GRAPH)
    async with Client(srv) as c:
        r = await c.call_tool("remember", {"content": f"{user} is allergic to peanuts", "kind": "fact",
                                           "importance": 0.9})
        assert not r.is_error
        mid = r.structured_content["result"]["id"]
        r = await c.call_tool("recall", {"query": "peanuts"})
        assert r.structured_content["result"][0]["id"] == mid
        r = await c.call_tool("get_context", {"query": "what can I eat"})
        assert not r.is_error
        r = await c.call_tool("update_memory", {"memory_id": mid, "content": f"{user} is allergic to cashews"})
        new = r.structured_content["result"]["id"]
        r = await c.call_tool("memory_history", {"memory_id": new})
        assert [v["memory_id"] for v in r.structured_content["result"]] == [mid, new]
        r = await c.call_tool("link_entities", {"source": user, "relation": "allergic_to", "target": "cashews"})
        assert not r.is_error
        r = await c.call_tool("ingest_conversation", {"messages": [
            {"role": "user", "content": f"{user} plans a trip to Kyoto"}, {"role": "assistant", "content": "Fun!"}]})
        assert r.structured_content["queued"] is True
        if INGEST:
            r = await c.call_tool("ingest_conversation", {"now": True, "messages": [
                {"role": "user", "content": f"{user} adopted a cat"}]})
            assert r.structured_content["actions"]
        r = await c.call_tool("add_document", {"text": f"{user} office is on floor 3.", "title": "office"})
        assert r.structured_content["chunks"] == 1
        r = await c.call_tool("forget", {"memory_id": new})
        assert r.structured_content["result"] == {"forgotten": True}
        r = await c.call_tool("forget", {"memory_id": 2 ** 40})
        assert r.structured_content["result"] == {"forgotten": False}
        if GRAPH:
            r = await c.call_tool("graph_query", {"query": "MATCH (p:Person) RETURN count(p) AS n"})
            assert not r.is_error and r.structured_content["result"][0]["n"] >= 0
            r = await c.call_tool("graph_query", {"query": "CREATE (p:Person {name: 'nope'})"})
            assert r.is_error                                        # read-only
        res = await c.read_resource("alohadb://memory/queue")
        assert "pending" in res.contents[0].text


@pytest.mark.skipif(not mcp_ok, reason="MCP Python SDK 2.x not installed")
async def test_mcp_stdio(user):
    from mcp import Client
    from mcp.client.stdio import StdioServerParameters

    env = {**os.environ, "ALOHADB_URL": URL, "ALOHADB_API_KEY": KEY, "ALOHADB_USER_ID": user,
           "ALOHADB_AGENT_ID": "mcp-stdio"}
    params = StdioServerParameters(command=sys.executable, args=["-m", "alohadb.mcp_server"], env=env)
    async with Client(params) as c:
        names = {t.name for t in (await c.list_tools()).tools}
        assert "remember" in names and "graph_query" in names
        r = await c.call_tool("remember", {"content": f"{user} uses vim"})
        assert not r.is_error
        r = await c.call_tool("recall", {"query": "vim"})
        assert r.structured_content["result"][0]["content"] == f"{user} uses vim"
