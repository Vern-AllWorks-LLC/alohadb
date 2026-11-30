"""MCP server tools against a mocked AlohaDB (in-process MCP client)."""

import json

import httpx
import pytest

pytest.importorskip("mcp")
from importlib.metadata import version  # noqa: E402

if int(version("mcp").split(".")[0]) < 2:
    pytest.skip("needs the MCP Python SDK 2.x", allow_module_level=True)

from mcp import Client  # noqa: E402

from alohadb import AsyncAlohaDB  # noqa: E402
from alohadb.mcp_server import create_server  # noqa: E402

EXPECTED_TOOLS = {"remember", "recall", "get_context", "ingest_conversation", "forget", "update_memory",
                  "memory_history", "link_entities", "add_document", "graph_query"}


@pytest.fixture
def mcp_server(server):
    db = AsyncAlohaDB("http://db.test", "ak_x", transport=httpx.MockTransport(server), user_id="u1",
                      agent_id="claude", backoff=0)
    return create_server(db, default_graph="g")


async def test_tool_list(mcp_server):
    async with Client(mcp_server) as c:
        tools = {t.name: t for t in (await c.list_tools()).tools}
        assert set(tools) == EXPECTED_TOOLS
        for t in tools.values():
            assert t.description and len(t.description) > 40
        assert tools["recall"].annotations.read_only_hint is True
        assert tools["forget"].annotations.destructive_hint is True
        assert tools["remember"].input_schema["required"] == ["content"]
        assert "graph" not in tools["graph_query"].input_schema.get("required", [])
        prompts = (await c.list_prompts()).prompts
        assert [p.name for p in prompts] == ["answer_with_memory"]
        res = (await c.list_resources()).resources
        assert [str(r.uri) for r in res] == ["alohadb://memory/queue"]


async def test_remember_and_recall_use_scope(mcp_server, server):
    server.on("agentmem_remember", 41)
    server.on("agentmem_recall", [{"id": 41, "kind": "fact", "content": "Sam likes tea", "metadata": {},
                                   "valid_from": "2026-11-30T08:00:00+00:00", "score": 0.03, "semantic": None,
                                   "keyword": 0.2, "graph": None, "recency": 1.0, "importance": 0.5}])
    async with Client(mcp_server) as c:
        r = await c.call_tool("remember", {"content": "Sam likes tea", "entities": ["Sam"]})
        assert not r.is_error and r.structured_content == {"result": {"id": 41}}
        assert server.calls("agentmem_remember")[0] == {"user_id": "u1", "agent_id": "claude",
                                                        "content": "Sam likes tea", "kind": "fact",
                                                        "importance": 0.5, "entities": ["Sam"]}
        r = await c.call_tool("recall", {"query": "tea", "kinds": ["fact"]})
        hit = r.structured_content["result"][0]
        assert hit["content"] == "Sam likes tea" and hit["keyword"] == 0.2
        assert server.calls("agentmem_recall")[0]["filters"] == {"kinds": ["fact"]}


async def test_ingest_queue_and_now(mcp_server, server):
    server.on("agentmem_enqueue", 5)
    server.on("agentmem_ingest", [{"action": "add", "memory_id": 9, "previous_id": None, "kind": "fact",
                                   "content": "Sam moved to Oslo", "importance": 0.5, "reason": "move"}])
    msgs = [{"role": "user", "content": "I moved to Oslo"}, {"role": "assistant", "content": "Nice!"}]
    async with Client(mcp_server) as c:
        r = await c.call_tool("ingest_conversation", {"messages": msgs})
        assert r.structured_content == {"queued": True, "queue_id": 5, "actions": []}
        assert server.calls("agentmem_enqueue")[0]["messages"] == msgs
        r = await c.call_tool("ingest_conversation", {"messages": msgs, "now": True})
        assert r.structured_content["queued"] is False
        assert r.structured_content["actions"][0]["content"] == "Sam moved to Oslo"


async def test_errors_become_tool_errors(mcp_server, server):
    server.on("agentmem_forget", {"error": 'role "x" is bound to tenant "t1"', "sqlstate": "42501"}, status=403)
    async with Client(mcp_server) as c:
        r = await c.call_tool("forget", {"memory_id": 3})
        assert r.is_error
        assert "bound to tenant" in r.content[0].text and "42501" in r.content[0].text
        r = await c.call_tool("add_document", {})
        assert r.is_error and "exactly one" in r.content[0].text


async def test_local_files_can_be_disabled(server, tmp_path):
    db = AsyncAlohaDB("http://db.test", "ak_x", transport=httpx.MockTransport(server))
    f = tmp_path / "secret.txt"
    f.write_text("top secret")
    async with Client(create_server(db, allow_files=False)) as c:
        r = await c.call_tool("add_document", {"path": str(f)})
        assert r.is_error and "disabled" in r.content[0].text
    assert server.requests == []


async def test_graph_query_default_graph(mcp_server, server):
    server.on("graph_cypher", [{"b": "y"}])
    async with Client(mcp_server) as c:
        r = await c.call_tool("graph_query", {"query": "MATCH (a)-->(b) RETURN b.name AS b", "params": {"x": 1}})
        assert r.structured_content == {"result": [{"b": "y"}]}
        assert server.calls("graph_cypher")[0] == {"graph": "g", "query": "MATCH (a)-->(b) RETURN b.name AS b",
                                                   "params": {"x": 1}}


async def test_link_and_unlink(mcp_server, server):
    server.on("agentmem_link", 77)
    server.on("agentmem_unlink", 1)
    async with Client(mcp_server) as c:
        r = await c.call_tool("link_entities", {"source": "Ann", "relation": "works_at", "target": "Acme"})
        assert r.structured_content == {"result": {"relation_id": 77}}
        r = await c.call_tool("link_entities", {"source": "Ann", "relation": "works_at", "target": "Acme",
                                                "end": True})
        assert r.structured_content == {"result": {"ended": 1}}


async def test_prompt_and_resource(mcp_server, server):
    server.on("agentmem_context", "- Sam likes tea (fact, 2026-11-30)")
    server.on("agentmem_queue_stats", [{"status": "pending", "items": 2, "oldest": None, "newest": None}])
    async with Client(mcp_server) as c:
        p = await c.get_prompt("answer_with_memory", {"question": "What should I drink?"})
        text = p.messages[0].content.text
        assert "Sam likes tea" in text and "What should I drink?" in text
        r = await c.read_resource("alohadb://memory/queue")
        assert json.loads(r.contents[0].text)["pending"] == 2
