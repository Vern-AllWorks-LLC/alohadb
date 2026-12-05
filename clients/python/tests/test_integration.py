"""Integration tests against a live AlohaDB server.

Skipped unless ALOHADB_TEST_URL and ALOHADB_TEST_KEY are set.  Optional:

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
    assert {"graph_cypher", "graph_cypher_exec"} <= names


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
