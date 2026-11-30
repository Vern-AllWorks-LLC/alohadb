"""Unit tests with a mocked transport (no server needed)."""

import json
import os
from datetime import datetime, timedelta, timezone

import httpx
import pytest

import alohadb
from alohadb import (AlohaDB, AlohaDBConnectionError, AuthenticationError, BadRequest, NotFound, PermissionDenied,
                     RecallHit, RetryableError, ServerError, otel_config)
from alohadb.types import parse_timestamp

RECALL_ROW = {"id": 7, "kind": "preference", "content": "Ann prefers jasmine tea", "metadata": {"a": 1},
              "valid_from": "2026-11-30T08:14:39.4179+02:00", "score": 0.032, "semantic": None,
              "keyword": 0.2, "graph": 0.5, "recency": 0.99, "importance": 0.8}


# ------------------------------------------------------------------ transport


def test_rpc_request_shape(db, server):
    server.on("agentmem_context", "hello")
    assert db.rpc("agentmem_context", query="x", k=None) == "hello"
    req = server.requests[0]
    assert req.method == "POST"
    assert str(req.url) == "http://db.test:8432/rpc/agentmem_context"
    assert req.headers["authorization"] == "Bearer ak_test"
    assert req.headers["content-type"] == "application/json"
    assert req.headers["user-agent"].startswith("alohadb-python/")
    # generic rpc passes arguments as given (None -> null)
    assert server.args() == {"query": "x", "k": None}


def test_rpc_positional_name_allows_function_kwarg(db, server):
    server.on("pg_restapi_rpc", {"ok": True})
    assert db.rpc("pg_restapi_rpc", function_name="f", args={}) == {"ok": True}


def test_functions(db, server):
    listing = [{"schema": "public", "name": "agentmem_recall", "args": [], "returns": "record", "set": True,
                "description": None}]
    server.on("__list__", fn=lambda a: httpx.Response(200, json=listing))
    assert db.functions() == listing
    assert server.requests[0].method == "GET" and server.requests[0].url.path == "/rpc"


def test_invalid_function_name(db):
    with pytest.raises(ValueError):
        db.rpc("a/b")


def test_env_defaults(monkeypatch, server):
    monkeypatch.setenv("ALOHADB_URL", "http://env.test:1")
    monkeypatch.setenv("ALOHADB_API_KEY", "ak_env")
    c = AlohaDB(transport=httpx.MockTransport(server))
    server.on("f", 1)
    c.rpc("f")
    assert server.requests[0].headers["authorization"] == "Bearer ak_env"
    assert server.requests[0].url.host == "env.test"


def test_missing_url(monkeypatch):
    monkeypatch.delenv("ALOHADB_URL", raising=False)
    with pytest.raises(ValueError):
        AlohaDB()


def test_no_key_no_header(server):
    c = AlohaDB("http://db.test", api_key="", transport=httpx.MockTransport(server))
    server.on("f", 1)
    c.rpc("f")
    assert "authorization" not in server.requests[0].headers


# ------------------------------------------------------------------ errors


@pytest.mark.parametrize("status,cls,sqlstate", [
    (400, BadRequest, "P0001"), (401, AuthenticationError, None), (403, PermissionDenied, "42501"),
    (404, NotFound, "42883"), (500, ServerError, "XX000"), (502, ServerError, None),
])
def test_error_mapping(db, server, status, cls, sqlstate):
    body = {"error": "boom", "sqlstate": sqlstate, "detail": "the detail", "hint": "a hint"}
    server.on("f", body, status=status)
    with pytest.raises(cls) as ei:
        db.rpc("f")
    e = ei.value
    assert e.status == status and e.sqlstate == sqlstate and e.detail == "the detail" and e.hint == "a hint"
    assert e.function == "f" and e.message == "boom"
    assert "boom" in str(e) and "DETAIL: the detail" in str(e)
    assert isinstance(e, alohadb.APIError) and isinstance(e, alohadb.AlohaDBError)


def test_error_non_json_body(db, server):
    server.on("f", fn=lambda a: httpx.Response(500, text="proxy exploded"))
    with pytest.raises(ServerError, match="proxy exploded"):
        db.rpc("f")


def test_tenant_refusal(db, server):
    server.on("agentmem_remember", {"error": 'role "x" is bound to tenant "t1"', "sqlstate": "42501"},
              status=403)
    with pytest.raises(PermissionDenied) as ei:
        db.memory.remember("sneaky", tenant_id="t2")
    assert ei.value.sqlstate == "42501"


def test_503_is_retried(db, server):
    server.queue = [httpx.Response(503, json={"error": "deadlock detected", "sqlstate": "40P01"}),
                    httpx.Response(503, json={"error": "could not serialize", "sqlstate": "40001"})]
    server.on("agentmem_remember", 42)
    assert db.memory.remember("x") == 42
    assert len(server.requests) == 3


def test_503_retries_exhausted(db, server):
    server.on("f", {"error": "deadlock detected", "sqlstate": "40P01"}, status=503)
    with pytest.raises(RetryableError) as ei:
        db.rpc("f")
    assert ei.value.sqlstate == "40P01"
    assert len(server.requests) == 3   # 1 + retries=2


def test_400_not_retried(db, server):
    server.on("f", {"error": "bad", "sqlstate": "22P02"}, status=400)
    with pytest.raises(BadRequest):
        db.rpc("f")
    assert len(server.requests) == 1


def test_retry_after_header_is_capped(db):
    r = httpx.Response(503, headers={"Retry-After": "120"})
    assert db._delay(0, r) == db.max_backoff


def test_connection_error_retried_then_raised():
    n = {"calls": 0}

    def handler(request):
        n["calls"] += 1
        raise httpx.ConnectError("refused", request=request)

    c = AlohaDB("http://db.test", "k", transport=httpx.MockTransport(handler), backoff=0, retries=1)
    with pytest.raises(AlohaDBConnectionError):
        c.rpc("f")
    assert n["calls"] == 2


def test_read_timeout_not_retried():
    n = {"calls": 0}

    def handler(request):
        n["calls"] += 1
        raise httpx.ReadTimeout("slow", request=request)

    c = AlohaDB("http://db.test", "k", transport=httpx.MockTransport(handler), backoff=0, retries=3)
    with pytest.raises(AlohaDBConnectionError):
        c.rpc("f")
    assert n["calls"] == 1   # the request may have run: do not repeat it


# ------------------------------------------------------------------ memory


def test_scope_defaults_and_overrides(server):
    c = AlohaDB("http://db.test", "k", transport=httpx.MockTransport(server), user_id="u1", agent_id="a1")
    server.on("agentmem_remember", 1)
    c.memory.remember("fact one")
    assert server.args() == {"user_id": "u1", "agent_id": "a1", "content": "fact one"}
    c.memory.remember("fact two", user_id="u2", session_id="s9", kind="event", importance=0.9)
    assert server.args() == {"user_id": "u2", "agent_id": "a1", "session_id": "s9", "content": "fact two",
                             "kind": "event", "importance": 0.9}
    s = c.memory.scoped(session_id="s1")
    assert s.scope.user_id == "u1" and s.scope.session_id == "s1"
    s.scoped(user_id="u3").remember("fact three")
    assert server.args() == {"user_id": "u3", "agent_id": "a1", "session_id": "s1", "content": "fact three"}
    # the original view is unchanged
    assert c.memory.scope.session_id is None


def test_tenant_only_functions_take_tenant_scope(server):
    c = AlohaDB("http://db.test", "k", transport=httpx.MockTransport(server), tenant_id="t1", user_id="u1")
    server.on("agentmem_link", 5)
    server.on("agentmem_entity", 6)
    server.on("agentmem_unlink", 1)
    assert c.memory.link("Ann", "works_at", "Acme", weight=0.5) == 5
    assert server.args() == {"tenant_id": "t1", "src": "Ann", "relation": "works_at", "dst": "Acme",
                             "weight": 0.5}
    assert c.memory.entity("Ann Lee", kind="person", aliases=("Ann", "A. Lee")) == 6
    assert server.args() == {"tenant_id": "t1", "name": "Ann Lee", "kind": "person", "aliases": ["Ann", "A. Lee"]}
    c.memory.unlink("Ann", "works_at", "Acme")
    assert "user_id" not in server.args()


def test_recall_parsing(db, server):
    server.on("agentmem_recall", [RECALL_ROW])
    hits = db.memory.recall("tea", k=3, kinds=["preference"], filters={"min_importance": 0.2},
                            weights={"graph": 1.5}, read_only=True)
    assert server.args() == {"query": "tea", "k": 3, "filters": {"min_importance": 0.2, "kinds": ["preference"]},
                             "weights": {"graph": 1.5}, "read_only": True}
    h = hits[0]
    assert isinstance(h, RecallHit) and isinstance(h, alohadb.Memory)
    assert (h.id, h.kind, h.content, h.score, h.graph, h.importance) == (7, "preference", "Ann prefers jasmine tea",
                                                                         0.032, 0.5, 0.8)
    assert h.scores == {"semantic": None, "keyword": 0.2, "graph": 0.5, "recency": 0.99, "importance": 0.8}
    assert h.valid_from == datetime(2026, 11, 30, 8, 14, 39, 417900, tzinfo=timezone(timedelta(hours=2)))
    assert h.raw["metadata"] == {"a": 1}


def test_recall_embedding_is_vector_text(db, server):
    server.on("agentmem_recall", [])
    db.memory.recall(query_embedding=[0.5, 1, -2.25])
    assert server.args() == {"query_embedding": "[0.5,1.0,-2.25]"}


def test_context_and_as_of(db, server):
    server.on("agentmem_context", None)
    assert db.memory.context("tea", as_of=datetime(2026, 1, 1, tzinfo=timezone.utc)) == ""
    assert server.args() == {"query": "tea", "as_of": "2026-01-01T00:00:00+00:00"}


def test_ingest_enqueue_update_forget_history(db, server):
    server.on("agentmem_ingest", [{"action": "add", "memory_id": None, "previous_id": None, "kind": "fact",
                                   "content": "Ann lives in Rome", "importance": 0.6, "reason": "moved"}])
    server.on("agentmem_enqueue", 11)
    server.on("agentmem_update", 12)
    server.on("agentmem_forget", True)
    server.on("agentmem_history", [{"version": 1, "memory_id": 7, "kind": "fact", "content": "a", "metadata": {},
                                    "importance": 0.5, "valid_from": "2026-11-30T08:00:00+00:00",
                                    "valid_to": "2026-11-30T09:00:00+00:00", "superseded_by": 12,
                                    "forgotten_at": None, "is_current": False}])
    acts = db.memory.ingest(messages=[{"role": "user", "content": "I moved to Rome"}], dry_run=True)
    assert acts[0].action == "add" and acts[0].content == "Ann lives in Rome"
    assert server.args() == {"messages": [{"role": "user", "content": "I moved to Rome"}], "dry_run": True}
    assert db.memory.enqueue("text", instructions="only travel") == 11
    assert server.args() == {"input": "text", "instructions": "only travel"}
    assert db.memory.update(7, "new", importance=0.9) == 12
    assert server.args() == {"id": 7, "content": "new", "importance": 0.9}
    assert db.memory.forget(7) is True
    assert server.args() == {"id": 7}
    db.memory.forget(7, hard=True)
    assert server.args() == {"id": 7, "hard": True}
    h = db.memory.history(7)
    assert h[0].superseded_by == 12 and h[0].is_current is False and isinstance(h[0].valid_to, datetime)
    with pytest.raises(ValueError):
        db.memory.enqueue()


def test_queue_stats_and_process(db, server):
    server.on("agentmem_queue_stats", [{"status": "done", "items": 3, "oldest": None, "newest": None},
                                       {"status": "pending", "items": 2, "oldest": None, "newest": None}])
    server.on("agentmem_process_queue", [{"queue_id": 1, "status": "done", "actions": 2, "error": None}])
    st = db.memory.queue_stats()
    assert (st.pending, st.done, st.failed, st.total) == (2, 3, 0, 5)
    assert db.memory.process_queue(max_items=5)[0].actions == 2
    assert server.args() == {"max_items": 5}


def test_enqueue_from_traces_interval(db, server):
    server.on("agentmem_enqueue_from_traces", 2)
    assert db.memory.enqueue_from_traces(idle=timedelta(minutes=5), lookback="1 day") == 2
    assert server.args() == {"idle": "300.0 seconds", "lookback": "1 day"}


# ------------------------------------------------------------------ graph / traces


def test_graph(db, server):
    server.on("graph_cypher", [{"a": "x"}])
    server.on("graph_cypher_exec", [{"nodes_created": 1}])
    assert db.graph.cypher("g", "MATCH (a) RETURN a.name AS a", {"n": 1}) == [{"a": "x"}]
    assert server.args() == {"graph": "g", "query": "MATCH (a) RETURN a.name AS a", "params": {"n": 1}}
    assert db.graph.cypher_exec("g", "CREATE (:P)")[0]["nodes_created"] == 1
    assert server.args() == {"graph": "g", "query": "CREATE (:P)"}


def test_traces(db, server):
    server.on("agenttrace_tree", [{"ord": 1, "name": "root"}])
    server.on("agenttrace_traces_between", [{"trace_id": "t"}])
    server.on("agenttrace_rollup", [])
    server.on("agenttrace_estimate_cost", 0.0123)
    assert db.traces.tree("5b8efff798038103d269b633813fc60c")[0]["name"] == "root"
    assert server.args() == {"trace": "5b8efff798038103d269b633813fc60c"}
    db.traces.between("2026-01-01", "2026-02-01")
    assert server.args() == {"from_time": "2026-01-01", "to_time": "2026-02-01"}
    db.traces.rollup(timedelta(minutes=5), "2026-01-01", "2026-02-01")
    assert server.args()["bucket"] == "300.0 seconds"
    assert db.traces.estimate_cost("m", 10, 20) == pytest.approx(0.0123)
    assert len(db.traces.recent(5)) == 1


def test_otel_config():
    env = otel_config("http://db.test:4318/", "s3cret", service_name="agent")
    assert env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] == "http://db.test:4318/v1/traces"
    assert env["OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"] == "http/protobuf"
    assert env["OTEL_EXPORTER_OTLP_TRACES_HEADERS"] == "Authorization=Bearer%20s3cret"
    assert env["OTEL_SERVICE_NAME"] == "agent"
    j = otel_config("http://db.test:4318", protocol="http/json")
    assert j["OTEL_EXPORTER_OTLP_PROTOCOL"] == "http/json" and "OTEL_EXPORTER_OTLP_TRACES_HEADERS" not in j
    g = otel_config("https://db.test:4318", "t", protocol="grpc", grpc_port=4319)
    assert g["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] == "https://db.test:4319"
    assert "OTEL_EXPORTER_OTLP_TRACES_INSECURE" not in g
    assert otel_config("http://db.test", protocol="grpc")["OTEL_EXPORTER_OTLP_TRACES_INSECURE"] == "true"
    with pytest.raises(ValueError):
        otel_config("http://x", protocol="thrift")


def test_otel_config_apply(db, monkeypatch):
    monkeypatch.delenv("OTEL_SERVICE_NAME", raising=False)
    env = db.traces.otel_config("tok", service_name="svc-x", apply=True,
                                resource_attributes={"deployment.environment": "dev"})
    assert os.environ["OTEL_SERVICE_NAME"] == "svc-x"
    assert env["OTEL_RESOURCE_ATTRIBUTES"] == "deployment.environment=dev"
    assert env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] == "http://db.test:8432/v1/traces"
    monkeypatch.delenv("OTEL_SERVICE_NAME")
    for k in env:
        monkeypatch.delenv(k, raising=False)


def test_parse_timestamp():
    assert parse_timestamp("2026-11-30T08:08:09+02") == datetime(2026, 11, 30, 8, 8, 9,
                                                                 tzinfo=timezone(timedelta(hours=2)))
    assert parse_timestamp("2026-11-30T08:08:09.5Z").microsecond == 500000
    assert parse_timestamp("infinity") == "infinity"
    assert parse_timestamp(None) is None


def test_request_body_serializes_datetimes(db, server):
    server.on("agentmem_remember", 1)
    db.memory.remember("x", observed_at=datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc),
                       source={"conversation": "c1"}, entities=["Ann", {"name": "Acme", "kind": "org"}])
    assert server.args() == {"content": "x", "observed_at": "2026-05-01T12:00:00+00:00",
                             "source": {"conversation": "c1"}, "entities": ["Ann", {"name": "Acme", "kind": "org"}]}
    json.dumps(server.args())


# ------------------------------------------------------------------ async


async def test_async_client(adb, server):
    server.on("agentmem_recall", [RECALL_ROW])
    server.on("agentmem_remember", 3)
    server.on("graph_cypher", [{"n": 1}])
    view = adb.memory.scoped(user_id="u1")
    assert await view.remember("x") == 3
    assert server.args() == {"user_id": "u1", "content": "x"}
    hits = await view.recall("tea")
    assert hits[0].content == "Ann prefers jasmine tea"
    assert await adb.graph.cypher("g", "MATCH (n) RETURN 1 AS n") == [{"n": 1}]
    assert adb.traces.otel_config()["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"].endswith("/v1/traces")


async def test_async_retry_and_errors(adb, server):
    server.queue = [httpx.Response(503, json={"error": "lock timeout", "sqlstate": "55P03"})]
    server.on("f", 1)
    assert await adb.rpc("f") == 1
    server.on("g", {"error": "nope", "sqlstate": "42501"}, status=403)
    with pytest.raises(PermissionDenied):
        await adb.rpc("g")
