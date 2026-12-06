"""Unit tests with a mocked transport (no server needed)."""

import json
import os
from datetime import datetime, timedelta, timezone

import httpx
import pytest

import alohadb
from alohadb import (AlohaDB, AlohaDBConnectionError, AuthenticationError, BadRequest, NotFound, PermissionDenied,
                     RetryableError, ServerError, otel_config)
from alohadb.types import parse_timestamp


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


async def test_async_retry_and_errors(adb, server):
    server.queue = [httpx.Response(503, json={"error": "lock timeout", "sqlstate": "55P03"})]
    server.on("f", 1)
    assert await adb.rpc("f") == 1
    server.on("g", {"error": "nope", "sqlstate": "42501"}, status=403)
    with pytest.raises(PermissionDenied):
        await adb.rpc("g")


def test_memory_needs_pro(db):
    with pytest.raises(AttributeError, match="needs AlohaDB Pro.*alohadb-pro"):
        db.memory
    with pytest.raises(AttributeError, match="needs AlohaDB Pro"):
        db.extract
    with pytest.raises(AttributeError, match="no attribute 'nothing'"):
        db.nothing
