"""Sync and async clients for the AlohaDB HTTP API (pg_restapi RPC)."""

from __future__ import annotations

import asyncio
import json
import os
import random
import time
from typing import Any, Dict, List, Mapping, Optional, Sequence, Union
from urllib.parse import quote

import httpx

from . import _calls as C
from ._version import __version__
from .errors import AlohaDBConnectionError, RetryableError, error_from_response
from .types import FunctionInfo, RollupBucket, Scope, TraceSpan, TraceSummary

__all__ = ["AlohaDB", "AsyncAlohaDB", "GraphAPI", "AsyncGraphAPI", "TracesAPI", "AsyncTracesAPI"]

PRO_HINT = ("{attr} needs AlohaDB Pro: install the alohadb-pro package and use "
            "alohadb_pro.AlohaDB / AsyncAlohaDB (agent memory and document extraction)")

DEFAULT_TIMEOUT = 30.0
DEFAULT_RETRIES = 3
_USER_AGENT = f"alohadb-python/{__version__}"

JSONValue = Any
Messages = Sequence[Mapping[str, Any]]


class _Base:
    """Configuration and response handling shared by both clients."""

    def __init__(self, base_url: Optional[str], api_key: Optional[str], *, timeout: float, retries: int,
                 backoff: float, max_backoff: float, headers: Optional[Mapping[str, str]],
                 tenant_id: Optional[str], user_id: Optional[str], agent_id: Optional[str],
                 session_id: Optional[str]) -> None:
        base_url = base_url or os.environ.get("ALOHADB_URL")
        if not base_url:
            raise ValueError("base_url is required (or set ALOHADB_URL), e.g. http://db-host:8432")
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key if api_key is not None else os.environ.get("ALOHADB_API_KEY")
        self.timeout = timeout
        self.retries = max(0, int(retries))
        self.backoff = backoff
        self.max_backoff = max_backoff
        self.scope = Scope(tenant_id=tenant_id, user_id=user_id, agent_id=agent_id, session_id=session_id)
        self._headers: Dict[str, str] = {"User-Agent": _USER_AGENT, "Accept": "application/json"}
        if self.api_key:
            self._headers["Authorization"] = f"Bearer {self.api_key}"
        self._headers.update(headers or {})

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.base_url!r})"

    def __getattr__(self, name: str) -> Any:
        # only reached for missing attributes: the AlohaDB Pro subclasses set these
        if name in ("memory", "extract"):
            raise AttributeError(PRO_HINT.format(attr=f"{type(self).__name__}.{name}"))
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")

    def _rpc_url(self, function: str) -> str:
        if not function or "/" in function:
            raise ValueError(f"invalid function name {function!r}")
        return f"{self.base_url}/rpc/{quote(function, safe='._')}"

    @staticmethod
    def _decode(response: httpx.Response) -> Any:
        if not response.content:
            return None
        try:
            return response.json()
        except (json.JSONDecodeError, ValueError):
            return response.text

    def _result(self, response: httpx.Response, function: Optional[str]) -> Any:
        body = self._decode(response)
        if response.status_code >= 400:
            raise error_from_response(response.status_code, body, function)
        return body

    def _delay(self, attempt: int, response: Optional[httpx.Response]) -> float:
        if response is not None:
            ra = response.headers.get("Retry-After")
            if ra:
                try:
                    return min(float(ra), self.max_backoff)
                except ValueError:
                    pass
        d = min(self.backoff * (2 ** attempt), self.max_backoff)
        return d * (0.5 + random.random() / 2)

    @staticmethod
    def _connection_error(exc: Exception, url: str) -> AlohaDBConnectionError:
        return AlohaDBConnectionError(f"cannot reach {url}: {exc}")


# ====================================================================== sync


class AlohaDB(_Base):
    """Synchronous client.

    >>> db = AlohaDB("http://db-host:8432", api_key="ak_...")
    >>> rows = db.graph.cypher("memory", "MATCH (e:Entity) RETURN e.name AS name LIMIT 5")
    >>> db.rpc("my_function", x=1)

    ``base_url`` / ``api_key`` default to the ALOHADB_URL / ALOHADB_API_KEY
    environment variables.  ``tenant_id``, ``user_id``, ``agent_id`` and
    ``session_id`` set the default scope used by AlohaDB Pro's agent memory.
    HTTP 503 responses (transient database errors) and connection failures
    are retried up to ``retries`` times with exponential backoff.
    """

    def __init__(self, base_url: Optional[str] = None, api_key: Optional[str] = None, *,
                 timeout: float = DEFAULT_TIMEOUT, retries: int = DEFAULT_RETRIES, backoff: float = 0.5,
                 max_backoff: float = 8.0, tenant_id: Optional[str] = None, user_id: Optional[str] = None,
                 agent_id: Optional[str] = None, session_id: Optional[str] = None,
                 headers: Optional[Mapping[str, str]] = None, transport: Optional[httpx.BaseTransport] = None,
                 http_client: Optional[httpx.Client] = None) -> None:
        super().__init__(base_url, api_key, timeout=timeout, retries=retries, backoff=backoff,
                         max_backoff=max_backoff, headers=headers, tenant_id=tenant_id, user_id=user_id,
                         agent_id=agent_id, session_id=session_id)
        self._own_http = http_client is None
        self._http = http_client or httpx.Client(timeout=timeout, transport=transport)
        self.graph = GraphAPI(self)
        self.traces = TracesAPI(self)

    # -- lifecycle
    def close(self) -> None:
        if self._own_http:
            self._http.close()

    def __enter__(self) -> "AlohaDB":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    # -- transport
    def _request(self, method: str, url: str, function: Optional[str], body: Any = None) -> Any:
        attempt = 0
        while True:
            response: Optional[httpx.Response] = None
            try:
                if body is None:
                    response = self._http.request(method, url, headers=self._headers)
                else:
                    response = self._http.request(method, url, headers={**self._headers,
                                                  "Content-Type": "application/json"},
                                                  content=json.dumps(body, default=str).encode())
                return self._result(response, function)
            except RetryableError:
                if attempt >= self.retries:
                    raise
            except (httpx.ConnectError, httpx.ConnectTimeout) as e:
                if attempt >= self.retries:
                    raise self._connection_error(e, url) from e
            except httpx.TransportError as e:
                raise self._connection_error(e, url) from e
            time.sleep(self._delay(attempt, response))
            attempt += 1

    def rpc(self, function: str, /, **args: Any) -> JSONValue:
        """Call any function in pg_restapi.rpc_schemas with named arguments.

        Returns the decoded JSON: a list of row dicts for set-returning
        functions, the value for scalar ones, ``None`` for void.  Arguments
        are sent as given (``None`` becomes SQL NULL, overriding the
        function's default; leave an argument out to use the default).
        """
        return self._request("POST", self._rpc_url(function), function, args)

    def functions(self) -> List[FunctionInfo]:
        """GET /rpc: the functions this key may call, with their arguments."""
        return self._request("GET", f"{self.base_url}/rpc", None)

    def _run(self, call: C.Call) -> Any:
        return call.parse(self._request("POST", self._rpc_url(call.function), call.function, call.args))

    def _fetch(self, url: str) -> httpx.Response:
        try:
            r = self._http.get(url, headers={"User-Agent": _USER_AGENT}, follow_redirects=True)
        except httpx.TransportError as e:
            raise self._connection_error(e, url) from e
        r.raise_for_status()
        return r


class GraphAPI:
    """OpenCypher over pg_graph property graphs."""

    def __init__(self, client: AlohaDB) -> None:
        self._c = client

    def cypher(self, graph: str, query: str, params: Optional[Mapping[str, Any]] = None, *,
               as_of: C.TimeLike = None) -> List[Dict[str, Any]]:
        """Run a read-only Cypher query (graph_cypher); one dict per row, keyed by the RETURN aliases."""
        return self._c._run(C.cypher(graph, query, params, as_of))

    def cypher_exec(self, graph: str, query: str, params: Optional[Mapping[str, Any]] = None) -> List[Dict[str, Any]]:
        """Run a Cypher query that may write (CREATE / MERGE / SET / DELETE); RETURN rows or update counters."""
        return self._c._run(C.cypher_exec(graph, query, params))


class TracesAPI:
    """Agent trace analysis (pg_agenttrace) and OpenTelemetry exporter settings.

    The analysis functions live in the ``agenttrace`` schema: add it to
    ``pg_restapi.rpc_schemas`` and grant the key's role
    ``agenttrace.agenttrace_grant_reader(role)``.
    """

    def __init__(self, client: AlohaDB) -> None:
        self._c = client

    def between(self, from_time: C.TimeLike, to_time: C.TimeLike) -> List[TraceSummary]:
        """One summary per trace with a span starting in [from_time, to_time)."""
        return self._c._run(C.traces_between(from_time, to_time))

    def recent(self, minutes: float = 60) -> List[TraceSummary]:
        """Summaries of the traces of the last ``minutes``."""
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        return self.between(now - timedelta(minutes=minutes), now + timedelta(seconds=1))

    def tree(self, trace_id: str) -> List[TraceSpan]:
        """The span tree of a trace, depth-first, with offsets and self time."""
        return self._c._run(C.trace_tree(trace_id))

    def rollup(self, bucket: C.Interval, from_time: C.TimeLike, to_time: C.TimeLike) -> List[RollupBucket]:
        """Per bucket and service/operation/model/tool: counts, error rate, latency percentiles, tokens, cost."""
        return self._c._run(C.rollup(bucket, from_time, to_time))

    def estimate_cost(self, model: str, input_tokens: int, output_tokens: int, *,
                      cache_read_tokens: Optional[int] = None,
                      cache_write_tokens: Optional[int] = None) -> Optional[float]:
        """Estimated cost from agenttrace_model_pricing (None when no price matches)."""
        return self._c._run(C.estimate_cost(model, input_tokens, output_tokens, cache_read_tokens,
                                            cache_write_tokens))

    def otel_config(self, token: Optional[str] = None, *, protocol: str = "http/protobuf",
                    endpoint: Optional[str] = None, service_name: Optional[str] = None, grpc_port: int = 4317,
                    compression: Optional[str] = None, resource_attributes: Optional[Mapping[str, str]] = None,
                    apply: bool = False) -> Dict[str, str]:
        """OpenTelemetry exporter environment for this server's OTLP receiver (see :func:`alohadb.otel_config`)."""
        return C.otel_config(self._c.base_url, token, protocol=protocol, endpoint=endpoint,
                             service_name=service_name, grpc_port=grpc_port, compression=compression,
                             resource_attributes=resource_attributes, apply=apply)


# ===================================================================== async


class AsyncAlohaDB(_Base):
    """Asynchronous client; same surface as :class:`AlohaDB` with awaitable methods.

    >>> async with AsyncAlohaDB("http://db-host:8432", api_key="ak_...") as db:
    ...     names = await db.graph.cypher("g", "MATCH (n) RETURN n.name AS name")
    """

    def __init__(self, base_url: Optional[str] = None, api_key: Optional[str] = None, *,
                 timeout: float = DEFAULT_TIMEOUT, retries: int = DEFAULT_RETRIES, backoff: float = 0.5,
                 max_backoff: float = 8.0, tenant_id: Optional[str] = None, user_id: Optional[str] = None,
                 agent_id: Optional[str] = None, session_id: Optional[str] = None,
                 headers: Optional[Mapping[str, str]] = None,
                 transport: Optional[httpx.AsyncBaseTransport] = None,
                 http_client: Optional[httpx.AsyncClient] = None) -> None:
        super().__init__(base_url, api_key, timeout=timeout, retries=retries, backoff=backoff,
                         max_backoff=max_backoff, headers=headers, tenant_id=tenant_id, user_id=user_id,
                         agent_id=agent_id, session_id=session_id)
        self._own_http = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=timeout, transport=transport)
        self.graph = AsyncGraphAPI(self)
        self.traces = AsyncTracesAPI(self)

    async def aclose(self) -> None:
        if self._own_http:
            await self._http.aclose()

    async def __aenter__(self) -> "AsyncAlohaDB":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    async def _request(self, method: str, url: str, function: Optional[str], body: Any = None) -> Any:
        attempt = 0
        while True:
            response: Optional[httpx.Response] = None
            try:
                if body is None:
                    response = await self._http.request(method, url, headers=self._headers)
                else:
                    response = await self._http.request(method, url, headers={**self._headers,
                                                        "Content-Type": "application/json"},
                                                        content=json.dumps(body, default=str).encode())
                return self._result(response, function)
            except RetryableError:
                if attempt >= self.retries:
                    raise
            except (httpx.ConnectError, httpx.ConnectTimeout) as e:
                if attempt >= self.retries:
                    raise self._connection_error(e, url) from e
            except httpx.TransportError as e:
                raise self._connection_error(e, url) from e
            await asyncio.sleep(self._delay(attempt, response))
            attempt += 1

    async def rpc(self, function: str, /, **args: Any) -> JSONValue:
        """Call any function in pg_restapi.rpc_schemas with named arguments (see AlohaDB.rpc)."""
        return await self._request("POST", self._rpc_url(function), function, args)

    async def functions(self) -> List[FunctionInfo]:
        """GET /rpc: the functions this key may call, with their arguments."""
        return await self._request("GET", f"{self.base_url}/rpc", None)

    async def _run(self, call: C.Call) -> Any:
        return call.parse(await self._request("POST", self._rpc_url(call.function), call.function, call.args))

    async def _fetch(self, url: str) -> httpx.Response:
        try:
            r = await self._http.get(url, headers={"User-Agent": _USER_AGENT}, follow_redirects=True)
        except httpx.TransportError as e:
            raise self._connection_error(e, url) from e
        r.raise_for_status()
        return r


class AsyncGraphAPI:
    """Async OpenCypher (see :class:`GraphAPI`)."""

    def __init__(self, client: AsyncAlohaDB) -> None:
        self._c = client

    async def cypher(self, graph: str, query: str, params: Optional[Mapping[str, Any]] = None, *,
                     as_of: C.TimeLike = None) -> List[Dict[str, Any]]:
        return await self._c._run(C.cypher(graph, query, params, as_of))

    async def cypher_exec(self, graph: str, query: str,
                          params: Optional[Mapping[str, Any]] = None) -> List[Dict[str, Any]]:
        return await self._c._run(C.cypher_exec(graph, query, params))


class AsyncTracesAPI:
    """Async trace analysis (see :class:`TracesAPI`)."""

    def __init__(self, client: AsyncAlohaDB) -> None:
        self._c = client

    async def between(self, from_time: C.TimeLike, to_time: C.TimeLike) -> List[TraceSummary]:
        return await self._c._run(C.traces_between(from_time, to_time))

    async def recent(self, minutes: float = 60) -> List[TraceSummary]:
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        return await self.between(now - timedelta(minutes=minutes), now + timedelta(seconds=1))

    async def tree(self, trace_id: str) -> List[TraceSpan]:
        return await self._c._run(C.trace_tree(trace_id))

    async def rollup(self, bucket: C.Interval, from_time: C.TimeLike, to_time: C.TimeLike) -> List[RollupBucket]:
        return await self._c._run(C.rollup(bucket, from_time, to_time))

    async def estimate_cost(self, model: str, input_tokens: int, output_tokens: int, *,
                            cache_read_tokens: Optional[int] = None,
                            cache_write_tokens: Optional[int] = None) -> Optional[float]:
        return await self._c._run(C.estimate_cost(model, input_tokens, output_tokens, cache_read_tokens,
                                                  cache_write_tokens))

    def otel_config(self, token: Optional[str] = None, *, protocol: str = "http/protobuf",
                    endpoint: Optional[str] = None, service_name: Optional[str] = None, grpc_port: int = 4317,
                    compression: Optional[str] = None, resource_attributes: Optional[Mapping[str, str]] = None,
                    apply: bool = False) -> Dict[str, str]:
        return C.otel_config(self._c.base_url, token, protocol=protocol, endpoint=endpoint,
                             service_name=service_name, grpc_port=grpc_port, compression=compression,
                             resource_attributes=resource_attributes, apply=apply)

