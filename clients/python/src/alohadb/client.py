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
from .documents import (LoadedDocument, decode_fetched, document_from_file, document_from_text, split_text)
from .errors import AlohaDBConnectionError, RetryableError, error_from_response
from .types import (DocumentResult, FunctionInfo, IngestAction, MemoryVersion, ProcessedItem, QueueStats,
                    RecallHit, RollupBucket, Scope, TraceSpan, TraceSummary)

__all__ = ["AlohaDB", "AsyncAlohaDB", "MemoryAPI", "AsyncMemoryAPI", "GraphAPI", "AsyncGraphAPI",
           "TracesAPI", "AsyncTracesAPI"]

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

    >>> db = AlohaDB("http://db-host:8432", api_key="ak_...", user_id="u42")
    >>> db.memory.remember("Ada prefers morning meetings", kind="preference")
    >>> for hit in db.memory.recall("when should I meet Ada?"):
    ...     print(hit.score, hit.content)

    ``base_url`` / ``api_key`` default to the ALOHADB_URL / ALOHADB_API_KEY
    environment variables.  ``tenant_id``, ``user_id``, ``agent_id`` and
    ``session_id`` set the default memory scope (see ``memory.scoped()``).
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
        self.memory = MemoryAPI(self, self.scope)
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


class MemoryAPI:
    """Agent memory (pg_agentmem), bound to a scope.

    Scope arguments given to a method override the bound scope for that
    call.  ``scoped()`` returns a view with a narrower default scope.
    """

    def __init__(self, client: AlohaDB, scope: Scope) -> None:
        self._c = client
        self.scope = scope

    def __repr__(self) -> str:
        return f"MemoryAPI({self.scope})"

    def scoped(self, *, tenant_id: Optional[str] = None, user_id: Optional[str] = None,
               agent_id: Optional[str] = None, session_id: Optional[str] = None) -> "MemoryAPI":
        """A view whose calls default to this scope (levels not given are inherited)."""
        return MemoryAPI(self._c, self.scope.merged(tenant_id=tenant_id, user_id=user_id, agent_id=agent_id,
                                                    session_id=session_id))

    def remember(self, content: str, *, kind: Optional[str] = None, metadata: Optional[Mapping[str, Any]] = None,
                 entities: Optional[Sequence[Any]] = None, embedding: Optional[Sequence[float]] = None,
                 importance: Optional[float] = None, supersedes: Optional[int] = None,
                 source: Optional[Mapping[str, Any]] = None, observed_at: C.TimeLike = None,
                 tenant_id: Optional[str] = None, user_id: Optional[str] = None, agent_id: Optional[str] = None,
                 session_id: Optional[str] = None) -> int:
        """Store a memory; returns its id (an identical memory in the scope returns the existing id)."""
        return self._c._run(C.remember(self.scope, content, kind=kind, metadata=metadata, entities=entities,
                                       embedding=embedding, importance=importance, supersedes=supersedes,
                                       source=source, observed_at=observed_at, tenant_id=tenant_id,
                                       user_id=user_id, agent_id=agent_id, session_id=session_id))

    def recall(self, query: Optional[str] = None, *, k: Optional[int] = None,
               query_embedding: Optional[Sequence[float]] = None, filters: Optional[Mapping[str, Any]] = None,
               kinds: Optional[Sequence[str]] = None, as_of: C.TimeLike = None,
               weights: Optional[Mapping[str, Any]] = None, read_only: Optional[bool] = None,
               tenant_id: Optional[str] = None, user_id: Optional[str] = None, agent_id: Optional[str] = None,
               session_id: Optional[str] = None) -> List[RecallHit]:
        """Hybrid recall (semantic + keyword + graph + recency + importance), best first."""
        return self._c._run(C.recall(self.scope, query, k=k, query_embedding=query_embedding, filters=filters,
                                     kinds=kinds, as_of=as_of, weights=weights, read_only=read_only,
                                     tenant_id=tenant_id, user_id=user_id, agent_id=agent_id,
                                     session_id=session_id))

    def context(self, query: Optional[str] = None, *, token_budget: Optional[int] = None, k: Optional[int] = None,
                query_embedding: Optional[Sequence[float]] = None, filters: Optional[Mapping[str, Any]] = None,
                as_of: C.TimeLike = None, weights: Optional[Mapping[str, Any]] = None,
                read_only: Optional[bool] = None, tenant_id: Optional[str] = None, user_id: Optional[str] = None,
                agent_id: Optional[str] = None, session_id: Optional[str] = None) -> str:
        """The most relevant memories as one prompt-ready text block ("" when there are none)."""
        return self._c._run(C.context(self.scope, query, token_budget=token_budget, k=k,
                                      query_embedding=query_embedding, filters=filters, as_of=as_of,
                                      weights=weights, read_only=read_only, tenant_id=tenant_id,
                                      user_id=user_id, agent_id=agent_id, session_id=session_id))

    def ingest(self, input: Optional[str] = None, *, messages: Optional[Messages] = None,
               source: Optional[Mapping[str, Any]] = None, observed_at: C.TimeLike = None,
               instructions: Optional[str] = None, k_existing: Optional[int] = None,
               dry_run: Optional[bool] = None, tenant_id: Optional[str] = None, user_id: Optional[str] = None,
               agent_id: Optional[str] = None, session_id: Optional[str] = None) -> List[IngestAction]:
        """Extract memories from text or messages now (one extractor call); returns the actions."""
        return self._c._run(C.ingest(self.scope, input, messages=messages, source=source, observed_at=observed_at,
                                     instructions=instructions, k_existing=k_existing, dry_run=dry_run,
                                     tenant_id=tenant_id, user_id=user_id, agent_id=agent_id,
                                     session_id=session_id))

    def enqueue(self, input: Optional[str] = None, *, messages: Optional[Messages] = None,
                source: Optional[Mapping[str, Any]] = None, observed_at: C.TimeLike = None,
                instructions: Optional[str] = None, not_before: C.TimeLike = None,
                tenant_id: Optional[str] = None, user_id: Optional[str] = None, agent_id: Optional[str] = None,
                session_id: Optional[str] = None) -> int:
        """Queue text or messages for background extraction; returns the queue id."""
        return self._c._run(C.enqueue(self.scope, input, messages=messages, source=source,
                                      observed_at=observed_at, instructions=instructions, not_before=not_before,
                                      tenant_id=tenant_id, user_id=user_id, agent_id=agent_id,
                                      session_id=session_id))

    def update(self, id: int, content: str, *, metadata: Optional[Mapping[str, Any]] = None,
               embedding: Optional[Sequence[float]] = None, importance: Optional[float] = None,
               kind: Optional[str] = None, entities: Optional[Sequence[Any]] = None,
               source: Optional[Mapping[str, Any]] = None) -> int:
        """Supersede a memory with new content (the old version stays in its history); returns the new id."""
        return self._c._run(C.update(id, content, metadata=metadata, embedding=embedding, importance=importance,
                                     kind=kind, entities=entities, source=source))

    def forget(self, id: int, *, hard: bool = False) -> bool:
        """Forget a memory (soft: close its validity; hard: delete every version). False if not found."""
        return self._c._run(C.forget(id, hard))

    def history(self, id: int) -> List[MemoryVersion]:
        """Every version of a memory, oldest first."""
        return self._c._run(C.history(id))

    def entity(self, name: str, *, kind: Optional[str] = None, aliases: Optional[Sequence[str]] = None,
               metadata: Optional[Mapping[str, Any]] = None, tenant_id: Optional[str] = None) -> int:
        """Create or update an entity (resolved by name or alias); returns its id."""
        return self._c._run(C.entity(self.scope, name, kind=kind, aliases=aliases, metadata=metadata,
                                     tenant_id=tenant_id))

    def link(self, src: str, relation: str, dst: str, *, weight: Optional[float] = None,
             metadata: Optional[Mapping[str, Any]] = None, src_kind: Optional[str] = None,
             dst_kind: Optional[str] = None, source: Optional[Mapping[str, Any]] = None,
             valid_from: C.TimeLike = None, tenant_id: Optional[str] = None) -> int:
        """Add (or re-weight) a relation between two entities; returns the relation id."""
        return self._c._run(C.link(self.scope, src, relation, dst, weight=weight, metadata=metadata,
                                   src_kind=src_kind, dst_kind=dst_kind, source=source, valid_from=valid_from,
                                   tenant_id=tenant_id))

    def unlink(self, src: str, relation: str, dst: str, *, tenant_id: Optional[str] = None) -> int:
        """End a relation (kept in history); returns the number of relations closed."""
        return self._c._run(C.unlink(self.scope, src, relation, dst, tenant_id=tenant_id))

    def queue_stats(self) -> QueueStats:
        """Ingest queue item counts per status (pending / done / failed)."""
        return self._c._run(C.queue_stats())

    def process_queue(self, *, max_items: Optional[int] = None, max_attempts: Optional[int] = None,
                      max_seconds: Optional[int] = None) -> List[ProcessedItem]:
        """Work due queue items now (normally pg_cronjobs does this; needs write access to the queue)."""
        return self._c._run(C.process_queue(max_items, max_attempts, max_seconds))

    def enqueue_from_traces(self, *, idle: C.Interval = None, lookback: C.Interval = None,
                            max_conversations: Optional[int] = None, service_name: Optional[str] = None,
                            tenant_id: Optional[str] = None) -> int:
        """Queue idle conversations recorded by pg_agenttrace; returns how many were queued."""
        return self._c._run(C.enqueue_from_traces(self.scope, idle=idle, lookback=lookback,
                                                  max_conversations=max_conversations,
                                                  service_name=service_name, tenant_id=tenant_id))

    def add_document(self, text: Optional[str] = None, *, path: Optional[str] = None, url: Optional[str] = None,
                     title: Optional[str] = None, document: Optional[str] = None, chunk_chars: int = 2000,
                     overlap_chars: int = 200, enqueue: bool = True, instructions: Optional[str] = None,
                     metadata: Optional[Mapping[str, Any]] = None, tenant_id: Optional[str] = None,
                     user_id: Optional[str] = None, agent_id: Optional[str] = None,
                     session_id: Optional[str] = None) -> DocumentResult:
        """Turn a document into memories.

        Exactly one of ``text`` (plain text, Markdown or HTML), ``path`` (a
        local file) or ``url`` is read; HTML is reduced to text.  The text is
        split into overlapping chunks on paragraph boundaries and each chunk
        is queued with agentmem_enqueue (``enqueue=True``, the default) or
        extracted right away with agentmem_ingest (``enqueue=False``).  Each
        chunk's source is ``{"document", "chunk", "chunks", "title", "url"}``
        plus ``metadata``.  PDF and other binary formats are not supported.
        """
        doc = self._load(text, path, url, title, document)
        return _ingest_document_sync(self, doc, chunk_chars=chunk_chars, overlap_chars=overlap_chars,
                                     enqueue=enqueue, instructions=instructions, metadata=metadata,
                                     levels=dict(tenant_id=tenant_id, user_id=user_id, agent_id=agent_id,
                                                 session_id=session_id))

    def _load(self, text: Optional[str], path: Optional[str], url: Optional[str], title: Optional[str],
              document: Optional[str]) -> LoadedDocument:
        _one_source(text, path, url)
        if text is not None:
            return document_from_text(text, title=title, document=document)
        if path is not None:
            return document_from_file(path, title=title, document=document)
        assert url is not None
        r = self._c._fetch(url)
        return decode_fetched(str(r.url), r.content, r.headers.get("content-type", ""), title=title,
                              document=document or url)


def _one_source(text: Optional[str], path: Optional[str], url: Optional[str]) -> None:
    if sum(x is not None for x in (text, path, url)) != 1:
        raise ValueError("give exactly one of text=, path= or url=")


def _chunk_calls(api: Union["MemoryAPI", "AsyncMemoryAPI"], doc: LoadedDocument, *, chunk_chars: int,
                 overlap_chars: int, enqueue: bool, instructions: Optional[str],
                 metadata: Optional[Mapping[str, Any]], levels: Dict[str, Optional[str]]) -> List[C.Call]:
    chunks = split_text(doc.text, chunk_chars, overlap_chars)
    calls = []
    for i, chunk in enumerate(chunks):
        source: Dict[str, Any] = {**(metadata or {}), "document": doc.document, "chunk": i, "chunks": len(chunks)}
        if doc.title:
            source["title"] = doc.title
        if doc.url:
            source["url"] = doc.url
        header = f"Document: {doc.title}\n\n" if doc.title else ""
        if enqueue:
            calls.append(C.enqueue(api.scope, header + chunk, messages=None, source=source, observed_at=None,
                                   instructions=instructions, not_before=None, **levels))
        else:
            calls.append(C.ingest(api.scope, header + chunk, messages=None, source=source, observed_at=None,
                                  instructions=instructions, k_existing=None, dry_run=None, **levels))
    return calls


def _ingest_document_sync(api: MemoryAPI, doc: LoadedDocument, **kw: Any) -> DocumentResult:
    calls = _chunk_calls(api, doc, **kw)
    res = DocumentResult(document=doc.document, title=doc.title, chunks=len(calls))
    for call in calls:
        out = api._c._run(call)
        if kw["enqueue"]:
            res.queue_ids.append(out)
        else:
            res.actions.extend(out)
    return res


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
    ...     hits = await db.memory.scoped(user_id="u42").recall("Ada")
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
        self.memory = AsyncMemoryAPI(self, self.scope)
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


class AsyncMemoryAPI:
    """Async agent memory, bound to a scope (see :class:`MemoryAPI`)."""

    def __init__(self, client: AsyncAlohaDB, scope: Scope) -> None:
        self._c = client
        self.scope = scope

    def __repr__(self) -> str:
        return f"AsyncMemoryAPI({self.scope})"

    def scoped(self, *, tenant_id: Optional[str] = None, user_id: Optional[str] = None,
               agent_id: Optional[str] = None, session_id: Optional[str] = None) -> "AsyncMemoryAPI":
        return AsyncMemoryAPI(self._c, self.scope.merged(tenant_id=tenant_id, user_id=user_id,
                                                         agent_id=agent_id, session_id=session_id))

    async def remember(self, content: str, *, kind: Optional[str] = None,
                       metadata: Optional[Mapping[str, Any]] = None, entities: Optional[Sequence[Any]] = None,
                       embedding: Optional[Sequence[float]] = None, importance: Optional[float] = None,
                       supersedes: Optional[int] = None, source: Optional[Mapping[str, Any]] = None,
                       observed_at: C.TimeLike = None, tenant_id: Optional[str] = None,
                       user_id: Optional[str] = None, agent_id: Optional[str] = None,
                       session_id: Optional[str] = None) -> int:
        return await self._c._run(C.remember(self.scope, content, kind=kind, metadata=metadata, entities=entities,
                                             embedding=embedding, importance=importance, supersedes=supersedes,
                                             source=source, observed_at=observed_at, tenant_id=tenant_id,
                                             user_id=user_id, agent_id=agent_id, session_id=session_id))

    async def recall(self, query: Optional[str] = None, *, k: Optional[int] = None,
                     query_embedding: Optional[Sequence[float]] = None,
                     filters: Optional[Mapping[str, Any]] = None, kinds: Optional[Sequence[str]] = None,
                     as_of: C.TimeLike = None, weights: Optional[Mapping[str, Any]] = None,
                     read_only: Optional[bool] = None, tenant_id: Optional[str] = None,
                     user_id: Optional[str] = None, agent_id: Optional[str] = None,
                     session_id: Optional[str] = None) -> List[RecallHit]:
        return await self._c._run(C.recall(self.scope, query, k=k, query_embedding=query_embedding,
                                           filters=filters, kinds=kinds, as_of=as_of, weights=weights,
                                           read_only=read_only, tenant_id=tenant_id, user_id=user_id,
                                           agent_id=agent_id, session_id=session_id))

    async def context(self, query: Optional[str] = None, *, token_budget: Optional[int] = None,
                      k: Optional[int] = None, query_embedding: Optional[Sequence[float]] = None,
                      filters: Optional[Mapping[str, Any]] = None, as_of: C.TimeLike = None,
                      weights: Optional[Mapping[str, Any]] = None, read_only: Optional[bool] = None,
                      tenant_id: Optional[str] = None, user_id: Optional[str] = None,
                      agent_id: Optional[str] = None, session_id: Optional[str] = None) -> str:
        return await self._c._run(C.context(self.scope, query, token_budget=token_budget, k=k,
                                            query_embedding=query_embedding, filters=filters, as_of=as_of,
                                            weights=weights, read_only=read_only, tenant_id=tenant_id,
                                            user_id=user_id, agent_id=agent_id, session_id=session_id))

    async def ingest(self, input: Optional[str] = None, *, messages: Optional[Messages] = None,
                     source: Optional[Mapping[str, Any]] = None, observed_at: C.TimeLike = None,
                     instructions: Optional[str] = None, k_existing: Optional[int] = None,
                     dry_run: Optional[bool] = None, tenant_id: Optional[str] = None,
                     user_id: Optional[str] = None, agent_id: Optional[str] = None,
                     session_id: Optional[str] = None) -> List[IngestAction]:
        return await self._c._run(C.ingest(self.scope, input, messages=messages, source=source,
                                           observed_at=observed_at, instructions=instructions,
                                           k_existing=k_existing, dry_run=dry_run, tenant_id=tenant_id,
                                           user_id=user_id, agent_id=agent_id, session_id=session_id))

    async def enqueue(self, input: Optional[str] = None, *, messages: Optional[Messages] = None,
                      source: Optional[Mapping[str, Any]] = None, observed_at: C.TimeLike = None,
                      instructions: Optional[str] = None, not_before: C.TimeLike = None,
                      tenant_id: Optional[str] = None, user_id: Optional[str] = None,
                      agent_id: Optional[str] = None, session_id: Optional[str] = None) -> int:
        return await self._c._run(C.enqueue(self.scope, input, messages=messages, source=source,
                                            observed_at=observed_at, instructions=instructions,
                                            not_before=not_before, tenant_id=tenant_id, user_id=user_id,
                                            agent_id=agent_id, session_id=session_id))

    async def update(self, id: int, content: str, *, metadata: Optional[Mapping[str, Any]] = None,
                     embedding: Optional[Sequence[float]] = None, importance: Optional[float] = None,
                     kind: Optional[str] = None, entities: Optional[Sequence[Any]] = None,
                     source: Optional[Mapping[str, Any]] = None) -> int:
        return await self._c._run(C.update(id, content, metadata=metadata, embedding=embedding,
                                           importance=importance, kind=kind, entities=entities, source=source))

    async def forget(self, id: int, *, hard: bool = False) -> bool:
        return await self._c._run(C.forget(id, hard))

    async def history(self, id: int) -> List[MemoryVersion]:
        return await self._c._run(C.history(id))

    async def entity(self, name: str, *, kind: Optional[str] = None, aliases: Optional[Sequence[str]] = None,
                     metadata: Optional[Mapping[str, Any]] = None, tenant_id: Optional[str] = None) -> int:
        return await self._c._run(C.entity(self.scope, name, kind=kind, aliases=aliases, metadata=metadata,
                                           tenant_id=tenant_id))

    async def link(self, src: str, relation: str, dst: str, *, weight: Optional[float] = None,
                   metadata: Optional[Mapping[str, Any]] = None, src_kind: Optional[str] = None,
                   dst_kind: Optional[str] = None, source: Optional[Mapping[str, Any]] = None,
                   valid_from: C.TimeLike = None, tenant_id: Optional[str] = None) -> int:
        return await self._c._run(C.link(self.scope, src, relation, dst, weight=weight, metadata=metadata,
                                         src_kind=src_kind, dst_kind=dst_kind, source=source,
                                         valid_from=valid_from, tenant_id=tenant_id))

    async def unlink(self, src: str, relation: str, dst: str, *, tenant_id: Optional[str] = None) -> int:
        return await self._c._run(C.unlink(self.scope, src, relation, dst, tenant_id=tenant_id))

    async def queue_stats(self) -> QueueStats:
        return await self._c._run(C.queue_stats())

    async def process_queue(self, *, max_items: Optional[int] = None, max_attempts: Optional[int] = None,
                            max_seconds: Optional[int] = None) -> List[ProcessedItem]:
        return await self._c._run(C.process_queue(max_items, max_attempts, max_seconds))

    async def enqueue_from_traces(self, *, idle: C.Interval = None, lookback: C.Interval = None,
                                  max_conversations: Optional[int] = None, service_name: Optional[str] = None,
                                  tenant_id: Optional[str] = None) -> int:
        return await self._c._run(C.enqueue_from_traces(self.scope, idle=idle, lookback=lookback,
                                                        max_conversations=max_conversations,
                                                        service_name=service_name, tenant_id=tenant_id))

    async def add_document(self, text: Optional[str] = None, *, path: Optional[str] = None,
                           url: Optional[str] = None, title: Optional[str] = None, document: Optional[str] = None,
                           chunk_chars: int = 2000, overlap_chars: int = 200, enqueue: bool = True,
                           instructions: Optional[str] = None, metadata: Optional[Mapping[str, Any]] = None,
                           tenant_id: Optional[str] = None, user_id: Optional[str] = None,
                           agent_id: Optional[str] = None, session_id: Optional[str] = None) -> DocumentResult:
        """See :meth:`MemoryAPI.add_document`."""
        _one_source(text, path, url)
        if text is not None:
            doc = document_from_text(text, title=title, document=document)
        elif path is not None:
            doc = document_from_file(path, title=title, document=document)
        else:
            assert url is not None
            r = await self._c._fetch(url)
            doc = decode_fetched(str(r.url), r.content, r.headers.get("content-type", ""), title=title,
                                 document=document or url)
        calls = _chunk_calls(self, doc, chunk_chars=chunk_chars, overlap_chars=overlap_chars, enqueue=enqueue,
                             instructions=instructions, metadata=metadata,
                             levels=dict(tenant_id=tenant_id, user_id=user_id, agent_id=agent_id,
                                         session_id=session_id))
        res = DocumentResult(document=doc.document, title=doc.title, chunks=len(calls))
        for call in calls:
            out = await self._c._run(call)
            if enqueue:
                res.queue_ids.append(out)
            else:
                res.actions.extend(out)
        return res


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

