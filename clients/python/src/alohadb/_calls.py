"""Request builders shared by the sync and async clients.

Each builder returns a :class:`Call`: the SQL function, its named arguments
(``None`` values dropped, so the function's own defaults apply) and a parser
for the JSON result.  The client classes only execute calls.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Union
from urllib.parse import urlsplit, urlunsplit

from .types import (IngestAction, MemoryVersion, ProcessedItem, QueueStats, RecallHit, Scope)

Json = Any
Messages = Sequence[Mapping[str, Any]]
TimeLike = Union[str, datetime, None]
Interval = Union[str, timedelta, int, float, None]

ALL_LEVELS = ("tenant_id", "user_id", "agent_id", "session_id")
TENANT = ("tenant_id",)


def _identity(x: Json) -> Json:
    return x


@dataclass
class Call:
    function: str
    args: Dict[str, Any]
    parse: Callable[[Json], Any] = _identity


def clean(**kw: Any) -> Dict[str, Any]:
    """Drop None values and convert datetimes / timedeltas to strings the server accepts."""
    out: Dict[str, Any] = {}
    for k, v in kw.items():
        if v is None:
            continue
        if isinstance(v, datetime):
            v = v.isoformat()
        elif isinstance(v, timedelta):
            v = f"{v.total_seconds()} seconds"
        elif isinstance(v, (tuple, set, frozenset)):
            v = list(v)
        out[k] = v
    return out


def interval(v: Interval) -> Optional[str]:
    if v is None or isinstance(v, str):
        return v
    if isinstance(v, timedelta):
        return f"{v.total_seconds()} seconds"
    return f"{float(v)} seconds"


def scoped(scope: Scope, levels: Sequence[str], **explicit: Optional[str]) -> Dict[str, str]:
    """Scope arguments: explicit values win over the bound scope."""
    s = scope.merged(**{k: v for k, v in explicit.items() if k in ALL_LEVELS})
    return s.as_args(tuple(levels))


def as_messages(messages: Optional[Messages]) -> Optional[List[Dict[str, Any]]]:
    if messages is None:
        return None
    out = []
    for m in messages:
        if not isinstance(m, Mapping):
            raise TypeError("messages must be a sequence of {'role': ..., 'content': ...} mappings")
        out.append(dict(m))
    return out


def _rows(parse: Callable[[Mapping[str, Any]], Any]) -> Callable[[Json], List[Any]]:
    return lambda data: [parse(r) for r in (data or [])]


# ---------------------------------------------------------------- memory

def remember(scope: Scope, content: str, *, kind: Optional[str], metadata: Optional[Mapping[str, Any]],
             entities: Optional[Sequence[Any]], embedding: Optional[Sequence[float]],
             importance: Optional[float], supersedes: Optional[int], source: Optional[Mapping[str, Any]],
             observed_at: TimeLike, **levels: Optional[str]) -> Call:
    return Call("agentmem_remember", {**scoped(scope, ALL_LEVELS, **levels), **clean(
        content=content, kind=kind, metadata=metadata, entities=entities, embedding=_vec(embedding),
        importance=importance, supersedes=supersedes, source=source, observed_at=observed_at)}, int)


def _vec(v: Optional[Sequence[float]]) -> Optional[str]:
    # the vector type's text form ('[1,2,3]'); a JSON array would be converted as a SQL array
    return None if v is None else "[" + ",".join(repr(float(x)) for x in v) + "]"


def recall(scope: Scope, query: Optional[str], *, k: Optional[int], query_embedding: Optional[Sequence[float]],
           filters: Optional[Mapping[str, Any]], kinds: Optional[Sequence[str]], as_of: TimeLike,
           weights: Optional[Mapping[str, Any]], read_only: Optional[bool], **levels: Optional[str]) -> Call:
    f = dict(filters or {})
    if kinds:
        f["kinds"] = list(kinds)
    return Call("agentmem_recall", {**scoped(scope, ALL_LEVELS, **levels), **clean(
        query=query, k=k, query_embedding=_vec(query_embedding), filters=f or None, as_of=as_of,
        weights=weights, read_only=read_only)}, _rows(RecallHit.from_row))


def context(scope: Scope, query: Optional[str], *, token_budget: Optional[int], k: Optional[int],
            query_embedding: Optional[Sequence[float]], filters: Optional[Mapping[str, Any]],
            as_of: TimeLike, weights: Optional[Mapping[str, Any]], read_only: Optional[bool],
            **levels: Optional[str]) -> Call:
    return Call("agentmem_context", {**scoped(scope, ALL_LEVELS, **levels), **clean(
        query=query, token_budget=token_budget, k=k, query_embedding=_vec(query_embedding), filters=filters,
        as_of=as_of, weights=weights, read_only=read_only)}, lambda d: d or "")


def ingest(scope: Scope, input: Optional[str], *, messages: Optional[Messages], source: Optional[Mapping[str, Any]],
           observed_at: TimeLike, instructions: Optional[str], k_existing: Optional[int],
           dry_run: Optional[bool], **levels: Optional[str]) -> Call:
    if not input and not messages:
        raise ValueError("ingest needs input text or messages")
    return Call("agentmem_ingest", {**scoped(scope, ALL_LEVELS, **levels), **clean(
        input=input, messages=as_messages(messages), source=source, observed_at=observed_at,
        instructions=instructions, k_existing=k_existing, dry_run=dry_run)}, _rows(IngestAction.from_row))


def enqueue(scope: Scope, input: Optional[str], *, messages: Optional[Messages], source: Optional[Mapping[str, Any]],
            observed_at: TimeLike, instructions: Optional[str], not_before: TimeLike,
            **levels: Optional[str]) -> Call:
    if not input and not messages:
        raise ValueError("enqueue needs input text or messages")
    return Call("agentmem_enqueue", {**scoped(scope, ALL_LEVELS, **levels), **clean(
        input=input, messages=as_messages(messages), source=source, observed_at=observed_at,
        instructions=instructions, not_before=not_before)}, int)


def update(id: int, content: str, *, metadata: Optional[Mapping[str, Any]], embedding: Optional[Sequence[float]],
           importance: Optional[float], kind: Optional[str], entities: Optional[Sequence[Any]],
           source: Optional[Mapping[str, Any]]) -> Call:
    return Call("agentmem_update", clean(id=id, content=content, metadata=metadata, embedding=_vec(embedding),
                                         importance=importance, kind=kind, entities=entities, source=source), int)


def forget(id: int, hard: bool) -> Call:
    return Call("agentmem_forget", clean(id=id, hard=hard or None), bool)


def history(id: int) -> Call:
    return Call("agentmem_history", {"id": id}, _rows(MemoryVersion.from_row))


def entity(scope: Scope, name: str, *, kind: Optional[str], aliases: Optional[Sequence[str]],
           metadata: Optional[Mapping[str, Any]], tenant_id: Optional[str]) -> Call:
    return Call("agentmem_entity", {**scoped(scope, TENANT, tenant_id=tenant_id), **clean(
        name=name, kind=kind, aliases=aliases, metadata=metadata)}, int)


def link(scope: Scope, src: str, relation: str, dst: str, *, weight: Optional[float],
         metadata: Optional[Mapping[str, Any]], src_kind: Optional[str], dst_kind: Optional[str],
         source: Optional[Mapping[str, Any]], valid_from: TimeLike, tenant_id: Optional[str]) -> Call:
    return Call("agentmem_link", {**scoped(scope, TENANT, tenant_id=tenant_id), **clean(
        src=src, relation=relation, dst=dst, weight=weight, metadata=metadata, src_kind=src_kind,
        dst_kind=dst_kind, source=source, valid_from=valid_from)}, int)


def unlink(scope: Scope, src: str, relation: str, dst: str, *, tenant_id: Optional[str]) -> Call:
    return Call("agentmem_unlink", {**scoped(scope, TENANT, tenant_id=tenant_id),
                                    **clean(src=src, relation=relation, dst=dst)}, int)


def queue_stats() -> Call:
    return Call("agentmem_queue_stats", {}, QueueStats.from_rows)


def process_queue(max_items: Optional[int], max_attempts: Optional[int], max_seconds: Optional[int]) -> Call:
    return Call("agentmem_process_queue", clean(max_items=max_items, max_attempts=max_attempts,
                                                max_seconds=max_seconds), _rows(ProcessedItem.from_row))


def enqueue_from_traces(scope: Scope, *, idle: Interval, lookback: Interval, max_conversations: Optional[int],
                        service_name: Optional[str], tenant_id: Optional[str]) -> Call:
    return Call("agentmem_enqueue_from_traces", {**scoped(scope, TENANT, tenant_id=tenant_id), **clean(
        idle=interval(idle), lookback=interval(lookback), max_conversations=max_conversations,
        service_name=service_name)}, int)


# ---------------------------------------------------------------- graph

def cypher(graph: str, query: str, params: Optional[Mapping[str, Any]], as_of: TimeLike) -> Call:
    return Call("graph_cypher", clean(graph=graph, query=query, params=dict(params) if params else None,
                                      as_of=as_of), lambda d: list(d or []))


def cypher_exec(graph: str, query: str, params: Optional[Mapping[str, Any]]) -> Call:
    return Call("graph_cypher_exec", clean(graph=graph, query=query, params=dict(params) if params else None),
                lambda d: list(d or []))


# ---------------------------------------------------------------- traces

def _trace_id(t: str) -> str:
    # accept OTLP hex (32 digits) or uuid text; the server's uuid input takes both
    return t.strip()


def traces_between(from_time: TimeLike, to_time: TimeLike) -> Call:
    return Call("agenttrace_traces_between", clean(from_time=from_time, to_time=to_time),
                lambda d: list(d or []))


def trace_tree(trace_id: str) -> Call:
    return Call("agenttrace_tree", {"trace": _trace_id(trace_id)}, lambda d: list(d or []))


def rollup(bucket: Interval, from_time: TimeLike, to_time: TimeLike) -> Call:
    return Call("agenttrace_rollup", clean(bucket=interval(bucket), from_time=from_time, to_time=to_time),
                lambda d: list(d or []))


def estimate_cost(model: str, input_tokens: int, output_tokens: int, cache_read_tokens: Optional[int],
                  cache_write_tokens: Optional[int]) -> Call:
    return Call("agenttrace_estimate_cost", clean(
        model=model, input_tokens=input_tokens, output_tokens=output_tokens,
        cache_read_tokens=cache_read_tokens, cache_write_tokens=cache_write_tokens),
        lambda d: None if d is None else float(d))


# ---------------------------------------------------------------- OpenTelemetry

OTEL_PROTOCOLS = ("http/protobuf", "http/json", "grpc")


def otel_config(base_url: str, token: Optional[str] = None, *, protocol: str = "http/protobuf",
                endpoint: Optional[str] = None, service_name: Optional[str] = None,
                grpc_port: int = 4317, compression: Optional[str] = None,
                resource_attributes: Optional[Mapping[str, str]] = None,
                apply: bool = False) -> Dict[str, str]:
    """OpenTelemetry exporter settings (environment variables) for the AlohaDB OTLP receiver.

    The receiver is ``POST {base_url}/v1/traces`` (OTLP/HTTP, protobuf or
    JSON) behind ``Authorization: Bearer <pg_restapi.otlp_token>``; with
    ``protocol="grpc"`` the endpoint is the server's gRPC port
    (``pg_restapi.otlp_grpc_port``, ``grpc_port`` here).  ``endpoint``
    overrides the derived URL.  With ``apply=True`` the variables are also
    set in ``os.environ`` (before the OpenTelemetry SDK is initialized).
    """
    if protocol not in OTEL_PROTOCOLS:
        raise ValueError(f"protocol must be one of {', '.join(OTEL_PROTOCOLS)}")
    parts = urlsplit(base_url)
    if endpoint is None:
        if protocol == "grpc":
            host = parts.hostname or "localhost"
            if ":" in host:
                host = f"[{host}]"
            endpoint = urlunsplit((parts.scheme or "http", f"{host}:{grpc_port}", "", "", ""))
        else:
            endpoint = base_url.rstrip("/") + "/v1/traces"
    env = {
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": endpoint,
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": protocol,
        "OTEL_EXPORTER_OTLP_PROTOCOL": protocol,
        "OTEL_TRACES_EXPORTER": "otlp",
    }
    if protocol == "grpc" and endpoint.startswith("http://"):
        env["OTEL_EXPORTER_OTLP_TRACES_INSECURE"] = "true"
    if token:
        env["OTEL_EXPORTER_OTLP_TRACES_HEADERS"] = f"Authorization=Bearer%20{token}"
    if service_name:
        env["OTEL_SERVICE_NAME"] = service_name
    if compression:
        env["OTEL_EXPORTER_OTLP_TRACES_COMPRESSION"] = compression
    if resource_attributes:
        env["OTEL_RESOURCE_ATTRIBUTES"] = ",".join(f"{k}={v}" for k, v in resource_attributes.items())
    if apply:
        os.environ.update(env)
    return env
