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

from .types import Scope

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
