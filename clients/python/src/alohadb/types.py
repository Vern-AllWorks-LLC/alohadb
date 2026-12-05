"""Typed results of the AlohaDB API functions.

Graph and trace rows are plain dicts, typed with TypedDicts where the
columns are fixed.  (Agent memory types are in the AlohaDB Pro package.)  Timestamps are parsed into aware
``datetime`` objects (an unparseable value, such as ``infinity``, stays a
string).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional, TypedDict, Union

__all__ = [
    "Scope", "TraceSummary", "TraceSpan", "RollupBucket", "FunctionInfo", "FunctionArg", "parse_timestamp",
]

Timestamp = Union[datetime, str, None]

_FRACTION = re.compile(r"(\.\d+)")


def parse_timestamp(value: Any) -> Timestamp:
    """Parse a PostgreSQL JSON timestamp; returns the input unchanged if it is not one."""
    if not isinstance(value, str):
        return value
    s = value.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    # Python < 3.11 only accepts 3 or 6 fractional digits
    m = _FRACTION.search(s)
    if m:
        frac = m.group(1)[1:]
        s = s[: m.start()] + "." + (frac + "000000")[:6] + s[m.end():]
    # "+02" -> "+02:00"
    if re.search(r"[+-]\d\d$", s):
        s += ":00"
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return value


def _f(row: Mapping[str, Any], key: str, default: Any = None) -> Any:
    v = row.get(key, default)
    return default if v is None else v


@dataclass(frozen=True)
class Scope:
    """The memory scope: tenant / user / agent / session.

    A ``None`` level means "shared at the broader level" (pg_agentmem
    semantics).  With a tenant-bound API key the server fills in
    ``tenant_id`` itself, so it can usually stay ``None``.
    """

    tenant_id: Optional[str] = None
    user_id: Optional[str] = None
    agent_id: Optional[str] = None
    session_id: Optional[str] = None

    def merged(self, **overrides: Optional[str]) -> "Scope":
        """A copy with the given levels replaced (``None`` keeps the current level)."""
        vals = {k: getattr(self, k) for k in ("tenant_id", "user_id", "agent_id", "session_id")}
        for k, v in overrides.items():
            if k not in vals:
                raise TypeError(f"unknown scope level {k!r}")
            if v is not None:
                vals[k] = v
        return Scope(**vals)

    def as_args(self, levels: tuple = ("tenant_id", "user_id", "agent_id", "session_id")) -> Dict[str, str]:
        return {k: getattr(self, k) for k in levels if getattr(self, k) is not None}


class TraceSummary(TypedDict, total=False):
    """A row of agenttrace_traces (one per trace)."""

    trace_id: str
    root_name: str
    service_name: Optional[str]
    start_time: str
    end_time: Optional[str]
    duration_ms: Optional[float]
    span_count: int
    has_error: bool
    error_count: int
    input_tokens: Optional[int]
    output_tokens: Optional[int]
    cache_read_tokens: Optional[int]
    total_tokens: Optional[int]
    est_cost: Optional[float]
    models: Optional[List[str]]
    services: Optional[List[str]]
    conversation_id: Optional[str]
    agent_name: Optional[str]


class TraceSpan(TypedDict, total=False):
    """A row of agenttrace_tree(): one span, depth-first."""

    ord: int
    depth: int
    span_id: int
    parent_span_id: Optional[int]
    path: List[int]
    name: str
    kind: str
    service_name: Optional[str]
    operation: Optional[str]
    model: Optional[str]
    tool_name: Optional[str]
    status_code: str
    start_time: str
    end_time: Optional[str]
    offset_ms: float
    duration_ms: Optional[float]
    self_time_ms: Optional[float]
    input_tokens: Optional[int]
    output_tokens: Optional[int]


class RollupBucket(TypedDict, total=False):
    """A row of agenttrace_rollup()."""

    bucket_start: str
    service_name: Optional[str]
    operation: Optional[str]
    model: Optional[str]
    tool_name: Optional[str]
    span_count: int
    error_count: int
    error_rate: float
    avg_ms: Optional[float]
    p50_ms: Optional[float]
    p95_ms: Optional[float]
    p99_ms: Optional[float]
    input_tokens: Optional[int]
    output_tokens: Optional[int]
    cache_read_tokens: Optional[int]
    est_cost: Optional[float]


class FunctionArg(TypedDict):
    name: str
    type: str
    required: bool


class FunctionInfo(TypedDict):
    """An entry of GET /rpc."""

    schema: str
    name: str
    args: List[FunctionArg]
    returns: str
    set: bool
    description: Optional[str]
