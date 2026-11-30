"""Typed results of the AlohaDB API functions.

Memory results are dataclasses (attribute access, ``.raw`` keeps the row as
the server sent it); graph and trace rows are plain dicts, typed with
TypedDicts where the columns are fixed.  Timestamps are parsed into aware
``datetime`` objects (an unparseable value, such as ``infinity``, stays a
string).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Mapping, Optional, TypedDict, Union

__all__ = [
    "Scope", "Memory", "RecallHit", "MemoryVersion", "IngestAction", "QueueStatus",
    "QueueStats", "ProcessedItem", "DocumentResult", "TraceSummary", "TraceSpan",
    "RollupBucket", "FunctionInfo", "FunctionArg", "parse_timestamp",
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


@dataclass
class Memory:
    """A memory as returned by recall (without the scores)."""

    id: int
    kind: str
    content: str
    metadata: Dict[str, Any] = field(default_factory=dict)
    valid_from: Timestamp = None
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "Memory":
        return cls(id=row["id"], kind=_f(row, "kind", "fact"), content=_f(row, "content", ""),
                   metadata=_f(row, "metadata", {}), valid_from=parse_timestamp(row.get("valid_from")),
                   raw=dict(row))


@dataclass
class RecallHit(Memory):
    """A recalled memory with its fused score and every per-signal score."""

    score: float = 0.0
    semantic: Optional[float] = None
    keyword: Optional[float] = None
    graph: Optional[float] = None
    recency: Optional[float] = None
    importance: Optional[float] = None

    @property
    def scores(self) -> Dict[str, Optional[float]]:
        """The per-signal scores as a dict."""
        return {"semantic": self.semantic, "keyword": self.keyword, "graph": self.graph,
                "recency": self.recency, "importance": self.importance}

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "RecallHit":
        return cls(id=row["id"], kind=_f(row, "kind", "fact"), content=_f(row, "content", ""),
                   metadata=_f(row, "metadata", {}), valid_from=parse_timestamp(row.get("valid_from")),
                   score=_f(row, "score", 0.0), semantic=row.get("semantic"), keyword=row.get("keyword"),
                   graph=row.get("graph"), recency=row.get("recency"), importance=row.get("importance"),
                   raw=dict(row))


@dataclass
class MemoryVersion:
    """One version in a memory's history (agentmem_history)."""

    version: int
    memory_id: int
    kind: str
    content: str
    metadata: Dict[str, Any]
    importance: Optional[float]
    valid_from: Timestamp
    valid_to: Timestamp
    superseded_by: Optional[int]
    forgotten_at: Timestamp
    is_current: bool
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "MemoryVersion":
        return cls(version=row["version"], memory_id=row["memory_id"], kind=_f(row, "kind", "fact"),
                   content=_f(row, "content", ""), metadata=_f(row, "metadata", {}),
                   importance=row.get("importance"), valid_from=parse_timestamp(row.get("valid_from")),
                   valid_to=parse_timestamp(row.get("valid_to")), superseded_by=row.get("superseded_by"),
                   forgotten_at=parse_timestamp(row.get("forgotten_at")),
                   is_current=bool(row.get("is_current")), raw=dict(row))


@dataclass
class IngestAction:
    """One action proposed (dry run) or applied by agentmem_ingest.

    ``action`` is one of add, duplicate, update, unchanged, delete, none,
    link, unlink or skipped; for link/unlink ``memory_id`` is the relation id.
    """

    action: str
    memory_id: Optional[int]
    previous_id: Optional[int]
    kind: Optional[str]
    content: Optional[str]
    importance: Optional[float]
    reason: Optional[str]
    raw: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "IngestAction":
        return cls(action=row["action"], memory_id=row.get("memory_id"), previous_id=row.get("previous_id"),
                   kind=row.get("kind"), content=row.get("content"), importance=row.get("importance"),
                   reason=row.get("reason"), raw=dict(row))


@dataclass
class QueueStatus:
    """Queue items in one status (pending / done / failed)."""

    status: str
    items: int
    oldest: Timestamp
    newest: Timestamp

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "QueueStatus":
        return cls(status=row["status"], items=int(row.get("items") or 0),
                   oldest=parse_timestamp(row.get("oldest")), newest=parse_timestamp(row.get("newest")))


@dataclass
class QueueStats:
    """agentmem_queue_stats(): item counts per status, for the caller's tenant."""

    statuses: List[QueueStatus] = field(default_factory=list)

    def count(self, status: str) -> int:
        return sum(s.items for s in self.statuses if s.status == status)

    @property
    def pending(self) -> int:
        return self.count("pending")

    @property
    def done(self) -> int:
        return self.count("done")

    @property
    def failed(self) -> int:
        return self.count("failed")

    @property
    def total(self) -> int:
        return sum(s.items for s in self.statuses)

    @classmethod
    def from_rows(cls, rows: List[Mapping[str, Any]]) -> "QueueStats":
        return cls([QueueStatus.from_row(r) for r in rows or []])


@dataclass
class ProcessedItem:
    """One queue item worked by agentmem_process_queue()."""

    queue_id: int
    status: str
    actions: int
    error: Optional[str]

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> "ProcessedItem":
        return cls(queue_id=row["queue_id"], status=row["status"], actions=int(row.get("actions") or 0),
                   error=row.get("error"))


@dataclass
class DocumentResult:
    """What add_document() did: queue ids (enqueue=True) or applied actions."""

    document: str
    title: Optional[str]
    chunks: int
    queue_ids: List[int] = field(default_factory=list)
    actions: List[IngestAction] = field(default_factory=list)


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
