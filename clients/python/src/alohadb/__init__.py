"""AlohaDB client SDK: agent memory, Cypher graphs and agent traces over HTTP.

>>> from alohadb import AlohaDB
>>> db = AlohaDB("http://db-host:8432", api_key="ak_...", user_id="u42")
>>> db.memory.remember("Ada prefers morning meetings", kind="preference")
>>> print(db.memory.context("When should I meet Ada?"))
"""

from ._calls import otel_config
from ._version import __version__
from .client import (AlohaDB, AsyncAlohaDB, AsyncGraphAPI, AsyncMemoryAPI, AsyncTracesAPI, GraphAPI, MemoryAPI,
                     TracesAPI)
from .documents import UnsupportedDocument, html_to_text, split_text
from .errors import (AlohaDBConnectionError, AlohaDBError, APIError, AuthenticationError, BadRequest,
                     MethodNotAllowed, NotFound, PermissionDenied, RetryableError, ServerError)
from .types import (DocumentResult, FunctionInfo, IngestAction, Memory, MemoryVersion, ProcessedItem, QueueStats,
                    QueueStatus, RecallHit, RollupBucket, Scope, TraceSpan, TraceSummary)

__all__ = [
    "__version__", "AlohaDB", "AsyncAlohaDB", "MemoryAPI", "AsyncMemoryAPI", "GraphAPI", "AsyncGraphAPI",
    "TracesAPI", "AsyncTracesAPI", "otel_config", "html_to_text", "split_text", "UnsupportedDocument",
    "AlohaDBError", "AlohaDBConnectionError", "APIError", "BadRequest", "AuthenticationError",
    "PermissionDenied", "NotFound", "MethodNotAllowed", "RetryableError", "ServerError",
    "Scope", "Memory", "RecallHit", "MemoryVersion", "IngestAction", "QueueStats", "QueueStatus",
    "ProcessedItem", "DocumentResult", "TraceSummary", "TraceSpan", "RollupBucket", "FunctionInfo",
]
