"""AlohaDB client SDK: function calls, Cypher graphs and agent traces over HTTP.

>>> from alohadb import AlohaDB
>>> db = AlohaDB("http://db-host:8432", api_key="ak_...")
>>> db.graph.cypher("memory", "MATCH (e:Entity) RETURN e.name AS name LIMIT 5")
>>> db.rpc("my_function", x=1)

Agent memory and LLM document extraction are AlohaDB Pro features: the
``alohadb-pro`` package extends these clients with ``memory`` and ``extract``.
"""

from ._calls import otel_config
from ._version import __version__
from .client import AlohaDB, AsyncAlohaDB, AsyncGraphAPI, AsyncTracesAPI, GraphAPI, TracesAPI
from .errors import (AlohaDBConnectionError, AlohaDBError, APIError, AuthenticationError, BadRequest,
                     MethodNotAllowed, NotFound, PermissionDenied, RetryableError, ServerError)
from .types import FunctionInfo, RollupBucket, Scope, TraceSpan, TraceSummary

__all__ = [
    "__version__", "AlohaDB", "AsyncAlohaDB", "GraphAPI", "AsyncGraphAPI", "TracesAPI", "AsyncTracesAPI",
    "otel_config", "AlohaDBError", "AlohaDBConnectionError", "APIError", "BadRequest", "AuthenticationError",
    "PermissionDenied", "NotFound", "MethodNotAllowed", "RetryableError", "ServerError",
    "Scope", "TraceSummary", "TraceSpan", "RollupBucket", "FunctionInfo",
]
