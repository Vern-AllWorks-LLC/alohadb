"""Exceptions raised by the AlohaDB client.

Every error the server reports is an :class:`APIError` carrying the HTTP
status and, when the server sent one, the SQLSTATE, detail and hint of the
underlying PostgreSQL error.  The subclass follows the HTTP status, which
pg_restapi derives from the SQLSTATE:

=====  ===================  ==================================================
HTTP   exception            typical cause
=====  ===================  ==================================================
400    BadRequest           bad argument value / unknown argument / RAISE
401    AuthenticationError  unknown, expired or revoked API key
403    PermissionDenied     missing privilege, other tenant (SQLSTATE 42501)
404    NotFound             unknown function, or no EXECUTE privilege on it
503    RetryableError       serialization failure, deadlock, lock timeout,
                            out of resources (retried automatically)
5xx    ServerError          anything else
=====  ===================  ==================================================
"""

from __future__ import annotations

from typing import Any, Dict, Optional


class AlohaDBError(Exception):
    """Base class of every exception raised by this package."""


class AlohaDBConnectionError(AlohaDBError):
    """The server could not be reached (connection refused, DNS, timeout)."""


class APIError(AlohaDBError):
    """An error response from the server."""

    status: int
    sqlstate: Optional[str]
    detail: Optional[str]
    hint: Optional[str]
    function: Optional[str]
    body: Any

    def __init__(
        self,
        message: str,
        *,
        status: int,
        sqlstate: Optional[str] = None,
        detail: Optional[str] = None,
        hint: Optional[str] = None,
        function: Optional[str] = None,
        body: Any = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.sqlstate = sqlstate
        self.detail = detail
        self.hint = hint
        self.function = function
        self.body = body

    def __str__(self) -> str:
        parts = [self.message]
        if self.sqlstate:
            parts.append(f"(SQLSTATE {self.sqlstate})")
        s = " ".join(parts)
        if self.detail:
            s += f"\nDETAIL: {self.detail}"
        if self.hint:
            s += f"\nHINT: {self.hint}"
        return s

    def __repr__(self) -> str:
        return (f"{type(self).__name__}(status={self.status}, sqlstate={self.sqlstate!r}, "
                f"message={self.message!r})")


class BadRequest(APIError):
    """HTTP 400: invalid input, or the function raised an error."""


class AuthenticationError(APIError):
    """HTTP 401: the API key is unknown, expired or revoked."""


class PermissionDenied(APIError):
    """HTTP 403: the key's role lacks a privilege or is bound to another tenant."""


class NotFound(APIError):
    """HTTP 404: no such function in pg_restapi.rpc_schemas, or no EXECUTE privilege."""


class MethodNotAllowed(APIError):
    """HTTP 405: wrong HTTP method for the endpoint."""


class RetryableError(APIError):
    """HTTP 503: a transient failure (serialization, deadlock, lock, resources).

    The client retries these automatically (``retries=``); this is raised only
    once the retries are used up.
    """


class ServerError(APIError):
    """HTTP 500 or another unexpected status."""


_BY_STATUS = {
    400: BadRequest,
    401: AuthenticationError,
    403: PermissionDenied,
    404: NotFound,
    405: MethodNotAllowed,
    503: RetryableError,
}


def error_from_response(status: int, body: Any, function: Optional[str] = None) -> APIError:
    """Build the exception for an error response (body already JSON-decoded if possible)."""
    data: Dict[str, Any] = body if isinstance(body, dict) else {}
    message = data.get("error")
    if not isinstance(message, str) or not message:
        message = body if isinstance(body, str) and body else f"HTTP {status}"
    cls = _BY_STATUS.get(status, ServerError if status >= 500 else APIError)
    return cls(
        str(message),
        status=status,
        sqlstate=data.get("sqlstate"),
        detail=data.get("detail"),
        hint=data.get("hint"),
        function=function,
        body=body,
    )
