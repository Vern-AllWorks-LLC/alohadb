/**
 * Errors raised by the AlohaDB client.
 *
 * Server errors are {@link APIError}s carrying the HTTP status and, when the
 * server sent them, the SQLSTATE, detail and hint of the PostgreSQL error.
 * The subclass follows the HTTP status (400 BadRequest, 401
 * AuthenticationError, 403 PermissionDenied, 404 NotFound, 405
 * MethodNotAllowed, 503 RetryableError, other 5xx ServerError).
 */

export class AlohaDBError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** The server could not be reached (connection refused, DNS failure, timeout). */
export class AlohaDBConnectionError extends AlohaDBError {}

export interface APIErrorInit {
  status: number;
  sqlstate?: string | null;
  detail?: string | null;
  hint?: string | null;
  functionName?: string | null;
  body?: unknown;
}

/** An error response from the server. */
export class APIError extends AlohaDBError {
  readonly status: number;
  readonly sqlstate: string | null;
  readonly detail: string | null;
  readonly hint: string | null;
  readonly functionName: string | null;
  readonly body: unknown;

  constructor(message: string, init: APIErrorInit) {
    super(message);
    this.status = init.status;
    this.sqlstate = init.sqlstate ?? null;
    this.detail = init.detail ?? null;
    this.hint = init.hint ?? null;
    this.functionName = init.functionName ?? null;
    this.body = init.body;
  }

  override toString(): string {
    let s = `${this.name}: ${this.message}`;
    if (this.sqlstate) s += ` (SQLSTATE ${this.sqlstate})`;
    if (this.detail) s += `\nDETAIL: ${this.detail}`;
    if (this.hint) s += `\nHINT: ${this.hint}`;
    return s;
  }
}

/** HTTP 400: invalid input, or the function raised an error. */
export class BadRequest extends APIError {}
/** HTTP 401: the API key is unknown, expired or revoked. */
export class AuthenticationError extends APIError {}
/** HTTP 403: the key's role lacks a privilege or is bound to another tenant (SQLSTATE 42501). */
export class PermissionDenied extends APIError {}
/** HTTP 404: no such function in pg_restapi.rpc_schemas, or no EXECUTE privilege on it. */
export class NotFound extends APIError {}
/** HTTP 405: wrong HTTP method. */
export class MethodNotAllowed extends APIError {}
/** HTTP 503: transient failure (serialization, deadlock, lock timeout, resources); retried automatically. */
export class RetryableError extends APIError {}
/** HTTP 500 or another unexpected 5xx status. */
export class ServerError extends APIError {}

const BY_STATUS: Record<number, typeof APIError> = {
  400: BadRequest,
  401: AuthenticationError,
  403: PermissionDenied,
  404: NotFound,
  405: MethodNotAllowed,
  503: RetryableError,
};

/** Build the error for a response (body already JSON-decoded when possible). */
export function errorFromResponse(status: number, body: unknown, functionName?: string | null): APIError {
  const data = body && typeof body === "object" && !Array.isArray(body) ? (body as Record<string, unknown>) : {};
  let message = typeof data.error === "string" && data.error ? data.error : "";
  if (!message) message = typeof body === "string" && body ? body : `HTTP ${status}`;
  const Cls = BY_STATUS[status] ?? (status >= 500 ? ServerError : APIError);
  return new Cls(message, {
    status,
    sqlstate: typeof data.sqlstate === "string" ? data.sqlstate : null,
    detail: typeof data.detail === "string" ? data.detail : null,
    hint: typeof data.hint === "string" ? data.hint : null,
    functionName: functionName ?? null,
    body,
  });
}
