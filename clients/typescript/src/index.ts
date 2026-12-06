export {
  AlohaDB, GraphAPI, TracesAPI, VERSION, PRO_MEMORY_MESSAGE, PRO_EXTRACT_MESSAGE, mergeScope, scopeArgs,
  type ClientOptions, type RpcArgs, type FetchLike, type ScopeLevel,
} from "./client.js";
export {
  AlohaDBError, AlohaDBConnectionError, APIError, BadRequest, AuthenticationError, PermissionDenied, NotFound,
  MethodNotAllowed, RetryableError, ServerError, errorFromResponse, type APIErrorInit,
} from "./errors.js";
export { otelConfig, type OtelConfigOptions, type OtelProtocol } from "./otel.js";
export type * from "./types.js";
