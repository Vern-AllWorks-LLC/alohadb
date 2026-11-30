export type OtelProtocol = "http/protobuf" | "http/json" | "grpc";

export interface OtelConfigOptions {
  /** pg_restapi.otlp_token (sent as Authorization: Bearer <token>) */
  token?: string;
  protocol?: OtelProtocol;
  /** overrides the derived endpoint */
  endpoint?: string;
  serviceName?: string;
  /** pg_restapi.otlp_grpc_port for protocol "grpc" (default 4317) */
  grpcPort?: number;
  compression?: "gzip" | "none";
  resourceAttributes?: Record<string, string>;
  /** also set the variables in process.env (Node), before the OpenTelemetry SDK starts */
  apply?: boolean;
}

const PROTOCOLS: OtelProtocol[] = ["http/protobuf", "http/json", "grpc"];

/**
 * OpenTelemetry exporter environment variables for the AlohaDB OTLP receiver:
 * `POST {baseUrl}/v1/traces` (OTLP/HTTP, protobuf or JSON) or, with
 * protocol "grpc", the server's gRPC port.
 */
export function otelConfig(baseUrl: string, opts: OtelConfigOptions = {}): Record<string, string> {
  const protocol = opts.protocol ?? "http/protobuf";
  if (!PROTOCOLS.includes(protocol)) throw new RangeError(`protocol must be one of ${PROTOCOLS.join(", ")}`);
  let endpoint = opts.endpoint;
  if (!endpoint) {
    if (protocol === "grpc") {
      const u = new URL(baseUrl);
      endpoint = `${u.protocol}//${u.hostname.includes(":") && !u.hostname.startsWith("[") ? `[${u.hostname}]` : u.hostname}:${opts.grpcPort ?? 4317}`;
    } else {
      endpoint = baseUrl.replace(/\/+$/, "") + "/v1/traces";
    }
  }
  const env: Record<string, string> = {
    OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: endpoint,
    OTEL_EXPORTER_OTLP_TRACES_PROTOCOL: protocol,
    OTEL_EXPORTER_OTLP_PROTOCOL: protocol,
    OTEL_TRACES_EXPORTER: "otlp",
  };
  if (protocol === "grpc" && endpoint.startsWith("http://")) env.OTEL_EXPORTER_OTLP_TRACES_INSECURE = "true";
  if (opts.token) env.OTEL_EXPORTER_OTLP_TRACES_HEADERS = `Authorization=Bearer%20${opts.token}`;
  if (opts.serviceName) env.OTEL_SERVICE_NAME = opts.serviceName;
  if (opts.compression) env.OTEL_EXPORTER_OTLP_TRACES_COMPRESSION = opts.compression;
  if (opts.resourceAttributes) {
    env.OTEL_RESOURCE_ATTRIBUTES = Object.entries(opts.resourceAttributes).map(([k, v]) => `${k}=${v}`).join(",");
  }
  if (opts.apply) {
    const proc = (globalThis as { process?: { env: Record<string, string | undefined> } }).process;
    if (!proc) throw new Error("apply: process.env is not available in this runtime");
    Object.assign(proc.env, env);
  }
  return env;
}
