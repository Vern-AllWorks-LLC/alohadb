import {
  AlohaDBConnectionError, RetryableError, errorFromResponse,
} from "./errors.js";
import { otelConfig, type OtelConfigOptions } from "./otel.js";
import type {
  FunctionInfo, Json, JsonObject, RollupBucket, Scope, TimeLike, TraceSpan, TraceSummary,
} from "./types.js";

export const VERSION = "0.2.0";

export const PRO_MEMORY_MESSAGE = "db.memory needs AlohaDB Pro: install @alohadb/pro and import AlohaDB from it";
export const PRO_EXTRACT_MESSAGE = "db.extract needs AlohaDB Pro: install @alohadb/pro and import AlohaDB from it";

export type FetchLike = (input: string, init?: RequestInit) => Promise<Response>;

export interface ClientOptions extends Scope {
  /** pg_restapi base URL, e.g. http://db-host:8432 (default: env ALOHADB_URL) */
  baseUrl?: string;
  /** API key "ak_..." (default: env ALOHADB_API_KEY) */
  apiKey?: string;
  /** per-request timeout in ms (default 30000) */
  timeoutMs?: number;
  /** retries for HTTP 503 and connection failures (default 3) */
  retries?: number;
  /** first backoff delay in ms, doubled per retry with jitter (default 500) */
  backoffMs?: number;
  maxBackoffMs?: number;
  headers?: Record<string, string>;
  /** custom fetch (default: globalThis.fetch) */
  fetch?: FetchLike;
}

/** Arguments are sent as given; undefined values are dropped (so the SQL default applies). */
export type RpcArgs = Record<string, unknown>;

const RETRY_CODES = new Set(["ECONNREFUSED", "ENOTFOUND", "EAI_AGAIN", "UND_ERR_CONNECT_TIMEOUT", "EHOSTUNREACH",
  "ENETUNREACH"]);

function env(name: string): string | undefined {
  const proc = (globalThis as { process?: { env: Record<string, string | undefined> } }).process;
  return proc?.env?.[name];
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** Drop undefined/null, convert Dates to ISO strings. */
function clean(args: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(args)) {
    if (v === undefined || v === null) continue;
    out[k] = v instanceof Date ? v.toISOString() : v;
  }
  return out;
}

function interval(v: string | number | undefined): string | undefined {
  return v === undefined ? undefined : typeof v === "number" ? `${v} seconds` : v;
}

const LEVELS = { tenantId: "tenant_id", userId: "user_id", agentId: "agent_id", sessionId: "session_id" } as const;
/** A scope level: tenantId, userId, agentId or sessionId. */
export type ScopeLevel = keyof typeof LEVELS;
const ALL: ScopeLevel[] = ["tenantId", "userId", "agentId", "sessionId"];

/** For extension packages: `base` with the levels set in `over` replacing its own. */
export function mergeScope(base: Scope, over: Scope): Scope {
  const s: Scope = { ...base };
  for (const k of ALL) if (over[k] !== undefined && over[k] !== null) s[k] = over[k];
  return s;
}

/**
 * For extension packages: the merged scope as SQL argument names
 * ({tenant_id, user_id, agent_id, session_id}), limited to `levels`.
 */
export function scopeArgs(base: Scope, over: Scope, levels: ScopeLevel[] = ALL): Record<string, string> {
  const s = mergeScope(base, over);
  const out: Record<string, string> = {};
  for (const k of levels) if (s[k] !== undefined) out[LEVELS[k]] = s[k]!;
  return out;
}

function rows<T>(data: unknown): T[] {
  return Array.isArray(data) ? (data as T[]) : [];
}

/**
 * Synchronous-style (Promise) client for the AlohaDB HTTP API.
 *
 * Extension packages (such as @alohadb/pro) subclass it and use `call()`,
 * `fetchImpl`, `timeoutMs`, `mergeScope()` and `scopeArgs()`.
 */
export class AlohaDB {
  readonly baseUrl: string;
  readonly scope: Scope;
  readonly graph: GraphAPI;
  readonly traces: TracesAPI;
  private readonly apiKey: string | undefined;
  /** per-request timeout in ms (for extension packages) */
  protected readonly timeoutMs: number;
  private readonly retries: number;
  private readonly backoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly headers: Record<string, string>;
  /** the fetch in use (for extension packages) */
  protected readonly fetchImpl: FetchLike;

  constructor(opts: ClientOptions = {}) {
    const base = opts.baseUrl ?? env("ALOHADB_URL");
    if (!base) throw new Error("baseUrl is required (or set ALOHADB_URL), e.g. http://db-host:8432");
    this.baseUrl = base.replace(/\/+$/, "");
    this.apiKey = opts.apiKey ?? env("ALOHADB_API_KEY");
    this.timeoutMs = opts.timeoutMs ?? 30000;
    this.retries = Math.max(0, opts.retries ?? 3);
    this.backoffMs = opts.backoffMs ?? 500;
    this.maxBackoffMs = opts.maxBackoffMs ?? 8000;
    const f = opts.fetch ?? (globalThis.fetch as FetchLike | undefined);
    if (!f) throw new Error("no fetch available: use Node >= 18 or pass options.fetch");
    this.fetchImpl = f;
    this.headers = { Accept: "application/json", ...(opts.headers ?? {}) };
    if (this.apiKey) this.headers.Authorization = `Bearer ${this.apiKey}`;
    this.scope = mergeScope({}, opts);
    this.graph = new GraphAPI(this);
    this.traces = new TracesAPI(this);
  }

  /**
   * Agent memory is part of AlohaDB Pro: this throws.  `AlohaDB` from
   * @alohadb/pro overrides it with the memory API.
   */
  get memory(): unknown {
    throw new Error(PRO_MEMORY_MESSAGE);
  }

  /** Document extraction is part of AlohaDB Pro: this throws (overridden in @alohadb/pro). */
  get extract(): unknown {
    throw new Error(PRO_EXTRACT_MESSAGE);
  }

  private rpcUrl(fn: string): string {
    if (!fn || fn.includes("/")) throw new TypeError(`invalid function name ${JSON.stringify(fn)}`);
    return `${this.baseUrl}/rpc/${encodeURIComponent(fn)}`;
  }

  private delay(attempt: number, res?: Response): number {
    const ra = res?.headers.get("retry-after");
    if (ra && Number.isFinite(Number(ra))) return Math.min(Number(ra) * 1000, this.maxBackoffMs);
    const d = Math.min(this.backoffMs * 2 ** attempt, this.maxBackoffMs);
    return d * (0.5 + Math.random() / 2);
  }

  /** @internal */
  async request(method: "GET" | "POST", url: string, fn: string | null, body?: unknown): Promise<unknown> {
    for (let attempt = 0; ; attempt++) {
      let res: Response | undefined;
      try {
        res = await this.fetchImpl(url, {
          method,
          headers: body === undefined ? this.headers : { ...this.headers, "Content-Type": "application/json" },
          body: body === undefined ? undefined : JSON.stringify(body),
          signal: AbortSignal.timeout(this.timeoutMs),
        });
      } catch (e) {
        const code = (e as { cause?: { code?: string } })?.cause?.code;
        if (code && RETRY_CODES.has(code) && attempt < this.retries) {
          await sleep(this.delay(attempt));
          continue;
        }
        throw new AlohaDBConnectionError(`cannot reach ${url}: ${(e as Error)?.message ?? e}${code ? ` (${code})` : ""}`,
          { cause: e });
      }
      const text = await res.text();
      let data: unknown = null;
      if (text) {
        try { data = JSON.parse(text); } catch { data = text; }
      }
      if (res.ok) return data;
      const err = errorFromResponse(res.status, data, fn);
      if (err instanceof RetryableError && attempt < this.retries) {
        await sleep(this.delay(attempt, res));
        continue;
      }
      throw err;
    }
  }

  /**
   * Call any function in pg_restapi.rpc_schemas with named arguments.  Returns
   * the decoded JSON: an array of row objects for set-returning functions,
   * the value for scalar ones, null for void.  `null` values are sent as SQL
   * NULL; leave an argument out (or undefined) to use the function's default.
   */
  async rpc<T = Json>(fn: string, args: RpcArgs = {}): Promise<T> {
    const body: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(args)) if (v !== undefined) body[k] = v instanceof Date ? v.toISOString() : v;
    return (await this.request("POST", this.rpcUrl(fn), fn, body)) as T;
  }

  /** GET /rpc: the functions this key may call. */
  async functions(): Promise<FunctionInfo[]> {
    return (await this.request("GET", `${this.baseUrl}/rpc`, null)) as FunctionInfo[];
  }

  /**
   * For extension packages: POST /rpc/<fn> with undefined and null arguments
   * dropped (so the SQL default applies) and Dates sent as ISO strings.
   */
  async call<T>(fn: string, args: Record<string, unknown>): Promise<T> {
    return (await this.request("POST", this.rpcUrl(fn), fn, clean(args))) as T;
  }
}

// ------------------------------------------------------------------ graph

/** OpenCypher over pg_graph property graphs. */
export class GraphAPI {
  constructor(private readonly c: AlohaDB) {}

  /** Read-only Cypher (graph_cypher): one object per row keyed by the RETURN aliases. */
  async cypher<T = JsonObject>(graph: string, query: string, params?: JsonObject, o: { asOf?: TimeLike } = {}): Promise<T[]> {
    return rows<T>(await this.c.call("graph_cypher", { graph, query, params, as_of: o.asOf }));
  }

  /** Cypher that may write (CREATE / MERGE / SET / DELETE): RETURN rows or update counters. */
  async cypherExec<T = JsonObject>(graph: string, query: string, params?: JsonObject): Promise<T[]> {
    return rows<T>(await this.c.call("graph_cypher_exec", { graph, query, params }));
  }
}

// ------------------------------------------------------------------ traces

/**
 * Agent trace analysis (pg_agenttrace).  The functions are in schema
 * agenttrace: add it to pg_restapi.rpc_schemas and grant the key's role
 * agenttrace.agenttrace_grant_reader(role).
 */
export class TracesAPI {
  constructor(private readonly c: AlohaDB) {}

  async between(from: TimeLike, to: TimeLike): Promise<TraceSummary[]> {
    return rows<TraceSummary>(await this.c.call("agenttrace_traces_between", { from_time: from, to_time: to }));
  }

  async recent(minutes = 60): Promise<TraceSummary[]> {
    const now = Date.now();
    return this.between(new Date(now - minutes * 60000), new Date(now + 1000));
  }

  async tree(traceId: string): Promise<TraceSpan[]> {
    return rows<TraceSpan>(await this.c.call("agenttrace_tree", { trace: traceId.trim() }));
  }

  /** bucket as SQL interval text ("5 minutes") or seconds. */
  async rollup(bucket: string | number, from: TimeLike, to: TimeLike): Promise<RollupBucket[]> {
    return rows<RollupBucket>(await this.c.call("agenttrace_rollup", { bucket: interval(bucket), from_time: from, to_time: to }));
  }

  async estimateCost(model: string, inputTokens: number, outputTokens: number,
    o: { cacheReadTokens?: number; cacheWriteTokens?: number } = {}): Promise<number | null> {
    const r = await this.c.call<number | string | null>("agenttrace_estimate_cost", {
      model, input_tokens: inputTokens, output_tokens: outputTokens, cache_read_tokens: o.cacheReadTokens,
      cache_write_tokens: o.cacheWriteTokens,
    });
    return r === null ? null : Number(r);
  }

  /** OpenTelemetry exporter env vars for this server's OTLP receiver. */
  otelConfig(opts: OtelConfigOptions = {}): Record<string, string> {
    return otelConfig(this.c.baseUrl, opts);
  }
}
