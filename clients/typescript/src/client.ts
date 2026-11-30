import {
  AlohaDBConnectionError, RetryableError, errorFromResponse,
} from "./errors.js";
import {
  decodeFetched, documentFromFile, documentFromText, splitText, type LoadedDocument,
} from "./documents.js";
import { otelConfig, type OtelConfigOptions } from "./otel.js";
import type {
  DocumentResult, FunctionInfo, IngestAction, Json, JsonObject, MemoryVersion, Message, ProcessedItem,
  QueueStats, QueueStatus, RecallHit, RollupBucket, Scope, TimeLike, TraceSpan, TraceSummary,
} from "./types.js";

export const VERSION = "0.1.0";

type FetchLike = (input: string, init?: RequestInit) => Promise<Response>;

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

function vector(v: number[] | undefined): string | undefined {
  return v === undefined ? undefined : "[" + v.map((x) => String(Number(x))).join(",") + "]";
}

function interval(v: string | number | undefined): string | undefined {
  return v === undefined ? undefined : typeof v === "number" ? `${v} seconds` : v;
}

const LEVELS = { tenantId: "tenant_id", userId: "user_id", agentId: "agent_id", sessionId: "session_id" } as const;
type Level = keyof typeof LEVELS;
const ALL: Level[] = ["tenantId", "userId", "agentId", "sessionId"];

function mergeScope(base: Scope, over: Scope): Scope {
  const s: Scope = { ...base };
  for (const k of ALL) if (over[k] !== undefined && over[k] !== null) s[k] = over[k];
  return s;
}

function scopeArgs(base: Scope, over: Scope, levels: Level[] = ALL): Record<string, string> {
  const s = mergeScope(base, over);
  const out: Record<string, string> = {};
  for (const k of levels) if (s[k] !== undefined) out[LEVELS[k]] = s[k]!;
  return out;
}

function rows<T>(data: unknown): T[] {
  return Array.isArray(data) ? (data as T[]) : [];
}

/** Synchronous-style (Promise) client for the AlohaDB HTTP API. */
export class AlohaDB {
  readonly baseUrl: string;
  readonly scope: Scope;
  readonly memory: MemoryAPI;
  readonly graph: GraphAPI;
  readonly traces: TracesAPI;
  private readonly apiKey: string | undefined;
  private readonly timeoutMs: number;
  private readonly retries: number;
  private readonly backoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly headers: Record<string, string>;
  private readonly fetchImpl: FetchLike;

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
    this.memory = new MemoryAPI(this, this.scope);
    this.graph = new GraphAPI(this);
    this.traces = new TracesAPI(this);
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

  /** @internal call with None/undefined dropped */
  async call<T>(fn: string, args: Record<string, unknown>): Promise<T> {
    return (await this.request("POST", this.rpcUrl(fn), fn, clean(args))) as T;
  }

  /** @internal fetch a document URL (no API key is sent) */
  async fetchDocument(url: string): Promise<{ url: string; body: Uint8Array; contentType: string }> {
    let res: Response;
    try {
      res = await this.fetchImpl(url, { headers: { "User-Agent": `alohadb-js/${VERSION}` },
        redirect: "follow", signal: AbortSignal.timeout(this.timeoutMs) });
    } catch (e) {
      throw new AlohaDBConnectionError(`cannot fetch ${url}: ${(e as Error)?.message ?? e}`, { cause: e });
    }
    if (!res.ok) throw new AlohaDBConnectionError(`cannot fetch ${url}: HTTP ${res.status}`);
    return { url: res.url || url, body: new Uint8Array(await res.arrayBuffer()), contentType: res.headers.get("content-type") ?? "" };
  }
}

// ------------------------------------------------------------------ memory

export interface RememberOptions extends Scope {
  kind?: string;
  metadata?: JsonObject;
  /** names, or {name, kind, aliases, role} objects */
  entities?: Json[];
  embedding?: number[];
  importance?: number;
  supersedes?: number;
  source?: JsonObject;
  observedAt?: TimeLike;
}

export interface RecallOptions extends Scope {
  k?: number;
  queryEmbedding?: number[];
  filters?: JsonObject;
  /** shorthand for filters.kinds */
  kinds?: string[];
  asOf?: TimeLike;
  weights?: JsonObject;
  readOnly?: boolean;
}

export interface ContextOptions extends Omit<RecallOptions, "kinds"> {
  tokenBudget?: number;
}

export interface IngestOptions extends Scope {
  messages?: Message[];
  source?: JsonObject;
  observedAt?: TimeLike;
  instructions?: string;
  kExisting?: number;
  dryRun?: boolean;
}

export interface EnqueueOptions extends Scope {
  messages?: Message[];
  source?: JsonObject;
  observedAt?: TimeLike;
  instructions?: string;
  notBefore?: TimeLike;
}

export interface UpdateOptions {
  metadata?: JsonObject;
  embedding?: number[];
  importance?: number;
  kind?: string;
  entities?: Json[];
  source?: JsonObject;
}

export interface LinkOptions {
  weight?: number;
  metadata?: JsonObject;
  srcKind?: string;
  dstKind?: string;
  source?: JsonObject;
  validFrom?: TimeLike;
  tenantId?: string;
}

export interface AddDocumentOptions extends Scope {
  /** plain text, Markdown or HTML */
  text?: string;
  /** local file (Node only) */
  path?: string;
  url?: string;
  title?: string;
  /** document identifier stored in each chunk's source (default: path, URL or content hash) */
  document?: string;
  chunkChars?: number;
  overlapChars?: number;
  /** true (default): agentmem_enqueue each chunk; false: agentmem_ingest now */
  enqueue?: boolean;
  instructions?: string;
  metadata?: JsonObject;
}

/** Agent memory (pg_agentmem), bound to a scope. */
export class MemoryAPI {
  constructor(private readonly c: AlohaDB, readonly scope: Scope) {}

  /** A view whose calls default to this scope (levels not given are inherited). */
  scoped(scope: Scope): MemoryAPI {
    return new MemoryAPI(this.c, mergeScope(this.scope, scope));
  }

  /** Store a memory; returns its id (identical content in the scope returns the existing id). */
  async remember(content: string, o: RememberOptions = {}): Promise<number> {
    return this.c.call<number>("agentmem_remember", {
      ...scopeArgs(this.scope, o), content, kind: o.kind, metadata: o.metadata, entities: o.entities,
      embedding: vector(o.embedding), importance: o.importance, supersedes: o.supersedes, source: o.source,
      observed_at: o.observedAt,
    });
  }

  /** Hybrid recall, best first, with every per-signal score. */
  async recall(query?: string, o: RecallOptions = {}): Promise<RecallHit[]> {
    const filters: JsonObject = { ...(o.filters ?? {}) };
    if (o.kinds?.length) filters.kinds = o.kinds;
    return rows<RecallHit>(await this.c.call("agentmem_recall", {
      ...scopeArgs(this.scope, o), query, k: o.k, query_embedding: vector(o.queryEmbedding),
      filters: Object.keys(filters).length ? filters : undefined, as_of: o.asOf, weights: o.weights,
      read_only: o.readOnly,
    }));
  }

  /** The relevant memories as one prompt-ready text block ("" when none). */
  async context(query?: string, o: ContextOptions = {}): Promise<string> {
    const r = await this.c.call<string | null>("agentmem_context", {
      ...scopeArgs(this.scope, o), query, token_budget: o.tokenBudget, k: o.k,
      query_embedding: vector(o.queryEmbedding), filters: o.filters, as_of: o.asOf, weights: o.weights,
      read_only: o.readOnly,
    });
    return r ?? "";
  }

  /** Extract memories from text or messages now; returns the actions. */
  async ingest(input?: string, o: IngestOptions = {}): Promise<IngestAction[]> {
    if (!input && !o.messages) throw new TypeError("ingest needs input text or messages");
    return rows<IngestAction>(await this.c.call("agentmem_ingest", {
      ...scopeArgs(this.scope, o), input, messages: o.messages, source: o.source, observed_at: o.observedAt,
      instructions: o.instructions, k_existing: o.kExisting, dry_run: o.dryRun,
    }));
  }

  /** Queue text or messages for background extraction; returns the queue id. */
  async enqueue(input?: string, o: EnqueueOptions = {}): Promise<number> {
    if (!input && !o.messages) throw new TypeError("enqueue needs input text or messages");
    return this.c.call<number>("agentmem_enqueue", {
      ...scopeArgs(this.scope, o), input, messages: o.messages, source: o.source, observed_at: o.observedAt,
      instructions: o.instructions, not_before: o.notBefore,
    });
  }

  /** Supersede a memory with new content; returns the new id. */
  async update(id: number, content: string, o: UpdateOptions = {}): Promise<number> {
    return this.c.call<number>("agentmem_update", {
      id, content, metadata: o.metadata, embedding: vector(o.embedding), importance: o.importance, kind: o.kind,
      entities: o.entities, source: o.source,
    });
  }

  /** Forget a memory (soft by default; hard deletes every version). False if not found. */
  async forget(id: number, o: { hard?: boolean } = {}): Promise<boolean> {
    return this.c.call<boolean>("agentmem_forget", { id, hard: o.hard || undefined });
  }

  /** Every version of a memory, oldest first. */
  async history(id: number): Promise<MemoryVersion[]> {
    return rows<MemoryVersion>(await this.c.call("agentmem_history", { id }));
  }

  async entity(name: string, o: { kind?: string; aliases?: string[]; metadata?: JsonObject; tenantId?: string } = {}): Promise<number> {
    return this.c.call<number>("agentmem_entity", {
      ...scopeArgs(this.scope, o, ["tenantId"]), name, kind: o.kind, aliases: o.aliases, metadata: o.metadata,
    });
  }

  async link(src: string, relation: string, dst: string, o: LinkOptions = {}): Promise<number> {
    return this.c.call<number>("agentmem_link", {
      ...scopeArgs(this.scope, o, ["tenantId"]), src, relation, dst, weight: o.weight, metadata: o.metadata,
      src_kind: o.srcKind, dst_kind: o.dstKind, source: o.source, valid_from: o.validFrom,
    });
  }

  async unlink(src: string, relation: string, dst: string, o: { tenantId?: string } = {}): Promise<number> {
    return this.c.call<number>("agentmem_unlink", { ...scopeArgs(this.scope, o, ["tenantId"]), src, relation, dst });
  }

  async queueStats(): Promise<QueueStats> {
    const statuses = rows<QueueStatus>(await this.c.call("agentmem_queue_stats", {}));
    const count = (s: string) => statuses.filter((x) => x.status === s).reduce((a, x) => a + Number(x.items), 0);
    return { statuses, pending: count("pending"), done: count("done"), failed: count("failed"),
      total: statuses.reduce((a, x) => a + Number(x.items), 0) };
  }

  async processQueue(o: { maxItems?: number; maxAttempts?: number; maxSeconds?: number } = {}): Promise<ProcessedItem[]> {
    return rows<ProcessedItem>(await this.c.call("agentmem_process_queue", {
      max_items: o.maxItems, max_attempts: o.maxAttempts, max_seconds: o.maxSeconds,
    }));
  }

  /** Queue idle conversations recorded by pg_agenttrace; intervals as SQL text ("10 minutes") or seconds. */
  async enqueueFromTraces(o: { idle?: string | number; lookback?: string | number; maxConversations?: number;
    serviceName?: string; tenantId?: string } = {}): Promise<number> {
    return this.c.call<number>("agentmem_enqueue_from_traces", {
      ...scopeArgs(this.scope, o, ["tenantId"]), idle: interval(o.idle), lookback: interval(o.lookback),
      max_conversations: o.maxConversations, service_name: o.serviceName,
    });
  }

  /**
   * Turn a document into memories: read `text`, `url` or `path` (Node),
   * reduce HTML to text, split into overlapping chunks on paragraph
   * boundaries and queue each chunk (or ingest it now with enqueue: false).
   * Each chunk's source is {document, chunk, chunks, title, url} plus metadata.
   */
  async addDocument(o: AddDocumentOptions): Promise<DocumentResult> {
    const given = [o.text, o.path, o.url].filter((x) => x !== undefined).length;
    if (given !== 1) throw new TypeError("give exactly one of text, path or url");
    let doc: LoadedDocument;
    if (o.text !== undefined) doc = await documentFromText(o.text, { title: o.title, document: o.document });
    else if (o.path !== undefined) doc = await documentFromFile(o.path, { title: o.title, document: o.document });
    else {
      const f = await this.c.fetchDocument(o.url!);
      doc = await decodeFetched(f.url, f.body, f.contentType, { title: o.title, document: o.document ?? o.url });
    }
    const chunks = splitText(doc.text, o.chunkChars ?? 2000, o.overlapChars ?? 200);
    const enqueue = o.enqueue ?? true;
    const res: DocumentResult = { document: doc.document, title: doc.title, chunks: chunks.length, queueIds: [], actions: [] };
    const header = doc.title ? `Document: ${doc.title}\n\n` : "";
    for (let i = 0; i < chunks.length; i++) {
      const source: JsonObject = { ...(o.metadata ?? {}), document: doc.document, chunk: i, chunks: chunks.length };
      if (doc.title) source.title = doc.title;
      if (doc.url) source.url = doc.url;
      const scope: Scope = { tenantId: o.tenantId, userId: o.userId, agentId: o.agentId, sessionId: o.sessionId };
      if (enqueue) res.queueIds.push(await this.enqueue(header + chunks[i], { ...scope, source, instructions: o.instructions }));
      else res.actions.push(...(await this.ingest(header + chunks[i], { ...scope, source, instructions: o.instructions })));
    }
    return res;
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
