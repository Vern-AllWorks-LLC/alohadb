/**
 * Result types.  Rows keep the column names the server sends (snake_case);
 * timestamps are ISO 8601 strings.
 *
 * Note: 64-bit integers above 2^53 (pg_agenttrace span ids) lose precision
 * in JavaScript numbers; use agenttrace_span_hex() through rpc() when you need
 * exact span ids.
 */

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type JsonObject = { [key: string]: Json };
export type TimeLike = string | Date;

/** The memory scope.  With a tenant-bound API key the server fills in tenantId itself. */
export interface Scope {
  tenantId?: string;
  userId?: string;
  agentId?: string;
  sessionId?: string;
}

export interface Message {
  role: string;
  content: string | Json;
  [key: string]: Json | undefined;
}

/** A memory as returned by recall, without the scores. */
export interface Memory {
  id: number;
  kind: string;
  content: string;
  metadata: JsonObject;
  valid_from: string;
}

/** A recalled memory with the fused score and each signal's score. */
export interface RecallHit extends Memory {
  score: number;
  semantic: number | null;
  keyword: number | null;
  graph: number | null;
  recency: number | null;
  importance: number | null;
}

export interface MemoryVersion {
  version: number;
  memory_id: number;
  kind: string;
  content: string;
  metadata: JsonObject;
  importance: number | null;
  valid_from: string;
  valid_to: string | null;
  superseded_by: number | null;
  forgotten_at: string | null;
  is_current: boolean;
}

/** add, duplicate, update, unchanged, delete, none, link, unlink or skipped. */
export interface IngestAction {
  action: string;
  memory_id: number | null;
  previous_id: number | null;
  kind: string | null;
  content: string | null;
  importance: number | null;
  reason: string | null;
}

export interface QueueStatus {
  status: string;
  items: number;
  oldest: string | null;
  newest: string | null;
}

export interface QueueStats {
  statuses: QueueStatus[];
  pending: number;
  done: number;
  failed: number;
  total: number;
}

export interface ProcessedItem {
  queue_id: number;
  status: string;
  actions: number;
  error: string | null;
}

export interface DocumentResult {
  document: string;
  title: string | null;
  chunks: number;
  queueIds: number[];
  actions: IngestAction[];
}

export interface TraceSummary {
  trace_id: string;
  root_name: string;
  service_name: string | null;
  start_time: string;
  end_time: string | null;
  duration_ms: number | null;
  span_count: number;
  has_error: boolean;
  error_count: number;
  input_tokens: number | null;
  output_tokens: number | null;
  cache_read_tokens: number | null;
  total_tokens: number | null;
  est_cost: number | null;
  models: string[] | null;
  services: string[] | null;
  conversation_id: string | null;
  agent_name: string | null;
}

export interface TraceSpan {
  ord: number;
  depth: number;
  span_id: number;
  parent_span_id: number | null;
  path: number[];
  name: string;
  kind: string;
  service_name: string | null;
  operation: string | null;
  model: string | null;
  tool_name: string | null;
  status_code: string;
  start_time: string;
  end_time: string | null;
  offset_ms: number;
  duration_ms: number | null;
  self_time_ms: number | null;
  input_tokens: number | null;
  output_tokens: number | null;
}

export interface RollupBucket {
  bucket_start: string;
  service_name: string | null;
  operation: string | null;
  model: string | null;
  tool_name: string | null;
  span_count: number;
  error_count: number;
  error_rate: number;
  avg_ms: number | null;
  p50_ms: number | null;
  p95_ms: number | null;
  p99_ms: number | null;
  input_tokens: number | null;
  output_tokens: number | null;
  cache_read_tokens: number | null;
  est_cost: number | null;
}

export interface FunctionInfo {
  schema: string;
  name: string;
  args: { name: string; type: string; required: boolean }[];
  returns: string;
  set: boolean;
  description: string | null;
}
