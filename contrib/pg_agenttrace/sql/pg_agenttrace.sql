-- pg_agenttrace regression test
CREATE EXTENSION pg_agenttrace;
SET TimeZone = 'UTC';
SET search_path = agenttrace, public;
\set VERBOSITY terse
-- the fixtures use fixed dates; lift the automatic-partitioning window
-- (tested separately below) so the test does not depend on today's date
SET agenttrace.auto_partition_past_days = 1000000;
SET agenttrace.auto_partition_future_days = 1000000;

-- ---------------------------------------------------------------
-- Id helpers
-- ---------------------------------------------------------------
SELECT agenttrace_span_id('0000000000000001') AS one,
       agenttrace_span_id('ffffffffffffffff') AS minus_one,
       agenttrace_span_id('7FFFFFFFFFFFFFFF') AS max_int8,
       agenttrace_span_id('8000000000000000') AS min_int8,
       agenttrace_span_id('') AS empty,
       agenttrace_span_id('0000000000000000') AS zero;
SELECT agenttrace_span_hex(agenttrace_span_id(h)) = lower(h) AS roundtrip
  FROM (VALUES ('eee19b7ec3c1b174'), ('ffffffffffffff01'), ('0000000000000001'), ('8000000000000000')) v(h);
SELECT agenttrace_trace_id('5b8efff798038103d269b633813fc60c') AS trace,
       agenttrace_trace_hex(agenttrace_trace_id('5B8EFFF798038103D269B633813FC60C')) AS hex;
-- base64 ids (non-standard but seen in the wild) are accepted
SELECT agenttrace_trace_id('W47/95gDgQPSabYzgT/GDA==') = agenttrace_trace_id('5b8efff798038103d269b633813fc60c') AS b64_trace,
       agenttrace_span_hex(agenttrace_span_id('7uGbfsPBsXQ=')) AS b64_span;
SELECT agenttrace_span_id('xyz');
SELECT agenttrace_trace_id('5b8efff798038103');

-- ---------------------------------------------------------------
-- OTLP/JSON ingest: three resources, GenAI agent spans, a remote
-- service span, a span on the previous day, legacy field names.
-- ---------------------------------------------------------------
CREATE TEMP TABLE payload AS SELECT $json$
{"resourceSpans": [
 {"resource": {"attributes": [
    {"key": "service.name", "value": {"stringValue": "travel-agent"}},
    {"key": "telemetry.sdk.language", "value": {"stringValue": "python"}}]},
  "scopeSpans": [{
   "scope": {"name": "openai.agents", "version": "0.4.2"},
   "spans": [
    {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "eee19b7ec3c1b174", "parentSpanId": "",
     "name": "invoke_agent planner", "kind": 1,
     "startTimeUnixNano": "1795860000000000000", "endTimeUnixNano": "1795860005000000000",
     "attributes": [
      {"key": "gen_ai.operation.name", "value": {"stringValue": "invoke_agent"}},
      {"key": "gen_ai.agent.name", "value": {"stringValue": "planner"}},
      {"key": "gen_ai.agent.id", "value": {"stringValue": "agt_1"}},
      {"key": "gen_ai.conversation.id", "value": {"stringValue": "conv-42"}},
      {"key": "gen_ai.provider.name", "value": {"stringValue": "openai"}},
      {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-x"}},
      {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "1500"}},
      {"key": "gen_ai.usage.output_tokens", "value": {"intValue": "300"}}],
     "status": {}},
    {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "a1b2c3d4e5f60718", "parentSpanId": "eee19b7ec3c1b174",
     "name": "chat gpt-x", "kind": "SPAN_KIND_CLIENT",
     "startTimeUnixNano": "1795860000100000000", "endTimeUnixNano": "1795860001100000000",
     "attributes": [
      {"key": "gen_ai.operation.name", "value": {"stringValue": "chat"}},
      {"key": "gen_ai.provider.name", "value": {"stringValue": "openai"}},
      {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-x"}},
      {"key": "gen_ai.response.model", "value": {"stringValue": "gpt-x-2026-01"}},
      {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "1000"}},
      {"key": "gen_ai.usage.output_tokens", "value": {"intValue": 200}},
      {"key": "gen_ai.usage.cache_read.input_tokens", "value": {"intValue": "400"}},
      {"key": "gen_ai.conversation.id", "value": {"stringValue": "conv-42"}}],
     "status": {"code": 0}},
    {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "0102030405060708", "parentSpanId": "eee19b7ec3c1b174",
     "name": "execute_tool search_flights", "kind": 1,
     "startTimeUnixNano": 1795860001200000000, "endTimeUnixNano": 1795860002200000000,
     "attributes": [
      {"key": "gen_ai.operation.name", "value": {"stringValue": "execute_tool"}},
      {"key": "gen_ai.tool.name", "value": {"stringValue": "search_flights"}},
      {"key": "gen_ai.tool.call.id", "value": {"stringValue": "call_1"}}]},
    {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "0102030405060710", "parentSpanId": "eee19b7ec3c1b174",
     "name": "execute_tool search_hotels", "kind": 1,
     "startTimeUnixNano": "1795860001500000000", "endTimeUnixNano": "1795860002500000000",
     "attributes": [
      {"key": "gen_ai.operation.name", "value": {"stringValue": "execute_tool"}},
      {"key": "gen_ai.tool.name", "value": {"stringValue": "search_hotels"}}]},
    {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "a1b2c3d4e5f60719", "parentSpanId": "eee19b7ec3c1b174",
     "name": "chat gpt-x", "kind": 3,
     "startTimeUnixNano": "1795860002300000000", "endTimeUnixNano": "1795860003300000000",
     "attributes": [
      {"key": "gen_ai.operation.name", "value": {"stringValue": "chat"}},
      {"key": "gen_ai.provider.name", "value": {"stringValue": "openai"}},
      {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-x"}},
      {"key": "gen_ai.response.model", "value": {"stringValue": "gpt-x-2026-01"}},
      {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "500"}},
      {"key": "gen_ai.usage.output_tokens", "value": {"intValue": "100"}}]},
    {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "0102030405060709", "parentSpanId": "eee19b7ec3c1b174",
     "name": "execute_tool book_hotel", "kind": 1,
     "startTimeUnixNano": "1795860003400000000", "endTimeUnixNano": "1795860004900000000",
     "attributes": [
      {"key": "gen_ai.operation.name", "value": {"stringValue": "execute_tool"}},
      {"key": "gen_ai.tool.name", "value": {"stringValue": "book_hotel"}}],
     "events": [{"timeUnixNano": "1795860004900000000", "name": "exception",
                 "attributes": [{"key": "exception.type", "value": {"stringValue": "TimeoutError"}},
                                {"key": "exception.message", "value": {"stringValue": "upstream timeout"}}]}],
     "status": {"code": 2, "message": "upstream timeout"}}
   ]}]},
 {"resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "flight-api"}}]},
  "scopeSpans": [{
   "scope": {"name": "io.opentelemetry.http"},
   "spans": [
    {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "ffffffffffffff01", "parentSpanId": "0102030405060708",
     "name": "GET /flights", "kind": "SPAN_KIND_SERVER",
     "startTimeUnixNano": "1795860001300000000", "endTimeUnixNano": "1795860002100000000",
     "attributes": [
      {"key": "http.response.status_code", "value": {"intValue": "200"}},
      {"key": "tags", "value": {"arrayValue": {"values": [{"stringValue": "a"}, {"intValue": "2"}, {"boolValue": true}]}}},
      {"key": "details", "value": {"kvlistValue": {"values": [
          {"key": "retry", "value": {"doubleValue": 0.5}},
          {"key": "raw", "value": {"bytesValue": "AQID"}},
          {"key": "nested", "value": {"arrayValue": {"values": [{"kvlistValue": {"values": [{"key": "x", "value": {"intValue": "-7"}}]}}]}}}]}}},
      {"key": "empty", "value": {}}],
     "links": [{"traceId": "0AF7651916CD43DD8448EB211C80319C", "spanId": "B7AD6B7169203331",
                "attributes": [{"key": "link.kind", "value": {"stringValue": "follows"}}]}],
     "status": {"code": "STATUS_CODE_OK"}}
   ]}]},
 {"resource": {"attributes": [
    {"key": "service.name", "value": {"stringValue": "support-bot"}},
    {"key": "session.id", "value": {"stringValue": "sess-9"}}]},
  "instrumentationLibrarySpans": [{
   "instrumentationLibrary": {"name": "legacy"},
   "spans": [
    {"traceId": "0af7651916cd43dd8448eb211c80319c", "spanId": "b7ad6b7169203331",
     "name": "chat claude-test-1", "kind": 3,
     "startTimeUnixNano": "1795823940000000000", "endTimeUnixNano": "1795823942000000000",
     "attributes": [
      {"key": "gen_ai.system", "value": {"stringValue": "anthropic"}},
      {"key": "gen_ai.operation.name", "value": {"stringValue": "chat"}},
      {"key": "gen_ai.request.model", "value": {"stringValue": "claude-test-1"}},
      {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "2000"}},
      {"key": "gen_ai.usage.output_tokens", "value": {"intValue": "50"}},
      {"key": "gen_ai.usage.cache_read_input_tokens", "value": {"intValue": "1500"}}],
     "status": {"code": "STATUS_CODE_OK"}}
   ]}]}
]}
$json$::jsonb AS p;

SELECT agenttrace_ingest_otlp(p) AS inserted FROM payload;
-- idempotent: the same batch again inserts nothing
SELECT agenttrace_ingest_otlp(p) AS inserted_again FROM payload;
SELECT count(*) FROM agenttrace_spans;
SELECT agenttrace_ingest_otlp('{}') AS empty_request, agenttrace_ingest_otlp('{"resourceSpans": []}') AS no_spans;

-- partitions were created on demand, one per UTC day
SELECT partition, range_start, range_end FROM agenttrace_partitions ORDER BY range_start;
SELECT tableoid::regclass AS partition, count(*) FROM agenttrace_spans GROUP BY 1 ORDER BY 1;
-- partitions inherit the parent's column compression
SELECT bool_and(c.attcompression = p.attcompression) AS same_compression
  FROM pg_attribute p
  JOIN pg_attribute c ON c.attname = p.attname
 WHERE p.attrelid = 'agenttrace_spans'::regclass
   AND c.attrelid = 'agenttrace_spans_p20261128'::regclass
   AND p.attname IN ('attributes', 'resource', 'events', 'links');

SELECT agenttrace_span_hex(span_id) AS span, agenttrace_span_hex(parent_span_id) AS parent,
       name, kind, status_code, service_name, scope_name, scope_version
  FROM agenttrace_spans ORDER BY start_unix_nano, span_id;

SELECT agenttrace_span_hex(span_id) AS span, operation, provider, request_model, response_model, model,
       input_tokens AS in_tok, output_tokens AS out_tok, cache_read_tokens AS cache_tok,
       tool_name, tool_call_id, conversation_id, agent_name, agent_id, error_type
  FROM agenttrace_spans ORDER BY start_unix_nano, span_id;

SELECT start_time, end_time, start_unix_nano, duration_ns, duration_ms, status_message
  FROM agenttrace_spans WHERE span_id = agenttrace_span_id('0102030405060709');

-- AnyValue flattening, links, events
SELECT jsonb_pretty(attributes) AS attributes, links
  FROM agenttrace_spans WHERE span_id = agenttrace_span_id('ffffffffffffff01');
SELECT events FROM agenttrace_spans WHERE span_id = agenttrace_span_id('0102030405060709');
SELECT resource FROM agenttrace_spans WHERE span_id = agenttrace_span_id('b7ad6b7169203331');

-- invalid input is rejected as a whole
SELECT agenttrace_ingest_otlp('{"resourceSpans": [{"scopeSpans": [{"spans": [
  {"traceId": "not-hex", "spanId": "0000000000000001", "name": "x", "startTimeUnixNano": "1795860000000000000"}]}]}]}');
SELECT agenttrace_ingest_otlp('{"resourceSpans": [{"scopeSpans": [{"spans": [
  {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "0000000000000099", "name": "x"}]}]}]}');
SELECT agenttrace_ingest_otlp('[1, 2]');
SELECT agenttrace_ingest_otlp('{"resourceSpans": 5}');

-- ---------------------------------------------------------------
-- Span tree and self time
-- ---------------------------------------------------------------
SELECT ord, depth, repeat('  ', depth) || name AS span, service_name, offset_ms, duration_ms, self_time_ms
  FROM agenttrace_tree('5b8efff798038103d269b633813fc60c');
SELECT path = ARRAY[agenttrace_span_id('eee19b7ec3c1b174'), agenttrace_span_id('0102030405060708'),
                    agenttrace_span_id('ffffffffffffff01')] AS path_ok
  FROM agenttrace_tree('5b8efff798038103d269b633813fc60c') WHERE depth = 2;

-- ---------------------------------------------------------------
-- Traces, pricing and cost (the pricing table ships empty)
-- ---------------------------------------------------------------
SELECT count(*) AS pricing_rows FROM agenttrace_model_pricing;
SELECT agenttrace_trace_hex(trace_id) AS trace, root_name, service_name, start_time, duration_ms,
       span_count, has_error, error_count, input_tokens, output_tokens, cache_read_tokens,
       total_tokens, est_cost, models, services, conversation_id, agent_name
  FROM agenttrace_traces ORDER BY start_time;

-- illustrative test prices, not vendor prices
INSERT INTO agenttrace_model_pricing (model_pattern, input_per_mtok, output_per_mtok, cache_read_per_mtok)
VALUES ('gpt-x%', 2, 8, 0.5),
       ('gpt-x-2026%', 3, 12, NULL),
       ('claude-%', 1, 5, 0.1);
SELECT agenttrace_estimate_cost('gpt-x-2026-01', 1000, 200, 400) AS c1,
       agenttrace_estimate_cost('gpt-x', 1000, 200) AS c2,
       agenttrace_estimate_cost('unknown-model', 1000, 200) AS c3,
       agenttrace_estimate_cost('gpt-x', NULL, NULL) AS c4;
SELECT agenttrace_trace_hex(trace_id) AS trace, input_tokens, output_tokens, est_cost
  FROM agenttrace_traces ORDER BY start_time;
SELECT agenttrace_trace_hex(trace_id) AS trace, span_count
  FROM agenttrace_traces_between('2026-11-28 00:00+00', '2026-11-29 00:00+00');

-- ---------------------------------------------------------------
-- Rollup
-- ---------------------------------------------------------------
SELECT * FROM agenttrace_rollup('1 hour', '2026-11-27', '2026-11-29');
SELECT bucket_start, sum(span_count) AS spans, sum(error_count) AS errors
  FROM agenttrace_rollup('1 day', '2026-11-01', '2026-12-01') GROUP BY 1 ORDER BY 1;

-- ---------------------------------------------------------------
-- Direct SQL ingest
-- ---------------------------------------------------------------
SELECT agenttrace_ingest_span('5b8efff798038103d269b633813fc60c', '00000000000000aa', 'chat gpt-x',
         '2026-11-28 10:00:04.95+00', '2026-11-28 10:00:04.99+00',
         parent_span_id => 'eee19b7ec3c1b174',
         attributes => '{"gen_ai.operation.name": "chat", "gen_ai.request.model": "gpt-x", "gen_ai.usage.input_tokens": 10, "gen_ai.usage.output_tokens": 5}',
         service_name => 'travel-agent', kind => 'client') AS inserted;
SELECT agenttrace_ingest_span('5b8efff798038103d269b633813fc60c', '00000000000000aa', 'chat gpt-x',
         '2026-11-28 10:00:04.95+00') AS inserted_again;
SELECT name, kind, model, input_tokens, output_tokens, duration_ms, service_name
  FROM agenttrace_spans WHERE span_id = 170;
SELECT agenttrace_ingest_span('5b8efff798038103d269b633813fc60c', '00000000000000ab', 'x', '2026-11-28 11:00+00', kind => 'bogus');
SELECT agenttrace_ingest_span('5b8efff798038103d269b633813fc60c', '00000000000000ab', 'x', '2026-11-28 11:00+00', status_code => 'failed');

-- ---------------------------------------------------------------
-- Partition management and retention
-- ---------------------------------------------------------------
SELECT agenttrace_ensure_partitions('2026-11-27', '2026-11-30') AS created;
SELECT agenttrace_ensure_partitions('2026-11-27', '2026-11-30') AS created_again;
SELECT agenttrace_ingest_span('11111111111111111111111111111111', '0000000000000001', 'old', '2000-01-01 12:00+00');
SELECT agenttrace_drop_partitions('20 years') AS dropped;
SELECT count(*) AS partitions, min(range_start) AS first_day FROM agenttrace_partitions;
-- with auto partitioning off a missing day is an error
SET agenttrace.auto_partition = off;
SELECT agenttrace_ingest_span('11111111111111111111111111111111', '0000000000000002', 'old', '2000-01-02 12:00+00');
RESET agenttrace.auto_partition;

-- ---------------------------------------------------------------
-- Graph registration (pg_graph is optional)
-- ---------------------------------------------------------------
SELECT agenttrace_register_graph('traces');
CREATE EXTENSION pg_graph SCHEMA public;
SELECT agenttrace_register_graph('traces');
SELECT agenttrace_register_graph('traces');   -- idempotent
SELECT count(*) AS vertices FROM agenttrace_span_vertices;
SELECT count(*) AS edges FROM agenttrace_span_edges;
-- descendants of the root span
SELECT b.depth, v.name
  FROM agenttrace_span_vertices r,
       public.graph_bfs('traces', r.vertex_id, 5) b
  JOIN agenttrace_span_vertices v ON v.vertex_id = b.vertex
 WHERE r.span_id = agenttrace_span_id('eee19b7ec3c1b174')
 ORDER BY b.depth, v.name;
-- new spans are added to the graph at ingest time
SELECT agenttrace_ingest_span('5b8efff798038103d269b633813fc60c', '00000000000000ac', 'late child',
         '2026-11-28 10:00:04.96+00', parent_span_id => '00000000000000aa');
SELECT p.name AS parent, c.name AS child
  FROM agenttrace_span_edges e
  JOIN agenttrace_span_vertices p ON p.vertex_id = e.parent_vertex
  JOIN agenttrace_span_vertices c ON c.vertex_id = e.child_vertex
 WHERE c.span_id = 172;

-- ---------------------------------------------------------------
-- Bounded automatic partitioning (untrusted OTLP clients)
-- ---------------------------------------------------------------
RESET agenttrace.auto_partition_past_days;
RESET agenttrace.auto_partition_future_days;
CREATE FUNCTION pg_temp.sqlstate_of(cmd text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN EXECUTE cmd; RETURN 'ok';
EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE; END $$;
-- far in the past / future: rejected with 22023 (HTTP 400 at the receiver)
SELECT pg_temp.sqlstate_of(format($q$SELECT agenttrace_ingest_span('44444444444444444444444444444444',
         '0000000000000001', 'ancient', %L)$q$, now() - interval '400 days')) AS too_old,
       pg_temp.sqlstate_of(format($q$SELECT agenttrace_ingest_span('44444444444444444444444444444444',
         '0000000000000002', 'future', %L)$q$, now() + interval '30 days')) AS too_new;
-- one batch may not create more than auto_partition_max_new (4) days
-- (fixed days well away from the partitions created above, so the result
-- does not depend on today's date)
SET agenttrace.auto_partition_past_days = 1000000;
CREATE FUNCTION pg_temp.days_payload(ndays int) RETURNS jsonb LANGUAGE sql AS $$
SELECT jsonb_build_object('resourceSpans', jsonb_build_array(jsonb_build_object('scopeSpans',
       jsonb_build_array(jsonb_build_object('spans', jsonb_agg(jsonb_build_object(
         'traceId', lpad(to_hex(1000 + i), 32, '0'), 'spanId', lpad(to_hex(i + 1), 16, '0'),
         'name', 'd' || i,
         'startTimeUnixNano', ((extract(epoch FROM timestamptz '2026-10-15 12:00+00' - i * interval '1 day') * 1e9)::bigint)::text)))))))
  FROM generate_series(1, ndays) i $$;
SELECT pg_temp.sqlstate_of(format('SELECT agenttrace_ingest_otlp(%L)', pg_temp.days_payload(6))) AS six_new_days;
SELECT count(*) AS spans_from_rejected_batch FROM agenttrace_spans WHERE name ~ '^d[0-9]+$';
SET agenttrace.auto_partition_max_new = 10;
SELECT agenttrace_ingest_otlp(pg_temp.days_payload(6)) AS six_days_allowed;
RESET agenttrace.auto_partition_max_new;
RESET agenttrace.auto_partition_past_days;
-- a day partly covered by a foreign partition gets its gaps filled
SET agenttrace.auto_partition_past_days = 1000000;
SET agenttrace.auto_partition_future_days = 1000000;
CREATE TABLE agenttrace.foreign_half PARTITION OF agenttrace.agenttrace_spans
  FOR VALUES FROM ('2030-01-05 06:00+00') TO ('2030-01-05 12:00+00');
SELECT agenttrace_ingest_span('55555555555555555555555555555555', '0000000000000001', 'evening',
         '2030-01-05 18:00+00') AS gap_ingest,
       agenttrace_ingest_span('55555555555555555555555555555555', '0000000000000002', 'night',
         '2030-01-05 01:00+00') AS gap_ingest_early;
SELECT partition, range_start, range_end FROM agenttrace_partitions
 WHERE range_start >= '2030-01-05' AND range_start < '2030-01-06' ORDER BY range_start;

-- ---------------------------------------------------------------
-- Privileges: nothing for PUBLIC; writer and reader roles
-- ---------------------------------------------------------------
CREATE ROLE regress_agenttrace_writer;
CREATE ROLE regress_agenttrace_reader;
CREATE ROLE regress_agenttrace_nobody;
SELECT agenttrace_grant_writer('regress_agenttrace_writer');
SELECT agenttrace_grant_reader('regress_agenttrace_reader');
SET ROLE regress_agenttrace_nobody;
SELECT count(*) FROM agenttrace.agenttrace_spans;
SELECT agenttrace.agenttrace_ingest_otlp('{}');
RESET ROLE;
SET ROLE regress_agenttrace_writer;
SELECT agenttrace.agenttrace_ingest_span('22222222222222222222222222222222', '0000000000000001', 'by writer',
         '2026-11-28 12:00+00') AS writer_ingest;
SELECT count(*) FROM agenttrace.agenttrace_spans;
RESET ROLE;
SET ROLE regress_agenttrace_reader;
SELECT count(*) AS reader_sees FROM agenttrace.agenttrace_spans;
SELECT count(*) AS traces FROM agenttrace.agenttrace_traces;
SELECT count(*) AS tree_rows FROM agenttrace.agenttrace_tree('5b8efff798038103d269b633813fc60c');
SELECT agenttrace.agenttrace_ingest_otlp('{}');
RESET ROLE;

-- (runs last: it also drops the fixture partitions)
-- retention keeps the vertices of spans whose partition is kept, even
-- when they are older than the cutoff
-- span at today 00:00:01 UTC, cutoff at today 00:00:02 UTC: today's
-- partition is kept (it ends tomorrow) although the span is older
SELECT agenttrace_ingest_span('33333333333333333333333333333333', '0000000000000001', 'recent',
         date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + interval '1 second') AS recent_ingest;
SELECT count(*) AS dropped_today
  FROM agenttrace_drop_partitions(now() - (date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
                                           + interval '2 seconds'))
 WHERE agenttrace_drop_partitions = agenttrace_partition_name((now() AT TIME ZONE 'UTC')::date);
SELECT count(*) AS recent_vertex_kept FROM agenttrace_span_vertices
 WHERE trace_id = '33333333-3333-3333-3333-333333333333';

-- cleanup
DROP EXTENSION pg_graph;
DROP EXTENSION pg_agenttrace;
SELECT count(*) AS leftover_tables FROM pg_class WHERE relname LIKE 'agenttrace_spans%';
DROP SCHEMA agenttrace;
DROP ROLE regress_agenttrace_writer, regress_agenttrace_reader, regress_agenttrace_nobody;
