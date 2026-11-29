/* contrib/pg_agenttrace/pg_agenttrace--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_agenttrace" to load this file. \quit

-- ================================================================
-- pg_agenttrace: a store for AI agent traces (OpenTelemetry spans,
-- including the GenAI semantic conventions).
--
-- * agenttrace_spans is RANGE-partitioned by start_time into UTC days
--   named agenttrace_spans_pYYYYMMDD.  Ingest creates missing days on
--   demand (there is no DEFAULT partition); agenttrace_ensure_partitions()
--   pre-creates them and agenttrace_drop_partitions() applies retention.
-- * Ids: the 128-bit trace id is stored as uuid, the 64-bit span ids as
--   bigint (the 8 bytes reinterpreted as a signed integer; lossless).
-- * Nothing is granted to PUBLIC; see agenttrace_grant_writer/reader().
-- ================================================================

-- ================================================================
-- Spans
-- ================================================================

CREATE TABLE @extschema@.agenttrace_spans (
    trace_id           uuid        NOT NULL,
    span_id            bigint      NOT NULL,
    parent_span_id     bigint,
    trace_state        text,
    name               text        NOT NULL,
    kind               text        NOT NULL DEFAULT 'internal',
    start_time         timestamptz NOT NULL,
    end_time           timestamptz,
    start_unix_nano    bigint      NOT NULL,
    end_unix_nano      bigint,
    duration_ns        bigint,
    duration_ms        double precision
                       GENERATED ALWAYS AS (duration_ns::float8 / 1000000) STORED,
    status_code        text        NOT NULL DEFAULT 'unset',
    status_message     text,
    service_name       text,
    scope_name         text,
    scope_version      text,
    -- GenAI semantic conventions (gen_ai.*)
    operation          text,
    provider           text,
    request_model      text,
    response_model     text,
    model              text
                       GENERATED ALWAYS AS (coalesce(response_model, request_model)) STORED,
    input_tokens       bigint,
    output_tokens      bigint,
    cache_read_tokens  bigint,
    cache_write_tokens bigint,
    tool_name          text,
    tool_call_id       text,
    conversation_id    text,
    agent_name         text,
    agent_id           text,
    error_type         text,
    -- everything, flattened to plain jsonb
    attributes         jsonb       NOT NULL DEFAULT '{}',
    resource           jsonb       NOT NULL DEFAULT '{}',
    events             jsonb,
    links              jsonb,
    ingested_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (trace_id, span_id, start_time),
    CHECK (kind IN ('unspecified', 'internal', 'server', 'client', 'producer', 'consumer')),
    CHECK (status_code IN ('unset', 'ok', 'error'))
) PARTITION BY RANGE (start_time);

-- The primary key already serves lookups by trace_id.
CREATE INDEX agenttrace_spans_start_brin ON @extschema@.agenttrace_spans
    USING brin (start_time);
CREATE INDEX agenttrace_spans_conversation_idx ON @extschema@.agenttrace_spans
    (conversation_id, start_time) WHERE conversation_id IS NOT NULL;
CREATE INDEX agenttrace_spans_model_idx ON @extschema@.agenttrace_spans
    (model, start_time) WHERE model IS NOT NULL;
CREATE INDEX agenttrace_spans_service_idx ON @extschema@.agenttrace_spans
    (service_name, start_time);

-- lz4 for the large columns when the server was built with it.
DO $$
BEGIN
    ALTER TABLE @extschema@.agenttrace_spans
        ALTER COLUMN attributes SET COMPRESSION lz4,
        ALTER COLUMN resource SET COMPRESSION lz4,
        ALTER COLUMN events SET COMPRESSION lz4,
        ALTER COLUMN links SET COMPRESSION lz4,
        ALTER COLUMN status_message SET COMPRESSION lz4;
EXCEPTION WHEN OTHERS THEN
    NULL;       -- server without lz4: keep the default (pglz)
END
$$;

COMMENT ON TABLE @extschema@.agenttrace_spans IS
'OpenTelemetry spans, partitioned by UTC day of start_time (agenttrace_spans_pYYYYMMDD)';
COMMENT ON COLUMN @extschema@.agenttrace_spans.span_id IS
'64-bit span id as signed bigint; agenttrace_span_hex() gives the OTLP hex form';
COMMENT ON COLUMN @extschema@.agenttrace_spans.input_tokens IS
'gen_ai.usage.input_tokens (per the semantic conventions this includes cached input tokens)';

-- ================================================================
-- Model pricing (empty by default: no vendor prices are shipped)
-- ================================================================

CREATE TABLE @extschema@.agenttrace_model_pricing (
    model_pattern        text    PRIMARY KEY,
    input_per_mtok       numeric NOT NULL CHECK (input_per_mtok >= 0),
    output_per_mtok      numeric NOT NULL CHECK (output_per_mtok >= 0),
    cache_read_per_mtok  numeric CHECK (cache_read_per_mtok >= 0),
    cache_write_per_mtok numeric CHECK (cache_write_per_mtok >= 0),
    priority             integer NOT NULL DEFAULT 0,
    note                 text
);

COMMENT ON TABLE @extschema@.agenttrace_model_pricing IS
'Prices per 1M tokens; model_pattern is a LIKE pattern matched against the span model (highest priority, then longest pattern wins)';

SELECT pg_catalog.pg_extension_config_dump('@extschema@.agenttrace_model_pricing', '');

-- ================================================================
-- Graph side tables (filled only after agenttrace_register_graph()).
-- pg_graph needs a single-column bigint vertex key with a PK, which a
-- partitioned table cannot provide, so vertices get surrogate ids.
-- ================================================================

CREATE TABLE @extschema@.agenttrace_graphs (
    graph_name    text        PRIMARY KEY,
    registered_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE @extschema@.agenttrace_span_vertices (
    vertex_id      bigint      GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    trace_id       uuid        NOT NULL,
    span_id        bigint      NOT NULL,
    parent_span_id bigint,
    start_time     timestamptz NOT NULL,
    name           text,
    service_name   text,
    operation      text,
    UNIQUE (trace_id, span_id)
);

CREATE TABLE @extschema@.agenttrace_span_edges (
    child_vertex  bigint PRIMARY KEY,
    parent_vertex bigint NOT NULL,
    trace_id      uuid   NOT NULL
);
CREATE INDEX agenttrace_span_edges_parent_idx
    ON @extschema@.agenttrace_span_edges (parent_vertex);

SELECT pg_catalog.pg_extension_config_dump('@extschema@.agenttrace_graphs', '');
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agenttrace_span_vertices', '');
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agenttrace_span_edges', '');

-- ================================================================
-- Id helpers
-- ================================================================

-- Slow path: validate, accept base64 too (some exporters send it).
CREATE FUNCTION @extschema@._hex_id(v text, nbytes int, what text)
RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE
AS $$
DECLARE
    b bytea;
BEGIN
    IF v ~ ('^[0-9a-fA-F]{' || nbytes * 2 || '}$') THEN
        RETURN pg_catalog.lower(v);
    END IF;
    IF v ~ '^[A-Za-z0-9+/]+=*$' THEN
        BEGIN
            b := pg_catalog.decode(v, 'base64');
        EXCEPTION WHEN OTHERS THEN
            b := NULL;
        END;
        IF b IS NOT NULL AND pg_catalog.length(b) = nbytes THEN
            RETURN pg_catalog.encode(b, 'hex');
        END IF;
    END IF;
    RAISE EXCEPTION 'invalid % id "%"', what, v
        USING ERRCODE = 'invalid_parameter_value',
              HINT = pg_catalog.format('Expected %s hex digits (OTLP/JSON encodes ids as hex).', nbytes * 2);
END;
$$;

CREATE FUNCTION @extschema@.agenttrace_span_id(hex text)
RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$
    SELECT CASE WHEN hex = '' OR hex = '0000000000000000' THEN NULL
                ELSE ('x' || CASE WHEN hex ~ '^[0-9a-fA-F]{16}$' THEN hex
                                  ELSE @extschema@._hex_id(hex, 8, 'span') END
                     )::bit(64)::bigint
           END
$$;

CREATE FUNCTION @extschema@.agenttrace_span_hex(span_id bigint)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT pg_catalog.lpad(pg_catalog.to_hex(span_id), 16, '0') $$;

CREATE FUNCTION @extschema@.agenttrace_trace_id(hex text)
RETURNS uuid
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$
    SELECT CASE WHEN hex = '' OR hex = '00000000000000000000000000000000' THEN NULL
                WHEN hex ~ '^[0-9a-fA-F]{32}$' THEN hex::uuid
                WHEN hex ~ '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
                     THEN hex::uuid
                ELSE @extschema@._hex_id(hex, 16, 'trace')::uuid
           END
$$;

CREATE FUNCTION @extschema@.agenttrace_trace_hex(trace_id uuid)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT pg_catalog.replace(trace_id::text, '-', '') $$;

COMMENT ON FUNCTION @extschema@.agenttrace_span_id(text) IS
'OTLP span id (16 hex digits) -> bigint; empty or all-zero -> NULL';
COMMENT ON FUNCTION @extschema@.agenttrace_span_hex(bigint) IS
'bigint span id -> OTLP hex form (16 lowercase hex digits)';
COMMENT ON FUNCTION @extschema@.agenttrace_trace_id(text) IS
'OTLP trace id (32 hex digits) -> uuid; empty or all-zero -> NULL';
COMMENT ON FUNCTION @extschema@.agenttrace_trace_hex(uuid) IS
'uuid trace id -> OTLP hex form (32 lowercase hex digits)';

-- ================================================================
-- OTLP/JSON decoding helpers
-- ================================================================

-- x if it is a JSON array, else an empty array (tolerates null/absent).
CREATE FUNCTION @extschema@._arr(x jsonb)
RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'array' THEN x ELSE '[]'::jsonb END $$;

-- int64 that may be a JSON number or a JSON string (proto3 JSON).
CREATE FUNCTION @extschema@._int8(x jsonb)
RETURNS bigint
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT CASE pg_catalog.jsonb_typeof(x)
             WHEN 'number' THEN pg_catalog.trunc(x::numeric)::bigint
             WHEN 'string' THEN CASE WHEN (x #>> '{}') ~ '^\s*-?[0-9]+(\.[0-9]*)?\s*$'
                                     THEN pg_catalog.trunc((x #>> '{}')::numeric)::bigint END
           END
$$;

-- Unix nanoseconds -> timestamptz (exact to the microsecond).
CREATE FUNCTION @extschema@._nanos_ts(n bigint)
RETURNS timestamptz
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT timestamptz '1970-01-01 00:00:00+00' + (n / 1000) * interval '1 microsecond' $$;

-- UTC day of a Unix-nanosecond timestamp.
CREATE FUNCTION @extschema@._nanos_day(n bigint)
RETURNS date
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT date '1970-01-01' + pg_catalog.floor(n / 86400000000000.0)::int $$;

CREATE FUNCTION @extschema@._kind(k jsonb)
RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT CASE pg_catalog.upper(k #>> '{}')
             WHEN '1' THEN 'internal' WHEN 'SPAN_KIND_INTERNAL' THEN 'internal' WHEN 'INTERNAL' THEN 'internal'
             WHEN '2' THEN 'server'   WHEN 'SPAN_KIND_SERVER'   THEN 'server'   WHEN 'SERVER'   THEN 'server'
             WHEN '3' THEN 'client'   WHEN 'SPAN_KIND_CLIENT'   THEN 'client'   WHEN 'CLIENT'   THEN 'client'
             WHEN '4' THEN 'producer' WHEN 'SPAN_KIND_PRODUCER' THEN 'producer' WHEN 'PRODUCER' THEN 'producer'
             WHEN '5' THEN 'consumer' WHEN 'SPAN_KIND_CONSUMER' THEN 'consumer' WHEN 'CONSUMER' THEN 'consumer'
             ELSE 'unspecified'
           END
$$;

CREATE FUNCTION @extschema@._status(c jsonb)
RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT CASE pg_catalog.upper(c #>> '{}')
             WHEN '1' THEN 'ok'    WHEN 'STATUS_CODE_OK'    THEN 'ok'    WHEN 'OK'    THEN 'ok'
             WHEN '2' THEN 'error' WHEN 'STATUS_CODE_ERROR' THEN 'error' WHEN 'ERROR' THEN 'error'
             ELSE 'unset'
           END
$$;

-- arrayValue / kvlistValue (recursive, so plpgsql).
CREATE FUNCTION @extschema@._anyvalue_nested(v jsonb)
RETURNS jsonb
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
BEGIN
    IF v ? 'arrayValue' THEN
        RETURN (SELECT coalesce(pg_catalog.jsonb_agg(@extschema@._anyvalue(e) ORDER BY o), '[]')
                  FROM pg_catalog.jsonb_array_elements(@extschema@._arr(v -> 'arrayValue' -> 'values'))
                       WITH ORDINALITY AS a(e, o));
    END IF;
    RETURN @extschema@._kvlist(v -> 'kvlistValue' -> 'values');
END;
$$;

-- OTLP AnyValue -> plain jsonb value.  int64 strings become JSON numbers;
-- bytesValue stays a base64 string.  Non-object input is passed through.
CREATE FUNCTION @extschema@._anyvalue(v jsonb)
RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT CASE
             WHEN v IS NULL OR pg_catalog.jsonb_typeof(v) <> 'object' THEN v
             WHEN v ? 'stringValue' THEN v -> 'stringValue'
             WHEN v ? 'intValue' THEN
                  CASE WHEN (v ->> 'intValue') ~ '^-?[0-9]+$'
                       THEN pg_catalog.to_jsonb((v ->> 'intValue')::numeric)
                       ELSE v -> 'intValue' END
             WHEN v ? 'boolValue' THEN v -> 'boolValue'
             WHEN v ? 'doubleValue' THEN v -> 'doubleValue'
             WHEN v ? 'bytesValue' THEN v -> 'bytesValue'
             WHEN v ? 'arrayValue' OR v ? 'kvlistValue' THEN @extschema@._anyvalue_nested(v)
             ELSE 'null'::jsonb
           END
$$;

-- OTLP KeyValue list -> plain jsonb object (a plain object passes through).
CREATE FUNCTION @extschema@._kvlist(kvs jsonb)
RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT CASE WHEN pg_catalog.jsonb_typeof(kvs) = 'object' THEN kvs
                ELSE (SELECT coalesce(pg_catalog.jsonb_object_agg(kv ->> 'key', @extschema@._anyvalue(kv -> 'value')),
                                      '{}'::jsonb)
                        FROM pg_catalog.jsonb_array_elements(@extschema@._arr(kvs)) AS kv
                       WHERE kv ->> 'key' IS NOT NULL)
           END
$$;

-- OTLP span events -> [{name, time, time_unix_nano, attributes}]
CREATE FUNCTION @extschema@._events(evs jsonb)
RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT CASE WHEN pg_catalog.jsonb_typeof(evs) = 'array' AND pg_catalog.jsonb_array_length(evs) > 0 THEN
        (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_strip_nulls(pg_catalog.jsonb_build_object(
                    'name', e ->> 'name',
                    'time', @extschema@._nanos_ts(@extschema@._int8(e -> 'timeUnixNano')),
                    'time_unix_nano', @extschema@._int8(e -> 'timeUnixNano'),
                    'attributes', @extschema@._kvlist(e -> 'attributes'))) ORDER BY o)
           FROM pg_catalog.jsonb_array_elements(evs) WITH ORDINALITY AS a(e, o))
    END
$$;

-- OTLP span links -> [{trace_id, span_id, trace_state, attributes}] (ids in hex)
CREATE FUNCTION @extschema@._links(ls jsonb)
RETURNS jsonb
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT CASE WHEN pg_catalog.jsonb_typeof(ls) = 'array' AND pg_catalog.jsonb_array_length(ls) > 0 THEN
        (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_strip_nulls(pg_catalog.jsonb_build_object(
                    'trace_id', @extschema@.agenttrace_trace_hex(@extschema@.agenttrace_trace_id(l ->> 'traceId')),
                    'span_id', @extschema@.agenttrace_span_hex(@extschema@.agenttrace_span_id(l ->> 'spanId')),
                    'trace_state', l ->> 'traceState',
                    'attributes', @extschema@._kvlist(l -> 'attributes'))) ORDER BY o)
           FROM pg_catalog.jsonb_array_elements(ls) WITH ORDINALITY AS a(l, o))
    END
$$;

-- GenAI semantic-convention fields from flattened span attributes (a),
-- resource attributes (r) and normalized events (ev).
CREATE FUNCTION @extschema@._genai(a jsonb, r jsonb, ev jsonb)
RETURNS TABLE (operation text, provider text, request_model text, response_model text,
               input_tokens bigint, output_tokens bigint,
               cache_read_tokens bigint, cache_write_tokens bigint,
               tool_name text, tool_call_id text, conversation_id text,
               agent_name text, agent_id text, error_type text)
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT a ->> 'gen_ai.operation.name',
           coalesce(a ->> 'gen_ai.provider.name', a ->> 'gen_ai.system'),
           a ->> 'gen_ai.request.model',
           a ->> 'gen_ai.response.model',
           coalesce(@extschema@._int8(a -> 'gen_ai.usage.input_tokens'),
                    @extschema@._int8(a -> 'gen_ai.usage.prompt_tokens')),
           coalesce(@extschema@._int8(a -> 'gen_ai.usage.output_tokens'),
                    @extschema@._int8(a -> 'gen_ai.usage.completion_tokens')),
           coalesce(@extschema@._int8(a -> 'gen_ai.usage.cache_read.input_tokens'),
                    @extschema@._int8(a -> 'gen_ai.usage.cache_read_input_tokens')),
           coalesce(@extschema@._int8(a -> 'gen_ai.usage.cache_creation.input_tokens'),
                    @extschema@._int8(a -> 'gen_ai.usage.cache_creation_input_tokens')),
           a ->> 'gen_ai.tool.name',
           a ->> 'gen_ai.tool.call.id',
           coalesce(a ->> 'gen_ai.conversation.id', a ->> 'session.id', r ->> 'session.id'),
           coalesce(a ->> 'gen_ai.agent.name', r ->> 'gen_ai.agent.name'),
           coalesce(a ->> 'gen_ai.agent.id', r ->> 'gen_ai.agent.id'),
           coalesce(a ->> 'error.type',
                    (SELECT e -> 'attributes' ->> 'exception.type'
                       FROM pg_catalog.jsonb_array_elements(@extschema@._arr(ev)) AS e
                      WHERE e ->> 'name' = 'exception'
                      LIMIT 1))
$$;

-- ================================================================
-- Partition management
-- ================================================================

CREATE FUNCTION @extschema@.agenttrace_partition_name(day date)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
AS $$ SELECT 'agenttrace_spans_p' || pg_catalog.to_char(day, 'YYYYMMDD') $$;

CREATE VIEW @extschema@.agenttrace_partitions AS
SELECT c.oid::regclass AS partition,
       m[1]::timestamptz AS range_start,
       m[2]::timestamptz AS range_end,
       greatest(c.reltuples, 0)::bigint AS estimated_rows,
       pg_catalog.pg_total_relation_size(c.oid) AS total_bytes
  FROM pg_catalog.pg_inherits i
  JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid
  LEFT JOIN LATERAL pg_catalog.regexp_match(pg_catalog.pg_get_expr(c.relpartbound, c.oid),
                                            'FROM \(''([^'']+)''\) TO \(''([^'']+)''\)') AS m ON true
 WHERE i.inhparent = '@extschema@.agenttrace_spans'::regclass;

COMMENT ON VIEW @extschema@.agenttrace_partitions IS
'Partitions of agenttrace_spans with their time range and size';

-- Make sure every instant of one UTC day is covered by a partition.
-- Normally that is a single daily partition; if other partitions already
-- cover part of the day (e.g. created by pg_tsmanage with other bounds),
-- only the uncovered gaps get partitions (named ..._pYYYYMMDD_HH24MISS).
-- Returns true if anything was created.
CREATE FUNCTION @extschema@._ensure_partition(day date)
RETURNS boolean
LANGUAGE plpgsql
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    pname   text := agenttrace_partition_name(day);
    lo      timestamptz := day::timestamp AT TIME ZONE 'UTC';
    hi      timestamptz := (day + 1)::timestamp AT TIME ZONE 'UTC';
    cur     timestamptz;
    r       record;
    created boolean := false;
BEGIN
    IF to_regclass(format('%I.%I', '@extschema@', pname)) IS NOT NULL THEN
        RETURN false;
    END IF;
    -- serialize creators; recheck after the lock
    PERFORM pg_advisory_xact_lock(hashtext('pg_agenttrace partition'));
    IF to_regclass(format('%I.%I', '@extschema@', pname)) IS NOT NULL THEN
        RETURN false;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM agenttrace_partitions p
                    WHERE p.range_start < hi AND p.range_end > lo) THEN
        EXECUTE format('CREATE TABLE %I.%I PARTITION OF %I.agenttrace_spans FOR VALUES FROM (%L) TO (%L)',
                       '@extschema@', pname, '@extschema@', lo, hi);
        RETURN true;
    END IF;
    -- partly covered: create partitions for the gaps only
    cur := lo;
    FOR r IN SELECT p.range_start, p.range_end FROM agenttrace_partitions p
              WHERE p.range_start < hi AND p.range_end > lo
              ORDER BY p.range_start LOOP
        IF r.range_start > cur THEN
            EXECUTE format('CREATE TABLE %I.%I PARTITION OF %I.agenttrace_spans FOR VALUES FROM (%L) TO (%L)',
                           '@extschema@', pname || '_' || to_char(cur AT TIME ZONE 'UTC', 'HH24MISS'),
                           '@extschema@', cur, least(r.range_start, hi));
            created := true;
        END IF;
        cur := greatest(cur, r.range_end);
    END LOOP;
    IF cur < hi THEN
        EXECUTE format('CREATE TABLE %I.%I PARTITION OF %I.agenttrace_spans FOR VALUES FROM (%L) TO (%L)',
                       '@extschema@', pname || '_' || to_char(cur AT TIME ZONE 'UTC', 'HH24MISS'),
                       '@extschema@', cur, hi);
        created := true;
    END IF;
    RETURN created;
END;
$$;

-- Automatic partition creation at ingest time, bounded so that a client
-- cannot make the server create unlimited tables: only days within
-- agenttrace.auto_partition_past_days (default 31) before and
-- agenttrace.auto_partition_future_days (default 2) after today (UTC), and
-- at most agenttrace.auto_partition_max_new (default 4) new days per batch.
-- Spans outside those limits are rejected (SQLSTATE 22023, HTTP 400) unless
-- their partitions were created beforehand with agenttrace_ensure_partitions().
CREATE FUNCTION @extschema@._auto_partitions(days date[])
RETURNS void
LANGUAGE plpgsql
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    today   date := (now() AT TIME ZONE 'UTC')::date;
    past    int := coalesce(nullif(current_setting('agenttrace.auto_partition_past_days', true), '')::int, 31);
    future  int := coalesce(nullif(current_setting('agenttrace.auto_partition_future_days', true), '')::int, 2);
    max_new int := coalesce(nullif(current_setting('agenttrace.auto_partition_max_new', true), '')::int, 4);
    missing date[];
    d       date;
BEGIN
    -- days with no partition at all covering their start
    missing := ARRAY(
        SELECT x FROM unnest(days) AS x
         WHERE to_regclass(format('%I.%I', '@extschema@', agenttrace_partition_name(x))) IS NULL
           AND NOT EXISTS (SELECT 1 FROM agenttrace_partitions p
                            WHERE p.range_start <= (x::timestamp AT TIME ZONE 'UTC')
                              AND p.range_end >= ((x + 1)::timestamp AT TIME ZONE 'UTC'))
         ORDER BY x);
    IF cardinality(missing) = 0 THEN
        RETURN;
    END IF;
    IF missing[1] < today - past OR missing[cardinality(missing)] > today + future THEN
        RAISE EXCEPTION 'span start day % is outside the automatic partitioning window (% .. %)',
                        CASE WHEN missing[1] < today - past THEN missing[1]
                             ELSE missing[cardinality(missing)] END,
                        today - past, today + future
            USING ERRCODE = 'invalid_parameter_value',
                  HINT = 'Create the partitions first with agenttrace_ensure_partitions(), or widen agenttrace.auto_partition_past_days / auto_partition_future_days.';
    END IF;
    IF cardinality(missing) > max_new THEN
        RAISE EXCEPTION 'batch needs % new daily partitions, more than agenttrace.auto_partition_max_new (%)',
                        cardinality(missing), max_new
            USING ERRCODE = 'invalid_parameter_value',
                  HINT = 'Create the partitions first with agenttrace_ensure_partitions().';
    END IF;
    FOREACH d IN ARRAY missing LOOP
        PERFORM _ensure_partition(d);
    END LOOP;
END;
$$;

CREATE FUNCTION @extschema@.agenttrace_ensure_partitions(from_day date, to_day date)
RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    d date;
    n integer := 0;
BEGIN
    IF from_day IS NULL OR to_day IS NULL THEN
        RAISE EXCEPTION 'from_day and to_day must not be NULL';
    END IF;
    IF to_day - from_day > 3660 THEN
        RAISE EXCEPTION 'refusing to create more than 3660 partitions at once';
    END IF;
    FOR d IN SELECT g::date FROM generate_series(from_day, to_day, interval '1 day') g LOOP
        IF _ensure_partition(d) THEN
            n := n + 1;
        END IF;
    END LOOP;
    RETURN n;
END;
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_ensure_partitions(date, date) IS
'Create the daily partitions for from_day..to_day (inclusive, UTC days); returns how many were created';

CREATE FUNCTION @extschema@.agenttrace_drop_partitions(older_than interval)
RETURNS SETOF text
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    cutoff timestamptz;
    p      record;
BEGIN
    IF older_than IS NULL OR older_than < interval '0' THEN
        RAISE EXCEPTION 'older_than must be a non-negative interval';
    END IF;
    cutoff := now() - older_than;
    FOR p IN SELECT ap.partition::text AS pname FROM agenttrace_partitions ap
              WHERE ap.range_end <= cutoff ORDER BY ap.range_start LOOP
        EXECUTE format('DROP TABLE %s', p.pname);
        RETURN NEXT p.pname;
    END LOOP;
    -- keep the graph side tables in step: drop vertices of spans that no
    -- longer have a partition (a kept, partly expired day keeps its vertices)
    WITH kept AS MATERIALIZED (SELECT range_start, range_end FROM agenttrace_partitions),
         gone AS (DELETE FROM agenttrace_span_vertices v
                   WHERE v.start_time < cutoff
                     AND NOT EXISTS (SELECT 1 FROM kept k
                                      WHERE v.start_time >= k.range_start
                                        AND v.start_time < k.range_end)
                  RETURNING vertex_id)
    DELETE FROM agenttrace_span_edges e
     USING gone g WHERE e.child_vertex = g.vertex_id OR e.parent_vertex = g.vertex_id;
END;
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_drop_partitions(interval) IS
'Retention: drop partitions whose whole range is older than now() - older_than; returns the dropped names';

-- ================================================================
-- Graph (optional pg_graph integration)
-- ================================================================

CREATE FUNCTION @extschema@.agenttrace_graph_sync(trace_ids uuid[] DEFAULT NULL)
RETURNS bigint
LANGUAGE plpgsql
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    n bigint;
BEGIN
    INSERT INTO agenttrace_span_vertices AS v
           (trace_id, span_id, parent_span_id, start_time, name, service_name, operation)
    SELECT DISTINCT ON (s.trace_id, s.span_id)
           s.trace_id, s.span_id, s.parent_span_id, s.start_time, s.name, s.service_name, s.operation
      FROM agenttrace_spans s
     WHERE trace_ids IS NULL OR s.trace_id = ANY (trace_ids)
     ORDER BY s.trace_id, s.span_id, s.start_time
    ON CONFLICT (trace_id, span_id) DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT;

    INSERT INTO agenttrace_span_edges (child_vertex, parent_vertex, trace_id)
    SELECT c.vertex_id, p.vertex_id, c.trace_id
      FROM agenttrace_span_vertices c
      JOIN agenttrace_span_vertices p
        ON p.trace_id = c.trace_id AND p.span_id = c.parent_span_id
     WHERE c.parent_span_id IS NOT NULL
       AND (trace_ids IS NULL OR c.trace_id = ANY (trace_ids))
    ON CONFLICT (child_vertex) DO NOTHING;
    RETURN n;
END;
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_graph_sync(uuid[]) IS
'Add vertices/edges for spans not yet in the graph side tables (all traces, or only the given ones)';

CREATE FUNCTION @extschema@.agenttrace_register_graph(graph_name text DEFAULT 'agenttrace')
RETURNS boolean
LANGUAGE plpgsql
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    gs     name;
    exists_ boolean;
BEGIN
    IF graph_name IS NULL OR graph_name = '' THEN
        RAISE EXCEPTION 'graph_name must not be NULL or empty';
    END IF;
    SELECT ns.nspname INTO gs
      FROM pg_extension e JOIN pg_namespace ns ON ns.oid = e.extnamespace
     WHERE e.extname = 'pg_graph';
    IF gs IS NULL THEN
        RAISE NOTICE 'pg_graph is not installed; skipping graph registration';
        RETURN false;
    END IF;

    EXECUTE format('SELECT EXISTS (SELECT 1 FROM %I.pg_graph_graphs WHERE graph_name = $1)', gs)
       INTO exists_ USING graph_name;
    IF NOT exists_ THEN
        EXECUTE format('SELECT %I.graph_create($1)', gs) USING graph_name;
        EXECUTE format('SELECT %I.graph_add_vertex_label($1, ''span'', $2, ''vertex_id'')', gs)
          USING graph_name, '@extschema@.agenttrace_span_vertices'::regclass;
        EXECUTE format('SELECT %I.graph_add_edge_label($1, ''parent_of'', $2, ''parent_vertex'', ''span'', '
                       '''child_vertex'', ''span'', enforce => false)', gs)
          USING graph_name, '@extschema@.agenttrace_span_edges'::regclass;
    END IF;

    INSERT INTO agenttrace_graphs AS g (graph_name) VALUES (agenttrace_register_graph.graph_name)
    ON CONFLICT DO NOTHING;
    PERFORM agenttrace_graph_sync(NULL);
    RETURN true;
END;
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_register_graph(text) IS
'Register spans (vertex label span) and parent->child edges (edge label parent_of) as a pg_graph graph; NOTICE and false if pg_graph is missing';

-- ================================================================
-- Ingest
-- ================================================================

CREATE FUNCTION @extschema@.agenttrace_ingest_otlp(payload jsonb)
RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    d       date;
    n       integer;
    tids    uuid[];
    auto_on boolean := coalesce(current_setting('agenttrace.auto_partition', true), 'on')
                       NOT IN ('off', 'false', '0', 'no');
    days    date[];
BEGIN
    IF payload IS NULL THEN
        RETURN 0;
    END IF;
    IF jsonb_typeof(payload) <> 'object'
       OR (payload ? 'resourceSpans' AND jsonb_typeof(payload -> 'resourceSpans') NOT IN ('array', 'null')) THEN
        RAISE EXCEPTION 'payload is not an OTLP ExportTraceServiceRequest'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    -- make sure every day in the batch has a partition
    days := ARRAY(
        SELECT DISTINCT _nanos_day(_int8(sp -> 'startTimeUnixNano'))
          FROM jsonb_array_elements(_arr(payload -> 'resourceSpans')) AS r,
               jsonb_array_elements(_arr(coalesce(r -> 'scopeSpans', r -> 'instrumentationLibrarySpans'))) AS s,
               jsonb_array_elements(_arr(s -> 'spans')) AS sp);
    IF array_position(days, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'span without a valid startTimeUnixNano'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF auto_on THEN
        PERFORM _auto_partitions(days);
    END IF;

    WITH ins AS (
        INSERT INTO agenttrace_spans
               (trace_id, span_id, parent_span_id, trace_state, name, kind,
                start_time, end_time, start_unix_nano, end_unix_nano, duration_ns,
                status_code, status_message, service_name, scope_name, scope_version,
                operation, provider, request_model, response_model,
                input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
                tool_name, tool_call_id, conversation_id, agent_name, agent_id, error_type,
                attributes, resource, events, links)
        SELECT agenttrace_trace_id(sp ->> 'traceId'),
               agenttrace_span_id(sp ->> 'spanId'),
               agenttrace_span_id(sp ->> 'parentSpanId'),
               nullif(sp ->> 'traceState', ''),
               coalesce(sp ->> 'name', ''),
               _kind(sp -> 'kind'),
               _nanos_ts(x.st), _nanos_ts(x.et), x.st, x.et,
               CASE WHEN x.et >= x.st THEN x.et - x.st END,
               _status(sp -> 'status' -> 'code'),
               nullif(sp -> 'status' ->> 'message', ''),
               rr.res ->> 'service.name',
               nullif(ss.s -> 'scope' ->> 'name', ''),
               nullif(ss.s -> 'scope' ->> 'version', ''),
               g.operation, g.provider, g.request_model, g.response_model,
               g.input_tokens, g.output_tokens, g.cache_read_tokens, g.cache_write_tokens,
               g.tool_name, g.tool_call_id, g.conversation_id, g.agent_name, g.agent_id, g.error_type,
               x.a, rr.res, x.ev, _links(sp -> 'links')
          FROM jsonb_array_elements(_arr(payload -> 'resourceSpans')) AS r
         CROSS JOIN LATERAL (SELECT _kvlist(r -> 'resource' -> 'attributes') AS res OFFSET 0) AS rr
         CROSS JOIN LATERAL jsonb_array_elements(
                    _arr(coalesce(r -> 'scopeSpans', r -> 'instrumentationLibrarySpans'))) AS ss(s)
         CROSS JOIN LATERAL jsonb_array_elements(_arr(ss.s -> 'spans')) AS sp
         CROSS JOIN LATERAL (SELECT _kvlist(sp -> 'attributes') AS a,
                                    _int8(sp -> 'startTimeUnixNano') AS st,
                                    _int8(sp -> 'endTimeUnixNano') AS et,
                                    _events(sp -> 'events') AS ev
                             OFFSET 0) AS x
         CROSS JOIN LATERAL _genai(x.a, rr.res, x.ev) AS g
        ON CONFLICT DO NOTHING
        RETURNING trace_id
    )
    SELECT count(*), array_agg(DISTINCT trace_id) INTO n, tids FROM ins;

    IF n > 0 AND EXISTS (SELECT 1 FROM agenttrace_graphs) THEN
        PERFORM agenttrace_graph_sync(tids);
    END IF;
    RETURN n;
END;
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_ingest_otlp(jsonb) IS
'Ingest an OTLP/JSON ExportTraceServiceRequest; idempotent; returns the number of new spans';

CREATE FUNCTION @extschema@.agenttrace_ingest_span(
    trace_id       text,
    span_id        text,
    name           text,
    start_time     timestamptz,
    end_time       timestamptz DEFAULT NULL,
    parent_span_id text        DEFAULT NULL,
    attributes     jsonb       DEFAULT NULL,
    service_name   text        DEFAULT NULL,
    kind           text        DEFAULT 'internal',
    status_code    text        DEFAULT 'unset',
    status_message text        DEFAULT NULL,
    resource       jsonb       DEFAULT NULL,
    events         jsonb       DEFAULT NULL,
    scope_name     text        DEFAULT NULL,
    scope_version  text        DEFAULT NULL)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    tid  uuid;
    sid  bigint;
    a    jsonb := _kvlist(coalesce(attributes, '{}'));
    res  jsonb := _kvlist(coalesce(resource, '{}'));
    st   bigint;
    et   bigint;
    n    integer;
BEGIN
    IF trace_id IS NULL OR span_id IS NULL OR name IS NULL OR start_time IS NULL THEN
        RAISE EXCEPTION 'trace_id, span_id, name and start_time must not be NULL';
    END IF;
    tid := agenttrace_trace_id(trace_id);
    sid := agenttrace_span_id(span_id);
    IF tid IS NULL OR sid IS NULL THEN
        RAISE EXCEPTION 'trace_id and span_id must not be empty or all zeros';
    END IF;
    IF lower(coalesce(kind, 'internal')) NOT IN ('unspecified', 'internal', 'server', 'client', 'producer', 'consumer') THEN
        RAISE EXCEPTION 'invalid span kind "%"', kind
            USING HINT = 'Use internal, server, client, producer, consumer or unspecified.';
    END IF;
    IF lower(coalesce(status_code, 'unset')) NOT IN ('unset', 'ok', 'error') THEN
        RAISE EXCEPTION 'invalid status code "%"', status_code
            USING HINT = 'Use unset, ok or error.';
    END IF;
    IF service_name IS NOT NULL THEN
        res := res || jsonb_build_object('service.name', service_name);
    END IF;
    st := (extract(epoch FROM start_time) * 1000000)::bigint * 1000;
    et := (extract(epoch FROM end_time) * 1000000)::bigint * 1000;
    IF coalesce(current_setting('agenttrace.auto_partition', true), 'on') NOT IN ('off', 'false', '0', 'no') THEN
        PERFORM _auto_partitions(ARRAY[_nanos_day(st)]);
    END IF;

    INSERT INTO agenttrace_spans AS t
           (trace_id, span_id, parent_span_id, name, kind,
            start_time, end_time, start_unix_nano, end_unix_nano, duration_ns,
            status_code, status_message, service_name, scope_name, scope_version,
            operation, provider, request_model, response_model,
            input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
            tool_name, tool_call_id, conversation_id, agent_name, agent_id, error_type,
            attributes, resource, events)
    SELECT tid, sid, agenttrace_span_id(coalesce(parent_span_id, '')), agenttrace_ingest_span.name,
           lower(coalesce(kind, 'internal')),
           agenttrace_ingest_span.start_time, agenttrace_ingest_span.end_time, st, et,
           CASE WHEN et >= st THEN et - st END,
           lower(coalesce(status_code, 'unset')), status_message,
           res ->> 'service.name', scope_name, scope_version,
           g.operation, g.provider, g.request_model, g.response_model,
           g.input_tokens, g.output_tokens, g.cache_read_tokens, g.cache_write_tokens,
           g.tool_name, g.tool_call_id, g.conversation_id, g.agent_name, g.agent_id, g.error_type,
           a, res, events
      FROM _genai(a, res, events) AS g
    ON CONFLICT DO NOTHING;
    GET DIAGNOSTICS n = ROW_COUNT;

    IF n > 0 AND EXISTS (SELECT 1 FROM agenttrace_graphs) THEN
        PERFORM agenttrace_graph_sync(ARRAY[tid]);
    END IF;
    RETURN n > 0;
END;
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_ingest_span(text, text, text, timestamptz, timestamptz, text, jsonb, text, text, text, text, jsonb, jsonb, text, text) IS
'Insert one span written directly from SQL (attributes as a plain jsonb object); returns false if it already existed';

-- ================================================================
-- Cost and analysis
-- ================================================================

-- Assumes input_tokens includes cached tokens (semantic conventions);
-- cache prices default to the input price when NULL.
CREATE FUNCTION @extschema@.agenttrace_estimate_cost(
    model              text,
    input_tokens       bigint,
    output_tokens      bigint,
    cache_read_tokens  bigint DEFAULT NULL,
    cache_write_tokens bigint DEFAULT NULL)
RETURNS numeric
LANGUAGE sql STABLE PARALLEL SAFE
AS $$
    SELECT (greatest(coalesce(input_tokens, 0) - coalesce(cache_read_tokens, 0)
                     - coalesce(cache_write_tokens, 0), 0) * p.input_per_mtok
            + coalesce(output_tokens, 0) * p.output_per_mtok
            + coalesce(cache_read_tokens, 0) * coalesce(p.cache_read_per_mtok, p.input_per_mtok)
            + coalesce(cache_write_tokens, 0) * coalesce(p.cache_write_per_mtok, p.input_per_mtok)
           ) / 1000000
      FROM @extschema@.agenttrace_model_pricing p
     WHERE model LIKE p.model_pattern
       AND coalesce(input_tokens, output_tokens, cache_read_tokens, cache_write_tokens) IS NOT NULL
     ORDER BY p.priority DESC, pg_catalog.length(p.model_pattern) DESC
     LIMIT 1
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_estimate_cost(text, bigint, bigint, bigint, bigint) IS
'Estimated cost from agenttrace_model_pricing; NULL when no pricing row matches';

-- One row per trace.  Token and cost totals skip invoke_agent/create_agent
-- spans when the trace has other spans with token counts, because agent
-- spans usually repeat the totals of the model calls below them.
CREATE VIEW @extschema@.agenttrace_traces AS
SELECT s.trace_id,
       (pg_catalog.array_agg(s.name ORDER BY s.parent_span_id IS NOT NULL, s.start_unix_nano, s.span_id))[1]
           AS root_name,
       (pg_catalog.array_agg(s.service_name ORDER BY s.parent_span_id IS NOT NULL, s.start_unix_nano, s.span_id))[1]
           AS service_name,
       min(s.start_time) AS start_time,
       max(s.end_time) AS end_time,
       (max(s.end_unix_nano) - min(s.start_unix_nano))::float8 / 1000000 AS duration_ms,
       count(*) AS span_count,
       bool_or(s.status_code = 'error') AS has_error,
       count(*) FILTER (WHERE s.status_code = 'error') AS error_count,
       CASE WHEN bool_or(NOT s.agent_op AND s.has_tokens)
            THEN sum(s.input_tokens) FILTER (WHERE NOT s.agent_op)
            ELSE sum(s.input_tokens) END::bigint AS input_tokens,
       CASE WHEN bool_or(NOT s.agent_op AND s.has_tokens)
            THEN sum(s.output_tokens) FILTER (WHERE NOT s.agent_op)
            ELSE sum(s.output_tokens) END::bigint AS output_tokens,
       CASE WHEN bool_or(NOT s.agent_op AND s.has_tokens)
            THEN sum(s.cache_read_tokens) FILTER (WHERE NOT s.agent_op)
            ELSE sum(s.cache_read_tokens) END::bigint AS cache_read_tokens,
       CASE WHEN bool_or(NOT s.agent_op AND s.has_tokens)
            THEN sum(coalesce(s.input_tokens, 0) + coalesce(s.output_tokens, 0)) FILTER (WHERE NOT s.agent_op)
            ELSE sum(coalesce(s.input_tokens, 0) + coalesce(s.output_tokens, 0)) END::bigint AS total_tokens,
       CASE WHEN bool_or(NOT s.agent_op AND s.has_tokens)
            THEN sum(s.cost) FILTER (WHERE NOT s.agent_op)
            ELSE sum(s.cost) END AS est_cost,
       pg_catalog.array_agg(DISTINCT s.model) FILTER (WHERE s.model IS NOT NULL) AS models,
       pg_catalog.array_agg(DISTINCT s.service_name) FILTER (WHERE s.service_name IS NOT NULL) AS services,
       (pg_catalog.array_agg(s.conversation_id ORDER BY s.start_unix_nano)
            FILTER (WHERE s.conversation_id IS NOT NULL))[1] AS conversation_id,
       (pg_catalog.array_agg(s.agent_name ORDER BY s.start_unix_nano)
            FILTER (WHERE s.agent_name IS NOT NULL))[1] AS agent_name
  FROM (SELECT sp.*,
               coalesce(sp.operation IN ('invoke_agent', 'create_agent'), false) AS agent_op,
               coalesce(sp.input_tokens, sp.output_tokens) IS NOT NULL AS has_tokens,
               @extschema@.agenttrace_estimate_cost(sp.model, sp.input_tokens, sp.output_tokens,
                                                    sp.cache_read_tokens, sp.cache_write_tokens) AS cost
          FROM @extschema@.agenttrace_spans sp) AS s
 GROUP BY s.trace_id;

COMMENT ON VIEW @extschema@.agenttrace_traces IS
'One row per trace: root span, service, timing, span/error counts, tokens, estimated cost, models (filter by trace_id, or use agenttrace_traces_between)';

CREATE FUNCTION @extschema@.agenttrace_traces_between(from_time timestamptz, to_time timestamptz)
RETURNS SETOF @extschema@.agenttrace_traces
LANGUAGE plpgsql STABLE
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    ids uuid[];
BEGIN
    -- Collect the trace ids first (partition-pruned on start_time), then
    -- filter the view with a plain parameter: that qual is pushed below the
    -- view's GROUP BY and uses the primary key, so only those traces are
    -- aggregated and costed.
    ids := ARRAY(SELECT DISTINCT s.trace_id FROM agenttrace_spans s
                  WHERE s.start_time >= from_time AND s.start_time < to_time);
    RETURN QUERY
        SELECT t.* FROM agenttrace_traces t
         WHERE t.trace_id = ANY (ids)
         ORDER BY t.start_time;
END;
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_traces_between(timestamptz, timestamptz) IS
'agenttrace_traces rows for traces with a span starting in [from_time, to_time)';

CREATE FUNCTION @extschema@.agenttrace_tree(trace uuid)
RETURNS TABLE (ord int, depth int, span_id bigint, parent_span_id bigint, path bigint[],
               name text, kind text, service_name text, operation text, model text,
               tool_name text, status_code text, start_time timestamptz, end_time timestamptz,
               offset_ms float8, duration_ms float8, self_time_ms float8,
               input_tokens bigint, output_tokens bigint)
LANGUAGE sql STABLE
AS $$
WITH RECURSIVE
s AS MATERIALIZED (
    SELECT DISTINCT ON (sp.span_id) sp.*
      FROM @extschema@.agenttrace_spans sp
     WHERE sp.trace_id = trace
     ORDER BY sp.span_id, sp.start_unix_nano
),
t0 AS (SELECT min(s.start_unix_nano) AS t0 FROM s),
tree AS (
    SELECT s.span_id, 0 AS depth, ARRAY[s.span_id] AS path,
           ARRAY[s.start_unix_nano, s.span_id] AS sk
      FROM s
     WHERE s.parent_span_id IS NULL
        OR NOT EXISTS (SELECT 1 FROM s p WHERE p.span_id = s.parent_span_id)
    UNION ALL
    SELECT c.span_id, t.depth + 1, t.path || c.span_id,
           t.sk || ARRAY[c.start_unix_nano, c.span_id]
      FROM tree t
      JOIN s c ON c.parent_span_id = t.span_id
     WHERE c.span_id <> ALL (t.path)
),
-- children clipped to the parent, merged into islands -> covered time
c AS (
    SELECT p.span_id AS pid,
           greatest(ch.start_unix_nano, p.start_unix_nano) AS cs,
           least(ch.end_unix_nano, p.end_unix_nano) AS ce
      FROM s p JOIN s ch ON ch.parent_span_id = p.span_id AND ch.span_id <> p.span_id
),
c2 AS (
    SELECT c.*, max(c.ce) OVER (PARTITION BY c.pid ORDER BY c.cs, c.ce
                                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_end
      FROM c WHERE c.ce > c.cs
),
c3 AS (
    SELECT c2.*, sum(CASE WHEN c2.prev_end IS NULL OR c2.cs > c2.prev_end THEN 1 ELSE 0 END)
                     OVER (PARTITION BY c2.pid ORDER BY c2.cs, c2.ce) AS grp
      FROM c2
),
cov AS (
    SELECT i.pid, sum(i.e - i.b) AS covered
      FROM (SELECT c3.pid, min(c3.cs) AS b, max(c3.ce) AS e FROM c3 GROUP BY c3.pid, c3.grp) i
     GROUP BY i.pid
)
SELECT (row_number() OVER (ORDER BY tree.sk))::int, tree.depth, s.span_id, s.parent_span_id, tree.path,
       s.name, s.kind, s.service_name, s.operation, s.model, s.tool_name, s.status_code,
       s.start_time, s.end_time,
       (s.start_unix_nano - t0.t0)::float8 / 1000000,
       s.duration_ms,
       (s.duration_ns - coalesce(cov.covered, 0))::float8 / 1000000,
       s.input_tokens, s.output_tokens
  FROM tree
  JOIN s ON s.span_id = tree.span_id
 CROSS JOIN t0
  LEFT JOIN cov ON cov.pid = s.span_id
 ORDER BY tree.sk
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_tree(uuid) IS
'Span tree of a trace in depth-first order with depth, path, offset, duration and self time (minus time covered by children)';

CREATE FUNCTION @extschema@.agenttrace_rollup(bucket interval, from_time timestamptz, to_time timestamptz)
RETURNS TABLE (bucket_start timestamptz, service_name text, operation text, model text, tool_name text,
               span_count bigint, error_count bigint, error_rate float8,
               avg_ms float8, p50_ms float8, p95_ms float8, p99_ms float8,
               input_tokens bigint, output_tokens bigint, cache_read_tokens bigint, est_cost numeric)
LANGUAGE sql STABLE
AS $$
    SELECT b.bucket_start, b.service_name, b.operation, b.model, b.tool_name,
           b.n, b.errors, b.errors::float8 / b.n,
           b.avg_ms, b.pct[1], b.pct[2], b.pct[3],
           b.input_tokens, b.output_tokens, b.cache_read_tokens, b.est_cost
      FROM (SELECT pg_catalog.date_bin(bucket, s.start_time, timestamptz '2000-01-01 00:00:00+00') AS bucket_start,
                   s.service_name, s.operation, s.model, s.tool_name,
                   count(*) AS n,
                   count(*) FILTER (WHERE s.status_code = 'error') AS errors,
                   avg(s.duration_ms) AS avg_ms,
                   percentile_cont(ARRAY[0.5, 0.95, 0.99]::float8[]) WITHIN GROUP (ORDER BY s.duration_ms) AS pct,
                   sum(s.input_tokens)::bigint AS input_tokens,
                   sum(s.output_tokens)::bigint AS output_tokens,
                   sum(s.cache_read_tokens)::bigint AS cache_read_tokens,
                   sum(@extschema@.agenttrace_estimate_cost(s.model, s.input_tokens, s.output_tokens,
                                                            s.cache_read_tokens, s.cache_write_tokens)) AS est_cost
              FROM @extschema@.agenttrace_spans s
             WHERE s.start_time >= from_time AND s.start_time < to_time
             GROUP BY 1, 2, 3, 4, 5) AS b
     ORDER BY 1, 2, 3, 4, 5
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_rollup(interval, timestamptz, timestamptz) IS
'Per time bucket and service/operation/model/tool: span and error counts, error rate, latency avg/p50/p95/p99, tokens, estimated cost';

-- ================================================================
-- Cold storage (optional pg_parquetio integration)
-- ================================================================

CREATE FUNCTION @extschema@.agenttrace_export_partition(
    partition   regclass,
    path        text,
    compression text DEFAULT 'snappy')
RETURNS bigint
LANGUAGE plpgsql
SET search_path = @extschema@, pg_catalog, pg_temp
AS $$
DECLARE
    ps  name;
    n   bigint;
BEGIN
    IF partition IS NULL OR path IS NULL THEN
        RAISE EXCEPTION 'partition and path must not be NULL';
    END IF;
    SELECT ns.nspname INTO ps
      FROM pg_extension e JOIN pg_namespace ns ON ns.oid = e.extnamespace
     WHERE e.extname = 'pg_parquetio';
    IF ps IS NULL THEN
        RAISE EXCEPTION 'pg_parquetio is not installed'
            USING HINT = 'CREATE EXTENSION pg_parquetio;';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_inherits
                    WHERE inhrelid = partition AND inhparent = 'agenttrace_spans'::regclass) THEN
        RAISE EXCEPTION '% is not a partition of agenttrace_spans', partition;
    END IF;
    EXECUTE format('SELECT %I.write_parquet($1, $2, $3)', ps)
       INTO n
      USING format('SELECT * FROM %s ORDER BY start_time, trace_id, span_id', partition),
            path, coalesce(compression, 'snappy');
    RETURN n;
END;
$$;

COMMENT ON FUNCTION @extschema@.agenttrace_export_partition(regclass, text, text) IS
'Write one span partition to a Parquet file with pg_parquetio (path must be in pg_parquetio.allowed_paths); returns rows written';

-- ================================================================
-- Privileges: nothing for PUBLIC.  Helpers for the usual roles.
-- ================================================================

REVOKE ALL ON ALL TABLES IN SCHEMA @extschema@ FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA @extschema@ FROM PUBLIC;

CREATE FUNCTION @extschema@.agenttrace_grant_writer(role_name name)
RETURNS void
LANGUAGE plpgsql STRICT
AS $$
BEGIN
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', '@extschema@', role_name);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %I.agenttrace_ingest_otlp(jsonb), '
                   '%I.agenttrace_ingest_span(text, text, text, timestamptz, timestamptz, text, jsonb, '
                   'text, text, text, text, jsonb, jsonb, text, text) TO %I',
                   '@extschema@', '@extschema@', role_name);
END;
$$;

CREATE FUNCTION @extschema@.agenttrace_grant_reader(role_name name)
RETURNS void
LANGUAGE plpgsql STRICT
AS $$
BEGIN
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', '@extschema@', role_name);
    EXECUTE format('GRANT SELECT ON %I.agenttrace_spans, %I.agenttrace_traces, %I.agenttrace_partitions, '
                   '%I.agenttrace_model_pricing, %I.agenttrace_span_vertices, %I.agenttrace_span_edges TO %I',
                   '@extschema@', '@extschema@', '@extschema@', '@extschema@', '@extschema@', '@extschema@',
                   role_name);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %1$I.agenttrace_tree(uuid), '
                   '%1$I.agenttrace_rollup(interval, timestamptz, timestamptz), '
                   '%1$I.agenttrace_traces_between(timestamptz, timestamptz), '
                   '%1$I.agenttrace_estimate_cost(text, bigint, bigint, bigint, bigint), '
                   '%1$I.agenttrace_span_id(text), %1$I.agenttrace_span_hex(bigint), '
                   '%1$I.agenttrace_trace_id(text), %1$I.agenttrace_trace_hex(uuid), '
                   '%1$I._hex_id(text, int, text), %1$I.agenttrace_partition_name(date) TO %2$I',
                   '@extschema@', role_name);
END;
$$;

REVOKE ALL ON FUNCTION @extschema@.agenttrace_grant_writer(name),
                       @extschema@.agenttrace_grant_reader(name) FROM PUBLIC;

COMMENT ON FUNCTION @extschema@.agenttrace_grant_writer(name) IS
'Allow a role to ingest spans (schema USAGE + EXECUTE on the ingest functions)';
COMMENT ON FUNCTION @extschema@.agenttrace_grant_reader(name) IS
'Allow a role to query spans, traces, pricing and the analysis functions';
