/* contrib/pg_agentmem/pg_agentmem--1.1--1.2.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_agentmem UPDATE TO '1.2'" to load this file. \quit

-- ================================================================
-- 1.2
--  * Tenant-bound roles: agentmem_grant(role, tenant_id) gives a role
--    access and binds it to one tenant.  Row-level security then limits
--    the role to that tenant's rows (plus read access to global ones),
--    and the API functions default tenant_id to the bound tenant and
--    refuse any other.  This is what makes the HTTP API (pg_restapi RPC
--    + API keys) safe for multi-tenant use.
--  * Background ingestion: agentmem_enqueue() queues text for
--    agentmem_ingest(); agentmem_process_queue() works the queue (each
--    item in its own subtransaction, with retries); agentmem_schedule()
--    runs it from pg_cronjobs.
--  * Traces become memory: agentmem_enqueue_from_traces() queues the
--    conversations that pg_agenttrace recorded (OpenTelemetry GenAI
--    messages), once they have gone quiet.
-- ================================================================

-- ----------------------------------------------------------------
-- Tenant binding
-- ----------------------------------------------------------------

CREATE TABLE @extschema@.agentmem_role_tenants (
    role      name PRIMARY KEY,
    tenant_id text NOT NULL CHECK (tenant_id <> '')
);
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_role_tenants', '');
ALTER TABLE @extschema@.agentmem_role_tenants ENABLE ROW LEVEL SECURITY;
-- a role sees only its own binding
CREATE POLICY agentmem_role_tenants_self ON @extschema@.agentmem_role_tenants
    FOR SELECT USING (role = CURRENT_USER);

COMMENT ON TABLE @extschema@.agentmem_role_tenants IS
'pg_agentmem: roles bound to one tenant (see agentmem_grant)';

-- The tenant the current role is bound to, or NULL (unbound: no restriction).
CREATE FUNCTION @extschema@.agentmem__role_tenant()
RETURNS text LANGUAGE sql STABLE PARALLEL SAFE
AS $$ SELECT t.tenant_id FROM @extschema@.agentmem_role_tenants t WHERE t.role = CURRENT_USER $$;

-- Effective tenant for an API call: the bound tenant (a different one is refused).
CREATE FUNCTION @extschema@.agentmem__tenant(p_tenant text)
RETURNS text LANGUAGE plpgsql STABLE
AS $$
DECLARE
    b text := @extschema@.agentmem__role_tenant();
BEGIN
    IF b IS NULL OR p_tenant IS NULL OR p_tenant = b THEN
        RETURN COALESCE(b, p_tenant);
    END IF;
    RAISE EXCEPTION 'role "%" is bound to tenant "%"', CURRENT_USER, b
        USING ERRCODE = 'insufficient_privilege';
END;
$$;

-- Row-level security.  Unbound roles (and the table owner) are not
-- restricted.  A bound role reads its tenant's rows and global rows
-- (tenant_id NULL) and writes only its tenant's rows.
ALTER TABLE @extschema@.agentmem_memories ENABLE ROW LEVEL SECURITY;
CREATE POLICY agentmem_memories_read ON @extschema@.agentmem_memories FOR SELECT
    USING (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id IS NULL
           OR tenant_id = @extschema@.agentmem__role_tenant());
CREATE POLICY agentmem_memories_insert ON @extschema@.agentmem_memories FOR INSERT
    WITH CHECK (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant());
CREATE POLICY agentmem_memories_update ON @extschema@.agentmem_memories FOR UPDATE
    USING (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant())
    WITH CHECK (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant());
CREATE POLICY agentmem_memories_delete ON @extschema@.agentmem_memories FOR DELETE
    USING (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant());

ALTER TABLE @extschema@.agentmem_entities ENABLE ROW LEVEL SECURITY;
CREATE POLICY agentmem_entities_read ON @extschema@.agentmem_entities FOR SELECT
    USING (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id IS NULL
           OR tenant_id = @extschema@.agentmem__role_tenant());
CREATE POLICY agentmem_entities_insert ON @extschema@.agentmem_entities FOR INSERT
    WITH CHECK (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant());
CREATE POLICY agentmem_entities_update ON @extschema@.agentmem_entities FOR UPDATE
    USING (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant())
    WITH CHECK (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant());
CREATE POLICY agentmem_entities_delete ON @extschema@.agentmem_entities FOR DELETE
    USING (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant());

-- links follow their memory (the subquery is itself filtered by RLS)
ALTER TABLE @extschema@.agentmem_memory_entities ENABLE ROW LEVEL SECURITY;
CREATE POLICY agentmem_memory_entities_read ON @extschema@.agentmem_memory_entities FOR SELECT
    USING (@extschema@.agentmem__role_tenant() IS NULL
           OR EXISTS (SELECT 1 FROM @extschema@.agentmem_memories m WHERE m.id = memory_id));
CREATE POLICY agentmem_memory_entities_write ON @extschema@.agentmem_memory_entities FOR ALL
    USING (@extschema@.agentmem__role_tenant() IS NULL
           OR EXISTS (SELECT 1 FROM @extschema@.agentmem_memories m
                       WHERE m.id = memory_id AND m.tenant_id = @extschema@.agentmem__role_tenant()))
    WITH CHECK (@extschema@.agentmem__role_tenant() IS NULL
           OR EXISTS (SELECT 1 FROM @extschema@.agentmem_memories m
                       WHERE m.id = memory_id AND m.tenant_id = @extschema@.agentmem__role_tenant()));

-- relations follow their source entity
ALTER TABLE @extschema@.agentmem_entity_relations ENABLE ROW LEVEL SECURITY;
CREATE POLICY agentmem_entity_relations_read ON @extschema@.agentmem_entity_relations FOR SELECT
    USING (@extschema@.agentmem__role_tenant() IS NULL
           OR (EXISTS (SELECT 1 FROM @extschema@.agentmem_entities e WHERE e.id = src_id)
               AND EXISTS (SELECT 1 FROM @extschema@.agentmem_entities e WHERE e.id = dst_id)));
CREATE POLICY agentmem_entity_relations_write ON @extschema@.agentmem_entity_relations FOR ALL
    USING (@extschema@.agentmem__role_tenant() IS NULL
           OR EXISTS (SELECT 1 FROM @extschema@.agentmem_entities e
                       WHERE e.id = src_id AND e.tenant_id = @extschema@.agentmem__role_tenant()))
    WITH CHECK (@extschema@.agentmem__role_tenant() IS NULL
           OR EXISTS (SELECT 1 FROM @extschema@.agentmem_entities e
                       WHERE e.id = src_id AND e.tenant_id = @extschema@.agentmem__role_tenant()));

-- The API functions that take a tenant become wrappers that apply the
-- binding; the 1.1 implementations are kept under internal names.
ALTER FUNCTION @extschema@.agentmem_remember(text, text, text, text, text, text, jsonb, jsonb, vector, real, bigint, jsonb, timestamptz)
    RENAME TO agentmem__remember_impl;
ALTER FUNCTION @extschema@.agentmem_recall(text, text, text, text, text, vector, int, jsonb, timestamptz, jsonb, boolean)
    RENAME TO agentmem__recall_impl;
ALTER FUNCTION @extschema@.agentmem_context(text, text, text, text, text, int, int, vector, jsonb, timestamptz, jsonb, boolean)
    RENAME TO agentmem__context_impl;
ALTER FUNCTION @extschema@.agentmem_ingest(text, text, text, text, text, jsonb, jsonb, timestamptz, text, int, boolean)
    RENAME TO agentmem__ingest_impl;
ALTER FUNCTION @extschema@.agentmem_entity(text, text, text, text[], jsonb)
    RENAME TO agentmem__entity_impl;
ALTER FUNCTION @extschema@.agentmem_link(text, text, text, real, text, jsonb, text, text, jsonb, timestamptz)
    RENAME TO agentmem__link_impl;
ALTER FUNCTION @extschema@.agentmem_unlink(text, text, text, text)
    RENAME TO agentmem__unlink_impl;

CREATE FUNCTION @extschema@.agentmem_remember(
    tenant_id   text        DEFAULT NULL,
    user_id     text        DEFAULT NULL,
    agent_id    text        DEFAULT NULL,
    session_id  text        DEFAULT NULL,
    content     text        DEFAULT NULL,
    kind        text        DEFAULT 'fact',
    metadata    jsonb       DEFAULT '{}',
    entities    jsonb       DEFAULT NULL,
    embedding   vector      DEFAULT NULL,
    importance  real        DEFAULT 0.5,
    supersedes  bigint      DEFAULT NULL,
    source      jsonb       DEFAULT NULL,
    observed_at timestamptz DEFAULT NULL)
RETURNS bigint LANGUAGE sql
AS $$ SELECT @extschema@.agentmem__remember_impl(@extschema@.agentmem__tenant($1), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) $$;

CREATE FUNCTION @extschema@.agentmem_recall(
    tenant_id       text        DEFAULT NULL,
    user_id         text        DEFAULT NULL,
    agent_id        text        DEFAULT NULL,
    session_id      text        DEFAULT NULL,
    query           text        DEFAULT NULL,
    query_embedding vector      DEFAULT NULL,
    k               int         DEFAULT 10,
    filters         jsonb       DEFAULT NULL,
    as_of           timestamptz DEFAULT pg_catalog.now(),
    weights         jsonb       DEFAULT NULL,
    read_only       boolean     DEFAULT false)
RETURNS TABLE (id bigint, kind text, content text, metadata jsonb, valid_from timestamptz,
               score float8, semantic float8, keyword float8, graph float8,
               recency float8, importance float8)
LANGUAGE sql
AS $$ SELECT * FROM @extschema@.agentmem__recall_impl(@extschema@.agentmem__tenant($1), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) $$;

CREATE FUNCTION @extschema@.agentmem_context(
    tenant_id       text        DEFAULT NULL,
    user_id         text        DEFAULT NULL,
    agent_id        text        DEFAULT NULL,
    session_id      text        DEFAULT NULL,
    query           text        DEFAULT NULL,
    token_budget    int         DEFAULT 1000,
    k               int         DEFAULT 20,
    query_embedding vector      DEFAULT NULL,
    filters         jsonb       DEFAULT NULL,
    as_of           timestamptz DEFAULT pg_catalog.now(),
    weights         jsonb       DEFAULT NULL,
    read_only       boolean     DEFAULT false)
RETURNS text LANGUAGE sql
AS $$ SELECT @extschema@.agentmem__context_impl(@extschema@.agentmem__tenant($1), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) $$;

CREATE FUNCTION @extschema@.agentmem_ingest(
    input        text        DEFAULT NULL,
    tenant_id    text        DEFAULT NULL,
    user_id      text        DEFAULT NULL,
    agent_id     text        DEFAULT NULL,
    session_id   text        DEFAULT NULL,
    messages     jsonb       DEFAULT NULL,
    source       jsonb       DEFAULT NULL,
    observed_at  timestamptz DEFAULT NULL,
    instructions text        DEFAULT NULL,
    k_existing   int         DEFAULT 20,
    dry_run      boolean     DEFAULT false)
RETURNS TABLE (action text, memory_id bigint, previous_id bigint, kind text,
               content text, importance real, reason text)
LANGUAGE sql
AS $$ SELECT * FROM @extschema@.agentmem__ingest_impl($1, @extschema@.agentmem__tenant($2), $3, $4, $5, $6, $7, $8, $9, $10, $11) $$;

CREATE FUNCTION @extschema@.agentmem_entity(
    name      text,
    kind      text   DEFAULT NULL,
    tenant_id text   DEFAULT NULL,
    aliases   text[] DEFAULT NULL,
    metadata  jsonb  DEFAULT NULL)
RETURNS bigint LANGUAGE sql
AS $$ SELECT @extschema@.agentmem__entity_impl($1, $2, @extschema@.agentmem__tenant($3), $4, $5) $$;

CREATE FUNCTION @extschema@.agentmem_link(
    src        text,
    relation   text,
    dst        text,
    weight     real        DEFAULT 1,
    tenant_id  text        DEFAULT NULL,
    metadata   jsonb       DEFAULT NULL,
    src_kind   text        DEFAULT NULL,
    dst_kind   text        DEFAULT NULL,
    source     jsonb       DEFAULT NULL,
    valid_from timestamptz DEFAULT NULL)
RETURNS bigint LANGUAGE sql
AS $$ SELECT @extschema@.agentmem__link_impl($1, $2, $3, $4, @extschema@.agentmem__tenant($5), $6, $7, $8, $9, $10) $$;

CREATE FUNCTION @extschema@.agentmem_unlink(
    src       text,
    relation  text,
    dst       text,
    tenant_id text DEFAULT NULL)
RETURNS bigint LANGUAGE sql
AS $$ SELECT @extschema@.agentmem__unlink_impl($1, $2, $3, @extschema@.agentmem__tenant($4)) $$;

-- the comments move with the API names
DO $$
DECLARE
    r record;
BEGIN
    FOR r IN SELECT p.oid AS impl, pg_catalog.obj_description(p.oid, 'pg_proc') AS descr,
                    pg_catalog.regexp_replace(p.proname, '^agentmem__(.*)_impl$', 'agentmem_\1') AS api,
                    pg_catalog.pg_get_function_identity_arguments(p.oid) AS args
               FROM pg_catalog.pg_proc p
              WHERE p.pronamespace = '@extschema@'::regnamespace AND p.proname ~ '^agentmem__.*_impl$'
    LOOP
        EXECUTE pg_catalog.format('COMMENT ON FUNCTION @extschema@.%I(%s) IS %L', r.api, r.args, r.descr);
        EXECUTE pg_catalog.format('COMMENT ON FUNCTION %s IS %L', r.impl::regprocedure,
                                  'internal: implementation of ' || r.api || ' (call that instead)');
    END LOOP;
END;
$$;

-- Give a role access to agent memory; with tenant_id, bind it to that
-- tenant.  read_only grants only reads (recall, context, history).
CREATE FUNCTION @extschema@.agentmem_grant(role name, tenant_id text DEFAULT NULL, read_only boolean DEFAULT false)
RETURNS void
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    tbl text;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname = role) THEN
        RAISE EXCEPTION 'role "%" does not exist', role;
    END IF;
    EXECUTE pg_catalog.format('GRANT USAGE ON SCHEMA %I TO %I', '@extschema@', role);
    FOREACH tbl IN ARRAY ARRAY['agentmem_memories', 'agentmem_entities', 'agentmem_memory_entities',
                               'agentmem_entity_relations', 'agentmem_ingest_queue'] LOOP
        EXECUTE pg_catalog.format('GRANT %s ON %I.%I TO %I',
            CASE WHEN read_only THEN 'SELECT' ELSE 'SELECT, INSERT, UPDATE, DELETE' END,
            '@extschema@', tbl, role);
    END LOOP;
    -- recall bumps access counts; read-only roles do that silently not at all
    -- (RLS / missing UPDATE): they must call recall with read_only => true
    EXECUTE pg_catalog.format('GRANT SELECT ON %I.agentmem_settings, %I.agentmem_role_tenants TO %I',
                              '@extschema@', '@extschema@', role);
    IF NOT read_only THEN
        EXECUTE pg_catalog.format('GRANT USAGE ON ALL SEQUENCES IN SCHEMA %I TO %I', '@extschema@', role);
    END IF;
    IF tenant_id IS NOT NULL THEN
        INSERT INTO @extschema@.agentmem_role_tenants AS t (role, tenant_id) VALUES (role, tenant_id)
        ON CONFLICT ON CONSTRAINT agentmem_role_tenants_pkey DO UPDATE SET tenant_id = EXCLUDED.tenant_id;
    ELSE
        DELETE FROM @extschema@.agentmem_role_tenants t WHERE t.role = role;
    END IF;
END;
$$;

CREATE FUNCTION @extschema@.agentmem_revoke(role name)
RETURNS void
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
BEGIN
    EXECUTE pg_catalog.format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM %I', '@extschema@', role);
    EXECUTE pg_catalog.format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM %I', '@extschema@', role);
    EXECUTE pg_catalog.format('REVOKE USAGE ON SCHEMA %I FROM %I', '@extschema@', role);
    DELETE FROM @extschema@.agentmem_role_tenants t WHERE t.role = role;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_grant(name, text, boolean) IS
'Give a role access to agent memory and optionally bind it to one tenant (row-level security + tenant_id defaulting)';
COMMENT ON FUNCTION @extschema@.agentmem_revoke(name) IS
'Remove a role''s access to agent memory and its tenant binding';

-- ----------------------------------------------------------------
-- Message rendering: also OpenTelemetry GenAI messages
-- ({"role", "parts": [{"type": "text", "content": ...}]}) and messages
-- given as a JSON string.
-- ----------------------------------------------------------------
CREATE OR REPLACE FUNCTION @extschema@.agentmem__render_messages(messages jsonb)
RETURNS text LANGUAGE sql IMMUTABLE
AS $$
    SELECT pg_catalog.string_agg(
               COALESCE(m ->> 'role', 'unknown') || ': ' ||
               COALESCE(CASE
                    WHEN pg_catalog.jsonb_typeof(m -> 'content') = 'string' THEN m ->> 'content'
                    WHEN pg_catalog.jsonb_typeof(COALESCE(m -> 'content', m -> 'parts')) = 'array' THEN
                        (SELECT pg_catalog.string_agg(COALESCE(p ->> 'text', p ->> 'content'), E'\n' ORDER BY o)
                           FROM pg_catalog.jsonb_array_elements(COALESCE(m -> 'content', m -> 'parts')) WITH ORDINALITY AS c(p, o)
                          WHERE COALESCE(p ->> 'type', 'text') = 'text')
                    ELSE NULLIF(COALESCE(m -> 'content', m -> 'parts')::text, 'null') END, ''),
               E'\n' ORDER BY i)
      FROM pg_catalog.jsonb_array_elements(
               CASE pg_catalog.jsonb_typeof(messages)
                    WHEN 'array' THEN messages
                    WHEN 'string' THEN (messages #>> '{}')::jsonb
                    ELSE '[]' END) WITH ORDINALITY AS t(m, i)
     WHERE pg_catalog.jsonb_typeof(m) = 'object'
$$;

-- ----------------------------------------------------------------
-- Ingest queue
-- ----------------------------------------------------------------

CREATE TABLE @extschema@.agentmem_ingest_queue (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id    text,
    user_id      text,
    agent_id     text,
    session_id   text,
    input        text,
    messages     jsonb,
    source       jsonb       NOT NULL DEFAULT '{}',
    observed_at  timestamptz,
    instructions text,
    status       text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'done', 'failed')),
    attempts     int         NOT NULL DEFAULT 0,
    not_before   timestamptz NOT NULL DEFAULT pg_catalog.now(),
    last_error   text,
    result       jsonb,
    enqueued_at  timestamptz NOT NULL DEFAULT pg_catalog.now(),
    enqueued_by  name        NOT NULL DEFAULT CURRENT_USER,
    processed_at timestamptz,
    CHECK (input IS NOT NULL OR messages IS NOT NULL)
);
CREATE INDEX agentmem_ingest_queue_pending_idx ON @extschema@.agentmem_ingest_queue (not_before, id)
    WHERE status = 'pending';
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_ingest_queue', '');

ALTER TABLE @extschema@.agentmem_ingest_queue ENABLE ROW LEVEL SECURITY;
CREATE POLICY agentmem_ingest_queue_tenant ON @extschema@.agentmem_ingest_queue FOR ALL
    USING (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant())
    WITH CHECK (@extschema@.agentmem__role_tenant() IS NULL OR tenant_id = @extschema@.agentmem__role_tenant());

COMMENT ON TABLE @extschema@.agentmem_ingest_queue IS
'pg_agentmem: text waiting for agentmem_ingest() (see agentmem_enqueue / agentmem_process_queue)';

CREATE FUNCTION @extschema@.agentmem_enqueue(
    input        text        DEFAULT NULL,
    tenant_id    text        DEFAULT NULL,
    user_id      text        DEFAULT NULL,
    agent_id     text        DEFAULT NULL,
    session_id   text        DEFAULT NULL,
    messages     jsonb       DEFAULT NULL,
    source       jsonb       DEFAULT NULL,
    observed_at  timestamptz DEFAULT NULL,
    instructions text        DEFAULT NULL,
    not_before   timestamptz DEFAULT NULL)
RETURNS bigint
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    qid bigint;
BEGIN
    IF COALESCE(pg_catalog.btrim(input), '') = '' AND messages IS NULL THEN
        RAISE EXCEPTION 'nothing to enqueue: input and messages are both empty';
    END IF;
    IF messages IS NOT NULL AND pg_catalog.jsonb_typeof(messages) NOT IN ('array', 'string') THEN
        RAISE EXCEPTION 'messages must be a jsonb array of {"role": ..., "content": ...} objects';
    END IF;
    IF source IS NOT NULL AND pg_catalog.jsonb_typeof(source) <> 'object' THEN
        RAISE EXCEPTION 'source must be a jsonb object';
    END IF;
    INSERT INTO @extschema@.agentmem_ingest_queue AS q
           (tenant_id, user_id, agent_id, session_id, input, messages, source, observed_at, instructions, not_before)
    VALUES (@extschema@.agentmem__tenant(tenant_id), user_id, agent_id, session_id, input, messages,
            COALESCE(source, '{}'), observed_at, instructions, COALESCE(not_before, pg_catalog.now()))
    RETURNING q.id INTO qid;
    RETURN qid;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_enqueue(text, text, text, text, text, jsonb, jsonb, timestamptz, text, timestamptz) IS
'Queue conversation text (or a messages array) for background agentmem_ingest(); returns the queue id';

-- Work the queue: up to max_items items that are due, each in its own
-- subtransaction.  A failed item is retried after 2^attempts minutes and
-- marked failed after max_attempts.  Concurrent workers skip each
-- other's items.  Stops early after max_seconds.
CREATE FUNCTION @extschema@.agentmem_process_queue(
    max_items    int DEFAULT 10,
    max_attempts int DEFAULT 3,
    max_seconds  int DEFAULT 120)
RETURNS TABLE (queue_id bigint, status text, actions int, error text)
LANGUAGE plpgsql
AS $$
#variable_conflict use_column
DECLARE
    q       @extschema@.agentmem_ingest_queue;
    res     jsonb;
    n       int := 0;
    started timestamptz := pg_catalog.clock_timestamp();
BEGIN
    WHILE n < COALESCE(max_items, 10)
          AND pg_catalog.clock_timestamp() < started + pg_catalog.make_interval(secs => COALESCE(max_seconds, 120)) LOOP
        SELECT * INTO q FROM @extschema@.agentmem_ingest_queue x
         WHERE x.status = 'pending' AND x.not_before <= pg_catalog.now()
         ORDER BY x.not_before, x.id
         FOR UPDATE SKIP LOCKED LIMIT 1;
        EXIT WHEN NOT FOUND;
        n := n + 1;
        queue_id := q.id;
        BEGIN
            SELECT COALESCE(pg_catalog.jsonb_agg(pg_catalog.to_jsonb(r)), '[]') INTO res
              FROM @extschema@.agentmem__ingest_impl(
                       input => q.input, tenant_id => q.tenant_id, user_id => q.user_id,
                       agent_id => q.agent_id, session_id => q.session_id, messages => q.messages,
                       source => q.source || pg_catalog.jsonb_build_object('queue_id', q.id),
                       observed_at => q.observed_at, instructions => q.instructions) r;
            UPDATE @extschema@.agentmem_ingest_queue x
               SET status = 'done', result = res, attempts = x.attempts + 1,
                   processed_at = pg_catalog.clock_timestamp(), last_error = NULL
             WHERE x.id = q.id;
            status := 'done'; actions := pg_catalog.jsonb_array_length(res); error := NULL;
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS error = MESSAGE_TEXT;
            UPDATE @extschema@.agentmem_ingest_queue x
               SET attempts = x.attempts + 1, last_error = error,
                   status = CASE WHEN x.attempts + 1 >= COALESCE(max_attempts, 3) THEN 'failed' ELSE 'pending' END,
                   not_before = pg_catalog.clock_timestamp()
                                + pg_catalog.make_interval(mins => (2 ^ x.attempts)::int),
                   processed_at = pg_catalog.clock_timestamp()
             WHERE x.id = q.id
            RETURNING x.status INTO status;
            actions := 0;
        END;
        RETURN NEXT;
    END LOOP;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_process_queue(int, int, int) IS
'Process due agentmem_ingest_queue items (each in its own subtransaction, retried with backoff); run it from pg_cronjobs with agentmem_schedule()';

CREATE FUNCTION @extschema@.agentmem_queue_stats()
RETURNS TABLE (status text, items bigint, oldest timestamptz, newest timestamptz)
LANGUAGE sql STABLE
AS $$
    SELECT q.status, pg_catalog.count(*), pg_catalog.min(q.enqueued_at), pg_catalog.max(q.enqueued_at)
      FROM @extschema@.agentmem_ingest_queue q GROUP BY q.status ORDER BY q.status
$$;

CREATE FUNCTION @extschema@.agentmem_purge_queue(older_than interval DEFAULT '7 days', include_failed boolean DEFAULT false)
RETURNS bigint
LANGUAGE sql
AS $$
    WITH d AS (DELETE FROM @extschema@.agentmem_ingest_queue q
                WHERE (q.status = 'done' OR (include_failed AND q.status = 'failed'))
                  AND q.processed_at < pg_catalog.now() - older_than RETURNING 1)
    SELECT pg_catalog.count(*) FROM d
$$;

-- ----------------------------------------------------------------
-- Traces become memory (needs pg_agenttrace in this database)
-- ----------------------------------------------------------------

-- Conversations already queued, and up to which span end.
CREATE TABLE @extschema@.agentmem_trace_conversations (
    conversation_id text        NOT NULL,
    tenant_key      text        NOT NULL,    -- tenant_id, '' for none
    last_span_end   timestamptz NOT NULL,
    queue_id        bigint,
    queued_at       timestamptz NOT NULL DEFAULT pg_catalog.now(),
    PRIMARY KEY (tenant_key, conversation_id)
);
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_trace_conversations', '');

-- The messages of an OpenTelemetry GenAI span: input messages plus output
-- messages, from the gen_ai.input.messages / gen_ai.output.messages
-- attributes (JSON string or array), or the older indexed
-- gen_ai.prompt.N.* / gen_ai.completion.N.* attributes.
CREATE FUNCTION @extschema@.agentmem__span_messages(attributes jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE
AS $$
    WITH a AS (SELECT COALESCE(attributes, '{}') AS j),
    semconv AS (
        SELECT COALESCE(
                 CASE pg_catalog.jsonb_typeof(a.j -> 'gen_ai.input.messages')
                      WHEN 'string' THEN (a.j ->> 'gen_ai.input.messages')::jsonb
                      WHEN 'array' THEN a.j -> 'gen_ai.input.messages' END, '[]')
            || COALESCE(
                 CASE pg_catalog.jsonb_typeof(a.j -> 'gen_ai.output.messages')
                      WHEN 'string' THEN (a.j ->> 'gen_ai.output.messages')::jsonb
                      WHEN 'array' THEN a.j -> 'gen_ai.output.messages' END, '[]') AS m
          FROM a),
    indexed AS (
        SELECT COALESCE(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                   'role', COALESCE(a.j ->> (x.kind || '.' || x.n || '.role'),
                                    CASE x.kind WHEN 'gen_ai.completion' THEN 'assistant' ELSE 'user' END),
                   'content', a.j ->> (x.kind || '.' || x.n || '.content'))
                   ORDER BY x.ord, x.n), '[]') AS m
          FROM a, LATERAL (SELECT k.kind, k.ord, (pg_catalog.regexp_match(key, '^' || k.kind || '\.(\d+)\.content$'))[1]::int AS n
                             FROM pg_catalog.jsonb_object_keys(a.j) AS key,
                                  (VALUES ('gen_ai.prompt', 1), ('gen_ai.completion', 2)) AS k(kind, ord)
                            WHERE key ~ ('^' || k.kind || '\.\d+\.content$')) x)
    SELECT CASE WHEN pg_catalog.jsonb_array_length(semconv.m) > 0 THEN semconv.m ELSE indexed.m END
      FROM semconv, indexed
$$;

-- Queue the conversations recorded by pg_agenttrace that have been quiet
-- for `idle` (and started within `lookback`), using the last chat span of
-- each conversation (its input messages carry the history).  A
-- conversation is queued again when new spans arrive.  user_id comes from
-- the span or resource attribute user.id / enduser.id, agent_id from the
-- GenAI agent id or name, session_id is left empty (memories are per
-- user).  Returns the number of conversations queued.
CREATE FUNCTION @extschema@.agentmem_enqueue_from_traces(
    tenant_id         text     DEFAULT NULL,
    idle              interval DEFAULT '10 minutes',
    lookback          interval DEFAULT '7 days',
    max_conversations int      DEFAULT 100,
    service_name      text     DEFAULT NULL)
RETURNS int
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    nsp  text;
    t    text := @extschema@.agentmem__tenant(tenant_id);
    c    record;
    msgs jsonb;
    qid  bigint;
    n    int := 0;
BEGIN
    SELECT ns.nspname INTO nsp FROM pg_catalog.pg_extension e
      JOIN pg_catalog.pg_namespace ns ON ns.oid = e.extnamespace
     WHERE e.extname = 'pg_agenttrace';
    IF nsp IS NULL THEN
        RAISE EXCEPTION 'agentmem_enqueue_from_traces needs the pg_agenttrace extension in this database';
    END IF;

    FOR c IN EXECUTE pg_catalog.format($q$
        WITH conv AS (
            SELECT s.conversation_id, pg_catalog.max(s.end_time) AS last_end
              FROM %1$I.agenttrace_spans s
             WHERE s.conversation_id IS NOT NULL
               AND s.start_time >= pg_catalog.now() - $1
               AND ($4::text IS NULL OR s.service_name = $4)
             GROUP BY s.conversation_id
            HAVING pg_catalog.max(s.end_time) < pg_catalog.now() - $2)
        SELECT conv.conversation_id, conv.last_end, last.attributes, last.resource,
               last.agent_id, last.agent_name, last.trace_id, last.span_id
          FROM conv
          LEFT JOIN %2$I.agentmem_trace_conversations tc
                 ON tc.tenant_key = COALESCE($3, '') AND tc.conversation_id = conv.conversation_id
          CROSS JOIN LATERAL (
                SELECT s.attributes, s.resource, s.agent_id, s.agent_name, s.trace_id, s.span_id
                  FROM %1$I.agenttrace_spans s
                 WHERE s.conversation_id = conv.conversation_id
                   AND s.start_time >= pg_catalog.now() - $1
                   AND (s.attributes ? 'gen_ai.input.messages' OR s.attributes ? 'gen_ai.output.messages'
                        OR s.attributes ? 'gen_ai.prompt.0.content')
                 ORDER BY s.end_time DESC LIMIT 1) last
         WHERE tc.conversation_id IS NULL OR conv.last_end > tc.last_span_end
         ORDER BY conv.last_end
         LIMIT $5 $q$, nsp, '@extschema@')
      USING lookback, idle, t, service_name, COALESCE(max_conversations, 100)
    LOOP
        msgs := @extschema@.agentmem__span_messages(c.attributes);
        CONTINUE WHEN pg_catalog.jsonb_array_length(msgs) = 0;
        qid := @extschema@.agentmem_enqueue(
                   tenant_id => t,
                   user_id => COALESCE(c.attributes ->> 'user.id', c.attributes ->> 'enduser.id',
                                       c.resource ->> 'user.id', c.resource ->> 'enduser.id'),
                   agent_id => COALESCE(c.agent_id, c.agent_name),
                   messages => msgs,
                   source => pg_catalog.jsonb_build_object('conversation_id', c.conversation_id,
                                 'trace_id', c.trace_id::text, 'span_id', c.span_id),
                   observed_at => c.last_end);
        INSERT INTO @extschema@.agentmem_trace_conversations AS x
               (conversation_id, tenant_key, last_span_end, queue_id)
        VALUES (c.conversation_id, COALESCE(t, ''), c.last_end, qid)
        ON CONFLICT (tenant_key, conversation_id)
        DO UPDATE SET last_span_end = EXCLUDED.last_span_end, queue_id = EXCLUDED.queue_id,
                      queued_at = pg_catalog.now();
        n := n + 1;
    END LOOP;
    RETURN n;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_enqueue_from_traces(text, interval, interval, int, text) IS
'Queue the conversations pg_agenttrace recorded (OpenTelemetry GenAI messages) for memory extraction once they have been idle';

-- Schedule background ingestion with pg_cronjobs (one job named
-- agentmem_ingest; calling it again replaces the schedule).  With
-- from_traces, each run also queues idle traced conversations first.
CREATE FUNCTION @extschema@.agentmem_schedule(
    schedule    text    DEFAULT '* * * * *',
    max_items   int     DEFAULT 20,
    from_traces boolean DEFAULT false,
    tenant_id   text    DEFAULT NULL)
RETURNS text
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    nsp text;
    cmd text;
BEGIN
    SELECT ns.nspname INTO nsp FROM pg_catalog.pg_extension e
      JOIN pg_catalog.pg_namespace ns ON ns.oid = e.extnamespace
     WHERE e.extname = 'pg_cronjobs';
    IF nsp IS NULL THEN
        RAISE EXCEPTION 'agentmem_schedule needs the pg_cronjobs extension in this database'
            USING HINT = 'Or call agentmem_process_queue() from your own scheduler.';
    END IF;
    cmd := CASE WHEN from_traces
                THEN pg_catalog.format('SELECT %I.agentmem_enqueue_from_traces(tenant_id => %L); ',
                                       '@extschema@', tenant_id)
                ELSE '' END
        || pg_catalog.format('SELECT count(*) FROM %I.agentmem_process_queue(%s)', '@extschema@', max_items);
    BEGIN
        EXECUTE pg_catalog.format('SELECT %I.cron_unschedule_named($1)', nsp) USING 'agentmem_ingest';
    EXCEPTION WHEN OTHERS THEN
        NULL;   -- no such job yet
    END;
    EXECUTE pg_catalog.format('SELECT %I.cron_schedule_named($1, $2, $3)', nsp)
        USING 'agentmem_ingest', schedule, cmd;
    RETURN cmd;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_schedule(text, int, boolean, text) IS
'Run agentmem_process_queue (and optionally agentmem_enqueue_from_traces) on a pg_cronjobs schedule';
