/* contrib/pg_agentmem/pg_agentmem--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_agentmem" to load this file. \quit

-- ================================================================
-- pg_agentmem: long-term memory for AI agents
--
-- * Memories are scoped by (tenant_id, user_id, agent_id, session_id);
--   any level may be NULL, meaning "shared at the broader level".
-- * Memories are versioned in time: superseding or forgetting a memory
--   closes its validity interval [valid_from, valid_to) instead of
--   deleting it, so the full history is queryable AS OF any time.
-- * Entities mentioned by memories and typed relations between entities
--   form a context graph (optionally registered with pg_graph so it can
--   be queried with graph_cypher()).
-- * agentmem_recall() fuses semantic (vector), keyword (full text),
--   graph-proximity, recency and importance signals with weighted
--   Reciprocal Rank Fusion.
--
-- Embeddings: the embedding column is a dimension-agnostic vector;
-- semantic recall only compares vectors with the query's dimension.
-- Once an installation settles on one model, fix the dimension and add
-- an HNSW index:
--   ALTER TABLE agentmem_memories ALTER COLUMN embedding TYPE vector(1536);
--   CREATE INDEX ON agentmem_memories USING hnsw (embedding vector_cosine_ops);
-- ================================================================

-- ----------------------------------------------------------------
-- Internal helpers needed by table definitions
-- ----------------------------------------------------------------

-- Normalized form of a name / phrase: lower case, runs of
-- non-alphanumerics collapsed to one space.
CREATE FUNCTION @extschema@.agentmem__norm(t text)
RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT
AS $$ SELECT pg_catalog.btrim(pg_catalog.regexp_replace(pg_catalog.lower(t), '[^[:alnum:]]+', ' ', 'g')) $$;

-- Normalized canonical name and aliases of an entity.
CREATE FUNCTION @extschema@.agentmem__names(name text, aliases text[])
RETURNS text[] LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    SELECT pg_catalog.array_agg(DISTINCT n ORDER BY n)
      FROM (SELECT @extschema@.agentmem__norm(name) AS n
            UNION ALL
            SELECT @extschema@.agentmem__norm(a) FROM pg_catalog.unnest(aliases) a) s
     WHERE n IS NOT NULL AND n <> ''
$$;

-- Hash used for deduplication: whitespace-collapsed, case-folded content.
CREATE FUNCTION @extschema@.agentmem__hash(content text)
RETURNS bytea LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT
AS $$
    SELECT pg_catalog.sha256(pg_catalog.convert_to(
        pg_catalog.lower(pg_catalog.btrim(pg_catalog.regexp_replace(content, '\s+', ' ', 'g'))), 'UTF8'))
$$;

-- ----------------------------------------------------------------
-- Tables
-- ----------------------------------------------------------------

-- Memory and entity ids share one sequence so that they are unique
-- across both (pg_graph requires globally unique vertex keys).
CREATE SEQUENCE @extschema@.agentmem_id_seq;

CREATE TABLE @extschema@.agentmem_memories (
    id            bigint      PRIMARY KEY DEFAULT pg_catalog.nextval('@extschema@.agentmem_id_seq'),
    tenant_id     text        CHECK (tenant_id <> ''),
    user_id       text        CHECK (user_id <> ''),
    agent_id      text        CHECK (agent_id <> ''),
    session_id    text        CHECK (session_id <> ''),
    kind          text        NOT NULL DEFAULT 'fact' CHECK (kind <> ''),
    content       text        NOT NULL CHECK (pg_catalog.btrim(content) <> ''),
    metadata      jsonb       NOT NULL DEFAULT '{}' CHECK (pg_catalog.jsonb_typeof(metadata) = 'object'),
    embedding     vector,
    importance    real        NOT NULL DEFAULT 0.5 CHECK (importance BETWEEN 0 AND 1),
    source        jsonb       NOT NULL DEFAULT '{}' CHECK (pg_catalog.jsonb_typeof(source) = 'object'),
    content_hash  bytea       NOT NULL,
    tsv           tsvector    GENERATED ALWAYS AS (pg_catalog.to_tsvector('pg_catalog.english'::regconfig, content)) STORED,
    created_at    timestamptz NOT NULL DEFAULT pg_catalog.now(),
    valid_from    timestamptz NOT NULL DEFAULT pg_catalog.now(),
    valid_to      timestamptz,
    superseded_by bigint      REFERENCES @extschema@.agentmem_memories (id) ON DELETE SET NULL,
    forgotten_at  timestamptz,
    access_count  bigint      NOT NULL DEFAULT 0,
    last_accessed timestamptz,
    CHECK (valid_to IS NULL OR valid_to >= valid_from)
);

CREATE TABLE @extschema@.agentmem_entities (
    id          bigint      PRIMARY KEY DEFAULT pg_catalog.nextval('@extschema@.agentmem_id_seq'),
    tenant_id   text        CHECK (tenant_id <> ''),
    kind        text        NOT NULL DEFAULT 'entity' CHECK (kind <> ''),
    name        text        NOT NULL CHECK (@extschema@.agentmem__norm(name) <> ''),
    aliases     text[]      NOT NULL DEFAULT '{}',
    metadata    jsonb       NOT NULL DEFAULT '{}' CHECK (pg_catalog.jsonb_typeof(metadata) = 'object'),
    names_norm  text[]      GENERATED ALWAYS AS (@extschema@.agentmem__names(name, aliases)) STORED,
    -- a tenant entity that overlays a global entity (see agentmem_entity())
    global_id   bigint      REFERENCES @extschema@.agentmem_entities (id) ON DELETE SET NULL,
    created_at  timestamptz NOT NULL DEFAULT pg_catalog.now(),
    CHECK (global_id IS NULL OR tenant_id IS NOT NULL)
);

CREATE TABLE @extschema@.agentmem_memory_entities (
    memory_id bigint NOT NULL REFERENCES @extschema@.agentmem_memories (id) ON DELETE CASCADE,
    entity_id bigint NOT NULL REFERENCES @extschema@.agentmem_entities (id) ON DELETE CASCADE,
    role      text   NOT NULL DEFAULT 'mention',
    PRIMARY KEY (memory_id, entity_id)
);

CREATE TABLE @extschema@.agentmem_entity_relations (
    id          bigint      GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    src_id      bigint      NOT NULL REFERENCES @extschema@.agentmem_entities (id) ON DELETE CASCADE,
    dst_id      bigint      NOT NULL REFERENCES @extschema@.agentmem_entities (id) ON DELETE CASCADE,
    relation    text        NOT NULL CHECK (relation <> ''),
    weight      real        NOT NULL DEFAULT 1 CHECK (weight >= 0),
    metadata    jsonb       NOT NULL DEFAULT '{}',
    source      jsonb       NOT NULL DEFAULT '{}',
    valid_from  timestamptz NOT NULL DEFAULT pg_catalog.now(),
    valid_to    timestamptz,
    CHECK (valid_to IS NULL OR valid_to >= valid_from)
);

CREATE TABLE @extschema@.agentmem_settings (
    key   text PRIMARY KEY,
    value text
);
INSERT INTO @extschema@.agentmem_settings VALUES ('notify', 'off'), ('embedding_model', NULL);

-- Indexes: keyword search, metadata filters, scope and validity filters,
-- dedup of current versions, entity lookup by any normalized name.
CREATE INDEX agentmem_memories_tsv_idx ON @extschema@.agentmem_memories USING gin (tsv);
CREATE INDEX agentmem_memories_metadata_idx ON @extschema@.agentmem_memories USING gin (metadata jsonb_path_ops);
CREATE INDEX agentmem_memories_scope_idx ON @extschema@.agentmem_memories (tenant_id, user_id, agent_id, session_id, valid_from);
CREATE INDEX agentmem_memories_valid_idx ON @extschema@.agentmem_memories (valid_from, valid_to);
CREATE INDEX agentmem_memories_superseded_idx ON @extschema@.agentmem_memories (superseded_by);
CREATE UNIQUE INDEX agentmem_memories_dedup_idx ON @extschema@.agentmem_memories
    (content_hash, (COALESCE(tenant_id, '')), (COALESCE(user_id, '')),
     (COALESCE(agent_id, '')), (COALESCE(session_id, '')))
    WHERE valid_to IS NULL;
CREATE UNIQUE INDEX agentmem_entities_name_idx ON @extschema@.agentmem_entities
    ((COALESCE(tenant_id, '')), (@extschema@.agentmem__norm(name)));
CREATE INDEX agentmem_entities_names_idx ON @extschema@.agentmem_entities USING gin (names_norm);
CREATE INDEX agentmem_entities_global_idx ON @extschema@.agentmem_entities (global_id);
CREATE INDEX agentmem_memory_entities_entity_idx ON @extschema@.agentmem_memory_entities (entity_id);
CREATE INDEX agentmem_entity_relations_src_idx ON @extschema@.agentmem_entity_relations (src_id, valid_from);
CREATE INDEX agentmem_entity_relations_dst_idx ON @extschema@.agentmem_entity_relations (dst_id, valid_from);
CREATE UNIQUE INDEX agentmem_entity_relations_current_idx ON @extschema@.agentmem_entity_relations
    (src_id, dst_id, relation) WHERE valid_to IS NULL;

COMMENT ON TABLE @extschema@.agentmem_memories IS
'pg_agentmem: memories; one row per version, current versions have valid_to IS NULL';
COMMENT ON TABLE @extschema@.agentmem_entities IS
'pg_agentmem: entities (people, projects, places, ...) mentioned by memories; tenant_id NULL = global, global_id = the global entity a tenant entity overlays';
COMMENT ON TABLE @extschema@.agentmem_memory_entities IS
'pg_agentmem: memory -> entity mentions';
COMMENT ON TABLE @extschema@.agentmem_entity_relations IS
'pg_agentmem: typed, weighted, time-versioned relations between entities';
COMMENT ON TABLE @extschema@.agentmem_settings IS
'pg_agentmem: settings (notify, embedding_model); change with agentmem_configure()';

SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_memories', '');
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_entities', '');
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_memory_entities', '');
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_entity_relations', '');
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_settings', '');
SELECT pg_catalog.pg_extension_config_dump('@extschema@.agentmem_id_seq', '');

-- ----------------------------------------------------------------
-- Settings, notifications, embeddings
-- ----------------------------------------------------------------

CREATE FUNCTION @extschema@.agentmem__setting(p_key text)
RETURNS text LANGUAGE sql STABLE
AS $$ SELECT s.value FROM @extschema@.agentmem_settings s WHERE s.key = p_key $$;

-- agentmem_configure(): set notify on/off and/or the pg_embeddings model
-- ('name@version') used to embed memories and queries that come without
-- an embedding.  Pass embedding_model => '' to clear it.  Returns all
-- settings.
CREATE FUNCTION @extschema@.agentmem_configure(
    notify          boolean DEFAULT NULL,
    embedding_model text    DEFAULT NULL)
RETURNS jsonb
LANGUAGE plpgsql
AS $$
BEGIN
    IF notify IS NOT NULL THEN
        UPDATE @extschema@.agentmem_settings SET value = CASE WHEN notify THEN 'on' ELSE 'off' END
         WHERE key = 'notify';
    END IF;
    IF embedding_model IS NOT NULL THEN
        IF embedding_model = '' THEN
            UPDATE @extschema@.agentmem_settings SET value = NULL WHERE key = 'embedding_model';
        ELSE
            IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_extension WHERE extname = 'pg_embeddings') THEN
                RAISE EXCEPTION 'embedding_model requires the pg_embeddings extension';
            END IF;
            IF pg_catalog.strpos(embedding_model, '@') = 0 THEN
                RAISE EXCEPTION 'embedding_model must be given as name@version';
            END IF;
            UPDATE @extschema@.agentmem_settings SET value = embedding_model WHERE key = 'embedding_model';
        END IF;
    END IF;
    RETURN (SELECT pg_catalog.jsonb_object_agg(s.key, s.value ORDER BY s.key)
              FROM @extschema@.agentmem_settings s);
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_configure(boolean, text) IS
'Enable/disable pg_notify(''agentmem'', ...) events and set the pg_embeddings model (name@version) for automatic embeddings';

-- Embed text with the configured pg_embeddings model; NULL if none.
CREATE FUNCTION @extschema@.agentmem__embed(p_text text)
RETURNS vector
LANGUAGE plpgsql
AS $$
DECLARE
    model text := @extschema@.agentmem__setting('embedding_model');
    nsp   text;
    v     vector;
BEGIN
    IF model IS NULL OR p_text IS NULL THEN
        RETURN NULL;
    END IF;
    SELECT n.nspname INTO nsp FROM pg_catalog.pg_extension e
      JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
     WHERE e.extname = 'pg_embeddings';
    IF nsp IS NULL THEN
        RAISE EXCEPTION 'embedding_model is set but pg_embeddings is not installed'
            USING HINT = 'Run SELECT agentmem_configure(embedding_model => '''') to clear it.';
    END IF;
    EXECUTE pg_catalog.format('SELECT %I.embedding_embed($1, NULL, $2)', nsp) INTO v USING model, p_text;
    RETURN v;
END;
$$;

-- Indexing webhook: pg_notify('agentmem', payload) when notify = on.
-- The payload carries ids and scope only (never content); it is also
-- kept in the session setting agentmem.last_notify for inspection.
CREATE FUNCTION @extschema@.agentmem__notify(p_op text, m @extschema@.agentmem_memories, p_extra jsonb DEFAULT '{}')
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    payload jsonb;
BEGIN
    IF @extschema@.agentmem__setting('notify') IS DISTINCT FROM 'on' THEN
        RETURN;
    END IF;
    payload := pg_catalog.jsonb_build_object(
        'op', p_op, 'id', m.id, 'kind', m.kind,
        'scope', pg_catalog.jsonb_strip_nulls(pg_catalog.jsonb_build_object(
            'tenant_id', m.tenant_id, 'user_id', m.user_id,
            'agent_id', m.agent_id, 'session_id', m.session_id)))
        || COALESCE(p_extra, '{}');
    PERFORM pg_catalog.pg_notify('agentmem', payload::text);
    PERFORM pg_catalog.set_config('agentmem.last_notify', payload::text, false);
END;
$$;

-- ----------------------------------------------------------------
-- Entities and relations
-- ----------------------------------------------------------------

-- Find an entity by canonical name or alias (case/punctuation
-- insensitive) and create it when missing; new aliases and metadata are
-- merged in, kind replaces the default 'entity'.
--
-- Tenancy: a call with a tenant_id only ever reads and writes that
-- tenant's entities and never modifies a global (tenant_id IS NULL)
-- entity.  When the name is not known in the tenant but matches a global
-- entity, the tenant gets its own overlay entity: a copy of the global
-- entity's name, kind, aliases and metadata (plus the caller's additions)
-- with global_id pointing at the global entity.  Recall treats an overlay
-- and its global entity as one node of the context graph, so the tenant
-- still benefits from global relations, while its aliases, metadata,
-- mentions and relations stay private to the tenant.  A call without a
-- tenant_id works on global entities only.
CREATE FUNCTION @extschema@.agentmem_entity(
    name      text,
    kind      text   DEFAULT NULL,
    tenant_id text   DEFAULT NULL,
    aliases   text[] DEFAULT NULL,
    metadata  jsonb  DEFAULT NULL)
RETURNS bigint
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    norm  text := @extschema@.agentmem__norm(name);
    eid   bigint;
    g     @extschema@.agentmem_entities;
    extra text[];
BEGIN
    IF norm IS NULL OR norm = '' THEN
        RAISE EXCEPTION 'entity name must contain at least one letter or digit';
    END IF;
    -- the scope's own entity (global entities for tenant_id NULL)
    SELECT e.id INTO eid FROM @extschema@.agentmem_entities e
     WHERE e.names_norm @> ARRAY[norm]
       AND e.tenant_id IS NOT DISTINCT FROM tenant_id
     ORDER BY (@extschema@.agentmem__norm(e.name) = norm) DESC, e.id
     LIMIT 1;
    IF eid IS NULL AND tenant_id IS NOT NULL THEN
        SELECT * INTO g FROM @extschema@.agentmem_entities e
         WHERE e.names_norm @> ARRAY[norm] AND e.tenant_id IS NULL
         ORDER BY (@extschema@.agentmem__norm(e.name) = norm) DESC, e.id
         LIMIT 1;
        IF FOUND THEN
            -- an overlay of g that the tenant already has (reached under
            -- another of g's names), or a tenant entity with g's name
            SELECT e.id INTO eid FROM @extschema@.agentmem_entities e
             WHERE e.tenant_id = tenant_id
               AND (e.global_id = g.id
                    OR @extschema@.agentmem__norm(e.name) = @extschema@.agentmem__norm(g.name))
             ORDER BY (e.global_id IS NOT DISTINCT FROM g.id) DESC, e.id
             LIMIT 1;
            IF eid IS NULL THEN
                BEGIN
                    INSERT INTO @extschema@.agentmem_entities AS e
                           (tenant_id, kind, name, aliases, metadata, global_id)
                    VALUES (tenant_id,
                            CASE WHEN kind IS NOT NULL AND g.kind = 'entity' THEN kind ELSE g.kind END,
                            g.name,
                            ARRAY(SELECT DISTINCT x
                                    FROM pg_catalog.unnest(g.aliases || pg_catalog.btrim(name)
                                                           || COALESCE(aliases, '{}')) x
                                   WHERE @extschema@.agentmem__norm(x) <> @extschema@.agentmem__norm(g.name)
                                   ORDER BY x),
                            g.metadata || COALESCE(metadata, '{}'), g.id)
                    RETURNING e.id INTO eid;
                    RETURN eid;
                EXCEPTION WHEN unique_violation THEN
                    -- created concurrently
                    SELECT e.id INTO eid FROM @extschema@.agentmem_entities e
                     WHERE e.tenant_id = tenant_id
                       AND @extschema@.agentmem__norm(e.name) = @extschema@.agentmem__norm(g.name);
                END;
            END IF;
            -- from now on the name resolves to the tenant's entity directly
            extra := ARRAY[pg_catalog.btrim(name)];
        END IF;
    END IF;
    IF eid IS NULL THEN
        BEGIN
            INSERT INTO @extschema@.agentmem_entities AS e (tenant_id, kind, name, aliases, metadata)
            VALUES (tenant_id, COALESCE(kind, 'entity'), pg_catalog.btrim(name),
                    COALESCE(aliases, '{}'), COALESCE(metadata, '{}'))
            RETURNING e.id INTO eid;
        EXCEPTION WHEN unique_violation THEN
            -- created concurrently
            SELECT e.id INTO eid FROM @extschema@.agentmem_entities e
             WHERE e.tenant_id IS NOT DISTINCT FROM tenant_id
               AND @extschema@.agentmem__norm(e.name) = norm;
        END;
        RETURN eid;
    END IF;
    -- eid is an entity of the caller's own scope (never a global one for
    -- a tenant call; the tenant_id condition makes sure)
    UPDATE @extschema@.agentmem_entities e
       SET aliases = ARRAY(SELECT DISTINCT a
                             FROM pg_catalog.unnest(e.aliases || COALESCE(aliases, '{}')
                                                    || COALESCE(extra, '{}')) a
                            WHERE @extschema@.agentmem__norm(a) <> @extschema@.agentmem__norm(e.name)
                            ORDER BY a),
           kind = CASE WHEN kind IS NOT NULL AND e.kind = 'entity' THEN kind ELSE e.kind END,
           metadata = e.metadata || COALESCE(metadata, '{}')
     WHERE e.id = eid AND e.tenant_id IS NOT DISTINCT FROM tenant_id
       AND (aliases IS NOT NULL OR metadata IS NOT NULL OR (kind IS NOT NULL AND e.kind = 'entity')
            OR NOT (e.names_norm @> ARRAY[norm]));
    RETURN eid;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_entity(text, text, text, text[], jsonb) IS
'Resolve an entity by name or alias within the tenant (a global match gets a tenant overlay entity; global entities are never modified from a tenant); create it when missing; merge aliases/metadata';

-- Link two entities (created on demand, in the tenant: see
-- agentmem_entity()).  The relation name is trimmed.  Re-linking an
-- existing current relation with a different weight/metadata closes the
-- old version.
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
RETURNS bigint
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    a   bigint;
    b   bigint;
    cur @extschema@.agentmem_entity_relations;
    rid bigint;
    rel text := pg_catalog.btrim(relation);
    vf  timestamptz := COALESCE(valid_from, pg_catalog.now());
BEGIN
    IF rel IS NULL OR rel = '' THEN
        RAISE EXCEPTION 'relation must not be empty';
    END IF;
    a := @extschema@.agentmem_entity(src, src_kind, tenant_id);
    b := @extschema@.agentmem_entity(dst, dst_kind, tenant_id);
    SELECT * INTO cur FROM @extschema@.agentmem_entity_relations r
     WHERE r.src_id = a AND r.dst_id = b AND r.relation = rel AND r.valid_to IS NULL
     FOR UPDATE;
    IF FOUND THEN
        IF cur.weight = COALESCE(weight, 1) AND cur.metadata = COALESCE(metadata, cur.metadata) THEN
            RETURN cur.id;
        END IF;
        UPDATE @extschema@.agentmem_entity_relations r
           SET valid_to = GREATEST(vf, r.valid_from) WHERE r.id = cur.id;
    END IF;
    INSERT INTO @extschema@.agentmem_entity_relations AS r
           (src_id, dst_id, relation, weight, metadata, source, valid_from)
    VALUES (a, b, rel, COALESCE(weight, 1),
            COALESCE(metadata, cur.metadata, '{}'), COALESCE(source, '{}'),
            GREATEST(vf, COALESCE(cur.valid_from, vf)))
    RETURNING r.id INTO rid;
    RETURN rid;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_link(text, text, text, real, text, jsonb, text, text, jsonb, timestamptz) IS
'Relate two entities (src -relation-> dst) with a weight; versions are kept in time';

-- Close the current relation(s) src -relation-> dst (all relations if
-- relation is NULL) between entities of the tenant (global entities for
-- tenant_id NULL).  Returns the number of relations closed.
CREATE FUNCTION @extschema@.agentmem_unlink(
    src       text,
    relation  text,
    dst       text,
    tenant_id text DEFAULT NULL)
RETURNS bigint
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    n   bigint;
    rel text := pg_catalog.btrim(relation);
BEGIN
    UPDATE @extschema@.agentmem_entity_relations r
       SET valid_to = GREATEST(pg_catalog.now(), r.valid_from)
      FROM @extschema@.agentmem_entities s, @extschema@.agentmem_entities d
     WHERE r.src_id = s.id AND r.dst_id = d.id AND r.valid_to IS NULL
       AND (rel IS NULL OR r.relation = rel)
       AND s.names_norm @> ARRAY[@extschema@.agentmem__norm(src)]
       AND d.names_norm @> ARRAY[@extschema@.agentmem__norm(dst)]
       AND s.tenant_id IS NOT DISTINCT FROM tenant_id
       AND d.tenant_id IS NOT DISTINCT FROM tenant_id;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END;
$$;

-- Link a memory to the entities of an entities argument: a jsonb array of
-- names or of objects {"name", "kind", "aliases", "role"}.
CREATE FUNCTION @extschema@.agentmem__link_entities(p_memory bigint, p_tenant text, p_entities jsonb)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    e   jsonb;
    eid bigint;
BEGIN
    IF p_entities IS NULL OR p_entities = 'null'::jsonb THEN
        RETURN;
    END IF;
    IF pg_catalog.jsonb_typeof(p_entities) <> 'array' THEN
        RAISE EXCEPTION 'entities must be a jsonb array of names or {"name": ...} objects';
    END IF;
    FOR e IN SELECT * FROM pg_catalog.jsonb_array_elements(p_entities) LOOP
        IF pg_catalog.jsonb_typeof(e) = 'string' THEN
            eid := @extschema@.agentmem_entity(e #>> '{}', NULL, p_tenant);
            INSERT INTO @extschema@.agentmem_memory_entities (memory_id, entity_id)
            VALUES (p_memory, eid) ON CONFLICT DO NOTHING;
        ELSIF pg_catalog.jsonb_typeof(e) = 'object' AND e ? 'name' THEN
            eid := @extschema@.agentmem_entity(
                e ->> 'name', e ->> 'kind', p_tenant,
                CASE WHEN e ? 'aliases'
                     THEN ARRAY(SELECT pg_catalog.jsonb_array_elements_text(e -> 'aliases')) END,
                e -> 'metadata');
            INSERT INTO @extschema@.agentmem_memory_entities (memory_id, entity_id, role)
            VALUES (p_memory, eid, COALESCE(e ->> 'role', 'mention')) ON CONFLICT DO NOTHING;
        ELSE
            RAISE EXCEPTION 'invalid entity %: expected a name or an object with "name"', e;
        END IF;
    END LOOP;
END;
$$;

-- ----------------------------------------------------------------
-- Remember / update / forget
-- ----------------------------------------------------------------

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
RETURNS bigint
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    old   @extschema@.agentmem_memories;
    m     @extschema@.agentmem_memories;
    h     bytea;
    mid   bigint;
    t     text := tenant_id;
    u     text := user_id;
    a     text := agent_id;
    s     text := session_id;
    emb   vector := embedding;
    vf    timestamptz := COALESCE(observed_at, pg_catalog.now());
BEGIN
    IF content IS NULL OR pg_catalog.btrim(content) = '' THEN
        RAISE EXCEPTION 'content must not be NULL or empty';
    END IF;
    IF metadata IS NOT NULL AND pg_catalog.jsonb_typeof(metadata) <> 'object' THEN
        RAISE EXCEPTION 'metadata must be a jsonb object';
    END IF;

    IF supersedes IS NOT NULL THEN
        SELECT * INTO old FROM @extschema@.agentmem_memories x WHERE x.id = supersedes FOR UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'memory % does not exist', supersedes;
        END IF;
        IF old.valid_to IS NOT NULL THEN
            RAISE EXCEPTION 'memory % is not current (it was %)', supersedes,
                CASE WHEN old.superseded_by IS NOT NULL
                     THEN 'superseded by memory ' || old.superseded_by ELSE 'forgotten' END
                USING HINT = 'Supersede the current version (see agentmem_history()).';
        END IF;
        -- a new version keeps the scope of the old one unless one is given
        IF t IS NULL AND u IS NULL AND a IS NULL AND s IS NULL THEN
            t := old.tenant_id; u := old.user_id; a := old.agent_id; s := old.session_id;
        END IF;
    END IF;

    h := @extschema@.agentmem__hash(content);

    -- dedup: identical normalized content among the current memories of the scope
    SELECT * INTO m FROM @extschema@.agentmem_memories x
     WHERE x.content_hash = h AND x.valid_to IS NULL
       AND x.tenant_id IS NOT DISTINCT FROM t AND x.user_id IS NOT DISTINCT FROM u
       AND x.agent_id IS NOT DISTINCT FROM a AND x.session_id IS NOT DISTINCT FROM s
     FOR UPDATE;

    IF NOT FOUND THEN
        IF emb IS NULL THEN
            emb := @extschema@.agentmem__embed(content);
        END IF;
        BEGIN
            INSERT INTO @extschema@.agentmem_memories AS x
                   (tenant_id, user_id, agent_id, session_id, kind, content, metadata,
                    embedding, importance, source, content_hash, valid_from)
            VALUES (t, u, a, s, COALESCE(kind, 'fact'), content, COALESCE(metadata, '{}'),
                    emb, COALESCE(importance, 0.5), COALESCE(source, '{}'), h, vf)
            RETURNING * INTO m;
        EXCEPTION WHEN unique_violation THEN
            -- a concurrent session inserted the same memory first
            SELECT * INTO m FROM @extschema@.agentmem_memories x
             WHERE x.content_hash = h AND x.valid_to IS NULL
               AND x.tenant_id IS NOT DISTINCT FROM t AND x.user_id IS NOT DISTINCT FROM u
               AND x.agent_id IS NOT DISTINCT FROM a AND x.session_id IS NOT DISTINCT FROM s
             FOR UPDATE;
            IF NOT FOUND THEN
                RAISE;
            END IF;
            mid := m.id;
        END;
        IF mid IS NULL THEN
            mid := m.id;
            IF entities IS NULL AND old.id IS NOT NULL THEN
                -- a new version keeps the entity links of the old one, by
                -- id (re-resolving names could pick a different entity:
                -- another one answering to the name, or one renamed);
                -- entities of another tenant (the version moved to another
                -- scope) are resolved by name in the new tenant instead
                INSERT INTO @extschema@.agentmem_memory_entities (memory_id, entity_id, role)
                SELECT mid, me.entity_id, me.role
                  FROM @extschema@.agentmem_memory_entities me
                  JOIN @extschema@.agentmem_entities e ON e.id = me.entity_id
                 WHERE me.memory_id = old.id
                   AND (e.tenant_id IS NOT DISTINCT FROM t OR e.tenant_id IS NULL)
                ON CONFLICT DO NOTHING;
                PERFORM @extschema@.agentmem__link_entities(mid, t,
                    (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', e.name, 'role', me.role))
                       FROM @extschema@.agentmem_memory_entities me
                       JOIN @extschema@.agentmem_entities e ON e.id = me.entity_id
                      WHERE me.memory_id = old.id
                        AND e.tenant_id IS DISTINCT FROM t AND e.tenant_id IS NOT NULL));
            ELSE
                PERFORM @extschema@.agentmem__link_entities(mid, t, entities);
            END IF;
            IF old.id IS NOT NULL THEN
                UPDATE @extschema@.agentmem_memories x
                   SET valid_to = GREATEST(vf, x.valid_from), superseded_by = mid
                 WHERE x.id = old.id;
                PERFORM @extschema@.agentmem__notify('update', m,
                    pg_catalog.jsonb_build_object('supersedes', old.id));
            ELSE
                PERFORM @extschema@.agentmem__notify('remember', m);
            END IF;
            RETURN mid;
        END IF;
    END IF;

    -- duplicate: bump the existing memory
    mid := m.id;
    UPDATE @extschema@.agentmem_memories x
       SET access_count = x.access_count + 1,
           last_accessed = pg_catalog.now(),
           importance = GREATEST(x.importance, COALESCE(importance, 0)),
           metadata = x.metadata || COALESCE(metadata, '{}'),
           embedding = COALESCE(x.embedding, emb)
     WHERE x.id = mid;
    PERFORM @extschema@.agentmem__link_entities(mid, t, entities);
    IF old.id IS NOT NULL AND old.id <> mid THEN
        UPDATE @extschema@.agentmem_memories x
           SET valid_to = GREATEST(pg_catalog.now(), x.valid_from), superseded_by = mid
         WHERE x.id = old.id;
        PERFORM @extschema@.agentmem__notify('update', m,
            pg_catalog.jsonb_build_object('supersedes', old.id, 'dedup', true));
    ELSE
        PERFORM @extschema@.agentmem__notify('remember', m, '{"dedup": true}');
    END IF;
    RETURN mid;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_remember(text, text, text, text, text, text, jsonb, jsonb, vector, real, bigint, jsonb, timestamptz) IS
'Store a memory in a scope; identical normalized content in the same scope returns (and bumps) the existing memory; supersedes => id makes it a new version of that memory';

-- New version of a memory; omitted arguments are carried over.
CREATE FUNCTION @extschema@.agentmem_update(
    id          bigint,
    content     text,
    metadata    jsonb       DEFAULT NULL,
    embedding   vector      DEFAULT NULL,
    importance  real        DEFAULT NULL,
    kind        text        DEFAULT NULL,
    entities    jsonb       DEFAULT NULL,
    source      jsonb       DEFAULT NULL)
RETURNS bigint
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    old @extschema@.agentmem_memories;
BEGIN
    SELECT * INTO old FROM @extschema@.agentmem_memories x WHERE x.id = id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'memory % does not exist', id;
    END IF;
    RETURN @extschema@.agentmem_remember(
        tenant_id  => old.tenant_id,
        user_id    => old.user_id,
        agent_id   => old.agent_id,
        session_id => old.session_id,
        content    => content,
        kind       => COALESCE(kind, old.kind),
        metadata   => COALESCE(metadata, old.metadata),
        entities   => entities,
        embedding  => CASE WHEN embedding IS NOT NULL THEN embedding
                           WHEN @extschema@.agentmem__hash(content) = old.content_hash THEN old.embedding END,
        importance => COALESCE(importance, old.importance),
        supersedes => old.id,
        source     => COALESCE(source, old.source));
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_update(bigint, text, jsonb, vector, real, text, jsonb, jsonb) IS
'Supersede a memory with new content (the old version is closed, not deleted); returns the new id';

-- All versions in the history of a memory (connected through
-- superseded_by), oldest first.
CREATE FUNCTION @extschema@.agentmem_history(id bigint)
RETURNS TABLE (version int, memory_id bigint, kind text, content text, metadata jsonb,
               importance real, valid_from timestamptz, valid_to timestamptz,
               superseded_by bigint, forgotten_at timestamptz, is_current boolean)
LANGUAGE sql STABLE
AS $$
    WITH RECURSIVE fwd(id, depth) AS (
        SELECT agentmem_history.id, 0
        UNION
        SELECT m.superseded_by, f.depth + 1
          FROM @extschema@.agentmem_memories m JOIN fwd f ON m.id = f.id
         WHERE m.superseded_by IS NOT NULL AND f.depth < 100000
    ),
    head AS (SELECT f.id FROM fwd f ORDER BY f.depth DESC LIMIT 1),
    chain(id) AS (
        SELECT h.id FROM head h
        UNION
        SELECT m.id FROM @extschema@.agentmem_memories m JOIN chain c ON m.superseded_by = c.id
    )
    SELECT (pg_catalog.row_number() OVER (ORDER BY m.valid_from, m.id))::int,
           m.id, m.kind, m.content, m.metadata, m.importance, m.valid_from, m.valid_to,
           m.superseded_by, m.forgotten_at, m.valid_to IS NULL
      FROM chain c JOIN @extschema@.agentmem_memories m ON m.id = c.id
     ORDER BY m.valid_from, m.id
$$;

COMMENT ON FUNCTION @extschema@.agentmem_history(bigint) IS
'Every version of a memory (superseded, forgotten and current), oldest first';

-- Forget a memory.  Soft (default): close the current version (history
-- stays queryable AS OF earlier times).  Hard: delete every version of
-- the memory's history, with its entity links.
CREATE FUNCTION @extschema@.agentmem_forget(id bigint, hard boolean DEFAULT false)
RETURNS boolean
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    m   @extschema@.agentmem_memories;
    ids bigint[];
BEGIN
    SELECT * INTO m FROM @extschema@.agentmem_memories x WHERE x.id = id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    IF COALESCE(hard, false) THEN
        SELECT pg_catalog.array_agg(h.memory_id) INTO ids FROM @extschema@.agentmem_history(id) h;
        DELETE FROM @extschema@.agentmem_memories x WHERE x.id = ANY (ids);
        PERFORM @extschema@.agentmem__notify('forget', m,
            pg_catalog.jsonb_build_object('hard', true, 'deleted', pg_catalog.to_jsonb(ids)));
        RETURN true;
    END IF;
    IF m.valid_to IS NOT NULL THEN
        RETURN false;
    END IF;
    UPDATE @extschema@.agentmem_memories x
       SET valid_to = GREATEST(pg_catalog.now(), x.valid_from), forgotten_at = pg_catalog.now()
     WHERE x.id = id;
    PERFORM @extschema@.agentmem__notify('forget', m, '{"hard": false}');
    RETURN true;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_forget(bigint, boolean) IS
'Forget a memory: soft closes its validity (kept for AS OF queries), hard deletes all its versions';

-- ----------------------------------------------------------------
-- Recall
-- ----------------------------------------------------------------

-- Word n-grams (1..n words) of the normalized text, used to find entity
-- names mentioned in a query through the GIN index on names_norm.
CREATE FUNCTION @extschema@.agentmem__ngrams(t text, n int DEFAULT 4)
RETURNS text[] LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
    WITH w AS (SELECT pg_catalog.regexp_split_to_array(@extschema@.agentmem__norm(t), ' ') AS a)
    SELECT COALESCE(pg_catalog.array_agg(DISTINCT pg_catalog.array_to_string(w.a[i:i + l - 1], ' ')), '{}')
      FROM w, pg_catalog.generate_series(1, COALESCE(pg_catalog.array_length(w.a, 1), 0)) i,
           pg_catalog.generate_series(1, n) l
     WHERE i + l - 1 <= pg_catalog.array_length(w.a, 1) AND w.a[1] <> ''
$$;

-- Effective recall parameters: documented defaults overridden by weights.
CREATE FUNCTION @extschema@.agentmem_default_weights()
RETURNS jsonb LANGUAGE sql IMMUTABLE
AS $$
    SELECT '{"semantic": 1.0, "keyword": 1.0, "graph": 0.8, "recency": 0.3, "importance": 0.2,
             "rrf_k": 60, "half_life_hours": 168, "graph_hops": 2, "graph_decay": 0.5}'::jsonb
$$;

COMMENT ON FUNCTION @extschema@.agentmem_default_weights() IS
'Default recall weights and parameters; override any of them through the weights argument of agentmem_recall()';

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
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    w         jsonb := @extschema@.agentmem_default_weights();
    f         jsonb := COALESCE(filters, '{}');
    key       text;
    w_sem     float8;
    w_kw      float8;
    w_graph   float8;
    w_rec     float8;
    w_imp     float8;
    rrf_k     float8;
    half_life float8;
    hops      int;
    decay     float8;
    pool      int;
    kk        int := COALESCE(k, 10);
    t_as_of   timestamptz := COALESCE(as_of, pg_catalog.now());
    qvec      vector := query_embedding;
    tq        tsquery;
    seeds     bigint[];
    best_ids  bigint[] := '{}';   -- graph walk: best strength per entity
    best_s    float8[] := '{}';
    fr_ids    bigint[];           -- graph walk: entities improved in the last hop
    fr_s      float8[];
    ent_all   boolean;
    exact     boolean := false;
    kinds     text[];
    meta      jsonb;
    t_from    timestamptz;
    t_to      timestamptz;
    min_imp   real;
    any_query boolean;
    r         record;
    ids       bigint[] := '{}';
BEGIN
    IF kk <= 0 THEN
        RAISE EXCEPTION 'k must be positive';
    END IF;

    -- weights / parameters
    IF weights IS NOT NULL THEN
        IF pg_catalog.jsonb_typeof(weights) <> 'object' THEN
            RAISE EXCEPTION 'weights must be a jsonb object';
        END IF;
        FOR key IN SELECT pg_catalog.jsonb_object_keys(weights) LOOP
            IF NOT w ? key AND key <> 'pool' THEN
                RAISE EXCEPTION 'unknown weight "%"', key
                    USING HINT = 'Valid keys: ' || (SELECT pg_catalog.string_agg(x, ', ' ORDER BY x)
                                                      FROM pg_catalog.jsonb_object_keys(w || '{"pool": 0}') x);
            END IF;
            IF pg_catalog.jsonb_typeof(weights -> key) <> 'number' OR (weights ->> key)::float8 < 0 THEN
                RAISE EXCEPTION 'weight "%" must be a non-negative number', key;
            END IF;
        END LOOP;
        w := w || weights;
    END IF;
    w_sem := (w ->> 'semantic')::float8;
    w_kw := (w ->> 'keyword')::float8;
    w_graph := (w ->> 'graph')::float8;
    w_rec := (w ->> 'recency')::float8;
    w_imp := (w ->> 'importance')::float8;
    rrf_k := (w ->> 'rrf_k')::float8;
    half_life := GREATEST((w ->> 'half_life_hours')::float8, 1e-6);
    hops := LEAST((w ->> 'graph_hops')::int, 10);
    decay := (w ->> 'graph_decay')::float8;
    IF decay > 1 THEN
        RAISE EXCEPTION 'weight "graph_decay" must be between 0 and 1';
    END IF;
    pool := COALESCE((w ->> 'pool')::int, GREATEST(5 * kk, 50));

    -- filters
    IF pg_catalog.jsonb_typeof(f) <> 'object' THEN
        RAISE EXCEPTION 'filters must be a jsonb object';
    END IF;
    FOR key IN SELECT pg_catalog.jsonb_object_keys(f) LOOP
        IF key NOT IN ('metadata', 'kinds', 'kind', 'from', 'to', 'entities', 'scope', 'min_importance') THEN
            RAISE EXCEPTION 'unknown filter "%"', key
                USING HINT = 'Valid keys: entities, from, kind, kinds, metadata, min_importance, scope, to';
        END IF;
    END LOOP;
    meta := f -> 'metadata';
    IF meta IS NOT NULL AND pg_catalog.jsonb_typeof(meta) <> 'object' THEN
        RAISE EXCEPTION 'filter "metadata" must be a jsonb object (matched with @>)';
    END IF;
    IF f ? 'kinds' THEN
        kinds := ARRAY(SELECT pg_catalog.jsonb_array_elements_text(f -> 'kinds'));
    END IF;
    IF f ? 'kind' THEN
        kinds := COALESCE(kinds, '{}') || (f ->> 'kind');
    END IF;
    t_from := (f ->> 'from')::timestamptz;
    t_to := (f ->> 'to')::timestamptz;
    min_imp := (f ->> 'min_importance')::real;
    IF f ? 'scope' THEN
        IF f ->> 'scope' NOT IN ('inherit', 'exact') THEN
            RAISE EXCEPTION 'filter "scope" must be "inherit" or "exact"';
        END IF;
        exact := (f ->> 'scope') = 'exact';
    END IF;

    -- query signals
    IF qvec IS NULL AND query IS NOT NULL AND w_sem > 0 THEN
        qvec := @extschema@.agentmem__embed(query);
    END IF;
    IF query IS NOT NULL AND w_kw > 0 THEN
        -- any query word may match (OR), ts_rank_cd rewards matching more
        IF pg_catalog.length(pg_catalog.to_tsvector('pg_catalog.english'::regconfig, query)) > 0 THEN
            tq := pg_catalog.replace(
                pg_catalog.plainto_tsquery('pg_catalog.english'::regconfig, query)::text, '&', '|')::tsquery;
        END IF;
    END IF;
    -- Graph proximity.  Entities visible to the recall: the tenant's and
    -- the global ones (every entity for tenant_id NULL with inherited
    -- scope, global ones only for tenant_id NULL with exact scope).  A
    -- tenant overlay and the global entity it refers to (global_id) are
    -- one node, identified by the global id.  The walk is a breadth-first
    -- relaxation that keeps only the best strength per node: after hop h,
    -- best_s holds for every node the maximum over relation paths of at
    -- most h hops of decay^hops * prod(min(weight, 1)); only nodes whose
    -- strength improved are expanded in the next hop.  Every factor is at
    -- most 1, so cycles never help and this equals the best simple path.
    ent_all := tenant_id IS NULL AND NOT exact;
    IF w_graph > 0 AND (query IS NOT NULL OR f ? 'entities') THEN
        SELECT pg_catalog.array_agg(DISTINCT COALESCE(e.global_id, e.id)) INTO seeds
          FROM @extschema@.agentmem_entities e
         WHERE (ent_all OR e.tenant_id IS NOT DISTINCT FROM tenant_id OR e.tenant_id IS NULL)
           AND e.names_norm && (@extschema@.agentmem__ngrams(query)
                                || ARRAY(SELECT @extschema@.agentmem__norm(x)
                                           FROM pg_catalog.jsonb_array_elements_text(
                                                    COALESCE(f -> 'entities', '[]')) x));
        best_ids := COALESCE(seeds, '{}');
        best_s := pg_catalog.array_fill(1.0::float8, ARRAY[pg_catalog.cardinality(best_ids)]);
        fr_ids := best_ids;
        fr_s := best_s;
        FOR hop IN 1 .. hops LOOP
            EXIT WHEN pg_catalog.cardinality(fr_ids) = 0 OR decay <= 0;
            WITH fr AS (
                SELECT x.eid, x.s FROM ROWS FROM (pg_catalog.unnest(fr_ids), pg_catalog.unnest(fr_s)) AS x(eid, s)
            ),
            fm AS (     -- frontier nodes and the visible overlays of them
                SELECT fr.eid, fr.s FROM fr
                UNION ALL
                SELECT o.id, fr.s
                  FROM fr JOIN @extschema@.agentmem_entities o ON o.global_id = fr.eid
                 WHERE ent_all OR o.tenant_id IS NOT DISTINCT FROM tenant_id
            ),
            st AS (     -- one hop over relations valid at as_of, both directions
                SELECT er.dst_id AS nb, fm.s * decay * LEAST(er.weight, 1)::float8 AS s
                  FROM fm JOIN @extschema@.agentmem_entity_relations er ON er.src_id = fm.eid
                 WHERE er.valid_from <= t_as_of AND (er.valid_to IS NULL OR er.valid_to > t_as_of)
                UNION ALL
                SELECT er.src_id, fm.s * decay * LEAST(er.weight, 1)::float8
                  FROM fm JOIN @extschema@.agentmem_entity_relations er ON er.dst_id = fm.eid
                 WHERE er.valid_from <= t_as_of AND (er.valid_to IS NULL OR er.valid_to > t_as_of)
            ),
            cd AS (
                SELECT COALESCE(n.global_id, n.id) AS eid, max(st.s) AS s
                  FROM st JOIN @extschema@.agentmem_entities n ON n.id = st.nb
                 WHERE st.s > 0
                   AND (ent_all OR n.tenant_id IS NOT DISTINCT FROM tenant_id OR n.tenant_id IS NULL)
                 GROUP BY 1
            )
            SELECT COALESCE(pg_catalog.array_agg(cd.eid), '{}'), COALESCE(pg_catalog.array_agg(cd.s), '{}')
              INTO fr_ids, fr_s
              FROM cd LEFT JOIN ROWS FROM (pg_catalog.unnest(best_ids), pg_catalog.unnest(best_s)) AS b(eid, s) ON b.eid = cd.eid
             WHERE b.eid IS NULL OR cd.s > b.s;
            SELECT pg_catalog.array_agg(u.eid), pg_catalog.array_agg(u.s)
              INTO best_ids, best_s
              FROM (SELECT x.eid, max(x.s) AS s
                      FROM (SELECT * FROM ROWS FROM (pg_catalog.unnest(best_ids), pg_catalog.unnest(best_s))
                            UNION ALL
                            SELECT * FROM ROWS FROM (pg_catalog.unnest(fr_ids), pg_catalog.unnest(fr_s))) AS x(eid, s)
                     GROUP BY x.eid) u;
        END LOOP;
    END IF;
    -- with an active query signal only memories it retrieves are ranked;
    -- otherwise every visible memory is (by recency and importance)
    any_query := (w_sem > 0 AND qvec IS NOT NULL) OR (w_kw > 0 AND query IS NOT NULL)
              OR (w_graph > 0 AND (query IS NOT NULL OR f ? 'entities'));

    FOR r IN
        WITH
        vis AS NOT MATERIALIZED (
            SELECT m.id, m.embedding, m.tsv, m.valid_from, m.importance
              FROM @extschema@.agentmem_memories m
             WHERE m.valid_from <= t_as_of AND (m.valid_to IS NULL OR m.valid_to > t_as_of)
               -- inherit: a NULL argument matches every value, a memory with
               -- a NULL level is shared with the whole broader level;
               -- exact: every level must match exactly, NULL only NULL
               AND (CASE WHEN exact THEN m.tenant_id IS NOT DISTINCT FROM tenant_id
                         ELSE tenant_id IS NULL OR m.tenant_id = tenant_id OR m.tenant_id IS NULL END)
               AND (CASE WHEN exact THEN m.user_id IS NOT DISTINCT FROM user_id
                         ELSE user_id IS NULL OR m.user_id = user_id OR m.user_id IS NULL END)
               AND (CASE WHEN exact THEN m.agent_id IS NOT DISTINCT FROM agent_id
                         ELSE agent_id IS NULL OR m.agent_id = agent_id OR m.agent_id IS NULL END)
               AND (CASE WHEN exact THEN m.session_id IS NOT DISTINCT FROM session_id
                         ELSE session_id IS NULL OR m.session_id = session_id OR m.session_id IS NULL END)
               AND (kinds IS NULL OR m.kind = ANY (kinds))
               AND (meta IS NULL OR m.metadata @> meta)
               AND (t_from IS NULL OR m.valid_from >= t_from)
               AND (t_to IS NULL OR m.valid_from < t_to)
               AND (min_imp IS NULL OR m.importance >= min_imp)
        ),
        sem AS (
            SELECT x.id, x.s, pg_catalog.row_number() OVER (ORDER BY x.d, x.id) AS rk
              FROM (SELECT v.id, v.embedding <=> qvec AS d, 1 - (v.embedding <=> qvec) AS s
                      FROM vis v
                     WHERE w_sem > 0 AND qvec IS NOT NULL AND v.embedding IS NOT NULL
                       AND pg_catalog.vector_dims(v.embedding) = pg_catalog.vector_dims(qvec)
                     ORDER BY v.embedding <=> qvec, v.id
                     LIMIT pool) x
        ),
        kw AS (
            SELECT x.id, x.s, pg_catalog.row_number() OVER (ORDER BY x.s DESC, x.id) AS rk
              FROM (SELECT v.id, pg_catalog.ts_rank_cd(v.tsv, tq)::float8 AS s
                      FROM vis v
                     WHERE tq IS NOT NULL AND v.tsv @@ tq
                     ORDER BY 2 DESC, 1
                     LIMIT pool) x
        ),
        prox AS (
            SELECT b.eid, b.s FROM ROWS FROM (pg_catalog.unnest(best_ids), pg_catalog.unnest(best_s)) AS b(eid, s) WHERE b.s > 0
        ),
        pe AS (         -- graph nodes with the entities (overlays) they stand for
            SELECT p.eid AS node, p.eid AS entity_id, p.s FROM prox p
            UNION
            SELECT p.eid, o.id, p.s
              FROM prox p JOIN @extschema@.agentmem_entities o ON o.global_id = p.eid
        ),
        gr AS (
            SELECT x.id, x.s, pg_catalog.row_number() OVER (ORDER BY x.s DESC, x.id) AS rk
              FROM (SELECT mn.memory_id AS id, sum(mn.s)::float8 AS s
                      FROM (SELECT DISTINCT me.memory_id, pe.node, pe.s
                              FROM pe
                              JOIN @extschema@.agentmem_memory_entities me ON me.entity_id = pe.entity_id
                             WHERE me.memory_id IN (SELECT v.id FROM vis v)) mn
                     GROUP BY mn.memory_id
                     ORDER BY 2 DESC, 1
                     LIMIT pool) x
        ),
        cand AS (
            SELECT sem.id FROM sem
            UNION SELECT kw.id FROM kw
            UNION SELECT gr.id FROM gr
            UNION SELECT v.id FROM vis v WHERE NOT any_query
        ),
        base AS (
            SELECT v.id, v.valid_from, v.importance::numeric::float8 AS imp,
                   pg_catalog.power(0.5, GREATEST(EXTRACT(epoch FROM t_as_of - v.valid_from), 0)
                                         / 3600.0 / half_life)::float8 AS rec
              FROM vis v WHERE v.id IN (SELECT cand.id FROM cand)
        ),
        ranked AS (
            SELECT b.*,
                   pg_catalog.row_number() OVER (ORDER BY b.rec DESC, b.id DESC) AS rec_rk,
                   pg_catalog.row_number() OVER (ORDER BY b.imp DESC, b.id DESC) AS imp_rk
              FROM base b
        )
        SELECT rk.id,
               COALESCE(w_sem / (rrf_k + sem.rk), 0)
             + COALESCE(w_kw / (rrf_k + kw.rk), 0)
             + COALESCE(w_graph / (rrf_k + gr.rk), 0)
             + w_rec / (rrf_k + rk.rec_rk)
             + w_imp / (rrf_k + rk.imp_rk) AS score,
               sem.s AS sem_s, kw.s AS kw_s, gr.s AS gr_s, rk.rec, rk.imp, rk.valid_from AS vf
          FROM ranked rk
          LEFT JOIN sem ON sem.id = rk.id
          LEFT JOIN kw ON kw.id = rk.id
          LEFT JOIN gr ON gr.id = rk.id
         ORDER BY 2 DESC, rk.valid_from DESC, rk.id DESC
         LIMIT kk
    LOOP
        SELECT m.kind, m.content, m.metadata INTO kind, content, metadata
          FROM @extschema@.agentmem_memories m WHERE m.id = r.id;
        id := r.id;
        valid_from := r.vf;
        score := r.score;
        semantic := r.sem_s;
        keyword := r.kw_s;
        graph := r.gr_s;
        recency := r.rec;
        importance := r.imp;
        ids := ids || r.id;
        RETURN NEXT;
    END LOOP;

    IF NOT COALESCE(read_only, false) AND pg_catalog.cardinality(ids) > 0 THEN
        UPDATE @extschema@.agentmem_memories m
           SET access_count = m.access_count + 1, last_accessed = pg_catalog.now()
         WHERE m.id = ANY (ids);
    END IF;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_recall(text, text, text, text, text, vector, int, jsonb, timestamptz, jsonb, boolean) IS
'Hybrid recall: weighted reciprocal rank fusion of semantic, keyword, graph-proximity, recency and importance signals over the memories visible in the scope as of a time';

-- Top memories as one prompt-ready text block within an approximate
-- token budget (1 token ~ 4 characters).  Memories are taken in recall
-- order; one that does not fit is skipped in favour of shorter ones.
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
RETURNS text
LANGUAGE plpgsql
AS $$
#variable_conflict use_variable
DECLARE
    budget int := COALESCE(token_budget, 1000) * 4;
    used   int := 0;
    sep    int;
    line   text;
    lines  text[] := '{}';
    r      record;
BEGIN
    IF budget <= 0 THEN
        RAISE EXCEPTION 'token_budget must be positive';
    END IF;
    FOR r IN SELECT * FROM @extschema@.agentmem_recall(
                 tenant_id => tenant_id, user_id => user_id, agent_id => agent_id,
                 session_id => session_id, query => query, query_embedding => query_embedding,
                 k => k, filters => filters, as_of => as_of, weights => weights,
                 read_only => read_only) LOOP
        line := '- ' || pg_catalog.regexp_replace(pg_catalog.btrim(r.content), '\s+', ' ', 'g')
             || ' (' || r.kind || ', ' || pg_catalog.to_char(r.valid_from AT TIME ZONE 'UTC', 'YYYY-MM-DD') || ')';
        sep := CASE WHEN used > 0 THEN 1 ELSE 0 END;
        IF used + sep + pg_catalog.length(line) <= budget THEN
            used := used + sep + pg_catalog.length(line);
            lines := lines || line;
        ELSIF used = 0 THEN
            -- not even the best memory fits: truncate it
            lines := lines || (pg_catalog.left(line, budget - 3) || '...');
            used := budget;
        END IF;
    END LOOP;
    RETURN pg_catalog.array_to_string(lines, E'\n');
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_context(text, text, text, text, text, int, int, vector, jsonb, timestamptz, jsonb, boolean) IS
'Recall and format the top memories as a prompt-ready text block within an approximate token budget (chars/4)';

-- ----------------------------------------------------------------
-- pg_graph integration (optional)
-- ----------------------------------------------------------------

-- Register memories and entities as a pg_graph property graph so that
-- graph_cypher() and the pg_graph algorithms work over agent memory:
--   vertices  Memory (agentmem_memories), Entity (agentmem_entities)
--   edges     MENTIONS (memory -> entity), RELATED (entity -> entity,
--             weight + validity interval, so as_of works), SUPERSEDED_BY
--             (old memory version -> new version)
-- pg_graph is not a dependency of pg_agentmem; this needs it installed.
CREATE FUNCTION @extschema@.agentmem_register_graph(graph_name text DEFAULT 'agentmem')
RETURNS text
LANGUAGE plpgsql
AS $$
DECLARE
    nsp text;
BEGIN
    SELECT n.nspname INTO nsp FROM pg_catalog.pg_extension e
      JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
     WHERE e.extname = 'pg_graph';
    IF nsp IS NULL THEN
        RAISE EXCEPTION 'agentmem_register_graph requires the pg_graph extension'
            USING HINT = 'CREATE EXTENSION pg_graph;';
    END IF;
    EXECUTE pg_catalog.format('SELECT %I.graph_create($1)', nsp) USING graph_name;
    EXECUTE pg_catalog.format('SELECT %I.graph_add_vertex_label($1, $2, $3, $4)', nsp)
        USING graph_name, 'Memory', '@extschema@.agentmem_memories'::regclass, 'id'::name;
    EXECUTE pg_catalog.format('SELECT %I.graph_add_vertex_label($1, $2, $3, $4)', nsp)
        USING graph_name, 'Entity', '@extschema@.agentmem_entities'::regclass, 'id'::name;
    EXECUTE pg_catalog.format(
        'SELECT %I.graph_add_edge_label($1, ''MENTIONS'', $2, ''memory_id'', ''Memory'', ''entity_id'', ''Entity'', enforce => false)', nsp)
        USING graph_name, '@extschema@.agentmem_memory_entities'::regclass;
    EXECUTE pg_catalog.format(
        'SELECT %I.graph_add_edge_label($1, ''RELATED'', $2, ''src_id'', ''Entity'', ''dst_id'', ''Entity'',
                weight_column => ''weight'', valid_from_column => ''valid_from'',
                valid_to_column => ''valid_to'', enforce => false)', nsp)
        USING graph_name, '@extschema@.agentmem_entity_relations'::regclass;
    EXECUTE pg_catalog.format(
        'SELECT %I.graph_add_edge_label($1, ''SUPERSEDED_BY'', $2, ''id'', ''Memory'', ''superseded_by'', ''Memory'', enforce => false)', nsp)
        USING graph_name, '@extschema@.agentmem_memories'::regclass;
    RETURN graph_name;
END;
$$;

COMMENT ON FUNCTION @extschema@.agentmem_register_graph(text) IS
'Register agent memory as a pg_graph graph (Memory/Entity vertices; MENTIONS, RELATED, SUPERSEDED_BY edges) for graph_cypher()';
