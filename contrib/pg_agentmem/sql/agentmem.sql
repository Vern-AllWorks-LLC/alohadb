--
-- pg_agentmem: remember / dedup / scopes / entities / versions / forget / notify
--
CREATE EXTENSION pg_agentmem;
SET timezone = 'UTC';

-- ---------------- remember + dedup ----------------
SELECT agentmem_remember(tenant_id => 'acme', user_id => 'u1', content => 'Alice prefers green tea',
                         kind => 'preference', metadata => '{"topic": "drinks"}',
                         entities => '["Alice"]', importance => 0.7) AS m1 \gset
-- identical normalized content in the same scope: same id, bumped, metadata merged
SELECT agentmem_remember(tenant_id => 'acme', user_id => 'u1', content => '  alice   PREFERS green tea ',
                         metadata => '{"confidence": 0.9}', importance => 0.9) = :m1 AS same_id;
SELECT content, kind, metadata, importance, access_count FROM agentmem_memories WHERE id = :m1;
-- the same content in another scope is a different memory
SELECT agentmem_remember(tenant_id => 'acme', user_id => 'u2', content => 'Alice prefers green tea') <> :m1 AS other_scope;
SELECT count(*) FROM agentmem_memories WHERE content_hash = agentmem__hash('alice prefers green tea');

-- ---------------- entities ----------------
SELECT agentmem_entity('Alice Smith', 'person', 'acme', ARRAY['Alice', 'A. Smith']) AS alice2 \gset
SELECT agentmem_entity('alice smith', tenant_id => 'acme') = :alice2 AS resolves_to_existing;
SELECT name, kind, aliases, names_norm FROM agentmem_entities WHERE tenant_id = 'acme' ORDER BY id;
-- "Alice" (created by remember) and "Alice Smith" with alias "Alice" both match 'alice':
-- the entity whose canonical name matches is preferred
SELECT e.name FROM agentmem_entities e WHERE e.id = agentmem_entity('ALICE!', tenant_id => 'acme');
SELECT agentmem_entity('a smith', tenant_id => 'acme') = :alice2 AS alias_match;
-- global entities are visible to every tenant, through a tenant overlay
-- entity that refers to the global one (the global row is never modified)
SELECT agentmem_entity('Earth', 'planet') AS earth \gset
SELECT agentmem_entity('earth', tenant_id => 'acme') AS acme_earth \gset
SELECT tenant_id, name, kind, global_id = :earth AS overlays_global
  FROM agentmem_entities WHERE id = :acme_earth;
SELECT agentmem_entity('EARTH', tenant_id => 'acme') = :acme_earth AS stable;
-- entity objects with kind/aliases/role
SELECT agentmem_remember(tenant_id => 'acme', user_id => 'u1', content => 'Bob works at Initech',
    entities => '[{"name": "Bob", "kind": "person"}, {"name": "Initech", "kind": "company", "aliases": ["Initech Inc"], "role": "employer"}]') AS m2 \gset
SELECT e.name, e.kind, me.role FROM agentmem_memory_entities me JOIN agentmem_entities e ON e.id = me.entity_id
 WHERE me.memory_id = :m2 ORDER BY e.name;

-- ---------------- relations ----------------
SELECT agentmem_link('Bob', 'works_at', 'Initech', tenant_id => 'acme') AS r1 \gset
SELECT agentmem_link('Bob', 'works_at', 'Initech', tenant_id => 'acme') = :r1 AS idempotent;
SELECT agentmem_link('Bob', 'works_at', 'initech inc', 0.5, tenant_id => 'acme') <> :r1 AS new_version;
SELECT s.name AS src, r.relation, d.name AS dst, r.weight, r.valid_to IS NULL AS current
  FROM agentmem_entity_relations r
  JOIN agentmem_entities s ON s.id = r.src_id JOIN agentmem_entities d ON d.id = r.dst_id
 ORDER BY r.id;
SELECT agentmem_link('Bob', 'knows', 'Alice Smith', tenant_id => 'acme') > 0 AS linked;
SELECT agentmem_unlink('bob', 'knows', 'alice', tenant_id => 'acme') AS closed;
SELECT agentmem_unlink('bob', 'knows', 'alice', tenant_id => 'acme') AS closed_again;

-- ---------------- supersede / history / as of ----------------
SELECT agentmem_remember(tenant_id => 'acme', user_id => 'u1', agent_id => 'planner',
                         content => 'The launch is on Monday', entities => '["Launch"]') AS v1 \gset
SELECT pg_sleep(0.01);
SELECT agentmem_update(:v1, 'The launch moved to Wednesday') AS v2 \gset
SELECT pg_sleep(0.01);
SELECT agentmem_remember(content => 'The launch moved to Friday', supersedes => :v2) AS v3 \gset
-- scope and entities are carried over to new versions
SELECT tenant_id, user_id, agent_id, session_id FROM agentmem_memories WHERE id = :v3;
SELECT e.name FROM agentmem_memory_entities me JOIN agentmem_entities e ON e.id = me.entity_id WHERE me.memory_id = :v3;
SELECT version, memory_id = :v1 AS is_v1, content, is_current, superseded_by IS NOT NULL AS superseded
  FROM agentmem_history(:v2);
SELECT count(*) = 3 AS same_history FROM agentmem_history(:v3);
-- only the current version is visible now; each version as of its own time
SELECT content FROM agentmem_recall(tenant_id => 'acme', agent_id => 'planner', query => 'launch', read_only => true);
SELECT (SELECT string_agg(content, ', ') FROM agentmem_recall(tenant_id => 'acme', agent_id => 'planner',
            query => 'launch', as_of => h.valid_from, read_only => true)) AS visible_then
  FROM agentmem_history(:v1) h ORDER BY h.version;
-- superseding a non-current version is an error
SELECT agentmem_update(:v1, 'The launch is cancelled');

-- ---------------- forget ----------------
SELECT agentmem_forget(:v3) AS forgotten;
SELECT agentmem_forget(:v3) AS forgotten_twice;
SELECT count(*) FROM agentmem_recall(tenant_id => 'acme', agent_id => 'planner', query => 'launch', read_only => true);
SELECT is_current, forgotten_at IS NOT NULL AS forgotten FROM agentmem_history(:v3) WHERE memory_id = :v3;
-- still visible as of before it was forgotten
SELECT content FROM agentmem_recall(tenant_id => 'acme', agent_id => 'planner', query => 'launch',
       as_of => (SELECT valid_from FROM agentmem_memories WHERE id = :v3), read_only => true);
-- remembering the same content again after forgetting creates a new memory
SELECT agentmem_remember(tenant_id => 'acme', user_id => 'u1', agent_id => 'planner',
                         content => 'The launch moved to Friday') <> :v3 AS new_memory;
-- hard forget deletes every version and the entity links
SELECT agentmem_forget(:v2, hard => true) AS deleted;
SELECT count(*) FROM agentmem_memories WHERE id IN (:v1, :v2, :v3);
SELECT count(*) FROM agentmem_memory_entities WHERE memory_id IN (:v1, :v2, :v3);
SELECT agentmem_forget(:v2) AS missing;

-- ---------------- notifications (indexing webhook) ----------------
SELECT agentmem_configure(notify => true);
SELECT agentmem_remember(tenant_id => 'acme', session_id => 's9', content => 'Notify me', kind => 'episode') AS n1 \gset
SELECT current_setting('agentmem.last_notify')::jsonb - 'id' AS payload,
       (current_setting('agentmem.last_notify')::jsonb ->> 'id')::bigint = :n1 AS id_ok;
SELECT agentmem_remember(tenant_id => 'acme', session_id => 's9', content => 'notify ME') = :n1 AS dedup;
SELECT current_setting('agentmem.last_notify')::jsonb - 'id' AS payload;
SELECT agentmem_update(:n1, 'Notify me twice') AS n2 \gset
SELECT current_setting('agentmem.last_notify')::jsonb - 'id' - 'supersedes' AS payload,
       (current_setting('agentmem.last_notify')::jsonb ->> 'supersedes')::bigint = :n1 AS supersedes_ok;
SELECT agentmem_forget(:n2);
SELECT current_setting('agentmem.last_notify')::jsonb - 'id' AS payload;
SELECT agentmem_forget(:n2, true);
SELECT current_setting('agentmem.last_notify')::jsonb - 'id' - 'deleted' AS payload,
       jsonb_array_length(current_setting('agentmem.last_notify')::jsonb -> 'deleted') AS deleted;
SELECT agentmem_configure(notify => false);
SELECT set_config('agentmem.last_notify', '', false) IS NOT NULL;
SELECT agentmem_remember(content => 'quiet') > 0;
SELECT current_setting('agentmem.last_notify') = '' AS no_notify_when_off;

-- ---------------- errors ----------------
\set VERBOSITY terse
SELECT agentmem_remember(tenant_id => 'acme');
SELECT agentmem_remember(content => 'x', metadata => '[1]');
SELECT agentmem_remember(content => 'x', supersedes => -1);
SELECT agentmem_remember(content => 'x', importance => 2);
SELECT agentmem_remember(tenant_id => '', content => 'x');
SELECT agentmem_remember(content => 'x', entities => '{"name": "a"}');
SELECT agentmem_remember(content => 'x', entities => '[42]');
SELECT agentmem_entity('!!!');
SELECT agentmem_link('a', '', 'b');
SELECT agentmem_configure(embedding_model => 'nomodel');
SELECT agentmem_update(-5, 'x');
