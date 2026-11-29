--
-- pg_agentmem: tenant isolation of entities and relations, relation name
-- normalization, entity links of new versions, exact scope filters
--
CREATE EXTENSION IF NOT EXISTS pg_agentmem;
SET timezone = 'UTC';
\set graphonly '''{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0}'''

-- ================= tenant calls never modify global entities =================
SELECT agentmem_entity('Mercury', 'planet', aliases => ARRAY['Hermes'], metadata => '{"public": true}') AS g \gset
SELECT agentmem_entity('Sun', 'star') AS sun \gset
SELECT agentmem_link('Mercury', 'orbits', 'Sun') AS orbits \gset
-- tenant A resolves Mercury, adding an alias, metadata and a kind
SELECT agentmem_entity('mercury', 'element', 'ta', ARRAY['Project Quicksilver'], '{"secret": "A-only"}') AS a1 \gset
SELECT :a1 <> :g AS separate_overlay;
-- the global entity is untouched ...
SELECT tenant_id, name, kind, aliases, metadata, global_id FROM agentmem_entities WHERE id = :g;
-- ... and A's overlay copies it plus A's additions (kind stays: only 'entity' is replaced)
SELECT tenant_id, name, kind, aliases, metadata, global_id = :g AS refers_to_global
  FROM agentmem_entities WHERE id = :a1;
-- every name of the global entity, and A's new alias, reach A's overlay
SELECT agentmem_entity('HERMES', tenant_id => 'ta') = :a1 AS global_alias,
       agentmem_entity('project quicksilver', tenant_id => 'ta') = :a1 AS own_alias,
       agentmem_entity('Mercury', tenant_id => 'ta', metadata => '{"more": 1}') = :a1 AS again;
SELECT metadata FROM agentmem_entities WHERE id = :a1;
-- tenant B: A's alias names nothing B can see; B's overlay carries global data only
SELECT agentmem_entity('Project Quicksilver', tenant_id => 'tb') = :g AS b_sees_a_alias;
SELECT agentmem_entity('Mercury', tenant_id => 'tb') AS b1 \gset
SELECT :b1 NOT IN (:g, :a1) AS b_overlay, aliases, metadata, global_id = :g AS refers_to_global
  FROM agentmem_entities WHERE id = :b1;
-- global resolution never sees tenant aliases
SELECT count(*) FROM agentmem_entities WHERE tenant_id IS NULL AND names_norm @> ARRAY['project quicksilver'];

-- relations created by a tenant connect that tenant's entities
SELECT agentmem_entity('Venus', 'planet') AS venus \gset
SELECT agentmem_entity('Mars', 'planet') AS mars \gset
SELECT agentmem_link('Venus', 'near', 'Mars', tenant_id => 'ta') AS near \gset
SELECT s.tenant_id AS src_tenant, s.global_id = :venus AS src_overlay,
       d.tenant_id AS dst_tenant, d.global_id = :mars AS dst_overlay
  FROM agentmem_entity_relations r
  JOIN agentmem_entities s ON s.id = r.src_id JOIN agentmem_entities d ON d.id = r.dst_id
 WHERE r.id = :near;
SELECT count(*) AS global_relations FROM agentmem_entity_relations r
  JOIN agentmem_entities s ON s.id = r.src_id JOIN agentmem_entities d ON d.id = r.dst_id
 WHERE s.tenant_id IS NULL AND d.tenant_id IS NULL;
-- recall: the graph signal never crosses tenants
SELECT agentmem_remember(tenant_id => 'ta', content => 'A: Mercury notes', entities => '["Mercury"]') AS ma \gset
SELECT agentmem_remember(tenant_id => 'tb', content => 'B: Mercury facts', entities => '["Mercury"]') AS mb \gset
SELECT agentmem_remember(tenant_id => 'tb', content => 'B: Mars rover', entities => '["Mars"]') AS mb2 \gset
SELECT agentmem_remember(tenant_id => 'ta', content => 'A: solar panels', entities => '["Sun"]') AS ma2 \gset
-- B mentions A's alias: nothing is found
SELECT content FROM agentmem_recall(tenant_id => 'tb', query => 'Project Quicksilver', weights => :graphonly, read_only => true);
-- B asks about Venus: A's Venus -near-> Mars does not lead B to its Mars memory
SELECT content FROM agentmem_recall(tenant_id => 'tb', query => 'Venus', weights => :graphonly, read_only => true);
-- A asks through its own alias: its overlay, the global Mercury -orbits-> Sun
-- relation and its own Sun overlay all count; B's memories never appear
SELECT content, round(graph::numeric, 3) AS graph
  FROM agentmem_recall(tenant_id => 'ta', query => 'project quicksilver', weights => :graphonly, read_only => true);
SELECT content, round(graph::numeric, 3) AS graph
  FROM agentmem_recall(tenant_id => 'tb', query => 'hermes', weights => :graphonly, read_only => true);
SELECT content FROM agentmem_recall(tenant_id => 'ta', query => 'Venus', weights => :graphonly, read_only => true);

-- unlink only closes relations of the caller's scope
SELECT agentmem_unlink('Venus', 'near', 'Mars', tenant_id => 'tb') AS from_b,
       agentmem_unlink('Venus', 'near', 'Mars') AS from_global;
SELECT valid_to IS NULL AS still_current FROM agentmem_entity_relations WHERE id = :near;

-- the pg_graph view of the global entities shows no tenant data
CREATE EXTENSION IF NOT EXISTS pg_graph;
SELECT agentmem_register_graph('memt');
SELECT * FROM graph_cypher('memt', 'MATCH (e:Entity) WHERE e.tenant_id IS NULL AND e.name IN [''Mercury'', ''Venus'', ''Mars'']
  RETURN e.name AS name, e.aliases AS aliases, e.metadata AS metadata ORDER BY name');
SELECT * FROM graph_cypher('memt', 'MATCH (a:Entity)-[r:RELATED]->(b:Entity) WHERE a.tenant_id IS NULL
  RETURN a.name AS a, r.relation AS rel, b.name AS b');
SELECT * FROM graph_cypher('memt', 'MATCH (e:Entity) WHERE ''Project Quicksilver'' IN e.aliases RETURN e.tenant_id AS tenant');
SELECT graph_drop('memt');

-- ================= relation names are trimmed once =================
SELECT agentmem_link('Xavier', 'likes', 'Yolanda', tenant_id => 'ta') AS l1 \gset
SELECT agentmem_link('Xavier', '  likes ', 'Yolanda', tenant_id => 'ta') = :l1 AS same_relation;
SELECT agentmem_link('Xavier', E'likes\t', 'Yolanda', 0.5, tenant_id => 'ta') <> :l1 AS new_version;
SELECT r.relation, r.weight, r.valid_to IS NULL AS current
  FROM agentmem_entity_relations r JOIN agentmem_entities s ON s.id = r.src_id
 WHERE s.name = 'Xavier' ORDER BY r.id;
SELECT agentmem_unlink('Xavier', ' likes ', 'Yolanda', tenant_id => 'ta') AS closed;

-- ================= new versions keep entity links by id =================
-- a memory linked directly (by an application) to a global entity
SELECT agentmem_entity('Zed') AS gzed \gset
SELECT agentmem_remember(tenant_id => 'ta', content => 'Zed approved the budget') AS u1 \gset
INSERT INTO agentmem_memory_entities VALUES (:u1, :gzed, 'approver');
-- ... and to a tenant entity that is renamed afterwards
SELECT agentmem_entity('Quinn', tenant_id => 'ta') AS quinn \gset
INSERT INTO agentmem_memory_entities VALUES (:u1, :quinn, 'reviewer');
UPDATE agentmem_entities SET name = 'Quinn Senior' WHERE id = :quinn;
-- the tenant now also has entities answering to the old names
SELECT agentmem_entity('Zed Junior', tenant_id => 'ta', aliases => ARRAY['Zed']) AS tzed \gset
SELECT agentmem_entity('Quinn Senior Jr', tenant_id => 'ta', aliases => ARRAY['Quinn Senior']) > 0 AS other;
SELECT agentmem_update(:u1, 'Zed approved the revised budget') AS u2 \gset
SELECT me.entity_id IN (:gzed, :quinn) AS same_entity, e.name, me.role
  FROM agentmem_memory_entities me JOIN agentmem_entities e ON e.id = me.entity_id
 WHERE me.memory_id = :u2 ORDER BY e.name;
-- a version moved to another tenant re-resolves that tenant's entities there
SELECT agentmem_remember(tenant_id => 'tc', content => 'Zed moved to tenant C', supersedes => :u2) AS u3 \gset
SELECT e.tenant_id, e.name, me.role
  FROM agentmem_memory_entities me JOIN agentmem_entities e ON e.id = me.entity_id
 WHERE me.memory_id = :u3 ORDER BY e.name;

-- ================= exact scope: NULL matches only NULL =================
SELECT agentmem_remember(tenant_id => 'ta', user_id => 'ux', content => 'scopecheck A user', kind => 'scopecheck') > 0;
SELECT agentmem_remember(tenant_id => 'ta', content => 'scopecheck A tenant-wide', kind => 'scopecheck') > 0;
SELECT agentmem_remember(tenant_id => 'tb', content => 'scopecheck B tenant-wide', kind => 'scopecheck') > 0;
SELECT agentmem_remember(content => 'scopecheck global', kind => 'scopecheck') > 0;
SELECT agentmem_remember(user_id => 'ux', content => 'scopecheck global user', kind => 'scopecheck') > 0;
SELECT 'exact, no scope' AS scope, string_agg(content, ' | ' ORDER BY content)
  FROM agentmem_recall(filters => '{"scope": "exact", "kind": "scopecheck"}', k => 50, read_only => true)
UNION ALL
SELECT 'exact, tenant ta', string_agg(content, ' | ' ORDER BY content)
  FROM agentmem_recall(tenant_id => 'ta', filters => '{"scope": "exact", "kind": "scopecheck"}', k => 50, read_only => true)
UNION ALL
SELECT 'exact, user ux', string_agg(content, ' | ' ORDER BY content)
  FROM agentmem_recall(user_id => 'ux', filters => '{"scope": "exact", "kind": "scopecheck"}', k => 50, read_only => true)
UNION ALL
SELECT 'exact, ta/ux', string_agg(content, ' | ' ORDER BY content)
  FROM agentmem_recall(tenant_id => 'ta', user_id => 'ux', filters => '{"scope": "exact", "kind": "scopecheck"}', k => 50, read_only => true)
UNION ALL
SELECT 'inherit, ta/ux', string_agg(content, ' | ' ORDER BY content)
  FROM agentmem_recall(tenant_id => 'ta', user_id => 'ux', filters => '{"kind": "scopecheck"}', k => 50, read_only => true)
UNION ALL
SELECT 'inherit, ta', string_agg(content, ' | ' ORDER BY content)
  FROM agentmem_recall(tenant_id => 'ta', filters => '{"kind": "scopecheck"}', k => 50, read_only => true);
-- exact scope also applies to the keyword and graph signals
SELECT content FROM agentmem_recall(query => 'scopecheck', filters => '{"scope": "exact"}', k => 50, read_only => true)
 ORDER BY content;
-- an exact global recall: global memories (and entities) only
SELECT agentmem_remember(content => 'global Mercury fact', entities => '["Mercury"]') > 0;
SELECT content FROM agentmem_recall(query => 'Mercury', filters => '{"scope": "exact"}',
                                    weights => :graphonly, read_only => true);
