--
-- pg_agentmem: the recall graph walk (best path strength per entity,
-- breadth-first) agrees with exhaustive path enumeration and stays fast on
-- dense graphs
--
CREATE EXTENSION IF NOT EXISTS pg_agentmem;
SET timezone = 'UTC';

-- ---------------- small graph: compare with every simple path ----------------
INSERT INTO agentmem_entities (tenant_id, name)
SELECT 'gw', 'w' || i FROM generate_series(1, 12) i;
-- weights between 0 and 1.25 (min(weight, 1) caps them), some 0
INSERT INTO agentmem_entity_relations (src_id, dst_id, relation, weight, valid_from)
SELECT a.id, b.id, 'rel', ((ai * 7 + bi * 3) % 11) / 8.0, '2020-01-01'
  FROM (SELECT e.id, substr(e.name, 2)::int AS ai FROM agentmem_entities e WHERE e.tenant_id = 'gw') a
  JOIN (SELECT e.id, substr(e.name, 2)::int AS bi FROM agentmem_entities e WHERE e.tenant_id = 'gw') b
    ON a.ai < b.bi AND (a.ai + b.bi) % 3 <> 0;
-- a relation that is not valid any more does not count
UPDATE agentmem_entity_relations SET valid_to = '2021-01-01'
 WHERE id = (SELECT min(id) FROM agentmem_entity_relations r
               JOIN agentmem_entities e ON e.id = r.src_id WHERE e.tenant_id = 'gw');
SELECT count(*) AS relations FROM agentmem_entity_relations r
  JOIN agentmem_entities e ON e.id = r.src_id WHERE e.tenant_id = 'gw';
-- one memory per entity, and one mentioning two entities (scores add up)
SELECT count(agentmem_remember(tenant_id => 'gw', content => 'walk memory ' || i,
                               entities => jsonb_build_array('w' || i)))
  FROM generate_series(1, 12) i;
SELECT agentmem_remember(tenant_id => 'gw', content => 'walk memory pair', entities => '["w5", "w9"]') > 0;

-- reference: the strongest simple path from w1 within 3 hops, by enumeration
CREATE TEMP TABLE walk_ref AS
WITH RECURSIVE
rel AS (
    SELECT r.src_id AS a, r.dst_id AS b, r.weight FROM agentmem_entity_relations r
     WHERE r.valid_to IS NULL OR r.valid_to > now()
    UNION ALL
    SELECT r.dst_id, r.src_id, r.weight FROM agentmem_entity_relations r
     WHERE r.valid_to IS NULL OR r.valid_to > now()
),
walk(entity_id, hop, s, path) AS (
    SELECT e.id, 0, 1.0::float8, ARRAY[e.id] FROM agentmem_entities e WHERE e.tenant_id = 'gw' AND e.name = 'w1'
    UNION ALL
    SELECT rel.b, wk.hop + 1, wk.s * 0.7 * LEAST(rel.weight, 1), wk.path || rel.b
      FROM walk wk JOIN rel ON rel.a = wk.entity_id
     WHERE wk.hop < 3 AND rel.b <> ALL (wk.path)
),
prox AS (SELECT entity_id, max(s) AS s FROM walk GROUP BY entity_id)
SELECT me.memory_id, sum(p.s) AS s
  FROM prox p JOIN agentmem_memory_entities me ON me.entity_id = p.entity_id
 WHERE p.s > 0
 GROUP BY me.memory_id;
SELECT count(*) AS reachable FROM walk_ref;

SELECT count(*) AS recalled,
       count(*) FILTER (WHERE abs(x.graph - ref.s) > 1e-9 OR ref.s IS NULL) AS mismatches
  FROM agentmem_recall(tenant_id => 'gw', query => 'w1', k => 50,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0, "graph_hops": 3, "graph_decay": 0.7}',
       read_only => true) x
  LEFT JOIN walk_ref ref ON ref.memory_id = x.id;
SELECT content, round(graph::numeric, 4) AS graph
  FROM agentmem_recall(tenant_id => 'gw', query => 'w1', k => 5,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0, "graph_hops": 3, "graph_decay": 0.7}',
       read_only => true);
-- graph_hops 0: only memories of the named entities
SELECT content, graph FROM agentmem_recall(tenant_id => 'gw', query => 'w1', k => 50,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0, "graph_hops": 0}', read_only => true);
-- decay 0: likewise
SELECT count(*) FROM agentmem_recall(tenant_id => 'gw', query => 'w1', k => 50,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0, "graph_decay": 0}', read_only => true);
-- a decay above 1 would make longer paths stronger: rejected
\set VERBOSITY terse
SELECT count(*) FROM agentmem_recall(tenant_id => 'gw', query => 'w1', weights => '{"graph_decay": 1.5}');
\set VERBOSITY default

-- ---------------- dense graph: 200 entities, all pairs related ----------------
INSERT INTO agentmem_entities (tenant_id, name)
SELECT 'dense', 'd' || i FROM generate_series(1, 200) i;
INSERT INTO agentmem_entity_relations (src_id, dst_id, relation, weight, valid_from)
SELECT a.id, b.id, 'rel', 0.5 + ((a.i * 31 + b.i * 17) % 50) / 100.0, '2020-01-01'
  FROM (SELECT e.id, substr(e.name, 2)::int AS i FROM agentmem_entities e WHERE e.tenant_id = 'dense') a
  JOIN (SELECT e.id, substr(e.name, 2)::int AS i FROM agentmem_entities e WHERE e.tenant_id = 'dense') b
    ON a.i < b.i;
SELECT count(*) AS relations FROM agentmem_entity_relations r
  JOIN agentmem_entities e ON e.id = r.src_id WHERE e.tenant_id = 'dense';
INSERT INTO agentmem_memories (tenant_id, content, content_hash)
SELECT 'dense', 'dense memory ' || i, agentmem__hash('dense memory ' || i) FROM generate_series(1, 200) i;
INSERT INTO agentmem_memory_entities (memory_id, entity_id)
SELECT m.id, e.id FROM agentmem_memories m JOIN agentmem_entities e
    ON e.tenant_id = 'dense' AND e.name = 'd' || substr(m.content, 14)
 WHERE m.tenant_id = 'dense';
-- enumerating every simple path of up to 4 hops would take ~10^9 steps
SET statement_timeout = '60s';
SELECT count(*) AS recalled, max(graph) <= 1 AS bounded, min(graph) > 0 AS all_reached
  FROM agentmem_recall(tenant_id => 'dense', query => 'd1', k => 500,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0, "graph_hops": 4}',
       read_only => true);
SELECT content, round(graph::numeric, 4) AS graph
  FROM agentmem_recall(tenant_id => 'dense', query => 'd1', k => 3,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0, "graph_hops": 10, "graph_decay": 0.9}',
       read_only => true);
RESET statement_timeout;
