--
-- pg_agentmem: optional integrations (pg_graph / graph_cypher, pg_embeddings)
--
CREATE EXTENSION IF NOT EXISTS pg_agentmem;
SET timezone = 'UTC';

-- without pg_graph
SELECT agentmem_register_graph('mem');

-- ---------------- pg_graph ----------------
CREATE EXTENSION pg_graph;
SELECT agentmem_register_graph('mem');
SELECT kind, label, table_name FROM graph_describe('mem') ORDER BY kind DESC, label;

SELECT agentmem_remember(tenant_id => 'g', content => 'Erin leads the Apollo project',
                         entities => '["Erin", "Apollo"]') AS g1 \gset
SELECT agentmem_remember(tenant_id => 'g', content => 'Apollo ships in March',
                         entities => '["Apollo"]') AS g2 \gset
SELECT agentmem_update(:g2, 'Apollo ships in April') AS g3 \gset
SELECT agentmem_link('Erin', 'leads', 'Apollo', tenant_id => 'g', valid_from => '2025-01-01') > 0;
SELECT agentmem_link('Apollo', 'depends_on', 'Zeus', tenant_id => 'g', valid_from => '2025-06-01') > 0;

-- current memories mentioning Apollo
SELECT * FROM graph_cypher('mem',
  'MATCH (m:Memory)-[:MENTIONS]->(e:Entity {name: $name}) WHERE m.valid_to IS NULL
   RETURN m.content AS memory ORDER BY memory', '{"name": "Apollo"}');
-- entities related to what Erin leads, with relation type and weight
SELECT * FROM graph_cypher('mem',
  'MATCH (a:Entity {name: ''Erin''})-[:RELATED*1..2]->(x:Entity) RETURN x.name AS reachable ORDER BY reachable');
SELECT * FROM graph_cypher('mem',
  'MATCH (a:Entity)-[r:RELATED]->(b:Entity) WHERE a.tenant_id = ''g''
   RETURN a.name AS src, r.relation AS rel, b.name AS dst, r.weight AS w ORDER BY src');
-- as of before the depends_on relation started
SELECT * FROM graph_cypher('mem',
  'MATCH (a:Entity)-[r:RELATED]->(b:Entity) WHERE a.tenant_id = $t RETURN a.name AS src, r.relation AS rel, b.name AS dst
   ORDER BY src', '{"t": "g"}', '2025-03-01');
-- version chain
SELECT * FROM graph_cypher('mem',
  'MATCH (old:Memory)-[:SUPERSEDED_BY]->(new:Memory) RETURN old.content AS old, new.content AS new');
-- registering twice is an error from pg_graph
SELECT agentmem_register_graph('mem');

-- ---------------- pg_embeddings ----------------
SELECT agentmem_configure(embedding_model => 'toy@1');   -- pg_embeddings not installed yet
CREATE EXTENSION pg_embeddings;
-- a deterministic toy embedding: counts of three keywords
CREATE FUNCTION toy_embed(t text) RETURNS vector LANGUAGE sql IMMUTABLE AS $$
    SELECT ARRAY[(lower(t) ~ 'coffee')::int + 0.01, (lower(t) ~ 'train')::int + 0.01,
                 (lower(t) ~ 'cat')::int + 0.01]::float4[]::vector
$$;
SELECT embedding_model_register('toy', '1', 3, 'cosine', 'toy_embed(text)'::regprocedure) > 0;
SELECT agentmem_configure(embedding_model => 'toy');
SELECT agentmem_configure(embedding_model => 'toy@1');
SELECT agentmem_remember(tenant_id => 'emb', content => 'Frank drinks coffee every morning') AS e1 \gset
SELECT agentmem_remember(tenant_id => 'emb', content => 'Frank commutes by train') AS e2 \gset
SELECT agentmem_remember(tenant_id => 'emb', content => 'Frank has a cat named Miso') AS e3 \gset
-- memories were embedded automatically
SELECT content, embedding FROM agentmem_memories WHERE tenant_id = 'emb' ORDER BY id;
-- the query text is embedded too: semantic-only recall finds the coffee memory
SELECT content, round(semantic::numeric, 3) AS semantic
  FROM agentmem_recall(tenant_id => 'emb', query => 'espresso or coffee?', k => 1,
       weights => '{"keyword": 0, "graph": 0, "recency": 0, "importance": 0}', read_only => true);
SELECT agentmem_configure(embedding_model => '');
SELECT agentmem_remember(tenant_id => 'emb', content => 'No embedding for this one') AS e4 \gset
SELECT embedding IS NULL AS not_embedded FROM agentmem_memories WHERE id = :e4;
