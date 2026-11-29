--
-- pg_agentmem: hybrid recall (each signal in isolation, fusion, filters, context)
--
CREATE EXTENSION IF NOT EXISTS pg_agentmem;
SET timezone = 'UTC';

-- all recall below is "as of" T0 so that recency is deterministic
\set t0 '''2026-01-15 12:00:00+00'''

SELECT agentmem_remember(tenant_id => 'r', user_id => 'ru', content => 'Carol loves hiking in the Alps',
    embedding => '[1,0,0]', importance => 0.2, observed_at => :t0::timestamptz - interval '1 day',
    entities => '["Carol", "Alps"]') AS a \gset
SELECT agentmem_remember(tenant_id => 'r', user_id => 'ru', content => 'Dave enjoys sailing on weekends',
    embedding => '[0,1,0]', importance => 0.9, observed_at => :t0::timestamptz - interval '30 days',
    entities => '["Dave"]') AS b \gset
SELECT agentmem_remember(tenant_id => 'r', user_id => 'ru', content => 'The quarterly report is due Friday',
    kind => 'instruction', metadata => '{"project": "q3"}',
    embedding => '[0,0,1]', importance => 0.5, observed_at => :t0::timestamptz - interval '2 hours',
    entities => '["Report"]') AS c \gset
SELECT agentmem_remember(tenant_id => 'r', user_id => 'ru', content => 'Carol''s manager is Dave',
    embedding => '[0.7,0.7,0]', importance => 0.4, observed_at => :t0::timestamptz - interval '10 days',
    entities => '["Carol", "Dave"]') AS d \gset
SELECT agentmem_remember(tenant_id => 'r', user_id => 'ru', content => 'Mountain trips need good boots',
    embedding => '[0.9,0.1,0.1]', importance => 0.6, observed_at => :t0::timestamptz - interval '5 days',
    metadata => '{"project": "q3", "tag": "gear"}', entities => '["Alps"]') AS e \gset
SELECT agentmem_remember(tenant_id => 'r', user_id => 'ru', content => 'Switzerland trip planned for June',
    kind => 'episode', importance => 0.3, observed_at => :t0::timestamptz - interval '3 days',
    entities => '["Switzerland"]') AS f \gset
-- tenant-wide memory (no user): inherited by every user of the tenant
SELECT agentmem_remember(tenant_id => 'r', content => 'Company policy: no meetings on Fridays',
    kind => 'instruction', importance => 0.8, observed_at => :t0::timestamptz - interval '60 days') AS g \gset
-- another tenant: never visible
SELECT agentmem_remember(tenant_id => 'other', user_id => 'ru', content => 'Carol from the other tenant hikes too',
    embedding => '[1,0,0]', observed_at => :t0::timestamptz - interval '1 hour', entities => '["Carol"]') > 0;
-- a memory observed after T0 is not visible as of T0
SELECT agentmem_remember(tenant_id => 'r', user_id => 'ru', content => 'Carol started hiking in the Andes',
    embedding => '[1,0,0]', entities => '["Carol"]', observed_at => :t0::timestamptz + interval '1 day') > 0;

SELECT agentmem_link('Carol', 'likes', 'Alps', tenant_id => 'r', valid_from => '2020-01-01') > 0;
SELECT agentmem_link('Alps', 'located_in', 'Switzerland', tenant_id => 'r', valid_from => '2020-01-01') > 0;
SELECT agentmem_link('Carol', 'reports_to', 'Dave', tenant_id => 'r', valid_from => '2020-01-01') > 0;
-- a relation that only starts after T0 does not count as of T0
SELECT agentmem_link('Carol', 'owns', 'Report', tenant_id => 'r', valid_from => '2026-06-01') > 0;

SELECT agentmem_default_weights();

-- ---------------- semantic only ----------------
SELECT content, round(semantic::numeric, 3) AS semantic
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query_embedding => '[1,0,0]', as_of => :t0,
       weights => '{"keyword": 0, "graph": 0, "recency": 0, "importance": 0}', read_only => true);
-- vectors of another dimension are ignored, not an error
SELECT count(*) FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query_embedding => '[1,0]', as_of => :t0,
       weights => '{"keyword": 0, "graph": 0, "recency": 0, "importance": 0}', read_only => true);

-- ---------------- keyword only ----------------
SELECT content, round(keyword::numeric, 3) AS keyword
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'hiking in the Alps with boots', as_of => :t0,
       weights => '{"semantic": 0, "graph": 0, "recency": 0, "importance": 0}', read_only => true);
-- stop words only: the keyword signal matches nothing, so nothing is recalled
SELECT count(*) FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'the of and', as_of => :t0,
       weights => '{"semantic": 0, "graph": 0, "recency": 0, "importance": 0}', read_only => true);

-- ---------------- graph only ----------------
-- "Carol" is found in the query; Carol -> Alps/Dave (1 hop, 0.5), Alps -> Switzerland (2 hops, 0.25)
SELECT content, round(graph::numeric, 3) AS graph
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'What does carol like to do?', as_of => :t0,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0}', read_only => true);
-- one hop only, stronger decay
SELECT content, round(graph::numeric, 3) AS graph
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'carol', as_of => :t0,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0, "graph_hops": 1, "graph_decay": 0.1}',
       read_only => true);
-- explicit entity seeds through filters
SELECT content, round(graph::numeric, 3) AS graph
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', filters => '{"entities": ["switzerland"]}', as_of => :t0,
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0, "graph_hops": 1}', read_only => true);
-- as of a time when the Carol -owns-> Report relation exists
SELECT content FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'carol', as_of => '2026-07-01',
       filters => '{"kinds": ["instruction"]}',
       weights => '{"semantic": 0, "keyword": 0, "recency": 0, "importance": 0}', read_only => true);

-- ---------------- recency only ----------------
SELECT content, round(recency::numeric, 4) AS recency
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0,
       weights => '{"semantic": 0, "keyword": 0, "graph": 0, "importance": 0}', read_only => true);
-- half-life of one day
SELECT content, round(recency::numeric, 4) AS recency
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0, k => 3,
       weights => '{"semantic": 0, "keyword": 0, "graph": 0, "importance": 0, "half_life_hours": 24}', read_only => true);

-- ---------------- importance only ----------------
SELECT content, importance
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0, k => 4,
       weights => '{"semantic": 0, "keyword": 0, "graph": 0, "recency": 0}', read_only => true);

-- ---------------- fused ranking ----------------
SELECT content, round(score::numeric, 5) AS score, round(semantic::numeric, 3) AS sem,
       round(keyword::numeric, 3) AS kw, round(graph::numeric, 3) AS gr,
       round(recency::numeric, 3) AS rec, importance AS imp
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'Where does Carol go hiking?',
       query_embedding => '[1,0,0]', as_of => :t0, k => 5, read_only => true);
-- the same with keyword weighted heavily: memories matching the query words lead
SELECT content
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'Where does Carol go hiking?',
       query_embedding => '[1,0,0]', as_of => :t0, k => 3, weights => '{"keyword": 5}', read_only => true);

-- ---------------- filters ----------------
SELECT content FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0,
       filters => '{"kinds": ["instruction", "episode"]}', read_only => true) ORDER BY content;
SELECT content FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0,
       filters => '{"kind": "episode"}', read_only => true);
SELECT content FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0,
       filters => '{"metadata": {"project": "q3"}}', read_only => true) ORDER BY content;
SELECT content FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0,
       filters => '{"from": "2026-01-10", "to": "2026-01-15"}', read_only => true) ORDER BY content;
SELECT content FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0,
       filters => '{"min_importance": 0.6}', read_only => true) ORDER BY content;
-- scope inheritance: the tenant-wide policy is visible to the user unless scope is exact
SELECT count(*) FILTER (WHERE content LIKE 'Company policy%') AS policy, count(*) AS total
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0, k => 50, read_only => true);
SELECT count(*) FILTER (WHERE content LIKE 'Company policy%') AS policy, count(*) AS total
  FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0, k => 50,
       filters => '{"scope": "exact"}', read_only => true);
-- tenant-level recall sees all users of the tenant (and nothing of other tenants)
SELECT count(*) FROM agentmem_recall(tenant_id => 'r', query => 'carol hikes', as_of => :t0, k => 50, read_only => true)
 WHERE content LIKE '%other tenant%';
-- k
SELECT count(*) FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', as_of => :t0, k => 2, read_only => true);

-- ---------------- access statistics ----------------
SELECT access_count, last_accessed IS NULL AS never FROM agentmem_memories WHERE id = :a;
SELECT count(*) FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'hiking', as_of => :t0,
       weights => '{"semantic": 0, "graph": 0}');
SELECT access_count, last_accessed IS NULL AS never FROM agentmem_memories WHERE id = :a;
SELECT count(*) FROM agentmem_recall(tenant_id => 'r', user_id => 'ru', query => 'hiking', as_of => :t0,
       weights => '{"semantic": 0, "graph": 0}', read_only => true);
SELECT access_count FROM agentmem_memories WHERE id = :a;

-- ---------------- context block ----------------
SELECT agentmem_context(tenant_id => 'r', user_id => 'ru', query => 'Carol hiking',
       query_embedding => '[1,0,0]', as_of => :t0, token_budget => 40, read_only => true);
SELECT length(agentmem_context(tenant_id => 'r', user_id => 'ru', query => 'Carol hiking',
       query_embedding => '[1,0,0]', as_of => :t0, token_budget => 40, read_only => true)) <= 160 AS within_budget;
-- a budget too small for any memory truncates the best one
SELECT agentmem_context(tenant_id => 'r', user_id => 'ru', query => 'Carol hiking',
       query_embedding => '[1,0,0]', as_of => :t0, token_budget => 5, read_only => true);
SELECT agentmem_context(tenant_id => 'nobody', query => 'anything', read_only => true) AS empty;

-- ---------------- errors ----------------
\set VERBOSITY terse
SELECT * FROM agentmem_recall(query => 'x', weights => '{"semantik": 1}');
SELECT * FROM agentmem_recall(query => 'x', weights => '{"semantic": -1}');
SELECT * FROM agentmem_recall(query => 'x', weights => '[1]');
SELECT * FROM agentmem_recall(query => 'x', filters => '{"color": "red"}');
SELECT * FROM agentmem_recall(query => 'x', filters => '{"metadata": [1]}');
SELECT * FROM agentmem_recall(query => 'x', filters => '{"scope": "loose"}');
SELECT * FROM agentmem_recall(query => 'x', k => 0);
SELECT agentmem_context(query => 'x', token_budget => 0);
