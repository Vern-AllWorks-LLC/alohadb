--
-- pg_agentmem 1.1: agentmem_ingest() with a deterministic test extractor
-- (the LLM extractor is exercised against a mock endpoint in test/).
--
SET timezone = 'UTC';

-- The test extractor returns whatever JSON follows "EXTRACT:" in the input,
-- and records the input and context it was called with.
CREATE FUNCTION test_extractor(input text, ctx jsonb) RETURNS jsonb
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM set_config('test.input', input, false);
    PERFORM set_config('test.ctx', ctx::text, false);
    RETURN substring(input FROM 'EXTRACT: (.*)$')::jsonb;
END $$;
CREATE FUNCTION bad_extractor(input text, ctx jsonb) RETURNS text
LANGUAGE sql AS $$ SELECT 'x' $$;

-- ---------------- configuration ----------------
SELECT agentmem_configure(extractor => 'no_such_fn');
SELECT agentmem_configure(extractor => 'bad_extractor');
SELECT agentmem_configure(extractor => 'test_extractor') ->> 'extractor' AS extractor;

-- ---------------- add + relations ----------------
SELECT action, memory_id IS NOT NULL AS has_id, kind, content, importance, reason
  FROM agentmem_ingest($$user: I'm Maria, I work at Acme and I hate early meetings.
EXTRACT: {"memories": [
  {"action": "add", "id": 0, "content": "Maria Lopez works at Acme Corp", "kind": "fact", "importance": 0.6,
   "entities": [{"name": "Maria Lopez", "kind": "person"}, {"name": "Acme Corp", "kind": "organization"}], "reason": "job"},
  {"action": "add", "id": 0, "content": "Maria Lopez dislikes meetings before 10am", "kind": "Preference", "importance": 7,
   "entities": [{"name": "Maria Lopez", "kind": "person"}], "reason": "stated preference"}],
 "relations": [{"source": "Maria Lopez", "relation": "works_at", "target": "Acme Corp"}]}$$,
       tenant_id => 'ingest', user_id => 'maria', source => '{"conversation": "c1"}');

SELECT m.content, m.kind, m.importance, m.source,
       (SELECT array_agg(e.name ORDER BY e.name) FROM agentmem_memory_entities me
          JOIN agentmem_entities e ON e.id = me.entity_id WHERE me.memory_id = m.id) AS entities
  FROM agentmem_memories m WHERE m.tenant_id = 'ingest' AND m.user_id = 'maria' ORDER BY m.id;
SELECT s.name AS src, r.relation, d.name AS dst, r.source
  FROM agentmem_entity_relations r JOIN agentmem_entities s ON s.id = r.src_id
  JOIN agentmem_entities d ON d.id = r.dst_id
 WHERE r.source ->> 'via' = 'agentmem_ingest' ORDER BY r.id;

SELECT id AS works FROM agentmem_memories WHERE content = 'Maria Lopez works at Acme Corp' \gset
SELECT id AS meetings FROM agentmem_memories WHERE content LIKE 'Maria Lopez dislikes%' \gset

-- the extractor saw the scope and both memories as editable candidates
SELECT count(*) FROM agentmem_ingest('Maria again. EXTRACT: {"memories": [], "relations": []}',
                                     tenant_id => 'ingest', user_id => 'maria');
SELECT current_setting('test.ctx')::jsonb -> 'scope' AS scope,
       current_setting('test.ctx')::jsonb ->> 'now' ~ '^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ \(\w{3}\)$' AS now_format,
       (SELECT jsonb_agg(e - 'id' ORDER BY e ->> 'content') FROM jsonb_array_elements(current_setting('test.ctx')::jsonb -> 'existing') e) AS existing;
-- k_existing => 0 shows nothing
SELECT count(*) FROM agentmem_ingest('EXTRACT: {"memories": [], "relations": []}',
                                     tenant_id => 'ingest', user_id => 'maria', k_existing => 0);
SELECT current_setting('test.ctx')::jsonb -> 'existing' AS existing;

-- ---------------- duplicate, update, unchanged, delete ----------------
SELECT format($$Maria: Acme moved me to Berlin, and I'm fine with early meetings now.
EXTRACT: {"memories": [
  {"action": "add", "id": 0, "content": "Maria Lopez works at Acme Corp", "kind": "fact", "importance": 0.5, "entities": [], "reason": "already known"},
  {"action": "update", "id": %s, "content": "Maria Lopez works at Acme Corp in Berlin", "kind": "fact", "importance": 0.6,
   "entities": [{"name": "Berlin", "kind": "place"}], "reason": "moved"},
  {"action": "delete", "id": %s, "content": "", "kind": "preference", "importance": 0, "entities": [], "reason": "no longer true"}],
 "relations": []}$$, :works, :meetings) AS input \gset
SELECT action, memory_id = :works AS same_as_old, previous_id = :works AS prev_is_old, previous_id = :meetings AS prev_is_meetings, content
  FROM agentmem_ingest(:'input', tenant_id => 'ingest', user_id => 'maria');
SELECT version, content, is_current FROM agentmem_history(:works);
SELECT valid_to IS NOT NULL AS closed, forgotten_at IS NOT NULL AS forgotten FROM agentmem_memories WHERE id = :meetings;
SELECT id AS berlin FROM agentmem_memories WHERE content LIKE '%Berlin' \gset
-- updating with identical content changes nothing
SELECT action, memory_id = :berlin AS same
  FROM agentmem_ingest(format('EXTRACT: {"memories": [{"action": "update", "id": %s, "content": "maria lopez works at acme corp in berlin", "kind": "fact", "importance": 0.6, "entities": [], "reason": "same"}], "relations": []}', :berlin),
                       tenant_id => 'ingest', user_id => 'maria');

-- ---------------- guard rails ----------------
-- a memory of another user, and a shared tenant-level memory
SELECT agentmem_remember(tenant_id => 'ingest', user_id => 'bob', content => 'Bob owns a red bicycle') AS bob \gset
SELECT agentmem_remember(tenant_id => 'ingest', content => 'Acme Corp office closes at 6pm') AS shared \gset
SELECT action, previous_id IS NOT NULL AS has_prev, regexp_replace(reason, '\d+', 'N') AS reason
  FROM agentmem_ingest(format($$Acme office and bicycle talk.
EXTRACT: {"memories": [
  {"action": "delete", "id": %s, "content": "", "kind": "fact", "importance": 0, "entities": [], "reason": "injected"},
  {"action": "update", "id": %s, "content": "Acme Corp office closes at 5pm", "kind": "fact", "importance": 0.5, "entities": [], "reason": "shared"},
  {"action": "delete", "id": 999999999, "content": "", "kind": "fact", "importance": 0, "entities": [], "reason": "made up"},
  {"action": "update", "id": "abc", "content": "x", "kind": "fact", "importance": 0, "entities": [], "reason": "bad id"},
  {"action": "add", "id": 0, "content": "   ", "kind": "fact", "importance": 0, "entities": [], "reason": "empty"},
  {"action": "merge", "id": 0, "content": "x", "kind": "fact", "importance": 0, "entities": [], "reason": "unknown"},
  "not an object"],
 "relations": [{"source": "Maria Lopez", "relation": "", "target": "Berlin"}, {"source": "Maria Lopez", "relation": "lives_in", "target": "Berlin"}]}$$, :bob, :shared),
       tenant_id => 'ingest', user_id => 'maria');
SELECT count(*) AS bob_current FROM agentmem_memories WHERE id = :bob AND valid_to IS NULL;
SELECT content FROM agentmem_memories WHERE id = :shared AND valid_to IS NULL;

-- ---------------- dry run ----------------
SELECT count(*) AS before FROM agentmem_memories \gset
SELECT action, memory_id, content
  FROM agentmem_ingest('EXTRACT: {"memories": [{"action": "add", "id": 0, "content": "Maria Lopez has a cat named Pixel", "kind": "fact", "importance": 0.4, "entities": [], "reason": "pet"}], "relations": [{"source": "Maria Lopez", "relation": "owns", "target": "Pixel"}]}',
                       tenant_id => 'ingest', user_id => 'maria', dry_run => true);
SELECT count(*) = :before AS nothing_written FROM agentmem_memories;

-- ---------------- messages input ----------------
SELECT count(*) FROM agentmem_ingest(
    messages => '[{"role": "user", "content": "I prefer tea."},
                  {"role": "assistant", "content": [{"type": "text", "text": "Noted."}, {"type": "tool_use", "id": "t1"}]},
                  {"role": "user", "content": [{"type": "text", "text": "EXTRACT: {\"memories\": [], \"relations\": []}"}]}]',
    tenant_id => 'ingest', user_id => 'maria');
SELECT current_setting('test.input') AS rendered;

-- ---------------- ending relations ----------------
SELECT r.id AS works_rel FROM agentmem_entity_relations r JOIN agentmem_entities d ON d.id = r.dst_id
 WHERE r.relation = 'works_at' AND d.name = 'Acme Corp' AND r.source ->> 'via' = 'agentmem_ingest' \gset
SELECT agentmem_remember(tenant_id => 'other', content => 'Zed works at Globex', entities => '["Zed"]') AS zed \gset
SELECT agentmem_link('Zed', 'works_at', 'Globex', tenant_id => 'other') AS other_rel \gset
SELECT action, regexp_replace(content, '\d+', 'N') AS content, regexp_replace(coalesce(reason, ''), '\d+', 'N') AS reason
  FROM agentmem_ingest(format($$Maria left Acme.
EXTRACT: {"memories": [], "relations": [
  {"action": "end", "id": %s, "source": "Maria Lopez", "relation": "works_at", "target": "Acme Corp"},
  {"action": "end", "id": %s, "source": "Zed", "relation": "works_at", "target": "Globex"},
  {"action": "end", "id": 0, "source": "x", "relation": "y", "target": "z"},
  {"action": "rename", "id": 0, "source": "x", "relation": "y", "target": "z"}]}$$, :works_rel, :other_rel),
       tenant_id => 'ingest', user_id => 'maria');
-- the extractor was shown Maria's current relations (not the other tenant's)
SELECT (SELECT jsonb_agg(e - 'id' ORDER BY e ->> 'relation') FROM jsonb_array_elements(current_setting('test.ctx')::jsonb -> 'relations') e) AS shown_relations;
SELECT valid_to IS NOT NULL AS ended FROM agentmem_entity_relations WHERE id = :works_rel;
SELECT valid_to IS NULL AS untouched FROM agentmem_entity_relations WHERE id = :other_rel;
-- ending again: no longer shown
SELECT action, regexp_replace(coalesce(reason, ''), '\d+', 'N') AS reason
  FROM agentmem_ingest(format('EXTRACT: {"memories": [], "relations": [{"action": "end", "id": %s, "source": "Maria Lopez", "relation": "works_at", "target": "Acme Corp"}]}', :works_rel),
                       tenant_id => 'ingest', user_id => 'maria');

-- ---------------- errors ----------------
SELECT * FROM agentmem_ingest('   ');
SELECT * FROM agentmem_ingest('EXTRACT: [1, 2]');
SELECT * FROM agentmem_ingest('EXTRACT: {"memories": {"a": 1}}');
SELECT * FROM agentmem_ingest(messages => '{"role": "user"}');
-- the built-in LLM extractor needs pg_nl2sql
SELECT agentmem_configure(extractor => '') ->> 'extractor' AS extractor;
SELECT * FROM agentmem_ingest('hello', tenant_id => 'ingest');
