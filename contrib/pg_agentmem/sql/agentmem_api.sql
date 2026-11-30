--
-- pg_agentmem 1.2: tenant-bound roles (RLS), ingest queue, traces -> memory
--
SET timezone = 'UTC';

-- deterministic extractor: the JSON after "EXTRACT:" in the input
CREATE OR REPLACE FUNCTION api_extractor(input text, ctx jsonb) RETURNS jsonb
LANGUAGE plpgsql AS $$
BEGIN
    IF input LIKE '%FAIL%' THEN
        RAISE EXCEPTION 'extractor failure for test';
    END IF;
    RETURN COALESCE(substring(input FROM 'EXTRACT: ([^\n]*)')::jsonb, '{"memories": [], "relations": []}');
END $$;
-- run a statement, report its error with digits masked
CREATE OR REPLACE FUNCTION api_try(sql text) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE r text;
BEGIN
    EXECUTE sql INTO r;
    RETURN 'ok: ' || COALESCE(r, 'null');
EXCEPTION WHEN OTHERS THEN
    RETURN 'error ' || SQLSTATE || ': ' || regexp_replace(SQLERRM, '\d+', 'N', 'g');
END $$;
GRANT EXECUTE ON FUNCTION api_extractor(text, jsonb) TO PUBLIC;
SELECT agentmem_configure(extractor => 'api_extractor') ->> 'extractor' AS extractor;

-- ---------------- tenant-bound roles ----------------
CREATE ROLE am_acme;
CREATE ROLE am_globex;
CREATE ROLE am_reader;
SELECT agentmem_grant('am_acme', 'apiacme');
SELECT agentmem_grant('am_globex', 'apiglobex');
SELECT agentmem_grant('am_reader', 'apiacme', read_only => true);
SELECT role, tenant_id FROM agentmem_role_tenants WHERE role::text LIKE 'am_%' ORDER BY role;

-- world knowledge (global) written by the owner
SELECT agentmem_remember(content => 'Paris is the capital of France', kind => 'fact') AS world \gset

SET ROLE am_acme;
-- tenant_id defaults to the bound tenant
SELECT agentmem_remember(user_id => 'ann', content => 'Ann prefers rooibos', entities => '["Ann"]') AS acme_m \gset
SELECT tenant_id, user_id, content FROM agentmem_memories WHERE tenant_id IS NOT NULL OR id = :world ORDER BY id;
-- another tenant is refused
SELECT agentmem_remember(tenant_id => 'apiglobex', content => 'sneaky');
SELECT agentmem_link('Ann', 'likes', 'Tea') IS NOT NULL AS linked;
SELECT name FROM agentmem_entities WHERE tenant_id IS NOT NULL ORDER BY name;
-- global rows are readable but not writable
SELECT api_try(format('SELECT agentmem_update(%s, %L)', :world, 'Paris is a city'));
SELECT agentmem_forget(:world);
UPDATE agentmem_memories SET importance = 1 WHERE id = :world;
SELECT content, importance FROM agentmem_memories WHERE id = :world;
-- sees only its own binding
SELECT count(*) AS bindings_visible FROM agentmem_role_tenants;
RESET ROLE;

SET ROLE am_globex;
SELECT agentmem_remember(user_id => 'gus', content => 'Gus likes coffee') AS globex_m \gset
SELECT tenant_id, content FROM agentmem_memories WHERE tenant_id IS NOT NULL OR id = :world ORDER BY id;
-- acme's memory is invisible: recall, history, update and forget see nothing
SELECT count(*) FROM agentmem_recall(query => 'Ann rooibos');
SELECT count(*) FROM agentmem_history(:acme_m);
SELECT api_try(format('SELECT agentmem_update(%s, %L)', :acme_m, 'Ann prefers coffee'));
SELECT agentmem_forget(:acme_m);
SELECT count(*) AS acme_links_visible FROM agentmem_memory_entities WHERE memory_id = :acme_m;
SELECT count(*) AS tenant_relations_visible FROM agentmem_entity_relations r
  JOIN agentmem_entities e ON e.id = r.src_id WHERE e.tenant_id IS NOT NULL;
RESET ROLE;

SET ROLE am_reader;
SELECT content FROM agentmem_recall(query => 'rooibos', read_only => true);
SELECT agentmem_remember(content => 'readers cannot write');
RESET ROLE;

-- the owner (unbound) still sees everything
SELECT tenant_id, content FROM agentmem_memories WHERE id IN (:world, :acme_m, :globex_m) ORDER BY id;

-- ---------------- queue ----------------
SET ROLE am_acme;
SELECT agentmem_enqueue('Ann: I moved to Rome. EXTRACT: {"memories": [{"action": "add", "id": 0, "content": "Ann lives in Rome", "kind": "fact", "importance": 0.6, "entities": [{"name": "Ann", "kind": "person"}], "reason": "moved"}], "relations": [{"action": "add", "id": 0, "source": "Ann", "relation": "lives_in", "target": "Rome"}]}',
                        user_id => 'ann', source => '{"conversation": "q1"}') AS q1 \gset
SELECT agentmem_enqueue('this one will FAIL', user_id => 'ann') AS q2 \gset
SELECT agentmem_enqueue(messages => '[{"role": "user", "content": "EXTRACT: {\"memories\": [], \"relations\": []}"}]', user_id => 'ann',
                        not_before => now() + interval '1 hour') AS q3 \gset
SELECT agentmem_enqueue(tenant_id => 'apiglobex', input => 'x');
SELECT agentmem_enqueue(input => '  ');
RESET ROLE;
SET ROLE am_globex;
SELECT count(*) AS globex_sees_queue FROM agentmem_ingest_queue;
RESET ROLE;

SELECT status, items FROM agentmem_queue_stats();
-- processed by the owner (as a pg_cronjobs job would)
SELECT queue_id = :q1 AS is_q1, status, actions, error FROM agentmem_process_queue(10) ORDER BY queue_id;
SELECT id = :q1 AS is_q1, status, attempts, last_error IS NOT NULL AS has_error,
       not_before > now() AS backed_off, jsonb_array_length(result) AS actions
  FROM agentmem_ingest_queue WHERE id IN (:q1, :q2, :q3) ORDER BY id;
SELECT content, source - 'queue_id' AS source, source ? 'queue_id' AS has_queue_id
  FROM agentmem_memories WHERE content = 'Ann lives in Rome';
-- the failing item is retried until max_attempts, then marked failed
UPDATE agentmem_ingest_queue SET not_before = now() WHERE id = :q2;
SELECT status FROM agentmem_process_queue(10, max_attempts => 2);
SELECT status, attempts FROM agentmem_ingest_queue WHERE id = :q2;
-- not yet due
SELECT count(*) AS processed FROM agentmem_process_queue(10);
SELECT agentmem_purge_queue('0 seconds') AS purged_done;
SELECT agentmem_purge_queue('0 seconds', include_failed => true) AS purged_failed;
SELECT status, items FROM agentmem_queue_stats();

-- ---------------- message formats ----------------
SELECT agentmem__render_messages('[{"role": "user", "parts": [{"type": "text", "content": "hi"}, {"type": "image", "content": "x"}]},
                                   {"role": "assistant", "parts": [{"type": "text", "content": "hello"}]}]');
SELECT agentmem__render_messages('"[{\"role\": \"user\", \"content\": \"as a string\"}]"');
SELECT agentmem__span_messages('{"gen_ai.input.messages": "[{\"role\": \"user\", \"parts\": [{\"type\": \"text\", \"content\": \"Q\"}]}]",
                                 "gen_ai.output.messages": [{"role": "assistant", "parts": [{"type": "text", "content": "A"}]}]}');
SELECT agentmem__span_messages('{"gen_ai.prompt.1.role": "user", "gen_ai.prompt.1.content": "second",
                                 "gen_ai.prompt.0.role": "system", "gen_ai.prompt.0.content": "first",
                                 "gen_ai.completion.0.content": "answer"}');

-- ---------------- traces -> memory ----------------
CREATE EXTENSION pg_agenttrace;
SET agenttrace.auto_partition_past_days = 100000;
SELECT agenttrace.agenttrace_ingest_otlp(jsonb_build_object('resourceSpans', jsonb_build_array(jsonb_build_object(
  'resource', jsonb_build_object('attributes', jsonb_build_array(
      jsonb_build_object('key', 'service.name', 'value', jsonb_build_object('stringValue', 'bot')))),
  'scopeSpans', jsonb_build_array(jsonb_build_object('spans', jsonb_build_array(
    jsonb_build_object('traceId', '0af7651916cd43dd8448eb211c80319c', 'spanId', '00f067aa0ba902b7', 'name', 'chat m', 'kind', 3,
      'startTimeUnixNano', ((extract(epoch FROM now() - interval '1 hour') * 1e9)::bigint)::text,
      'endTimeUnixNano', ((extract(epoch FROM now() - interval '59 minutes') * 1e9)::bigint)::text,
      'attributes', jsonb_build_array(
        jsonb_build_object('key', 'gen_ai.operation.name', 'value', jsonb_build_object('stringValue', 'chat')),
        jsonb_build_object('key', 'gen_ai.conversation.id', 'value', jsonb_build_object('stringValue', 'conv-1')),
        jsonb_build_object('key', 'gen_ai.agent.name', 'value', jsonb_build_object('stringValue', 'helper')),
        jsonb_build_object('key', 'user.id', 'value', jsonb_build_object('stringValue', 'tim')),
        jsonb_build_object('key', 'gen_ai.input.messages', 'value', jsonb_build_object('stringValue',
          '[{"role": "user", "parts": [{"type": "text", "content": "I am Tim. EXTRACT: {\"memories\": [{\"action\": \"add\", \"id\": 0, \"content\": \"Tim is a pilot\", \"kind\": \"fact\", \"importance\": 0.5, \"entities\": [], \"reason\": \"job\"}], \"relations\": []}"}]}]')),
        jsonb_build_object('key', 'gen_ai.output.messages', 'value', jsonb_build_object('stringValue',
          '[{"role": "assistant", "parts": [{"type": "text", "content": "Hi Tim"}]}]'))))))))))) AS spans;
SELECT agentmem_enqueue_from_traces(tenant_id => 'apiacme', idle => '5 minutes') AS queued;
-- nothing new: not queued again
SELECT agentmem_enqueue_from_traces(tenant_id => 'apiacme', idle => '5 minutes') AS queued_again;
SELECT tenant_id, user_id, agent_id, source ->> 'conversation_id' AS conversation,
       agentmem__render_messages(messages) AS transcript
  FROM agentmem_ingest_queue WHERE status = 'pending' AND source ? 'conversation_id';
SELECT status, actions, error FROM agentmem_process_queue(10);
SELECT tenant_id, user_id, agent_id, content, source ->> 'conversation_id' AS conversation
  FROM agentmem_memories WHERE content = 'Tim is a pilot';
-- a bound role can only queue its own tenant's conversations
SET ROLE am_globex;
SELECT agentmem_enqueue_from_traces(tenant_id => 'apiacme');
RESET ROLE;

-- ---------------- schedule ----------------
SELECT agentmem_schedule();      -- pg_cronjobs is not installed here

-- ---------------- cleanup ----------------
SELECT agentmem_revoke('am_acme');
SELECT agentmem_revoke('am_globex');
SELECT agentmem_revoke('am_reader');
SELECT count(*) AS bindings_left FROM agentmem_role_tenants WHERE role::text LIKE 'am_%';
REVOKE EXECUTE ON FUNCTION api_extractor(text, jsonb) FROM PUBLIC;
DROP ROLE am_acme;
DROP ROLE am_globex;
DROP ROLE am_reader;
SELECT agentmem_configure(extractor => '') ->> 'extractor' AS extractor;
