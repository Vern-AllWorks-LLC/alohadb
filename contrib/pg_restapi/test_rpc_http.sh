#!/bin/bash
# End-to-end test of the pg_restapi RPC API (POST /rpc/<function>), API keys
# and tenant-bound pg_agentmem roles over HTTP.
#
#   test_rpc_http.sh <http-port>
#
# Needs a running server with pg_restapi (1.1+), pg_agentmem (1.2+) and
# pg_graph available, and:
#   shared_preload_libraries = 'pg_restapi'
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
#   pg_restapi.rpc_schemas = 'public'
#   pg_restapi.default_role = ''        (API keys only)
# PGHOST/PGPORT/PGUSER must reach it as a superuser; DB defaults to postgres
# (= pg_restapi.database).  Uses curl, python3 and psql.
set -u
HTTP=$1 DB=${DB:-postgres}
export PGOPTIONS='-c client_min_messages=warning'
# RESTAPI_URL overrides the origin (https: also set CURL_CA_BUNDLE)
BASE=${RESTAPI_URL:-http://127.0.0.1:$HTTP}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail=0

check() {
  if [ "$3" = "$2" ]; then echo "ok   - $1"; else echo "FAIL - $1: expected '$2', got '$3'"; fail=1; fi
}
q() { psql -X -At -q -d "$DB" -c "$1"; }
# rpc <key> <function> <json-body>  -> prints HTTP code, body in $tmp/out
rpc() {
  local auth=()
  [ -n "$1" ] && auth=(-H "Authorization: Bearer $1")
  curl -s -o "$tmp/out" -w '%{http_code}' --max-time 30 "${auth[@]}" \
       -H 'Content-Type: application/json' -X POST --data-binary "$3" "$BASE/rpc/$2"
}
js() { python3 -c "import json,sys; d=json.load(open('$tmp/out')); print($1)"; }

# ---- setup
q "CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE;
   CREATE EXTENSION IF NOT EXISTS pg_agentmem; ALTER EXTENSION pg_agentmem UPDATE;
   CREATE EXTENSION IF NOT EXISTS pg_graph" >/dev/null
q "DO \$\$BEGIN CREATE ROLE rpc_acme; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE rpc_globex; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE rpc_super SUPERUSER; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$" >/dev/null
q "SELECT agentmem_grant('rpc_acme', 'rpcacme'); SELECT agentmem_grant('rpc_globex', 'rpcglobex')" >/dev/null
q "DELETE FROM pg_restapi_api_keys WHERE name LIKE 'rpctest%';
   DELETE FROM agentmem_ingest_queue WHERE tenant_id IN ('rpcacme', 'rpcglobex');
   DELETE FROM agentmem_memories WHERE tenant_id IN ('rpcacme', 'rpcglobex');
   DELETE FROM agentmem_entities WHERE tenant_id IN ('rpcacme', 'rpcglobex')" >/dev/null
KA=$(q "SELECT pg_restapi_create_key('rpctest-acme', 'rpc_acme')")
KG=$(q "SELECT pg_restapi_create_key('rpctest-globex', 'rpc_globex')")
KX=$(q "SELECT pg_restapi_create_key('rpctest-expired', 'rpc_acme', '-1 second')")
KR=$(q "SELECT pg_restapi_create_key('rpctest-revoked', 'rpc_acme')")
q "SELECT pg_restapi_revoke_key('rpctest-revoked')" >/dev/null
check "key format" 1 "$(echo "$KA" | grep -cE '^ak_[0-9a-f]{64}$')"
check "only the hash is stored" 0 "$(q "SELECT count(*) FROM pg_restapi_api_keys WHERE key_hash::text LIKE '%' || '$KA' || '%'")"
check "superuser keys refused" 1 "$(q "SELECT pg_restapi_create_key('rpctest-super', 'rpc_super')" 2>&1 | grep -c 'superuser')"

# ---- authentication
check "no credentials (default_role empty)" 403 "$(rpc '' agentmem_context '{}')"
check "unknown key" 401 "$(rpc ak_0000 agentmem_context '{}')"
check "expired key" 401 "$(rpc "$KX" agentmem_context '{}')"
check "revoked key" 401 "$(rpc "$KR" agentmem_context '{}')"
check "valid key" 200 "$(rpc "$KA" agentmem_context '{"query": "x"}')"
check "last_used_at recorded" 1 "$(q "SELECT count(*) FROM pg_restapi_api_keys WHERE name = 'rpctest-acme' AND last_used_at IS NOT NULL")"

# ---- discovery
code=$(curl -s -o "$tmp/out" -w '%{http_code}' -H "Authorization: Bearer $KA" "$BASE/rpc")
check "GET /rpc" 200 "$code"
check "lists agentmem_recall" 1 "$(js "sum(1 for f in d if f['name']=='agentmem_recall')")"
check "hides internal functions" 0 "$(js "sum(1 for f in d if '__' in f['name'] or f['name'].startswith('_'))")"
check "required args flagged" "True" "$(js "[a['required'] for f in d if f['name']=='agentmem_history' for a in f['args']][0]")"
check "POST /rpc refused" 405 "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $KA" "$BASE/rpc")"

# ---- calls
check "remember" 200 "$(rpc "$KA" agentmem_remember '{"user_id": "ann", "content": "Ann prefers jasmine tea", "kind": "preference", "entities": ["Ann"], "importance": 0.8}')"
MID=$(cat "$tmp/out")
check "remember returns an id" 1 "$(echo "$MID" | grep -cE '^[0-9]+$')"
check "tenant defaulted from the key's role" "rpcacme" "$(q "SELECT tenant_id FROM agentmem_memories WHERE id = $MID")"
check "recall" 200 "$(rpc "$KA" agentmem_recall '{"user_id": "ann", "query": "jasmine", "k": 3}')"
check "recall rows are objects" "Ann prefers jasmine tea" "$(js "d[0]['content']")"
check "recall has scores" "True" "$(js "all(k in d[0] for k in ('score','semantic','keyword','graph','recency','importance'))")"
check "context (scalar text)" 200 "$(rpc "$KA" agentmem_context '{"user_id": "ann", "query": "tea", "token_budget": 100}')"
check "context body is a JSON string" "True" "$(js "isinstance(d, str) and 'jasmine' in d")"
check "history (by id)" 200 "$(rpc "$KA" agentmem_history "{\"id\": $MID}")"
check "update" 200 "$(rpc "$KA" agentmem_update "{\"id\": $MID, \"content\": \"Ann prefers oolong tea\"}")"
check "enqueue (messages array)" 200 "$(rpc "$KA" agentmem_enqueue '{"user_id": "ann", "messages": [{"role": "user", "content": "I like hiking"}]}')"
check "queued under the role's tenant" "rpcacme" "$(q "SELECT tenant_id FROM agentmem_ingest_queue ORDER BY id DESC LIMIT 1")"
check "array argument (text[])" 200 "$(rpc "$KA" agentmem_entity '{"name": "Ann Lee", "kind": "person", "aliases": ["Ann", "A. Lee"]}')"
check "aliases stored" '{"A. Lee",Ann}' "$(q "SELECT array_agg(a ORDER BY a) FROM agentmem_entities, unnest(aliases) a WHERE name = 'Ann Lee'")"
check "void-free set function with no rows" 200 "$(rpc "$KA" agentmem_queue_stats '{}')"

# ---- tenant isolation
check "other tenant refused" 403 "$(rpc "$KA" agentmem_remember '{"tenant_id": "rpcglobex", "content": "sneaky"}')"
check "refusal message" "True" "$(js "'bound to tenant' in d['error'] and d['sqlstate']=='42501'")"
check "globex cannot see acme" 200 "$(rpc "$KG" agentmem_recall '{"query": "oolong"}')"
check "globex recall is empty" 0 "$(js "len(d)")"
check "globex cannot read acme history" 0 "$(rpc "$KG" agentmem_history "{\"id\": $MID}" >/dev/null; js "len(d)")"
check "globex cannot forget acme memory" "false" "$(rpc "$KG" agentmem_forget "{\"id\": $MID}" >/dev/null; cat "$tmp/out")"

# ---- errors
check "unknown function" 404 "$(rpc "$KA" no_such_function '{}')"
check "internal function hidden" 404 "$(rpc "$KA" agentmem__remember_impl '{"content": "x"}')"
check "unknown argument" 400 "$(rpc "$KA" agentmem_recall '{"bogus": 1}')"
check "missing required argument" 400 "$(rpc "$KA" agentmem_history '{}')"
check "body must be an object" 400 "$(rpc "$KA" agentmem_recall '[1, 2]')"
check "invalid JSON" 400 "$(rpc "$KA" agentmem_recall '{nope')"
check "bad value type" 400 "$(rpc "$KA" agentmem_recall '{"k": "many"}')"
check "function's own error" 400 "$(rpc "$KA" agentmem_remember '{"content": "  "}')"
check "error carries SQLSTATE" "P0001" "$(js "d['sqlstate']")"
check "invalid function name" 400 "$(rpc "$KA" 'x;drop' '{}')"
check "GET on a function" 405 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KA" "$BASE/rpc/agentmem_recall")"
check "function not in rpc_schemas" 404 "$(rpc "$KA" pg_reload_conf '{}')"
q "REVOKE EXECUTE ON FUNCTION agentmem_context(text,text,text,text,text,int,int,vector,jsonb,timestamptz,jsonb,boolean) FROM PUBLIC" >/dev/null
check "no EXECUTE privilege -> not found" 404 "$(rpc "$KA" agentmem_context '{"query": "x"}')"
q "GRANT EXECUTE ON FUNCTION agentmem_context(text,text,text,text,text,int,int,vector,jsonb,timestamptz,jsonb,boolean) TO PUBLIC" >/dev/null

# ---- graph through RPC (Cypher)
q "DROP TABLE IF EXISTS rpc_people, rpc_knows;
   CREATE TABLE rpc_people (id bigserial PRIMARY KEY, name text);
   CREATE TABLE rpc_knows (src bigint, dst bigint);
   GRANT SELECT, INSERT ON rpc_people, rpc_knows TO rpc_acme; GRANT USAGE ON SEQUENCE rpc_people_id_seq TO rpc_acme;
   SELECT graph_drop('rpcg') FROM pg_graph_graphs WHERE graph_name = 'rpcg';
   SELECT graph_create('rpcg'); SELECT graph_add_vertex_label('rpcg', 'P', 'rpc_people', 'id');
   SELECT graph_add_edge_label('rpcg', 'K', 'rpc_knows', 'src', 'P', 'dst', 'P')" >/dev/null 2>&1
check "cypher write via RPC" 200 "$(rpc "$KA" graph_cypher_exec '{"graph": "rpcg", "query": "CREATE (a:P {name: $a})-[:K]->(b:P {name: $b})", "params": {"a": "x", "b": "y"}}')"
check "cypher read via RPC" 200 "$(rpc "$KA" graph_cypher '{"graph": "rpcg", "query": "MATCH (a:P)-[:K]->(b:P) RETURN a.name AS a, b.name AS b"}')"
check "cypher rows" "x->y" "$(js "d[0]['a']+'->'+d[0]['b']")"
check "cypher syntax error is a 400" 400 "$(rpc "$KA" graph_cypher '{"graph": "rpcg", "query": "MATCH (a:P RETURN a"}')"
check "cypher error message passed through" "True" "$(js "'Cypher error' in d['error']")"
check "write in read-only graph_cypher is a 400" 400 "$(rpc "$KA" graph_cypher '{"graph": "rpcg", "query": "CREATE (:P {name: \"z\"})"}')"

# ---- table API with a key
q "DROP TABLE IF EXISTS public.rpc_items; CREATE TABLE public.rpc_items (id int PRIMARY KEY, label text);
   INSERT INTO public.rpc_items VALUES (1, 'one'); GRANT SELECT ON public.rpc_items TO rpc_acme" >/dev/null
check "table API with an API key" 200 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KA" "$BASE/api/rpc_items/1")"
check "table API without credentials" 403 "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/rpc_items/1")"

# ---- JWT (apikey header + Authorization: Bearer <jwt>)
q "ALTER EXTENSION pg_restapi UPDATE" >/dev/null
q "ALTER SYSTEM SET pg_restapi.jwt_secret = 'rpc-test-secret-0123456789-0123456789'" >/dev/null
q "SELECT pg_reload_conf()" >/dev/null
sleep 1
q "DO \$\$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DROP TABLE IF EXISTS public.jwt_notes CASCADE;
   CREATE TABLE public.jwt_notes (id serial PRIMARY KEY,
       owner text NOT NULL DEFAULT current_setting('request.jwt.claim.sub', true), body text);
   ALTER TABLE public.jwt_notes ENABLE ROW LEVEL SECURITY;
   CREATE POLICY own ON public.jwt_notes USING (owner = current_setting('request.jwt.claim.sub', true));
   GRANT SELECT, INSERT ON public.jwt_notes TO authenticated; GRANT USAGE ON SEQUENCE public.jwt_notes_id_seq TO authenticated;
   CREATE OR REPLACE FUNCTION public.jwt_add_note(body text) RETURNS int LANGUAGE sql
       AS 'INSERT INTO public.jwt_notes (body) VALUES (body) RETURNING id';
   CREATE OR REPLACE FUNCTION public.jwt_my_notes() RETURNS SETOF public.jwt_notes LANGUAGE sql STABLE
       AS 'SELECT * FROM public.jwt_notes ORDER BY id';
   CREATE OR REPLACE FUNCTION public.jwt_whoami() RETURNS jsonb LANGUAGE sql STABLE
       AS \$f\$SELECT jsonb_build_object('role', current_user, 'sub', current_setting('request.jwt.claim.sub', true),
                                      'email', current_setting('request.jwt.claim.email', true),
                                      'claims', current_setting('request.jwt.claims', true)::jsonb)\$f\$" >/dev/null
sign() { q "SET pg_restapi.jwt_secret = 'rpc-test-secret-0123456789-0123456789'; SELECT pg_restapi_jwt_sign('$1')" | tail -1; }
T1=$(sign '{"role": "authenticated", "sub": "user-1", "email": "a@x.io", "exp": 4102444800}')
T2=$(sign '{"role": "authenticated", "sub": "user-2", "exp": 4102444800}')
TA=$(sign '{"role": "anon", "exp": 4102444800}')
TX=$(sign '{"role": "authenticated", "sub": "user-1", "exp": 1000}')
TS=$(sign '{"role": "otto", "sub": "boss", "exp": 4102444800}')
rpcj() { curl -s -o "$tmp/out" -w '%{http_code}' --max-time 30 "${@:3}" -H 'Content-Type: application/json' -X POST --data-binary "$2" "$BASE/rpc/$1"; }
check "jwt: whoami" 200 "$(rpcj jwt_whoami '{}' -H "Authorization: Bearer $T1")"
check "jwt: role and sub from claims" "authenticated user-1 a@x.io" "$(js "d['role']+' '+d['sub']+' '+d['email']")"
check "jwt: add note" 200 "$(rpcj jwt_add_note '{"body": "mine"}' -H "Authorization: Bearer $T1")"
check "jwt: owner from sub" "user-1" "$(q "SELECT owner FROM public.jwt_notes ORDER BY id DESC LIMIT 1")"
check "jwt: user-1 sees own note" 1 "$(rpcj jwt_my_notes '{}' -H "Authorization: Bearer $T1" >/dev/null; js "len(d)")"
check "jwt: user-2 sees nothing (RLS)" 0 "$(rpcj jwt_my_notes '{}' -H "Authorization: Bearer $T2" >/dev/null; js "len(d)")"
check "jwt: anon via apikey header only" 200 "$(rpcj jwt_whoami '{}' -H "apikey: $TA")"
check "jwt: anon role" "anon" "$(js "d['role']")"
check "jwt: Authorization wins over apikey" "authenticated" "$(rpcj jwt_whoami '{}' -H "apikey: $TA" -H "Authorization: Bearer $T2" >/dev/null; js "d['role']")"
check "jwt: anon has no table access" 403 "$(rpcj jwt_my_notes '{}' -H "apikey: $TA")"
check "jwt: expired" 401 "$(rpcj jwt_whoami '{}' -H "Authorization: Bearer $TX")"
check "jwt: expired message" "JWT expired" "$(js "d['error']")"
check "jwt: tampered" 401 "$(rpcj jwt_whoami '{}' -H "Authorization: Bearer ${T1%?}A")"
check "jwt: role not in jwt_roles" 401 "$(rpcj jwt_whoami '{}' -H "Authorization: Bearer $TS")"
check "jwt: claims do not leak into an API-key request" '{}' "$(rpc "$KA" jwt_whoami '{}' >/dev/null; js "json.dumps(d['claims'])")"
q "ALTER SYSTEM RESET pg_restapi.jwt_secret" >/dev/null
q "SELECT pg_reload_conf()" >/dev/null
q "DROP TABLE public.jwt_notes CASCADE; DROP FUNCTION public.jwt_whoami(), public.jwt_add_note(text)" >/dev/null 2>&1

# ---- HTTP-triggered functions (/functions/v1/<name>)
q "ALTER SYSTEM SET pg_restapi.functions_schema = 'functions'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.jwt_secret = 'rpc-test-secret-0123456789-0123456789'" >/dev/null
q "SELECT pg_reload_conf()" >/dev/null
sleep 1
q "DROP SCHEMA IF EXISTS functions CASCADE; CREATE SCHEMA functions; GRANT USAGE ON SCHEMA functions TO authenticated, anon;
   CREATE FUNCTION functions.hello(request jsonb) RETURNS jsonb LANGUAGE sql
     AS \$f\$SELECT jsonb_build_object('hello', COALESCE(request->'body'->>'name', 'world'),
                                       'method', request->>'method', 'path', request->>'path',
                                       'query', request->'query', 'sub', request->'claims'->>'sub', 'role', request->>'role')\$f\$;
   CREATE FUNCTION functions.echo_text(request jsonb) RETURNS text LANGUAGE sql AS \$f\$SELECT 'got ' || (request->>'body')\$f\$;
   CREATE FUNCTION functions.teapot(request jsonb) RETURNS pg_restapi_http_response LANGUAGE sql
     AS \$f\$SELECT ROW(418, '{\"Content-Type\": \"application/xml\"}'::jsonb, '<tea/>')::pg_restapi_http_response\$f\$;
   CREATE FUNCTION functions.boom(request jsonb) RETURNS jsonb LANGUAGE plpgsql
     AS \$f\$BEGIN RAISE EXCEPTION 'bad input' USING HINT = 'send a name'; END\$f\$;
   CREATE FUNCTION functions.nothing(request jsonb) RETURNS void LANGUAGE sql AS 'SELECT';
   CREATE FUNCTION functions.secret(request jsonb) RETURNS text LANGUAGE sql AS \$f\$SELECT 'classified'\$f\$;
   CREATE FUNCTION functions.blob(request jsonb) RETURNS bytea LANGUAGE sql
     AS \$f\$SELECT '\\x41004200'::bytea || pg_catalog.decode(pg_catalog.repeat('00', 65536), 'hex') || '\\x5a'::bytea\$f\$;
   REVOKE EXECUTE ON FUNCTION functions.secret(jsonb) FROM PUBLIC" >/dev/null
TU=$(q "SET pg_restapi.jwt_secret = 'rpc-test-secret-0123456789-0123456789'; SELECT pg_restapi_jwt_sign('{\"role\": \"authenticated\", \"sub\": \"fn-user\", \"exp\": 4102444800}')" | tail -1)
fn() { curl -s -o "$tmp/out" -w '%{http_code} %{content_type}' --max-time 30 -H "Authorization: Bearer $TU" "$@"; }
check "fn: json in/out" "200 application/json" "$(fn -H 'Content-Type: application/json' --data-binary '{"name": "Ada"}' "$BASE/functions/v1/hello/sub/path?x=1&y=two+words")"
check "fn: request object" "Ada POST /sub/path two words fn-user authenticated" "$(js "' '.join([d['hello'], d['method'], d['path'], d['query']['y'], d['sub'], d['role']])")"
check "fn: dashes map to underscores" 200 "$(fn --data-binary 'hi' "$BASE/functions/v1/echo-text" | cut -d' ' -f1)"
check "fn: text result" "got hi" "$(cat "$tmp/out")"
check "fn: custom status + content type" "418 application/xml" "$(fn "$BASE/functions/v1/teapot")"
check "fn: raised error" 400 "$(fn "$BASE/functions/v1/boom" | cut -d' ' -f1)"
check "fn: error hint" "send a name" "$(js "d['hint']")"
check "fn: bytea with NULs" "200 application/octet-stream" "$(fn "$BASE/functions/v1/blob")"
check "fn: bytea body is exact" "65541 4100420000 5a" "$(python3 -c "d=open('$tmp/out','rb').read(); print(len(d), d[:5].hex(), d[-1:].hex())")"
check "fn: void -> 204" 204 "$(fn -X POST "$BASE/functions/v1/nothing" | cut -d' ' -f1)"
check "fn: no EXECUTE -> 404" 404 "$(fn "$BASE/functions/v1/secret" | cut -d' ' -f1)"
check "fn: unknown function" 404 "$(fn "$BASE/functions/v1/nope" | cut -d' ' -f1)"
check "fn: bad name" 400 "$(fn "$BASE/functions/v1/a%2e%2e" | cut -d' ' -f1)"
check "fn: needs credentials" 403 "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/functions/v1/hello")"
q "ALTER SYSTEM RESET pg_restapi.functions_schema" >/dev/null
q "ALTER SYSTEM RESET pg_restapi.jwt_secret" >/dev/null
q "SELECT pg_reload_conf()" >/dev/null
q "DROP SCHEMA functions CASCADE" >/dev/null 2>&1

# ---- cleanup
q "DROP TABLE public.rpc_items, rpc_people, rpc_knows CASCADE; SELECT graph_drop('rpcg');
   DELETE FROM pg_restapi_api_keys WHERE name LIKE 'rpctest%';
   SELECT agentmem_revoke('rpc_acme'); SELECT agentmem_revoke('rpc_globex')" >/dev/null 2>&1

[ $fail = 0 ] && echo "# all tests passed" || echo "# SOME TESTS FAILED"
exit $fail
