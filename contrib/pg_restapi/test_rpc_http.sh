#!/bin/bash
# End-to-end test of the pg_restapi RPC API (POST /rpc/<function>), API keys,
# Cypher through RPC, the table API, JWTs and HTTP-triggered functions.
#
#   test_rpc_http.sh <http-port>
#
# Needs a running server with pg_restapi (1.1+) and pg_graph available, and:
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

# ---- setup: test functions in public (rpct_*), notes isolated per role
q "CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE;
   CREATE EXTENSION IF NOT EXISTS pg_graph" >/dev/null
q "DO \$\$BEGIN CREATE ROLE rpc_acme; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE rpc_globex; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE rpc_super SUPERUSER; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$" >/dev/null
q "DELETE FROM pg_restapi_api_keys WHERE name LIKE 'rpctest%';
   DROP TABLE IF EXISTS public.rpct_notes CASCADE;
   CREATE TABLE public.rpct_notes (id bigserial PRIMARY KEY, owner name NOT NULL DEFAULT current_user,
                                   body text NOT NULL, tags text[], meta jsonb);
   ALTER TABLE public.rpct_notes ENABLE ROW LEVEL SECURITY;
   CREATE POLICY own ON public.rpct_notes USING (owner = current_user);
   GRANT SELECT, INSERT, DELETE ON public.rpct_notes TO rpc_acme, rpc_globex;
   GRANT USAGE ON SEQUENCE public.rpct_notes_id_seq TO rpc_acme, rpc_globex;
   CREATE OR REPLACE FUNCTION public.rpct_greet(name text DEFAULT 'world') RETURNS text
     LANGUAGE sql AS \$f\$SELECT 'hello ' || name\$f\$;
   CREATE OR REPLACE FUNCTION public.rpct_add(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b';
   CREATE OR REPLACE FUNCTION public.rpct_rows(k int DEFAULT 3) RETURNS TABLE (n int, label text)
     LANGUAGE sql AS \$f\$SELECT g, 'row ' || g FROM generate_series(1, k) g\$f\$;
   CREATE OR REPLACE FUNCTION public.rpct_note(body text, tags text[] DEFAULT '{}', meta jsonb DEFAULT '{}')
     RETURNS bigint LANGUAGE sql AS \$f\$INSERT INTO public.rpct_notes (body, tags, meta)
                                           VALUES (body, tags, meta) RETURNING id\$f\$;
   CREATE OR REPLACE FUNCTION public.rpct_my_notes() RETURNS SETOF public.rpct_notes
     LANGUAGE sql STABLE AS 'SELECT * FROM public.rpct_notes ORDER BY id';
   CREATE OR REPLACE FUNCTION public.rpct_forget(id bigint) RETURNS boolean LANGUAGE sql
     AS \$f\$WITH d AS (DELETE FROM public.rpct_notes n WHERE n.id = rpct_forget.id RETURNING 1)
            SELECT count(*) > 0 FROM d\$f\$;
   CREATE OR REPLACE FUNCTION public.rpct_whoami() RETURNS name LANGUAGE sql AS 'SELECT current_user';
   CREATE OR REPLACE FUNCTION public.rpct_fail(msg text) RETURNS void LANGUAGE plpgsql
     AS \$f\$BEGIN RAISE EXCEPTION '%', msg; END\$f\$;
   CREATE OR REPLACE FUNCTION public.rpct_none() RETURNS SETOF int LANGUAGE sql AS 'SELECT 1 WHERE false';
   CREATE OR REPLACE FUNCTION public.rpct__internal() RETURNS int LANGUAGE sql AS 'SELECT 1'" >/dev/null
KA=$(q "SELECT pg_restapi_create_key('rpctest-acme', 'rpc_acme')")
KG=$(q "SELECT pg_restapi_create_key('rpctest-globex', 'rpc_globex')")
KX=$(q "SELECT pg_restapi_create_key('rpctest-expired', 'rpc_acme', '-1 second')")
KR=$(q "SELECT pg_restapi_create_key('rpctest-revoked', 'rpc_acme')")
q "SELECT pg_restapi_revoke_key('rpctest-revoked')" >/dev/null
check "key format" 1 "$(echo "$KA" | grep -cE '^ak_[0-9a-f]{64}$')"
check "only the hash is stored" 0 "$(q "SELECT count(*) FROM pg_restapi_api_keys WHERE key_hash::text LIKE '%' || '$KA' || '%'")"
check "superuser keys refused" 1 "$(q "SELECT pg_restapi_create_key('rpctest-super', 'rpc_super')" 2>&1 | grep -c 'superuser')"

# ---- authentication
check "no credentials (default_role empty)" 403 "$(rpc '' rpct_greet '{}')"
check "unknown key" 401 "$(rpc ak_0000 rpct_greet '{}')"
check "expired key" 401 "$(rpc "$KX" rpct_greet '{}')"
check "revoked key" 401 "$(rpc "$KR" rpct_greet '{}')"
check "valid key" 200 "$(rpc "$KA" rpct_greet '{"name": "x"}')"
check "last_used_at recorded" 1 "$(q "SELECT count(*) FROM pg_restapi_api_keys WHERE name = 'rpctest-acme' AND last_used_at IS NOT NULL")"
check "the key acts as its role" '"rpc_acme"' "$(rpc "$KA" rpct_whoami '{}' >/dev/null; cat "$tmp/out")"

# ---- discovery
code=$(curl -s -o "$tmp/out" -w '%{http_code}' -H "Authorization: Bearer $KA" "$BASE/rpc")
check "GET /rpc" 200 "$code"
check "lists rpct_rows" 1 "$(js "sum(1 for f in d if f['name']=='rpct_rows')")"
check "hides internal functions" 0 "$(js "sum(1 for f in d if '__' in f['name'] or f['name'].startswith('_'))")"
check "required args flagged" "True True" "$(js "' '.join(str(a['required']) for f in d if f['name']=='rpct_add' for a in f['args'])")"
check "defaulted args not required" "False" "$(js "[a['required'] for f in d if f['name']=='rpct_rows' for a in f['args']][0]")"
check "POST /rpc refused" 405 "$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $KA" "$BASE/rpc")"

# ---- calls
check "scalar text" 200 "$(rpc "$KA" rpct_greet '{"name": "Ann"}')"
check "scalar body is a JSON string" "hello Ann" "$(js "d")"
check "default argument" "hello world" "$(rpc "$KA" rpct_greet '{}' >/dev/null; js "d")"
check "integers" "5" "$(rpc "$KA" rpct_add '{"a": 2, "b": 3}' >/dev/null; cat "$tmp/out")"
check "set-returning: rows are objects" "3 row 3" "$(rpc "$KA" rpct_rows '{}' >/dev/null; js "str(len(d)) + ' ' + d[2]['label']")"
check "array and jsonb arguments" 200 "$(rpc "$KA" rpct_note '{"body": "Ann prefers jasmine tea", "tags": ["tea", "ann"], "meta": {"src": "rpc"}}')"
NID=$(cat "$tmp/out")
check "returns the id" 1 "$(echo "$NID" | grep -cE '^[0-9]+$')"
check "array stored" '{tea,ann}' "$(q "SELECT tags FROM public.rpct_notes WHERE id = $NID")"
check "jsonb stored" 'rpc' "$(q "SELECT meta->>'src' FROM public.rpct_notes WHERE id = $NID")"
check "row owned by the key's role" "rpc_acme" "$(q "SELECT owner FROM public.rpct_notes WHERE id = $NID")"
check "set-returning with no rows" "[]" "$(rpc "$KA" rpct_none '{}' >/dev/null; cat "$tmp/out")"
check "rows of a table type" 200 "$(rpc "$KA" rpct_my_notes '{}')"

# ---- isolation between keys (row-level security on the key's role)
check "globex sees none of acme's rows" 0 "$(rpc "$KG" rpct_my_notes '{}' >/dev/null; js "len(d)")"
check "globex cannot delete acme's row" "false" "$(rpc "$KG" rpct_forget "{\"id\": $NID}" >/dev/null; cat "$tmp/out")"
check "acme sees its row" 1 "$(rpc "$KA" rpct_my_notes '{}' >/dev/null; js "len(d)")"

# ---- errors
check "unknown function" 404 "$(rpc "$KA" no_such_function '{}')"
check "internal function hidden" 404 "$(rpc "$KA" rpct__internal '{}')"
check "unknown argument" 400 "$(rpc "$KA" rpct_rows '{"bogus": 1}')"
check "missing required argument" 400 "$(rpc "$KA" rpct_add '{"a": 1}')"
check "body must be an object" 400 "$(rpc "$KA" rpct_rows '[1, 2]')"
check "invalid JSON" 400 "$(rpc "$KA" rpct_rows '{nope')"
check "bad value type" 400 "$(rpc "$KA" rpct_rows '{"k": "many"}')"
check "function's own error" 400 "$(rpc "$KA" rpct_fail '{"msg": "nope"}')"
check "error message passed through" "nope" "$(js "d['error']")"
check "error carries SQLSTATE" "P0001" "$(js "d['sqlstate']")"
check "invalid function name" 400 "$(rpc "$KA" 'x;drop' '{}')"
check "GET on a function" 405 "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $KA" "$BASE/rpc/rpct_rows")"
check "function not in rpc_schemas" 404 "$(rpc "$KA" pg_reload_conf '{}')"
q "REVOKE EXECUTE ON FUNCTION public.rpct_greet(text) FROM PUBLIC" >/dev/null
check "no EXECUTE privilege -> not found" 404 "$(rpc "$KA" rpct_greet '{"name": "x"}')"
q "GRANT EXECUTE ON FUNCTION public.rpct_greet(text) TO PUBLIC" >/dev/null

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
   DROP TABLE public.rpct_notes CASCADE;
   DROP FUNCTION public.rpct_greet(text), public.rpct_add(int, int), public.rpct_rows(int),
                 public.rpct_note(text, text[], jsonb), public.rpct_forget(bigint), public.rpct_whoami(),
                 public.rpct_fail(text), public.rpct_none(), public.rpct__internal()" >/dev/null 2>&1

[ $fail = 0 ] && echo "# all tests passed" || echo "# SOME TESTS FAILED"
exit $fail
