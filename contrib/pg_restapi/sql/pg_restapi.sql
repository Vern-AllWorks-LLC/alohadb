-- pg_restapi: settings and the SQL entry point (the HTTP server itself is
-- exercised by test_otlp_http.sh against a server with pg_restapi preloaded)
CREATE EXTENSION pg_restapi;
SELECT * FROM pg_restapi_status();

CREATE TABLE restapi_items (id int PRIMARY KEY, label text);
INSERT INTO restapi_items VALUES (1, 'one'), (2, 'two');
SELECT pg_restapi_handle('GET', '/api/restapi_items/2');
SELECT pg_restapi_handle('GET', '/api/restapi_items/3');
SELECT pg_restapi_handle('GET', '/api/no_such_table');
SELECT pg_restapi_handle('GET', '/v1/traces');

DROP TABLE restapi_items;

-- pg_restapi_rpc(): the RPC API from SQL, as the current role
SELECT pg_restapi_rpc('rpc_add', '{}');            -- refused: rpc_schemas is empty
CREATE FUNCTION rpc_add(a int, b int DEFAULT 10) RETURNS int LANGUAGE sql AS 'SELECT a + b';
CREATE FUNCTION rpc_rows(n int) RETURNS TABLE (i int, label text) LANGUAGE sql
    AS 'SELECT g, ''row '' || g FROM generate_series(1, n) g';
CREATE FUNCTION rpc_tags(tags text[], meta jsonb) RETURNS jsonb LANGUAGE sql
    AS 'SELECT jsonb_build_object(''n'', cardinality(tags), ''first'', tags[1], ''meta'', meta)';
SET pg_restapi.rpc_schemas = 'public';
SELECT pg_restapi_rpc('rpc_add', '{"a": 1, "b": 2}');
SELECT pg_restapi_rpc('rpc_add', '{"a": 5}');       -- default for b
SELECT pg_restapi_rpc('rpc_rows', '{"n": 2}');      -- set-returning: array of rows
SELECT pg_restapi_rpc('rpc_tags', '{"tags": ["x", "y"], "meta": {"k": [1, 2]}}');
SELECT pg_restapi_rpc('rpc_add', '{"c": 1}');       -- unknown argument
SELECT pg_restapi_rpc('rpc_add', '[1]');            -- not an object
SELECT pg_restapi_rpc('nope', '{}');                -- unknown function
RESET pg_restapi.rpc_schemas;
DROP FUNCTION rpc_add(int, int), rpc_rows(int), rpc_tags(text[], jsonb);

-- JSON Web Tokens
SET pg_restapi.jwt_secret = 'short';
SELECT pg_restapi_jwt_sign('{"role": "authenticated"}');             -- secret too short
SET pg_restapi.jwt_secret = 'test-secret-0123456789-0123456789-abcdef';
SELECT pg_restapi_jwt_sign('{"role": "authenticated", "sub": "u1", "exp": 4102444800}') AS tok \gset
SELECT pg_restapi_jwt_verify(:'tok');
-- known vector: header {"alg":"HS256","typ":"JWT"}
SELECT split_part(:'tok', '.', 1) AS header;
SELECT pg_restapi_jwt_verify(:'tok' || 'x');                          -- bad signature
SELECT pg_restapi_jwt_verify(regexp_replace(:'tok', '^[^.]*', 'eyJhbGciOiJub25lIn0'));   -- alg none
SELECT pg_restapi_jwt_verify(pg_restapi_jwt_sign('{"role": "authenticated", "exp": 1000}'));   -- expired
SELECT pg_restapi_jwt_verify(pg_restapi_jwt_sign('{"role": "authenticated", "nbf": 4102444800}'));   -- not yet
SELECT pg_restapi_jwt_verify(pg_restapi_jwt_sign('{"sub": "u1"}'));   -- no role
SELECT pg_restapi_jwt_verify(pg_restapi_jwt_sign('{"role": "postgres"}'));   -- role not in jwt_roles
SELECT pg_restapi_jwt_verify(pg_restapi_jwt_sign('{"role": "anon"}', 'another-secret-0123456789-0123456789'));
SET pg_restapi.jwt_aud = 'myapp';
SELECT pg_restapi_jwt_verify(pg_restapi_jwt_sign('{"role": "anon", "aud": "other"}'));
SELECT pg_restapi_jwt_verify(pg_restapi_jwt_sign('{"role": "anon", "aud": ["x", "myapp"]}')) ->> 'role' AS aud_in_list;
RESET pg_restapi.jwt_aud;
SELECT pg_restapi_jwt_verify('not.a.jwt');
SELECT pg_restapi_jwt_verify('');
RESET pg_restapi.jwt_secret;
-- signing is not for PUBLIC
CREATE ROLE restapi_nobody;
SET ROLE restapi_nobody;
SELECT pg_restapi_jwt_sign('{"role": "service_role"}');
RESET ROLE;
DROP ROLE restapi_nobody;

DROP EXTENSION pg_restapi;
