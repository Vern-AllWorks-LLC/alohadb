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

DROP EXTENSION pg_restapi;
