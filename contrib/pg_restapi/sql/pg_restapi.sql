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
DROP EXTENSION pg_restapi;
