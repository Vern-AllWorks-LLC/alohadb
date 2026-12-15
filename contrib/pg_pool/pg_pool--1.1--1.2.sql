/* contrib/pg_pool/pg_pool--1.1--1.2.sql */

\echo Use "ALTER EXTENSION pg_pool UPDATE TO '1.2'" to load this file. \quit

-- pool_status() gains the number of connected clients per pool
DROP FUNCTION pool_status();

CREATE FUNCTION pool_status()
RETURNS TABLE(
    pool_name text,
    active_connections int,
    idle_connections int,
    waiting_clients int,
    total_served bigint,
    pool_size int,
    client_connections int
)
LANGUAGE C
AS 'MODULE_PATHNAME', 'pool_status';

COMMENT ON FUNCTION pool_status() IS
'Connection pools (database/role): server connections in use and idle, waiting and connected clients, transactions served';

COMMENT ON FUNCTION pool_reset(text) IS
'Reset the served count of the named pool, or of all pools if NULL';

COMMENT ON FUNCTION pool_settings() IS
'Connection pooler settings and totals';
