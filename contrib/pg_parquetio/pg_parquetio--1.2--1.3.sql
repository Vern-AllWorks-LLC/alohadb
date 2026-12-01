/* contrib/pg_parquetio/pg_parquetio--1.2--1.3.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_parquetio UPDATE TO '1.3'" to load this file. \quit

-- 1.3: neutral function description (same text as a fresh install).
COMMENT ON FUNCTION write_arrow(text, text, integer) IS
    'Run a query and write its result to an Arrow IPC file (memory-mappable, readable without conversion); returns rows written';
