/* contrib/pg_tiering/pg_tiering--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_tiering UPDATE TO '1.1'" to load this file. \quit

-- Status is kept with the rules (it used to live in the worker's memory,
-- so sessions always saw it empty).
ALTER TABLE pg_tiering_rules
    ADD COLUMN last_check       timestamptz,
    ADD COLUMN partitions_moved bigint NOT NULL DEFAULT 0,
    ADD COLUMN last_error       text;

COMMENT ON COLUMN pg_tiering_rules.last_check IS
'When the rule was last evaluated (by the background worker or pg_tiering_check_now())';
COMMENT ON COLUMN pg_tiering_rules.partitions_moved IS
'Number of partitions this rule has moved';
COMMENT ON COLUMN pg_tiering_rules.last_error IS
'Error of the last evaluation, NULL if it succeeded';

DROP FUNCTION pg_tiering_status();
CREATE FUNCTION pg_tiering_status(
    OUT rule_id          int,
    OUT parent_table     text,
    OUT target_tablespace name,
    OUT enabled          boolean,
    OUT partitions_moved bigint,
    OUT last_check       timestamptz,
    OUT last_error       text
)
RETURNS SETOF record
LANGUAGE sql STABLE
AS $$
    SELECT id, parent_table::regclass::text, target_tablespace, enabled,
           partitions_moved, last_check, last_error
    FROM public.pg_tiering_rules ORDER BY id
$$;

COMMENT ON FUNCTION pg_tiering_status() IS
'Show each tiering rule with the partitions it has moved, the last check time and the last error';

-- Runs in the caller's transaction with the caller's privileges and returns
-- the number of partitions moved.
DROP FUNCTION pg_tiering_check_now();
CREATE FUNCTION pg_tiering_check_now()
RETURNS int
AS 'MODULE_PATHNAME', 'pg_tiering_check_now'
LANGUAGE C VOLATILE;

COMMENT ON FUNCTION pg_tiering_check_now() IS
'Evaluate all enabled tiering rules now and move qualifying partitions; returns the number moved';

REVOKE ALL ON FUNCTION pg_tiering_check_now() FROM PUBLIC;
