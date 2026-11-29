/* contrib/pg_columnar/pg_columnar--1.0--2.0.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_columnar UPDATE TO '2.0'" to load this file. \quit

-- The 2.0 storage format is incompatible with 1.0.  Refuse to upgrade while
-- 1.0-format columnar tables exist.
DO $$
DECLARE
    n int;
BEGIN
    SELECT count(*) INTO n
    FROM pg_catalog.pg_class c JOIN pg_catalog.pg_am a ON a.oid = c.relam
    WHERE a.amname = 'columnar';
    IF n > 0 THEN
        RAISE EXCEPTION 'cannot upgrade pg_columnar: % table(s) still use the 1.0 columnar storage format', n
            USING HINT = 'Rewrite them with ALTER TABLE ... SET ACCESS METHOD heap using pg_columnar 1.0 first.';
    END IF;
END
$$;

DROP FUNCTION pg_columnar_info(regclass);

COMMENT ON ACCESS METHOD columnar IS
'Columnar storage: stripes of independently compressed column chunks';

--
-- Internal metadata.  Keyed by the storage id kept in each relation's
-- metapage.  Only the extension's C code writes these tables.
--
CREATE SCHEMA aloha_columnar;
REVOKE ALL ON SCHEMA aloha_columnar FROM PUBLIC;

CREATE SEQUENCE aloha_columnar.storage_id_seq NO CYCLE;

CREATE TABLE aloha_columnar.stripe (
    storage_id            int8 NOT NULL,
    stripe_num            int8 NOT NULL,
    first_row_number      int8 NOT NULL,
    row_count             int8 NOT NULL,
    file_offset           int8 NOT NULL,
    data_length           int8 NOT NULL,
    raw_data_length       int8 NOT NULL,
    column_count          int4 NOT NULL,
    chunk_group_row_limit int4 NOT NULL,
    chunk_group_count     int4 NOT NULL,
    -- original inserting transaction of the stripe's rows, kept by
    -- VACUUM FULL / CLUSTER while some snapshot may not see it yet;
    -- NULL: the transaction that inserted this metadata row (or frozen)
    insert_xid            xid,
    PRIMARY KEY (storage_id, stripe_num)
);
CREATE UNIQUE INDEX stripe_first_row_idx
    ON aloha_columnar.stripe (storage_id, first_row_number);

-- deleted_mask: rows whose deletion is visible to every snapshot (folded
-- by VACUUM from row_state) and rows dead from birth
CREATE TABLE aloha_columnar.chunk_group (
    storage_id      int8 NOT NULL,
    stripe_num      int8 NOT NULL,
    chunk_group_num int4 NOT NULL,
    row_count       int4 NOT NULL,
    deleted_mask    bytea NOT NULL,
    PRIMARY KEY (storage_id, stripe_num, chunk_group_num)
);
ALTER TABLE aloha_columnar.chunk_group ALTER COLUMN deleted_mask SET STORAGE PLAIN;

CREATE TABLE aloha_columnar.chunk (
    storage_id        int8 NOT NULL,
    stripe_num        int8 NOT NULL,
    attr_num          int4 NOT NULL,
    chunk_group_num   int4 NOT NULL,
    chunk_offset      int8 NOT NULL,
    exists_length     int4 NOT NULL,
    value_length      int4 NOT NULL,
    value_raw_length  int4 NOT NULL,
    compression       int4 NOT NULL,
    compression_level int4 NOT NULL,
    value_count       int4 NOT NULL,
    minimum_value     bytea,
    maximum_value     bytea,
    -- type and collation the min/max were computed with; they are ignored
    -- when the column's type or collation changes without a rewrite
    minmax_type       oid,
    minmax_collation  oid,
    PRIMARY KEY (storage_id, stripe_num, attr_num, chunk_group_num)
);

-- Per-row state of deleted, updated and locked rows (see
-- columnar_rowstate.c).  state: 0 = lock anchor (row live), 1 = deleted,
-- 2 = updated to next_row.  delete_xid: original deleting transaction kept
-- by VACUUM FULL / CLUSTER.  "state" is part of the unique key so that
-- turning an anchor into a tombstone takes an exclusive row lock.
CREATE TABLE aloha_columnar.row_state (
    storage_id int8 NOT NULL,
    row_number int8 NOT NULL,
    state      int2 NOT NULL,
    next_row   int8,
    delete_xid xid
);
CREATE UNIQUE INDEX row_state_key
    ON aloha_columnar.row_state (storage_id, row_number, state);

-- row-number ranges handed to writers that have not flushed yet
CREATE TABLE aloha_columnar.row_reservation (
    storage_id       int8 NOT NULL,
    first_row_number int8 NOT NULL,
    row_limit        int8 NOT NULL
);
CREATE INDEX row_reservation_idx
    ON aloha_columnar.row_reservation (storage_id, first_row_number);

CREATE TABLE aloha_columnar.options (
    relid                 regclass PRIMARY KEY,
    stripe_row_limit      int4,
    chunk_group_row_limit int4,
    compression           text,
    compression_level     int4
);
SELECT pg_catalog.pg_extension_config_dump('aloha_columnar.options', '');

--
-- Make sure the library (and its object-access hook, which removes the
-- metadata of dropped tables) is loaded before any DROP runs.
--
CREATE FUNCTION pg_columnar_ddl_start() RETURNS event_trigger
AS 'MODULE_PATHNAME', 'pg_columnar_ddl_start' LANGUAGE C;

CREATE EVENT TRIGGER pg_columnar_ddl_start ON ddl_command_start
    WHEN TAG IN ('DROP TABLE', 'DROP SCHEMA', 'DROP OWNED',
                 'DROP MATERIALIZED VIEW', 'DROP EXTENSION', 'DROP TYPE',
                 'DROP DOMAIN', 'DROP ACCESS METHOD')
    EXECUTE FUNCTION pg_columnar_ddl_start();

--
-- User-facing functions
--
CREATE FUNCTION pg_columnar_set_options(
    rel regclass,
    compression text DEFAULT NULL,
    compression_level int DEFAULT NULL,
    stripe_row_limit int DEFAULT NULL,
    chunk_group_row_limit int DEFAULT NULL)
RETURNS void
AS 'MODULE_PATHNAME', 'pg_columnar_set_options'
LANGUAGE C;

COMMENT ON FUNCTION pg_columnar_set_options(regclass, text, int, int, int) IS
'Set per-table columnar options; they apply to stripes written afterwards';

CREATE FUNCTION pg_columnar_reset_options(
    rel regclass,
    compression bool DEFAULT true,
    compression_level bool DEFAULT true,
    stripe_row_limit bool DEFAULT true,
    chunk_group_row_limit bool DEFAULT true)
RETURNS void
AS 'MODULE_PATHNAME', 'pg_columnar_reset_options'
LANGUAGE C;

COMMENT ON FUNCTION pg_columnar_reset_options(regclass, bool, bool, bool, bool) IS
'Reset per-table columnar options to the pg_columnar.* defaults';

CREATE FUNCTION pg_columnar_get_options(
    rel regclass,
    OUT compression text,
    OUT compression_level int,
    OUT stripe_row_limit int,
    OUT chunk_group_row_limit int)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_columnar_get_options'
LANGUAGE C STABLE STRICT;

COMMENT ON FUNCTION pg_columnar_get_options(regclass) IS
'Effective columnar options of a table (per-table settings or defaults)';

CREATE FUNCTION pg_columnar_info(
    rel regclass,
    OUT stripes int8,
    OUT chunk_groups int8,
    OUT total_rows int8,
    OUT deleted_rows int8,
    OUT live_rows int8,
    OUT data_bytes int8,
    OUT raw_bytes int8,
    OUT compression_ratio float8,
    OUT relation_bytes int8)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_columnar_info'
LANGUAGE C STABLE STRICT;

COMMENT ON FUNCTION pg_columnar_info(regclass) IS
'Summary of a columnar table: stripes, rows, deleted rows, compression';

CREATE FUNCTION pg_columnar_stripes(
    rel regclass,
    OUT stripe_num int8,
    OUT first_row_number int8,
    OUT row_count int8,
    OUT deleted_rows int8,
    OUT chunk_group_count int4,
    OUT chunk_group_row_limit int4,
    OUT column_count int4,
    OUT file_offset int8,
    OUT data_bytes int8,
    OUT raw_bytes int8,
    OUT compression_ratio float8)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_columnar_stripes'
LANGUAGE C STABLE STRICT;

COMMENT ON FUNCTION pg_columnar_stripes(regclass) IS
'Stripes of a columnar table visible to the current snapshot';

CREATE FUNCTION pg_columnar_chunk_groups(
    rel regclass,
    OUT stripe_num int8,
    OUT chunk_group_num int4,
    OUT row_count int4,
    OUT deleted_rows int4)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_columnar_chunk_groups'
LANGUAGE C STABLE STRICT;

COMMENT ON FUNCTION pg_columnar_chunk_groups(regclass) IS
'Chunk groups of a columnar table with their deleted-row counts';

CREATE FUNCTION pg_columnar_chunks(
    rel regclass,
    OUT stripe_num int8,
    OUT attr_num int4,
    OUT chunk_group_num int4,
    OUT value_count int4,
    OUT minimum_value text,
    OUT maximum_value text,
    OUT compression text,
    OUT compression_level int4,
    OUT stored_bytes int8,
    OUT raw_bytes int8)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_columnar_chunks'
LANGUAGE C STABLE STRICT;

COMMENT ON FUNCTION pg_columnar_chunks(regclass) IS
'Per-column chunks of a columnar table with min/max and compression';

CREATE VIEW pg_columnar_tables AS
SELECT c.oid::regclass AS relid, i.*
FROM pg_catalog.pg_class c
     JOIN pg_catalog.pg_am a ON a.oid = c.relam
     CROSS JOIN LATERAL pg_columnar_info(c.oid) i
WHERE a.amname = 'columnar' AND c.relkind IN ('r', 'm')
  AND pg_catalog.has_table_privilege(c.oid, 'SELECT');

COMMENT ON VIEW pg_columnar_tables IS
'All columnar tables the current user can read, with storage statistics';
GRANT SELECT ON pg_columnar_tables TO PUBLIC;
