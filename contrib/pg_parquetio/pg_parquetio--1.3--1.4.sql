/* contrib/pg_parquetio/pg_parquetio--1.3--1.4.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_parquetio UPDATE TO '1.4'" to load this file. \quit

-- 1.4: typed Parquet reads.
--
--   * read_parquet_typed(location, options) RETURNS SETOF record: rows with
--     real column types, reading only the columns of the column definition
--     list.  read_parquet(file_path, options) RETURNS SETOF jsonb is kept.
--   * parquet_schema(location, options): columns and the types they read as.
--   * the "parquetio" foreign data wrapper: typed foreign tables over a file,
--     a directory, a glob, an S3 prefix or an HTTP(S) URL, with projection,
--     statistics / page index / partition pruning, parallel scans, ANALYZE
--     and IMPORT FOREIGN SCHEMA.
--   * write_parquet() gains page_rows and the gzip, zstd and lz4 codecs, and
--     writes page indexes.
--
-- Remote locations (https://, http://, s3://) must match a prefix in
-- pg_parquetio.allowed_urls; the functions additionally require
-- superuser or pg_read_server_files, and foreign tables follow the
-- file_fdw model (only such roles may set the filename option).

CREATE FUNCTION read_parquet_typed(
    location text,
    options  jsonb DEFAULT '{}'
)
RETURNS SETOF record
LANGUAGE C VOLATILE
AS 'MODULE_PATHNAME', 'read_parquet_typed';

CREATE FUNCTION parquet_schema(
    location text,
    options  jsonb DEFAULT '{}',
    OUT column_name text,
    OUT data_type text,
    OUT parquet_type text,
    OUT nullable boolean
)
RETURNS SETOF record
LANGUAGE C VOLATILE
AS 'MODULE_PATHNAME', 'parquet_schema';

COMMENT ON FUNCTION read_parquet_typed(text, jsonb) IS
    'Read Parquet files as typed rows; give the columns in a column definition list';
COMMENT ON FUNCTION parquet_schema(text, jsonb) IS
    'Columns of a Parquet file (or of the first file of a pattern) and their PostgreSQL types';

CREATE FUNCTION parquetio_fdw_handler()
RETURNS fdw_handler
LANGUAGE C STRICT
AS 'MODULE_PATHNAME', 'parquetio_fdw_handler';

CREATE FUNCTION parquetio_fdw_validator(text[], oid)
RETURNS void
LANGUAGE C STRICT
AS 'MODULE_PATHNAME', 'parquetio_fdw_validator';

CREATE FOREIGN DATA WRAPPER parquetio
  HANDLER parquetio_fdw_handler
  VALIDATOR parquetio_fdw_validator;

COMMENT ON FOREIGN DATA WRAPPER parquetio IS
    'Typed foreign tables over Parquet files (local, HTTP(S), S3)';

-- write_parquet: optional page size (rows per page)
DROP FUNCTION write_parquet(text, text, text, integer);
CREATE FUNCTION write_parquet(
    query          text,
    path           text,
    compression    text DEFAULT 'snappy',
    row_group_rows integer DEFAULT 131072,
    page_rows      integer DEFAULT 20000
)
RETURNS bigint
LANGUAGE C VOLATILE STRICT
AS 'MODULE_PATHNAME', 'write_parquet';

COMMENT ON FUNCTION write_parquet(text, text, text, integer, integer) IS
    'Run a query and write its result to a Parquet file (compression snappy, gzip, zstd, lz4 or none); returns rows written';
COMMENT ON FUNCTION read_parquet(text, jsonb) IS
    'Read a Parquet file and return rows as jsonb objects (see read_parquet_typed for typed rows)';
