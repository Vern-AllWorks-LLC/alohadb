-- pg_parquetio 1.4: the parquetio foreign data wrapper -- typed foreign
-- tables, projection and condition pushdown (row group statistics, page
-- indexes, hive partitions), EXPLAIN, estimates, parallel scans, ANALYZE,
-- IMPORT FOREIGN SCHEMA, options and privileges.

CREATE EXTENSION IF NOT EXISTS pg_parquetio;
\getenv abs_srcdir PG_ABS_SRCDIR
\set d :abs_srcdir '/data'
\set f_enc :abs_srcdir '/data/encodings_zstd.parquet'
\set f_unknown :abs_srcdir '/data/unknown_order.parquet'
\set f_hive_glob :abs_srcdir '/data/hive/*/region=eu/*.parquet'
\set f_mismatch :abs_srcdir '/data/mismatch'
\set f_part :abs_srcdir '/data/hive/year=2023/region=eu/part-0.parquet'
SELECT set_config('pg_parquetio.allowed_paths', :'d' || ', /tmp', false) IS NOT NULL AS ok;
SET timezone = 'UTC';
SET extra_float_digits = 0;

CREATE SERVER pq_srv FOREIGN DATA WRAPPER parquetio;

-- EXPLAIN ANALYZE without the parts that vary between runs
CREATE FUNCTION pq_explain(q text) RETURNS SETOF text LANGUAGE plpgsql AS $$
DECLARE l text;
BEGIN
  FOR l IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF) ' || q LOOP
    IF l ~ 'Parquet Location' THEN CONTINUE; END IF;
    RETURN NEXT regexp_replace(l, 'Memory Usage: \S+', 'Memory Usage: N');
  END LOOP;
END $$;

-- the first estimated row count of a plan
CREATE FUNCTION pq_rows(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE l text;
BEGIN
  FOR l IN EXECUTE 'EXPLAIN ' || q LOOP
    RETURN substring(l from 'rows=(\d+)');
  END LOOP;
END $$;
-- error messages with the test data directory shown as <data>
CREATE FUNCTION pq_err(q text, d text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE q;
  RETURN 'no error';
EXCEPTION WHEN others THEN
  RETURN replace(SQLERRM, d, '<data>');
END $$;

-- -----------------------------------------------------------------------
-- IMPORT FOREIGN SCHEMA: one table per file / directory, or one named table
-- -----------------------------------------------------------------------
CREATE SCHEMA pqi;
IMPORT FOREIGN SCHEMA ignored LIMIT TO (logical, nested_snappy, stats, hive)
  FROM SERVER pq_srv INTO pqi OPTIONS (filename :'d');
SELECT c.relname, replace(array_to_string(ft.ftoptions, ', '), :'d', '<data>') AS options,
       string_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attnum) AS columns
FROM pg_foreign_table ft JOIN pg_class c ON c.oid = ft.ftrelid
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0
WHERE c.relnamespace = 'pqi'::regnamespace GROUP BY 1, 2 ORDER BY 1;
IMPORT FOREIGN SCHEMA ignored FROM SERVER pq_srv INTO public
  OPTIONS (filename :'f_enc', table_name 'enc');
SELECT count(*) FROM enc;
IMPORT FOREIGN SCHEMA ignored FROM SERVER pq_srv INTO public OPTIONS (bad 'x');

-- -----------------------------------------------------------------------
-- Statistics edge cases: results always equal those of a heap copy;
-- skipping happens only when the statistics prove no row can match.
--   dbl: NaN in row group 1 (not covered by min/max): > and >= never skip
--   s: truncated min/max (bounds, not values); ranges need the C collation
--   legacy_s: only deprecated min/max fields, in signed order: ignored
--   u: unsigned 32-bit values above 2^31
--   n: row group 3 is all NULL;  nostat: no statistics
-- -----------------------------------------------------------------------
CREATE TABLE stats_heap AS SELECT * FROM pqi.stats;
CREATE FUNCTION chk(q text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE a bigint; b bigint; l text; rg text;
BEGIN
  EXECUTE 'SELECT count(*) FROM pqi.stats WHERE ' || q INTO a;
  EXECUTE 'SELECT count(*) FROM stats_heap WHERE ' || q INTO b;
  FOR l IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF) SELECT * FROM pqi.stats WHERE ' || q LOOP
    IF l ~ 'Row Groups' THEN rg := substring(l from 'Row Groups: (.*)'); END IF;
  END LOOP;
  RETURN format('%s: %s rows, %s | %s', q, a, CASE WHEN a = b THEN 'ok' ELSE 'WRONG (heap: ' || b || ')' END, rg);
END $$;
SELECT chk(q) FROM unnest(ARRAY[
  'dbl > 15', 'dbl >= 15', 'dbl < 5', 'dbl = 15', 'dbl = ''NaN''', 'dbl IN (5, 33)',
  's = ''banana3''', 's < ''apricot'' COLLATE "C"', 's BETWEEN ''apa'' AND ''apz'' COLLATE "C"',
  's >= ''cherry9'' COLLATE "C"', 's > ''b'' COLLATE "C"',
  'legacy_s = ''a3''', 'legacy_s = ''é13''', 'legacy_s < ''b'' COLLATE "C"',
  'u > 3000000000', 'u = 4000000025', 'u < 5',
  'n IS NULL', 'n IS NOT NULL', 'n = 35', 'n > 20', 'n IN (1, 2)',
  'nostat = 10', 'dec = 2.5', 'dec > 40', 'flag', 'NOT flag',
  'id = 5 AND dbl = 5', 'id = 5 OR id = 35', 'id < 0', 'id = NULL::int',
  'id::bigint = 5', 'id + 0 = 5'
]) q;
-- unknown column order: statistics are not used
CREATE FOREIGN TABLE unknown_order (id int) SERVER pq_srv
  OPTIONS (filename :'f_unknown');
SELECT * FROM unknown_order WHERE id = 3;
-- parameters are evaluated at execution
PREPARE p(int) AS SELECT count(*) FROM pqi.stats WHERE id > $1;
SELECT pq_explain('EXECUTE p(35)');
EXECUTE p(35);
EXECUTE p(-1);
DEALLOCATE p;
-- joins: runtime parameters from the outer side
SELECT s.id, s.u FROM (VALUES (2), (25)) v(x)
  JOIN LATERAL (SELECT * FROM pqi.stats WHERE id = v.x) s ON true ORDER BY 1;

-- -----------------------------------------------------------------------
-- Page index (written by write_parquet): pages are skipped inside row groups
-- -----------------------------------------------------------------------
SELECT write_parquet('SELECT g AS id, g % 7 AS k, ''r'' || g AS s FROM generate_series(1, 6000) g',
                     '/tmp/pg_parquetio_fdw_pages.parquet', 'snappy', 2000, 250);
CREATE FOREIGN TABLE pages (id int, k int, s text) SERVER pq_srv
  OPTIONS (filename '/tmp/pg_parquetio_fdw_pages.parquet');
SELECT pq_explain('SELECT * FROM pages WHERE id BETWEEN 2100 AND 2200');
SELECT count(*), min(id), max(id) FROM pages WHERE id BETWEEN 2100 AND 2200;
SELECT pq_explain('SELECT s FROM pages WHERE id IN (10, 4999)');
SELECT s FROM pages WHERE id IN (10, 4999) ORDER BY 1;
SET pg_parquetio.enable_page_index = off;
SELECT pq_explain('SELECT s FROM pages WHERE id IN (10, 4999)');
RESET pg_parquetio.enable_page_index;
SET pg_parquetio.enable_pushdown = off;
SELECT pq_explain('SELECT s FROM pages WHERE id IN (10, 4999)');
RESET pg_parquetio.enable_pushdown;
-- row counts come from the metadata alone; LIMIT stops reading early
SELECT pq_explain('SELECT count(*) FROM pages');
SELECT pq_explain('SELECT * FROM pages LIMIT 3');

-- -----------------------------------------------------------------------
-- Hive partitions: pruning by partition values (NULL for the default
-- partition), partition columns typed by IMPORT
-- -----------------------------------------------------------------------
SELECT year, region, count(*), sum(amount) FROM pqi.hive GROUP BY 1, 2 ORDER BY 1, 2;
SELECT pq_explain('SELECT sum(amount) FROM pqi.hive WHERE year = 2024');
SELECT pq_explain('SELECT count(*) FROM pqi.hive WHERE region IS NULL');
SELECT pq_explain('SELECT id FROM pqi.hive WHERE region = ''us'' AND id > 60');
SELECT sum(id) FROM pqi.hive WHERE region = 'us' AND id > 60;
CREATE FOREIGN TABLE hive_glob (id int, item text) SERVER pq_srv
  OPTIONS (filename :'f_hive_glob', hive_partitioning 'false');
SELECT count(*), min(item), max(item) FROM hive_glob;
CREATE FOREIGN TABLE mism (id int, x text) SERVER pq_srv OPTIONS (filename :'f_mismatch');
SELECT pq_err('SELECT * FROM mism', :'d');
CREATE FOREIGN TABLE mism_id (id int) SERVER pq_srv OPTIONS (filename :'f_mismatch');
SELECT * FROM mism_id ORDER BY id;

-- -----------------------------------------------------------------------
-- Columns: renamed with column_name, declared with other types, nested
-- -----------------------------------------------------------------------
CREATE FOREIGN TABLE renamed (key int OPTIONS (column_name 'id'), amount numeric,
                              label varchar(5) OPTIONS (column_name 'item'))
  SERVER pq_srv OPTIONS (filename :'f_part');
SELECT * FROM renamed WHERE key < 3 ORDER BY key;
SELECT pq_explain('SELECT key FROM renamed WHERE amount = 20');
SELECT id, ints, pts -> 0 -> 'tags' AS tags, m ->> 'k1' AS k1
FROM pqi.nested_snappy WHERE id IN (1, 4) ORDER BY id;
SELECT id, st FROM pqi.nested_snappy WHERE st IS NULL OR id = 4 ORDER BY id;
SELECT id, d, ts_ns_utc, u64 FROM pqi.logical WHERE u64 > 10 ORDER BY id;

-- -----------------------------------------------------------------------
-- Estimates from metadata, ANALYZE, parallel scans
-- -----------------------------------------------------------------------
SELECT write_parquet('SELECT g AS id, g % 100 AS k, md5(g::text) AS h FROM generate_series(1, 200000) g',
                     '/tmp/pg_parquetio_fdw_big.parquet', 'zstd', 20000);
CREATE FOREIGN TABLE big (id int, k int, h text) SERVER pq_srv
  OPTIONS (filename '/tmp/pg_parquetio_fdw_big.parquet');
EXPLAIN (COSTS OFF) SELECT * FROM big;
-- estimates: rows from the metadata, narrowed by skippable row groups
SELECT pq_rows('SELECT * FROM big') AS all_rows,
       pq_rows('SELECT * FROM big WHERE id > 190000') AS last_row_group,
       pq_rows('SELECT * FROM big WHERE id < 0') AS none;
ANALYZE big;
SELECT reltuples FROM pg_class WHERE relname = 'big';
SELECT attname, n_distinct FROM pg_stats WHERE tablename = 'big' AND attname = 'k';
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;
SET max_parallel_workers_per_gather = 2;
EXPLAIN (COSTS OFF) SELECT k, count(*) FROM big WHERE h > 'f' GROUP BY k;
SELECT count(*), sum(id), count(DISTINCT k) FROM big WHERE h > 'f';
RESET max_parallel_workers_per_gather;
SELECT count(*), sum(id), count(DISTINCT k) FROM big WHERE h > 'f';
RESET parallel_setup_cost;
RESET parallel_tuple_cost;
RESET min_parallel_table_scan_size;

-- -----------------------------------------------------------------------
-- Options and privileges
-- -----------------------------------------------------------------------
CREATE FOREIGN TABLE nofile (id int) SERVER pq_srv;
CREATE FOREIGN TABLE badopt (id int) SERVER pq_srv OPTIONS (filename '/tmp/x', bogus 'y');
CREATE FOREIGN TABLE badhive (id int) SERVER pq_srv OPTIONS (filename '/tmp/x', hive_partitioning 'perhaps');
CREATE SERVER pq_bad FOREIGN DATA WRAPPER parquetio OPTIONS (filename '/tmp/x');
CREATE SERVER pq_s3 FOREIGN DATA WRAPPER parquetio
  OPTIONS (region 'eu-west-1', endpoint 'http://127.0.0.1:9', url_style 'path');
CREATE USER MAPPING FOR CURRENT_USER SERVER pq_s3
  OPTIONS (access_key_id 'AKIDEXAMPLE', secret_access_key 'secret');
CREATE FOREIGN TABLE remote_t (id int) SERVER pq_s3 OPTIONS (filename 's3://bucket/t.parquet');
SELECT * FROM remote_t;
CREATE ROLE regress_pq_reader;
GRANT USAGE ON FOREIGN SERVER pq_srv TO regress_pq_reader;
GRANT SELECT ON pqi.hive TO regress_pq_reader;
GRANT USAGE, CREATE ON SCHEMA pqi TO regress_pq_reader;
GRANT USAGE ON FOREIGN DATA WRAPPER parquetio TO regress_pq_reader;
SET ROLE regress_pq_reader;
SELECT count(*) FROM pqi.hive;
-- naming files needs pg_read_server_files (as with file_fdw)
CREATE FOREIGN TABLE pqi.mine (id int) SERVER pq_srv OPTIONS (filename '/tmp/x.parquet');
-- endpoints are for superusers (no requests to arbitrary hosts)
CREATE SERVER pq_mine FOREIGN DATA WRAPPER parquetio OPTIONS (endpoint 'http://evil');
ALTER SERVER pq_s3 OPTIONS (SET endpoint 'http://evil');
SELECT * FROM read_parquet_typed('s3://bucket/t.parquet') AS t(id int);
RESET ROLE;

-- -----------------------------------------------------------------------
-- Cleanup
-- -----------------------------------------------------------------------
REVOKE ALL ON pqi.hive FROM regress_pq_reader;
REVOKE ALL ON SCHEMA pqi FROM regress_pq_reader;
REVOKE ALL ON FOREIGN DATA WRAPPER parquetio FROM regress_pq_reader;
REVOKE ALL ON FOREIGN SERVER pq_srv FROM regress_pq_reader;
DROP ROLE regress_pq_reader;
DROP TABLE stats_heap;
DROP SCHEMA pqi CASCADE;
DROP SERVER pq_srv CASCADE;
DROP USER MAPPING FOR CURRENT_USER SERVER pq_s3;
DROP SERVER pq_s3 CASCADE;
DROP FUNCTION chk(text);
DROP FUNCTION pq_explain(text);
DROP FUNCTION pq_rows(text);
DROP FUNCTION pq_err(text, text);
DROP EXTENSION pg_parquetio;
