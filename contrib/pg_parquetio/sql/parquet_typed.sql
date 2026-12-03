-- pg_parquetio 1.4: typed reads (read_parquet_typed, parquet_schema),
-- encodings, codecs, logical types and nested values.
--
-- data/*.parquet come from data/gen_testfiles.py (dictionary, RLE, DELTA_*,
-- BYTE_STREAM_SPLIT, data page v2, ZSTD/LZ4/Snappy/GZIP pages, logical and
-- nested types) and from write_parquet() (data/hive, data/mismatch).

CREATE EXTENSION pg_parquetio VERSION '1.3';
ALTER EXTENSION pg_parquetio UPDATE TO '1.4';
SELECT extversion FROM pg_extension WHERE extname = 'pg_parquetio';
SELECT proname, pg_get_function_arguments(oid) AS args,
       pg_get_function_result(oid) AS result
FROM pg_proc
WHERE proname IN ('read_parquet', 'read_parquet_typed', 'parquet_schema',
                  'write_parquet', 'parquetio_fdw_handler')
ORDER BY proname;
SELECT fdwname, fdwhandler::regproc, fdwvalidator::regproc
FROM pg_foreign_data_wrapper WHERE fdwname = 'parquetio';

\getenv abs_srcdir PG_ABS_SRCDIR
\set d :abs_srcdir '/data'
SELECT set_config('pg_parquetio.allowed_paths', :'d' || ', /tmp', false) IS NOT NULL AS ok;
SET timezone = 'UTC';
SET extra_float_digits = 0;

-- -----------------------------------------------------------------------
-- Encodings: dictionary (v1 and v2 pages), DELTA_BINARY_PACKED (int32 and
-- int64), DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT, RLE
-- booleans; one file with ZSTD pages, one with framed LZ4 pages.
-- -----------------------------------------------------------------------
\set enc_cols 'id int, i32_dict int, i64_delta bigint, i32_delta int, s_dict text, s_dlba text, s_dba text, f_bss real, d_bss float8, b_rle bool, i64_bss bigint'
SELECT * FROM parquet_schema(:'d' || '/encodings_zstd.parquet');
SELECT * FROM read_parquet_typed(:'d' || '/encodings_zstd.parquet') AS t(:enc_cols)
WHERE id IN (0, 1, 3, 11, 17, 63, 64, 149, 150, 299) ORDER BY id;
-- every value against the formula it was generated from
SELECT f, count(*) AS rows,
       count(*) FILTER (WHERE
         i32_dict IS DISTINCT FROM CASE WHEN id % 7 = 0 THEN NULL ELSE (id % 5) * 1000 END OR
         i64_delta <> CASE WHEN id % 11 <> 0 THEN id::bigint * id * 1000003 - 50000000
                           ELSE -4611686018427387904 + id END OR
         i32_delta <> (CASE WHEN id % 2 = 0 THEN 1 ELSE -1 END) * id * 100000 + 7 OR
         s_dict IS DISTINCT FROM CASE WHEN id % 9 = 0 THEN NULL
                     ELSE (ARRAY['alpha', 'beta', 'gamma', 'déjà vu'])[id % 4 + 1] END OR
         s_dlba <> repeat('v', id % 13) || id OR
         s_dba <> 'prefix/common/' || (id / 10) || '/' || id OR
         f_bss <> id / 4.0 OR
         d_bss IS DISTINCT FROM CASE WHEN id % 10 = 3 THEN NULL ELSE -id * 1.25 END OR
         b_rle IS DISTINCT FROM CASE WHEN id % 17 = 0 THEN NULL ELSE (id / 20) % 2 = 0 END OR
         i64_bss <> id * 3 - 100) AS bad
FROM (VALUES ('encodings_zstd.parquet'), ('encodings_lz4.parquet')) v(f),
     LATERAL read_parquet_typed(:'d' || '/' || f) AS t(:enc_cols)
GROUP BY f ORDER BY f;

-- -----------------------------------------------------------------------
-- Logical types (GZIP pages): DECIMAL on INT32 / INT64 / FIXED / BYTE_ARRAY,
-- DATE, TIME and TIMESTAMP in all units, legacy INT96 and converted types,
-- UUID, JSON, ENUM, FLOAT16, INTERVAL, unsigned and 8-bit integers.
-- -----------------------------------------------------------------------
SELECT column_name, data_type, parquet_type, nullable
FROM parquet_schema(:'d' || '/logical.parquet');
\x on
SELECT * FROM read_parquet_typed(:'d' || '/logical.parquet') AS t(
  id int, dec9_2 numeric(9,2), dec18_4 numeric(18,4), dec38_10 numeric(38,10),
  dec25_5 numeric(25,5), d date, tm_ms time, tm_us time, tm_ns time,
  ts_ms_utc timestamptz, ts_us_local timestamp, ts_ns_utc timestamptz,
  ts_legacy timestamptz, ts96 timestamp, u uuid, j jsonb, en text, h real,
  iv interval, u8 smallint, u16 int, u32 bigint, u64 numeric, i8 smallint,
  raw bytea, fixed bytea)
ORDER BY id;
\x off

-- -----------------------------------------------------------------------
-- Nested values: lists of scalars become arrays (3-level and legacy
-- 2-level), anything else jsonb (structs, lists of structs, maps, nested
-- lists).  Snappy pages and LZ4_RAW pages give the same result.
-- -----------------------------------------------------------------------
SELECT column_name, data_type, parquet_type FROM parquet_schema(:'d' || '/nested_snappy.parquet');
\set nested_cols 'id int, ints int[], legacy int[], st jsonb, pts jsonb, m jsonb, mat jsonb, strs text[]'
SELECT * FROM read_parquet_typed(:'d' || '/nested_snappy.parquet') AS t(:nested_cols)
WHERE id <= 6 ORDER BY id;
SELECT count(*) AS rows, sum(cardinality(ints)) AS ints, count(st) AS structs
FROM read_parquet_typed(:'d' || '/nested_lz4raw.parquet') AS t(:nested_cols);
SELECT count(*) AS differing
FROM read_parquet_typed(:'d' || '/nested_snappy.parquet') AS a(:nested_cols)
JOIN read_parquet_typed(:'d' || '/nested_lz4raw.parquet') AS b(:nested_cols) USING (id)
WHERE (a.*)::text <> (b.*)::text;

-- -----------------------------------------------------------------------
-- Projection and conversions: columns in any order, a subset, casts to the
-- declared types (also by name, case-insensitively)
-- -----------------------------------------------------------------------
SELECT * FROM read_parquet_typed(:'d' || '/encodings_zstd.parquet')
  AS t("S_DICT" text, id numeric, i64_bss text) WHERE id < 3 ORDER BY id;
SELECT count(*) FROM read_parquet_typed(:'d' || '/logical.parquet') AS t(id int);

-- -----------------------------------------------------------------------
-- write_parquet codecs round trip through the typed reader
-- -----------------------------------------------------------------------
CREATE TABLE pq_src AS
SELECT g AS id, 'v' || g AS s, g * 0.5 AS f, (g % 3 = 0) AS b,
       CASE WHEN g % 5 = 0 THEN NULL ELSE g END AS n
FROM generate_series(1, 2500) g;
SELECT c, write_parquet('SELECT * FROM pq_src ORDER BY id',
                        '/tmp/pg_parquetio_typed_' || c || '.parquet', c, 1000, 300)
FROM unnest(ARRAY['none', 'snappy', 'gzip', 'zstd', 'lz4']) c;
SELECT c, count(*) AS rows,
       count(*) FILTER (WHERE (t.*)::text <> (p.*)::text) AS differing
FROM unnest(ARRAY['none', 'snappy', 'gzip', 'zstd', 'lz4']) c,
     LATERAL read_parquet_typed('/tmp/pg_parquetio_typed_' || c || '.parquet')
       AS t(id int, s text, f numeric, b bool, n int)
     JOIN pq_src p USING (id)
GROUP BY c ORDER BY c;
SELECT write_parquet('SELECT 1', '/tmp/pg_parquetio_typed_bad.parquet', 'brotli');

-- the jsonb reader (read_parquet) keeps working, now with more codecs
SELECT r FROM read_parquet('/tmp/pg_parquetio_typed_zstd.parquet') r LIMIT 2;

-- -----------------------------------------------------------------------
-- Several files: globs and hive partitions
-- -----------------------------------------------------------------------
SELECT * FROM parquet_schema(:'d' || '/hive');
SELECT year, region, count(*), sum(amount)
FROM read_parquet_typed(:'d' || '/hive') AS t(id int, amount int, year int, region text)
GROUP BY 1, 2 ORDER BY 1, 2;
SELECT count(*), min(id), max(id)
FROM read_parquet_typed(:'d' || '/hive/year=2023/*/*.parquet',
                        '{"hive_partitioning": false}') AS t(id int);
SELECT count(*), min(id), max(id)
FROM read_parquet_typed(:'d' || '/hive/**/part-1.parquet') AS t(id int, region text);

-- -----------------------------------------------------------------------
-- Errors
-- -----------------------------------------------------------------------
-- (messages naming files show the test data directory as <data>)
CREATE FUNCTION pq_err(q text, d text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  EXECUTE q;
  RETURN 'no error';
EXCEPTION WHEN others THEN
  RETURN replace(SQLERRM, d, '<data>');
END $$;
SELECT pq_err(format('SELECT * FROM read_parquet_typed(%L) AS t(%s)', :'d' || f, c), :'d')
FROM (VALUES ('/missing.parquet', 'id int'),
             ('/nothing*.parquet', 'id int'),
             ('/gen_testfiles.py', 'id int'),
             ('/logical.parquet', 'nope int'),
             ('/logical.parquet', 'u int'),
             ('/mismatch', 'id int, x text')) v(f, c);
SELECT * FROM read_parquet_typed('/etc/passwd') AS t(id int);
SELECT * FROM read_parquet_typed('relative.parquet') AS t(id int);
SELECT * FROM read_parquet_typed('/tmp/any.parquet');
SELECT * FROM read_parquet_typed(:'d' || '/logical.parquet', '{"bogus": 1}') AS t(id int);
SELECT * FROM read_parquet_typed(:'d' || '/hive', '{"hive_partitioning": "maybe"}') AS t(id int);
-- remote locations are off until allowed_urls lists them
SELECT * FROM read_parquet_typed('https://example.com/x.parquet') AS t(id int);
SET pg_parquetio.allowed_urls = 'https://allowed.example/';
SELECT * FROM read_parquet_typed('https://other.example/x.parquet') AS t(id int);
RESET pg_parquetio.allowed_urls;

DROP TABLE pq_src;
DROP FUNCTION pq_err(text, text);
