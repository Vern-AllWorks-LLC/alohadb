--
-- pg_columnar: chunk group skipping, compression, options
--
SET pg_columnar.chunk_group_row_limit = 1000;
SET pg_columnar.stripe_row_limit = 10000;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE s (id int, ts timestamptz, cat text, val numeric) USING columnar;
INSERT INTO s SELECT g, '2024-01-01 00:00:00+00'::timestamptz + g * interval '1 minute',
                     'c' || (g / 1000), g / 7.0
FROM generate_series(1, 20000) g;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE id > 18500;
SELECT count(*) FROM s WHERE id > 18500;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE id BETWEEN 5000 AND 5999;
SELECT count(*) FROM s WHERE id BETWEEN 5000 AND 5999;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE 7777 = id;

-- cross-type comparison and stable expressions
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE id < 1500::bigint;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE ts >= '2024-01-14'::date;
SELECT count(*) FROM s WHERE ts >= '2024-01-14'::date;

-- text and numeric
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE cat = 'c5';
SELECT count(*) FROM s WHERE cat = 'c5';
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE val > 2800;

-- a different collation can't use the min/max values
EXPLAIN (COSTS OFF) SELECT count(*) FROM s WHERE cat < 'c5' COLLATE "C";

-- quals that are not pushed down still work
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE id % 1000 = 0;

-- prepared statements with parameters
PREPARE q(int) AS SELECT count(*) FROM s WHERE id <= $1;
EXECUTE q(2500);
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF) EXECUTE q(2500);
DEALLOCATE q;

-- the inner side of a join
SELECT count(*) FROM generate_series(1, 3) x JOIN s ON s.id = x * 1000 + 1;

-- deleted chunk groups are not read either
DELETE FROM s WHERE id <= 2999;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE id < 4000;

-- filtering can be turned off
SET pg_columnar.enable_chunk_group_filtering = off;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT count(*) FROM s WHERE id > 18500;
RESET pg_columnar.enable_chunk_group_filtering;

-- compression methods
CREATE TABLE comp (id int, t text) USING columnar;
SELECT pg_columnar_set_options('comp', compression => 'none');
INSERT INTO comp SELECT g, repeat('abc', 20) FROM generate_series(1, 3000) g;
SELECT pg_columnar_set_options('comp', compression => 'pglz');
INSERT INTO comp SELECT g, repeat('abc', 20) FROM generate_series(3001, 6000) g;
SELECT pg_columnar_set_options('comp', compression => 'lz4');
INSERT INTO comp SELECT g, repeat('abc', 20) FROM generate_series(6001, 9000) g;
SELECT pg_columnar_set_options('comp', compression => 'zstd', compression_level => 19);
INSERT INTO comp SELECT g, repeat('abc', 20) FROM generate_series(9001, 12000) g;
SELECT * FROM pg_columnar_get_options('comp');
SELECT stripe_num, attr_num, compression, compression_level, stored_bytes < raw_bytes AS smaller
FROM pg_columnar_chunks('comp') WHERE chunk_group_num = 0 ORDER BY stripe_num, attr_num;
SELECT count(*), sum(id), count(DISTINCT t) FROM comp;
SELECT compression_ratio > 2 FROM pg_columnar_info('comp');

-- GUC defaults
SET pg_columnar.compression = 'lz4';
CREATE TABLE comp2 (id int) USING columnar;
INSERT INTO comp2 SELECT g % 10 FROM generate_series(1, 5000) g;
SELECT DISTINCT compression FROM pg_columnar_chunks('comp2');
SELECT * FROM pg_columnar_get_options('comp2');
SET pg_columnar.compression = 'bogus';
RESET pg_columnar.compression;

-- option validation and reset
SELECT pg_columnar_set_options('comp', compression => 'gzip');
SELECT pg_columnar_set_options('comp', compression_level => 0);
SELECT pg_columnar_set_options('comp', stripe_row_limit => 10);
SELECT pg_columnar_set_options('comp', chunk_group_row_limit => 1000000);
SELECT pg_columnar_reset_options('comp', compression => false);
SELECT * FROM pg_columnar_get_options('comp');
SELECT pg_columnar_reset_options('comp');
SELECT * FROM pg_columnar_get_options('comp');
SELECT count(*) FROM aloha_columnar.options WHERE relid = 'comp'::regclass;
SELECT pg_columnar_set_options('pg_class', compression => 'none');

-- min/max are only used for skipping with the type and collation they were
-- computed with: ALTER COLUMN TYPE doesn't rewrite the table for
-- binary-coercible type changes or collation-only changes
CREATE TABLE mm (c int4, t text COLLATE "und-x-icu") USING columnar;
INSERT INTO mm VALUES (-5, 'a'), (10, 'B'), (3, 'c');
SELECT pg_relation_filenode('mm') AS mm_node \gset
SELECT c, t FROM mm WHERE c = 10;
SELECT minimum_value, maximum_value FROM pg_columnar_chunks('mm') WHERE attr_num = 2;
ALTER TABLE mm ALTER COLUMN c TYPE oid;
ALTER TABLE mm ALTER COLUMN t TYPE text COLLATE "C";
SELECT pg_relation_filenode('mm') = :mm_node AS not_rewritten;
-- int4 -5 reinterpreted as oid is 4294967291: the old min/max must not be
-- used, or the chunk group would be skipped
SELECT c, t FROM mm WHERE c = 10;
SELECT c FROM mm WHERE c > 4000000000;
-- 'B' sorts before 'a' in "C" but after it in ICU order
SELECT t FROM mm WHERE t < 'a';
SELECT count(*) FROM pg_columnar_chunks('mm') WHERE minimum_value IS NOT NULL;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT * FROM mm WHERE c = 10;
-- newly written stripes get min/max for the new type again
INSERT INTO mm VALUES (20, 'd');
SELECT stripe_num, minimum_value, maximum_value FROM pg_columnar_chunks('mm')
WHERE attr_num = 1 ORDER BY stripe_num;
SELECT c, t FROM mm WHERE c = 20;
DROP TABLE mm;

DROP TABLE s, comp, comp2;
