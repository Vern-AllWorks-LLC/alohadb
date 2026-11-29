--
-- pg_columnar: DELETE, UPDATE, indexes, constraints, VACUUM
--
SET pg_columnar.stripe_row_limit = 1000;
SET pg_columnar.chunk_group_row_limit = 100;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE d (id int, g int, t text) USING columnar;
INSERT INTO d SELECT g, g % 10, 'row ' || g FROM generate_series(1, 3000) g;

DELETE FROM d WHERE id <= 3 RETURNING *;
DELETE FROM d WHERE g = 0;
SELECT count(*), sum(id) FROM d;
UPDATE d SET t = 'updated', g = -g WHERE id BETWEEN 4 AND 6 RETURNING *;
SELECT id, g, t FROM d WHERE id < 12 ORDER BY id;
SELECT count(*), sum(id) FROM d;

-- deleted rows per stripe and chunk group
SELECT stripe_num, row_count, deleted_rows FROM pg_columnar_stripes('d') ORDER BY stripe_num;
SELECT stripes, total_rows, deleted_rows, live_rows FROM pg_columnar_info('d');
SELECT chunk_group_num, row_count, deleted_rows FROM pg_columnar_chunk_groups('d')
WHERE stripe_num = 1 ORDER BY chunk_group_num LIMIT 3;

-- delete and update inside a transaction; rollback restores the rows
BEGIN;
DELETE FROM d WHERE id BETWEEN 100 AND 199;
UPDATE d SET t = 'tx' WHERE id BETWEEN 200 AND 209;
SELECT count(*) FROM d WHERE id BETWEEN 100 AND 209;
SELECT count(*) FROM d WHERE t = 'tx';
ROLLBACK;
SELECT count(*) FROM d WHERE id BETWEEN 100 AND 209;
SELECT count(*) FROM d WHERE t = 'tx';

-- savepoint rollback of a delete
BEGIN;
DELETE FROM d WHERE id = 500;
SAVEPOINT a;
DELETE FROM d WHERE id = 501;
UPDATE d SET t = 'sp' WHERE id = 502;
ROLLBACK TO a;
SELECT id, t FROM d WHERE id BETWEEN 500 AND 502 ORDER BY id;
COMMIT;
SELECT id, t FROM d WHERE id BETWEEN 500 AND 502 ORDER BY id;

-- a row deleted twice in one statement (join duplicates)
DELETE FROM d USING (VALUES (700), (700)) v(x) WHERE d.id = v.x;
SELECT count(*) FROM d WHERE id = 700;

-- UPDATE of rows inserted in the same transaction
BEGIN;
INSERT INTO d VALUES (5000, 1, 'new');
UPDATE d SET t = 'newer' WHERE id = 5000;
UPDATE d SET t = 'newest' WHERE id = 5000;
SELECT * FROM d WHERE id = 5000;
COMMIT;
SELECT * FROM d WHERE id = 5000;

-- btree index
CREATE INDEX d_id ON d (id);
SET enable_seqscan = off;
SET pg_columnar.enable_custom_scan = off;
SET enable_bitmapscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM d WHERE id = 42;
SELECT * FROM d WHERE id = 42;
SELECT * FROM d WHERE id = 1;
SELECT id FROM d WHERE id BETWEEN 95 AND 105 ORDER BY id;
SELECT id FROM d WHERE id > 2995 ORDER BY id DESC;
-- bitmap scans
SET enable_indexscan = off;
SET enable_bitmapscan = on;
EXPLAIN (COSTS OFF) SELECT count(*) FROM d WHERE id < 50;
SELECT count(*) FROM d WHERE id < 50;
RESET enable_indexscan;
SET enable_bitmapscan = off;
-- the index is maintained by DML
DELETE FROM d WHERE id = 42;
SELECT * FROM d WHERE id = 42;
UPDATE d SET id = 42 WHERE id = 43;
SELECT * FROM d WHERE id IN (42, 43);

-- hash index
CREATE INDEX d_t ON d USING hash (t);
EXPLAIN (COSTS OFF) SELECT id FROM d WHERE t = 'row 1234';
SELECT id FROM d WHERE t = 'row 1234';
RESET enable_seqscan;
RESET pg_columnar.enable_custom_scan;
RESET enable_bitmapscan;

-- BRIN is not supported
CREATE INDEX ON d USING brin (id);

-- primary key and unique constraints
CREATE TABLE pk (id int PRIMARY KEY, u text UNIQUE, v int) USING columnar;
INSERT INTO pk VALUES (1, 'a', 1), (2, 'b', 2);
INSERT INTO pk VALUES (1, 'c', 3);
INSERT INTO pk VALUES (3, 'b', 3);
INSERT INTO pk VALUES (4, 'd', 4), (4, 'e', 5);
BEGIN;
INSERT INTO pk VALUES (5, 'e', 5);
INSERT INTO pk VALUES (5, 'f', 6);
ROLLBACK;
INSERT INTO pk VALUES (5, 'e', 5);
DELETE FROM pk WHERE id = 1;
INSERT INTO pk VALUES (1, 'a2', 1);
UPDATE pk SET id = 2 WHERE id = 1;
-- ON CONFLICT
INSERT INTO pk VALUES (2, 'b', 20) ON CONFLICT (id) DO UPDATE SET v = excluded.v;
INSERT INTO pk VALUES (6, 'x', 6) ON CONFLICT DO NOTHING;
INSERT INTO pk VALUES (6, 'y', 7) ON CONFLICT DO NOTHING;
INSERT INTO pk VALUES (7, 'z', 1), (7, 'z', 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v;
INSERT INTO pk VALUES (8, 'w', 1), (8, 'w', 2) ON CONFLICT DO NOTHING;
SELECT * FROM pk ORDER BY id;

-- foreign key referencing a columnar table
CREATE TABLE fk (pid int REFERENCES pk (id), note text);
INSERT INTO fk VALUES (2, 'ok');
INSERT INTO fk VALUES (99, 'missing');
DELETE FROM pk WHERE id = 2;
SELECT * FROM fk;

-- SELECT FOR UPDATE / SHARE
BEGIN;
SELECT id FROM pk WHERE id = 5 FOR UPDATE;
SELECT id FROM pk WHERE id = 6 FOR KEY SHARE;
COMMIT;

-- deferred unique constraint
CREATE TABLE du (id int UNIQUE DEFERRABLE INITIALLY DEFERRED) USING columnar;
BEGIN;
INSERT INTO du VALUES (1), (1);
DELETE FROM du WHERE ctid = (SELECT max(ctid) FROM du);
COMMIT;
BEGIN;
INSERT INTO du VALUES (1);
COMMIT;
SELECT * FROM du;

-- per-row state: deleted rows have row_state records until VACUUM folds
-- them into the chunk group bitmaps; the result is the same
SELECT count(*) AS rs_before FROM aloha_columnar.row_state \gset
SELECT stripes, total_rows, deleted_rows FROM pg_columnar_info('d');
SELECT count(*), sum(id) FROM d;

-- VACUUM: statistics, folding; VACUUM FULL compacts away deleted rows
VACUUM d;
SELECT count(*) < :rs_before AS folded FROM aloha_columnar.row_state;
SELECT stripes, total_rows, deleted_rows FROM pg_columnar_info('d');
SELECT count(*), sum(id) FROM d;
SELECT sum(deleted_rows) FROM pg_columnar_chunk_groups('d');
-- planner estimates come from metapage counters, not from stripe metadata
CREATE FUNCTION plan_rows(q text) RETURNS float8 LANGUAGE plpgsql AS $$
DECLARE j json;
BEGIN
  EXECUTE 'EXPLAIN (FORMAT JSON) ' || q INTO j;
  RETURN (j->0->'Plan'->>'Plan Rows')::float8;
END $$;
SELECT plan_rows('SELECT * FROM d') = (SELECT count(*) FROM d) AS estimate_after_vacuum;
CREATE TABLE est (x int) USING columnar;
SELECT plan_rows('SELECT * FROM est');
INSERT INTO est SELECT g FROM generate_series(1, 5000) g;
SELECT plan_rows('SELECT * FROM est');
DROP TABLE est;
DROP FUNCTION plan_rows(text);
SELECT relpages > 0, reltuples FROM pg_class WHERE relname = 'd';
ANALYZE d;
SELECT reltuples FROM pg_class WHERE relname = 'd';
SELECT attname, null_frac, n_distinct FROM pg_stats WHERE tablename = 'd' ORDER BY attname;
SELECT stripes, total_rows, deleted_rows FROM pg_columnar_info('d');
SELECT md5(string_agg(id || t, ',' ORDER BY id)) AS before FROM d \gset
VACUUM FULL d;
SELECT stripes, total_rows, deleted_rows FROM pg_columnar_info('d');
SELECT md5(string_agg(id || t, ',' ORDER BY id)) = :'before' AS same FROM d;
SET enable_seqscan = off;
SET pg_columnar.enable_custom_scan = off;
SELECT * FROM d WHERE id = 1001;
RESET enable_seqscan;
RESET pg_columnar.enable_custom_scan;

-- CLUSTER orders the rows by an index
CREATE TABLE cl (id int, v text) USING columnar;
SELECT pg_columnar_set_options('cl', chunk_group_row_limit => 100);
INSERT INTO cl SELECT (g * 7919) % 1000, 'v' FROM generate_series(1, 1000) g;
CREATE INDEX cl_id ON cl (id);
CLUSTER cl USING cl_id;
SELECT chunk_group_num, minimum_value, maximum_value
FROM pg_columnar_chunks('cl') WHERE attr_num = 1 ORDER BY chunk_group_num LIMIT 3;

-- plain VACUUM truncates space left behind by aborted inserts
CREATE TABLE ab (x int, y text) USING columnar;
INSERT INTO ab VALUES (1, 'keep');
BEGIN;
INSERT INTO ab SELECT g, md5(g::text) FROM generate_series(1, 20000) g;
ROLLBACK;
SELECT pg_relation_size('ab') > 8192 * 10 AS grew;
VACUUM ab;
SELECT pg_relation_size('ab') <= 8192 * 2 AS truncated;
SELECT * FROM ab;
INSERT INTO ab VALUES (2, 'after vacuum');
SELECT * FROM ab ORDER BY x;

-- metadata is removed together with the table
TRUNCATE d;
SELECT count(*) FROM d;
INSERT INTO d VALUES (1, 1, 'after truncate');
SELECT * FROM d;
BEGIN;
TRUNCATE d;
ROLLBACK;
SELECT * FROM d;
DROP TABLE d, fk, pk, du, cl, ab;
SELECT (SELECT count(*) FROM aloha_columnar.stripe) AS stripes,
       (SELECT count(*) FROM aloha_columnar.chunk_group) AS chunk_groups,
       (SELECT count(*) FROM aloha_columnar.chunk) AS chunks;
