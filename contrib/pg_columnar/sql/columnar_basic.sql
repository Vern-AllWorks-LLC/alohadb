--
-- pg_columnar: basics, MVCC, savepoints, many stripes, projection
--
CREATE EXTENSION pg_columnar;

SET pg_columnar.stripe_row_limit = 1000;
SET pg_columnar.chunk_group_row_limit = 100;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE t (a int, b text, c float8) USING columnar;
SELECT amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam
WHERE c.oid = 't'::regclass;

-- empty table
SELECT count(*) FROM t;
SELECT * FROM pg_columnar_info('t');

INSERT INTO t SELECT g, 'v' || g, g * 1.5 FROM generate_series(1, 2500) g;
SELECT count(*), sum(a), min(b), max(c) FROM t;
SELECT stripe_num, first_row_number, row_count, deleted_rows, chunk_group_count
FROM pg_columnar_stripes('t') ORDER BY stripe_num;

-- rows of an aborted transaction are invisible
BEGIN;
INSERT INTO t VALUES (-1, 'aborted', 0);
SELECT count(*) FROM t WHERE a = -1;
ROLLBACK;
SELECT count(*) FROM t WHERE a = -1;

-- read-your-own-writes and savepoints
BEGIN;
INSERT INTO t VALUES (-2, 'kept', 0);
SAVEPOINT s1;
INSERT INTO t VALUES (-3, 'rolled back', 0);
SELECT a, b FROM t WHERE a < 0 ORDER BY a;
ROLLBACK TO SAVEPOINT s1;
SELECT a, b FROM t WHERE a < 0 ORDER BY a;
SAVEPOINT s2;
INSERT INTO t VALUES (-4, 'released', 0);
RELEASE SAVEPOINT s2;
COMMIT;
SELECT a, b FROM t WHERE a < 0 ORDER BY a;

-- a subtransaction that reads the table flushes rows buffered by its
-- parent; they must survive when the subtransaction aborts
CREATE FUNCTION insert_and_count(fail bool) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
  BEGIN
    SELECT count(*) INTO n FROM t WHERE a < 0;
    IF fail THEN RAISE EXCEPTION 'boom'; END IF;
  EXCEPTION WHEN raise_exception THEN
    RETURN -n;
  END;
  RETURN n;
END $$;
BEGIN;
-- the second call's subtransaction flushes row -5 and then aborts
INSERT INTO t SELECT g, 'parent', insert_and_count(g = -6)
FROM generate_series(-5, -6, -1) g;
SELECT a, b, c FROM t WHERE a < 0 ORDER BY a;
-- same, but the subtransaction commits
INSERT INTO t SELECT g, 'parent', insert_and_count(false)
FROM generate_series(-7, -8, -1) g;
SELECT a, b, c FROM t WHERE a < 0 ORDER BY a;
COMMIT;
SELECT a, b, c FROM t WHERE a < 0 ORDER BY a;
DELETE FROM t WHERE a < 0;

-- statement-level snapshot: INSERT ... SELECT from itself
INSERT INTO t SELECT a + 10000, b, c FROM t WHERE a <= 10;
SELECT count(*) FROM t;

-- cursors see a stable snapshot
BEGIN;
DECLARE cur CURSOR FOR SELECT a FROM t WHERE a > 10000 ORDER BY a;
FETCH 2 FROM cur;
INSERT INTO t VALUES (20000, 'late', 0);
FETCH ALL FROM cur;
COMMIT;
DELETE FROM t WHERE a > 10000;

-- many stripes (the 1.0 format was limited to ~200)
CREATE TABLE many (x int) USING columnar;
SELECT pg_columnar_set_options('many', stripe_row_limit => 100);
INSERT INTO many SELECT generate_series(1, 25000);
SELECT stripes, total_rows, live_rows FROM pg_columnar_info('many');
SELECT count(*), sum(x) FROM many;
SELECT count(*) FROM pg_columnar_stripes('many') WHERE row_count = 100;

-- projection: only referenced columns are decoded
EXPLAIN (VERBOSE, COSTS OFF) SELECT a FROM t WHERE c > 10;
EXPLAIN (VERBOSE, COSTS OFF) SELECT count(*) FROM t;
EXPLAIN (VERBOSE, COSTS OFF) SELECT t FROM t;
SELECT sum(a) FROM t WHERE c > 3000;

-- the custom scan can be disabled
SET pg_columnar.enable_custom_scan = off;
EXPLAIN (COSTS OFF) SELECT a FROM t WHERE c > 10;
SELECT sum(a) FROM t WHERE c > 3000;
RESET pg_columnar.enable_custom_scan;

-- TID access
SELECT ctid, a FROM t WHERE ctid = '(0,5)';
SELECT a FROM t WHERE ctid = (SELECT ctid FROM t WHERE a = 77);

-- TABLESAMPLE
SELECT count(*) BETWEEN 1 AND 2500 FROM t TABLESAMPLE SYSTEM (50) REPEATABLE (1);
SELECT count(*) FROM t TABLESAMPLE BERNOULLI (100);

-- introspection
SELECT relid, stripes, total_rows FROM pg_columnar_tables ORDER BY relid::text;
SELECT count(*) FROM pg_columnar_chunk_groups('t');
SELECT attr_num, minimum_value, maximum_value, value_count
FROM pg_columnar_chunks('t') WHERE stripe_num = 1 AND chunk_group_num = 0
ORDER BY attr_num;

-- not a columnar table
CREATE TABLE plain (a int);
SELECT * FROM pg_columnar_info('plain');

DROP TABLE t, many, plain;
DROP FUNCTION insert_and_count(bool);
