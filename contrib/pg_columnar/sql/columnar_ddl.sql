--
-- pg_columnar: access method conversion, partitions, COPY, misc DDL
--
SET max_parallel_workers_per_gather = 0;

-- heap -> columnar -> heap
CREATE TABLE conv (id int PRIMARY KEY, t text);
INSERT INTO conv SELECT g, 'v' || g FROM generate_series(1, 5000) g;
ALTER TABLE conv SET ACCESS METHOD columnar;
SELECT amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam WHERE c.oid = 'conv'::regclass;
SELECT count(*), sum(id) FROM conv;
SET enable_seqscan = off;
SET pg_columnar.enable_custom_scan = off;
SELECT * FROM conv WHERE id = 4321;
RESET enable_seqscan;
RESET pg_columnar.enable_custom_scan;
DELETE FROM conv WHERE id % 2 = 0;
ALTER TABLE conv SET ACCESS METHOD heap;
SELECT amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam WHERE c.oid = 'conv'::regclass;
SELECT count(*), sum(id) FROM conv;
INSERT INTO conv VALUES (1, 'dup');
SELECT count(*) FROM aloha_columnar.stripe;

-- CREATE TABLE AS, materialized views
CREATE TABLE ctas USING columnar AS SELECT g AS x FROM generate_series(1, 100) g;
SELECT count(*), sum(x) FROM ctas;
CREATE MATERIALIZED VIEW mv USING columnar AS SELECT x, x * 2 AS y FROM ctas;
SELECT sum(y) FROM mv;
INSERT INTO ctas VALUES (1000);
REFRESH MATERIALIZED VIEW mv;
SELECT sum(y) FROM mv;

-- temporary and unlogged tables
CREATE TEMP TABLE tmp (a int) USING columnar;
INSERT INTO tmp SELECT generate_series(1, 1000);
DELETE FROM tmp WHERE a > 10;
SELECT count(*), sum(a) FROM tmp;
CREATE UNLOGGED TABLE unl (a int) USING columnar;
INSERT INTO unl SELECT generate_series(1, 1000);
SELECT count(*) FROM unl;
ALTER TABLE unl SET LOGGED;
SELECT count(*) FROM unl;

-- partitions
CREATE TABLE parted (ts date, v int) PARTITION BY RANGE (ts);
CREATE TABLE parted_2023 PARTITION OF parted
  FOR VALUES FROM ('2023-01-01') TO ('2024-01-01') USING columnar;
CREATE TABLE parted_2024 PARTITION OF parted
  FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
INSERT INTO parted SELECT '2023-06-01'::date + g, g FROM generate_series(0, 300) g;
SELECT tableoid::regclass, count(*), sum(v) FROM parted GROUP BY 1 ORDER BY 1;
EXPLAIN (COSTS OFF) SELECT count(*) FROM parted WHERE v > 250;
-- moving rows between partitions
UPDATE parted SET ts = ts + 200 WHERE v BETWEEN 100 AND 110;
SELECT tableoid::regclass, count(*), sum(v) FROM parted GROUP BY 1 ORDER BY 1;
ALTER TABLE parted_2024 SET ACCESS METHOD columnar;
SELECT tableoid::regclass, count(*), sum(v) FROM parted GROUP BY 1 ORDER BY 1;
-- default access method for new partitions
CREATE TABLE parted2 (id int, v text) PARTITION BY HASH (id) USING columnar;
CREATE TABLE parted2_0 PARTITION OF parted2 FOR VALUES WITH (MODULUS 2, REMAINDER 0);
CREATE TABLE parted2_1 PARTITION OF parted2 FOR VALUES WITH (MODULUS 2, REMAINDER 1);
INSERT INTO parted2 SELECT g, 'x' FROM generate_series(1, 1000) g;
SELECT c.relname, am.amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam
WHERE c.relname LIKE 'parted2_%' ORDER BY 1;
SELECT count(*) FROM parted2;
-- detach / drop a partition
ALTER TABLE parted DETACH PARTITION parted_2023;
SELECT count(*) FROM parted_2023;
DROP TABLE parted_2023;
-- inheritance
CREATE TABLE inh_parent (a int);
CREATE TABLE inh_child () INHERITS (inh_parent) USING columnar;
INSERT INTO inh_parent VALUES (1);
INSERT INTO inh_child VALUES (2), (3);
SELECT a FROM inh_parent ORDER BY a;

-- COPY
CREATE TABLE cp (id int, t text, n numeric) USING columnar;
COPY cp FROM stdin;
1	one	1.5
2	two	\N
3	\N	3.25
\.
SELECT * FROM cp ORDER BY id;
COPY cp TO stdout WITH (FORMAT csv);
CREATE TABLE cp_src AS SELECT g AS id, 'r' || g AS t, g / 4.0 AS n FROM generate_series(4, 30000) g;
COPY cp_src TO '/dev/null';
INSERT INTO cp SELECT * FROM cp_src;
SELECT count(*), sum(id), sum(n) FROM cp;
\copy (SELECT * FROM cp_src WHERE id < 10) TO stdout

-- largest allowed chunk group
SELECT pg_columnar_set_options('cp', chunk_group_row_limit => 50000);
SELECT * FROM pg_columnar_get_options('cp');

DROP TABLE conv, ctas, unl, parted, parted2, inh_parent, inh_child, cp, cp_src CASCADE;
DROP TABLE tmp;
SELECT (SELECT count(*) FROM aloha_columnar.stripe) AS stripes,
       (SELECT count(*) FROM aloha_columnar.options) AS options;

-- DROP EXTENSION refuses while columnar tables exist
CREATE TABLE last (a int) USING columnar;
DROP EXTENSION pg_columnar;
DROP TABLE last;

-- upgrade from 1.0
DROP EXTENSION pg_columnar;
CREATE EXTENSION pg_columnar VERSION '1.0';
CREATE TABLE old_format (a int) USING columnar;
\set VERBOSITY terse
ALTER EXTENSION pg_columnar UPDATE TO '2.0';
\set VERBOSITY default
DROP TABLE old_format;
ALTER EXTENSION pg_columnar UPDATE TO '2.0';
SELECT extversion FROM pg_extension WHERE extname = 'pg_columnar';
CREATE TABLE upgraded (a int) USING columnar;
INSERT INTO upgraded VALUES (1), (2);
SELECT * FROM upgraded;
DROP TABLE upgraded;
