--
-- pg_columnar: data types, NULLs, TOAST, schema changes
--
SET max_parallel_workers_per_gather = 0;

CREATE TABLE ty (
    i2 int2, i4 int4, i8 int8, f4 float4, f8 float8, n numeric, t text,
    b bytea, j jsonb, js json, ts timestamptz, tsn timestamp, d date,
    tm time, iv interval, u uuid, bo bool, ai int[], at text[], vc varchar(10),
    ch char(3), nm name, ip inet, pt point
) USING columnar;

INSERT INTO ty VALUES
 (1, 2, 3, 1.5, 2.25, 123.456, 'hello', '\xdeadbeef', '{"a": 1, "b": [1,2]}',
  '{"x": 1}', '2024-01-01 10:00:00+00', '2024-01-01 10:00:00', '2024-02-02',
  '12:34:56', '1 day 2 hours', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', true,
  '{1,2,3}', '{a,NULL,c}', 'vc', 'ab', 'aname', '192.168.0.1/24', '(1,2)'),
 (-32768, -2147483648, -9223372036854775808, 'NaN', '-Infinity', -0.0001,
  '', '\x', '[]', 'null', '-infinity', 'infinity', '4713-01-01 BC',
  '00:00', '-1 year', '00000000-0000-0000-0000-000000000000', false,
  '{}', '{}', '', '', '', '::1', '(0,0)'),
 (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);

SET timezone = 'UTC';
SELECT * FROM ty ORDER BY i4 NULLS LAST;

-- compare against a heap copy
CREATE TABLE ty_heap AS SELECT * FROM ty;
SELECT count(*) FROM (SELECT i2, i4, i8, f4, f8, n, t, b, j, ts, tsn, d, tm, iv,
                             u, bo, ai, at, vc, ch, nm, ip FROM ty
                      EXCEPT
                      SELECT i2, i4, i8, f4, f8, n, t, b, j, ts, tsn, d, tm, iv,
                             u, bo, ai, at, vc, ch, nm, ip FROM ty_heap) x;

-- large (TOAST-sized) values, inline-compressed and external
CREATE TABLE big (id int, t text, b bytea, j jsonb) USING columnar;
INSERT INTO big VALUES (1, repeat('x', 1000000), decode(repeat('ab', 300000), 'hex'), NULL);
INSERT INTO big SELECT 2, string_agg(md5(g::text), ''), NULL,
                       jsonb_build_object('k', string_agg(md5(g::text), ''))
FROM generate_series(1, 20000) g;
-- values that live in a heap table's TOAST relation
CREATE TABLE big_heap (id int, t text);
INSERT INTO big_heap SELECT 3, string_agg(md5((g * 7)::text), '') FROM generate_series(1, 10000) g;
INSERT INTO big SELECT id, t, NULL, NULL FROM big_heap;
SELECT id, length(t), md5(t), length(b), md5(b), length(j::text) FROM big ORDER BY id;
SELECT md5(t) = (SELECT md5(t) FROM big_heap) FROM big WHERE id = 3;
SELECT substr(t, 999990), substr(j->>'k', 1, 10) FROM big WHERE id IN (1, 2) ORDER BY id;

-- NULL patterns inside chunk groups
CREATE TABLE nulls (a int, b text) USING columnar;
SELECT pg_columnar_set_options('nulls', chunk_group_row_limit => 100);
INSERT INTO nulls SELECT CASE WHEN g % 3 = 0 THEN NULL ELSE g END,
                         CASE WHEN g % 5 = 0 THEN NULL ELSE 'v' || g END
FROM generate_series(1, 1000) g;
INSERT INTO nulls SELECT NULL, NULL FROM generate_series(1, 150);
SELECT count(*), count(a), count(b), sum(a), max(b) FROM nulls;
SELECT count(*) FROM nulls WHERE a IS NULL AND b IS NULL;
SELECT count(*) FROM nulls WHERE a > 900;

-- schema changes
ALTER TABLE ty ADD COLUMN extra int DEFAULT 42;
ALTER TABLE ty ADD COLUMN extra2 text;
INSERT INTO ty (i4, extra, extra2) VALUES (99, 7, 'new');
SELECT i4, extra, extra2 FROM ty ORDER BY i4 NULLS LAST;
ALTER TABLE ty DROP COLUMN i8;
SELECT i4, t, extra FROM ty WHERE i4 = 99 OR i4 = 2;
-- rewrites
ALTER TABLE ty ALTER COLUMN i4 TYPE bigint;
ALTER TABLE ty ALTER COLUMN t TYPE int USING length(t);
SELECT i4, t, extra FROM ty ORDER BY i4 NULLS LAST;
ALTER TABLE ty ADD COLUMN r float8 DEFAULT random();
SELECT count(*), count(r) FROM ty;

DROP TABLE ty, ty_heap, big, big_heap, nulls;
