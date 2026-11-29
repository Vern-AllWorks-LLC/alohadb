# VACUUM FULL and CLUSTER are MVCC-safe on columnar tables: a snapshot taken
# before the rewrite sees exactly the same rows afterwards, including rows
# deleted (and not seeing rows inserted) after the snapshot was taken, while
# rows dead to everybody are removed.

setup
{
	CREATE EXTENSION IF NOT EXISTS pg_columnar;
	CREATE TABLE rw (id int, v text) USING columnar;
	CREATE INDEX rw_id ON rw (id);
	INSERT INTO rw SELECT g, md5(g::text) FROM generate_series(1, 20000) g;
	DELETE FROM rw WHERE id > 1000;		-- dead to everybody
	CREATE TABLE rw_size (what text, bytes bigint, rows bigint);
}

teardown
{
	DROP TABLE rw, rw_size;
}

session s1
step s1rr		{ BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1; }
step s1sel		{ SELECT count(*), sum(id), md5(string_agg(v, ',' ORDER BY id)) FROM rw; }
step s1idx		{ SET enable_seqscan = off; SET pg_columnar.enable_custom_scan = off;
				  SELECT id, v FROM rw WHERE id IN (5, 500, 1500, 3000) ORDER BY id;
				  RESET enable_seqscan; RESET pg_columnar.enable_custom_scan; }
step s1c		{ COMMIT; }

session s2
step s2before	{ INSERT INTO rw_size SELECT 'before', pg_relation_size('rw'), total_rows FROM pg_columnar_info('rw'); }
step s2del		{ DELETE FROM rw WHERE id <= 10; }
step s2upd		{ UPDATE rw SET v = 'new' WHERE id = 500; }
step s2ins		{ INSERT INTO rw SELECT g, 'late' FROM generate_series(3000, 3009) g; }
step s2vf		{ VACUUM FULL rw; }
step s2cluster	{ CLUSTER rw USING rw_id; }
step s2vac		{ VACUUM rw; }
step s2after	{ INSERT INTO rw_size SELECT 'after', pg_relation_size('rw'), total_rows FROM pg_columnar_info('rw'); }
step s2sizes	{ SELECT a.bytes < b.bytes AS shrunk, a.rows < b.rows AS fewer_rows
				  FROM rw_size a, rw_size b WHERE a.what = 'after' AND b.what = 'before'; }
step s2sel		{ SELECT count(*), sum(id) FROM rw; }

# A snapshot taken before VACUUM FULL sees identical data afterwards: 1000
# rows, sum 500500, original values.  (s1 must not touch rw before the
# rewrite, or VACUUM FULL would wait for its lock, like with heap.)
permutation s2before s1rr s2del s2upd s2ins s2vf s1sel s1idx s2after s2sizes s2sel s1c s1sel
# the same for CLUSTER
permutation s1rr s2del s2upd s2ins s2cluster s1sel s1idx s1c s1sel
# plain VACUUM while the old snapshot is still open, and after it ended
permutation s1rr s2del s2upd s2vf s2vac s1sel s1c s2vac s1sel s2sel
