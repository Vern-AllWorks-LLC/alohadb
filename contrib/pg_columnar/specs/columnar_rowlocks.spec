# Row-level locking on a columnar table.
#
# Locks, deletes and updates are per row (aloha_columnar.row_state), so
# operations on different rows never block each other, even inside one
# chunk group, and follow heap's conflict rules for the same row.

setup
{
	CREATE EXTENSION IF NOT EXISTS pg_columnar;
	CREATE TABLE rl (id int PRIMARY KEY, v int) USING columnar;
	SELECT pg_columnar_set_options('rl', chunk_group_row_limit => 100);
	INSERT INTO rl SELECT g, 0 FROM generate_series(1, 300) g;
	CREATE TABLE child (pid int REFERENCES rl (id), note text);
}

teardown
{
	DROP TABLE child, rl;
}

session s1
step s1b		{ BEGIN; }
step s1lock1	{ SELECT id FROM rl WHERE id = 1 FOR UPDATE; }
step s1share1	{ SELECT id FROM rl WHERE id = 1 FOR SHARE; }
step s1keyshare1 { SELECT id FROM rl WHERE id = 1 FOR KEY SHARE; }
step s1del1		{ DELETE FROM rl WHERE id = 1; }
step s1del150	{ DELETE FROM rl WHERE id = 150; }
step s1child	{ INSERT INTO child VALUES (1, 'ref'); }
step s1c		{ COMMIT; }

session s2
step s2b		{ BEGIN; }
step s2skip		{ SELECT id FROM rl ORDER BY id LIMIT 3 FOR UPDATE SKIP LOCKED; }
step s2nowait1	{ SELECT id FROM rl WHERE id = 1 FOR UPDATE NOWAIT; }
step s2nowait2	{ SELECT id FROM rl WHERE id = 2 FOR UPDATE NOWAIT; }
step s2share1	{ SELECT id FROM rl WHERE id = 1 FOR SHARE; }
step s2lock1	{ SELECT id FROM rl WHERE id = 1 FOR UPDATE; }
step s2keyshare1 { SELECT id FROM rl WHERE id = 1 FOR KEY SHARE; }
step s2del2		{ DELETE FROM rl WHERE id = 2; }
step s2del1		{ DELETE FROM rl WHERE id = 1; }
step s2del151	{ DELETE FROM rl WHERE id = 151; }
step s2upd3		{ UPDATE rl SET v = v + 1 WHERE id = 3; }
step s2c		{ COMMIT; }
step s2count	{ SELECT count(*), sum(v) FROM rl; }

# SKIP LOCKED skips only the locked row, not its chunk group
permutation s1b s1lock1 s2skip s1c
# NOWAIT fails on the locked row only
permutation s1b s1lock1 s2b s2nowait2 s2nowait1 s1c s2c
# shared locks are compatible; FOR UPDATE waits for FOR SHARE
permutation s1b s1share1 s2b s2share1 s2c s1c
permutation s1b s1share1 s2lock1 s1c
# FOR KEY SHARE vs FOR KEY SHARE and vs DELETE of the same row
permutation s1b s1keyshare1 s2keyshare1 s1c
permutation s1b s1keyshare1 s2del1 s1c s2count
# deleting / updating other rows of the locked row's chunk group
permutation s1b s1lock1 s2del2 s2upd3 s1c s2count
# deletes of distinct rows across chunk groups in opposite order: no wait,
# no deadlock (rows 1/2 are in chunk group 0, 150/151 in chunk group 1)
permutation s1b s2b s1del1 s2del151 s1del150 s2del2 s1c s2c s2count
# foreign key check (FOR KEY SHARE on the parent row) doesn't block
# deleting another parent row, but blocks deleting the referenced one
permutation s1b s1child s2del2 s2del1 s1c
