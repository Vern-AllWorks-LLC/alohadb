# Update chains and unique checks on a columnar table.
#
# An UPDATE records the new row version in the old row's row_state record,
# so READ COMMITTED writers waiting for a concurrent updater follow the
# update chain and re-check the new version (EvalPlanQual), like heap; in
# REPEATABLE READ they get a serialization failure.

setup
{
	CREATE EXTENSION IF NOT EXISTS pg_columnar;
	CREATE TABLE uc (id int PRIMARY KEY, v int) USING columnar;
	INSERT INTO uc SELECT g, 0 FROM generate_series(1, 10) g;
	CREATE TABLE pt (k int, v int) PARTITION BY LIST (k);
	CREATE TABLE pt1 PARTITION OF pt FOR VALUES IN (1) USING columnar;
	CREATE TABLE pt2 PARTITION OF pt FOR VALUES IN (2) USING columnar;
	INSERT INTO pt VALUES (1, 1);
}

teardown
{
	DROP TABLE uc, pt;
}

session s1
step s1b		{ BEGIN; }
step s1upd		{ UPDATE uc SET v = v + 1 WHERE id = 1; }
step s1upd5		{ UPDATE uc SET v = 5 WHERE id = 1; }
step s1updid	{ UPDATE uc SET id = 100 WHERE id = 1; }
step s1del1		{ DELETE FROM uc WHERE id = 1; }
step s1del2		{ DELETE FROM uc WHERE id = 2; }
step s1upddel	{ UPDATE uc SET v = 7 WHERE id = 1; DELETE FROM uc WHERE id = 2; }
step s1move	{ UPDATE pt SET k = 2 WHERE v = 1; }
step s1c		{ COMMIT; }
step s1a		{ ROLLBACK; }

session s2
step s2rr		{ BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1; }
step s2upd		{ UPDATE uc SET v = v + 10 WHERE id = 1 RETURNING *; }
step s2delv0	{ DELETE FROM uc WHERE id = 1 AND v = 0 RETURNING *; }
step s2lock		{ SELECT * FROM uc WHERE id = 1 FOR UPDATE; }
step s2del2		{ DELETE FROM uc WHERE id = 2 RETURNING *; }
step s2ins2		{ INSERT INTO uc VALUES (2, 22); }
step s2ptupd	{ UPDATE pt SET v = v + 1 WHERE v = 1; }
step s2c		{ COMMIT; }
step s2sel		{ SELECT * FROM uc WHERE id IN (1, 2, 100) ORDER BY id; }

# READ COMMITTED UPDATE waits, then updates the new version
permutation s1b s1upd s2upd s1c s2sel
# the new version no longer matches: nothing deleted
permutation s1b s1upd5 s2delv0 s1c s2sel
# FOR UPDATE follows the chain and returns the latest version
permutation s1b s1upd5 s2lock s1c
# the key changed: the re-check on the new version fails
permutation s1b s1updid s2upd s1c s2sel
# REPEATABLE READ: serialization failure
permutation s2rr s1b s1upd s2upd s1c s2c s2sel
permutation s2rr s1b s1del1 s2upd s1c s2c s2sel
# after an UPDATE and a DELETE of another row of the same chunk group in
# one transaction, a waiting DELETE of the deleted row skips it (no
# serialization failure)
permutation s1b s1upddel s2del2 s1c s2sel
# a unique check waits for a deleter that deleted the conflicting row in a
# later statement of its transaction (not just for the first statement)
permutation s1b s1del1 s1del2 s2ins2 s1c s2sel
permutation s1b s1del1 s1del2 s2ins2 s1a s2sel
# a row moved to another partition by a concurrent UPDATE: error like heap
permutation s1b s1move s2ptupd s1c
