# Concurrent DELETE / UPDATE / unique inserts on a columnar table.
#
# Rows of one chunk group share a deleted-row mask, so writers touching the
# same chunk group serialize (the second waits for the first to finish).
# A row deleted concurrently is skipped like with heap; a row updated
# concurrently raises a serialization failure in READ COMMITTED, because a
# columnar update cannot be followed to the new row version.

setup
{
	CREATE EXTENSION IF NOT EXISTS pg_columnar;
	CREATE TABLE ct (id int PRIMARY KEY, v int) USING columnar;
	INSERT INTO ct SELECT g, 0 FROM generate_series(1, 10) g;
}

teardown
{
	DROP TABLE ct;
}

session s1
step s1b	{ BEGIN; }
step s1upd	{ UPDATE ct SET v = v + 1 WHERE id = 1; }
step s1upd2	{ UPDATE ct SET v = v + 10 WHERE id = 2; }
step s1del	{ DELETE FROM ct WHERE id = 1; }
step s1ins	{ INSERT INTO ct VALUES (100, 1); }
step s1c	{ COMMIT; }
step s1a	{ ROLLBACK; }

session s2
step s2b	{ BEGIN; }
step s2upd	{ UPDATE ct SET v = v + 1 WHERE id = 1; }
step s2upd3	{ UPDATE ct SET v = v + 100 WHERE id = 3; }
step s2del	{ DELETE FROM ct WHERE id = 1; }
step s2lock	{ SELECT id, v FROM ct WHERE id = 1 FOR UPDATE; }
step s2ins	{ INSERT INTO ct VALUES (100, 2); }
step s2sel	{ SELECT id, v FROM ct ORDER BY id; }
step s2c	{ COMMIT; }

# delete vs delete: the second delete finds the row gone
permutation s1b s1del s2del s1c s2sel
# delete vs update: the update finds the row gone
permutation s1b s1del s2upd s1c s2sel
# update vs update: no lost update, the second one fails
permutation s1b s1upd s2upd s1c s2sel
# update vs delete: the delete must not silently skip the new version
permutation s1b s1upd s2del s1c s2sel
# rollback of the first writer lets the second proceed
permutation s1b s1upd s2upd s1a s2sel
# different rows of the same chunk group: the second writer waits
permutation s1b s1upd2 s2upd3 s1c s2sel
# FOR UPDATE waits for a concurrent delete and then skips the row
permutation s1b s1del s2lock s1c
# concurrent unique inserts
permutation s1b s1ins s2ins s1c s2sel
permutation s1b s1ins s2ins s1a s2sel
# snapshot isolation of readers
permutation s2b s2sel s1del s2sel s2c s2sel
