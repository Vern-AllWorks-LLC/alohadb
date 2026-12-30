/*-------------------------------------------------------------------------
 *
 * columnar_rowstate.c
 *	  Row-level deletes, updates and locks for pg_columnar.
 *
 * Column chunks are immutable, so everything that happens to an individual
 * row after it was inserted is recorded in the heap table
 * aloha_columnar.row_state, which has at most a couple of small records per
 * row and only for rows that were ever deleted, updated or locked:
 *
 *	(storage_id, row_number, state = ANCHOR)
 *		A "lock anchor": the row is live and the record exists only so that
 *		row locks can be taken on it.  Anchors are inserted with a frozen
 *		xmin (HEAP_INSERT_FROZEN), so they are visible to everybody at once
 *		and outlive the inserting transaction; they mean nothing by
 *		themselves.  Row locks (FOR UPDATE / NO KEY UPDATE / SHARE / KEY
 *		SHARE, NOWAIT, SKIP LOCKED) are plain heap tuple locks on the anchor,
 *		so they get exactly heap's conflict rules, multixacts and waiting.
 *
 *	(storage_id, row_number, state = DELETED | UPDATED, next_row)
 *		A "tombstone": the transaction that inserted it (or, for records
 *		written by VACUUM FULL / CLUSTER, the transaction in delete_xid)
 *		deleted the row.  For UPDATED, next_row is the row number of the new
 *		row version, the analogue of heap's t_ctid.  A tombstone is either
 *		inserted directly (row never locked before) or created by
 *		heap_update() of the row's anchor, which waits for row lockers just
 *		like a heap UPDATE/DELETE would.  The unique index is on
 *		(storage_id, row_number, state), so such an update changes a "key"
 *		column and heap_update() takes LockTupleExclusive, which also
 *		conflicts with FOR KEY SHARE (foreign key checks).
 *
 * A row is deleted for a snapshot iff its chunk group's folded bitmap says
 * so or a tombstone of it is visible to the snapshot (with delete_xid, if
 * set, visible as well).  Readers load the tombstones of a stripe or chunk
 * group with one index range scan.
 *
 * Creating the first record of a row is serialized with a short heavyweight
 * lock on the row's TID in the user relation (never held while waiting for
 * anything else), so a row never gets two live records.
 *
 * Writers operate on the latest record:
 *	- committed tombstone: the row is gone (TM_Deleted) or was updated
 *	  (TM_Updated with the new row's TID, so READ COMMITTED can chase the
 *	  update chain and re-check with EvalPlanQual);
 *	- tombstone of an in-progress transaction: wait for it (or skip / fail
 *	  for SKIP LOCKED / NOWAIT) and look again;
 *	- own tombstone: TM_SelfModified;
 *	- anchor: heap_update() / heap_lock_tuple() it;
 *	- nothing: insert a tombstone (or an anchor, for locks).
 * Rows of different chunk groups or of the same chunk group never interact
 * unless they are the same row.
 *
 * VACUUM folds tombstones whose deleting transaction is visible to every
 * snapshot into the chunk groups' bitmaps and removes them, and removes
 * anchors nobody holds a lock on.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/columnar_rowstate.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/multixact.h"
#include "access/nbtree.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/index.h"
#include "executor/tuptable.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/procarray.h"
#include "utils/fmgroids.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"

#include "pg_columnar.h"

#define Natts_row_state					5
#define Anum_row_state_storage_id		1
#define Anum_row_state_row_number		2
#define Anum_row_state_state			3
#define Anum_row_state_next_row			4
#define Anum_row_state_delete_xid		5

/* ----------------------------------------------------------------
 * Cached access to row_state for writers
 *
 * Opening the relation, its index and an index scan for every modified row
 * would dominate the cost of a bulk DELETE, so they are kept open until the
 * end of the statement (ExecutorEnd), subtransaction abort or transaction
 * end.  Everything is owned by the top transaction's resource owner.
 * ----------------------------------------------------------------
 */
typedef struct RowStateAccess
{
	bool		open;
	Relation	rel;
	Relation	idx;
	IndexInfo  *ii;
	IndexScanDesc scan;			/* SnapshotAny, keys (storage_id, row_number) */
} RowStateAccess;

static RowStateAccess rsa;

static RowStateAccess *
rowstate_open(void)
{
	ResourceOwner save_owner;
	MemoryContext old;

	if (rsa.open)
		return &rsa;

	save_owner = CurrentResourceOwner;
	CurrentResourceOwner = TopTransactionResourceOwner;
	old = MemoryContextSwitchTo(TopTransactionContext);
	rsa.rel = table_open(columnar_rowstate_relid(), RowExclusiveLock);
	rsa.idx = index_open(columnar_rowstate_indexid(), RowExclusiveLock);
	rsa.ii = BuildIndexInfo(rsa.idx);
	rsa.scan = index_beginscan(rsa.rel, rsa.idx, SnapshotAny, NULL, 2, 0, SO_NONE);
	rsa.open = true;
	MemoryContextSwitchTo(old);
	CurrentResourceOwner = save_owner;
	return &rsa;
}

/*
 * Close the cached access.  With commit = false (transaction abort) the
 * resource owner machinery releases everything and we only forget it.
 */
void
columnar_rowstate_release(bool commit)
{
	ResourceOwner save_owner;

	if (!rsa.open)
		return;
	rsa.open = false;
	if (!commit)
		return;
	save_owner = CurrentResourceOwner;
	CurrentResourceOwner = TopTransactionResourceOwner;
	index_endscan(rsa.scan);
	index_close(rsa.idx, NoLock);
	table_close(rsa.rel, NoLock);
	CurrentResourceOwner = save_owner;
}

/* ----------------------------------------------------------------
 * Examining the records of one row
 * ----------------------------------------------------------------
 */
typedef struct RowLookup
{
	bool		has_anchor;		/* live (not superseded) anchor */
	ItemPointerData anchor_tid;
	bool		has_tomb;		/* tombstone of a non-aborted transaction */
	int16		state;
	uint64		next_row;
	TransactionId xid;			/* effective deleter */
	ColumnarXidStatus status;
	CommandId	cmin;			/* if status == CURRENT */
	bool		preserved;
	ItemPointerData tomb_tid;
} RowLookup;

static void
deform_row_state(HeapTuple tup, TupleDesc desc, int16 *state,
				 uint64 *next_row, TransactionId *delete_xid)
{
	Datum		values[Natts_row_state];
	bool		nulls[Natts_row_state];

	heap_deform_tuple(tup, desc, values, nulls);
	*state = DatumGetInt16(values[Anum_row_state_state - 1]);
	*next_row = nulls[Anum_row_state_next_row - 1] ? 0 :
		(uint64) DatumGetInt64(values[Anum_row_state_next_row - 1]);
	*delete_xid = nulls[Anum_row_state_delete_xid - 1] ? InvalidTransactionId :
		DatumGetTransactionId(values[Anum_row_state_delete_xid - 1]);
}

/* status of the inserting transaction of a tuple, using its hint bits */
static ColumnarXidStatus
xmin_status(HeapTupleHeader hdr)
{
	if (HeapTupleHeaderXminFrozen(hdr) || HeapTupleHeaderXminCommitted(hdr))
		return COLUMNAR_XID_COMMITTED;
	if (HeapTupleHeaderXminInvalid(hdr))
		return COLUMNAR_XID_ABORTED;
	return columnar_xid_status(HeapTupleHeaderGetRawXmin(hdr));
}

/* has the tuple been deleted or updated by a committed transaction? */
static bool
superseded_by_committed(HeapTupleHeader hdr)
{
	TransactionId xmax;

	if (hdr->t_infomask & HEAP_XMAX_INVALID)
		return false;
	if (HEAP_XMAX_IS_LOCKED_ONLY(hdr->t_infomask))
		return false;
	if (hdr->t_infomask & HEAP_XMAX_COMMITTED)
		return true;
	xmax = HeapTupleHeaderGetUpdateXid(hdr);
	return TransactionIdIsValid(xmax) &&
		columnar_xid_status(xmax) == COLUMNAR_XID_COMMITTED;
}

/*
 * Fold the record "tup" (buffer share-locked by caller) into *out.
 */
static void
analyze_record(HeapTuple tup, TupleDesc desc, RowLookup *out)
{
	HeapTupleHeader hdr = tup->t_data;
	int16		state;
	uint64		next_row;
	TransactionId delete_xid;

	deform_row_state(tup, desc, &state, &next_row, &delete_xid);

	if (state == COLUMNAR_ROW_ANCHOR)
	{
		/* anchors are inserted frozen; only updates and deletes kill them */
		if (!superseded_by_committed(hdr))
		{
			out->has_anchor = true;
			out->anchor_tid = tup->t_self;
		}
		return;
	}

	/*
	 * A tombstone.  Its deletion is real if its deleting transaction
	 * committed (or is ours or still running), whatever happened to the
	 * record afterwards: VACUUM deletes it only after folding it.
	 */
	{
		TransactionId xid;
		ColumnarXidStatus status;
		bool		preserved = TransactionIdIsValid(delete_xid);

		if (preserved)
		{
			xid = delete_xid;
			status = columnar_xid_status(xid);
		}
		else
		{
			xid = HeapTupleHeaderGetRawXmin(hdr);
			status = xmin_status(hdr);
		}
		if (status == COLUMNAR_XID_ABORTED)
			return;
		if (out->has_tomb && out->status == COLUMNAR_XID_COMMITTED)
			return;				/* can't happen; keep the committed one */
		out->has_tomb = true;
		out->state = state;
		out->next_row = next_row;
		out->xid = xid;
		out->status = status;
		out->preserved = preserved;
		out->tomb_tid = tup->t_self;
		out->cmin = (status == COLUMNAR_XID_CURRENT && !preserved) ?
			HeapTupleHeaderGetCmin(hdr) : FirstCommandId;
	}
}

static void
init_keys(ScanKey keys, uint64 storage_id, uint64 rownum)
{
	ScanKeyInit(&keys[0], 1, BTEqualStrategyNumber, F_INT8EQ,
				Int64GetDatum(storage_id));
	ScanKeyInit(&keys[1], 2, BTEqualStrategyNumber, F_INT8EQ,
				Int64GetDatum(rownum));
}

/*
 * Look at all records of a row (any visibility), using the cached scan.
 */
static void
lookup_cached(RowStateAccess *a, uint64 storage_id, uint64 rownum,
			  RowLookup *out)
{
	ScanKeyData keys[2];
	ItemPointer tid;
	ResourceOwner save_owner = CurrentResourceOwner;

	memset(out, 0, sizeof(RowLookup));
	init_keys(keys, storage_id, rownum);
	CurrentResourceOwner = TopTransactionResourceOwner;
	index_rescan(a->scan, keys, 2, NULL, 0);
	while ((tid = index_getnext_tid(a->scan, ForwardScanDirection)) != NULL)
	{
		HeapTupleData tup;
		Buffer		buf;

		tup.t_self = *tid;
		if (!heap_fetch(a->rel, SnapshotAny, &tup, &buf, true))
		{
			if (BufferIsValid(buf))
				ReleaseBuffer(buf);
			continue;
		}
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		analyze_record(&tup, RelationGetDescr(a->rel), out);
		UnlockReleaseBuffer(buf);
	}
	CurrentResourceOwner = save_owner;
}

/*
 * The same with a private scan (for readers; usable in parallel workers).
 */
static void
lookup_private(uint64 storage_id, uint64 rownum, RowLookup *out)
{
	Relation	rel = table_open(columnar_rowstate_relid(), AccessShareLock);
	SysScanDesc scan;
	ScanKeyData keys[2];
	HeapTuple	tup;

	memset(out, 0, sizeof(RowLookup));
	init_keys(keys, storage_id, rownum);
	scan = systable_beginscan(rel, columnar_rowstate_indexid(), true,
							  SnapshotAny, 2, keys);
	while ((tup = systable_getnext(scan)) != NULL)
	{
		Buffer		buf = ((BufferHeapTupleTableSlot *) scan->slot)->buffer;

		LockBuffer(buf, BUFFER_LOCK_SHARE);
		analyze_record(tup, RelationGetDescr(rel), out);
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
}

/* ----------------------------------------------------------------
 * Writing records
 * ----------------------------------------------------------------
 */
static HeapTuple
form_record(Relation rel, uint64 storage_id, uint64 rownum, int16 state,
			uint64 next_row, TransactionId delete_xid)
{
	Datum		values[Natts_row_state];
	bool		nulls[Natts_row_state] = {0};

	values[Anum_row_state_storage_id - 1] = Int64GetDatum(storage_id);
	values[Anum_row_state_row_number - 1] = Int64GetDatum(rownum);
	values[Anum_row_state_state - 1] = Int16GetDatum(state);
	if (state == COLUMNAR_ROW_UPDATED)
		values[Anum_row_state_next_row - 1] = Int64GetDatum(next_row);
	else
		nulls[Anum_row_state_next_row - 1] = true;
	if (TransactionIdIsValid(delete_xid))
		values[Anum_row_state_delete_xid - 1] = TransactionIdGetDatum(delete_xid);
	else
		nulls[Anum_row_state_delete_xid - 1] = true;
	return heap_form_tuple(RelationGetDescr(rel), values, nulls);
}

static void
index_record(RowStateAccess *a, HeapTuple tup, uint64 storage_id,
			 uint64 rownum, int16 state)
{
	Datum		ivalues[3];
	bool		inulls[3] = {0};

	ivalues[0] = Int64GetDatum(storage_id);
	ivalues[1] = Int64GetDatum(rownum);
	ivalues[2] = Int16GetDatum(state);

	/*
	 * No uniqueness check: record creation is serialized by the row lock in
	 * the user relation, and superseded / aborted records share the key.
	 */
	index_insert(a->idx, ivalues, inulls, &tup->t_self, a->rel,
				 UNIQUE_CHECK_NO, false, a->ii);
}

static void
insert_record(RowStateAccess *a, uint64 storage_id, uint64 rownum,
			  int16 state, uint64 next_row, TransactionId delete_xid,
			  CommandId cid, bool frozen)
{
	HeapTuple	tup = form_record(a->rel, storage_id, rownum, state, next_row,
								  delete_xid);

	heap_insert(a->rel, tup, cid, frozen ? HEAP_INSERT_FROZEN : 0, NULL);
	index_record(a, tup, storage_id, rownum, state);
	heap_freetuple(tup);
}

/*
 * Record written by VACUUM FULL / CLUSTER for a row whose deletion is not
 * yet visible to everybody.
 */
void
columnar_insert_rewritten_tombstone(uint64 storage_id, uint64 rownum,
									int16 state, uint64 next_row,
									TransactionId delete_xid)
{
	RowStateAccess *a = rowstate_open();

	insert_record(a, storage_id, rownum, state, next_row, delete_xid,
				  GetCurrentCommandId(true), false);
}

static void
fill_tmfd(TM_FailureData *tmfd, RowLookup *lk, uint64 rownum)
{
	if (lk->state == COLUMNAR_ROW_UPDATED && lk->next_row == 0)
		ItemPointerSetMovedPartitions(&tmfd->ctid);
	else if (lk->state == COLUMNAR_ROW_UPDATED)
		columnar_row_to_tid(lk->next_row, &tmfd->ctid);
	else
		columnar_row_to_tid(rownum, &tmfd->ctid);
	tmfd->xmax = lk->xid;
	tmfd->cmax = (lk->status == COLUMNAR_XID_CURRENT) ? lk->cmin :
		InvalidCommandId;
	tmfd->traversed = false;
}

static void
lock_not_available(Relation rel)
{
	ereport(ERROR,
			(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
			 errmsg("could not obtain lock on row in relation \"%s\"",
					RelationGetRelationName(rel))));
}

/*
 * Delete, update or lock row "rownum" of the user relation "rel".
 *
 * op = UPDATE records next_row as the row's new version (0: the row moved
 * to another partition, see ItemPointerSetMovedPartitions).  For DELETE and
 * UPDATE, wait_policy LockWaitBlock waits for concurrent writers and
 * anything else returns TM_BeingModified instead (table_tuple_delete with
 * wait = false).  For LOCK, mode and wait_policy are those of
 * table_tuple_lock(); with follow = true a row updated by an earlier command
 * of our own transaction reports TM_Updated so the caller can chase it.
 */
TM_Result
columnar_row_modify(Relation rel, uint64 storage_id, uint64 rownum,
					ColumnarRowOp op, uint64 next_row, CommandId cid,
					LockTupleMode mode, LockWaitPolicy wait_policy,
					bool follow, TM_FailureData *tmfd)
{
	RowStateAccess *a = rowstate_open();
	ItemPointerData rowtid;
	RowLookup	lk;
	int16		newstate = (op == COLUMNAR_OP_UPDATE) ? COLUMNAR_ROW_UPDATED :
		COLUMNAR_ROW_DELETED;

	columnar_row_to_tid(rownum, &rowtid);
	tmfd->traversed = false;

	for (;;)
	{
		CHECK_FOR_INTERRUPTS();

		lookup_cached(a, storage_id, rownum, &lk);

		if (lk.has_tomb)
		{
			fill_tmfd(tmfd, &lk, rownum);
			switch (lk.status)
			{
				case COLUMNAR_XID_CURRENT:
					if (lk.cmin >= cid)
						return TM_SelfModified;
					if (op == COLUMNAR_OP_LOCK && follow)
						return lk.state == COLUMNAR_ROW_UPDATED ? TM_Updated :
							TM_Deleted;
					if (op == COLUMNAR_OP_LOCK)
						return TM_Invisible;
					return TM_SelfModified;

				case COLUMNAR_XID_IN_PROGRESS:
					if (op == COLUMNAR_OP_LOCK)
					{
						if (wait_policy == LockWaitSkip)
						{
							if (!ConditionalXactLockTableWait(lk.xid, false))
								return TM_WouldBlock;
						}
						else if (wait_policy == LockWaitError)
						{
							if (!ConditionalXactLockTableWait(lk.xid, false))
								lock_not_available(rel);
						}
						else
							XactLockTableWait(lk.xid, rel, &rowtid, XLTW_Lock);
					}
					else
					{
						if (wait_policy != LockWaitBlock)
							return TM_BeingModified;
						XactLockTableWait(lk.xid, rel, &rowtid,
										  op == COLUMNAR_OP_DELETE ?
										  XLTW_Delete : XLTW_Update);
					}
					continue;	/* look again */

				case COLUMNAR_XID_COMMITTED:
					return lk.state == COLUMNAR_ROW_UPDATED ? TM_Updated :
						TM_Deleted;

				case COLUMNAR_XID_ABORTED:
					Assert(false);
					break;
			}
		}

		if (lk.has_anchor)
		{
			TM_FailureData hfd;
			TM_Result	hres;

			if (op == COLUMNAR_OP_LOCK)
			{
				HeapTupleData tup;
				Buffer		buf;

				/*
				 * NOWAIT is implemented as SKIP LOCKED here so that the error
				 * names the user's table, not row_state.
				 */
				tup.t_self = lk.anchor_tid;
				hres = heap_lock_tuple(a->rel, &tup, cid, mode,
									   wait_policy == LockWaitError ?
									   LockWaitSkip : wait_policy,
									   false, &buf, &hfd);
				if (BufferIsValid(buf))
					ReleaseBuffer(buf);
				switch (hres)
				{
					case TM_Ok:
						return TM_Ok;
					case TM_WouldBlock:
						if (wait_policy == LockWaitError)
							lock_not_available(rel);
						tmfd->ctid = rowtid;
						tmfd->xmax = hfd.xmax;
						tmfd->cmax = InvalidCommandId;
						return TM_WouldBlock;
					case TM_Updated:
					case TM_Deleted:
					case TM_SelfModified:
						continue;	/* a tombstone appeared; look again */
					default:
						elog(ERROR, "columnar: unexpected result %d locking row state",
							 (int) hres);
				}
			}
			else
			{
				HeapTuple	newtup = form_record(a->rel, storage_id, rownum,
												 newstate, next_row,
												 InvalidTransactionId);
				LockTupleMode lockmode;
				TU_UpdateIndexes upd;

				hres = heap_update(a->rel, &lk.anchor_tid, newtup, cid,
								   0, InvalidSnapshot,
								   wait_policy == LockWaitBlock,
								   &hfd, &lockmode, &upd);
				if (hres == TM_Ok)
				{
					/* the state column is indexed, so this is never HOT */
					if (upd != TU_None)
						index_record(a, newtup, storage_id, rownum, newstate);
					heap_freetuple(newtup);
					return TM_Ok;
				}
				heap_freetuple(newtup);
				switch (hres)
				{
					case TM_BeingModified:
						tmfd->ctid = rowtid;
						tmfd->xmax = hfd.xmax;
						tmfd->cmax = InvalidCommandId;
						return TM_BeingModified;
					case TM_Updated:
					case TM_Deleted:
					case TM_SelfModified:
						continue;
					default:
						elog(ERROR, "columnar: unexpected result %d updating row state",
							 (int) hres);
				}
			}
		}

		/*
		 * No record yet.  Create one while holding the row's creation lock,
		 * after checking again under the lock.
		 */
		LockTuple(rel, &rowtid, ExclusiveLock);
		lookup_cached(a, storage_id, rownum, &lk);
		if (lk.has_tomb || lk.has_anchor)
		{
			UnlockTuple(rel, &rowtid, ExclusiveLock);
			continue;
		}
		if (op == COLUMNAR_OP_LOCK)
		{
			insert_record(a, storage_id, rownum, COLUMNAR_ROW_ANCHOR, 0,
						  InvalidTransactionId, cid, true);
			UnlockTuple(rel, &rowtid, ExclusiveLock);
			continue;			/* now lock it */
		}
		insert_record(a, storage_id, rownum, newstate, next_row,
					  InvalidTransactionId, cid, false);
		UnlockTuple(rel, &rowtid, ExclusiveLock);
		return TM_Ok;
	}
}

/*
 * Kill a row our own transaction inserted (speculative insertion that lost,
 * or the new version of a failed UPDATE).  Nobody else can see the row.
 */
void
columnar_row_kill(Relation rel, uint64 storage_id, uint64 rownum)
{
	TM_FailureData tmfd;

	(void) columnar_row_modify(rel, storage_id, rownum, COLUMNAR_OP_DELETE, 0,
							   GetCurrentCommandId(true), LockTupleExclusive,
							   LockWaitBlock, false, &tmfd);
}

/* ----------------------------------------------------------------
 * Reading tombstones
 * ----------------------------------------------------------------
 */
static inline bool
inserted_by(HeapTuple tup, TransactionId xid)
{
	return !HeapTupleHeaderXminFrozen(tup->t_data) &&
		TransactionIdEquals(HeapTupleHeaderGetRawXmin(tup->t_data), xid);
}

/*
 * Set the bits of rows of "stripe" (chunk group only_cg, or all if < 0)
 * that have a tombstone visible to snapshot.  deleted[] entries are
 * allocated on demand.  Non-MVCC snapshots are treated like SnapshotSelf.
 */
void
columnar_load_tombstones(ColumnarStorage *st, ColumnarStripe *stripe,
						 int only_cg, Snapshot snapshot,
						 ColumnarDeleted *deleted)
{
	Relation	rel;
	SysScanDesc scan;
	ScanKeyData keys[3];
	HeapTuple	tup;
	uint64		lo = stripe->first_row;
	uint64		hi = stripe->first_row + stripe->row_count;
	bool		mvcc = (snapshot != NULL && IsMVCCSnapshot(snapshot));
	TransactionId hidden = columnar_hidden_rewrite_xid(st, snapshot);

	if (st->storage_id == 0)
		return;
	if (only_cg >= 0)
	{
		lo = stripe->first_row + (uint64) only_cg * stripe->chunk_group_row_limit;
		hi = Min(hi, lo + stripe->chunk_group_row_limit);
	}

	rel = table_open(columnar_rowstate_relid(), AccessShareLock);
	for (int pass = 0; pass < (TransactionIdIsValid(hidden) ? 2 : 1); pass++)
	{
		ScanKeyInit(&keys[0], 1, BTEqualStrategyNumber, F_INT8EQ,
					Int64GetDatum(st->storage_id));
		ScanKeyInit(&keys[1], 2, BTGreaterEqualStrategyNumber, F_INT8GE,
					Int64GetDatum(lo));
		ScanKeyInit(&keys[2], 2, BTLessStrategyNumber, F_INT8LT,
					Int64GetDatum(hi));
		scan = systable_beginscan(rel, columnar_rowstate_indexid(), true,
								  pass == 1 ? SnapshotAny :
								  mvcc ? snapshot : SnapshotSelf, 3, keys);
		while ((tup = systable_getnext(scan)) != NULL)
		{
			int16		state;
			uint64		next_row;
			uint64		rownum;
			TransactionId delete_xid;
			bool		isnull;
			int			cg;
			int			bit;

			if (pass == 1 && !inserted_by(tup, hidden))
				continue;
			deform_row_state(tup, RelationGetDescr(rel), &state, &next_row,
							 &delete_xid);
			if (state == COLUMNAR_ROW_ANCHOR)
				continue;
			if (TransactionIdIsValid(delete_xid) &&
				!columnar_xid_visible(delete_xid, mvcc ? snapshot : SnapshotSelf))
				continue;
			rownum = (uint64) DatumGetInt64(heap_getattr(tup, Anum_row_state_row_number,
														 RelationGetDescr(rel), &isnull));
			if (rownum < lo || rownum >= hi)
				continue;
			cg = (rownum - stripe->first_row) / stripe->chunk_group_row_limit;
			bit = (rownum - stripe->first_row) % stripe->chunk_group_row_limit;
			if (deleted[cg] == NULL)
				deleted[cg] = palloc0(columnar_mask_bytes(columnar_chunk_group_rows(stripe, cg)));
			columnar_deleted_set(deleted[cg], bit);
		}
		systable_endscan(scan);
	}
	table_close(rel, AccessShareLock);
}

/*
 * Deleted rows of a stripe (or one chunk group) as seen by snapshot:
 * tombstones plus folded deletions.  Tombstones are read first: VACUUM
 * folds a tombstone into the bitmap before it removes it.
 */
ColumnarDeleted *
columnar_load_deleted(ColumnarStorage *st, ColumnarStripe *stripe,
					  Snapshot snapshot, int only_cg)
{
	ColumnarDeleted *deleted = palloc0(sizeof(ColumnarDeleted) *
									   Max(stripe->chunk_group_count, 1));
	ColumnarDeleted *folded;

	columnar_load_tombstones(st, stripe, only_cg, snapshot, deleted);
	folded = columnar_load_folded(st, stripe, snapshot, only_cg, NULL);
	for (int cg = 0; cg < stripe->chunk_group_count; cg++)
	{
		int			nbytes;

		if (folded[cg] == NULL)
			continue;
		if (deleted[cg] == NULL)
		{
			deleted[cg] = folded[cg];
			continue;
		}
		nbytes = columnar_mask_bytes(columnar_chunk_group_rows(stripe, cg));
		for (int i = 0; i < nbytes; i++)
			deleted[cg][i] |= folded[cg][i];
	}
	return deleted;
}

/*
 * Does row rownum have a tombstone visible to snapshot?  For a dirty
 * snapshot, a tombstone of an in-progress transaction doesn't count, but
 * *inprogress_deleter is set to that transaction.
 */
bool
columnar_row_tombstoned(ColumnarStorage *st, uint64 rownum, Snapshot snapshot,
						TransactionId *inprogress_deleter)
{
	RowLookup	lk;

	if (inprogress_deleter)
		*inprogress_deleter = InvalidTransactionId;
	if (snapshot != NULL && IsMVCCSnapshot(snapshot))
	{
		ColumnarStripe one;
		ColumnarDeleted d = NULL;

		/* a one-row pseudo stripe */
		memset(&one, 0, sizeof(one));
		one.first_row = rownum;
		one.row_count = 1;
		one.chunk_group_row_limit = 1;
		one.chunk_group_count = 1;
		columnar_load_tombstones(st, &one, -1, snapshot, &d);
		return d != NULL;
	}

	lookup_private(st->storage_id, rownum, &lk);
	if (!lk.has_tomb)
		return false;
	if (lk.status == COLUMNAR_XID_IN_PROGRESS)
	{
		if (inprogress_deleter)
			*inprogress_deleter = lk.xid;
		return false;
	}
	return true;
}

/*
 * Is row rownum deleted for every possible snapshot?  *xid receives the
 * deleting transaction (invalid if unknown) for index entry deletion.
 */
bool
columnar_row_dead_to_all(Relation rel, ColumnarStorage *st,
						 ColumnarStripe *stripe, uint64 rownum,
						 TransactionId *xid)
{
	RowLookup	lk;
	GlobalVisState *vistest = GlobalVisTestFor(rel);
	int			cg = (rownum - stripe->first_row) / stripe->chunk_group_row_limit;
	int			bit = (rownum - stripe->first_row) % stripe->chunk_group_row_limit;
	ColumnarDeleted *folded;
	TransactionId mxmin;

	*xid = InvalidTransactionId;
	lookup_private(st->storage_id, rownum, &lk);
	if (lk.has_tomb)
	{
		if (lk.status != COLUMNAR_XID_COMMITTED)
			return false;
		if (TransactionIdIsNormal(lk.xid) &&
			!GlobalVisTestIsRemovableXid(vistest, lk.xid, true))
			return false;
		*xid = TransactionIdIsNormal(lk.xid) ? lk.xid : InvalidTransactionId;
		return true;
	}
	folded = columnar_load_folded(st, stripe, SnapshotSelf, cg, &mxmin);
	if (!columnar_deleted_test(folded[cg], bit))
		return false;
	if (TransactionIdIsNormal(mxmin))
	{
		if (TransactionIdIsCurrentTransactionId(mxmin) ||
			!GlobalVisTestIsRemovableXid(vistest, mxmin, true))
			return false;
		*xid = mxmin;
	}
	return true;
}

/*
 * If row rownum was updated (by a transaction that did not abort), return
 * the row number of its new version.
 */
bool
columnar_row_successor(uint64 storage_id, uint64 rownum, uint64 *next_row)
{
	RowLookup	lk;

	lookup_private(storage_id, rownum, &lk);
	if (lk.has_tomb && lk.state == COLUMNAR_ROW_UPDATED && lk.next_row != 0)
	{
		*next_row = lk.next_row;
		return true;
	}
	return false;
}

/* ----------------------------------------------------------------
 * VACUUM support
 * ----------------------------------------------------------------
 */

/*
 * All tombstones of a storage that are neither aborted nor already folded,
 * ordered by row number.
 */
ColumnarTombstone *
columnar_collect_tombstones(uint64 storage_id, int *ntomb)
{
	Relation	rel = table_open(columnar_rowstate_relid(), AccessShareLock);
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tup;
	int			n = 0;
	int			cap = 64;
	ColumnarTombstone *result = palloc(sizeof(ColumnarTombstone) * cap);

	ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_INT8EQ,
				Int64GetDatum(storage_id));
	scan = systable_beginscan_ordered(rel,
									  index_open(columnar_rowstate_indexid(), AccessShareLock),
									  SnapshotAny, 1, &key);
	while ((tup = systable_getnext_ordered(scan, ForwardScanDirection)) != NULL)
	{
		Buffer		buf = ((BufferHeapTupleTableSlot *) scan->slot)->buffer;
		RowLookup	lk;
		bool		folded;
		bool		isnull;

		memset(&lk, 0, sizeof(lk));
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		analyze_record(tup, RelationGetDescr(rel), &lk);
		folded = superseded_by_committed(tup->t_data);
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		if (!lk.has_tomb || folded)
			continue;
		if (n == cap)
		{
			cap *= 2;
			result = repalloc(result, sizeof(ColumnarTombstone) * cap);
		}
		result[n].rownum = (uint64) DatumGetInt64(heap_getattr(tup, Anum_row_state_row_number,
															   RelationGetDescr(rel),
															   &isnull));
		result[n].state = lk.state;
		result[n].next_row = lk.next_row;
		result[n].xid = lk.xid;
		result[n].status = lk.status;
		result[n].tid = tup->t_self;
		result[n].preserved = lk.preserved;
		n++;
	}
	{
		Relation	idx = scan->irel;

		systable_endscan_ordered(scan);
		index_close(idx, AccessShareLock);
	}
	table_close(rel, AccessShareLock);
	*ntomb = n;
	return result;
}

static int
find_stripe_idx(ColumnarStripe *stripes, int n, uint64 rownum)
{
	int			lo = 0,
				hi = n - 1;

	while (lo <= hi)
	{
		int			mid = (lo + hi) / 2;

		if (rownum < stripes[mid].first_row)
			hi = mid - 1;
		else if (rownum >= stripes[mid].first_row + stripes[mid].row_count)
			lo = mid + 1;
		else
			return mid;
	}
	return -1;
}

/*
 * Plain VACUUM: fold tombstones whose deletion is visible to everybody into
 * the chunk group bitmaps and remove them; with can_remove_anchors (the
 * caller holds a lock that excludes row lockers), also remove anchors that
 * nobody holds a lock on.  before_write is called once before the first
 * modification.  Returns the number of folded rows.
 */
uint64
columnar_vacuum_rowstate(Relation userrel, ColumnarStorage *st,
						 bool can_remove_anchors, void (*before_write) (void),
						 TransactionId *min_xid)
{
	GlobalVisState *vistest = GlobalVisTestFor(userrel);
	ColumnarTombstone *tombs;
	int			ntomb;
	ColumnarStripe *stripes;
	int			nstripes;
	uint64		folded = 0;
	bool		wrote = false;
	Relation	rel;
	int			i = 0;

	if (st->storage_id == 0)
		return 0;
	tombs = columnar_collect_tombstones(st->storage_id, &ntomb);
	stripes = columnar_load_stripes(st, SnapshotSelf, &nstripes);
	rel = NULL;

	/* tombstones come ordered by row number: process per chunk group */
	while (i < ntomb)
	{
		int			si = find_stripe_idx(stripes, nstripes, tombs[i].rownum);
		ColumnarStripe *s;
		int			cg;
		uint64		cg_lo,
					cg_hi;
		ColumnarDeleted bits = NULL;
		int			first = i;

		if (si < 0)
		{
			i++;
			continue;
		}
		s = &stripes[si];
		cg = (tombs[i].rownum - s->first_row) / s->chunk_group_row_limit;
		cg_lo = s->first_row + (uint64) cg * s->chunk_group_row_limit;
		cg_hi = Min(cg_lo + s->chunk_group_row_limit, s->first_row + s->row_count);
		while (i < ntomb && tombs[i].rownum < cg_hi)
		{
			ColumnarTombstone *t = &tombs[i];

			if (t->status == COLUMNAR_XID_COMMITTED &&
				(!TransactionIdIsNormal(t->xid) ||
				 GlobalVisTestIsRemovableXid(vistest, t->xid, true)))
			{
				if (bits == NULL)
					bits = palloc0(columnar_mask_bytes(columnar_chunk_group_rows(s, cg)));
				columnar_deleted_set(bits, t->rownum - cg_lo);
			}
			else
			{
				/* kept; remember the oldest preserved xid for relfrozenxid */
				if (t->preserved && TransactionIdIsNormal(t->xid) &&
					(!TransactionIdIsValid(*min_xid) ||
					 TransactionIdPrecedes(t->xid, *min_xid)))
					*min_xid = t->xid;
				t->status = COLUMNAR_XID_ABORTED;	/* mark "keep" */
			}
			i++;
		}
		if (bits == NULL)
			continue;
		if (!wrote)
		{
			before_write();
			wrote = true;
			rel = table_open(columnar_rowstate_relid(), RowExclusiveLock);
		}
		columnar_store_folded(st->storage_id, s, cg, bits);
		for (int k = first; k < i; k++)
		{
			if (tombs[k].status != COLUMNAR_XID_COMMITTED)
				continue;
			simple_heap_delete(rel, &tombs[k].tid);
			folded++;
		}
		pfree(bits);
		CHECK_FOR_INTERRUPTS();
	}

	if (can_remove_anchors)
	{
		Relation	srel = table_open(columnar_rowstate_relid(), RowExclusiveLock);
		Relation	sidx = index_open(columnar_rowstate_indexid(), AccessShareLock);
		SysScanDesc scan;
		ScanKeyData key;
		HeapTuple	tup;
		ItemPointerData *anchors = NULL;
		int			nanch = 0,
					capa = 0;

		ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_INT8EQ,
					Int64GetDatum(st->storage_id));
		scan = systable_beginscan_ordered(srel, sidx, SnapshotSelf, 1, &key);
		while ((tup = systable_getnext_ordered(scan, ForwardScanDirection)) != NULL)
		{
			bool		isnull;

			if (DatumGetInt16(heap_getattr(tup, Anum_row_state_state,
										   RelationGetDescr(srel), &isnull)) !=
				COLUMNAR_ROW_ANCHOR)
				continue;
			if (nanch == capa)
			{
				capa = Max(64, capa * 2);
				anchors = anchors ? repalloc(anchors, sizeof(ItemPointerData) * capa) :
					palloc(sizeof(ItemPointerData) * capa);
			}
			anchors[nanch++] = tup->t_self;
		}
		systable_endscan_ordered(scan);
		index_close(sidx, AccessShareLock);

		for (int k = 0; k < nanch; k++)
		{
			TM_FailureData tmfd;
			TM_Result	res;

			if (!wrote)
			{
				before_write();
				wrote = true;
			}

			/* skip anchors that are locked or being updated */
			res = heap_delete(srel, &anchors[k], GetCurrentCommandId(true), 0,
							  InvalidSnapshot, false, &tmfd);
			(void) res;
		}
		table_close(srel, RowExclusiveLock);
	}

	if (rel)
		table_close(rel, RowExclusiveLock);
	return folded;
}
