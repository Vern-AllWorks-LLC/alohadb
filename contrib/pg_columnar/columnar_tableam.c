/*-------------------------------------------------------------------------
 *
 * columnar_tableam.c
 *	  Table access method callbacks of pg_columnar, GUCs and hooks.
 *
 * Rows are identified by a row number that is encoded into a heap-like TID
 * (block = rownum / MaxHeapTuplesPerPage, offset = rownum % that + 1), so
 * ordinary btree/hash/GiST/GIN indexes work.  A row is visible if its
 * stripe is visible to the snapshot (metadata row, and preserved insert_xid
 * after a rewrite) and it is neither deleted in its chunk group's folded
 * bitmap nor by a row_state tombstone visible to the snapshot (see
 * columnar_rowstate.c).
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/columnar_tableam.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "access/amapi.h"
#include "access/heapam.h"
#include "access/multixact.h"
#include "access/parallel.h"
#include "access/tableam.h"
#include "access/tsmapi.h"
#include "access/xact.h"
#include "catalog/catalog.h"
#include "catalog/index.h"
#include "catalog/namespace.h"
#include "catalog/objectaccess.h"
#include "catalog/pg_am.h"
#include "catalog/pg_class.h"
#include "catalog/storage.h"
#include "catalog/storage_xlog.h"
#include "commands/event_trigger.h"
#include "commands/progress.h"
#include "commands/vacuum.h"
#include "executor/executor.h"
#include "executor/tuptable.h"
#include "miscadmin.h"
#include "nodes/execnodes.h"
#include "nodes/tidbitmap.h"
#include "pgstat.h"
#include "storage/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/predicate.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/read_stream.h"
#include "storage/smgr.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/tuplesort.h"

#include "pg_columnar.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_columnar",
					.version = "2.0"
);

PG_FUNCTION_INFO_V1(columnar_tableam_handler);
PG_FUNCTION_INFO_V1(pg_columnar_ddl_start);

/* GUCs */
int			columnar_compression = COLUMNAR_COMPRESSION_ZSTD;
int			columnar_compression_level = COLUMNAR_DEFAULT_COMPRESSION_LEVEL;
int			columnar_stripe_row_limit = COLUMNAR_DEFAULT_STRIPE_ROWS;
int			columnar_chunk_group_row_limit = COLUMNAR_DEFAULT_CHUNK_GROUP_ROWS;
bool		columnar_enable_custom_scan = true;
bool		columnar_enable_chunk_group_filtering = true;
bool		columnar_enable_parallel_scan = true;

static const struct config_enum_entry compression_options[] = {
	{"none", COLUMNAR_COMPRESSION_NONE, false},
	{"pglz", COLUMNAR_COMPRESSION_PGLZ, false},
	{"lz4", COLUMNAR_COMPRESSION_LZ4, false},
	{"zstd", COLUMNAR_COMPRESSION_ZSTD, false},
	{NULL, 0, false}
};

static ExecutorEnd_hook_type prev_ExecutorEnd = NULL;
static object_access_hook_type prev_object_access = NULL;

static const TableAmRoutine columnar_am_methods;

/* ----------------------------------------------------------------
 * Helpers
 * ----------------------------------------------------------------
 */
bool
columnar_is_columnar_rel(Relation rel)
{
	return rel->rd_tableam == &columnar_am_methods &&
		(rel->rd_rel->relkind == RELKIND_RELATION ||
		 rel->rd_rel->relkind == RELKIND_MATVIEW);
}

static bool
can_write_metadata(void)
{
	return !IsInParallelMode();
}

/*
 * Before a scan: flush the buffers whose rows the snapshot can see.  Rows
 * buffered by the scanning command itself are invisible to it anyway.
 */
static void
flush_before_scan(Relation rel, Snapshot snapshot)
{
	if (can_write_metadata())
		columnar_flush_relation_visible(rel, snapshot);
}

/*
 * Before modifying or locking a row: it must be registered.
 */
static void
flush_if_buffered(Relation rel, ItemPointer tid)
{
	if (can_write_metadata() &&
		columnar_buffered_row_owned(RelationGetRelid(rel),
									columnar_tid_to_row(tid)))
		columnar_flush_relation(rel);
}

/* per-transaction cache of row fetchers, one per relation */
typedef struct CachedFetcher
{
	Oid			relid;
	int			natts;
	ColumnarFetcher *f;
	struct CachedFetcher *next;
} CachedFetcher;

static CachedFetcher *fetcher_cache = NULL;

static ColumnarFetcher *
get_cached_fetcher(Relation rel)
{
	CachedFetcher *c;
	MemoryContext old;
	ColumnarStorage st;

	columnar_get_storage(rel, &st);
	for (c = fetcher_cache; c; c = c->next)
	{
		if (c->relid == RelationGetRelid(rel))
		{
			c->f->rel = rel;
			if (c->natts != RelationGetDescr(rel)->natts ||
				c->f->storage.storage_id != st.storage_id)
			{
				columnar_fetcher_reset(c->f);
				c->natts = RelationGetDescr(rel)->natts;
			}
			c->f->storage = st;
			return c->f;
		}
	}
	old = MemoryContextSwitchTo(TopTransactionContext);
	c = palloc(sizeof(CachedFetcher));
	c->relid = RelationGetRelid(rel);
	c->natts = RelationGetDescr(rel)->natts;
	c->f = columnar_fetcher_create(rel);
	c->next = fetcher_cache;
	fetcher_cache = c;
	MemoryContextSwitchTo(old);
	return c->f;
}

static void
fetcher_cache_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PARALLEL_PRE_COMMIT:
		case XACT_EVENT_PRE_PREPARE:
			columnar_rowstate_release(true);
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PREPARE:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
			columnar_rowstate_release(false);
			fetcher_cache = NULL;
			break;
		default:
			break;
	}
}

static void
rowstate_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
						  SubTransactionId parentSubid, void *arg)
{
	/* the cached row_state scan may be in any state after an error */
	if (event == SUBXACT_EVENT_ABORT_SUB)
		columnar_rowstate_release(true);
}

static bool
scankeys_match(TupleTableSlot *slot, int nkeys, ScanKey keys)
{
	for (int i = 0; i < nkeys; i++)
	{
		ScanKey		key = &keys[i];
		Datum		d;
		bool		isnull;

		if (key->sk_flags & SK_ISNULL)
			return false;
		d = slot_getattr(slot, key->sk_attno, &isnull);
		if (isnull)
			return false;
		if (!DatumGetBool(FunctionCall2Coll(&key->sk_func, key->sk_collation,
											d, key->sk_argument)))
			return false;
	}
	return true;
}

/* ----------------------------------------------------------------
 * Slot callbacks
 * ----------------------------------------------------------------
 */
/*
 * Rows are produced as virtual tuples, but in heap tuple slots: ANALYZE
 * copies sample rows with ExecCopySlotHeapTuple() and sorts them by t_self,
 * which only a stored heap tuple carries (see analyze_next_tuple).
 */
static const TupleTableSlotOps *
columnar_slot_callbacks(Relation relation)
{
	return &TTSOpsHeapTuple;
}

/* ----------------------------------------------------------------
 * Sequential scans
 * ----------------------------------------------------------------
 */
static TableScanDesc
columnar_scan_begin(Relation rel, Snapshot snapshot, int nkeys,
					struct ScanKeyData *key, ParallelTableScanDesc pscan,
					uint32 flags)
{
	MemoryContext cxt;
	MemoryContext old;
	ColumnarScanDesc scan;

	flush_before_scan(rel, snapshot);

	cxt = AllocSetContextCreate(CurrentMemoryContext, "columnar scan",
								ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(cxt);
	scan = palloc0(sizeof(ColumnarScanDescData));
	scan->scan_cxt = cxt;
	scan->base.rs_rd = rel;
	scan->base.rs_snapshot = snapshot;
	scan->base.rs_nkeys = nkeys;
	scan->base.rs_flags = flags;
	scan->base.rs_parallel = pscan;
	if (nkeys > 0)
	{
		scan->base.rs_key = palloc(sizeof(ScanKeyData) * nkeys);
		memcpy(scan->base.rs_key, key, sizeof(ScanKeyData) * nkeys);
	}

	scan->rs = columnar_begin_read(rel, snapshot, NULL, cxt);
	if (pscan)
		scan->rs->parallel_next = &((ParallelColumnarScanDescData *) pscan)->next_stripe;

	if (flags & (SO_TYPE_BITMAPSCAN | SO_TYPE_SAMPLESCAN | SO_TYPE_TIDSCAN))
		scan->fetcher = columnar_fetcher_create(rel);

	if (flags & SO_TYPE_ANALYZE)
	{
		scan->rs->ignore_masks = true;
		scan->rs->report_deleted = true;
		scan->analyze_nblocks = RelationGetNumberOfBlocks(rel);
	}
	if (flags & SO_TYPE_SAMPLESCAN)
	{
		ColumnarMetapage meta;

		if (columnar_read_metapage(rel, &meta))
			scan->sample_nblocks = (BlockNumber)
				((meta.reserved_row_number + COLUMNAR_ROWS_PER_TID_BLOCK - 1) /
				 COLUMNAR_ROWS_PER_TID_BLOCK);
		scan->sample_block = InvalidBlockNumber;
	}
	MemoryContextSwitchTo(old);
	return (TableScanDesc) scan;
}

static void
columnar_scan_end(TableScanDesc sscan)
{
	ColumnarScanDesc scan = (ColumnarScanDesc) sscan;

	if (scan->fetcher)
		columnar_fetcher_destroy(scan->fetcher);
	columnar_end_read(scan->rs);
	if (scan->base.rs_flags & SO_TEMP_SNAPSHOT)
		UnregisterSnapshot(scan->base.rs_snapshot);
	MemoryContextDelete(scan->scan_cxt);
}

static void
columnar_scan_rescan(TableScanDesc sscan, struct ScanKeyData *key,
					 bool set_params, bool allow_strat, bool allow_sync,
					 bool allow_pagemode)
{
	ColumnarScanDesc scan = (ColumnarScanDesc) sscan;

	if (key && scan->base.rs_nkeys > 0)
		memcpy(scan->base.rs_key, key, sizeof(ScanKeyData) * scan->base.rs_nkeys);
	columnar_rescan_read(scan->rs);
	scan->have_block = false;
	scan->sample_block = InvalidBlockNumber;
}

static bool
columnar_scan_getnextslot(TableScanDesc sscan, ScanDirection direction,
						  TupleTableSlot *slot)
{
	ColumnarScanDesc scan = (ColumnarScanDesc) sscan;

	if (ScanDirectionIsBackward(direction))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("backward scans are not supported on columnar tables")));

	while (columnar_read_next_row(scan->rs, slot))
	{
		if (scan->base.rs_nkeys == 0 ||
			scankeys_match(slot, scan->base.rs_nkeys, scan->base.rs_key))
		{
			pgstat_count_heap_getnext(scan->base.rs_rd);
			return true;
		}
	}
	ExecClearTuple(slot);
	return false;
}

/* ----------------------------------------------------------------
 * Parallel scans: participants claim whole stripes
 * ----------------------------------------------------------------
 */
static Size
columnar_parallelscan_estimate(Relation rel)
{
	return sizeof(ParallelColumnarScanDescData);
}

static Size
columnar_parallelscan_initialize(Relation rel, ParallelTableScanDesc pscan)
{
	ParallelColumnarScanDescData *cpscan = (ParallelColumnarScanDescData *) pscan;

	cpscan->base.phs_locator = rel->rd_locator;
	cpscan->base.phs_syncscan = false;
	pg_atomic_init_u64(&cpscan->next_stripe, 0);
	return sizeof(ParallelColumnarScanDescData);
}

static void
columnar_parallelscan_reinitialize(Relation rel, ParallelTableScanDesc pscan)
{
	ParallelColumnarScanDescData *cpscan = (ParallelColumnarScanDescData *) pscan;

	pg_atomic_write_u64(&cpscan->next_stripe, 0);
}

/* ----------------------------------------------------------------
 * Index fetches
 * ----------------------------------------------------------------
 */
typedef struct ColumnarIndexFetchData
{
	IndexFetchTableData base;
	ColumnarFetcher *fetcher;
} ColumnarIndexFetchData;

static IndexFetchTableData *
columnar_index_fetch_begin(Relation rel, uint32 flags)
{
	ColumnarIndexFetchData *scan = palloc0(sizeof(ColumnarIndexFetchData));

	scan->base.rel = rel;
	scan->fetcher = columnar_fetcher_create(rel);
	return &scan->base;
}

static void
columnar_index_fetch_reset(IndexFetchTableData *sscan)
{
	/* keep the chunk group cache; it stays valid */
}

static void
columnar_index_fetch_end(IndexFetchTableData *sscan)
{
	ColumnarIndexFetchData *scan = (ColumnarIndexFetchData *) sscan;

	columnar_fetcher_destroy(scan->fetcher);
	pfree(scan);
}

static bool
columnar_index_fetch_tuple(struct IndexFetchTableData *sscan,
						   ItemPointer tid, Snapshot snapshot,
						   TupleTableSlot *slot, bool *call_again,
						   bool *all_dead)
{
	ColumnarIndexFetchData *scan = (ColumnarIndexFetchData *) sscan;
	bool		found;

	*call_again = false;
	scan->fetcher->rel = sscan->rel;
	found = columnar_fetch_row(scan->fetcher, columnar_tid_to_row(tid),
							   snapshot, slot, all_dead);
	if (found)
		pgstat_count_heap_fetch(sscan->rel);
	return found;
}

/* ----------------------------------------------------------------
 * Non-modifying operations on individual rows
 * ----------------------------------------------------------------
 */
static bool
columnar_fetch_row_version(Relation rel, ItemPointer tid, Snapshot snapshot,
						   TupleTableSlot *slot)
{
	ColumnarFetcher *f;
	bool		found;

	f = get_cached_fetcher(rel);
	found = columnar_fetch_row(f, columnar_tid_to_row(tid), snapshot, slot,
							   NULL);
	if (found)
		ExecMaterializeSlot(slot);
	return found;
}

static bool
columnar_tuple_tid_valid(TableScanDesc scan, ItemPointer tid)
{
	ColumnarMetapage meta;
	uint64		rownum = columnar_tid_to_row(tid);

	if (!columnar_read_metapage(scan->rs_rd, &meta))
		return false;
	return rownum >= COLUMNAR_FIRST_ROW_NUMBER &&
		rownum < meta.reserved_row_number;
}

/*
 * Follow the update chain from tid and return the latest version visible to
 * the scan's snapshot (like heap: unconditionally follow updates, remember
 * the last visible version).
 */
static void
columnar_tuple_get_latest_tid(TableScanDesc scan, ItemPointer tid)
{
	Relation	rel = scan->rs_rd;
	ColumnarFetcher *f = get_cached_fetcher(rel);
	TupleTableSlot *slot = MakeSingleTupleTableSlot(RelationGetDescr(rel),
													&TTSOpsVirtual);
	uint64		rownum = columnar_tid_to_row(tid);
	uint64		hops = 0;

	if (f->storage.storage_id != 0)
	{
		for (;;)
		{
			uint64		next;

			CHECK_FOR_INTERRUPTS();
			if (columnar_fetch_row(f, rownum, scan->rs_snapshot, slot, NULL))
				columnar_row_to_tid(rownum, tid);
			if (!columnar_row_successor(f->storage.storage_id, rownum, &next) ||
				next == rownum || ++hops > COLUMNAR_MAX_ROW_NUMBER)
				break;
			rownum = next;
		}
	}
	ExecDropSingleTupleTableSlot(slot);
}

static bool
columnar_tuple_satisfies_snapshot(Relation rel, TupleTableSlot *slot,
								  Snapshot snapshot)
{
	ColumnarFetcher *f = get_cached_fetcher(rel);
	TupleTableSlot *tmp = MakeSingleTupleTableSlot(RelationGetDescr(rel),
												   &TTSOpsVirtual);
	bool		result;

	result = columnar_fetch_row(f, columnar_tid_to_row(&slot->tts_tid),
								snapshot, tmp, NULL);
	ExecDropSingleTupleTableSlot(tmp);
	return result;
}

static TransactionId
columnar_index_delete_tuples(Relation rel, TM_IndexDeleteOp *delstate)
{
	TransactionId horizon = InvalidTransactionId;
	ColumnarStorage st;
	ColumnarStripe stripe;
	bool		have_stripe = false;
	int			checked = 0;

	columnar_get_storage(rel, &st);
	for (int i = 0; i < delstate->ndeltids; i++)
	{
		TM_IndexDelete *d = &delstate->deltids[i];
		TM_IndexStatus *ist = &delstate->status[d->id];
		uint64		rownum = columnar_tid_to_row(&d->tid);
		TransactionId xid;

		/*
		 * Simple deletion passes LP_DEAD entries as knowndeletable; they
		 * must stay deletable (the index AM relies on it).  Only compute
		 * their conflict horizon.  Other entries are checked speculatively.
		 */
		if (delstate->bottomup && (!ist->promising || checked >= 64))
			continue;
		checked++;

		if (!(have_stripe && rownum >= stripe.first_row &&
			  rownum < stripe.first_row + stripe.row_count))
		{
			have_stripe = columnar_find_stripe(&st, rownum, SnapshotSelf,
											   &stripe, NULL);
			if (!have_stripe)
				continue;
		}
		if (columnar_row_dead_to_all(rel, &st, &stripe, rownum, &xid))
		{
			ist->knowndeletable = true;
			if (TransactionIdIsValid(xid) &&
				(!TransactionIdIsValid(horizon) ||
				 TransactionIdFollows(xid, horizon)))
				horizon = xid;
		}
	}

	/* bottom-up callers expect only the deletable entries back */
	if (delstate->bottomup)
	{
		int			n = 0;

		for (int i = 0; i < delstate->ndeltids; i++)
			if (delstate->status[delstate->deltids[i].id].knowndeletable)
				delstate->deltids[n++] = delstate->deltids[i];
		delstate->ndeltids = n;
	}
	return horizon;
}

/* ----------------------------------------------------------------
 * Row modifications
 * ----------------------------------------------------------------
 */
static void
columnar_tuple_insert(Relation rel, TupleTableSlot *slot, CommandId cid,
					  uint32 options, BulkInsertStateData *bistate)
{
	columnar_insert_slot(rel, slot, cid);
	pgstat_count_heap_insert(rel, 1);
}

static void
columnar_tuple_insert_speculative(Relation rel, TupleTableSlot *slot,
								  CommandId cid, uint32 options,
								  BulkInsertStateData *bistate,
								  uint32 specToken)
{
	columnar_insert_slot(rel, slot, cid);
	pgstat_count_heap_insert(rel, 1);
}

static void
columnar_tuple_complete_speculative(Relation rel, TupleTableSlot *slot,
									uint32 specToken, bool succeeded)
{
	if (!succeeded)
		columnar_kill_inserted_row(rel, &slot->tts_tid);
}

static void
columnar_multi_insert(Relation rel, TupleTableSlot **slots, int nslots,
					  CommandId cid, uint32 options,
					  BulkInsertStateData *bistate)
{
	for (int i = 0; i < nslots; i++)
		columnar_insert_slot(rel, slots[i], cid);
	pgstat_count_heap_insert(rel, nslots);
}

/*
 * Is the row visible to the crosscheck snapshot (RI checks in REPEATABLE
 * READ)?
 */
static bool
row_visible_to(ColumnarFetcher *f, uint64 rownum, Snapshot snapshot)
{
	ColumnarStripe tmp;

	if (!columnar_find_stripe(&f->storage, rownum, snapshot, &tmp, NULL))
		return false;
	return !columnar_row_tombstoned(&f->storage, rownum, snapshot, NULL);
}

/*
 * Delete row "tid", or (op = UPDATE) mark it as updated to next_row.
 */
static TM_Result
modify_row_internal(Relation rel, ItemPointer tid, CommandId cid,
					Snapshot snapshot, Snapshot crosscheck, bool wait,
					TM_FailureData *tmfd, ColumnarRowOp op, uint64 next_row)
{
	ColumnarFetcher *f;
	uint64		rownum = columnar_tid_to_row(tid);
	TM_Result	res;

	flush_if_buffered(rel, tid);
	f = get_cached_fetcher(rel);
	if (f->storage.storage_id == 0 ||
		!columnar_fetcher_find_stripe(f, rownum, NULL))
		return TM_Invisible;

	if (crosscheck != InvalidSnapshot && !row_visible_to(f, rownum, crosscheck))
	{
		tmfd->ctid = *tid;
		tmfd->xmax = InvalidTransactionId;
		tmfd->cmax = InvalidCommandId;
		tmfd->traversed = false;
		return TM_Updated;
	}

	res = columnar_row_modify(rel, f->storage.storage_id, rownum, op, next_row,
							  cid, LockTupleExclusive,
							  wait ? LockWaitBlock : LockWaitSkip, false, tmfd);
	if (res == TM_Ok)
		pgstat_count_heap_delete(rel);
	return res;
}

/* run per-row work in a short-lived memory context */
static TM_Result
modify_row(Relation rel, ItemPointer tid, CommandId cid, Snapshot snapshot,
		   Snapshot crosscheck, bool wait, TM_FailureData *tmfd,
		   ColumnarRowOp op, uint64 next_row)
{
	MemoryContext tmp = AllocSetContextCreate(CurrentMemoryContext,
											  "columnar row modification",
											  ALLOCSET_SMALL_SIZES);
	MemoryContext old = MemoryContextSwitchTo(tmp);
	TM_Result	res;

	res = modify_row_internal(rel, tid, cid, snapshot, crosscheck, wait, tmfd,
							  op, next_row);
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);
	return res;
}

static TM_Result
columnar_tuple_delete(Relation rel, ItemPointer tid, CommandId cid,
					  uint32 options, Snapshot snapshot, Snapshot crosscheck,
					  bool wait, TM_FailureData *tmfd)
{
	bool		changingPart = (options & TABLE_DELETE_CHANGING_PARTITION) != 0;

	/*
	 * A cross-partition UPDATE deletes the old row with changingPart; like
	 * heap, record that it moved so that concurrent writers fail instead of
	 * silently skipping it.
	 */
	return modify_row(rel, tid, cid, snapshot, crosscheck, wait, tmfd,
					  changingPart ? COLUMNAR_OP_UPDATE : COLUMNAR_OP_DELETE, 0);
}

/*
 * UPDATE = insert the new version, then mark the old row as updated to it
 * (the update chain link).  If the old row can't be updated the new
 * version is killed again.
 *
 * Updates always take LockTupleExclusive on the old row, also when no key
 * column changes: the new version is a different row, so FOR KEY SHARE
 * locks of the old row could not be carried over to it the way heap does.
 */
static TM_Result
columnar_tuple_update(Relation rel, ItemPointer otid, TupleTableSlot *slot,
					  CommandId cid, uint32 options,
					  Snapshot snapshot, Snapshot crosscheck,
					  bool wait, TM_FailureData *tmfd,
					  LockTupleMode *lockmode,
					  TU_UpdateIndexes *update_indexes)
{
	TM_Result	res;

	*lockmode = LockTupleExclusive;
	*update_indexes = TU_None;
	flush_if_buffered(rel, otid);
	columnar_insert_slot(rel, slot, cid);
	res = modify_row(rel, otid, cid, snapshot, crosscheck, wait, tmfd,
					 COLUMNAR_OP_UPDATE, columnar_tid_to_row(&slot->tts_tid));
	if (res != TM_Ok)
	{
		columnar_kill_inserted_row(rel, &slot->tts_tid);
		return res;
	}
	*update_indexes = TU_All;
	return TM_Ok;
}

static TM_Result
tuple_lock_internal(Relation rel, ItemPointer tid, Snapshot snapshot,
					TupleTableSlot *slot, CommandId cid, LockTupleMode mode,
					LockWaitPolicy wait_policy, uint8 flags,
					TM_FailureData *tmfd)
{
	ColumnarFetcher *f;
	uint64		rownum = columnar_tid_to_row(tid);
	bool		follow = (flags & TUPLE_LOCK_FLAG_FIND_LAST_VERSION) != 0;
	bool		traversed = false;
	TM_Result	res;

	/*
	 * A row inserted by the current command is invisible to it; heap returns
	 * TM_Invisible and ON CONFLICT DO UPDATE then raises "command cannot
	 * affect row a second time" after checking the row's xmin, which a
	 * virtual slot doesn't have.  So raise it here.
	 */
	if (snapshot && IsMVCCSnapshot(snapshot) &&
		columnar_buffered_row_owned(RelationGetRelid(rel), rownum) &&
		!columnar_fetch_buffered_row(rel, rownum, snapshot, slot))
		ereport(ERROR,
				(errcode(ERRCODE_CARDINALITY_VIOLATION),
				 errmsg("command cannot affect row a second time"),
				 errhint("Ensure that no rows proposed for insertion within the same command have duplicate constrained values.")));

	f = get_cached_fetcher(rel);
	for (;;)
	{
		ColumnarStripe stripe;
		TransactionId xmin;

		flush_if_buffered(rel, tid);
		if (f->storage.storage_id == 0 ||
			!columnar_fetcher_find_stripe(f, rownum, &stripe))
		{
			res = traversed ? TM_Deleted : TM_Invisible;
			break;
		}
		if (!traversed && snapshot && IsMVCCSnapshot(snapshot) &&
			!columnar_find_stripe(&f->storage, rownum, snapshot, &stripe, NULL) &&
			columnar_find_stripe(&f->storage, rownum, SnapshotSelf, &stripe, &xmin) &&
			TransactionIdIsCurrentTransactionId(xmin))
			ereport(ERROR,
					(errcode(ERRCODE_CARDINALITY_VIOLATION),
					 errmsg("command cannot affect row a second time"),
					 errhint("Ensure that no rows proposed for insertion within the same command have duplicate constrained values.")));

		res = columnar_row_modify(rel, f->storage.storage_id, rownum,
								  COLUMNAR_OP_LOCK, 0, cid, mode, wait_policy,
								  follow, tmfd);
		if (res == TM_Updated && follow &&
			ItemPointerIndicatesMovedPartitions(&tmfd->ctid))
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("tuple to be locked was already moved to another partition due to concurrent update")));
		if (res == TM_Updated && follow)
		{
			/* chase the update chain and lock the latest version */
			rownum = columnar_tid_to_row(&tmfd->ctid);
			*tid = tmfd->ctid;
			traversed = true;
			continue;
		}
		break;
	}
	tmfd->traversed = traversed;
	if (res == TM_Ok)
	{
		if (!columnar_fetch_row_any(f, rownum, slot, NULL))
			return TM_Deleted;
		ExecMaterializeSlot(slot);
	}
	return res;
}

static TM_Result
columnar_tuple_lock(Relation rel, ItemPointer tid, Snapshot snapshot,
					TupleTableSlot *slot, CommandId cid, LockTupleMode mode,
					LockWaitPolicy wait_policy, uint8 flags,
					TM_FailureData *tmfd)
{
	MemoryContext tmp = AllocSetContextCreate(CurrentMemoryContext,
											  "columnar row lock",
											  ALLOCSET_SMALL_SIZES);
	MemoryContext old = MemoryContextSwitchTo(tmp);
	TM_Result	res;

	res = tuple_lock_internal(rel, tid, snapshot, slot, cid, mode,
							  wait_policy, flags, tmfd);
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);
	return res;
}

static void
columnar_finish_bulk_insert(Relation rel, uint32 options)
{
	columnar_flush_relation(rel);
}

/* ----------------------------------------------------------------
 * DDL
 * ----------------------------------------------------------------
 */
static void
columnar_relation_set_new_filelocator(Relation rel,
									  const RelFileLocator *newrlocator,
									  char persistence,
									  TransactionId *freezeXid,
									  MultiXactId *minmulti)
{
	SMgrRelation srel;

	if (!RelFileLocatorEquals(rel->rd_locator, *newrlocator) &&
		smgrexists(RelationGetSmgr(rel), MAIN_FORKNUM))
	{
		/* existing storage is replaced (TRUNCATE, rewrite) */
		columnar_flush_relation(rel);
		columnar_delete_storage_metadata(columnar_storage_id_noerror(rel));
	}

	*freezeXid = InvalidTransactionId;
	*minmulti = InvalidMultiXactId;

	srel = RelationCreateStorage(*newrlocator, persistence, true);
	if (persistence == RELPERSISTENCE_UNLOGGED)
	{
		smgrcreate(srel, INIT_FORKNUM, false);
		log_smgrcreate(newrlocator, INIT_FORKNUM);
	}
	smgrclose(srel);
}

static void
columnar_relation_nontransactional_truncate(Relation rel)
{
	uint64		storage_id = columnar_storage_id_noerror(rel);

	columnar_discard_relation(RelationGetRelid(rel));
	columnar_delete_storage_metadata(storage_id);
	RelationTruncate(rel, 0);
}

static void
columnar_relation_copy_data(Relation rel, const RelFileLocator *newrlocator)
{
	SMgrRelation dstrel;

	columnar_flush_relation(rel);
	FlushRelationBuffers(rel);
	dstrel = RelationCreateStorage(*newrlocator, rel->rd_rel->relpersistence,
								   true);
	RelationCopyStorage(RelationGetSmgr(rel), dstrel, MAIN_FORKNUM,
						rel->rd_rel->relpersistence);
	for (ForkNumber forkNum = MAIN_FORKNUM + 1; forkNum <= MAX_FORKNUM; forkNum++)
	{
		if (smgrexists(RelationGetSmgr(rel), forkNum))
		{
			smgrcreate(dstrel, forkNum, false);
			if (RelationIsPermanent(rel) ||
				(rel->rd_rel->relpersistence == RELPERSISTENCE_UNLOGGED &&
				 forkNum == INIT_FORKNUM))
				log_smgrcreate(newrlocator, forkNum);
			RelationCopyStorage(RelationGetSmgr(rel), dstrel, forkNum,
								rel->rd_rel->relpersistence);
		}
	}
	RelationDropStorage(rel);
	smgrclose(dstrel);
}

/*
 * VACUUM FULL / CLUSTER: copy the rows that are not dead to everybody into
 * the new storage, like heap's rewrite does:
 *
 *	- a row whose deletion committed before OldestXmin, or whose insertion
 *	  aborted, is dropped;
 *	- a recently dead row is kept together with a tombstone carrying the
 *	  original deleting transaction (delete_xid) and, for updates, the new
 *	  row number of its successor;
 *	- a row whose inserting transaction precedes OldestXmin is frozen;
 *	  newer rows go into stripes that carry the original inserting
 *	  transaction (insert_xid).
 *
 * The new storage records the rewriting transaction in its metapage, so
 * snapshots older than the rewrite see its metadata (see
 * columnar_metadata.c) and, through the preserved xids, exactly the rows
 * they saw before.
 */
typedef struct RewriteMapEntry
{
	uint64		old_row;		/* hash key */
	uint64		new_row;
} RewriteMapEntry;

typedef struct RewriteState
{
	Relation	newrel;
	CommandId	cid;
	HTAB	   *map;			/* rows whose new number we need */
	double		kept;
} RewriteState;

static void
rewrite_put(RewriteState *rw, TupleTableSlot *slot, uint64 old_row,
			TransactionId insert_xid)
{
	RewriteMapEntry *e;

	columnar_insert_slot_xid(rw->newrel, slot, rw->cid, insert_xid);
	rw->kept++;
	if (rw->map &&
		(e = hash_search(rw->map, &old_row, HASH_FIND, NULL)) != NULL)
		e->new_row = columnar_tid_to_row(&slot->tts_tid);
}

static void
columnar_relation_copy_for_cluster(Relation OldTable, Relation NewTable,
								   Relation OldIndex, bool use_sort,
								   TransactionId OldestXmin,
								   Snapshot snapshot,
								   TransactionId *xid_cutoff,
								   MultiXactId *multi_cutoff,
								   double *num_tuples,
								   double *tups_vacuumed,
								   double *tups_recently_dead)
{
	TupleDesc	desc = RelationGetDescr(OldTable);
	MemoryContext cxt = AllocSetContextCreate(CurrentMemoryContext,
											  "columnar cluster",
											  ALLOCSET_DEFAULT_SIZES);
	MemoryContext stripe_cxt = AllocSetContextCreate(cxt, "columnar cluster stripe",
													 ALLOCSET_DEFAULT_SIZES);
	TupleTableSlot *slot = MakeSingleTupleTableSlot(desc, &TTSOpsVirtual);
	TupleTableSlot *hslot = MakeSingleTupleTableSlot(desc, &TTSOpsHeapTuple);
	Tuplesortstate *ts = NULL;
	ColumnarStorage ost;
	ColumnarStripe *stripes;
	int			nstripes;
	ColumnarTombstone *tombs;
	int			ntomb;
	int			ti = 0;
	int			nkeep = 0;
	RewriteState rw;
	double		vacuumed = 0;
	double		recently_dead = 0;
	uint64		new_sid;
	MemoryContext old;

	columnar_flush_relation(OldTable);
	columnar_get_storage(OldTable, &ost);

	rw.newrel = NewTable;
	rw.cid = GetCurrentCommandId(true);
	rw.map = NULL;
	rw.kept = 0;

	/* the new storage remembers the rewriting transaction */
	new_sid = columnar_ensure_metapage(NewTable);
	columnar_set_rewrite_xid(NewTable, GetTopFullTransactionId());

	old = MemoryContextSwitchTo(cxt);
	stripes = columnar_load_stripes(&ost, SnapshotSelf, &nstripes);
	tombs = columnar_collect_tombstones(ost.storage_id, &ntomb);

	/*
	 * Recently dead rows keep their tombstone; remember which old row
	 * numbers we need to translate (those rows and their successors).
	 */
	for (int i = 0; i < ntomb; i++)
	{
		ColumnarTombstone *t = &tombs[i];

		if (t->status == COLUMNAR_XID_COMMITTED &&
			TransactionIdIsNormal(t->xid) &&
			!TransactionIdPrecedes(t->xid, OldestXmin))
		{
			RewriteMapEntry *e;

			if (rw.map == NULL)
			{
				HASHCTL		ctl;

				ctl.keysize = sizeof(uint64);
				ctl.entrysize = sizeof(RewriteMapEntry);
				ctl.hcxt = cxt;
				rw.map = hash_create("columnar rewrite map", 1024, &ctl,
									 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
			}
			e = hash_search(rw.map, &t->rownum, HASH_ENTER, NULL);
			e->new_row = 0;
			if (t->state == COLUMNAR_ROW_UPDATED)
			{
				e = hash_search(rw.map, &t->next_row, HASH_ENTER, NULL);
				e->new_row = 0;
			}
			nkeep++;
		}
		else if (t->status != COLUMNAR_XID_COMMITTED)
		{
			/*
			 * Can't happen: we hold AccessExclusiveLock, so nobody can be
			 * deleting rows.  Treat the row as live.
			 */
			t->status = COLUMNAR_XID_ABORTED;
		}
	}
	MemoryContextSwitchTo(old);

	/* there is no index-ordered scan of columnar data: always sort */
	if (OldIndex != NULL)
		ts = tuplesort_begin_cluster(desc, OldIndex, maintenance_work_mem,
									 NULL, TUPLESORT_RANDOMACCESS);

	for (int si = 0; si < nstripes; si++)
	{
		ColumnarStripe *s = &stripes[si];
		ColumnarChunk *chunks;
		ColumnarDeleted *folded;
		TransactionId e = s->insert_xid;
		TransactionId new_xid;

		/*
		 * The effective inserting transaction: preserved by an earlier
		 * rewrite, or the stripe row's inserter.  It committed (the stripe
		 * is visible to SnapshotSelf and nobody else can be writing).
		 */
		if (!TransactionIdIsValid(e))
		{
			ColumnarStripe tmp;

			if (!columnar_find_stripe(&ost, s->first_row, SnapshotSelf, &tmp, &e))
				continue;
		}
		if (!TransactionIdIsNormal(e) ||
			TransactionIdEquals(e, ost.rewrite_xid) ||
			TransactionIdPrecedes(e, OldestXmin))
			new_xid = InvalidTransactionId; /* frozen */
		else
			new_xid = e;

		MemoryContextReset(stripe_cxt);
		old = MemoryContextSwitchTo(stripe_cxt);
		chunks = palloc(sizeof(ColumnarChunk) * Max(s->chunk_group_count, 1) *
						Max(desc->natts, 1));
		columnar_load_chunks(ost.storage_id, s, desc, NULL, -1, chunks);
		folded = columnar_load_folded(&ost, s, SnapshotSelf, -1, NULL);
		MemoryContextSwitchTo(old);

		while (ti < ntomb && tombs[ti].rownum < s->first_row)
			ti++;

		for (int cg = 0; cg < s->chunk_group_count; cg++)
		{
			ColumnarChunkGroupData data;
			uint64		base = s->first_row + (uint64) cg * s->chunk_group_row_limit;
			MemoryContext cgcxt = AllocSetContextCreate(stripe_cxt, "cg",
														ALLOCSET_DEFAULT_SIZES);

			old = MemoryContextSwitchTo(cgcxt);
			columnar_load_chunk_group(OldTable, desc, s, chunks, cg, NULL,
									  &data, NULL);
			MemoryContextSwitchTo(old);

			for (int r = 0; r < data.nrows; r++)
			{
				uint64		rownum = base + r;
				ColumnarTombstone *t = NULL;

				CHECK_FOR_INTERRUPTS();
				while (ti < ntomb && tombs[ti].rownum < rownum)
					ti++;
				if (ti < ntomb && tombs[ti].rownum == rownum &&
					tombs[ti].status == COLUMNAR_XID_COMMITTED)
					t = &tombs[ti];

				if (columnar_deleted_test(folded[cg], r))
				{
					vacuumed++;
					continue;
				}
				if (t != NULL)
				{
					if (!TransactionIdIsNormal(t->xid) ||
						TransactionIdPrecedes(t->xid, OldestXmin))
					{
						vacuumed++;
						continue;
					}
					recently_dead++;
				}

				ExecClearTuple(slot);
				for (int a = 0; a < desc->natts; a++)
				{
					slot->tts_values[a] = data.values[a][r];
					slot->tts_isnull[a] = data.nulls[a][r];
				}
				ExecStoreVirtualTuple(slot);

				if (ts)
				{
					HeapTuple	tup = ExecCopySlotHeapTuple(slot);

					/* carry the inserter and the old row number through the sort */
					HeapTupleHeaderSetXmin(tup->t_data,
										   TransactionIdIsValid(new_xid) ?
										   new_xid : FrozenTransactionId);
					columnar_row_to_tid(rownum, &tup->t_self);
					tuplesort_putheaptuple(ts, tup);
					heap_freetuple(tup);
				}
				else
					rewrite_put(&rw, slot, rownum, new_xid);
			}
			MemoryContextDelete(cgcxt);
		}
	}

	if (ts)
	{
		HeapTuple	tup;

		/*
		 * Frozen rows first, in index order, then the rows that keep their
		 * inserting transaction (stripes can't mix inserters).
		 */
		tuplesort_performsort(ts);
		for (int pass = 0; pass < 2; pass++)
		{
			if (pass == 1)
				tuplesort_rescan(ts);
			while ((tup = tuplesort_getheaptuple(ts, true)) != NULL)
			{
				TransactionId x = HeapTupleHeaderGetRawXmin(tup->t_data);
				bool		frozen = (x == FrozenTransactionId);
				uint64		old_row = columnar_tid_to_row(&tup->t_self);

				CHECK_FOR_INTERRUPTS();
				if (frozen != (pass == 0))
					continue;
				ExecStoreHeapTuple(tup, hslot, false);
				rewrite_put(&rw, hslot, old_row,
							frozen ? InvalidTransactionId : x);
			}
		}
		tuplesort_end(ts);
	}
	columnar_flush_relation(NewTable);

	/* tombstones of the recently dead rows, with their original deleters */
	for (int i = 0; i < ntomb && nkeep > 0; i++)
	{
		ColumnarTombstone *t = &tombs[i];
		RewriteMapEntry *e;
		uint64		next = 0;
		int16		state = COLUMNAR_ROW_DELETED;

		if (t->status != COLUMNAR_XID_COMMITTED ||
			!TransactionIdIsNormal(t->xid) ||
			TransactionIdPrecedes(t->xid, OldestXmin))
			continue;
		e = hash_search(rw.map, &t->rownum, HASH_FIND, NULL);
		if (e == NULL || e->new_row == 0)
			continue;			/* row was dropped anyway */
		if (t->state == COLUMNAR_ROW_UPDATED && t->next_row == 0)
			state = COLUMNAR_ROW_UPDATED;	/* moved to another partition */
		else if (t->state == COLUMNAR_ROW_UPDATED)
		{
			RewriteMapEntry *n = hash_search(rw.map, &t->next_row, HASH_FIND, NULL);

			if (n && n->new_row != 0)
			{
				state = COLUMNAR_ROW_UPDATED;
				next = n->new_row;
			}
		}
		columnar_insert_rewritten_tombstone(new_sid, e->new_row, state, next,
											t->xid);
	}
	columnar_rowstate_release(true);

	ExecDropSingleTupleTableSlot(slot);
	ExecDropSingleTupleTableSlot(hslot);
	MemoryContextDelete(cxt);

	/*
	 * Unfrozen xids now live in the new storage's metadata (preserved
	 * insert/delete xids and the rewrite xid itself, all >= OldestXmin), so
	 * relfrozenxid must not move past OldestXmin.  The freeze cutoff the
	 * caller computed is older than that; keep it.  Plain VACUUM advances
	 * relfrozenxid once the preserved xids are frozen.  No multixacts are
	 * stored in the table.
	 */
	if (!TransactionIdIsNormal(*xid_cutoff) ||
		TransactionIdFollows(*xid_cutoff, OldestXmin))
		*xid_cutoff = OldestXmin;
	*multi_cutoff = InvalidMultiXactId;
	*num_tuples = rw.kept;
	*tups_vacuumed = vacuumed;
	*tups_recently_dead = recently_dead;
}

/*
 * In lazy VACUUM, PROC_IN_VACUUM makes other backends ignore our xid and
 * xmin, so we must not do regular heap writes while it is set (see
 * vac_update_relstats).  Clear it before the first metadata write.
 */
static void
vacuum_allow_writes(void)
{
	if (MyProc->statusFlags & PROC_IN_VACUUM)
	{
		LWLockAcquire(ProcArrayLock, LW_EXCLUSIVE);
		MyProc->statusFlags &= ~PROC_IN_VACUUM;
		ProcGlobal->statusFlags[MyProc->pgxactoff] = MyProc->statusFlags;
		LWLockRelease(ProcArrayLock);
	}
}

/*
 * Plain VACUUM: fold deletions visible to everybody into the chunk group
 * bitmaps, remove unused lock anchors, freeze preserved xids, update
 * statistics and relfrozenxid, and truncate trailing space left behind by
 * aborted writers.  Deleted rows' data is only removed by VACUUM FULL.
 */
static void
columnar_relation_vacuum(Relation rel, const VacuumParams *params,
						 BufferAccessStrategy bstrategy)
{
	uint64		rows,
				deleted,
				max_end;
	uint64		folded;
	BlockNumber nblocks;
	TimestampTz start = GetCurrentTimestamp();
	int			elevel = (params->options & VACOPT_VERBOSE) ? INFO : DEBUG2;
	ColumnarStorage st;
	bool		excl;
	GlobalVisState *vistest = GlobalVisTestFor(rel);
	TransactionId min_xid = InvalidTransactionId;
	TransactionId newfrozen = InvalidTransactionId;
	ColumnarMetapage meta;

	columnar_get_storage(rel, &st);

	/*
	 * Anchors can only be removed while nobody can be locking rows, i.e.
	 * with a lock that conflicts with ROW SHARE.  Don't wait for it.
	 */
	excl = ConditionalLockRelation(rel, ExclusiveLock);
	folded = columnar_vacuum_rowstate(rel, &st, excl, vacuum_allow_writes,
									  &min_xid);
	if (excl)
		UnlockRelation(rel, ExclusiveLock);

	/* freeze preserved inserting transactions visible to everybody */
	if (st.storage_id != 0)
	{
		ColumnarStripe *stripes;
		int			n;

		stripes = columnar_load_stripes(&st, SnapshotSelf, &n);
		for (int i = 0; i < n; i++)
		{
			TransactionId x = stripes[i].insert_xid;

			if (!TransactionIdIsNormal(x))
				continue;
			if (GlobalVisTestIsRemovableXid(vistest, x, true))
			{
				vacuum_allow_writes();
				columnar_freeze_stripe_xid(st.storage_id, stripes[i].stripe_id);
			}
			else if (!TransactionIdIsValid(min_xid) ||
					 TransactionIdPrecedes(x, min_xid))
				min_xid = x;
		}
		pfree(stripes);
	}
	if (TransactionIdIsNormal(st.rewrite_xid))
	{
		if (GlobalVisTestIsRemovableXid(vistest, st.rewrite_xid, true))
			columnar_set_rewrite_xid(rel, InvalidFullTransactionId);
		else if (!TransactionIdIsValid(min_xid) ||
				 TransactionIdPrecedes(st.rewrite_xid, min_xid))
			min_xid = st.rewrite_xid;
	}

	columnar_cleanup_reservations(st.storage_id, vacuum_allow_writes);
	columnar_compute_live_stats(rel, &rows, &deleted, &max_end);

	if (params->truncate != VACOPTVALUE_DISABLED &&
		ConditionalLockRelation(rel, AccessExclusiveLock))
	{
		/* no writer can be in progress now; recompute under the lock */
		columnar_compute_live_stats(rel, &rows, &deleted, &max_end);
		if (columnar_read_metapage(rel, &meta) &&
			columnar_blocks_for_offset(max_end) < RelationGetNumberOfBlocks(rel))
		{
			BlockNumber before = RelationGetNumberOfBlocks(rel);

			columnar_truncate_storage(rel, max_end);
			ereport(elevel,
					(errmsg("\"%s\": truncated %u to %u pages",
							RelationGetRelationName(rel), before,
							RelationGetNumberOfBlocks(rel))));
		}
		UnlockRelation(rel, AccessExclusiveLock);
	}

	/*
	 * relfrozenxid is only set for tables rewritten by VACUUM FULL /
	 * CLUSTER, which may store unfrozen xids; advance it past everything we
	 * froze.
	 */
	if (TransactionIdIsNormal(rel->rd_rel->relfrozenxid))
	{
		newfrozen = GetOldestNonRemovableTransactionId(rel);
		if (TransactionIdIsValid(min_xid) &&
			TransactionIdPrecedes(min_xid, newfrozen))
			newfrozen = min_xid;
	}

	nblocks = RelationGetNumberOfBlocks(rel);
	vac_update_relstats(rel, nblocks, (double) (rows - deleted), 0, 0,
						rel->rd_rel->relhasindex, newfrozen,
						InvalidMultiXactId, NULL, NULL, false);
	if (columnar_read_metapage(rel, &meta))
		columnar_set_estimates(rel, rows - deleted, meta.rows_written);
	pgstat_report_vacuum(rel, (PgStat_Counter) (rows - deleted), 0, start);
	ereport(elevel,
			(errmsg("columnar table \"%s\": " UINT64_FORMAT " rows, " UINT64_FORMAT " deleted rows (" UINT64_FORMAT " newly folded), %u pages",
					RelationGetRelationName(rel), rows, deleted, folded, nblocks),
			 deleted > 0 ? errhint("Use VACUUM FULL to reclaim the space of deleted rows.") : 0));
}

/* ----------------------------------------------------------------
 * ANALYZE: physical blocks are mapped onto equal slices of the row
 * number space, so block sampling becomes row-range sampling.
 * ----------------------------------------------------------------
 */
static bool
columnar_scan_analyze_next_block(TableScanDesc sscan, ReadStream *stream)
{
	ColumnarScanDesc scan = (ColumnarScanDesc) sscan;
	Buffer		buf;
	BlockNumber blk;
	ColumnarMetapage meta;
	uint64		span;
	uint64		nblocks;

	buf = read_stream_next_buffer(stream, NULL);
	if (!BufferIsValid(buf))
		return false;
	blk = BufferGetBlockNumber(buf);
	ReleaseBuffer(buf);

	nblocks = Max(scan->analyze_nblocks, 1);
	if (!columnar_read_metapage(sscan->rs_rd, &meta))
	{
		scan->analyze_row = scan->analyze_row_end = 0;
		columnar_read_seek(scan->rs, 1, 1);
		return true;
	}
	span = meta.reserved_row_number - COLUMNAR_FIRST_ROW_NUMBER;
	scan->analyze_row = COLUMNAR_FIRST_ROW_NUMBER + span * blk / nblocks;
	scan->analyze_row_end = COLUMNAR_FIRST_ROW_NUMBER + span * (blk + 1) / nblocks;
	if (blk + 1 >= nblocks)
		scan->analyze_row_end = meta.reserved_row_number;
	columnar_read_seek(scan->rs, scan->analyze_row,
					   Max(scan->analyze_row_end, scan->analyze_row + 1));
	return true;
}

static bool
columnar_scan_analyze_next_tuple(TableScanDesc sscan,
								 double *liverows, double *deadrows,
								 TupleTableSlot *slot)
{
	ColumnarScanDesc scan = (ColumnarScanDesc) sscan;

	if (scan->analyze_row_end <= scan->analyze_row)
		return false;
	while (columnar_read_next_row(scan->rs, slot))
	{
		if (scan->rs->row_deleted)
		{
			*deadrows += 1;
			continue;
		}
		*liverows += 1;

		/* acquire_sample_rows() sorts the sample by t_self */
		if (TTS_IS_HEAPTUPLE(slot))
		{
			HeapTuple	tup = heap_form_tuple(slot->tts_tupleDescriptor,
											  slot->tts_values,
											  slot->tts_isnull);
			ItemPointerData tid = slot->tts_tid;

			tup->t_self = tid;
			tup->t_tableOid = RelationGetRelid(sscan->rs_rd);
			ExecStoreHeapTuple(tup, slot, true);
			slot->tts_tid = tid;
		}
		return true;
	}
	return false;
}

/* ----------------------------------------------------------------
 * Index builds
 * ----------------------------------------------------------------
 */
static double
columnar_index_build_range_scan(Relation table_rel, Relation index_rel,
								struct IndexInfo *index_info,
								bool allow_sync, bool anyvisible,
								bool progress, BlockNumber start_blockno,
								BlockNumber numblocks,
								IndexBuildCallback callback,
								void *callback_state, TableScanDesc scan)
{
	ColumnarScanDesc cscan;
	bool		own_scan = (scan == NULL);
	Snapshot	snapshot = NULL;
	bool		registered = false;
	EState	   *estate;
	ExprContext *econtext;
	ExprState  *predicate;
	TupleTableSlot *slot;
	Datum		values[INDEX_MAX_KEYS];
	bool		isnull[INDEX_MAX_KEYS];
	double		reltuples = 0;
	uint64		minrow = 0,
				maxrow = 0;

	if (index_rel->rd_rel->relam == BRIN_AM_OID)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("BRIN indexes are not supported on columnar tables")));

	if (own_scan)
	{
		if (can_write_metadata())
			columnar_flush_relation(table_rel);
		if (index_info->ii_Concurrent)
		{
			snapshot = RegisterSnapshot(GetTransactionSnapshot());
			registered = true;
		}
		else
			snapshot = SnapshotAny;
		scan = table_beginscan_strat(table_rel, snapshot, 0, NULL, true,
									 allow_sync);
	}
	cscan = (ColumnarScanDesc) scan;
	cscan->rs->report_deleted = true;
	if (numblocks != InvalidBlockNumber || start_blockno != 0)
	{
		minrow = (uint64) start_blockno * COLUMNAR_ROWS_PER_TID_BLOCK;
		if (numblocks != InvalidBlockNumber)
			maxrow = (uint64) (start_blockno + numblocks) * COLUMNAR_ROWS_PER_TID_BLOCK;
		else
			maxrow = PG_UINT64_MAX;
	}

	estate = CreateExecutorState();
	econtext = GetPerTupleExprContext(estate);
	slot = table_slot_create(table_rel, NULL);
	econtext->ecxt_scantuple = slot;
	predicate = ExecPrepareQual(index_info->ii_Predicate, estate);

	while (columnar_read_next_row(cscan->rs, slot))
	{
		uint64		rownum = columnar_tid_to_row(&slot->tts_tid);
		bool		alive = !cscan->rs->row_deleted;

		CHECK_FOR_INTERRUPTS();
		if (maxrow > 0 && (rownum < minrow || rownum >= maxrow))
			continue;
		if (alive)
			reltuples += 1;
		else if (!cscan->rs->ignore_masks)
			continue;

		MemoryContextReset(econtext->ecxt_per_tuple_memory);
		if (predicate != NULL && !ExecQual(predicate, econtext))
			continue;
		FormIndexDatum(index_info, slot, estate, values, isnull);
		callback(index_rel, &slot->tts_tid, values, isnull, alive,
				 callback_state);
	}

	/* like heap, we end the scan even if the caller passed it in */
	table_endscan(scan);
	if (registered)
		UnregisterSnapshot(snapshot);
	ExecDropSingleTupleTableSlot(slot);
	FreeExecutorState(estate);
	index_info->ii_ExpressionsState = NIL;
	index_info->ii_PredicateState = NULL;
	return reltuples;
}

/*
 * Second phase of CREATE INDEX CONCURRENTLY: insert rows that are visible
 * to snapshot but missing from the index.
 */
static void
columnar_index_validate_scan(Relation table_rel, Relation index_rel,
							 struct IndexInfo *index_info, Snapshot snapshot,
							 struct ValidateIndexState *state)
{
	TableScanDesc scan;
	ColumnarScanDesc cscan;
	EState	   *estate;
	ExprContext *econtext;
	ExprState  *predicate;
	TupleTableSlot *slot;
	Datum		values[INDEX_MAX_KEYS];
	bool		isnull[INDEX_MAX_KEYS];
	ItemPointerData indexcursor;
	bool		have_cursor = false;
	bool		tuplesort_empty = false;

	estate = CreateExecutorState();
	econtext = GetPerTupleExprContext(estate);
	slot = table_slot_create(table_rel, NULL);
	econtext->ecxt_scantuple = slot;
	predicate = ExecPrepareQual(index_info->ii_Predicate, estate);

	scan = table_beginscan_strat(table_rel, snapshot, 0, NULL, true, false);
	cscan = (ColumnarScanDesc) scan;
	while (columnar_read_next_row(cscan->rs, slot))
	{
		ItemPointerData tid = slot->tts_tid;
		bool		in_index = false;

		CHECK_FOR_INTERRUPTS();
		state->htups += 1;

		while (!tuplesort_empty &&
			   (!have_cursor || ItemPointerCompare(&indexcursor, &tid) < 0))
		{
			Datum		ts_val;
			bool		ts_isnull;

			tuplesort_empty = !tuplesort_getdatum(state->tuplesort, true,
												  false, &ts_val, &ts_isnull,
												  NULL);
			if (!tuplesort_empty)
			{
				itemptr_decode(&indexcursor, DatumGetInt64(ts_val));
				have_cursor = true;
			}
		}
		if (have_cursor && ItemPointerEquals(&indexcursor, &tid))
			in_index = true;
		if (in_index)
			continue;

		MemoryContextReset(econtext->ecxt_per_tuple_memory);
		if (predicate != NULL && !ExecQual(predicate, econtext))
			continue;
		FormIndexDatum(index_info, slot, estate, values, isnull);
		index_insert(index_rel, values, isnull, &tid, table_rel,
					 index_info->ii_Unique ? UNIQUE_CHECK_YES : UNIQUE_CHECK_NO,
					 false, index_info);
		state->tups_inserted += 1;
	}
	table_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);
	FreeExecutorState(estate);
	index_info->ii_ExpressionsState = NIL;
	index_info->ii_PredicateState = NULL;
}

/* ----------------------------------------------------------------
 * Miscellaneous
 * ----------------------------------------------------------------
 */
static uint64
columnar_relation_size(Relation rel, ForkNumber forkNumber)
{
	uint64		nblocks = 0;

	if (forkNumber != InvalidForkNumber)
		return (uint64) smgrnblocks(RelationGetSmgr(rel), forkNumber) * BLCKSZ;
	for (int i = 0; i <= MAX_FORKNUM; i++)
		if (smgrexists(RelationGetSmgr(rel), i))
			nblocks += smgrnblocks(RelationGetSmgr(rel), i);
	return nblocks * BLCKSZ;
}

static bool
columnar_relation_needs_toast_table(Relation rel)
{
	return false;
}

/*
 * Planner estimates must be cheap: use the counters in the metapage (rows
 * written since the last VACUUM plus the live rows it counted) instead of
 * reading stripe metadata.
 */
static void
columnar_relation_estimate_size(Relation rel, int32 *attr_widths,
								BlockNumber *pages, double *tuples,
								double *allvisfrac)
{
	ColumnarMetapage meta;

	*pages = smgrnblocks(RelationGetSmgr(rel), MAIN_FORKNUM);
	*tuples = 0;
	*allvisfrac = 0;
	if (*pages > 0 && columnar_read_metapage(rel, &meta))
	{
		uint64		since = meta.rows_written >= meta.est_rows_written ?
			meta.rows_written - meta.est_rows_written : 0;

		*tuples = (double) (meta.est_live_rows + since);
	}
}

/* ----------------------------------------------------------------
 * Bitmap heap scans
 * ----------------------------------------------------------------
 */
static bool
columnar_scan_bitmap_next_tuple(TableScanDesc sscan, TupleTableSlot *slot,
								bool *recheck, uint64 *lossy_pages,
								uint64 *exact_pages)
{
	ColumnarScanDesc scan = (ColumnarScanDesc) sscan;

	for (;;)
	{
		if (!scan->have_block || scan->cur_offset >= scan->noffsets)
		{
			if (!tbm_iterate(&sscan->st.rs_tbmiterator, &scan->tbmres))
				return false;
			scan->have_block = true;
			scan->cur_offset = 0;
			if (scan->tbmres.lossy)
			{
				scan->noffsets = COLUMNAR_ROWS_PER_TID_BLOCK;
				for (int i = 0; i < scan->noffsets; i++)
					scan->offsets[i] = i + 1;
				(*lossy_pages)++;
			}
			else
			{
				scan->noffsets = tbm_extract_page_tuple(&scan->tbmres,
														scan->offsets,
														MaxHeapTuplesPerPage);
				(*exact_pages)++;
			}
			scan->tbm_lossy = scan->tbmres.lossy;
		}
		*recheck = scan->tbmres.recheck || scan->tbm_lossy;
		while (scan->cur_offset < scan->noffsets)
		{
			ItemPointerData tid;

			ItemPointerSet(&tid, scan->tbmres.blockno,
						   scan->offsets[scan->cur_offset++]);
			if (columnar_fetch_row(scan->fetcher, columnar_tid_to_row(&tid),
								   sscan->rs_snapshot, slot, NULL))
			{
				pgstat_count_heap_fetch(sscan->rs_rd);
				return true;
			}
		}
	}
}

/* ----------------------------------------------------------------
 * TABLESAMPLE: TID blocks (groups of MaxHeapTuplesPerPage row numbers)
 * play the role of pages.
 * ----------------------------------------------------------------
 */
static bool
columnar_scan_sample_next_block(TableScanDesc sscan,
								struct SampleScanState *scanstate)
{
	ColumnarScanDesc scan = (ColumnarScanDesc) sscan;
	TsmRoutine *tsm = scanstate->tsmroutine;
	BlockNumber blk;

	if (scan->sample_nblocks == 0)
		return false;
	if (tsm->NextSampleBlock)
		blk = tsm->NextSampleBlock(scanstate, scan->sample_nblocks);
	else if (scan->sample_block == InvalidBlockNumber)
		blk = 0;
	else
		blk = scan->sample_block + 1;
	if (!BlockNumberIsValid(blk) || blk >= scan->sample_nblocks)
	{
		scan->sample_block = InvalidBlockNumber;
		return false;
	}
	scan->sample_block = blk;
	return true;
}

static bool
columnar_scan_sample_next_tuple(TableScanDesc sscan,
								struct SampleScanState *scanstate,
								TupleTableSlot *slot)
{
	ColumnarScanDesc scan = (ColumnarScanDesc) sscan;
	TsmRoutine *tsm = scanstate->tsmroutine;

	for (;;)
	{
		OffsetNumber off;
		ItemPointerData tid;

		CHECK_FOR_INTERRUPTS();
		off = tsm->NextSampleTuple(scanstate, scan->sample_block,
								   COLUMNAR_ROWS_PER_TID_BLOCK);
		if (!OffsetNumberIsValid(off))
		{
			ExecClearTuple(slot);
			return false;
		}
		ItemPointerSet(&tid, scan->sample_block, off);
		if (columnar_fetch_row(scan->fetcher, columnar_tid_to_row(&tid),
							   sscan->rs_snapshot, slot, NULL))
			return true;
	}
}

/* ----------------------------------------------------------------
 * The routine table
 * ----------------------------------------------------------------
 */
static const TableAmRoutine columnar_am_methods = {
	.type = T_TableAmRoutine,

	.slot_callbacks = columnar_slot_callbacks,

	.scan_begin = columnar_scan_begin,
	.scan_end = columnar_scan_end,
	.scan_rescan = columnar_scan_rescan,
	.scan_getnextslot = columnar_scan_getnextslot,

	.parallelscan_estimate = columnar_parallelscan_estimate,
	.parallelscan_initialize = columnar_parallelscan_initialize,
	.parallelscan_reinitialize = columnar_parallelscan_reinitialize,

	.index_fetch_begin = columnar_index_fetch_begin,
	.index_fetch_reset = columnar_index_fetch_reset,
	.index_fetch_end = columnar_index_fetch_end,
	.index_fetch_tuple = columnar_index_fetch_tuple,

	.tuple_fetch_row_version = columnar_fetch_row_version,
	.tuple_tid_valid = columnar_tuple_tid_valid,
	.tuple_get_latest_tid = columnar_tuple_get_latest_tid,
	.tuple_satisfies_snapshot = columnar_tuple_satisfies_snapshot,
	.index_delete_tuples = columnar_index_delete_tuples,

	.tuple_insert = columnar_tuple_insert,
	.tuple_insert_speculative = columnar_tuple_insert_speculative,
	.tuple_complete_speculative = columnar_tuple_complete_speculative,
	.multi_insert = columnar_multi_insert,
	.tuple_delete = columnar_tuple_delete,
	.tuple_update = columnar_tuple_update,
	.tuple_lock = columnar_tuple_lock,
	.finish_bulk_insert = columnar_finish_bulk_insert,

	.relation_set_new_filelocator = columnar_relation_set_new_filelocator,
	.relation_nontransactional_truncate = columnar_relation_nontransactional_truncate,
	.relation_copy_data = columnar_relation_copy_data,
	.relation_copy_for_cluster = columnar_relation_copy_for_cluster,
	.relation_vacuum = columnar_relation_vacuum,
	.scan_analyze_next_block = columnar_scan_analyze_next_block,
	.scan_analyze_next_tuple = columnar_scan_analyze_next_tuple,
	.index_build_range_scan = columnar_index_build_range_scan,
	.index_validate_scan = columnar_index_validate_scan,

	.relation_size = columnar_relation_size,
	.relation_needs_toast_table = columnar_relation_needs_toast_table,

	.relation_estimate_size = columnar_relation_estimate_size,

	.scan_bitmap_next_tuple = columnar_scan_bitmap_next_tuple,
	.scan_sample_next_block = columnar_scan_sample_next_block,
	.scan_sample_next_tuple = columnar_scan_sample_next_tuple,
};

Datum
columnar_tableam_handler(PG_FUNCTION_ARGS)
{
	PG_RETURN_POINTER(&columnar_am_methods);
}

/* ----------------------------------------------------------------
 * Hooks
 * ----------------------------------------------------------------
 */
static void
columnar_ExecutorEnd(QueryDesc *queryDesc)
{
	CommandId	cid = InvalidCommandId;

	if (queryDesc->estate)
		cid = queryDesc->estate->es_output_cid;
	if (prev_ExecutorEnd)
		prev_ExecutorEnd(queryDesc);
	else
		standard_ExecutorEnd(queryDesc);
	if (cid != InvalidCommandId && can_write_metadata() &&
		IsTransactionState())
		columnar_flush_command(cid);
	if (IsTransactionState())
		columnar_rowstate_release(true);
}

static bool
metadata_installed(void)
{
	Oid			nsp = get_namespace_oid("aloha_columnar", true);

	return OidIsValid(nsp) &&
		OidIsValid(get_relname_relid("stripe", nsp)) &&
		OidIsValid(get_relname_relid("chunk_group", nsp)) &&
		OidIsValid(get_relname_relid("chunk", nsp)) &&
		OidIsValid(get_relname_relid("row_state", nsp)) &&
		OidIsValid(get_relname_relid("row_reservation", nsp)) &&
		OidIsValid(get_relname_relid("options", nsp));
}

/*
 * Remove the metadata of a columnar relation when it is dropped.  The
 * deletion is transactional, like the drop itself.
 */
static void
columnar_object_access(ObjectAccessType access, Oid classId, Oid objectId,
					   int subId, void *arg)
{
	if (prev_object_access)
		prev_object_access(access, classId, objectId, subId, arg);

	if (access == OAT_DROP && classId == RelationRelationId && subId == 0)
	{
		Relation	rel = try_relation_open(objectId, NoLock);

		if (rel == NULL)
			return;
		if (columnar_is_columnar_rel(rel))
		{
			columnar_discard_relation(objectId);
			columnar_reset_metadata_cache();
			if (metadata_installed())
			{
				columnar_delete_storage_metadata(columnar_storage_id_noerror(rel));
				columnar_delete_options(objectId);
			}
		}
		relation_close(rel, NoLock);
	}
}

Datum
pg_columnar_ddl_start(PG_FUNCTION_ARGS)
{
	/* loading the library installed the object access hook; that's all */
	if (!CALLED_AS_EVENT_TRIGGER(fcinfo))
		elog(ERROR, "not fired by event trigger manager");
	PG_RETURN_VOID();
}

static bool
check_compression(int *newval, void **extra, GucSource source)
{
	if (!columnar_compression_available(*newval))
	{
		GUC_check_errdetail("This server was built without support for \"%s\".",
							columnar_compression_name(*newval));
		return false;
	}
	return true;
}

void		_PG_init(void);

void
_PG_init(void)
{
#if defined(USE_ZSTD)
	columnar_compression = COLUMNAR_COMPRESSION_ZSTD;
#elif defined(USE_LZ4)
	columnar_compression = COLUMNAR_COMPRESSION_LZ4;
#else
	columnar_compression = COLUMNAR_COMPRESSION_PGLZ;
#endif

	DefineCustomEnumVariable("pg_columnar.compression",
							 "Compression method for newly written columnar stripes.",
							 NULL,
							 &columnar_compression,
							 columnar_compression,
							 compression_options,
							 PGC_USERSET, 0,
							 check_compression, NULL, NULL);
	DefineCustomIntVariable("pg_columnar.compression_level",
							"Compression level (used by zstd).",
							NULL,
							&columnar_compression_level,
							COLUMNAR_DEFAULT_COMPRESSION_LEVEL,
							1, COLUMNAR_MAX_COMPRESSION_LEVEL,
							PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_columnar.stripe_row_limit",
							"Maximum number of rows per columnar stripe.",
							NULL,
							&columnar_stripe_row_limit,
							COLUMNAR_DEFAULT_STRIPE_ROWS,
							COLUMNAR_MIN_STRIPE_ROWS, COLUMNAR_MAX_STRIPE_ROWS,
							PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_columnar.chunk_group_row_limit",
							"Number of rows per columnar chunk group.",
							NULL,
							&columnar_chunk_group_row_limit,
							COLUMNAR_DEFAULT_CHUNK_GROUP_ROWS,
							COLUMNAR_MIN_CHUNK_GROUP_ROWS,
							COLUMNAR_MAX_CHUNK_GROUP_ROWS,
							PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_columnar.enable_custom_scan",
							 "Use the columnar custom scan (projection and chunk group filtering).",
							 NULL,
							 &columnar_enable_custom_scan,
							 true,
							 PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_columnar.enable_chunk_group_filtering",
							 "Skip chunk groups whose min/max values cannot match the scan's quals.",
							 NULL,
							 &columnar_enable_chunk_group_filtering,
							 true,
							 PGC_USERSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_columnar.enable_parallel_scan",
							 "Allow parallel columnar custom scans.",
							 NULL,
							 &columnar_enable_parallel_scan,
							 true,
							 PGC_USERSET, 0, NULL, NULL, NULL);
	MarkGUCPrefixReserved("pg_columnar");

	columnar_writer_init();
	RegisterXactCallback(fetcher_cache_xact_callback, NULL);
	RegisterSubXactCallback(rowstate_subxact_callback, NULL);

	prev_ExecutorEnd = ExecutorEnd_hook;
	ExecutorEnd_hook = columnar_ExecutorEnd;
	prev_object_access = object_access_hook;
	object_access_hook = columnar_object_access;

	columnar_customscan_init();
}
