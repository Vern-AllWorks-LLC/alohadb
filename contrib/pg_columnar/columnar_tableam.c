/*-------------------------------------------------------------------------
 *
 * columnar_tableam.c
 *	  Table access method callbacks of pg_columnar, GUCs and hooks.
 *
 * Rows are identified by a row number that is encoded into a heap-like TID
 * (block = rownum / MaxHeapTuplesPerPage, offset = rownum % that + 1), so
 * ordinary btree/hash/GiST/GIN indexes work.  A row is visible if the
 * metadata row of its stripe is visible to the snapshot and its bit in the
 * chunk group's deleted-row mask (as seen by the snapshot) is clear.
 *
 * Copyright (c) 2025-2026, AlohaDB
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
#include "storage/read_stream.h"
#include "storage/smgr.h"
#include "utils/builtins.h"
#include "utils/guc.h"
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
	uint64		storage_id = columnar_storage_id(rel);

	for (c = fetcher_cache; c; c = c->next)
	{
		if (c->relid == RelationGetRelid(rel))
		{
			c->f->rel = rel;
			if (c->natts != RelationGetDescr(rel)->natts ||
				c->f->storage_id != storage_id)
			{
				columnar_fetcher_reset(c->f);
				c->natts = RelationGetDescr(rel)->natts;
			}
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
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PREPARE:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
			fetcher_cache = NULL;
			break;
		default:
			break;
	}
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
static const TupleTableSlotOps *
columnar_slot_callbacks(Relation relation)
{
	return &TTSOpsVirtual;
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
columnar_index_fetch_begin(Relation rel)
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

static void
columnar_tuple_get_latest_tid(TableScanDesc scan, ItemPointer tid)
{
	/* updates create new rows; there are no version chains to follow */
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
	uint64		storage_id = columnar_storage_id(rel);
	ColumnarStripe stripe;
	bool		have_stripe = false;
	int			checked = 0;

	for (int i = 0; i < delstate->ndeltids; i++)
	{
		TM_IndexDelete *d = &delstate->deltids[i];
		TM_IndexStatus *st = &delstate->status[d->id];
		uint64		rownum = columnar_tid_to_row(&d->tid);
		TransactionId xid;
		int			cg;
		int			bit;

		if (delstate->bottomup && (!st->promising || checked >= 64))
			continue;
		checked++;

		if (!(have_stripe && rownum >= stripe.first_row &&
			  rownum < stripe.first_row + stripe.row_count))
		{
			have_stripe = columnar_find_stripe(storage_id, rownum, SnapshotSelf,
											   &stripe, NULL);
			if (!have_stripe)
				continue;
		}
		cg = (rownum - stripe.first_row) / stripe.chunk_group_row_limit;
		bit = (rownum - stripe.first_row) % stripe.chunk_group_row_limit;
		if (columnar_mask_row_dead_to_all(rel, storage_id, &stripe, cg, bit,
										  &xid))
		{
			st->knowndeletable = true;
			if (TransactionIdIsValid(xid) &&
				(!TransactionIdIsValid(horizon) ||
				 TransactionIdFollows(xid, horizon)))
				horizon = xid;
		}
		else if (!delstate->bottomup)
			st->knowndeletable = false;
	}
	return horizon;
}

/* ----------------------------------------------------------------
 * Row modifications
 * ----------------------------------------------------------------
 */
static void
columnar_tuple_insert(Relation rel, TupleTableSlot *slot, CommandId cid,
					  int options, struct BulkInsertStateData *bistate)
{
	columnar_insert_slot(rel, slot, cid);
	pgstat_count_heap_insert(rel, 1);
}

static void
columnar_tuple_insert_speculative(Relation rel, TupleTableSlot *slot,
								  CommandId cid, int options,
								  struct BulkInsertStateData *bistate,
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
		columnar_abort_speculative(rel, &slot->tts_tid);
}

static void
columnar_multi_insert(Relation rel, TupleTableSlot **slots, int nslots,
					  CommandId cid, int options,
					  struct BulkInsertStateData *bistate)
{
	for (int i = 0; i < nslots; i++)
		columnar_insert_slot(rel, slots[i], cid);
	pgstat_count_heap_insert(rel, nslots);
}

static TM_Result
delete_row_internal(Relation rel, ItemPointer tid, CommandId cid,
					Snapshot snapshot, Snapshot crosscheck, bool wait,
					TM_FailureData *tmfd, bool is_update)
{
	ColumnarFetcher *f;
	uint64		rownum = columnar_tid_to_row(tid);
	ColumnarStripe stripe;
	TM_Result	res;

	flush_if_buffered(rel, tid);
	f = get_cached_fetcher(rel);
	if (f->storage_id == 0 ||
		(!columnar_find_stripe(f->storage_id, rownum, snapshot, &stripe, NULL) &&
		 !columnar_find_stripe(f->storage_id, rownum, SnapshotSelf, &stripe, NULL)))
		return TM_Invisible;

	if (crosscheck != InvalidSnapshot)
	{
		ColumnarStripe tmp;

		if (!columnar_find_stripe(f->storage_id, rownum, crosscheck, &tmp, NULL))
		{
			tmfd->ctid = *tid;
			tmfd->xmax = InvalidTransactionId;
			tmfd->cmax = InvalidCommandId;
			tmfd->traversed = false;
			return TM_Updated;
		}
	}

	res = columnar_modify_mask(rel, f->storage_id, &stripe, rownum, cid,
							   snapshot, is_update, false, LockTupleExclusive,
							   wait ? LockWaitBlock : LockWaitSkip, tmfd);
	if (res == TM_WouldBlock)
		res = TM_BeingModified;
	if (res == TM_Ok)
		pgstat_count_heap_delete(rel);
	return res;
}

/* run per-row work in a short-lived memory context */
static TM_Result
delete_row(Relation rel, ItemPointer tid, CommandId cid, Snapshot snapshot,
		   Snapshot crosscheck, bool wait, TM_FailureData *tmfd,
		   bool is_update)
{
	MemoryContext tmp = AllocSetContextCreate(CurrentMemoryContext,
											  "columnar row modification",
											  ALLOCSET_SMALL_SIZES);
	MemoryContext old = MemoryContextSwitchTo(tmp);
	TM_Result	res;

	res = delete_row_internal(rel, tid, cid, snapshot, crosscheck, wait, tmfd,
							  is_update);
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);
	return res;
}

static TM_Result
columnar_tuple_delete(Relation rel, ItemPointer tid, CommandId cid,
					  Snapshot snapshot, Snapshot crosscheck, bool wait,
					  TM_FailureData *tmfd, bool changingPart)
{
	return delete_row(rel, tid, cid, snapshot, crosscheck, wait, tmfd, false);
}

static TM_Result
columnar_tuple_update(Relation rel, ItemPointer otid, TupleTableSlot *slot,
					  CommandId cid, Snapshot snapshot, Snapshot crosscheck,
					  bool wait, TM_FailureData *tmfd,
					  LockTupleMode *lockmode,
					  TU_UpdateIndexes *update_indexes)
{
	TM_Result	res;

	*lockmode = LockTupleExclusive;
	*update_indexes = TU_None;
	res = delete_row(rel, otid, cid, snapshot, crosscheck, wait, tmfd, true);
	if (res != TM_Ok)
		return res;
	columnar_insert_slot(rel, slot, cid);
	*update_indexes = TU_All;
	return TM_Ok;
}

static TM_Result
tuple_lock_internal(Relation rel, ItemPointer tid, Snapshot snapshot,
					TupleTableSlot *slot, CommandId cid, LockTupleMode mode,
					LockWaitPolicy wait_policy, TM_FailureData *tmfd)
{
	ColumnarFetcher *f;
	uint64		rownum = columnar_tid_to_row(tid);
	ColumnarStripe stripe;
	TM_Result	res;

	flush_if_buffered(rel, tid);
	f = get_cached_fetcher(rel);
	tmfd->traversed = false;
	if (!columnar_fetch_row_any(f, rownum, slot, &stripe))
		return TM_Invisible;

	if (snapshot && IsMVCCSnapshot(snapshot))
	{
		ColumnarStripe tmp;
		TransactionId xmin = InvalidTransactionId;

		if (!columnar_find_stripe(f->storage_id, rownum, snapshot, &tmp, NULL) &&
			columnar_find_stripe(f->storage_id, rownum, SnapshotSelf, &tmp, &xmin) &&
			TransactionIdIsCurrentTransactionId(xmin))
			ereport(ERROR,
					(errcode(ERRCODE_CARDINALITY_VIOLATION),
					 errmsg("command cannot affect row a second time"),
					 errhint("Ensure that no rows proposed for insertion within the same command have duplicate constrained values.")));
	}

	res = columnar_modify_mask(rel, f->storage_id, &stripe, rownum, cid,
							   snapshot, false, true, mode, wait_policy, tmfd);
	if (res == TM_Ok)
		ExecMaterializeSlot(slot);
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
							  wait_policy, tmfd);
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);
	return res;
}

static void
columnar_finish_bulk_insert(Relation rel, int options)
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
 * VACUUM FULL / CLUSTER: copy the live rows into the new storage, which
 * drops deleted rows and rebuilds full-size stripes.
 */
static void
columnar_relation_copy_for_cluster(Relation OldTable, Relation NewTable,
								   Relation OldIndex, bool use_sort,
								   TransactionId OldestXmin,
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
	ColumnarReadState *rs;
	TupleTableSlot *slot = MakeSingleTupleTableSlot(desc, &TTSOpsVirtual);
	TupleTableSlot *hslot = MakeSingleTupleTableSlot(desc, &TTSOpsHeapTuple);
	Tuplesortstate *ts = NULL;
	CommandId	cid = GetCurrentCommandId(true);
	uint64		total = 0;
	uint64		deleted = 0;
	double		kept = 0;

	columnar_flush_relation(OldTable);
	columnar_compute_live_stats(OldTable, &total, &deleted, NULL);

	if (OldIndex != NULL)
		ts = tuplesort_begin_cluster(desc, OldIndex, maintenance_work_mem,
									 NULL, TUPLESORT_NONE);

	rs = columnar_begin_read(OldTable, SnapshotSelf, NULL, cxt);
	while (columnar_read_next_row(rs, slot))
	{
		CHECK_FOR_INTERRUPTS();
		if (ts)
		{
			HeapTuple	tup = ExecCopySlotHeapTuple(slot);

			tuplesort_putheaptuple(ts, tup);
			heap_freetuple(tup);
		}
		else
			columnar_insert_slot(NewTable, slot, cid);
		kept++;
	}
	columnar_end_read(rs);

	if (ts)
	{
		HeapTuple	tup;

		tuplesort_performsort(ts);
		while ((tup = tuplesort_getheaptuple(ts, true)) != NULL)
		{
			CHECK_FOR_INTERRUPTS();
			ExecStoreHeapTuple(tup, hslot, false);
			columnar_insert_slot(NewTable, hslot, cid);
		}
		tuplesort_end(ts);
	}
	columnar_flush_relation(NewTable);

	ExecDropSingleTupleTableSlot(slot);
	ExecDropSingleTupleTableSlot(hslot);
	MemoryContextDelete(cxt);

	*xid_cutoff = InvalidTransactionId;
	*multi_cutoff = InvalidMultiXactId;
	*num_tuples = kept;
	*tups_vacuumed = (total > kept) ? (double) (total - kept) : 0;
	*tups_recently_dead = 0;
}

/*
 * Plain VACUUM: update statistics and truncate trailing space left behind
 * by aborted writers.  Deleted rows are only removed by VACUUM FULL.
 */
static void
columnar_relation_vacuum(Relation rel, struct VacuumParams *params,
						 BufferAccessStrategy bstrategy)
{
	uint64		rows,
				deleted,
				max_end;
	BlockNumber nblocks;
	TimestampTz start = GetCurrentTimestamp();
	int			elevel = (params->options & VACOPT_VERBOSE) ? INFO : DEBUG2;

	columnar_compute_live_stats(rel, &rows, &deleted, &max_end);
	columnar_cleanup_reservations(columnar_storage_id(rel));

	if (params->truncate != VACOPTVALUE_DISABLED &&
		ConditionalLockRelation(rel, AccessExclusiveLock))
	{
		ColumnarMetapage meta;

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

	nblocks = RelationGetNumberOfBlocks(rel);
	vac_update_relstats(rel, nblocks, (double) (rows - deleted), 0, 0,
						rel->rd_rel->relhasindex, InvalidTransactionId,
						InvalidMultiXactId, NULL, NULL, false);
	pgstat_report_vacuum(RelationGetRelid(rel), rel->rd_rel->relisshared,
						 (PgStat_Counter) (rows - deleted), 0, start);
	ereport(elevel,
			(errmsg("columnar table \"%s\": " UINT64_FORMAT " rows, " UINT64_FORMAT " deleted rows, %u pages",
					RelationGetRelationName(rel), rows, deleted, nblocks),
			 deleted > 0 ? errhint("Use VACUUM FULL to remove deleted rows.") : 0));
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
columnar_scan_analyze_next_tuple(TableScanDesc sscan, TransactionId OldestXmin,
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

static void
columnar_relation_estimate_size(Relation rel, int32 *attr_widths,
								BlockNumber *pages, double *tuples,
								double *allvisfrac)
{
	uint64		rows = 0;
	uint64		storage_id = columnar_storage_id(rel);
	ColumnarStripe *stripes;
	int			n;

	*pages = smgrnblocks(RelationGetSmgr(rel), MAIN_FORKNUM);
	stripes = columnar_load_stripes(storage_id, SnapshotSelf, &n);
	for (int i = 0; i < n; i++)
		rows += stripes[i].row_count;
	pfree(stripes);
	*tuples = (double) rows;
	*allvisfrac = 0;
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
}

static bool
metadata_installed(void)
{
	Oid			nsp = get_namespace_oid("aloha_columnar", true);

	return OidIsValid(nsp) &&
		OidIsValid(get_relname_relid("stripe", nsp)) &&
		OidIsValid(get_relname_relid("chunk_group", nsp)) &&
		OidIsValid(get_relname_relid("chunk", nsp)) &&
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

	prev_ExecutorEnd = ExecutorEnd_hook;
	ExecutorEnd_hook = columnar_ExecutorEnd;
	prev_object_access = object_access_hook;
	object_access_hook = columnar_object_access;

	columnar_customscan_init();
}
