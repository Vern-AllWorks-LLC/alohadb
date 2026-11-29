/*-------------------------------------------------------------------------
 *
 * columnar_reader.c
 *	  Reading pg_columnar stripes: sequential scans with column projection
 *	  and chunk-group skipping, and random access by row number.
 *
 * Copyright (c) 2025-2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/columnar_reader.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/nbtree.h"
#include "access/xact.h"
#include "miscadmin.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"

#include "pg_columnar.h"

static void load_stripe(ColumnarReadState *rs);

int
columnar_chunk_group_rows(ColumnarStripe *stripe, int cg)
{
	uint64		start = (uint64) cg * stripe->chunk_group_row_limit;

	if (start >= stripe->row_count)
		return 0;
	return (int) Min((uint64) stripe->chunk_group_row_limit,
					 stripe->row_count - start);
}

/*
 * Decode a chunk into values/nulls arrays of nrows entries.  Datums of
 * pass-by-reference types point into "data", which must stay valid.
 */
void
columnar_decode_chunk(Form_pg_attribute attr, const char *exists,
					  uint32 exists_len, const char *data, uint32 data_len,
					  int nrows, Datum *values, bool *nulls)
{
	uint32		off = 0;

	for (int i = 0; i < nrows; i++)
	{
		const char *p;

		if (exists_len > 0 && !(exists[i / 8] & (1 << (i % 8))))
		{
			values[i] = (Datum) 0;
			nulls[i] = true;
			continue;
		}
		if (off >= data_len)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: chunk of column \"%s\" is truncated",
							NameStr(attr->attname))));
		off = att_align_pointer(off, attr->attalign, attr->attlen, data + off);
		p = data + off;
		values[i] = fetchatt(attr, p);
		nulls[i] = false;
		off = att_addlength_pointer(off, attr->attlen, p);
		if (off > data_len)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: chunk of column \"%s\" is corrupt",
							NameStr(attr->attname))));
	}
}

/*
 * Read and decode the needed columns of one chunk group into out, allocated
 * in the current memory context.
 */
void
columnar_load_chunk_group(Relation rel, TupleDesc tupdesc,
						  ColumnarStripe *stripe,
						  ColumnarChunk *chunks, int cg, bool *needed,
						  ColumnarChunkGroupData *out,
						  BufferAccessStrategy strategy)
{
	int			natts = tupdesc->natts;
	int			nrows = columnar_chunk_group_rows(stripe, cg);

	out->nrows = nrows;
	out->values = palloc0(sizeof(Datum *) * Max(natts, 1));
	out->nulls = palloc0(sizeof(bool *) * Max(natts, 1));

	for (int a = 0; a < natts; a++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, a);
		ColumnarChunk *c;
		Datum	   *vals;
		bool	   *nulls;

		if (needed && !needed[a])
			continue;
		vals = palloc(sizeof(Datum) * Max(nrows, 1));
		nulls = palloc(sizeof(bool) * Max(nrows, 1));
		out->values[a] = vals;
		out->nulls[a] = nulls;

		if (attr->attisdropped)
		{
			memset(nulls, true, sizeof(bool) * nrows);
			continue;
		}
		if (a >= stripe->column_count)
		{
			/* column added after the stripe was written */
			bool		isnull;
			Datum		d = getmissingattr(tupdesc, a + 1, &isnull);

			for (int i = 0; i < nrows; i++)
			{
				vals[i] = d;
				nulls[i] = isnull;
			}
			continue;
		}

		c = &chunks[cg * natts + a];
		if (!c->present)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: missing chunk metadata for column %d of stripe " UINT64_FORMAT,
							a + 1, stripe->stripe_id)));
		if (c->value_count == 0)
		{
			memset(nulls, true, sizeof(bool) * nrows);
			continue;
		}
		{
			uint64		base = stripe->file_offset + c->chunk_offset;
			char	   *exists = NULL;
			char	   *stored;
			char	   *raw;

			if (c->exists_length > 0)
			{
				exists = palloc(c->exists_length);
				columnar_read_bytes(rel, base, exists, c->exists_length,
									strategy);
			}
			stored = palloc(Max(c->value_length, 1));
			columnar_read_bytes(rel, base + c->exists_length, stored,
								c->value_length, strategy);
			if (c->compression == COLUMNAR_COMPRESSION_NONE)
				raw = stored;
			else
			{
				raw = palloc(c->value_raw_length);
				columnar_decompress(c->compression, stored, c->value_length,
									raw, c->value_raw_length);
				pfree(stored);
			}
			columnar_decode_chunk(attr, exists, c->exists_length, raw,
								  c->value_raw_length, nrows, vals, nulls);
		}
	}
}

/* ----------------------------------------------------------------
 * Sequential reading
 * ----------------------------------------------------------------
 */
ColumnarReadState *
columnar_begin_read(Relation rel, Snapshot snapshot, bool *needed,
					MemoryContext cxt)
{
	MemoryContext old = MemoryContextSwitchTo(cxt);
	ColumnarReadState *rs = palloc0(sizeof(ColumnarReadState));
	int			natts = RelationGetDescr(rel)->natts;

	rs->rel = rel;
	rs->snapshot = snapshot;
	rs->natts = natts;
	rs->tupdesc = RelationGetDescr(rel);
	rs->needed = palloc(sizeof(bool) * Max(natts, 1));
	for (int a = 0; a < natts; a++)
		rs->needed[a] = needed ? needed[a] : true;
	rs->ignore_masks = (snapshot == NULL ||
						snapshot->snapshot_type == SNAPSHOT_ANY);
	rs->storage_id = columnar_storage_id(rel);
	rs->stripes = columnar_load_stripes(rs->storage_id, snapshot, &rs->nstripes);
	rs->cur_stripe = -1;
	rs->stripe_cxt = AllocSetContextCreate(cxt, "columnar stripe",
										   ALLOCSET_DEFAULT_SIZES);
	rs->cg_cxt = AllocSetContextCreate(cxt, "columnar chunk group",
									   ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(old);
	return rs;
}

void
columnar_set_skip_keys(ColumnarReadState *rs, ColumnarSkipKey *keys,
					   int nkeys)
{
	rs->skip_keys = keys;
	rs->nskip_keys = nkeys;
}

void
columnar_rescan_read(ColumnarReadState *rs)
{
	rs->stripe_pos = 0;
	rs->cur_stripe = -1;
	rs->range_done = false;
	MemoryContextReset(rs->stripe_cxt);
	MemoryContextReset(rs->cg_cxt);
	rs->chunks = NULL;
	rs->masks = NULL;
	rs->cg.nrows = 0;
}

/*
 * Restrict reading to row numbers [lo, hi) and position at lo, keeping the
 * currently loaded stripe and chunk group if they can be reused.
 */
void
columnar_read_seek(ColumnarReadState *rs, uint64 lo, uint64 hi)
{
	int			low = 0,
				high = rs->nstripes;
	int			idx;
	ColumnarStripe *s;
	int			target_cg;
	int			start_r;

	rs->min_row = lo;
	rs->max_row = Max(hi, lo + 1);
	rs->range_done = false;

	/* first stripe whose end is beyond lo */
	while (low < high)
	{
		int			mid = (low + high) / 2;

		if (rs->stripes[mid].first_row + rs->stripes[mid].row_count <= lo)
			low = mid + 1;
		else
			high = mid;
	}
	idx = low;
	if (idx >= rs->nstripes || rs->stripes[idx].first_row >= rs->max_row)
	{
		rs->range_done = true;
		return;
	}
	s = &rs->stripes[idx];
	if (lo <= s->first_row)
	{
		target_cg = 0;
		start_r = 0;
	}
	else
	{
		target_cg = (lo - s->first_row) / s->chunk_group_row_limit;
		start_r = (lo - s->first_row) % s->chunk_group_row_limit;
	}

	if (rs->cur_stripe == idx && rs->cur_cg == target_cg && rs->cg.nrows > 0)
		rs->cur_row = start_r;
	else
	{
		if (rs->cur_stripe != idx)
		{
			rs->cur_stripe = idx;
			load_stripe(rs);
		}
		rs->cur_cg = target_cg - 1;
		rs->cg.nrows = 0;
		rs->cur_row = 0;
	}
	rs->stripe_pos = idx + 1;
}

void
columnar_end_read(ColumnarReadState *rs)
{
	MemoryContextDelete(rs->stripe_cxt);
	MemoryContextDelete(rs->cg_cxt);
}

/*
 * Can chunk group cg of the current stripe contain matching rows?
 */
static bool
chunk_group_may_match(ColumnarReadState *rs, int cg)
{
	for (int k = 0; k < rs->nskip_keys; k++)
	{
		ColumnarSkipKey *key = &rs->skip_keys[k];
		int			a = key->attno - 1;
		ColumnarChunk *c;

		if (a >= rs->stripes[rs->cur_stripe].column_count)
			continue;
		c = &rs->chunks[cg * rs->natts + a];
		if (!c->present)
			continue;
		if (c->value_count == 0)
			return false;		/* all NULL: no strict operator matches */
		if (!c->has_minmax)
			continue;

		if (key->have_le &&
			!DatumGetBool(FunctionCall2Coll(&key->le_fn, key->collation,
											c->min_value, key->value)))
			return false;
		if (key->have_ge &&
			!DatumGetBool(FunctionCall2Coll(&key->ge_fn, key->collation,
											c->max_value, key->value)))
			return false;
	}
	return true;
}

static bool
claim_next_stripe(ColumnarReadState *rs)
{
	int			idx;

	if (rs->parallel_next)
		idx = (int) pg_atomic_fetch_add_u64(rs->parallel_next, 1);
	else
		idx = rs->stripe_pos++;
	if (idx >= rs->nstripes ||
		(rs->max_row > 0 && rs->stripes[idx].first_row >= rs->max_row))
	{
		rs->cur_stripe = -1;
		rs->range_done = rs->max_row > 0;
		return false;
	}
	rs->cur_stripe = idx;
	return true;
}

static void
load_stripe(ColumnarReadState *rs)
{
	ColumnarStripe *s = &rs->stripes[rs->cur_stripe];
	MemoryContext old;
	TupleDesc	tupdesc = rs->tupdesc;
	bool	   *chunk_needed;

	MemoryContextReset(rs->stripe_cxt);
	old = MemoryContextSwitchTo(rs->stripe_cxt);

	/* metadata for decoded columns and for columns used by skip keys */
	chunk_needed = palloc(sizeof(bool) * Max(rs->natts, 1));
	for (int a = 0; a < rs->natts; a++)
		chunk_needed[a] = rs->needed[a];
	for (int k = 0; k < rs->nskip_keys; k++)
		chunk_needed[rs->skip_keys[k].attno - 1] = true;

	rs->chunks = palloc(sizeof(ColumnarChunk) *
						Max(s->chunk_group_count, 1) * Max(rs->natts, 1));
	columnar_load_chunks(rs->storage_id, s, tupdesc, chunk_needed, -1,
						 rs->chunks);
	if (!rs->ignore_masks || rs->report_deleted)
		rs->masks = columnar_load_masks(rs->storage_id, s,
										rs->ignore_masks ? SnapshotSelf : rs->snapshot);
	else
		rs->masks = NULL;
	MemoryContextSwitchTo(old);
	rs->cur_cg = -1;
	rs->cg.nrows = 0;
	rs->cur_row = 0;
}

/*
 * Advance to the next chunk group that may contain rows; returns false at
 * the end of the stripe.
 */
static bool
next_chunk_group(ColumnarReadState *rs)
{
	ColumnarStripe *s = &rs->stripes[rs->cur_stripe];

	for (;;)
	{
		int			cg = rs->cur_cg + 1;
		int			nrows;
		MemoryContext old;

		if (cg >= s->chunk_group_count)
			return false;
		rs->cur_cg = cg;
		nrows = columnar_chunk_group_rows(s, cg);

		/* row range restriction (analyze, tid range) */
		if (rs->max_row > 0)
		{
			uint64		lo = s->first_row + (uint64) cg * s->chunk_group_row_limit;

			if (lo + nrows <= rs->min_row || lo >= rs->max_row)
				continue;
		}

		/* entirely deleted? */
		if (rs->masks && rs->masks[cg] && !rs->ignore_masks &&
			columnar_count_deleted(rs->masks[cg], nrows) == (uint64) nrows)
			continue;

		if (rs->nskip_keys > 0 && columnar_enable_chunk_group_filtering &&
			!chunk_group_may_match(rs, cg))
		{
			rs->chunk_groups_removed++;
			if (rs->shared_removed)
				pg_atomic_fetch_add_u64(rs->shared_removed, 1);
			continue;
		}

		MemoryContextReset(rs->cg_cxt);
		old = MemoryContextSwitchTo(rs->cg_cxt);
		columnar_load_chunk_group(rs->rel, rs->tupdesc, s, rs->chunks, cg,
								  rs->needed, &rs->cg, NULL);
		MemoryContextSwitchTo(old);
		rs->cur_row = 0;
		return true;
	}
}

/*
 * Return the next visible row in slot (virtual).  Columns that are not
 * needed are returned as NULL.
 */
bool
columnar_read_next_row(ColumnarReadState *rs, TupleTableSlot *slot)
{
	int			natts = slot->tts_tupleDescriptor->natts;

	/*
	 * Decode with the slot's descriptor: during ALTER TABLE rewrites the
	 * relcache already has the new descriptor while the data is old.
	 */
	if (!rs->tupdesc_set)
	{
		if (slot->tts_tupleDescriptor->natts == rs->natts)
			rs->tupdesc = slot->tts_tupleDescriptor;
		rs->tupdesc_set = true;
	}
	if (rs->range_done)
		return false;

	for (;;)
	{
		ColumnarStripe *s;
		uint64		rownum;
		int			r;

		CHECK_FOR_INTERRUPTS();

		if (rs->cur_stripe < 0 || rs->cur_row >= rs->cg.nrows)
		{
			if (rs->cur_stripe >= 0 && next_chunk_group(rs))
				continue;
			/* next stripe */
			for (;;)
			{
				if (!claim_next_stripe(rs))
					return false;
				load_stripe(rs);
				if (next_chunk_group(rs))
					break;
			}
			continue;
		}

		s = &rs->stripes[rs->cur_stripe];
		r = rs->cur_row++;
		rownum = s->first_row + (uint64) rs->cur_cg * s->chunk_group_row_limit + r;
		if (rs->max_row > 0)
		{
			if (rownum >= rs->max_row)
			{
				/* keep the decoded chunk group for the next seek */
				rs->cur_row--;
				rs->range_done = true;
				return false;
			}
			if (rownum < rs->min_row)
				continue;
		}

		rs->row_deleted = rs->masks && columnar_mask_test(rs->masks[rs->cur_cg], r);
		if (rs->row_deleted && !rs->ignore_masks)
			continue;

		ExecClearTuple(slot);
		for (int a = 0; a < natts; a++)
		{
			if (a < rs->natts && rs->cg.values[a])
			{
				slot->tts_values[a] = rs->cg.values[a][r];
				slot->tts_isnull[a] = rs->cg.nulls[a][r];
			}
			else
			{
				slot->tts_values[a] = (Datum) 0;
				slot->tts_isnull[a] = true;
			}
		}
		ExecStoreVirtualTuple(slot);
		columnar_row_to_tid(rownum, &slot->tts_tid);
		slot->tts_tableOid = RelationGetRelid(rs->rel);
		return true;
	}
}

/* ----------------------------------------------------------------
 * Random access
 * ----------------------------------------------------------------
 */
ColumnarFetcher *
columnar_fetcher_create(Relation rel)
{
	MemoryContext cxt = AllocSetContextCreate(CurrentMemoryContext,
											  "columnar fetcher",
											  ALLOCSET_DEFAULT_SIZES);
	ColumnarFetcher *f = MemoryContextAllocZero(cxt, sizeof(ColumnarFetcher));

	f->rel = rel;
	f->cxt = cxt;
	f->mask_cxt = AllocSetContextCreate(cxt, "columnar fetcher mask",
										ALLOCSET_SMALL_SIZES);
	for (int i = 0; i < COLUMNAR_FETCH_CACHE_SIZE; i++)
		f->cache[i].cxt = AllocSetContextCreate(cxt, "columnar fetcher chunk group",
												ALLOCSET_DEFAULT_SIZES);
	f->tmp_cxt = AllocSetContextCreate(cxt, "columnar fetcher temp",
									   ALLOCSET_SMALL_SIZES);
	f->storage_id = columnar_storage_id(rel);
	return f;
}

void
columnar_fetcher_reset(ColumnarFetcher *f)
{
	f->have_stripe = false;
	f->have_mask = false;
	f->mask = NULL;
	f->cg = NULL;
	MemoryContextReset(f->mask_cxt);
	for (int i = 0; i < COLUMNAR_FETCH_CACHE_SIZE; i++)
	{
		f->cache[i].valid = false;
		MemoryContextReset(f->cache[i].cxt);
	}
	f->storage_id = columnar_storage_id(f->rel);
}

void
columnar_fetcher_destroy(ColumnarFetcher *f)
{
	MemoryContextDelete(f->cxt);
}

static bool
same_mvcc_snapshot(Snapshot cached, TransactionId xmin, TransactionId xmax,
				   CommandId curcid, Snapshot snapshot)
{
	return cached == snapshot && IsMVCCSnapshot(snapshot) &&
		snapshot->xmin == xmin && snapshot->xmax == xmax &&
		snapshot->curcid == curcid;
}

/*
 * Decode chunk group cg of the cached stripe (all columns).
 */
static void
fetcher_load_cg(ColumnarFetcher *f, int cg)
{
	MemoryContext old;
	ColumnarChunk *chunks;
	TupleDesc	tupdesc = RelationGetDescr(f->rel);
	ColumnarCachedChunkGroup *victim = NULL;

	/* decoded data never changes, so cached entries stay valid */
	for (int i = 0; i < COLUMNAR_FETCH_CACHE_SIZE; i++)
	{
		ColumnarCachedChunkGroup *e = &f->cache[i];

		if (e->valid && e->stripe_id == f->stripe.stripe_id && e->cg_index == cg)
		{
			e->last_used = ++f->use_counter;
			f->cg = &e->cg;
			return;
		}
		if (victim == NULL || !e->valid ||
			(victim->valid && e->last_used < victim->last_used))
			victim = e;
	}

	victim->valid = false;
	MemoryContextReset(victim->cxt);
	old = MemoryContextSwitchTo(victim->cxt);
	chunks = palloc(sizeof(ColumnarChunk) * Max(f->stripe.chunk_group_count, 1) *
					Max(tupdesc->natts, 1));
	columnar_load_chunks(f->storage_id, &f->stripe, tupdesc, NULL, cg, chunks);
	columnar_load_chunk_group(f->rel, tupdesc, &f->stripe, chunks, cg, NULL,
							  &victim->cg, NULL);
	MemoryContextSwitchTo(old);
	victim->valid = true;
	victim->stripe_id = f->stripe.stripe_id;
	victim->cg_index = cg;
	victim->last_used = ++f->use_counter;
	f->cg = &victim->cg;
}

static void
fetcher_store_row(ColumnarFetcher *f, int r, uint64 rownum,
				  TupleTableSlot *slot)
{
	int			natts = slot->tts_tupleDescriptor->natts;

	ExecClearTuple(slot);
	for (int a = 0; a < natts; a++)
	{
		if (f->cg && f->cg->values && a < RelationGetDescr(f->rel)->natts &&
			f->cg->values[a])
		{
			slot->tts_values[a] = f->cg->values[a][r];
			slot->tts_isnull[a] = f->cg->nulls[a][r];
		}
		else
		{
			slot->tts_values[a] = (Datum) 0;
			slot->tts_isnull[a] = true;
		}
	}
	ExecStoreVirtualTuple(slot);
	columnar_row_to_tid(rownum, &slot->tts_tid);
	slot->tts_tableOid = RelationGetRelid(f->rel);
}

/*
 * Fetch row rownum if it is visible to snapshot.  For a dirty snapshot,
 * xmin/xmax are set to in-progress inserter/deleter like heap does.
 */
static bool fetch_row_internal(ColumnarFetcher *f, uint64 rownum,
							   Snapshot snapshot, TupleTableSlot *slot,
							   bool *all_dead);

bool
columnar_fetch_row(ColumnarFetcher *f, uint64 rownum, Snapshot snapshot,
				   TupleTableSlot *slot, bool *all_dead)
{
	MemoryContext old;
	bool		result;

	MemoryContextReset(f->tmp_cxt);
	old = MemoryContextSwitchTo(f->tmp_cxt);
	result = fetch_row_internal(f, rownum, snapshot, slot, all_dead);
	MemoryContextSwitchTo(old);
	return result;
}

static bool
fetch_row_internal(ColumnarFetcher *f, uint64 rownum, Snapshot snapshot,
				   TupleTableSlot *slot, bool *all_dead)
{
	bool		dirty = snapshot->snapshot_type == SNAPSHOT_DIRTY;
	bool		any = (snapshot->snapshot_type == SNAPSHOT_ANY ||
					   snapshot->snapshot_type == SNAPSHOT_NON_VACUUMABLE);
	TransactionId inserter = InvalidTransactionId;
	TransactionId deleter = InvalidTransactionId;
	int			cg;
	int			r;

	if (all_dead)
		*all_dead = false;
	if (dirty)
	{
		snapshot->xmin = InvalidTransactionId;
		snapshot->xmax = InvalidTransactionId;
		snapshot->speculativeToken = 0;
	}

	/* our own unflushed rows */
	if (columnar_buffered_row_owned(RelationGetRelid(f->rel), rownum))
		return columnar_fetch_buffered_row(f->rel, rownum, snapshot, slot);

	if (f->storage_id == 0)
		f->storage_id = columnar_storage_id(f->rel);
	if (f->storage_id == 0)
		return false;

	/* locate the stripe */
	if (!(f->have_stripe &&
		  rownum >= f->stripe.first_row &&
		  rownum < f->stripe.first_row + f->stripe.row_count &&
		  same_mvcc_snapshot(f->stripe_snapshot, f->stripe_snap_xmin,
							 f->stripe_snap_xmax, f->stripe_snap_curcid,
							 snapshot)))
	{
		ColumnarStripe stripe;
		bool		found;

		f->have_stripe = false;
		if (dirty)
		{
			SnapshotData d;

			InitDirtySnapshot(d);
			found = columnar_find_stripe(f->storage_id, rownum, &d, &stripe, NULL);
			inserter = d.xmin;
			if (!found)
			{
				TransactionId xid;

				/* maybe it's an unflushed row of an in-progress writer */
				if (columnar_row_reserved_in_progress(f->storage_id, rownum, &xid) &&
					!TransactionIdIsCurrentTransactionId(xid))
				{
					snapshot->xmin = xid;
					/* pretend the row is visible; the caller will wait */
					ExecClearTuple(slot);
					for (int a = 0; a < slot->tts_tupleDescriptor->natts; a++)
					{
						slot->tts_values[a] = (Datum) 0;
						slot->tts_isnull[a] = true;
					}
					ExecStoreVirtualTuple(slot);
					columnar_row_to_tid(rownum, &slot->tts_tid);
					slot->tts_tableOid = RelationGetRelid(f->rel);
					return true;
				}
			}
		}
		else
			found = columnar_find_stripe(f->storage_id, rownum,
										 any ? SnapshotSelf : snapshot, &stripe,
										 NULL);
		if (!found)
			return false;
		if (stripe.stripe_id != f->stripe.stripe_id)
			f->have_mask = false;
		f->stripe = stripe;
		f->have_stripe = true;
		if (IsMVCCSnapshot(snapshot))
		{
			f->stripe_snapshot = snapshot;
			f->stripe_snap_xmin = snapshot->xmin;
			f->stripe_snap_xmax = snapshot->xmax;
			f->stripe_snap_curcid = snapshot->curcid;
		}
		else
			f->stripe_snapshot = NULL;
	}

	cg = (rownum - f->stripe.first_row) / f->stripe.chunk_group_row_limit;
	r = (rownum - f->stripe.first_row) % f->stripe.chunk_group_row_limit;

	fetcher_load_cg(f, cg);

	/* deleted? */
	if (!any)
	{
		if (!(f->have_mask && f->mask_stripe_id == f->stripe.stripe_id &&
			  f->mask_cg == cg &&
			  same_mvcc_snapshot(f->mask_snapshot, f->mask_snap_xmin,
								 f->mask_snap_xmax, f->mask_snap_curcid,
								 snapshot)))
		{
			bytea	   *mask = columnar_load_mask(f->storage_id, &f->stripe, cg,
												  snapshot, &deleter, r, NULL);

			f->mask = NULL;
			MemoryContextReset(f->mask_cxt);
			if (mask)
			{
				f->mask = MemoryContextAlloc(f->mask_cxt, VARSIZE_ANY(mask));
				memcpy(f->mask, mask, VARSIZE_ANY(mask));
			}
			if (IsMVCCSnapshot(snapshot))
			{
				f->have_mask = true;
				f->mask_stripe_id = f->stripe.stripe_id;
				f->mask_cg = cg;
				f->mask_snapshot = snapshot;
				f->mask_snap_xmin = snapshot->xmin;
				f->mask_snap_xmax = snapshot->xmax;
				f->mask_snap_curcid = snapshot->curcid;
			}
			else
				f->have_mask = false;
		}
		if (columnar_mask_test(f->mask, r))
		{
			if (all_dead)
			{
				TransactionId xid;

				*all_dead = columnar_mask_row_dead_to_all(f->rel, f->storage_id,
														  &f->stripe, cg, r, &xid);
			}
			return false;
		}
	}

	if (dirty)
	{
		if (TransactionIdIsValid(inserter) &&
			!TransactionIdIsCurrentTransactionId(inserter))
			snapshot->xmin = inserter;
		if (TransactionIdIsValid(deleter))
			snapshot->xmax = deleter;
	}

	fetcher_store_row(f, r, rownum, slot);
	return true;
}

/*
 * Fetch a row regardless of deletion (used by tuple_lock and friends).
 * Visibility of the stripe is checked against SnapshotSelf.
 */
bool
columnar_fetch_row_any(ColumnarFetcher *f, uint64 rownum,
					   TupleTableSlot *slot, ColumnarStripe *stripe_out)
{
	ColumnarStripe stripe;
	int			cg;
	int			r;

	if (f->storage_id == 0)
		f->storage_id = columnar_storage_id(f->rel);
	if (!columnar_find_stripe(f->storage_id, rownum, SnapshotSelf, &stripe, NULL))
		return false;
	if (!f->have_stripe || stripe.stripe_id != f->stripe.stripe_id)
		f->have_mask = false;
	f->stripe = stripe;
	f->have_stripe = true;
	f->stripe_snapshot = NULL;
	cg = (rownum - stripe.first_row) / stripe.chunk_group_row_limit;
	r = (rownum - stripe.first_row) % stripe.chunk_group_row_limit;
	fetcher_load_cg(f, cg);
	fetcher_store_row(f, r, rownum, slot);
	if (stripe_out)
		*stripe_out = stripe;
	return true;
}
