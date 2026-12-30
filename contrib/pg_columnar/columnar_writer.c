/*-------------------------------------------------------------------------
 *
 * columnar_writer.c
 *	  Buffered stripe writer for pg_columnar.
 *
 * Inserted rows are collected in a per-(relation, subtransaction, command)
 * write buffer.  Row numbers (and hence TIDs) are handed out immediately
 * from a range reserved in the metapage, so indexes can be maintained as
 * usual.  Every chunk_group_row_limit rows the buffered values of each
 * column are encoded and compressed; when the stripe is full, at the end
 * of the inserting statement, before the relation is read in the same
 * transaction, and at commit, the stripe is written out and registered in
 * the metadata tables.
 *
 * A buffer is registered under the command id of the statement that filled
 * it, so the usual heap visibility rules apply to its rows inside the
 * inserting transaction.  If a buffer of a parent subtransaction has to be
 * flushed from inside a subtransaction (because the subtransaction reads
 * the relation), its registration is remembered and redone in the parent
 * should the subtransaction abort.
 *
 * While a buffer is open and the relation has indexes, its reserved row
 * range is recorded in aloha_columnar.row_reservation so that unique checks
 * of other backends find the in-progress inserter and wait for it.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/columnar_writer.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_type.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/datum.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/typcache.h"

#include "pg_columnar.h"

typedef struct EncodedChunk
{
	char	   *exists;
	uint32		exists_len;
	char	   *data;
	uint32		data_len;		/* stored length */
	uint32		raw_len;
	int			compression;
	uint32		value_count;
	bytea	   *min;
	bytea	   *max;
	Oid			minmax_type;
	Oid			minmax_collation;
} EncodedChunk;

typedef struct WriteBuffer
{
	Oid			relid;
	uint64		storage_id;
	SubTransactionId owner;
	CommandId	cid;
	TransactionId insert_xid;	/* preserved inserter (rewrites) or invalid */
	ColumnarOptions opts;
	TupleDesc	tupdesc;
	int			natts;

	uint64		first_row;
	uint64		nrows;			/* rows assigned so far */
	uint64		reserved;		/* row numbers reserved so far */

	MemoryContext cxt;
	MemoryContext cg_cxt;

	/* completed chunk groups: done[cg * natts + att] */
	EncodedChunk *done;
	int			ncg_done;
	int			done_cap;
	Size		done_bytes;

	/* current chunk group */
	Datum	  **values;
	bool	  **nulls;
	int			cur_rows;
	Size		cur_bytes;

	/* comparison support for min/max, per attribute */
	FmgrInfo   *cmp;
	bool	   *has_cmp;

	/* speculative inserts that were killed, as row offsets in the stripe */
	uint32	   *dead;
	int			ndead;
	int			dead_cap;

	bool		has_reservation;
	ItemPointerData reservation_tid;

	struct WriteBuffer *next;
} WriteBuffer;

typedef struct TrackedRegistration
{
	ColumnarStripeRegistration *reg;
	bool		has_reservation;
	ItemPointerData reservation_tid;
	struct TrackedRegistration *next;
} TrackedRegistration;

static WriteBuffer *write_buffers = NULL;
static TrackedRegistration *tracked_regs = NULL;
static bool writer_callbacks_registered = false;

static void flush_buffer(Relation rel, WriteBuffer *wb);

/* ----------------------------------------------------------------
 * Chunk encoding
 * ----------------------------------------------------------------
 */

/*
 * Encode the values of one column of a chunk group.  NULLs are recorded in
 * an "exists" bitmap (only emitted when there is at least one NULL); the
 * non-NULL values are laid out like the data area of a heap tuple, so the
 * standard alignment macros decode them.
 */
void
columnar_encode_chunk(Form_pg_attribute attr, Datum *values, bool *nulls,
					  int nrows, StringInfo exists, StringInfo data)
{
	bool		anynull = false;
	static const char zeros[16] = {0};

	for (int i = 0; i < nrows; i++)
		if (nulls[i])
		{
			anynull = true;
			break;
		}
	if (anynull)
	{
		int			nbytes = (nrows + 7) / 8;

		enlargeStringInfo(exists, nbytes);
		memset(exists->data + exists->len, 0, nbytes);
		for (int i = 0; i < nrows; i++)
			if (!nulls[i])
				exists->data[exists->len + i / 8] |= (1 << (i % 8));
		exists->len += nbytes;
	}

	for (int i = 0; i < nrows; i++)
	{
		Datum		v = values[i];
		Size		off;

		if (nulls[i])
			continue;

		if (attr->attlen == -1)
		{
			struct varlena *p = (struct varlena *) DatumGetPointer(v);

			if (VARATT_IS_SHORT(p))
			{
				appendBinaryStringInfo(data, (char *) p, VARSIZE_SHORT(p));
				continue;
			}
			if (VARATT_CAN_MAKE_SHORT(p))
			{
				Size		len = VARATT_CONVERTED_SHORT_SIZE(p);
				char		hdr = 0;

				SET_VARSIZE_1B(&hdr, len);
				appendBinaryStringInfo(data, &hdr, 1);
				appendBinaryStringInfo(data, VARDATA(p), len - 1);
				continue;
			}
			off = att_align_nominal(data->len, attr->attalign);
			appendBinaryStringInfo(data, zeros, off - data->len);
			appendBinaryStringInfo(data, (char *) p, VARSIZE(p));
		}
		else if (attr->attlen == -2)
		{
			char	   *s = DatumGetCString(v);

			appendBinaryStringInfo(data, s, strlen(s) + 1);
		}
		else
		{
			off = att_align_nominal(data->len, attr->attalign);
			appendBinaryStringInfo(data, zeros, off - data->len);
			if (attr->attbyval)
			{
				char		buf[sizeof(Datum)];

				store_att_byval(buf, v, attr->attlen);
				appendBinaryStringInfo(data, buf, attr->attlen);
			}
			else
				appendBinaryStringInfo(data, DatumGetPointer(v), attr->attlen);
		}
	}
}

/* ----------------------------------------------------------------
 * Buffer management
 * ----------------------------------------------------------------
 */
static void
alloc_cg_arrays(WriteBuffer *wb)
{
	MemoryContext old = MemoryContextSwitchTo(wb->cxt);

	wb->values = palloc(sizeof(Datum *) * wb->natts);
	wb->nulls = palloc(sizeof(bool *) * wb->natts);
	for (int a = 0; a < wb->natts; a++)
	{
		wb->values[a] = palloc(sizeof(Datum) * wb->opts.chunk_group_row_limit);
		wb->nulls[a] = palloc(sizeof(bool) * wb->opts.chunk_group_row_limit);
	}
	MemoryContextSwitchTo(old);
}

static WriteBuffer *
create_buffer(Relation rel, CommandId cid, TransactionId insert_xid,
			  uint64 reservation_hint)
{
	MemoryContext cxt;
	MemoryContext old;
	WriteBuffer *wb;
	TupleDesc	desc = RelationGetDescr(rel);

	cxt = AllocSetContextCreate(TopTransactionContext, "columnar write buffer",
								ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(cxt);
	wb = palloc0(sizeof(WriteBuffer));
	wb->cxt = cxt;
	wb->cg_cxt = AllocSetContextCreate(cxt, "columnar chunk group values",
									   ALLOCSET_DEFAULT_SIZES);
	wb->relid = RelationGetRelid(rel);
	wb->owner = GetCurrentSubTransactionId();
	wb->cid = cid;
	wb->insert_xid = insert_xid;
	wb->tupdesc = CreateTupleDescCopy(desc);
	wb->natts = desc->natts;
	columnar_get_options(wb->relid, &wb->opts);
	wb->cmp = palloc0(sizeof(FmgrInfo) * Max(wb->natts, 1));
	wb->has_cmp = palloc0(sizeof(bool) * Max(wb->natts, 1));
	for (int a = 0; a < wb->natts; a++)
	{
		Form_pg_attribute attr = TupleDescAttr(desc, a);
		TypeCacheEntry *tce;

		if (attr->attisdropped)
			continue;
		tce = lookup_type_cache(attr->atttypid, TYPECACHE_CMP_PROC_FINFO);
		if (OidIsValid(tce->cmp_proc_finfo.fn_oid))
		{
			fmgr_info_copy(&wb->cmp[a], &tce->cmp_proc_finfo, cxt);
			wb->has_cmp[a] = true;
		}
	}
	wb->done_cap = 4;
	wb->done = palloc0(sizeof(EncodedChunk) * wb->done_cap * Max(wb->natts, 1));
	MemoryContextSwitchTo(old);
	alloc_cg_arrays(wb);

	wb->storage_id = columnar_ensure_metapage(rel);
	/*
	 * Start with a small reservation and grow it while nobody else reserves
	 * after us, so that single-row statements don't burn through the row
	 * number space.
	 */
	wb->reserved = Min((uint64) wb->opts.stripe_row_limit,
					   Max(reservation_hint, COLUMNAR_INITIAL_RESERVATION));
	wb->first_row = columnar_reserve_rows(rel, wb->reserved);

	if (rel->rd_rel->relhasindex)
	{
		columnar_insert_reservation(wb->storage_id, wb->first_row,
									wb->reserved, &wb->reservation_tid);
		wb->has_reservation = true;
	}

	wb->next = write_buffers;
	write_buffers = wb;
	return wb;
}

static void
unlink_buffer(WriteBuffer *wb)
{
	WriteBuffer **p;

	for (p = &write_buffers; *p; p = &(*p)->next)
	{
		if (*p == wb)
		{
			*p = wb->next;
			break;
		}
	}
	MemoryContextDelete(wb->cxt);
}

/*
 * Encode and compress the current chunk group.
 */
static void
finish_chunk_group(WriteBuffer *wb)
{
	MemoryContext old;
	int			n = wb->cur_rows;

	if (n == 0)
		return;

	old = MemoryContextSwitchTo(wb->cxt);
	if (wb->ncg_done == wb->done_cap)
	{
		int			newcap = wb->done_cap * 2;

		wb->done = repalloc(wb->done, sizeof(EncodedChunk) * newcap * wb->natts);
		memset(wb->done + wb->done_cap * wb->natts, 0,
			   sizeof(EncodedChunk) * (newcap - wb->done_cap) * wb->natts);
		wb->done_cap = newcap;
	}

	for (int a = 0; a < wb->natts; a++)
	{
		Form_pg_attribute attr = TupleDescAttr(wb->tupdesc, a);
		EncodedChunk *ec = &wb->done[wb->ncg_done * wb->natts + a];
		StringInfoData exists;
		StringInfoData data;
		char	   *comp;
		uint32		complen;
		int			used;
		uint32		count = 0;

		if (attr->attisdropped)
			continue;

		initStringInfo(&exists);
		initStringInfo(&data);
		columnar_encode_chunk(attr, wb->values[a], wb->nulls[a], n,
							  &exists, &data);
		for (int i = 0; i < n; i++)
			if (!wb->nulls[a][i])
				count++;
		ec->value_count = count;

		if (count == 0)
		{
			/* all NULL: nothing stored */
			ec->exists_len = 0;
			ec->data_len = ec->raw_len = 0;
			ec->compression = COLUMNAR_COMPRESSION_NONE;
			pfree(exists.data);
			pfree(data.data);
			continue;
		}

		ec->exists = exists.data;
		ec->exists_len = exists.len;
		ec->raw_len = data.len;
		comp = columnar_compress(wb->opts.compression,
								 wb->opts.compression_level,
								 data.data, data.len, &complen, &used);
		if (comp)
		{
			ec->data = comp;
			ec->data_len = complen;
			ec->compression = used;
			pfree(data.data);
		}
		else
		{
			ec->data = data.data;
			ec->data_len = data.len;
			ec->compression = COLUMNAR_COMPRESSION_NONE;
		}
		wb->done_bytes += ec->exists_len + ec->data_len;

		/* min / max */
		if (wb->has_cmp[a])
		{
			Datum		minv = (Datum) 0,
						maxv = (Datum) 0;
			bool		have = false;
			Oid			coll = attr->attcollation;

			for (int i = 0; i < n; i++)
			{
				Datum		v = wb->values[a][i];

				if (wb->nulls[a][i])
					continue;
				if (!have)
				{
					minv = maxv = v;
					have = true;
					continue;
				}
				if (DatumGetInt32(FunctionCall2Coll(&wb->cmp[a], coll, v, minv)) < 0)
					minv = v;
				if (DatumGetInt32(FunctionCall2Coll(&wb->cmp[a], coll, v, maxv)) > 0)
					maxv = v;
			}
			if (have)
			{
				ec->min = columnar_serialize_datum(minv, attr);
				ec->max = columnar_serialize_datum(maxv, attr);
				if (ec->min == NULL || ec->max == NULL)
					ec->min = ec->max = NULL;
				ec->minmax_type = attr->atttypid;
				ec->minmax_collation = coll;
			}
		}
	}
	MemoryContextSwitchTo(old);

	wb->ncg_done++;
	wb->cur_rows = 0;
	wb->cur_bytes = 0;
	MemoryContextReset(wb->cg_cxt);
}

static ColumnarStripeRegistration *
copy_registration(ColumnarStripeRegistration *reg)
{
	MemoryContext old = MemoryContextSwitchTo(TopTransactionContext);
	ColumnarStripeRegistration *c = palloc(sizeof(ColumnarStripeRegistration));
	int			ncg = reg->stripe.chunk_group_count;
	int			n = ncg * reg->natts;

	*c = *reg;
	c->chunks = palloc(sizeof(ColumnarChunk) * Max(n, 1));
	memcpy(c->chunks, reg->chunks, sizeof(ColumnarChunk) * n);
	c->minmax_bytes = palloc0(sizeof(bytea *) * Max(n * 2, 1));
	for (int i = 0; i < n * 2; i++)
		if (reg->minmax_bytes[i])
			c->minmax_bytes[i] = (bytea *) datumCopy(PointerGetDatum(reg->minmax_bytes[i]), false, -1);
	c->masks = palloc(sizeof(bytea *) * Max(ncg, 1));
	for (int i = 0; i < ncg; i++)
		c->masks[i] = (bytea *) datumCopy(PointerGetDatum(reg->masks[i]), false, -1);
	MemoryContextSwitchTo(old);
	return c;
}

/*
 * Write a buffer's stripe and register it.
 */
static void
flush_buffer(Relation rel, WriteBuffer *wb)
{
	ColumnarStripeRegistration reg;
	ColumnarStripe *s = &reg.stripe;
	int			ncg;
	int			natts = wb->natts;
	uint64		offset;
	uint64		length = 0;
	uint64		raw = 0;
	SubTransactionId cur = GetCurrentSubTransactionId();
	MemoryContext old;

	finish_chunk_group(wb);
	ncg = wb->ncg_done;
	if (wb->nrows == 0)
	{
		unlink_buffer(wb);
		return;
	}

	old = MemoryContextSwitchTo(wb->cxt);
	memset(&reg, 0, sizeof(reg));
	reg.relid = wb->relid;
	reg.storage_id = wb->storage_id;
	reg.natts = natts;
	reg.cid = wb->cid;
	reg.owner_subid = wb->owner;
	reg.reg_subid = cur;
	reg.chunks = palloc0(sizeof(ColumnarChunk) * Max(ncg * natts, 1));
	reg.minmax_bytes = palloc0(sizeof(bytea *) * Max(ncg * natts * 2, 1));
	reg.masks = palloc(sizeof(bytea *) * Max(ncg, 1));

	/* layout: column-major, each chunk = [exists][values] */
	for (int a = 0; a < natts; a++)
	{
		for (int cg = 0; cg < ncg; cg++)
		{
			EncodedChunk *ec = &wb->done[cg * natts + a];
			ColumnarChunk *c = &reg.chunks[cg * natts + a];

			if (TupleDescAttr(wb->tupdesc, a)->attisdropped)
				continue;
			c->present = true;
			c->chunk_offset = length;
			c->exists_length = ec->exists_len;
			c->value_length = ec->data_len;
			c->value_raw_length = ec->raw_len;
			c->compression = ec->compression;
			c->compression_level = wb->opts.compression_level;
			c->value_count = ec->value_count;
			c->minmax_type = ec->minmax_type;
			c->minmax_collation = ec->minmax_collation;
			reg.minmax_bytes[(cg * natts + a) * 2] = ec->min;
			reg.minmax_bytes[(cg * natts + a) * 2 + 1] = ec->max;
			length += ec->exists_len + ec->data_len;
			raw += ec->exists_len + ec->raw_len;
		}
	}

	s->first_row = wb->first_row;
	s->row_count = wb->nrows;
	s->data_length = length;
	s->raw_length = raw;
	s->column_count = natts;
	s->chunk_group_row_limit = wb->opts.chunk_group_row_limit;
	s->chunk_group_count = ncg;
	s->insert_xid = wb->insert_xid;

	for (int cg = 0; cg < ncg; cg++)
	{
		int			nbytes = columnar_mask_bytes(columnar_chunk_group_rows(s, cg));
		bytea	   *m = palloc0(VARHDRSZ + nbytes);

		SET_VARSIZE(m, VARHDRSZ + nbytes);
		reg.masks[cg] = m;
	}
	for (int i = 0; i < wb->ndead; i++)
	{
		uint32		k = wb->dead[i];

		columnar_deleted_set((uint8 *) VARDATA(reg.masks[k / s->chunk_group_row_limit]),
							 k % s->chunk_group_row_limit);
	}
	MemoryContextSwitchTo(old);

	/* write the data */
	columnar_reserve_stripe(rel, length, wb->nrows, &offset, &s->stripe_id);
	s->file_offset = offset;
	for (int a = 0; a < natts; a++)
	{
		for (int cg = 0; cg < ncg; cg++)
		{
			EncodedChunk *ec = &wb->done[cg * natts + a];
			ColumnarChunk *c = &reg.chunks[cg * natts + a];

			if (!c->present)
				continue;
			if (ec->exists_len)
				columnar_write_bytes(rel, offset + c->chunk_offset,
									 ec->exists, ec->exists_len);
			if (ec->data_len)
				columnar_write_bytes(rel, offset + c->chunk_offset + ec->exists_len,
									 ec->data, ec->data_len);
		}
	}

	/* and the metadata */
	columnar_register_stripe(&reg);
	if (wb->owner != cur)
	{
		TrackedRegistration *t = MemoryContextAlloc(TopTransactionContext,
													sizeof(TrackedRegistration));

		t->reg = copy_registration(&reg);
		t->has_reservation = wb->has_reservation;
		t->reservation_tid = wb->reservation_tid;
		t->next = tracked_regs;
		tracked_regs = t;
	}
	/*
	 * The reservation row is left behind: once we commit, the stripe row
	 * covers the range, and VACUUM removes reservations of finished
	 * transactions.  (It can't be deleted in the command that inserted it.)
	 */
	unlink_buffer(wb);
}

/*
 * Redo registrations lost by a subtransaction abort.
 */
static void
process_pending_registrations(Oid relid)
{
	SubTransactionId cur = GetCurrentSubTransactionId();

	for (TrackedRegistration *t = tracked_regs; t; t = t->next)
	{
		if (t->reg->reg_subid != InvalidSubTransactionId)
			continue;
		if (OidIsValid(relid) && t->reg->relid != relid)
			continue;
		t->reg->reg_subid = cur;
		columnar_register_stripe(t->reg);
	}
	/* drop entries that are now owned by the registering subxact */
	{
		TrackedRegistration **p = &tracked_regs;

		while (*p)
		{
			if ((*p)->reg->reg_subid == (*p)->reg->owner_subid)
				*p = (*p)->next;
			else
				p = &(*p)->next;
		}
	}
}

/* ----------------------------------------------------------------
 * Public entry points
 * ----------------------------------------------------------------
 */
void
columnar_insert_slot(Relation rel, TupleTableSlot *slot, CommandId cid)
{
	columnar_insert_slot_xid(rel, slot, cid, InvalidTransactionId);
}

/*
 * Insert a row.  A valid insert_xid (VACUUM FULL / CLUSTER only) is recorded
 * as the inserting transaction of the stripe the row ends up in; rows with
 * different insert_xid never share a stripe.
 */
void
columnar_insert_slot_xid(Relation rel, TupleTableSlot *slot, CommandId cid,
						 TransactionId insert_xid)
{
	WriteBuffer *wb = NULL;
	SubTransactionId cur = GetCurrentSubTransactionId();
	Oid			relid = RelationGetRelid(rel);
	MemoryContext old;
	int			row;
	uint64		rownum;
	uint64		hint = 0;

	if (tracked_regs)
		process_pending_registrations(relid);

	for (WriteBuffer *b = write_buffers; b; b = b->next)
	{
		if (b->relid == relid && b->owner == cur)
		{
			wb = b;
			break;
		}
	}
	if (wb && (wb->cid != cid ||
			   !TransactionIdEquals(wb->insert_xid, insert_xid) ||
			   wb->natts != RelationGetDescr(rel)->natts))
	{
		flush_buffer(rel, wb);
		wb = NULL;
	}
	if (wb && wb->nrows >= wb->reserved)
	{
		/* grow the reservation if it is still at the end of the space */
		uint64		more = Min(wb->reserved,
							   (uint64) wb->opts.stripe_row_limit - wb->reserved);

		if (more > 0 &&
			columnar_extend_rows(rel, wb->first_row + wb->reserved, more))
		{
			if (wb->has_reservation)
			{
				ItemPointerData tid;

				columnar_insert_reservation(wb->storage_id,
											wb->first_row + wb->reserved,
											more, &tid);
			}
			wb->reserved += more;
		}
		else
		{
			/* another writer got in between: start a new, bigger stripe */
			hint = wb->reserved * 2;
			flush_buffer(rel, wb);
			wb = NULL;
		}
	}
	if (wb == NULL)
		wb = create_buffer(rel, cid, insert_xid, hint);

	slot_getallattrs(slot);

	old = MemoryContextSwitchTo(wb->cg_cxt);
	row = wb->cur_rows;
	for (int a = 0; a < wb->natts; a++)
	{
		Form_pg_attribute attr = TupleDescAttr(wb->tupdesc, a);

		if (attr->attisdropped || a >= slot->tts_tupleDescriptor->natts ||
			slot->tts_isnull[a])
		{
			wb->values[a][row] = (Datum) 0;
			wb->nulls[a][row] = true;
			continue;
		}
		if (attr->attlen == -1)
		{
			struct varlena *v = (struct varlena *) DatumGetPointer(slot->tts_values[a]);
			Size		len;

			if (VARATT_IS_EXTERNAL(v))
				v = detoast_external_attr(v);
			else
			{
				len = VARSIZE_ANY(v);
				v = memcpy(palloc(len), v, len);
			}
			wb->values[a][row] = PointerGetDatum(v);
			wb->cur_bytes += VARSIZE_ANY(v);
		}
		else
		{
			wb->values[a][row] = datumCopy(slot->tts_values[a], attr->attbyval,
										   attr->attlen);
			wb->cur_bytes += attr->attlen > 0 ? attr->attlen :
				datumGetSize(slot->tts_values[a], attr->attbyval, attr->attlen);
		}
		wb->nulls[a][row] = false;
	}
	MemoryContextSwitchTo(old);

	rownum = wb->first_row + wb->nrows;
	columnar_row_to_tid(rownum, &slot->tts_tid);
	slot->tts_tableOid = relid;
	wb->cur_rows++;
	wb->nrows++;

	if (wb->cur_rows >= wb->opts.chunk_group_row_limit)
		finish_chunk_group(wb);
	if (wb->nrows >= (uint64) wb->opts.stripe_row_limit ||
		wb->cur_bytes >= COLUMNAR_MAX_CHUNK_GROUP_BYTES ||
		wb->done_bytes + wb->cur_bytes >= COLUMNAR_MAX_STRIPE_BYTES)
		flush_buffer(rel, wb);
}

/*
 * Flush all buffers of a relation (before it is read or modified).
 */
void
columnar_flush_relation(Relation rel)
{
	Oid			relid = RelationGetRelid(rel);
	WriteBuffer *b;

	if (tracked_regs)
		process_pending_registrations(relid);

restart:
	for (b = write_buffers; b; b = b->next)
	{
		if (b->relid == relid)
		{
			flush_buffer(rel, b);
			goto restart;
		}
	}
}

/*
 * Flush the buffers of a relation whose rows are visible to snapshot.
 */
void
columnar_flush_relation_visible(Relation rel, Snapshot snapshot)
{
	Oid			relid = RelationGetRelid(rel);
	WriteBuffer *b;

	if (snapshot == NULL || !IsMVCCSnapshot(snapshot))
	{
		columnar_flush_relation(rel);
		return;
	}
	if (tracked_regs)
		process_pending_registrations(relid);

restart:
	for (b = write_buffers; b; b = b->next)
	{
		if (b->relid == relid && b->cid < snapshot->curcid)
		{
			flush_buffer(rel, b);
			goto restart;
		}
	}
}

/*
 * Flush buffers filled by command cid (end of statement).
 */
void
columnar_flush_command(CommandId cid)
{
	WriteBuffer *b;

restart:
	for (b = write_buffers; b; b = b->next)
	{
		if (b->cid == cid && b->owner == GetCurrentSubTransactionId())
		{
			Relation	rel = table_open(b->relid, NoLock);

			flush_buffer(rel, b);
			table_close(rel, NoLock);
			goto restart;
		}
	}
}

static void
flush_all(void)
{
	if (tracked_regs)
		process_pending_registrations(InvalidOid);
	while (write_buffers)
	{
		WriteBuffer *b = write_buffers;
		Relation	rel = table_open(b->relid, NoLock);

		flush_buffer(rel, b);
		table_close(rel, NoLock);
	}
}

/*
 * Forget buffered rows of a relation that is being dropped.
 */
void
columnar_discard_relation(Oid relid)
{
	WriteBuffer *b;
	TrackedRegistration **p;

restart:
	for (b = write_buffers; b; b = b->next)
	{
		if (b->relid == relid)
		{
			unlink_buffer(b);
			goto restart;
		}
	}
	p = &tracked_regs;
	while (*p)
	{
		if ((*p)->reg->relid == relid)
			*p = (*p)->next;
		else
			p = &(*p)->next;
	}
}

static WriteBuffer *
find_buffer_for_row(Oid relid, uint64 rownum)
{
	for (WriteBuffer *b = write_buffers; b; b = b->next)
		if (b->relid == relid && rownum >= b->first_row &&
			rownum < b->first_row + b->nrows)
			return b;
	return NULL;
}

bool
columnar_buffered_row_owned(Oid relid, uint64 rownum)
{
	return find_buffer_for_row(relid, rownum) != NULL;
}

/*
 * Fetch a row that is still in one of our write buffers.  Returns false if
 * the row isn't buffered or isn't visible to snapshot.  The slot is
 * materialized.
 */
bool
columnar_fetch_buffered_row(Relation rel, uint64 rownum, Snapshot snapshot,
							TupleTableSlot *slot)
{
	WriteBuffer *wb = find_buffer_for_row(RelationGetRelid(rel), rownum);
	uint32		k;
	int			cg;
	int			natts;
	MemoryContext tmp;
	MemoryContext old;

	if (wb == NULL)
		return false;
	if (snapshot && IsMVCCSnapshot(snapshot) && wb->cid >= snapshot->curcid)
		return false;
	k = rownum - wb->first_row;
	for (int i = 0; i < wb->ndead; i++)
		if (wb->dead[i] == k)
			return false;

	natts = slot->tts_tupleDescriptor->natts;
	cg = k / wb->opts.chunk_group_row_limit;
	tmp = AllocSetContextCreate(CurrentMemoryContext, "columnar buffered fetch",
								ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(tmp);
	ExecClearTuple(slot);
	for (int a = 0; a < natts; a++)
	{
		Form_pg_attribute attr = TupleDescAttr(slot->tts_tupleDescriptor, a);

		slot->tts_values[a] = (Datum) 0;
		slot->tts_isnull[a] = true;
		if (a >= wb->natts || attr->attisdropped)
			continue;
		if (cg >= wb->ncg_done)
		{
			int			r = k - cg * wb->opts.chunk_group_row_limit;

			slot->tts_values[a] = wb->values[a][r];
			slot->tts_isnull[a] = wb->nulls[a][r];
		}
		else
		{
			EncodedChunk *ec = &wb->done[cg * wb->natts + a];
			int			nrows = wb->opts.chunk_group_row_limit;
			Datum	   *vals = palloc(sizeof(Datum) * nrows);
			bool	   *nulls = palloc(sizeof(bool) * nrows);
			char	   *raw = ec->data;

			if (ec->value_count > 0 && ec->compression != COLUMNAR_COMPRESSION_NONE)
			{
				raw = palloc(ec->raw_len);
				columnar_decompress(ec->compression, ec->data, ec->data_len,
									raw, ec->raw_len);
			}
			if (ec->value_count == 0)
				continue;
			columnar_decode_chunk(attr, ec->exists, ec->exists_len, raw,
								  ec->raw_len, nrows, vals, nulls);
			slot->tts_values[a] = vals[k % nrows];
			slot->tts_isnull[a] = nulls[k % nrows];
		}
	}
	ExecStoreVirtualTuple(slot);
	ExecMaterializeSlot(slot);
	MemoryContextSwitchTo(old);
	MemoryContextDelete(tmp);
	columnar_row_to_tid(rownum, &slot->tts_tid);
	slot->tts_tableOid = RelationGetRelid(rel);
	return true;
}

/*
 * Kill a row inserted by our own transaction: a speculative insertion that
 * lost, or the new version of an UPDATE that failed.
 */
void
columnar_kill_inserted_row(Relation rel, ItemPointer tid)
{
	uint64		rownum = columnar_tid_to_row(tid);
	WriteBuffer *wb = find_buffer_for_row(RelationGetRelid(rel), rownum);

	if (wb)
	{
		if (wb->ndead == wb->dead_cap)
		{
			int			newcap = Max(8, wb->dead_cap * 2);

			if (wb->dead)
				wb->dead = repalloc(wb->dead, sizeof(uint32) * newcap);
			else
				wb->dead = MemoryContextAlloc(wb->cxt, sizeof(uint32) * newcap);
			wb->dead_cap = newcap;
		}
		wb->dead[wb->ndead++] = rownum - wb->first_row;
	}
	else
		columnar_row_kill(rel, columnar_storage_id(rel), rownum);
}

/* ----------------------------------------------------------------
 * Transaction callbacks
 * ----------------------------------------------------------------
 */
static void
columnar_xact_callback(XactEvent event, void *arg)
{
	switch (event)
	{
		case XACT_EVENT_PRE_COMMIT:
		case XACT_EVENT_PRE_PREPARE:
			flush_all();
			break;
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PREPARE:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_PARALLEL_ABORT:
			/* memory goes away with TopTransactionContext */
			write_buffers = NULL;
			tracked_regs = NULL;
			break;
		default:
			break;
	}
}

static void
columnar_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
						  SubTransactionId parentSubid, void *arg)
{
	switch (event)
	{
		case SUBXACT_EVENT_ABORT_SUB:
			{
				WriteBuffer *b;
				TrackedRegistration **p;

		restart:
				for (b = write_buffers; b; b = b->next)
				{
					if (b->owner == mySubid)
					{
						unlink_buffer(b);
						goto restart;
					}
				}
				p = &tracked_regs;
				while (*p)
				{
					ColumnarStripeRegistration *r = (*p)->reg;

					if (r->owner_subid == mySubid)
					{
						*p = (*p)->next;
						continue;
					}
					if (r->reg_subid == mySubid)
						r->reg_subid = InvalidSubTransactionId;
					p = &(*p)->next;
				}
			}
			break;
		case SUBXACT_EVENT_COMMIT_SUB:
			{
				TrackedRegistration **p;

				for (WriteBuffer *b = write_buffers; b; b = b->next)
					if (b->owner == mySubid)
						b->owner = parentSubid;
				p = &tracked_regs;
				while (*p)
				{
					ColumnarStripeRegistration *r = (*p)->reg;

					if (r->owner_subid == mySubid)
						r->owner_subid = parentSubid;
					if (r->reg_subid == mySubid)
						r->reg_subid = parentSubid;
					if (r->owner_subid == r->reg_subid)
						*p = (*p)->next;
					else
						p = &(*p)->next;
				}
			}
			break;
		default:
			break;
	}
}

void
columnar_writer_init(void)
{
	if (writer_callbacks_registered)
		return;
	RegisterXactCallback(columnar_xact_callback, NULL);
	RegisterSubXactCallback(columnar_subxact_callback, NULL);
	writer_callbacks_registered = true;
}
