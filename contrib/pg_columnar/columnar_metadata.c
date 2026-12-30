/*-------------------------------------------------------------------------
 *
 * columnar_metadata.c
 *	  Transactional metadata of pg_columnar, kept in heap tables.
 *
 * Tables (schema aloha_columnar):
 *
 *	stripe			one row per stripe, keyed by (storage_id, stripe_num)
 *	chunk_group		one row per chunk group, holding the bitmap of rows whose
 *					deletion is visible to every snapshot ("folded" deletions,
 *					written by VACUUM, plus rows dead from birth)
 *	chunk			one row per (stripe, column, chunk group): location,
 *					compression and min/max of the chunk, with the type and
 *					collation the min/max were computed with
 *	row_state		per-row deletion / update / lock records, see
 *					columnar_rowstate.c
 *	row_reservation	row-number ranges of writers that have not flushed yet,
 *					so that unique checks of other backends can wait on them
 *	options			per-table option overrides
 *
 * Stripe and chunk rows are immutable except that VACUUM may replace a
 * stripe's preserved insert_xid by "frozen" (NULL).  Chunk group rows are
 * only updated by VACUUM.
 *
 * Visibility after VACUUM FULL / CLUSTER.  A rewrite writes a new storage
 * whose metadata rows are inserted by the rewriting transaction V, which
 * records itself in the new storage's metapage.  The original inserting /
 * deleting transactions of rows that are not yet visible to every snapshot
 * are preserved in stripe.insert_xid and row_state.delete_xid.  A snapshot
 * that does not see V can only be using the new storage after V committed,
 * and every later writer of the storage committed after V and is therefore
 * invisible to it as well; so for such a snapshot the correct view of the
 * storage consists exactly of the metadata rows inserted by V (whatever
 * happened to them later).  columnar_hidden_rewrite_xid() detects that case
 * and the readers below then additionally consider rows with xmin = V.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/columnar_metadata.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/detoast.h"
#include "access/genam.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/nbtree.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/index.h"
#include "catalog/indexing.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "catalog/pg_type.h"
#include "executor/executor.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "port/pg_bitutils.h"
#include "storage/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/procarray.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include "pg_columnar.h"
#include "utils/tuplestore.h"

/* column numbers */
#define Natts_stripe					11
#define Anum_stripe_storage_id			1
#define Anum_stripe_stripe_num			2
#define Anum_stripe_first_row_number	3
#define Anum_stripe_row_count			4
#define Anum_stripe_file_offset			5
#define Anum_stripe_data_length			6
#define Anum_stripe_raw_data_length		7
#define Anum_stripe_column_count		8
#define Anum_stripe_chunk_group_row_limit 9
#define Anum_stripe_chunk_group_count	10
#define Anum_stripe_insert_xid			11

#define Natts_chunk_group				5
#define Anum_chunk_group_storage_id		1
#define Anum_chunk_group_stripe_num		2
#define Anum_chunk_group_chunk_group_num 3
#define Anum_chunk_group_row_count		4
#define Anum_chunk_group_deleted_mask	5

#define Natts_chunk						15
#define Anum_chunk_storage_id			1
#define Anum_chunk_stripe_num			2
#define Anum_chunk_attr_num				3
#define Anum_chunk_chunk_group_num		4
#define Anum_chunk_chunk_offset			5
#define Anum_chunk_exists_length		6
#define Anum_chunk_value_length			7
#define Anum_chunk_value_raw_length		8
#define Anum_chunk_compression			9
#define Anum_chunk_compression_level	10
#define Anum_chunk_value_count			11
#define Anum_chunk_minimum_value		12
#define Anum_chunk_maximum_value		13
#define Anum_chunk_minmax_type			14
#define Anum_chunk_minmax_collation		15

#define Natts_reservation				3
#define Anum_reservation_storage_id		1
#define Anum_reservation_first_row		2
#define Anum_reservation_row_limit		3

#define Natts_options					5
#define Anum_options_relid				1
#define Anum_options_stripe_row_limit	2
#define Anum_options_chunk_group_row_limit 3
#define Anum_options_compression		4
#define Anum_options_compression_level	5

typedef struct MetadataOids
{
	bool		valid;
	Oid			stripe;
	Oid			stripe_pkey;
	Oid			stripe_first_row_idx;
	Oid			chunk_group;
	Oid			chunk_group_pkey;
	Oid			chunk;
	Oid			chunk_pkey;
	Oid			row_state;
	Oid			row_state_key;
	Oid			reservation;
	Oid			reservation_idx;
	Oid			options;
	Oid			options_pkey;
} MetadataOids;

static MetadataOids meta_oids;
static bool meta_callback_registered = false;

static void
metadata_relcache_callback(Datum arg, Oid relid)
{
	if (!OidIsValid(relid) || relid == meta_oids.stripe ||
		relid == meta_oids.chunk_group || relid == meta_oids.chunk ||
		relid == meta_oids.row_state ||
		relid == meta_oids.reservation || relid == meta_oids.options)
		meta_oids.valid = false;
}

void
columnar_reset_metadata_cache(void)
{
	meta_oids.valid = false;
}

static Oid
lookup_rel(const char *name, Oid nsp)
{
	Oid			relid = get_relname_relid(name, nsp);

	if (!OidIsValid(relid))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_columnar metadata relation \"aloha_columnar.%s\" is missing", name),
				 errhint("Run ALTER EXTENSION pg_columnar UPDATE.")));
	return relid;
}

static MetadataOids *
get_meta_oids(void)
{
	Oid			nsp;

	if (meta_oids.valid)
		return &meta_oids;

	if (!meta_callback_registered)
	{
		CacheRegisterRelcacheCallback(metadata_relcache_callback, (Datum) 0);
		meta_callback_registered = true;
	}

	nsp = get_namespace_oid("aloha_columnar", true);
	if (!OidIsValid(nsp))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_columnar metadata schema \"aloha_columnar\" is missing"),
				 errhint("Run ALTER EXTENSION pg_columnar UPDATE.")));

	meta_oids.stripe = lookup_rel("stripe", nsp);
	meta_oids.stripe_pkey = lookup_rel("stripe_pkey", nsp);
	meta_oids.stripe_first_row_idx = lookup_rel("stripe_first_row_idx", nsp);
	meta_oids.chunk_group = lookup_rel("chunk_group", nsp);
	meta_oids.chunk_group_pkey = lookup_rel("chunk_group_pkey", nsp);
	meta_oids.chunk = lookup_rel("chunk", nsp);
	meta_oids.chunk_pkey = lookup_rel("chunk_pkey", nsp);
	meta_oids.row_state = lookup_rel("row_state", nsp);
	meta_oids.row_state_key = lookup_rel("row_state_key", nsp);
	meta_oids.reservation = lookup_rel("row_reservation", nsp);
	meta_oids.reservation_idx = lookup_rel("row_reservation_idx", nsp);
	meta_oids.options = lookup_rel("options", nsp);
	meta_oids.options_pkey = lookup_rel("options_pkey", nsp);
	meta_oids.valid = true;
	return &meta_oids;
}

Oid
columnar_rowstate_relid(void)
{
	return get_meta_oids()->row_state;
}

Oid
columnar_rowstate_indexid(void)
{
	return get_meta_oids()->row_state_key;
}

/* ----------------------------------------------------------------
 * Transaction status helpers
 * ----------------------------------------------------------------
 */

/*
 * Status of xid.  Frozen / bootstrap xids count as committed.
 */
ColumnarXidStatus
columnar_xid_status(TransactionId xid)
{
	if (!TransactionIdIsNormal(xid))
		return TransactionIdIsValid(xid) ? COLUMNAR_XID_COMMITTED :
			COLUMNAR_XID_ABORTED;
	if (TransactionIdIsCurrentTransactionId(xid))
		return COLUMNAR_XID_CURRENT;
	if (TransactionIdIsInProgress(xid))
		return COLUMNAR_XID_IN_PROGRESS;
	if (TransactionIdDidCommit(xid))
		return COLUMNAR_XID_COMMITTED;
	return COLUMNAR_XID_ABORTED;
}

/*
 * Is the effect of transaction xid (a preserved inserting or deleting
 * transaction) visible to snapshot?  Invalid / frozen xids are visible to
 * everybody.  For non-MVCC snapshots committed and current transactions are
 * visible.
 */
bool
columnar_xid_visible(TransactionId xid, Snapshot snapshot)
{
	if (!TransactionIdIsNormal(xid))
		return true;
	if (snapshot == NULL || snapshot->snapshot_type == SNAPSHOT_ANY ||
		snapshot->snapshot_type == SNAPSHOT_NON_VACUUMABLE)
		return true;
	if (TransactionIdIsCurrentTransactionId(xid))
		return true;
	if (IsMVCCSnapshot(snapshot))
	{
		if (XidInMVCCSnapshot(xid, snapshot))
			return false;
		return TransactionIdDidCommit(xid);
	}
	if (TransactionIdIsInProgress(xid))
		return false;
	return TransactionIdDidCommit(xid);
}

/*
 * If snapshot is an MVCC snapshot that does not see the transaction that
 * rewrote the storage, return that transaction's xid: the snapshot must
 * treat metadata rows inserted by it as visible.  Otherwise return
 * InvalidTransactionId.
 */
TransactionId
columnar_hidden_rewrite_xid(ColumnarStorage *st, Snapshot snapshot)
{
	TransactionId v = st->rewrite_xid;

	if (!TransactionIdIsNormal(v) || snapshot == NULL ||
		!IsMVCCSnapshot(snapshot))
		return InvalidTransactionId;
	if (TransactionIdIsCurrentTransactionId(v))
		return InvalidTransactionId;
	if (!XidInMVCCSnapshot(v, snapshot))
		return InvalidTransactionId;
	return v;
}

/* is tup a row inserted by the hidden rewrite transaction? */
static inline bool
inserted_by_rewrite(HeapTuple tup, TransactionId hidden)
{
	return TransactionIdIsValid(hidden) &&
		!HeapTupleHeaderXminFrozen(tup->t_data) &&
		TransactionIdEquals(HeapTupleHeaderGetRawXmin(tup->t_data), hidden);
}

/* ----------------------------------------------------------------
 * Insertion helper that maintains the indexes of a metadata table.
 * ----------------------------------------------------------------
 */
typedef struct MetaRel
{
	Relation	rel;
	int			nindexes;
	Relation   *indexes;
	IndexInfo **infos;
	TupleTableSlot *slot;
} MetaRel;

static void
meta_open(MetaRel *m, Oid relid, LOCKMODE lockmode)
{
	List	   *indexlist;
	ListCell   *lc;
	int			i = 0;

	m->rel = table_open(relid, lockmode);
	indexlist = RelationGetIndexList(m->rel);
	m->nindexes = list_length(indexlist);
	m->indexes = palloc(sizeof(Relation) * Max(m->nindexes, 1));
	m->infos = palloc(sizeof(IndexInfo *) * Max(m->nindexes, 1));
	foreach(lc, indexlist)
	{
		m->indexes[i] = index_open(lfirst_oid(lc), lockmode);
		m->infos[i] = BuildIndexInfo(m->indexes[i]);
		i++;
	}
	list_free(indexlist);
	m->slot = MakeSingleTupleTableSlot(RelationGetDescr(m->rel),
									   &TTSOpsHeapTuple);
}

static void
meta_close(MetaRel *m, LOCKMODE lockmode)
{
	for (int i = 0; i < m->nindexes; i++)
		index_close(m->indexes[i], lockmode);
	ExecDropSingleTupleTableSlot(m->slot);
	table_close(m->rel, lockmode);
}

static void
meta_index_insert(MetaRel *m, HeapTuple tup)
{
	Datum		values[INDEX_MAX_KEYS];
	bool		isnull[INDEX_MAX_KEYS];

	if (m->nindexes == 0)
		return;
	ExecStoreHeapTuple(tup, m->slot, false);
	for (int i = 0; i < m->nindexes; i++)
	{
		FormIndexDatum(m->infos[i], m->slot, NULL, values, isnull);
		index_insert(m->indexes[i], values, isnull, &tup->t_self, m->rel,
					 m->indexes[i]->rd_index->indisunique ?
					 UNIQUE_CHECK_YES : UNIQUE_CHECK_NO,
					 false, m->infos[i]);
	}
	ExecClearTuple(m->slot);
}

static void
meta_update(MetaRel *m, ItemPointer otid, HeapTuple newtup)
{
	TU_UpdateIndexes upd;

	simple_heap_update(m->rel, otid, newtup, &upd);
	if (upd == TU_All)
		meta_index_insert(m, newtup);
}

static void
meta_insert(MetaRel *m, Datum *values, bool *nulls, CommandId cid,
			ItemPointer tid_out)
{
	HeapTuple	tup = heap_form_tuple(RelationGetDescr(m->rel), values, nulls);

	heap_insert(m->rel, tup, cid, 0, NULL);
	meta_index_insert(m, tup);
	if (tid_out)
		*tid_out = tup->t_self;
	heap_freetuple(tup);
}


/* ----------------------------------------------------------------
 * Datum (de)serialization for min/max values
 * ----------------------------------------------------------------
 */
bytea *
columnar_serialize_datum(Datum value, Form_pg_attribute attr)
{
	bytea	   *result;
	Size		len;

	if (attr->attbyval)
	{
		len = attr->attlen;
		result = palloc(VARHDRSZ + len);
		SET_VARSIZE(result, VARHDRSZ + len);
		store_att_byval(VARDATA(result), value, attr->attlen);
		return result;
	}
	if (attr->attlen > 0)
		len = attr->attlen;
	else if (attr->attlen == -1)
	{
		struct varlena *v = (struct varlena *) DatumGetPointer(value);

		if (VARATT_IS_EXTENDED(v))
			v = detoast_attr(v);
		value = PointerGetDatum(v);
		len = VARSIZE(v);
	}
	else
		len = strlen(DatumGetCString(value)) + 1;

	if (len > COLUMNAR_MAX_MINMAX_BYTES)
		return NULL;
	result = palloc(VARHDRSZ + len);
	SET_VARSIZE(result, VARHDRSZ + len);
	memcpy(VARDATA(result), DatumGetPointer(value), len);
	return result;
}

Datum
columnar_deserialize_datum(bytea *bytes, Form_pg_attribute attr)
{
	Size		len = VARSIZE_ANY_EXHDR(bytes);
	char	   *copy;

	if (attr->attbyval)
	{
		char		buf[sizeof(Datum)];

		if (len != (Size) attr->attlen || len > sizeof(Datum))
			elog(ERROR, "columnar: corrupt min/max value for column \"%s\" (%zu bytes, expected %d)",
				 NameStr(attr->attname), len, attr->attlen);
		memcpy(buf, VARDATA_ANY(bytes), len);
		return fetch_att(buf, true, attr->attlen);
	}
	copy = palloc(len);
	memcpy(copy, VARDATA_ANY(bytes), len);
	return PointerGetDatum(copy);
}


/* ----------------------------------------------------------------
 * Registration of a flushed stripe
 * ----------------------------------------------------------------
 */
void
columnar_register_stripe(ColumnarStripeRegistration *reg)
{
	MetadataOids *oids = get_meta_oids();
	MetaRel		m;
	ColumnarStripe *s = &reg->stripe;
	Datum		values[Natts_chunk];
	bool		nulls[Natts_chunk];
	int			ncg = s->chunk_group_count;

	/* stripe row */
	meta_open(&m, oids->stripe, RowExclusiveLock);
	memset(nulls, 0, sizeof(nulls));
	values[Anum_stripe_storage_id - 1] = Int64GetDatum(reg->storage_id);
	values[Anum_stripe_stripe_num - 1] = Int64GetDatum(s->stripe_id);
	values[Anum_stripe_first_row_number - 1] = Int64GetDatum(s->first_row);
	values[Anum_stripe_row_count - 1] = Int64GetDatum(s->row_count);
	values[Anum_stripe_file_offset - 1] = Int64GetDatum(s->file_offset);
	values[Anum_stripe_data_length - 1] = Int64GetDatum(s->data_length);
	values[Anum_stripe_raw_data_length - 1] = Int64GetDatum(s->raw_length);
	values[Anum_stripe_column_count - 1] = Int32GetDatum(s->column_count);
	values[Anum_stripe_chunk_group_row_limit - 1] =
		Int32GetDatum(s->chunk_group_row_limit);
	values[Anum_stripe_chunk_group_count - 1] = Int32GetDatum(ncg);
	if (TransactionIdIsNormal(s->insert_xid))
		values[Anum_stripe_insert_xid - 1] = TransactionIdGetDatum(s->insert_xid);
	else
		nulls[Anum_stripe_insert_xid - 1] = true;
	meta_insert(&m, values, nulls, reg->cid, NULL);
	meta_close(&m, RowExclusiveLock);

	/* chunk group rows */
	meta_open(&m, oids->chunk_group, RowExclusiveLock);
	for (int cg = 0; cg < ncg; cg++)
	{
		memset(nulls, 0, sizeof(nulls));
		values[Anum_chunk_group_storage_id - 1] = Int64GetDatum(reg->storage_id);
		values[Anum_chunk_group_stripe_num - 1] = Int64GetDatum(s->stripe_id);
		values[Anum_chunk_group_chunk_group_num - 1] = Int32GetDatum(cg);
		values[Anum_chunk_group_row_count - 1] =
			Int32GetDatum(columnar_chunk_group_rows(s, cg));
		values[Anum_chunk_group_deleted_mask - 1] =
			PointerGetDatum(reg->masks[cg]);
		meta_insert(&m, values, nulls, reg->cid, NULL);
	}
	meta_close(&m, RowExclusiveLock);

	/* chunk rows */
	meta_open(&m, oids->chunk, RowExclusiveLock);
	for (int a = 0; a < reg->natts; a++)
	{
		for (int cg = 0; cg < ncg; cg++)
		{
			ColumnarChunk *c = &reg->chunks[cg * reg->natts + a];
			bytea	   *minb = reg->minmax_bytes[(cg * reg->natts + a) * 2];
			bytea	   *maxb = reg->minmax_bytes[(cg * reg->natts + a) * 2 + 1];

			if (!c->present)
				continue;
			memset(nulls, 0, sizeof(nulls));
			values[Anum_chunk_storage_id - 1] = Int64GetDatum(reg->storage_id);
			values[Anum_chunk_stripe_num - 1] = Int64GetDatum(s->stripe_id);
			values[Anum_chunk_attr_num - 1] = Int32GetDatum(a + 1);
			values[Anum_chunk_chunk_group_num - 1] = Int32GetDatum(cg);
			values[Anum_chunk_chunk_offset - 1] = Int64GetDatum(c->chunk_offset);
			values[Anum_chunk_exists_length - 1] = Int32GetDatum(c->exists_length);
			values[Anum_chunk_value_length - 1] = Int32GetDatum(c->value_length);
			values[Anum_chunk_value_raw_length - 1] =
				Int32GetDatum(c->value_raw_length);
			values[Anum_chunk_compression - 1] = Int32GetDatum(c->compression);
			values[Anum_chunk_compression_level - 1] =
				Int32GetDatum(c->compression_level);
			values[Anum_chunk_value_count - 1] = Int32GetDatum(c->value_count);
			if (minb && maxb)
			{
				values[Anum_chunk_minimum_value - 1] = PointerGetDatum(minb);
				values[Anum_chunk_maximum_value - 1] = PointerGetDatum(maxb);
				values[Anum_chunk_minmax_type - 1] = ObjectIdGetDatum(c->minmax_type);
				values[Anum_chunk_minmax_collation - 1] =
					ObjectIdGetDatum(c->minmax_collation);
			}
			else
			{
				nulls[Anum_chunk_minimum_value - 1] = true;
				nulls[Anum_chunk_maximum_value - 1] = true;
				nulls[Anum_chunk_minmax_type - 1] = true;
				nulls[Anum_chunk_minmax_collation - 1] = true;
			}
			meta_insert(&m, values, nulls, reg->cid, NULL);
		}
	}
	meta_close(&m, RowExclusiveLock);
}

void
columnar_insert_reservation(uint64 storage_id, uint64 first_row,
							uint64 row_limit, ItemPointer tid)
{
	MetaRel		m;
	Datum		values[Natts_reservation];
	bool		nulls[Natts_reservation] = {0};

	meta_open(&m, get_meta_oids()->reservation, RowExclusiveLock);
	values[0] = Int64GetDatum(storage_id);
	values[1] = Int64GetDatum(first_row);
	values[2] = Int64GetDatum(row_limit);
	meta_insert(&m, values, nulls, GetCurrentCommandId(true), tid);
	meta_close(&m, RowExclusiveLock);
}

/*
 * Remove reservation rows of transactions that have finished; their ranges
 * are covered by stripe rows (or were abandoned).
 */
void
columnar_cleanup_reservations(uint64 storage_id, void (*before_write) (void))
{
	MetadataOids *oids = get_meta_oids();
	Relation	rel;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tup;

	if (storage_id == 0)
		return;
	rel = table_open(oids->reservation, RowExclusiveLock);
	ScanKeyInit(&key, Anum_reservation_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum(storage_id));
	scan = systable_beginscan(rel, oids->reservation_idx, true, SnapshotSelf,
							  1, &key);
	while ((tup = systable_getnext(scan)) != NULL)
	{
		TransactionId xmin = HeapTupleHeaderGetXmin(tup->t_data);

		if (TransactionIdIsCurrentTransactionId(xmin) ||
			TransactionIdIsInProgress(xmin))
			continue;
		if (before_write)
			before_write();
		simple_heap_delete(rel, &tup->t_self);
	}
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
}

/* ----------------------------------------------------------------
 * Reading stripes
 * ----------------------------------------------------------------
 */
static void
stripe_from_tuple(HeapTuple tup, TupleDesc desc, ColumnarStripe *s)
{
	Datum		values[Natts_stripe];
	bool		nulls[Natts_stripe];

	heap_deform_tuple(tup, desc, values, nulls);
	s->stripe_id = DatumGetInt64(values[Anum_stripe_stripe_num - 1]);
	s->first_row = DatumGetInt64(values[Anum_stripe_first_row_number - 1]);
	s->row_count = DatumGetInt64(values[Anum_stripe_row_count - 1]);
	s->file_offset = DatumGetInt64(values[Anum_stripe_file_offset - 1]);
	s->data_length = DatumGetInt64(values[Anum_stripe_data_length - 1]);
	s->raw_length = DatumGetInt64(values[Anum_stripe_raw_data_length - 1]);
	s->column_count = DatumGetInt32(values[Anum_stripe_column_count - 1]);
	s->chunk_group_row_limit =
		DatumGetInt32(values[Anum_stripe_chunk_group_row_limit - 1]);
	s->chunk_group_count =
		DatumGetInt32(values[Anum_stripe_chunk_group_count - 1]);
	s->insert_xid = nulls[Anum_stripe_insert_xid - 1] ? InvalidTransactionId :
		DatumGetTransactionId(values[Anum_stripe_insert_xid - 1]);
}

static Snapshot
metadata_snapshot(Snapshot snapshot)
{
	if (snapshot != NULL && IsMVCCSnapshot(snapshot))
		return snapshot;
	if (snapshot != NULL && snapshot->snapshot_type == SNAPSHOT_DIRTY)
		return snapshot;
	return SnapshotSelf;
}

static int
stripe_cmp(const void *a, const void *b)
{
	const ColumnarStripe *x = a;
	const ColumnarStripe *y = b;

	if (x->first_row != y->first_row)
		return x->first_row < y->first_row ? -1 : 1;
	return 0;
}

/*
 * All stripes of a storage visible to snapshot, ordered by first row.
 */
ColumnarStripe *
columnar_load_stripes(ColumnarStorage *st, Snapshot snapshot, int *nstripes)
{
	MetadataOids *oids;
	Relation	rel;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tup;
	int			n = 0;
	int			cap = 16;
	ColumnarStripe *stripes = palloc(sizeof(ColumnarStripe) * cap);
	TransactionId hidden;
	Snapshot	snap = metadata_snapshot(snapshot);

	*nstripes = 0;
	if (st->storage_id == 0)
		return stripes;

	oids = get_meta_oids();
	hidden = columnar_hidden_rewrite_xid(st, snapshot);
	rel = table_open(oids->stripe, AccessShareLock);
	for (int pass = 0; pass < (TransactionIdIsValid(hidden) ? 2 : 1); pass++)
	{
		ScanKeyInit(&key, Anum_stripe_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum(st->storage_id));
		scan = systable_beginscan(rel, oids->stripe_first_row_idx, true,
								  pass == 0 ? snap : SnapshotAny, 1, &key);
		while ((tup = systable_getnext(scan)) != NULL)
		{
			if (pass == 1 && !inserted_by_rewrite(tup, hidden))
				continue;
			if (n == cap)
			{
				cap *= 2;
				stripes = repalloc(stripes, sizeof(ColumnarStripe) * cap);
			}
			stripe_from_tuple(tup, RelationGetDescr(rel), &stripes[n]);
			if (!columnar_xid_visible(stripes[n].insert_xid, snapshot))
				continue;
			n++;
		}
		systable_endscan(scan);
	}
	table_close(rel, AccessShareLock);

	if (n > 1)
		qsort(stripes, n, sizeof(ColumnarStripe), stripe_cmp);
	*nstripes = n;
	return stripes;
}

/*
 * Find the stripe containing rownum that is visible to snapshot.  For a
 * dirty snapshot, *inserter (optional) is set if the stripe's writer is
 * still in progress; for other snapshots it receives the raw xmin of the
 * stripe's metadata row.
 */
bool
columnar_find_stripe(ColumnarStorage *st, uint64 rownum, Snapshot snapshot,
					 ColumnarStripe *stripe, TransactionId *inprogress_inserter)
{
	MetadataOids *oids;
	Relation	rel;
	Relation	idx;
	SysScanDesc scan;
	ScanKeyData key[2];
	HeapTuple	tup;
	bool		found = false;
	TransactionId hidden;
	Snapshot	snap = metadata_snapshot(snapshot);

	if (inprogress_inserter)
		*inprogress_inserter = InvalidTransactionId;
	if (st->storage_id == 0)
		return false;

	oids = get_meta_oids();
	hidden = columnar_hidden_rewrite_xid(st, snapshot);
	rel = table_open(oids->stripe, AccessShareLock);
	idx = index_open(oids->stripe_first_row_idx, AccessShareLock);
	for (int pass = 0; pass < (TransactionIdIsValid(hidden) ? 2 : 1) && !found; pass++)
	{
		ScanKeyInit(&key[0], Anum_stripe_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum(st->storage_id));
		ScanKeyInit(&key[1], Anum_stripe_first_row_number,
					BTLessEqualStrategyNumber, F_INT8LE, Int64GetDatum(rownum));
		scan = systable_beginscan_ordered(rel, idx,
										  pass == 0 ? snap : SnapshotAny,
										  2, key);
		while ((tup = systable_getnext_ordered(scan, BackwardScanDirection)) != NULL)
		{
			ColumnarStripe s;

			if (pass == 1 && !inserted_by_rewrite(tup, hidden))
				continue;
			stripe_from_tuple(tup, RelationGetDescr(rel), &s);
			if (rownum >= s.first_row && rownum < s.first_row + s.row_count &&
				columnar_xid_visible(s.insert_xid, snapshot))
			{
				*stripe = s;
				found = true;
				if (inprogress_inserter)
					*inprogress_inserter = (snap->snapshot_type == SNAPSHOT_DIRTY) ?
						snap->xmin :
						HeapTupleHeaderXminFrozen(tup->t_data) ? FrozenTransactionId :
						HeapTupleHeaderGetRawXmin(tup->t_data);
			}
			/* stripes don't overlap: only the closest one can match */
			break;
		}
		systable_endscan_ordered(scan);
	}
	index_close(idx, AccessShareLock);
	table_close(rel, AccessShareLock);
	return found;
}

/*
 * Is rownum inside a range reserved by a writer that is still in progress?
 */
bool
columnar_row_reserved_in_progress(uint64 storage_id, uint64 rownum,
								  TransactionId *xid)
{
	MetadataOids *oids = get_meta_oids();
	Relation	rel;
	Relation	idx;
	SysScanDesc scan;
	ScanKeyData key[2];
	HeapTuple	tup;
	SnapshotData dirty;
	bool		found = false;

	InitDirtySnapshot(dirty);
	rel = table_open(oids->reservation, AccessShareLock);
	idx = index_open(oids->reservation_idx, AccessShareLock);
	ScanKeyInit(&key[0], Anum_reservation_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum(storage_id));
	ScanKeyInit(&key[1], Anum_reservation_first_row,
				BTLessEqualStrategyNumber, F_INT8LE, Int64GetDatum(rownum));
	scan = systable_beginscan_ordered(rel, idx, &dirty, 2, key);
	while ((tup = systable_getnext_ordered(scan, BackwardScanDirection)) != NULL)
	{
		Datum		values[Natts_reservation];
		bool		nulls[Natts_reservation];
		uint64		first;
		uint64		limit;
		TransactionId inserter = dirty.xmin;

		heap_deform_tuple(tup, RelationGetDescr(rel), values, nulls);
		first = DatumGetInt64(values[1]);
		limit = DatumGetInt64(values[2]);
		if (rownum >= first && rownum < first + limit)
		{
			if (TransactionIdIsValid(inserter))
			{
				*xid = inserter;
				found = true;
			}
			else if (TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tup->t_data)))
			{
				*xid = GetTopTransactionIdIfAny();
				found = true;
			}
		}
		break;
	}
	systable_endscan_ordered(scan);
	index_close(idx, AccessShareLock);
	table_close(rel, AccessShareLock);
	return found;
}

/*
 * Replace a stripe's preserved insert_xid by NULL ("frozen").  Only called
 * by VACUUM once the inserting transaction is visible to everybody.
 */
void
columnar_freeze_stripe_xid(uint64 storage_id, uint64 stripe_id)
{
	MetadataOids *oids = get_meta_oids();
	MetaRel		m;
	SysScanDesc scan;
	ScanKeyData key[2];
	HeapTuple	tup;

	meta_open(&m, oids->stripe, RowExclusiveLock);
	ScanKeyInit(&key[0], Anum_stripe_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum(storage_id));
	ScanKeyInit(&key[1], Anum_stripe_stripe_num, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum(stripe_id));
	scan = systable_beginscan(m.rel, oids->stripe_pkey, true, SnapshotSelf,
							  2, key);

	/*
	 * Only one version is live; stop after updating it (the scan would
	 * return the new version next, which this command can't update again).
	 */
	if ((tup = systable_getnext(scan)) != NULL)
	{
		Datum		values[Natts_stripe];
		bool		nulls[Natts_stripe];
		bool		repl[Natts_stripe] = {0};
		HeapTuple	newtup;

		values[Anum_stripe_insert_xid - 1] = (Datum) 0;
		memset(nulls, 0, sizeof(nulls));
		nulls[Anum_stripe_insert_xid - 1] = true;
		repl[Anum_stripe_insert_xid - 1] = true;
		newtup = heap_modify_tuple(tup, RelationGetDescr(m.rel), values, nulls,
								   repl);
		meta_update(&m, &tup->t_self, newtup);
		heap_freetuple(newtup);
	}
	systable_endscan(scan);
	meta_close(&m, RowExclusiveLock);
}

/* ----------------------------------------------------------------
 * Chunks
 * ----------------------------------------------------------------
 */
static void
scan_chunks_for_attr(Relation rel, Relation idx, uint64 storage_id,
					 ColumnarStripe *stripe, TupleDesc tupdesc, int attno,
					 int only_cg, ColumnarChunk *chunks)
{
	SysScanDesc scan;
	ScanKeyData key[4];
	int			nkeys = 3;
	HeapTuple	tup;
	int			natts = tupdesc->natts;
	Form_pg_attribute attr = TupleDescAttr(tupdesc, attno - 1);

	ScanKeyInit(&key[0], Anum_chunk_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum(storage_id));
	ScanKeyInit(&key[1], Anum_chunk_stripe_num, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum(stripe->stripe_id));
	ScanKeyInit(&key[2], Anum_chunk_attr_num, BTEqualStrategyNumber,
				F_INT4EQ, Int32GetDatum(attno));
	if (only_cg >= 0)
	{
		ScanKeyInit(&key[3], Anum_chunk_chunk_group_num, BTEqualStrategyNumber,
					F_INT4EQ, Int32GetDatum(only_cg));
		nkeys = 4;
	}

	/*
	 * Chunk rows are immutable and only ever exist for one stripe number,
	 * so any version of them describes the chunk correctly.
	 */
	scan = systable_beginscan_ordered(rel, idx, SnapshotAny, nkeys, key);
	while ((tup = systable_getnext_ordered(scan, ForwardScanDirection)) != NULL)
	{
		Datum		values[Natts_chunk];
		bool		nulls[Natts_chunk];
		int			cg;
		ColumnarChunk *c;

		heap_deform_tuple(tup, RelationGetDescr(rel), values, nulls);
		cg = DatumGetInt32(values[Anum_chunk_chunk_group_num - 1]);
		if (cg < 0 || cg >= stripe->chunk_group_count)
			continue;
		c = &chunks[cg * natts + attno - 1];
		if (c->present)
			continue;
		c->present = true;
		c->chunk_offset = DatumGetInt64(values[Anum_chunk_chunk_offset - 1]);
		c->exists_length = DatumGetInt32(values[Anum_chunk_exists_length - 1]);
		c->value_length = DatumGetInt32(values[Anum_chunk_value_length - 1]);
		c->value_raw_length =
			DatumGetInt32(values[Anum_chunk_value_raw_length - 1]);
		c->compression = DatumGetInt32(values[Anum_chunk_compression - 1]);
		c->compression_level =
			DatumGetInt32(values[Anum_chunk_compression_level - 1]);
		c->value_count = DatumGetInt32(values[Anum_chunk_value_count - 1]);
		if (!nulls[Anum_chunk_minmax_type - 1])
		{
			c->minmax_type = DatumGetObjectId(values[Anum_chunk_minmax_type - 1]);
			c->minmax_collation =
				DatumGetObjectId(values[Anum_chunk_minmax_collation - 1]);
		}

		/*
		 * The min/max are only meaningful for the type and collation they
		 * were computed with.  ALTER COLUMN ... TYPE does not rewrite the
		 * table for binary-coercible type changes or collation-only changes,
		 * so the column's current type may differ: then treat them as
		 * unknown.
		 */
		c->has_minmax = !nulls[Anum_chunk_minimum_value - 1] &&
			!nulls[Anum_chunk_maximum_value - 1] &&
			!nulls[Anum_chunk_minmax_type - 1] &&
			!attr->attisdropped &&
			c->minmax_type == attr->atttypid &&
			c->minmax_collation == attr->attcollation;
		if (c->has_minmax)
		{
			c->min_value = columnar_deserialize_datum(
													  DatumGetByteaPP(values[Anum_chunk_minimum_value - 1]), attr);
			c->max_value = columnar_deserialize_datum(
													  DatumGetByteaPP(values[Anum_chunk_maximum_value - 1]), attr);
		}
	}
	systable_endscan_ordered(scan);
}

/*
 * Load chunk metadata of a stripe for the needed columns (all if needed is
 * NULL), either for all chunk groups (only_cg < 0) or one.  chunks must
 * have room for chunk_group_count * natts entries.
 */
void
columnar_load_chunks(uint64 storage_id, ColumnarStripe *stripe,
					 TupleDesc tupdesc, bool *needed, int only_cg,
					 ColumnarChunk *chunks)
{
	MetadataOids *oids = get_meta_oids();
	Relation	rel;
	Relation	idx;
	int			natts = tupdesc->natts;

	memset(chunks, 0, sizeof(ColumnarChunk) * stripe->chunk_group_count * natts);

	rel = table_open(oids->chunk, AccessShareLock);
	idx = index_open(oids->chunk_pkey, AccessShareLock);
	for (int a = 1; a <= Min(natts, stripe->column_count); a++)
	{
		if (needed && !needed[a - 1])
			continue;
		if (TupleDescAttr(tupdesc, a - 1)->attisdropped)
			continue;
		scan_chunks_for_attr(rel, idx, storage_id, stripe, tupdesc, a,
							 only_cg, chunks);
	}
	index_close(idx, AccessShareLock);
	table_close(rel, AccessShareLock);
}

/* ----------------------------------------------------------------
 * Folded deletions (chunk_group.deleted_mask)
 * ----------------------------------------------------------------
 */
uint64
columnar_count_deleted(ColumnarDeleted d, int nrows)
{
	uint64		count = 0;
	int			nbytes = columnar_mask_bytes(nrows);

	if (d == NULL)
		return 0;
	for (int i = 0; i < nbytes; i++)
	{
		uint8		b = d[i];

		if (i == nbytes - 1 && nrows % 8)
			b &= (uint8) ((1 << (nrows % 8)) - 1);
		count += pg_popcount32(b);
	}
	return count;
}

static bytea *
mask_in_tuple(HeapTuple tup, TupleDesc desc)
{
	bool		isnull;
	Datum		d = heap_getattr(tup, Anum_chunk_group_deleted_mask, desc,
								 &isnull);

	Assert(!isnull);
	return DatumGetByteaPP(d);
}

/*
 * Folded deletions of the chunk groups of a stripe (all if only_cg < 0) as
 * seen by snapshot.  Entries are NULL when no row is deleted.  *xmin_out
 * (optional, only with only_cg >= 0) receives the xmin of the mask version.
 */
ColumnarDeleted *
columnar_load_folded(ColumnarStorage *st, ColumnarStripe *stripe,
					 Snapshot snapshot, int only_cg, TransactionId *xmin_out)
{
	MetadataOids *oids = get_meta_oids();
	Relation	rel;
	SysScanDesc scan;
	ScanKeyData key[3];
	int			nkeys = 2;
	HeapTuple	tup;
	ColumnarDeleted *result = palloc0(sizeof(ColumnarDeleted) *
									  Max(stripe->chunk_group_count, 1));
	Snapshot	snap = metadata_snapshot(snapshot);
	TransactionId hidden = columnar_hidden_rewrite_xid(st, snapshot);

	if (snap->snapshot_type == SNAPSHOT_DIRTY)
		snap = SnapshotSelf;
	if (xmin_out)
		*xmin_out = InvalidTransactionId;

	rel = table_open(oids->chunk_group, AccessShareLock);
	for (int pass = 0; pass < (TransactionIdIsValid(hidden) ? 2 : 1); pass++)
	{
		ScanKeyInit(&key[0], Anum_chunk_group_storage_id, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum(st->storage_id));
		ScanKeyInit(&key[1], Anum_chunk_group_stripe_num, BTEqualStrategyNumber,
					F_INT8EQ, Int64GetDatum(stripe->stripe_id));
		if (only_cg >= 0)
		{
			ScanKeyInit(&key[2], Anum_chunk_group_chunk_group_num,
						BTEqualStrategyNumber, F_INT4EQ, Int32GetDatum(only_cg));
			nkeys = 3;
		}
		scan = systable_beginscan(rel, oids->chunk_group_pkey, true,
								  pass == 0 ? snap : SnapshotAny, nkeys, key);
		while ((tup = systable_getnext(scan)) != NULL)
		{
			bool		isnull;
			int			cg;
			bytea	   *mask;
			int			nrows;
			int			len;
			uint8	   *p;
			bool		any = false;

			if (pass == 1 && !inserted_by_rewrite(tup, hidden))
				continue;
			cg = DatumGetInt32(heap_getattr(tup, Anum_chunk_group_chunk_group_num,
											RelationGetDescr(rel), &isnull));
			if (cg < 0 || cg >= stripe->chunk_group_count)
				continue;
			if (xmin_out)
				*xmin_out = HeapTupleHeaderXminFrozen(tup->t_data) ?
					FrozenTransactionId : HeapTupleHeaderGetRawXmin(tup->t_data);
			mask = mask_in_tuple(tup, RelationGetDescr(rel));
			nrows = columnar_chunk_group_rows(stripe, cg);
			len = Min((int) VARSIZE_ANY_EXHDR(mask), columnar_mask_bytes(nrows));
			p = (uint8 *) VARDATA_ANY(mask);
			for (int i = 0; i < len; i++)
				if (p[i])
				{
					any = true;
					break;
				}
			if (any)
			{
				ColumnarDeleted d = palloc0(columnar_mask_bytes(nrows));

				memcpy(d, p, len);
				result[cg] = d;
			}
		}
		systable_endscan(scan);
	}
	table_close(rel, AccessShareLock);
	return result;
}

/*
 * Set the bits of "bits" in the folded mask of chunk group cg (VACUUM).
 */
void
columnar_store_folded(uint64 storage_id, ColumnarStripe *stripe, int cg,
					  ColumnarDeleted bits)
{
	MetadataOids *oids = get_meta_oids();
	MetaRel		m;
	SysScanDesc scan;
	ScanKeyData key[3];
	HeapTuple	tup;
	int			nbytes = columnar_mask_bytes(columnar_chunk_group_rows(stripe, cg));

	meta_open(&m, oids->chunk_group, RowExclusiveLock);
	ScanKeyInit(&key[0], Anum_chunk_group_storage_id, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum(storage_id));
	ScanKeyInit(&key[1], Anum_chunk_group_stripe_num, BTEqualStrategyNumber,
				F_INT8EQ, Int64GetDatum(stripe->stripe_id));
	ScanKeyInit(&key[2], Anum_chunk_group_chunk_group_num,
				BTEqualStrategyNumber, F_INT4EQ, Int32GetDatum(cg));
	scan = systable_beginscan(m.rel, oids->chunk_group_pkey, true, SnapshotSelf,
							  3, key);
	if ((tup = systable_getnext(scan)) != NULL)
	{
		bytea	   *old = mask_in_tuple(tup, RelationGetDescr(m.rel));
		bytea	   *nmask = palloc0(VARHDRSZ + nbytes);
		Datum		values[Natts_chunk_group];
		bool		nulls[Natts_chunk_group] = {0};
		bool		repl[Natts_chunk_group] = {0};
		HeapTuple	newtup;
		uint8	   *p = (uint8 *) VARDATA(nmask);

		SET_VARSIZE(nmask, VARHDRSZ + nbytes);
		memcpy(p, VARDATA_ANY(old), Min((int) VARSIZE_ANY_EXHDR(old), nbytes));
		for (int i = 0; i < nbytes; i++)
			p[i] |= bits[i];
		values[Anum_chunk_group_deleted_mask - 1] = PointerGetDatum(nmask);
		repl[Anum_chunk_group_deleted_mask - 1] = true;
		newtup = heap_modify_tuple(tup, RelationGetDescr(m.rel), values, nulls,
								   repl);
		meta_update(&m, &tup->t_self, newtup);
		heap_freetuple(newtup);
	}
	systable_endscan(scan);
	meta_close(&m, RowExclusiveLock);
}

/* ----------------------------------------------------------------
 * Removing metadata of a storage
 * ----------------------------------------------------------------
 */
static void
delete_rows_by_storage(Oid relid, Oid indexid, uint64 storage_id)
{
	Relation	rel = table_open(relid, RowExclusiveLock);
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tup;

	ScanKeyInit(&key, 1, BTEqualStrategyNumber, F_INT8EQ,
				Int64GetDatum(storage_id));
	scan = systable_beginscan(rel, indexid, true, SnapshotSelf, 1, &key);
	while ((tup = systable_getnext(scan)) != NULL)
	{
		TM_FailureData tmfd;

		/*
		 * Rows written by the current command can't be deleted by it; they
		 * are left behind as unreferenced garbage (never the case for the
		 * DDL paths that get here).
		 */
		(void) heap_delete(rel, &tup->t_self, GetCurrentCommandId(true),
						   0, InvalidSnapshot, true, &tmfd);
	}
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
}

void
columnar_delete_storage_metadata(uint64 storage_id)
{
	MetadataOids *oids;

	if (storage_id == 0)
		return;
	oids = get_meta_oids();
	delete_rows_by_storage(oids->stripe, oids->stripe_pkey, storage_id);
	delete_rows_by_storage(oids->chunk_group, oids->chunk_group_pkey, storage_id);
	delete_rows_by_storage(oids->chunk, oids->chunk_pkey, storage_id);
	delete_rows_by_storage(oids->row_state, oids->row_state_key, storage_id);
	delete_rows_by_storage(oids->reservation, oids->reservation_idx, storage_id);
}

/* ----------------------------------------------------------------
 * Statistics over all stripes (VACUUM)
 * ----------------------------------------------------------------
 */
void
columnar_compute_live_stats(Relation rel, uint64 *rows, uint64 *deleted,
							uint64 *max_end)
{
	ColumnarStorage st;
	ColumnarStripe *stripes;
	int			n;

	columnar_get_storage(rel, &st);
	*rows = 0;
	*deleted = 0;
	if (max_end)
		*max_end = 0;
	stripes = columnar_load_stripes(&st, SnapshotSelf, &n);
	for (int i = 0; i < n; i++)
	{
		*rows += stripes[i].row_count;
		if (deleted)
		{
			ColumnarDeleted *d = columnar_load_deleted(&st, &stripes[i],
													   SnapshotSelf, -1);

			for (int cg = 0; cg < stripes[i].chunk_group_count; cg++)
				*deleted += columnar_count_deleted(d[cg],
												   columnar_chunk_group_rows(&stripes[i], cg));
		}
		if (max_end && stripes[i].file_offset + stripes[i].data_length > *max_end)
			*max_end = stripes[i].file_offset + stripes[i].data_length;
	}
	pfree(stripes);
}

/* ----------------------------------------------------------------
 * Options
 * ----------------------------------------------------------------
 */
void
columnar_get_options(Oid relid, ColumnarOptions *opts)
{
	MetadataOids *oids = get_meta_oids();
	Relation	rel;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tup;

	opts->stripe_row_limit = columnar_stripe_row_limit;
	opts->chunk_group_row_limit = columnar_chunk_group_row_limit;
	opts->compression = columnar_compression;
	opts->compression_level = columnar_compression_level;

	rel = table_open(oids->options, AccessShareLock);
	ScanKeyInit(&key, Anum_options_relid, BTEqualStrategyNumber, F_OIDEQ,
				ObjectIdGetDatum(relid));
	scan = systable_beginscan(rel, oids->options_pkey, true, SnapshotSelf,
							  1, &key);
	if ((tup = systable_getnext(scan)) != NULL)
	{
		Datum		values[Natts_options];
		bool		nulls[Natts_options];

		heap_deform_tuple(tup, RelationGetDescr(rel), values, nulls);
		if (!nulls[Anum_options_stripe_row_limit - 1])
			opts->stripe_row_limit = DatumGetInt32(values[Anum_options_stripe_row_limit - 1]);
		if (!nulls[Anum_options_chunk_group_row_limit - 1])
			opts->chunk_group_row_limit = DatumGetInt32(values[Anum_options_chunk_group_row_limit - 1]);
		if (!nulls[Anum_options_compression - 1])
		{
			char	   *name = TextDatumGetCString(values[Anum_options_compression - 1]);
			int			c = columnar_compression_from_name(name);

			if (c != COLUMNAR_COMPRESSION_INVALID &&
				columnar_compression_available(c))
				opts->compression = c;
		}
		if (!nulls[Anum_options_compression_level - 1])
			opts->compression_level = DatumGetInt32(values[Anum_options_compression_level - 1]);
	}
	systable_endscan(scan);
	table_close(rel, AccessShareLock);
}

void
columnar_delete_options(Oid relid)
{
	MetadataOids *oids = get_meta_oids();
	Relation	rel;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tup;

	rel = table_open(oids->options, RowExclusiveLock);
	ScanKeyInit(&key, Anum_options_relid, BTEqualStrategyNumber, F_OIDEQ,
				ObjectIdGetDatum(relid));
	scan = systable_beginscan(rel, oids->options_pkey, true, SnapshotSelf,
							  1, &key);
	while ((tup = systable_getnext(scan)) != NULL)
		simple_heap_delete(rel, &tup->t_self);
	systable_endscan(scan);
	table_close(rel, RowExclusiveLock);
}

static Relation
open_columnar_for_user(Oid relid, AclMode mode, bool owner)
{
	Relation	rel = relation_open(relid, AccessShareLock);

	if (!columnar_is_columnar_rel(rel))
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("\"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	if (owner)
	{
		if (!object_ownercheck(RelationRelationId, relid, GetUserId()))
			aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_TABLE,
						   RelationGetRelationName(rel));
	}
	else if (pg_class_aclcheck(relid, GetUserId(), mode) != ACLCHECK_OK)
		aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_TABLE,
					   RelationGetRelationName(rel));
	return rel;
}

static void
validate_option_values(int compression, int level, int stripe_rows,
					   int cg_rows)
{
	if (compression != COLUMNAR_COMPRESSION_INVALID &&
		!columnar_compression_available(compression))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("compression \"%s\" is not supported by this build",
						columnar_compression_name(compression))));
	if (level != -1 && (level < 1 || level > COLUMNAR_MAX_COMPRESSION_LEVEL))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("compression_level must be between 1 and %d",
						COLUMNAR_MAX_COMPRESSION_LEVEL)));
	if (stripe_rows != -1 &&
		(stripe_rows < COLUMNAR_MIN_STRIPE_ROWS ||
		 stripe_rows > COLUMNAR_MAX_STRIPE_ROWS))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("stripe_row_limit must be between %d and %d",
						COLUMNAR_MIN_STRIPE_ROWS, COLUMNAR_MAX_STRIPE_ROWS)));
	if (cg_rows != -1 &&
		(cg_rows < COLUMNAR_MIN_CHUNK_GROUP_ROWS ||
		 cg_rows > COLUMNAR_MAX_CHUNK_GROUP_ROWS))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("chunk_group_row_limit must be between %d and %d",
						COLUMNAR_MIN_CHUNK_GROUP_ROWS,
						COLUMNAR_MAX_CHUNK_GROUP_ROWS)));
}

/*
 * Update the options row of relid.  For each field, set[i] says whether it
 * changes; a changed field becomes NULL (default) if isnull[i].
 */
static void
update_options_row(Oid relid, bool *set, Datum *newvals, bool *newnulls)
{
	MetadataOids *oids = get_meta_oids();
	MetaRel		m;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tup;
	Datum		values[Natts_options];
	bool		nulls[Natts_options];
	bool		found = false;
	bool		allnull = true;

	meta_open(&m, oids->options, RowExclusiveLock);
	for (int i = 0; i < Natts_options; i++)
	{
		values[i] = (Datum) 0;
		nulls[i] = true;
	}

	ScanKeyInit(&key, Anum_options_relid, BTEqualStrategyNumber, F_OIDEQ,
				ObjectIdGetDatum(relid));
	scan = systable_beginscan(m.rel, oids->options_pkey, true, SnapshotSelf,
							  1, &key);
	if ((tup = systable_getnext(scan)) != NULL)
	{
		heap_deform_tuple(tup, RelationGetDescr(m.rel), values, nulls);
		for (int i = 1; i < Natts_options; i++)
			if (!nulls[i])
				values[i] = datumCopy(values[i], TupleDescAttr(RelationGetDescr(m.rel), i)->attbyval,
									  TupleDescAttr(RelationGetDescr(m.rel), i)->attlen);
		simple_heap_delete(m.rel, &tup->t_self);
		found = true;
	}
	systable_endscan(scan);
	(void) found;

	values[0] = ObjectIdGetDatum(relid);
	nulls[0] = false;
	for (int i = 1; i < Natts_options; i++)
	{
		if (set[i])
		{
			values[i] = newvals[i];
			nulls[i] = newnulls[i];
		}
		if (!nulls[i])
			allnull = false;
	}
	if (!allnull)
	{
		CommandCounterIncrement();
		meta_insert(&m, values, nulls, GetCurrentCommandId(true), NULL);
	}
	meta_close(&m, RowExclusiveLock);
	CommandCounterIncrement();
}

PG_FUNCTION_INFO_V1(pg_columnar_set_options);
Datum
pg_columnar_set_options(PG_FUNCTION_ARGS)
{
	Oid			relid;
	Relation	rel;
	bool		set[Natts_options] = {0};
	Datum		values[Natts_options] = {0};
	bool		nulls[Natts_options] = {0};
	int			compression = COLUMNAR_COMPRESSION_INVALID;
	int			level = -1;
	int			stripe_rows = -1;
	int			cg_rows = -1;

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("relation must not be NULL")));
	relid = PG_GETARG_OID(0);
	rel = open_columnar_for_user(relid, ACL_SELECT, true);

	if (!PG_ARGISNULL(1))
	{
		char	   *name = text_to_cstring(PG_GETARG_TEXT_PP(1));

		compression = columnar_compression_from_name(name);
		if (compression == COLUMNAR_COMPRESSION_INVALID)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("unknown compression \"%s\"", name),
					 errhint("Valid values are none, pglz, lz4 and zstd.")));
		set[Anum_options_compression - 1] = true;
		values[Anum_options_compression - 1] =
			CStringGetTextDatum(columnar_compression_name(compression));
	}
	if (!PG_ARGISNULL(2))
	{
		level = PG_GETARG_INT32(2);
		set[Anum_options_compression_level - 1] = true;
		values[Anum_options_compression_level - 1] = Int32GetDatum(level);
	}
	if (!PG_ARGISNULL(3))
	{
		stripe_rows = PG_GETARG_INT32(3);
		set[Anum_options_stripe_row_limit - 1] = true;
		values[Anum_options_stripe_row_limit - 1] = Int32GetDatum(stripe_rows);
	}
	if (!PG_ARGISNULL(4))
	{
		cg_rows = PG_GETARG_INT32(4);
		set[Anum_options_chunk_group_row_limit - 1] = true;
		values[Anum_options_chunk_group_row_limit - 1] = Int32GetDatum(cg_rows);
	}
	validate_option_values(compression, level, stripe_rows, cg_rows);

	/* make sure buffered rows are written with the old settings */
	columnar_flush_relation(rel);
	update_options_row(relid, set, values, nulls);
	relation_close(rel, AccessShareLock);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(pg_columnar_reset_options);
Datum
pg_columnar_reset_options(PG_FUNCTION_ARGS)
{
	Oid			relid;
	Relation	rel;
	bool		set[Natts_options] = {0};
	Datum		values[Natts_options] = {0};
	bool		nulls[Natts_options];

	if (PG_ARGISNULL(0))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("relation must not be NULL")));
	relid = PG_GETARG_OID(0);
	rel = open_columnar_for_user(relid, ACL_SELECT, true);
	for (int i = 0; i < Natts_options; i++)
		nulls[i] = true;
	set[Anum_options_compression - 1] = !PG_ARGISNULL(1) && PG_GETARG_BOOL(1);
	set[Anum_options_compression_level - 1] = !PG_ARGISNULL(2) && PG_GETARG_BOOL(2);
	set[Anum_options_stripe_row_limit - 1] = !PG_ARGISNULL(3) && PG_GETARG_BOOL(3);
	set[Anum_options_chunk_group_row_limit - 1] = !PG_ARGISNULL(4) && PG_GETARG_BOOL(4);

	columnar_flush_relation(rel);
	update_options_row(relid, set, values, nulls);
	relation_close(rel, AccessShareLock);
	PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(pg_columnar_get_options);
Datum
pg_columnar_get_options(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel = open_columnar_for_user(relid, ACL_SELECT, false);
	ColumnarOptions opts;
	TupleDesc	tupdesc;
	Datum		values[4];
	bool		nulls[4] = {0};

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");
	columnar_get_options(relid, &opts);
	values[0] = CStringGetTextDatum(columnar_compression_name(opts.compression));
	values[1] = Int32GetDatum(opts.compression_level);
	values[2] = Int32GetDatum(opts.stripe_row_limit);
	values[3] = Int32GetDatum(opts.chunk_group_row_limit);
	relation_close(rel, AccessShareLock);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}


/* ----------------------------------------------------------------
 * Introspection
 * ----------------------------------------------------------------
 */
static uint64
stripe_deleted_rows(ColumnarStorage *st, ColumnarStripe *s, Snapshot snap,
					int only_cg)
{
	ColumnarDeleted *d = columnar_load_deleted(st, s, snap, only_cg);
	uint64		deleted = 0;

	for (int cg = 0; cg < s->chunk_group_count; cg++)
		if (only_cg < 0 || cg == only_cg)
			deleted += columnar_count_deleted(d[cg],
											  columnar_chunk_group_rows(s, cg));
	return deleted;
}

PG_FUNCTION_INFO_V1(pg_columnar_info);
Datum
pg_columnar_info(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel = open_columnar_for_user(relid, ACL_SELECT, false);
	TupleDesc	tupdesc;
	Datum		values[9];
	bool		nulls[9] = {0};
	ColumnarStorage st;
	ColumnarStripe *stripes;
	int			n;
	uint64		cgs = 0,
				rows = 0,
				deleted = 0,
				data = 0,
				raw = 0;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	columnar_get_storage(rel, &st);
	stripes = columnar_load_stripes(&st, GetActiveSnapshot(), &n);
	for (int i = 0; i < n; i++)
	{
		cgs += stripes[i].chunk_group_count;
		rows += stripes[i].row_count;
		data += stripes[i].data_length;
		raw += stripes[i].raw_length;
		deleted += stripe_deleted_rows(&st, &stripes[i], GetActiveSnapshot(), -1);
	}
	values[0] = Int64GetDatum(n);
	values[1] = Int64GetDatum(cgs);
	values[2] = Int64GetDatum(rows);
	values[3] = Int64GetDatum(deleted);
	values[4] = Int64GetDatum(rows - deleted);
	values[5] = Int64GetDatum(data);
	values[6] = Int64GetDatum(raw);
	if (data > 0)
		values[7] = Float8GetDatum((double) raw / (double) data);
	else
		nulls[7] = true;
	values[8] = Int64GetDatum((int64) table_relation_size(rel, InvalidForkNumber));
	relation_close(rel, AccessShareLock);
	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

PG_FUNCTION_INFO_V1(pg_columnar_stripes);
Datum
pg_columnar_stripes(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel = open_columnar_for_user(relid, ACL_SELECT, false);
	ColumnarStorage st;
	ColumnarStripe *stripes;
	int			n;

	InitMaterializedSRF(fcinfo, 0);
	columnar_get_storage(rel, &st);
	stripes = columnar_load_stripes(&st, GetActiveSnapshot(), &n);
	for (int i = 0; i < n; i++)
	{
		ColumnarStripe *s = &stripes[i];
		Datum		values[11];
		bool		nulls[11] = {0};

		values[0] = Int64GetDatum(s->stripe_id);
		values[1] = Int64GetDatum(s->first_row);
		values[2] = Int64GetDatum(s->row_count);
		values[3] = Int64GetDatum(stripe_deleted_rows(&st, s, GetActiveSnapshot(), -1));
		values[4] = Int32GetDatum(s->chunk_group_count);
		values[5] = Int32GetDatum(s->chunk_group_row_limit);
		values[6] = Int32GetDatum(s->column_count);
		values[7] = Int64GetDatum(s->file_offset);
		values[8] = Int64GetDatum(s->data_length);
		values[9] = Int64GetDatum(s->raw_length);
		if (s->data_length > 0)
			values[10] = Float8GetDatum((double) s->raw_length / (double) s->data_length);
		else
			nulls[10] = true;
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	relation_close(rel, AccessShareLock);
	return (Datum) 0;
}

PG_FUNCTION_INFO_V1(pg_columnar_chunk_groups);
Datum
pg_columnar_chunk_groups(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel = open_columnar_for_user(relid, ACL_SELECT, false);
	ColumnarStorage st;
	ColumnarStripe *stripes;
	int			n;

	InitMaterializedSRF(fcinfo, 0);
	columnar_get_storage(rel, &st);
	stripes = columnar_load_stripes(&st, GetActiveSnapshot(), &n);
	for (int i = 0; i < n; i++)
	{
		ColumnarStripe *s = &stripes[i];
		ColumnarDeleted *d = columnar_load_deleted(&st, s, GetActiveSnapshot(), -1);

		for (int cg = 0; cg < s->chunk_group_count; cg++)
		{
			Datum		values[4];
			bool		nulls[4] = {0};
			int			nrows = columnar_chunk_group_rows(s, cg);

			values[0] = Int64GetDatum(s->stripe_id);
			values[1] = Int32GetDatum(cg);
			values[2] = Int32GetDatum(nrows);
			values[3] = Int32GetDatum((int32) columnar_count_deleted(d[cg], nrows));
			tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
		}
	}
	relation_close(rel, AccessShareLock);
	return (Datum) 0;
}

PG_FUNCTION_INFO_V1(pg_columnar_chunks);
Datum
pg_columnar_chunks(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel = open_columnar_for_user(relid, ACL_SELECT, false);
	ColumnarStorage st;
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int			natts = tupdesc->natts;
	ColumnarStripe *stripes;
	int			n;

	InitMaterializedSRF(fcinfo, 0);
	columnar_get_storage(rel, &st);
	stripes = columnar_load_stripes(&st, GetActiveSnapshot(), &n);
	for (int i = 0; i < n; i++)
	{
		ColumnarStripe *s = &stripes[i];
		ColumnarChunk *chunks = palloc(sizeof(ColumnarChunk) *
									   Max(s->chunk_group_count, 1) * natts);

		columnar_load_chunks(st.storage_id, s, tupdesc, NULL, -1, chunks);
		for (int a = 0; a < natts; a++)
		{
			Form_pg_attribute attr = TupleDescAttr(tupdesc, a);

			for (int cg = 0; cg < s->chunk_group_count; cg++)
			{
				ColumnarChunk *c = &chunks[cg * natts + a];
				Datum		values[10];
				bool		nulls[10] = {0};

				if (!c->present)
					continue;
				values[0] = Int64GetDatum(s->stripe_id);
				values[1] = Int32GetDatum(a + 1);
				values[2] = Int32GetDatum(cg);
				values[3] = Int32GetDatum(c->value_count);
				if (c->has_minmax)
				{
					Oid			typoutput;
					bool		isvarlena;

					getTypeOutputInfo(attr->atttypid, &typoutput, &isvarlena);
					values[4] = CStringGetTextDatum(OidOutputFunctionCall(typoutput, c->min_value));
					values[5] = CStringGetTextDatum(OidOutputFunctionCall(typoutput, c->max_value));
				}
				else
					nulls[4] = nulls[5] = true;
				values[6] = CStringGetTextDatum(columnar_compression_name(c->compression));
				values[7] = Int32GetDatum(c->compression_level);
				values[8] = Int64GetDatum((int64) c->value_length + c->exists_length);
				values[9] = Int64GetDatum((int64) c->value_raw_length + c->exists_length);
				tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
			}
		}
		pfree(chunks);
	}
	relation_close(rel, AccessShareLock);
	return (Datum) 0;
}
