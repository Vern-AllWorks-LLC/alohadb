/*-------------------------------------------------------------------------
 *
 * pg_columnar.h
 *	  Shared declarations for the pg_columnar table access method.
 *
 * pg_columnar stores a table as a sequence of stripes.  Each stripe holds
 * up to stripe_row_limit rows and is divided into chunk groups of
 * chunk_group_row_limit rows; inside a chunk group every column is stored
 * as an independently compressed chunk, so a scan only has to read and
 * decompress the columns it needs, and chunk groups whose min/max values
 * cannot satisfy a qual are skipped altogether.
 *
 * Stripe data lives in the relation's main fork (block 0 is a metapage,
 * the rest is an append-only logical byte stream).  All the metadata that
 * describes stripes, chunk groups and chunks is kept in ordinary heap tables
 * of the extension's internal schema, so it is WAL-logged and MVCC-visible
 * for free: a stripe whose metadata row is invisible to a snapshot is
 * invisible, and an aborted write leaves only unreferenced bytes behind.
 *
 * Row-level state (deletions, updates and row locks) is kept in the heap
 * table aloha_columnar.row_state, one small record per affected row; see
 * columnar_rowstate.c.  Deletions that are visible to every snapshot are
 * folded into compact per-chunk-group bitmaps by VACUUM.
 *
 * The design follows the column-store literature (C-Store, 2005, and the
 * public descriptions of PAX-style row-group layouts); no third-party
 * columnar source code was used.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/pg_columnar.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_COLUMNAR_H
#define PG_COLUMNAR_H

#include "postgres.h"

#include "access/htup.h"
#include "access/htup_details.h"
#include "access/relscan.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "nodes/bitmapset.h"
#include "port/atomics.h"
#include "storage/bufpage.h"
#include "storage/itemptr.h"
#include "utils/relcache.h"
#include "utils/snapshot.h"

/* ----------------------------------------------------------------
 * On-disk format
 * ----------------------------------------------------------------
 */
#define COLUMNAR_MAGIC				0x434F4C4D	/* "COLM" */
#define COLUMNAR_VERSION			3
#define COLUMNAR_METAPAGE_BLKNO		0
#define COLUMNAR_FIRST_DATA_BLKNO	1
#define COLUMNAR_BYTES_PER_PAGE		(BLCKSZ - SizeOfPageHeaderData)

/* row numbers are mapped to TIDs using heap-compatible offsets */
#define COLUMNAR_ROWS_PER_TID_BLOCK	MaxHeapTuplesPerPage
#define COLUMNAR_FIRST_ROW_NUMBER	((uint64) 1)
#define COLUMNAR_MAX_ROW_NUMBER \
	((uint64) (MaxBlockNumber) * COLUMNAR_ROWS_PER_TID_BLOCK)

/* option limits */
#define COLUMNAR_MIN_STRIPE_ROWS		100
#define COLUMNAR_MAX_STRIPE_ROWS		10000000
#define COLUMNAR_MIN_CHUNK_GROUP_ROWS	100
#define COLUMNAR_MAX_CHUNK_GROUP_ROWS	50000	/* mask must fit in-line */
#define COLUMNAR_DEFAULT_STRIPE_ROWS	150000
#define COLUMNAR_DEFAULT_CHUNK_GROUP_ROWS 10000
#define COLUMNAR_DEFAULT_COMPRESSION_LEVEL 3
#define COLUMNAR_INITIAL_RESERVATION	1024
#define COLUMNAR_MAX_COMPRESSION_LEVEL	19

/* memory budget: close a stripe early when a chunk group gets this big */
#define COLUMNAR_MAX_CHUNK_GROUP_BYTES	((Size) 128 * 1024 * 1024)
#define COLUMNAR_MAX_STRIPE_BYTES		((Size) 512 * 1024 * 1024)
/* min/max values bigger than this are not stored */
#define COLUMNAR_MAX_MINMAX_BYTES		256

/* row_state.state values */
#define COLUMNAR_ROW_ANCHOR		0	/* row is live; record only anchors locks */
#define COLUMNAR_ROW_DELETED	1	/* row deleted */
#define COLUMNAR_ROW_UPDATED	2	/* row updated; next_row is the new version */

typedef enum ColumnarCompression
{
	COLUMNAR_COMPRESSION_NONE = 0,
	COLUMNAR_COMPRESSION_PGLZ = 1,
	COLUMNAR_COMPRESSION_LZ4 = 2,
	COLUMNAR_COMPRESSION_ZSTD = 3,
} ColumnarCompression;

#define COLUMNAR_COMPRESSION_INVALID (-1)

/*
 * Contents of block 0.  The reservation counters only move forward; all
 * fields are updated with GenericXLog while holding an exclusive lock on
 * the metapage.  None of this is transactional: the counters used for
 * planner estimates are approximate by design.
 */
typedef struct ColumnarMetapage
{
	uint32		magic;
	uint32		version;
	uint64		storage_id;		/* key of this storage's metadata rows */
	uint64		reserved_row_number;	/* next unreserved row number */
	uint64		reserved_offset;	/* next unreserved logical byte */
	uint64		reserved_stripe_id; /* next stripe id */

	/*
	 * FullTransactionId of the VACUUM FULL / CLUSTER that wrote this storage
	 * (0 if none, or once it is visible to every snapshot).  Metadata rows
	 * inserted by that transaction count as visible to snapshots that are
	 * older than it; see columnar_hidden_rewrite_xid().
	 */
	uint64		rewrite_fxid;

	/* planner estimates */
	uint64		rows_written;	/* rows in all stripes ever written */
	uint64		est_live_rows;	/* live rows counted by the last VACUUM */
	uint64		est_rows_written;	/* rows_written at that time */
} ColumnarMetapage;

/*
 * What metadata readers need to know about a storage.
 */
typedef struct ColumnarStorage
{
	uint64		storage_id;		/* 0: nothing written yet */
	TransactionId rewrite_xid;	/* see ColumnarMetapage.rewrite_fxid */
} ColumnarStorage;

/* ----------------------------------------------------------------
 * In-memory metadata
 * ----------------------------------------------------------------
 */
typedef struct ColumnarStripe
{
	uint64		stripe_id;
	uint64		first_row;
	uint64		row_count;
	uint64		file_offset;
	uint64		data_length;
	uint64		raw_length;
	int32		column_count;
	int32		chunk_group_row_limit;
	int32		chunk_group_count;
	TransactionId insert_xid;	/* preserved inserter (rewrites), or invalid */
} ColumnarStripe;

typedef struct ColumnarChunk
{
	bool		present;
	uint64		chunk_offset;	/* relative to stripe file_offset */
	uint32		exists_length;	/* 0 => no NULLs in this chunk */
	uint32		value_length;	/* stored length of value stream */
	uint32		value_raw_length;	/* uncompressed length */
	int32		compression;
	int32		compression_level;
	uint32		value_count;	/* number of non-NULL values */
	bool		has_minmax;		/* usable for the column's current type */
	Oid			minmax_type;	/* type the min/max were computed with */
	Oid			minmax_collation;	/* ... and collation */
	Datum		min_value;
	Datum		max_value;
} ColumnarChunk;

/* per-relation options (resolved: GUC defaults filled in) */
typedef struct ColumnarOptions
{
	int			stripe_row_limit;
	int			chunk_group_row_limit;
	int			compression;
	int			compression_level;
} ColumnarOptions;

/*
 * A compiled chunk-group filter: "column <strategy> value".  The planner
 * extracts these from simple quals; the reader evaluates them against the
 * per-chunk min/max values.
 */
typedef struct ColumnarSkipKey
{
	AttrNumber	attno;
	int			strategy;		/* BTLessStrategyNumber ... */
	Datum		value;
	Oid			collation;
	FmgrInfo	le_fn;			/* min <= value (or < for strict) */
	FmgrInfo	ge_fn;			/* max >= value (or > for strict) */
	bool		have_le;
	bool		have_ge;
} ColumnarSkipKey;

/* decoded columns of one chunk group */
typedef struct ColumnarChunkGroupData
{
	int			nrows;
	Datum	  **values;			/* [natts][nrows], NULL if not loaded */
	bool	  **nulls;
} ColumnarChunkGroupData;

/*
 * Deleted-row bitmap of a chunk group as seen by one snapshot: bit r is set
 * if row r of the chunk group is deleted.  NULL means no row is deleted.
 */
typedef uint8 *ColumnarDeleted;

static inline bool
columnar_deleted_test(ColumnarDeleted d, int bit)
{
	return d != NULL && (d[bit / 8] & (1 << (bit % 8))) != 0;
}

static inline void
columnar_deleted_set(ColumnarDeleted d, int bit)
{
	d[bit / 8] |= (1 << (bit % 8));
}

static inline int
columnar_mask_bytes(int nrows)
{
	return (nrows + 7) / 8;
}

/* identity of an MVCC snapshot, for caches that are only valid for it */
typedef struct ColumnarSnapKey
{
	Snapshot	snapshot;
	TransactionId xmin;
	TransactionId xmax;
	CommandId	curcid;
} ColumnarSnapKey;

/* one decoded chunk group in a fetcher's cache */
#define COLUMNAR_FETCH_CACHE_SIZE	8
typedef struct ColumnarCachedChunkGroup
{
	bool		valid;
	uint64		stripe_id;
	int			cg_index;
	uint64		last_used;
	MemoryContext cxt;
	ColumnarChunkGroupData cg;

	/* deleted rows as seen by an MVCC snapshot (in cxt) */
	bool		deleted_valid;
	ColumnarSnapKey deleted_snap;
	ColumnarDeleted deleted;
	int			probes;			/* single-row probes done for deleted_snap */
} ColumnarCachedChunkGroup;

/*
 * Row fetcher: random access by row number with a small LRU cache of
 * decoded chunk groups.  Used for index scans, bitmap scans, sample scans
 * and single-row fetches.
 */
typedef struct ColumnarFetcher
{
	Relation	rel;
	MemoryContext cxt;			/* long lived */
	MemoryContext tmp_cxt;		/* reset for every fetch */
	ColumnarStorage storage;

	/* cached stripe lookup */
	bool		have_stripe;
	ColumnarStripe stripe;
	ColumnarSnapKey stripe_snap;	/* snapshot == NULL: valid for Self */

	/* cached decoded chunk groups (all columns) */
	ColumnarCachedChunkGroup cache[COLUMNAR_FETCH_CACHE_SIZE];
	uint64		use_counter;
	ColumnarCachedChunkGroup *cur;	/* the current one */
} ColumnarFetcher;

/*
 * Sequential scan state.
 */
typedef struct ColumnarReadState
{
	Relation	rel;
	Snapshot	snapshot;
	ColumnarStorage storage;
	int			natts;
	TupleDesc	tupdesc;		/* descriptor used for decoding */
	bool		tupdesc_set;
	bool	   *needed;			/* [natts] columns to decode */
	bool		ignore_masks;	/* SnapshotAny: return deleted rows too */
	bool		report_deleted; /* compute row_deleted even if ignoring */

	ColumnarSkipKey *skip_keys;
	int			nskip_keys;
	uint64		chunk_groups_removed;

	ColumnarStripe *stripes;
	int			nstripes;
	int			stripe_pos;		/* position in stripes[] (serial) */
	int			cur_stripe;		/* index of stripe being read, -1 none */

	/* parallel */
	pg_atomic_uint64 *parallel_next;
	pg_atomic_uint64 *shared_removed;

	/* stripe-level state */
	MemoryContext stripe_cxt;
	ColumnarChunk *chunks;		/* [ncg * natts] */
	ColumnarDeleted *deleted;	/* [ncg] or NULL entries */
	int			cur_cg;

	/* chunk-group state */
	MemoryContext cg_cxt;
	ColumnarChunkGroupData cg;
	int			cur_row;		/* row index within chunk group */
	bool		row_deleted;	/* set for each returned row */

	/* optional row number range (analyze) */
	uint64		min_row;
	uint64		max_row;		/* exclusive, 0 = no limit */
	bool		range_done;
} ColumnarReadState;

typedef struct ColumnarScanDescData
{
	TableScanDescData base;
	ColumnarReadState *rs;
	MemoryContext scan_cxt;
	bool		started;

	/* bitmap / sample scans */
	ColumnarFetcher *fetcher;
	TBMIterateResult tbmres;
	OffsetNumber offsets[MaxHeapTuplesPerPage];
	int			noffsets;
	int			cur_offset;
	bool		tbm_lossy;
	bool		have_block;
	BlockNumber sample_block;
	BlockNumber sample_nblocks;

	/* analyze */
	BlockNumber analyze_nblocks;
	uint64		analyze_row;
	uint64		analyze_row_end;
} ColumnarScanDescData;

typedef ColumnarScanDescData *ColumnarScanDesc;

typedef struct ParallelColumnarScanDescData
{
	ParallelTableScanDescData base;
	pg_atomic_uint64 next_stripe;
} ParallelColumnarScanDescData;

/* ----------------------------------------------------------------
 * TID <-> row number
 * ----------------------------------------------------------------
 */
static inline void
columnar_row_to_tid(uint64 rownum, ItemPointer tid)
{
	ItemPointerSet(tid,
				   (BlockNumber) (rownum / COLUMNAR_ROWS_PER_TID_BLOCK),
				   (OffsetNumber) (rownum % COLUMNAR_ROWS_PER_TID_BLOCK + 1));
}

static inline uint64
columnar_tid_to_row(ItemPointer tid)
{
	return (uint64) ItemPointerGetBlockNumberNoCheck(tid) *
		COLUMNAR_ROWS_PER_TID_BLOCK +
		ItemPointerGetOffsetNumberNoCheck(tid) - 1;
}

static inline void
columnar_snapkey_set(ColumnarSnapKey *k, Snapshot snapshot)
{
	k->snapshot = snapshot;
	if (snapshot != NULL)
	{
		k->xmin = snapshot->xmin;
		k->xmax = snapshot->xmax;
		k->curcid = snapshot->curcid;
	}
}

static inline bool
columnar_snapkey_matches(ColumnarSnapKey *k, Snapshot snapshot)
{
	return k->snapshot == snapshot && snapshot != NULL &&
		IsMVCCSnapshot(snapshot) &&
		snapshot->xmin == k->xmin && snapshot->xmax == k->xmax &&
		snapshot->curcid == k->curcid;
}

/* ----------------------------------------------------------------
 * Globals (columnar_tableam.c)
 * ----------------------------------------------------------------
 */
extern int	columnar_compression;
extern int	columnar_compression_level;
extern int	columnar_stripe_row_limit;
extern int	columnar_chunk_group_row_limit;
extern bool columnar_enable_custom_scan;
extern bool columnar_enable_chunk_group_filtering;
extern bool columnar_enable_parallel_scan;

extern bool columnar_is_columnar_rel(Relation rel);

/* ----------------------------------------------------------------
 * columnar_storage.c
 * ----------------------------------------------------------------
 */
extern bool columnar_read_metapage(Relation rel, ColumnarMetapage *meta);
extern uint64 columnar_storage_id_noerror(Relation rel);
extern uint64 columnar_storage_id(Relation rel);
extern void columnar_get_storage(Relation rel, ColumnarStorage *st);
extern uint64 columnar_ensure_metapage(Relation rel);
extern uint64 columnar_reserve_rows(Relation rel, uint64 count);
extern bool columnar_extend_rows(Relation rel, uint64 expected_next,
								 uint64 count);
extern void columnar_reserve_stripe(Relation rel, uint64 length,
									uint64 nrows, uint64 *offset,
									uint64 *stripe_id);
extern void columnar_set_rewrite_xid(Relation rel, FullTransactionId fxid);
extern void columnar_set_estimates(Relation rel, uint64 live_rows,
								   uint64 rows_written);
extern void columnar_write_bytes(Relation rel, uint64 offset,
								 const char *data, uint64 length);
extern void columnar_read_bytes(Relation rel, uint64 offset, char *dest,
								uint64 length, BufferAccessStrategy strategy);
extern BlockNumber columnar_blocks_for_offset(uint64 offset);
extern void columnar_truncate_storage(Relation rel, uint64 keep_offset);

/* ----------------------------------------------------------------
 * columnar_compression.c
 * ----------------------------------------------------------------
 */
extern bool columnar_compression_available(int compression);
extern const char *columnar_compression_name(int compression);
extern int	columnar_compression_from_name(const char *name);
extern char *columnar_compress(int compression, int level,
							   const char *src, uint32 srclen,
							   uint32 *dstlen, int *used_compression);
extern void columnar_decompress(int compression, const char *src,
								uint32 srclen, char *dst, uint32 rawlen);

/* ----------------------------------------------------------------
 * columnar_metadata.c
 * ----------------------------------------------------------------
 */
typedef struct ColumnarStripeRegistration
{
	Oid			relid;
	uint64		storage_id;
	ColumnarStripe stripe;		/* includes insert_xid */
	int			natts;
	ColumnarChunk *chunks;		/* [ncg * natts] */
	bytea	  **minmax_bytes;	/* [ncg * natts * 2] serialized min/max */
	bytea	  **masks;			/* [ncg] rows dead from birth */
	CommandId	cid;
	SubTransactionId owner_subid;
	SubTransactionId reg_subid; /* InvalidSubTransactionId => pending */
} ColumnarStripeRegistration;

/* status of a transaction id as far as row visibility is concerned */
typedef enum ColumnarXidStatus
{
	COLUMNAR_XID_COMMITTED,		/* or frozen */
	COLUMNAR_XID_CURRENT,		/* current transaction (or a subxact of it) */
	COLUMNAR_XID_IN_PROGRESS,
	COLUMNAR_XID_ABORTED,
} ColumnarXidStatus;

extern Oid	columnar_rowstate_relid(void);
extern Oid	columnar_rowstate_indexid(void);
extern void columnar_reset_metadata_cache(void);
extern TransactionId columnar_hidden_rewrite_xid(ColumnarStorage *st,
												 Snapshot snapshot);
extern ColumnarXidStatus columnar_xid_status(TransactionId xid);
extern bool columnar_xid_visible(TransactionId xid, Snapshot snapshot);
extern void columnar_register_stripe(ColumnarStripeRegistration *reg);
extern void columnar_insert_reservation(uint64 storage_id, uint64 first_row,
										uint64 row_limit, ItemPointer tid);
extern void columnar_cleanup_reservations(uint64 storage_id,
										 void (*before_write) (void));
extern ColumnarStripe *columnar_load_stripes(ColumnarStorage *st,
											 Snapshot snapshot, int *nstripes);
extern bool columnar_find_stripe(ColumnarStorage *st, uint64 rownum,
								 Snapshot snapshot, ColumnarStripe *stripe,
								 TransactionId *inprogress_inserter);
extern bool columnar_row_reserved_in_progress(uint64 storage_id,
											  uint64 rownum,
											  TransactionId *xid);
extern void columnar_load_chunks(uint64 storage_id, ColumnarStripe *stripe,
								 TupleDesc tupdesc, bool *needed,
								 int only_cg, ColumnarChunk *chunks);
extern ColumnarDeleted *columnar_load_folded(ColumnarStorage *st,
											 ColumnarStripe *stripe,
											 Snapshot snapshot, int only_cg,
											 TransactionId *xmin_out);
extern void columnar_store_folded(uint64 storage_id, ColumnarStripe *stripe,
								  int cg, ColumnarDeleted bits);
extern void columnar_freeze_stripe_xid(uint64 storage_id, uint64 stripe_id);
extern void columnar_delete_storage_metadata(uint64 storage_id);
extern void columnar_delete_options(Oid relid);
extern void columnar_get_options(Oid relid, ColumnarOptions *opts);
extern bytea *columnar_serialize_datum(Datum value, Form_pg_attribute attr);
extern Datum columnar_deserialize_datum(bytea *bytes, Form_pg_attribute attr);
extern uint64 columnar_count_deleted(ColumnarDeleted d, int nrows);
extern void columnar_compute_live_stats(Relation rel, uint64 *rows,
										uint64 *deleted, uint64 *max_end);

/* ----------------------------------------------------------------
 * columnar_rowstate.c
 * ----------------------------------------------------------------
 */
typedef enum ColumnarRowOp
{
	COLUMNAR_OP_DELETE,
	COLUMNAR_OP_UPDATE,
	COLUMNAR_OP_LOCK,
} ColumnarRowOp;

extern void columnar_rowstate_release(bool commit);
extern TM_Result columnar_row_modify(Relation rel, uint64 storage_id,
									 uint64 rownum, ColumnarRowOp op,
									 uint64 next_row, CommandId cid,
									 LockTupleMode mode,
									 LockWaitPolicy wait_policy,
									 bool follow, TM_FailureData *tmfd);
extern void columnar_row_kill(Relation rel, uint64 storage_id, uint64 rownum);
extern void columnar_load_tombstones(ColumnarStorage *st,
									 ColumnarStripe *stripe, int only_cg,
									 Snapshot snapshot,
									 ColumnarDeleted *deleted);
extern bool columnar_row_tombstoned(ColumnarStorage *st, uint64 rownum,
									Snapshot snapshot,
									TransactionId *inprogress_deleter);
extern bool columnar_row_dead_to_all(Relation rel, ColumnarStorage *st,
									 ColumnarStripe *stripe, uint64 rownum,
									 TransactionId *xid);
extern bool columnar_row_successor(uint64 storage_id, uint64 rownum,
								   uint64 *next_row);
extern ColumnarDeleted *columnar_load_deleted(ColumnarStorage *st,
											  ColumnarStripe *stripe,
											  Snapshot snapshot, int only_cg);
extern void columnar_insert_rewritten_tombstone(uint64 storage_id,
												uint64 rownum, int16 state,
												uint64 next_row,
												TransactionId delete_xid);

/* used by VACUUM / VACUUM FULL */
typedef struct ColumnarTombstone
{
	uint64		rownum;
	int16		state;
	uint64		next_row;
	TransactionId xid;			/* effective deleter */
	ColumnarXidStatus status;
	ItemPointerData tid;		/* of the row_state tuple */
	bool		preserved;		/* xid comes from delete_xid */
} ColumnarTombstone;

extern ColumnarTombstone *columnar_collect_tombstones(uint64 storage_id,
													  int *ntomb);
extern uint64 columnar_vacuum_rowstate(Relation rel, ColumnarStorage *st,
									   bool can_remove_anchors,
									   void (*before_write) (void),
									   TransactionId *min_xid);

/* ----------------------------------------------------------------
 * columnar_writer.c
 * ----------------------------------------------------------------
 */
extern void columnar_writer_init(void);
extern void columnar_insert_slot(Relation rel, TupleTableSlot *slot,
								 CommandId cid);
extern void columnar_insert_slot_xid(Relation rel, TupleTableSlot *slot,
									 CommandId cid, TransactionId insert_xid);
extern void columnar_flush_relation(Relation rel);
extern void columnar_flush_relation_visible(Relation rel, Snapshot snapshot);
extern void columnar_flush_command(CommandId cid);
extern void columnar_discard_relation(Oid relid);
extern bool columnar_fetch_buffered_row(Relation rel, uint64 rownum,
										Snapshot snapshot,
										TupleTableSlot *slot);
extern bool columnar_buffered_row_owned(Oid relid, uint64 rownum);
extern void columnar_kill_inserted_row(Relation rel, ItemPointer tid);
extern void columnar_encode_chunk(Form_pg_attribute attr, Datum *values,
								  bool *nulls, int nrows,
								  StringInfo exists, StringInfo data);

/* ----------------------------------------------------------------
 * columnar_reader.c
 * ----------------------------------------------------------------
 */
extern ColumnarReadState *columnar_begin_read(Relation rel, Snapshot snapshot,
											  bool *needed,
											  MemoryContext cxt);
extern void columnar_set_skip_keys(ColumnarReadState *rs,
								   ColumnarSkipKey *keys, int nkeys);
extern void columnar_rescan_read(ColumnarReadState *rs);
extern void columnar_read_seek(ColumnarReadState *rs, uint64 lo, uint64 hi);
extern bool columnar_read_next_row(ColumnarReadState *rs,
								   TupleTableSlot *slot);
extern void columnar_end_read(ColumnarReadState *rs);
extern void columnar_decode_chunk(Form_pg_attribute attr, const char *exists,
								  uint32 exists_len, const char *data,
								  uint32 data_len, int nrows,
								  Datum *values, bool *nulls);
extern void columnar_load_chunk_group(Relation rel, TupleDesc tupdesc,
									  ColumnarStripe *stripe,
									  ColumnarChunk *chunks, int cg,
									  bool *needed,
									  ColumnarChunkGroupData *out,
									  BufferAccessStrategy strategy);
extern int	columnar_chunk_group_rows(ColumnarStripe *stripe, int cg);
extern ColumnarFetcher *columnar_fetcher_create(Relation rel);
extern void columnar_fetcher_reset(ColumnarFetcher *f);
extern void columnar_fetcher_destroy(ColumnarFetcher *f);
extern bool columnar_fetch_row(ColumnarFetcher *f, uint64 rownum,
							   Snapshot snapshot, TupleTableSlot *slot,
							   bool *all_dead);
extern bool columnar_fetcher_find_stripe(ColumnarFetcher *f, uint64 rownum,
										 ColumnarStripe *stripe_out);
extern bool columnar_fetch_row_any(ColumnarFetcher *f, uint64 rownum,
								   TupleTableSlot *slot,
								   ColumnarStripe *stripe_out);

/* ----------------------------------------------------------------
 * columnar_customscan.c
 * ----------------------------------------------------------------
 */
extern void columnar_customscan_init(void);

#endif							/* PG_COLUMNAR_H */
