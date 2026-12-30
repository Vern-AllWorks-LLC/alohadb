/*-------------------------------------------------------------------------
 *
 * columnar_storage.c
 *	  Physical storage for pg_columnar: metapage and logical byte stream.
 *
 * Block 0 of the main fork is the metapage.  Every following block stores
 * COLUMNAR_BYTES_PER_PAGE bytes of a logical, append-only byte stream right
 * after the standard page header; pd_lower marks the end of the bytes
 * written into the page so that the generic WAL machinery (which treats the
 * space between pd_lower and pd_upper as a hole) logs exactly the data.
 *
 * Writers reserve ranges of row numbers and of the byte stream under an
 * exclusive lock on the metapage, so concurrent writers never overlap.  All
 * page modifications go through GenericXLog, which makes them crash safe
 * (and is a no-op for temporary and unlogged relations).
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/columnar_storage.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/generic_xlog.h"
#include "access/transam.h"
#include "catalog/namespace.h"
#include "catalog/storage.h"
#include "commands/sequence.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "storage/lmgr.h"
#include "storage/smgr.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

#include "pg_columnar.h"

#define ColumnarNblocks(rel) smgrnblocks(RelationGetSmgr(rel), MAIN_FORKNUM)

static ColumnarMetapage *
metapage_contents(Page page)
{
	return (ColumnarMetapage *) PageGetContents(page);
}

static void
check_metapage(Relation rel, ColumnarMetapage *meta)
{
	if (meta->magic != COLUMNAR_MAGIC)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar relation \"%s\" has an invalid metapage",
						RelationGetRelationName(rel))));
	if (meta->version == 1)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("columnar relation \"%s\" uses the pg_columnar 1.0 storage format",
						RelationGetRelationName(rel)),
				 errdetail("The pg_columnar 2.0 storage format is incompatible with 1.0."),
				 errhint("Rewrite it with ALTER TABLE ... SET ACCESS METHOD heap using pg_columnar 1.0 first.")));
	if (meta->version != COLUMNAR_VERSION)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar relation \"%s\" has unsupported storage version %u",
						RelationGetRelationName(rel), meta->version),
				 meta->version == 2 ?
				 errhint("The table was written by a pre-release build of pg_columnar 2.0; recreate it.") : 0));
}

/*
 * Read the metapage.  Returns false if the relation has no (initialized)
 * metapage yet, which means it is empty.
 */
bool
columnar_read_metapage(Relation rel, ColumnarMetapage *meta)
{
	Buffer		buf;
	Page		page;

	if (ColumnarNblocks(rel) == 0)
		return false;

	buf = ReadBufferExtended(rel, MAIN_FORKNUM, COLUMNAR_METAPAGE_BLKNO,
							 RBM_NORMAL, NULL);
	LockBuffer(buf, BUFFER_LOCK_SHARE);
	page = BufferGetPage(buf);
	if (PageIsNew(page))
	{
		UnlockReleaseBuffer(buf);
		return false;
	}
	memcpy(meta, metapage_contents(page), sizeof(ColumnarMetapage));
	UnlockReleaseBuffer(buf);

	check_metapage(rel, meta);
	return true;
}

/*
 * Storage id without any format checks (0 if not a valid 2.0 metapage);
 * used when dropping relations.
 */
uint64
columnar_storage_id_noerror(Relation rel)
{
	Buffer		buf;
	Page		page;
	uint64		result = 0;

	if (!smgrexists(RelationGetSmgr(rel), MAIN_FORKNUM) ||
		ColumnarNblocks(rel) == 0)
		return 0;
	buf = ReadBufferExtended(rel, MAIN_FORKNUM, COLUMNAR_METAPAGE_BLKNO,
							 RBM_ZERO_ON_ERROR, NULL);
	LockBuffer(buf, BUFFER_LOCK_SHARE);
	page = BufferGetPage(buf);
	if (!PageIsNew(page))
	{
		ColumnarMetapage *meta = metapage_contents(page);

		if (meta->magic == COLUMNAR_MAGIC && meta->version == COLUMNAR_VERSION)
			result = meta->storage_id;
	}
	UnlockReleaseBuffer(buf);
	return result;
}

/*
 * Storage id of the relation, or 0 if nothing has been written yet.
 */
uint64
columnar_storage_id(Relation rel)
{
	ColumnarMetapage meta;

	if (!columnar_read_metapage(rel, &meta))
		return 0;
	return meta.storage_id;
}

/*
 * Storage id and rewrite xid of the relation, for metadata readers.
 */
void
columnar_get_storage(Relation rel, ColumnarStorage *st)
{
	ColumnarMetapage meta;

	st->storage_id = 0;
	st->rewrite_xid = InvalidTransactionId;
	if (!columnar_read_metapage(rel, &meta))
		return;
	st->storage_id = meta.storage_id;
	if (meta.rewrite_fxid != 0)
	{
		FullTransactionId fxid = FullTransactionIdFromU64(meta.rewrite_fxid);
		FullTransactionId next = ReadNextFullTransactionId();

		/*
		 * VACUUM clears the field once the rewrite is visible to everybody,
		 * and relfrozenxid keeps it from getting old enough to wrap around;
		 * still, never hand out an xid that could compare as "in the future".
		 */
		if (U64FromFullTransactionId(next) - U64FromFullTransactionId(fxid) <
			(uint64) MaxTransactionId / 4)
			st->rewrite_xid = XidFromFullTransactionId(fxid);
	}
}

static uint64
next_storage_id(void)
{
	Oid			nsp = get_namespace_oid("aloha_columnar", true);
	Oid			seq;

	if (!OidIsValid(nsp) ||
		!OidIsValid(seq = get_relname_relid("storage_id_seq", nsp)))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_columnar metadata schema is missing"),
				 errhint("Run ALTER EXTENSION pg_columnar UPDATE.")));
	return (uint64) nextval_internal(seq, false);
}

static void
init_metapage(Page page, uint64 storage_id)
{
	ColumnarMetapage *meta;

	PageInit(page, BLCKSZ, 0);
	meta = metapage_contents(page);
	meta->magic = COLUMNAR_MAGIC;
	meta->version = COLUMNAR_VERSION;
	meta->storage_id = storage_id;
	meta->reserved_row_number = COLUMNAR_FIRST_ROW_NUMBER;
	meta->reserved_offset = 0;
	meta->reserved_stripe_id = 1;
	meta->rewrite_fxid = 0;
	meta->rows_written = 0;
	meta->est_live_rows = 0;
	meta->est_rows_written = 0;
	((PageHeader) page)->pd_lower =
		((char *) meta + sizeof(ColumnarMetapage)) - (char *) page;
}

/*
 * Lock the metapage exclusively, creating and initializing it first if
 * needed.  Returns the locked buffer.
 */
static Buffer
lock_metapage_for_update(Relation rel)
{
	Buffer		buf;
	Page		page;

	if (ColumnarNblocks(rel) == 0)
	{
		/* create block 0; a concurrent creator may beat us to it */
		buf = ExtendBufferedRel(BMR_REL(rel), MAIN_FORKNUM, NULL,
								EB_LOCK_FIRST);
		UnlockReleaseBuffer(buf);
	}

	buf = ReadBufferExtended(rel, MAIN_FORKNUM, COLUMNAR_METAPAGE_BLKNO,
							 RBM_NORMAL, NULL);
	LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
	page = BufferGetPage(buf);

	if (PageIsNew(page))
	{
		uint64		storage_id;
		GenericXLogState *state;

		/* don't call into the sequence code with the buffer locked */
		LockBuffer(buf, BUFFER_LOCK_UNLOCK);
		storage_id = next_storage_id();
		LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
		page = BufferGetPage(buf);
		if (PageIsNew(page))
		{
			state = GenericXLogStart(rel);
			page = GenericXLogRegisterBuffer(state, buf,
											 GENERIC_XLOG_FULL_IMAGE);
			init_metapage(page, storage_id);
			GenericXLogFinish(state);
		}
	}

	check_metapage(rel, metapage_contents(BufferGetPage(buf)));
	return buf;
}

/*
 * Make sure the metapage exists; returns the storage id.
 */
uint64
columnar_ensure_metapage(Relation rel)
{
	Buffer		buf = lock_metapage_for_update(rel);
	uint64		storage_id;

	storage_id = metapage_contents(BufferGetPage(buf))->storage_id;
	UnlockReleaseBuffer(buf);
	return storage_id;
}

/*
 * Reserve "count" consecutive row numbers; returns the first.
 */
uint64
columnar_reserve_rows(Relation rel, uint64 count)
{
	Buffer		buf = lock_metapage_for_update(rel);
	GenericXLogState *state;
	Page		page;
	ColumnarMetapage *meta;
	uint64		first;

	state = GenericXLogStart(rel);
	page = GenericXLogRegisterBuffer(state, buf, 0);
	meta = metapage_contents(page);
	first = meta->reserved_row_number;
	if (first + count >= COLUMNAR_MAX_ROW_NUMBER)
	{
		GenericXLogAbort(state);
		UnlockReleaseBuffer(buf);
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("columnar relation \"%s\" has run out of row numbers",
						RelationGetRelationName(rel)),
				 errhint("Rewrite the table with VACUUM FULL.")));
	}
	meta->reserved_row_number = first + count;
	GenericXLogFinish(state);
	UnlockReleaseBuffer(buf);
	return first;
}

/*
 * Extend a reservation ending at expected_next by count rows, if no other
 * writer has reserved rows since.
 */
bool
columnar_extend_rows(Relation rel, uint64 expected_next, uint64 count)
{
	Buffer		buf = lock_metapage_for_update(rel);
	GenericXLogState *state;
	Page		page;
	ColumnarMetapage *meta;
	bool		result = false;

	meta = metapage_contents(BufferGetPage(buf));
	if (meta->reserved_row_number == expected_next &&
		expected_next + count < COLUMNAR_MAX_ROW_NUMBER)
	{
		state = GenericXLogStart(rel);
		page = GenericXLogRegisterBuffer(state, buf, 0);
		meta = metapage_contents(page);
		meta->reserved_row_number = expected_next + count;
		GenericXLogFinish(state);
		result = true;
	}
	UnlockReleaseBuffer(buf);
	return result;
}

/*
 * Reserve "length" bytes of the logical stream and a stripe id.
 */
void
columnar_reserve_stripe(Relation rel, uint64 length, uint64 nrows,
						uint64 *offset, uint64 *stripe_id)
{
	Buffer		buf = lock_metapage_for_update(rel);
	GenericXLogState *state;
	Page		page;
	ColumnarMetapage *meta;

	state = GenericXLogStart(rel);
	page = GenericXLogRegisterBuffer(state, buf, 0);
	meta = metapage_contents(page);
	*offset = meta->reserved_offset;
	*stripe_id = meta->reserved_stripe_id;
	meta->reserved_offset += length;
	meta->reserved_stripe_id++;
	meta->rows_written += nrows;
	GenericXLogFinish(state);
	UnlockReleaseBuffer(buf);
}

/*
 * Record (or clear, with an invalid fxid) the transaction that rewrote the
 * storage.
 */
void
columnar_set_rewrite_xid(Relation rel, FullTransactionId fxid)
{
	Buffer		buf = lock_metapage_for_update(rel);
	GenericXLogState *state;
	Page		page;

	state = GenericXLogStart(rel);
	page = GenericXLogRegisterBuffer(state, buf, 0);
	metapage_contents(page)->rewrite_fxid =
		FullTransactionIdIsValid(fxid) ? U64FromFullTransactionId(fxid) : 0;
	GenericXLogFinish(state);
	UnlockReleaseBuffer(buf);
}

/*
 * Remember the live row count found by VACUUM for planner estimates.
 */
void
columnar_set_estimates(Relation rel, uint64 live_rows, uint64 rows_written)
{
	Buffer		buf = lock_metapage_for_update(rel);
	GenericXLogState *state;
	Page		page;
	ColumnarMetapage *meta;

	state = GenericXLogStart(rel);
	page = GenericXLogRegisterBuffer(state, buf, 0);
	meta = metapage_contents(page);
	meta->est_live_rows = live_rows;
	meta->est_rows_written = Min(rows_written, meta->rows_written);
	GenericXLogFinish(state);
	UnlockReleaseBuffer(buf);
}

BlockNumber
columnar_blocks_for_offset(uint64 offset)
{
	/* number of blocks needed to hold logical bytes [0, offset) */
	return COLUMNAR_FIRST_DATA_BLKNO +
		(BlockNumber) ((offset + COLUMNAR_BYTES_PER_PAGE - 1) /
					   COLUMNAR_BYTES_PER_PAGE);
}

static Buffer
get_data_buffer_for_write(Relation rel, BlockNumber blkno)
{
	Buffer		buf;

	/*
	 * Don't use RBM_ZERO_AND_LOCK: a concurrent writer may already have
	 * extended the relation and written its part of a shared boundary page.
	 */
	if (blkno >= ColumnarNblocks(rel))
		buf = ExtendBufferedRelTo(BMR_REL(rel), MAIN_FORKNUM, NULL,
								  EB_CLEAR_SIZE_CACHE, blkno + 1,
								  RBM_NORMAL);
	else
		buf = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_NORMAL, NULL);
	LockBuffer(buf, BUFFER_LOCK_EXCLUSIVE);
	return buf;
}

/*
 * Write "length" bytes at logical offset "offset".  The range must have
 * been reserved with columnar_reserve_stripe().
 */
void
columnar_write_bytes(Relation rel, uint64 offset, const char *data,
					 uint64 length)
{
	while (length > 0)
	{
		BlockNumber blkno = COLUMNAR_FIRST_DATA_BLKNO +
			(BlockNumber) (offset / COLUMNAR_BYTES_PER_PAGE);
		uint32		pageoff = offset % COLUMNAR_BYTES_PER_PAGE;
		uint32		n = Min(length, COLUMNAR_BYTES_PER_PAGE - pageoff);
		Buffer		buf;
		GenericXLogState *state;
		Page		page;
		PageHeader	phdr;
		bool		isnew;

		CHECK_FOR_INTERRUPTS();

		buf = get_data_buffer_for_write(rel, blkno);
		isnew = PageIsNew(BufferGetPage(buf));

		state = GenericXLogStart(rel);
		page = GenericXLogRegisterBuffer(state, buf,
										 isnew ? GENERIC_XLOG_FULL_IMAGE : 0);
		if (isnew)
			PageInit(page, BLCKSZ, 0);
		phdr = (PageHeader) page;
		memcpy((char *) page + SizeOfPageHeaderData + pageoff, data, n);
		if (phdr->pd_lower < SizeOfPageHeaderData + pageoff + n)
			phdr->pd_lower = SizeOfPageHeaderData + pageoff + n;
		GenericXLogFinish(state);
		UnlockReleaseBuffer(buf);

		offset += n;
		data += n;
		length -= n;
	}
}

/*
 * Read "length" bytes at logical offset "offset" into dest.
 */
void
columnar_read_bytes(Relation rel, uint64 offset, char *dest, uint64 length,
					BufferAccessStrategy strategy)
{
	BlockNumber nblocks = ColumnarNblocks(rel);

	while (length > 0)
	{
		BlockNumber blkno = COLUMNAR_FIRST_DATA_BLKNO +
			(BlockNumber) (offset / COLUMNAR_BYTES_PER_PAGE);
		uint32		pageoff = offset % COLUMNAR_BYTES_PER_PAGE;
		uint32		n = Min(length, COLUMNAR_BYTES_PER_PAGE - pageoff);
		Buffer		buf;
		Page		page;

		if (blkno >= nblocks)
		{
			/* the cached size may be stale; ask again before failing */
			nblocks = smgrnblocks(RelationGetSmgr(rel), MAIN_FORKNUM);
			if (blkno >= nblocks)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar relation \"%s\": stripe data beyond end of relation (block %u)",
								RelationGetRelationName(rel), blkno)));
		}

		buf = ReadBufferExtended(rel, MAIN_FORKNUM, blkno, RBM_NORMAL,
								 strategy);
		LockBuffer(buf, BUFFER_LOCK_SHARE);
		page = BufferGetPage(buf);
		if (PageIsNew(page) ||
			((PageHeader) page)->pd_lower < SizeOfPageHeaderData + pageoff + n)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar relation \"%s\": stripe data missing in block %u",
							RelationGetRelationName(rel), blkno)));
		memcpy(dest, (char *) page + SizeOfPageHeaderData + pageoff, n);
		UnlockReleaseBuffer(buf);

		offset += n;
		dest += n;
		length -= n;
	}
}

/*
 * Truncate trailing garbage: everything after logical offset keep_offset.
 * Caller must hold AccessExclusiveLock.
 */
void
columnar_truncate_storage(Relation rel, uint64 keep_offset)
{
	BlockNumber keep = columnar_blocks_for_offset(keep_offset);
	BlockNumber nblocks = ColumnarNblocks(rel);
	Buffer		buf;
	GenericXLogState *state;
	Page		page;
	ColumnarMetapage *meta;

	if (nblocks <= keep)
		return;

	buf = lock_metapage_for_update(rel);
	state = GenericXLogStart(rel);
	page = GenericXLogRegisterBuffer(state, buf, 0);
	meta = metapage_contents(page);
	if (meta->reserved_offset > keep_offset)
		meta->reserved_offset = keep_offset;
	GenericXLogFinish(state);
	UnlockReleaseBuffer(buf);

	/*
	 * If the last kept page is only partially used, later stripes append to
	 * it; that's fine because pd_lower only ever grows past live data.
	 */
	RelationTruncate(rel, keep);
}
