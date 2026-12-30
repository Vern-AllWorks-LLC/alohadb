/*-------------------------------------------------------------------------
 *
 * columnar_compression.c
 *	  Chunk compression for pg_columnar (none, pglz, lz4, zstd).
 *
 * lz4 and zstd are only available when the server was built with them
 * (USE_LZ4 / USE_ZSTD in pg_config.h).
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/columnar_compression.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/pg_lzcompress.h"

#ifdef USE_LZ4
#include <lz4.h>
#endif
#ifdef USE_ZSTD
#include <zstd.h>
#endif

#include "pg_columnar.h"

bool
columnar_compression_available(int compression)
{
	switch (compression)
	{
		case COLUMNAR_COMPRESSION_NONE:
		case COLUMNAR_COMPRESSION_PGLZ:
			return true;
		case COLUMNAR_COMPRESSION_LZ4:
#ifdef USE_LZ4
			return true;
#else
			return false;
#endif
		case COLUMNAR_COMPRESSION_ZSTD:
#ifdef USE_ZSTD
			return true;
#else
			return false;
#endif
	}
	return false;
}

const char *
columnar_compression_name(int compression)
{
	switch (compression)
	{
		case COLUMNAR_COMPRESSION_NONE:
			return "none";
		case COLUMNAR_COMPRESSION_PGLZ:
			return "pglz";
		case COLUMNAR_COMPRESSION_LZ4:
			return "lz4";
		case COLUMNAR_COMPRESSION_ZSTD:
			return "zstd";
	}
	return "unknown";
}

int
columnar_compression_from_name(const char *name)
{
	if (pg_strcasecmp(name, "none") == 0)
		return COLUMNAR_COMPRESSION_NONE;
	if (pg_strcasecmp(name, "pglz") == 0)
		return COLUMNAR_COMPRESSION_PGLZ;
	if (pg_strcasecmp(name, "lz4") == 0)
		return COLUMNAR_COMPRESSION_LZ4;
	if (pg_strcasecmp(name, "zstd") == 0)
		return COLUMNAR_COMPRESSION_ZSTD;
	return COLUMNAR_COMPRESSION_INVALID;
}

/*
 * Compress src.  Returns a palloc'd buffer and sets *dstlen and
 * *used_compression.  If compression doesn't pay off, returns NULL and
 * sets *used_compression to COLUMNAR_COMPRESSION_NONE; the caller then
 * stores the raw bytes.
 */
char *
columnar_compress(int compression, int level, const char *src,
				  uint32 srclen, uint32 *dstlen, int *used_compression)
{
	char	   *dst = NULL;
	int64		len = -1;

	*used_compression = COLUMNAR_COMPRESSION_NONE;
	*dstlen = srclen;

	if (srclen < 64)
		return NULL;

	switch (compression)
	{
		case COLUMNAR_COMPRESSION_NONE:
			return NULL;

		case COLUMNAR_COMPRESSION_PGLZ:
			dst = palloc(PGLZ_MAX_OUTPUT(srclen));
			len = pglz_compress(src, srclen, dst, PGLZ_strategy_always);
			break;

		case COLUMNAR_COMPRESSION_LZ4:
#ifdef USE_LZ4
			{
				int			bound = LZ4_compressBound(srclen);

				dst = palloc(bound);
				len = LZ4_compress_default(src, dst, srclen, bound);
				if (len <= 0)
					len = -1;
			}
#endif
			break;

		case COLUMNAR_COMPRESSION_ZSTD:
#ifdef USE_ZSTD
			{
				size_t		bound = ZSTD_compressBound(srclen);
				size_t		rc;

				dst = palloc(bound);
				rc = ZSTD_compress(dst, bound, src, srclen, level);
				len = ZSTD_isError(rc) ? -1 : (int64) rc;
			}
#endif
			break;
	}

	if (len < 0 || len >= (int64) srclen)
	{
		if (dst)
			pfree(dst);
		return NULL;
	}

	*dstlen = (uint32) len;
	*used_compression = compression;
	return dst;
}

/*
 * Decompress src (srclen bytes) into dst, which has room for rawlen bytes.
 */
void
columnar_decompress(int compression, const char *src, uint32 srclen,
					char *dst, uint32 rawlen)
{
	switch (compression)
	{
		case COLUMNAR_COMPRESSION_NONE:
			if (srclen != rawlen)
				elog(ERROR, "columnar: corrupt uncompressed chunk");
			memcpy(dst, src, srclen);
			return;

		case COLUMNAR_COMPRESSION_PGLZ:
			if (pglz_decompress(src, srclen, dst, rawlen, true) != (int32) rawlen)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: pglz decompression failed")));
			return;

		case COLUMNAR_COMPRESSION_LZ4:
#ifdef USE_LZ4
			if (LZ4_decompress_safe(src, dst, srclen, rawlen) != (int) rawlen)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: lz4 decompression failed")));
			return;
#else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: data is lz4 compressed but this server was built without lz4")));
#endif
			break;

		case COLUMNAR_COMPRESSION_ZSTD:
#ifdef USE_ZSTD
			{
				size_t		rc = ZSTD_decompress(dst, rawlen, src, srclen);

				if (ZSTD_isError(rc) || rc != rawlen)
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("columnar: zstd decompression failed")));
			}
			return;
#else
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: data is zstd compressed but this server was built without zstd")));
#endif
			break;
	}
	ereport(ERROR,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("columnar: unknown compression type %d", compression)));
}
