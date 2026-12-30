/*-------------------------------------------------------------------------
 *
 * pq_codec.c
 *	  Page compression codecs for the pg_parquetio reader and writer.
 *
 *	  UNCOMPRESSED and SNAPPY are always available (Snappy is built in, see
 *	  pq_common.c).  GZIP, ZSTD and LZ4 use the zlib, libzstd and liblz4
 *	  libraries the server itself is built with; when one is missing the
 *	  codec is reported as unsupported.  LZ4_RAW is a bare LZ4 block; the
 *	  deprecated LZ4 codec is read as a sequence of length-prefixed blocks
 *	  (the framing used by older writers), falling back to a bare block.
 *	  BROTLI and LZO are not supported.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_codec.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <limits.h>

#ifdef HAVE_LIBZ
#include <zlib.h>
#endif
#ifdef USE_ZSTD
#include <zstd.h>
#endif
#ifdef USE_LZ4
#include <lz4.h>
#endif

#include "pq_common.h"

static const char *const codec_names[] = {
	"UNCOMPRESSED", "SNAPPY", "GZIP", "LZO", "BROTLI", "LZ4", "ZSTD", "LZ4_RAW"
};

const char *
pq_codec_name(int codec)
{
	if (codec >= 0 && codec < (int) lengthof(codec_names))
		return codec_names[codec];
	return "unknown";
}

bool
pq_codec_supported(int codec)
{
	switch (codec)
	{
		case PQ_CODEC_UNCOMPRESSED:
		case PQ_CODEC_SNAPPY:
			return true;
#ifdef HAVE_LIBZ
		case PQ_CODEC_GZIP:
			return true;
#endif
#ifdef USE_ZSTD
		case PQ_CODEC_ZSTD:
			return true;
#endif
#ifdef USE_LZ4
		case PQ_CODEC_LZ4:
		case PQ_CODEC_LZ4_RAW:
			return true;
#endif
		default:
			return false;
	}
}

/* Codec id for a write_parquet() compression name, or -1 */
int
pq_codec_from_name(const char *name)
{
	if (pg_strcasecmp(name, "none") == 0 ||
		pg_strcasecmp(name, "uncompressed") == 0)
		return PQ_CODEC_UNCOMPRESSED;
	if (pg_strcasecmp(name, "snappy") == 0)
		return PQ_CODEC_SNAPPY;
	if (pg_strcasecmp(name, "gzip") == 0)
		return PQ_CODEC_GZIP;
	if (pg_strcasecmp(name, "zstd") == 0)
		return PQ_CODEC_ZSTD;
	if (pg_strcasecmp(name, "lz4") == 0 || pg_strcasecmp(name, "lz4_raw") == 0)
		return PQ_CODEC_LZ4_RAW;
	return -1;
}

static void
codec_unsupported(int codec)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("Parquet compression codec %s is not supported",
					pq_codec_name(codec)),
			 errhint("This build reads UNCOMPRESSED and SNAPPY%s%s%s pages.",
#ifdef HAVE_LIBZ
					 ", GZIP",
#else
					 "",
#endif
#ifdef USE_ZSTD
					 ", ZSTD",
#else
					 "",
#endif
#ifdef USE_LZ4
					 ", LZ4 and LZ4_RAW"
#else
					 ""
#endif
					 )));
}

static void
codec_corrupt(int codec)
{
	ereport(ERROR,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("corrupt Parquet file: invalid %s-compressed page",
					pq_codec_name(codec))));
}

#ifdef USE_LZ4
static inline uint32
be32(const uint8 *p)
{
	return ((uint32) p[0] << 24) | ((uint32) p[1] << 16) |
		((uint32) p[2] << 8) | (uint32) p[3];
}

/* Length-prefixed LZ4 blocks; false if the input is not in that framing */
static bool
lz4_framed(const uint8 *src, size_t src_len, uint8 *dst, size_t dst_len)
{
	size_t		ip = 0,
				op = 0;

	while (ip < src_len)
	{
		uint32		ulen,
					clen;
		int			r;

		if (src_len - ip < 8)
			return false;
		ulen = be32(src + ip);
		clen = be32(src + ip + 4);
		ip += 8;
		if (clen > src_len - ip || ulen > dst_len - op)
			return false;
		r = LZ4_decompress_safe((const char *) src + ip, (char *) dst + op,
								(int) clen, (int) ulen);
		if (r < 0 || (uint32) r != ulen)
			return false;
		ip += clen;
		op += ulen;
	}
	return op == dst_len;
}
#endif

/*
 * Decompress exactly dst_len bytes; errors out on unsupported codecs and
 * malformed input.
 */
void
pq_decompress(int codec, const uint8 *src, size_t src_len,
			  uint8 *dst, size_t dst_len)
{
	switch (codec)
	{
		case PQ_CODEC_UNCOMPRESSED:
			if (src_len != dst_len)
				codec_corrupt(codec);
			memcpy(dst, src, dst_len);
			return;
		case PQ_CODEC_SNAPPY:
			if (!snappy_decompress(src, src_len, dst, dst_len))
				codec_corrupt(codec);
			return;
#ifdef HAVE_LIBZ
		case PQ_CODEC_GZIP:
			{
				z_stream	zs;
				int			rc;

				if (src_len > UINT_MAX || dst_len > UINT_MAX)
					codec_corrupt(codec);
				memset(&zs, 0, sizeof(zs));
				/* 15 + 32: accept gzip and zlib headers */
				if (inflateInit2(&zs, 15 + 32) != Z_OK)
					elog(ERROR, "could not initialize zlib");
				zs.next_in = (Bytef *) src;
				zs.avail_in = (uInt) src_len;
				zs.next_out = dst;
				zs.avail_out = (uInt) dst_len;
				for (;;)
				{
					rc = inflate(&zs, Z_FINISH);
					if (rc == Z_STREAM_END && zs.avail_in > 0 && zs.avail_out > 0)
					{
						/* concatenated gzip members */
						if (inflateReset(&zs) != Z_OK)
							break;
						continue;
					}
					break;
				}
				inflateEnd(&zs);
				if (rc != Z_STREAM_END || zs.avail_out != 0)
					codec_corrupt(codec);
				return;
			}
#endif
#ifdef USE_ZSTD
		case PQ_CODEC_ZSTD:
			{
				size_t		r = ZSTD_decompress(dst, dst_len, src, src_len);

				if (ZSTD_isError(r) || r != dst_len)
					codec_corrupt(codec);
				return;
			}
#endif
#ifdef USE_LZ4
		case PQ_CODEC_LZ4:
			if (lz4_framed(src, src_len, dst, dst_len))
				return;
			/* FALLTHROUGH */
		case PQ_CODEC_LZ4_RAW:
			{
				int			r;

				if (src_len > INT_MAX || dst_len > INT_MAX)
					codec_corrupt(codec);
				r = LZ4_decompress_safe((const char *) src, (char *) dst,
										(int) src_len, (int) dst_len);
				if (r < 0 || (size_t) r != dst_len)
					codec_corrupt(codec);
				return;
			}
#endif
		default:
			codec_unsupported(codec);
	}
}

/* Compress src, appending to dst (for write_parquet) */
void
pq_compress(int codec, const uint8 *src, size_t src_len, StringInfo dst)
{
	switch (codec)
	{
		case PQ_CODEC_UNCOMPRESSED:
			appendBinaryStringInfo(dst, (const char *) src, src_len);
			return;
		case PQ_CODEC_SNAPPY:
			snappy_compress(src, src_len, dst);
			return;
#ifdef HAVE_LIBZ
		case PQ_CODEC_GZIP:
			{
				z_stream	zs;
				uLong		bound;
				int			rc;

				memset(&zs, 0, sizeof(zs));
				/* 15 + 16: gzip framing, as the format requires */
				if (deflateInit2(&zs, Z_DEFAULT_COMPRESSION, Z_DEFLATED, 15 + 16,
								 8, Z_DEFAULT_STRATEGY) != Z_OK)
					elog(ERROR, "could not initialize zlib");
				bound = deflateBound(&zs, (uLong) src_len) + 32;
				enlargeStringInfo(dst, (int) bound);
				zs.next_in = (Bytef *) src;
				zs.avail_in = (uInt) src_len;
				zs.next_out = (Bytef *) dst->data + dst->len;
				zs.avail_out = (uInt) bound;
				rc = deflate(&zs, Z_FINISH);
				if (rc != Z_STREAM_END)
				{
					deflateEnd(&zs);
					elog(ERROR, "zlib compression failed");
				}
				dst->len += (int) zs.total_out;
				dst->data[dst->len] = '\0';
				deflateEnd(&zs);
				return;
			}
#endif
#ifdef USE_ZSTD
		case PQ_CODEC_ZSTD:
			{
				size_t		bound = ZSTD_compressBound(src_len);
				size_t		r;

				enlargeStringInfo(dst, (int) bound);
				r = ZSTD_compress(dst->data + dst->len, bound, src, src_len, 3);
				if (ZSTD_isError(r))
					elog(ERROR, "zstd compression failed: %s", ZSTD_getErrorName(r));
				dst->len += (int) r;
				dst->data[dst->len] = '\0';
				return;
			}
#endif
#ifdef USE_LZ4
		case PQ_CODEC_LZ4_RAW:
			{
				int			bound = LZ4_compressBound((int) src_len);
				int			r;

				enlargeStringInfo(dst, bound);
				r = LZ4_compress_default((const char *) src, dst->data + dst->len,
										 (int) src_len, bound);
				if (r <= 0)
					elog(ERROR, "lz4 compression failed");
				dst->len += r;
				dst->data[dst->len] = '\0';
				return;
			}
#endif
		default:
			codec_unsupported(codec);
	}
}
