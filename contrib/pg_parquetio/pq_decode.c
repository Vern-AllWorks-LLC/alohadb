/*-------------------------------------------------------------------------
 *
 * pq_decode.c
 *	  Column chunk decoding for the typed Parquet reader: page headers,
 *	  compression, repetition/definition levels, value encodings, the
 *	  conversion of Parquet values to PostgreSQL datums, and the assembly
 *	  of repeated/nested values into arrays and jsonb.
 *
 *	  Encodings (Apache Parquet format specification, Encodings.md):
 *	    PLAIN, PLAIN_DICTIONARY / RLE_DICTIONARY, RLE (booleans),
 *	    DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY,
 *	    BYTE_STREAM_SPLIT; levels in the RLE/bit-packed hybrid encoding.
 *	  Data pages v1 and v2 and dictionary pages; index pages are skipped.
 *
 *	  Nested values are rebuilt from repetition and definition levels
 *	  (the record shredding scheme of the format specification): a value
 *	  is present when its definition level reaches the element's level,
 *	  and a new list element starts at an entry whose repetition level is
 *	  the list's level.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_decode.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "catalog/pg_type.h"
#include "common/int.h"
#include "common/shortest_dec.h"
#include "datatype/timestamp.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/date.h"
#include "utils/datetime.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"

#include "pq_internal.h"

#define PG_TO_UNIX_DAYS		(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE)
#define PG_TO_UNIX_USECS	((int64) PG_TO_UNIX_DAYS * USECS_PER_DAY)

static inline uint32
rd32(const uint8 *p)
{
	return (uint32) p[0] | ((uint32) p[1] << 8) |
		((uint32) p[2] << 16) | ((uint32) p[3] << 24);
}

static inline uint64
rd64(const uint8 *p)
{
	return (uint64) rd32(p) | ((uint64) rd32(p + 4) << 32);
}

/* ================================================================
 * Value conversion
 * ================================================================ */

static void
out_of_range(const char *what)
{
	ereport(ERROR,
			(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
			 errmsg("%s value in Parquet file is out of range", what)));
}

/*
 * Each converter returns false instead of raising an error when "soft" is
 * set (used for statistics, where an unusable value only disables skipping).
 */
static bool
conv_ts(PqTypeInfo *ti, int64 v, bool soft, Datum *out)
{
	int64		us = v;
	Timestamp	ts;

	if (ti->unit == PQ_UNIT_MILLIS)
	{
		if (pg_mul_s64_overflow(v, 1000, &us))
			goto bad;
	}
	else if (ti->unit == PQ_UNIT_NANOS)
		us = (v >= 0) ? v / 1000 : -((-(v + 1)) / 1000) - 1;
	if (pg_sub_s64_overflow(us, PG_TO_UNIX_USECS, &ts) || !IS_VALID_TIMESTAMP(ts))
		goto bad;
	*out = TimestampGetDatum(ts);
	return true;
bad:
	if (!soft)
		out_of_range("timestamp");
	return false;
}

static bool
conv_time(int64 v, int unit, bool soft, Datum *out)
{
	int64		us = v;

	if (unit == PQ_UNIT_MILLIS)
		us = v * 1000;
	else if (unit == PQ_UNIT_NANOS)
		us = v / 1000;
	if (us < 0 || us > USECS_PER_DAY)
	{
		if (!soft)
			out_of_range("time");
		return false;
	}
	*out = TimeADTGetDatum((TimeADT) us);
	return true;
}

/* numeric from an unscaled big-endian two's complement integer */
static Datum
numeric_from_be(const uint8 *p, int len, int scale)
{
	bool		neg;
	uint8	   *mag;
	int			i;
	StringInfoData digits;
	char	   *rev;
	int			nd;
	StringInfoData s;

	if (len <= 0)
		return NumericGetDatum(int64_to_numeric(0));
	if (len <= 8)
	{
		int64		v = (p[0] & 0x80) ? -1 : 0;

		for (i = 0; i < len; i++)
			v = (int64) (((uint64) v << 8) | p[i]);
		return NumericGetDatum(int64_div_fast_to_numeric(v, scale));
	}

	/* magnitude */
	neg = (p[0] & 0x80) != 0;
	mag = palloc(len);
	memcpy(mag, p, len);
	if (neg)
	{
		int			carry = 1;

		for (i = len - 1; i >= 0; i--)
		{
			int			b = (uint8) ~mag[i] + carry;

			mag[i] = (uint8) b;
			carry = b >> 8;
		}
	}
	/* repeated division by 10^9: base 256 -> base 10^9 */
	initStringInfo(&digits);
	for (;;)
	{
		uint64		rem = 0;
		bool		nonzero = false;
		int			k;

		for (i = 0; i < len; i++)
		{
			uint64		cur = (rem << 8) | mag[i];

			mag[i] = (uint8) (cur / 1000000000);
			rem = cur % 1000000000;
			if (mag[i])
				nonzero = true;
		}
		for (k = 0; k < 9; k++)
		{
			appendStringInfoChar(&digits, (char) ('0' + rem % 10));
			rem /= 10;
		}
		if (!nonzero)
			break;
	}
	/* digits are reversed; strip leading zeros */
	rev = digits.data;
	nd = digits.len;
	while (nd > 1 && rev[nd - 1] == '0')
		nd--;
	initStringInfo(&s);
	if (neg)
		appendStringInfoChar(&s, '-');
	if (scale >= nd)
	{
		appendStringInfoString(&s, "0.");
		for (i = 0; i < scale - nd; i++)
			appendStringInfoChar(&s, '0');
		for (i = nd - 1; i >= 0; i--)
			appendStringInfoChar(&s, rev[i]);
	}
	else
	{
		for (i = nd - 1; i >= 0; i--)
		{
			appendStringInfoChar(&s, rev[i]);
			if (i == scale && scale > 0)
				appendStringInfoChar(&s, '.');
		}
	}
	return DirectFunctionCall3(numeric_in, CStringGetDatum(s.data),
							   ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
}

static float
half_to_float(uint16 h)
{
	int			sign = h >> 15;
	int			exp = (h >> 10) & 0x1f;
	int			mant = h & 0x3ff;
	float		v;

	if (exp == 0)
		v = ldexpf((float) mant, -24);
	else if (exp == 31)
		v = mant ? NAN : INFINITY;
	else
		v = ldexpf((float) (mant + 1024), exp - 25);
	return sign ? -v : v;
}

static bool
conv_i32(PqTypeInfo *ti, int32 v, bool soft, Datum *out)
{
	switch (ti->conv)
	{
		case PQC_INT32:
			{
				int64		x = ti->is_unsigned ? (int64) (uint32) v : (int64) v;

				if (ti->typid == INT4OID)
				{
					if (x > PG_INT32_MAX)
						goto bad;
					*out = Int32GetDatum((int32) x);
				}
				else if (ti->typid == INT2OID)
				{
					if (x < PG_INT16_MIN || x > PG_INT16_MAX)
						goto bad;
					*out = Int16GetDatum((int16) x);
				}
				else
					*out = Int64GetDatum(x);
				return true;
			}
		case PQC_DATE:
			{
				int64		d = (int64) v - PG_TO_UNIX_DAYS;

				if (d < PG_INT32_MIN || !IS_VALID_DATE((DateADT) d))
				{
					if (!soft)
						out_of_range("date");
					return false;
				}
				*out = DateADTGetDatum((DateADT) d);
				return true;
			}
		case PQC_TIME32:
			return conv_time(v, PQ_UNIT_MILLIS, soft, out);
		case PQC_DEC32:
			*out = NumericGetDatum(int64_div_fast_to_numeric(v, ti->scale));
			return true;
		default:
			break;
	}
	elog(ERROR, "unexpected INT32 conversion %d", ti->conv);
bad:
	if (!soft)
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("integer value %d in Parquet file is out of range for its annotated width", v)));
	return false;
}

static bool
conv_i64(PqTypeInfo *ti, int64 v, bool soft, Datum *out)
{
	switch (ti->conv)
	{
		case PQC_INT64:
			*out = Int64GetDatum(v);
			return true;
		case PQC_UINT64:
			if (v >= 0)
				*out = NumericGetDatum(int64_to_numeric(v));
			else
			{
				char		buf[32];

				snprintf(buf, sizeof(buf), UINT64_FORMAT, (uint64) v);
				*out = DirectFunctionCall3(numeric_in, CStringGetDatum(buf),
										   ObjectIdGetDatum(InvalidOid),
										   Int32GetDatum(-1));
			}
			return true;
		case PQC_TS64:
			return conv_ts(ti, v, soft, out);
		case PQC_TIME64:
			return conv_time(v, ti->unit, soft, out);
		case PQC_DEC64:
			*out = NumericGetDatum(int64_div_fast_to_numeric(v, ti->scale));
			return true;
		default:
			/* INT32 columns decoded through the delta encoding */
			return conv_i32(ti, (int32) v, soft, out);
	}
}

static Datum
make_bytea(const uint8 *s, uint32 len)
{
	bytea	   *b = (bytea *) palloc(VARHDRSZ + len);

	SET_VARSIZE(b, VARHDRSZ + len);
	memcpy(VARDATA(b), s, len);
	return PointerGetDatum(b);
}

static bool
conv_bytes(PqTypeInfo *ti, const uint8 *s, uint32 len, bool soft, Datum *out)
{
	switch (ti->conv)
	{
		case PQC_TEXT:
		case PQC_JSONB:
			{
				char	   *conv;

				if (len > MaxAllocSize - VARHDRSZ - 1)
					pq_corrupt("string too long");
				if (soft)
				{
					/* statistics may be truncated in the middle of a character */
					if (GetDatabaseEncoding() != PG_UTF8 ||
						!pg_verify_mbstr(PG_UTF8, (const char *) s, (int) len, true))
						return false;
					*out = PointerGetDatum(cstring_to_text_with_len((const char *) s, (int) len));
					return true;
				}
				conv = pg_any_to_server((const char *) s, (int) len, PG_UTF8);
				if (ti->conv == PQC_JSONB)
				{
					char	   *z = (conv == (const char *) s) ? pnstrdup(conv, len) : conv;

					*out = DirectFunctionCall1(jsonb_in, CStringGetDatum(z));
					pfree(z);
				}
				else if (conv == (const char *) s)
					*out = PointerGetDatum(cstring_to_text_with_len(conv, (int) len));
				else
				{
					*out = PointerGetDatum(cstring_to_text(conv));
					pfree(conv);
				}
				return true;
			}
		case PQC_BYTEA:
			*out = make_bytea(s, len);
			return true;
		case PQC_DECBIN:
			if (len > 1024)
				pq_corrupt("DECIMAL value too long");
			*out = numeric_from_be(s, (int) len, ti->scale);
			return true;
		case PQC_UUID:
			{
				pg_uuid_t  *u = palloc(sizeof(pg_uuid_t));

				memcpy(u->data, s, UUID_LEN);
				*out = UUIDPGetDatum(u);
				return true;
			}
		case PQC_FLOAT16:
			{
				float		f = half_to_float((uint16) (s[0] | (s[1] << 8)));

				if (soft && isnan(f))
					return false;
				*out = Float4GetDatum(f);
				return true;
			}
		case PQC_INTERVAL:
			{
				Interval   *iv = palloc(sizeof(Interval));

				iv->month = (int32) rd32(s);
				iv->day = (int32) rd32(s + 4);
				iv->time = (int64) rd32(s + 8) * 1000;
				*out = IntervalPGetDatum(iv);
				return true;
			}
		default:
			elog(ERROR, "unexpected byte array conversion %d", ti->conv);
	}
	return false;
}

static Datum
conv_int96(const uint8 *p)
{
	int64		nanos = (int64) rd64(p);
	int32		jday = (int32) rd32(p + 8);
	int64		us = ((int64) jday - POSTGRES_EPOCH_JDATE) * USECS_PER_DAY + nanos / 1000;

	if (!IS_VALID_TIMESTAMP(us))
		out_of_range("timestamp");
	return TimestampGetDatum(us);
}

/* Decode one statistics value (PLAIN, no length prefix for byte arrays) */
bool
pq_decode_stat(PqTypeInfo *ti, const char *p, int len, Datum *out)
{
	const uint8 *u = (const uint8 *) p;

	if (!ti->stats_usable)
		return false;
	switch (ti->ptype)
	{
		case PQ_TYPE_BOOLEAN:
			if (len < 1)
				return false;
			*out = BoolGetDatum(u[0] & 1);
			return true;
		case PQ_TYPE_INT32:
			if (len != 4)
				return false;
			return conv_i32(ti, (int32) rd32(u), true, out);
		case PQ_TYPE_INT64:
			if (len != 8)
				return false;
			return conv_i64(ti, (int64) rd64(u), true, out);
		case PQ_TYPE_FLOAT:
			{
				uint32		x;
				float		f;

				if (len != 4)
					return false;
				x = rd32(u);
				memcpy(&f, &x, 4);
				if (isnan(f))
					return false;
				*out = Float4GetDatum(f);
				return true;
			}
		case PQ_TYPE_DOUBLE:
			{
				uint64		x;
				double		d;

				if (len != 8)
					return false;
				x = rd64(u);
				memcpy(&d, &x, 8);
				if (isnan(d))
					return false;
				*out = Float8GetDatum(d);
				return true;
			}
		case PQ_TYPE_BYTE_ARRAY:
			return conv_bytes(ti, u, (uint32) len, true, out);
		case PQ_TYPE_FIXED_LEN_BYTE_ARRAY:
			if (len != ti->type_length)
				return false;
			return conv_bytes(ti, u, (uint32) len, true, out);
		default:
			return false;
	}
}

/* ================================================================
 * Bit unpacking and the RLE / bit-packed hybrid
 * ================================================================ */

static void
unpack32(const uint8 *p, size_t avail, int bw, int n, uint32 *out)
{
	uint64		buf = 0;
	int			bits = 0;
	size_t		pos = 0;
	uint32		mask = (bw == 32) ? 0xffffffffU : ((1U << bw) - 1);
	int			i;

	if (bw == 0)
	{
		memset(out, 0, sizeof(uint32) * n);
		return;
	}
	if ((uint64) n * bw > (uint64) avail * 8)
		pq_corrupt("truncated bit-packed data");
	for (i = 0; i < n; i++)
	{
		while (bits < bw)
		{
			buf |= (uint64) p[pos++] << bits;
			bits += 8;
		}
		out[i] = (uint32) buf & mask;
		buf >>= bw;
		bits -= bw;
	}
}

static void
unpack64(const uint8 *p, size_t avail, int bw, int n, uint64 *out)
{
	int			i;

	if (bw == 0)
	{
		memset(out, 0, sizeof(uint64) * n);
		return;
	}
	if ((uint64) n * bw > (uint64) avail * 8)
		pq_corrupt("truncated bit-packed data");
	for (i = 0; i < n; i++)
	{
		uint64		bit = (uint64) i * bw;
		size_t		byte = bit >> 3;
		int			sh = bit & 7;
		int			need = (sh + bw + 7) / 8;
		uint8		tmp[16] = {0};
		uint64		v;

		memcpy(tmp, p + byte, Min((size_t) need, avail - byte));
		v = rd64(tmp) >> sh;
		if (sh + bw > 64)
			v |= (uint64) tmp[8] << (64 - sh);
		if (bw < 64)
			v &= (((uint64) 1) << bw) - 1;
		out[i] = v;
	}
}

/* Decode n values of the hybrid encoding; returns the bytes consumed */
static size_t
decode_hybrid(const uint8 *p, size_t len, int bw, int n, uint32 *out)
{
	size_t		pos = 0;
	int			got = 0;
	int			vbytes = (bw + 7) / 8;

	if (bw > 32)
		pq_corrupt("bad bit width");
	while (got < n)
	{
		uint64		ind = 0;
		int			shift = 0;
		uint8		b;

		do
		{
			if (pos >= len || shift > 63)
				pq_corrupt("truncated RLE run");
			b = p[pos++];
			ind |= (uint64) (b & 0x7f) << shift;
			shift += 7;
		} while (b & 0x80);

		if (ind & 1)
		{
			uint64		groups = ind >> 1;
			uint64		nbytes = groups * bw;
			uint64		nvals = groups * 8;
			int			take;

			if (nbytes > len - pos)
			{
				/* tolerate a final run cut short after the last value */
				nbytes = len - pos;
				nvals = Min(nvals, nbytes * 8 / Max(bw, 1));
				if (bw == 0)
					nvals = groups * 8;
			}
			take = (int) Min(nvals, (uint64) (n - got));
			if (take == 0 && groups > 0)
				pq_corrupt("truncated bit-packed run");
			unpack32(p + pos, len - pos, bw, take, out + got);
			got += take;
			pos += nbytes;
		}
		else
		{
			uint64		run = ind >> 1;
			uint32		v = 0;
			int			i;

			if ((size_t) vbytes > len - pos)
				pq_corrupt("truncated RLE value");
			for (i = 0; i < vbytes; i++)
				v |= (uint32) p[pos + i] << (8 * i);
			pos += vbytes;
			if (run == 0)
				pq_corrupt("empty RLE run");
			while (run-- > 0 && got < n)
				out[got++] = v;
		}
	}
	return pos;
}

static int
bit_width_of(int maxval)
{
	int			w = 0;

	while (maxval > 0)
	{
		w++;
		maxval >>= 1;
	}
	return w;
}

/* ================================================================
 * DELTA_BINARY_PACKED
 * ================================================================ */

static uint64
uvarint(const uint8 *p, size_t len, size_t *pos)
{
	uint64		v = 0;
	int			shift = 0;
	uint8		b;

	do
	{
		if (*pos >= len || shift > 63)
			pq_corrupt("truncated varint");
		b = p[(*pos)++];
		v |= (uint64) (b & 0x7f) << shift;
		shift += 7;
	} while (b & 0x80);
	return v;
}

static int64
zvarint(const uint8 *p, size_t len, size_t *pos)
{
	uint64		n = uvarint(p, len, pos);

	return (int64) ((n >> 1) ^ (~(n & 1) + 1));
}

/*
 * Decode a DELTA_BINARY_PACKED run into a palloc'd array; *count gets the
 * number of values (at most "max").  Returns the bytes consumed.
 */
static size_t
decode_delta(const uint8 *p, size_t len, int max, int64 **values, int *count)
{
	size_t		pos = 0;
	uint64		block,
				nmb,
				total,
				mbsize;
	int64	   *out;
	uint64	   *tmp;
	uint64		last;
	int			got;

	block = uvarint(p, len, &pos);
	nmb = uvarint(p, len, &pos);
	total = uvarint(p, len, &pos);
	last = (uint64) zvarint(p, len, &pos);
	if (block == 0 || block % 128 != 0 || nmb == 0 || block % nmb != 0 ||
		(block / nmb) % 32 != 0 || block > 65536)
		pq_corrupt("bad DELTA_BINARY_PACKED header");
	if (total > (uint64) max)
		pq_corrupt("too many values in DELTA_BINARY_PACKED run");
	mbsize = block / nmb;
	out = palloc(sizeof(int64) * Max(total, 1));
	tmp = palloc(sizeof(uint64) * mbsize);
	*values = out;
	*count = (int) total;
	if (total == 0)
		return pos;
	out[0] = (int64) last;
	got = 1;
	while ((uint64) got < total)
	{
		uint64		min_delta = (uint64) zvarint(p, len, &pos);
		const uint8 *widths;
		uint64		mb;

		if (nmb > len - pos)
			pq_corrupt("truncated DELTA_BINARY_PACKED block");
		widths = p + pos;
		pos += nmb;
		for (mb = 0; mb < nmb && (uint64) got < total; mb++)
		{
			int			w = widths[mb];
			uint64		nbytes = mbsize * w / 8;
			int			cnt = (int) Min(mbsize, total - got);
			int			i;

			if (w > 64)
				pq_corrupt("bad DELTA_BINARY_PACKED bit width");
			unpack64(p + pos, len - pos, w, cnt, tmp);
			for (i = 0; i < cnt; i++)
			{
				last = last + min_delta + tmp[i];
				out[got++] = (int64) last;
			}
			pos += Min(nbytes, (uint64) (len - pos));
		}
	}
	pfree(tmp);
	return pos;
}

/* ================================================================
 * Page decoding
 * ================================================================ */

typedef struct PqPageHeader
{
	int			type;
	int32		usize;
	int32		csize;
	int32		num_values;
	int32		num_rows;		/* v2 */
	int			encoding;
	int			def_enc;
	int			rep_enc;
	int32		def_len;		/* v2 */
	int32		rep_len;		/* v2 */
	bool		is_compressed;
} PqPageHeader;

static void
parse_page_header(ThriftReader *r, PqPageHeader *h)
{
	int			last = 0,
				fid,
				ft;

	memset(h, 0, sizeof(*h));
	h->type = -1;
	h->is_compressed = true;
	h->def_enc = h->rep_enc = PQ_ENC_RLE;
	h->num_rows = -1;

	while (tr_field(r, &last, &fid, &ft))
	{
		if (fid == 1)
			h->type = (int) tr_zigzag(r);
		else if (fid == 2)
			h->usize = (int32) tr_zigzag(r);
		else if (fid == 3)
			h->csize = (int32) tr_zigzag(r);
		else if ((fid == 5 || fid == 7 || fid == 8) && ft == TC_STRUCT)
		{
			int			l2 = 0,
						f2,
						t2;

			while (tr_field(r, &l2, &f2, &t2))
			{
				if (f2 == 1)
					h->num_values = (int32) tr_zigzag(r);
				else if (fid == 5 && f2 == 2)
					h->encoding = (int) tr_zigzag(r);
				else if (fid == 5 && f2 == 3)
					h->def_enc = (int) tr_zigzag(r);
				else if (fid == 5 && f2 == 4)
					h->rep_enc = (int) tr_zigzag(r);
				else if (fid == 7 && f2 == 2)
					h->encoding = (int) tr_zigzag(r);
				else if (fid == 8 && f2 == 3)
					h->num_rows = (int32) tr_zigzag(r);
				else if (fid == 8 && f2 == 4)
					h->encoding = (int) tr_zigzag(r);
				else if (fid == 8 && f2 == 5)
					h->def_len = (int32) tr_zigzag(r);
				else if (fid == 8 && f2 == 6)
					h->rep_len = (int32) tr_zigzag(r);
				else if (fid == 8 && f2 == 7)
					h->is_compressed = tr_bool(r, t2);
				else
					tr_skip(r, t2, 0);
			}
		}
		else
			tr_skip(r, ft, 0);
	}
	if (h->usize < 0 || h->csize < 0 || h->num_values < 0 ||
		h->def_len < 0 || h->rep_len < 0)
		pq_corrupt("negative size in page header");
}

static void
grow_levels(PqLeafReader *lr, int n)
{
	if (n <= lr->cap_lev)
		return;
	if ((Size) n > MaxAllocSize / sizeof(int32))
		pq_corrupt("too many values in page");
	lr->cap_lev = Max(n, lr->cap_lev * 2);
	lr->def = repalloc(lr->def, sizeof(int32) * lr->cap_lev);
	lr->rep = repalloc(lr->rep, sizeof(int32) * lr->cap_lev);
}

static void
grow_vals(PqLeafReader *lr, int n)
{
	if (n <= lr->cap_val)
		return;
	if ((Size) n > MaxAllocSize / sizeof(Datum))
		pq_corrupt("too many values in page");
	lr->cap_val = Max(n, lr->cap_val * 2);
	lr->vals = repalloc(lr->vals, sizeof(Datum) * lr->cap_val);
}

static uint32 *
grow_idx(PqLeafReader *lr, int n)
{
	if (n > lr->cap_idx)
	{
		if ((Size) n > MaxAllocSize / sizeof(uint32))
			pq_corrupt("too many values in page");
		lr->cap_idx = Max(n, lr->cap_idx * 2);
		lr->idx = repalloc(lr->idx, sizeof(uint32) * lr->cap_idx);
	}
	return lr->idx;
}

/* PLAIN-decode n values into out[]; returns the end of the consumed data */
static const uint8 *
decode_plain(PqTypeInfo *ti, const uint8 *p, const uint8 *end, int n, Datum *out)
{
	int			i;

	switch (ti->ptype)
	{
		case PQ_TYPE_BOOLEAN:
			if ((size_t) (end - p) < ((size_t) n + 7) / 8)
				pq_corrupt("truncated BOOLEAN data");
			for (i = 0; i < n; i++)
				out[i] = BoolGetDatum((p[i >> 3] >> (i & 7)) & 1);
			return p + ((size_t) n + 7) / 8;
		case PQ_TYPE_INT32:
			if ((size_t) (end - p) < (size_t) n * 4)
				pq_corrupt("truncated INT32 data");
			if (ti->conv == PQC_INT32 && ti->typid == INT4OID && !ti->is_unsigned)
			{
				for (i = 0; i < n; i++)
					out[i] = Int32GetDatum((int32) rd32(p + 4 * i));
			}
			else
				for (i = 0; i < n; i++)
					conv_i32(ti, (int32) rd32(p + 4 * i), false, &out[i]);
			return p + (size_t) n * 4;
		case PQ_TYPE_INT64:
			if ((size_t) (end - p) < (size_t) n * 8)
				pq_corrupt("truncated INT64 data");
			if (ti->conv == PQC_INT64)
			{
				for (i = 0; i < n; i++)
					out[i] = Int64GetDatum((int64) rd64(p + 8 * i));
			}
			else
				for (i = 0; i < n; i++)
					conv_i64(ti, (int64) rd64(p + 8 * i), false, &out[i]);
			return p + (size_t) n * 8;
		case PQ_TYPE_INT96:
			if ((size_t) (end - p) < (size_t) n * 12)
				pq_corrupt("truncated INT96 data");
			for (i = 0; i < n; i++)
				out[i] = conv_int96(p + 12 * i);
			return p + (size_t) n * 12;
		case PQ_TYPE_FLOAT:
			if ((size_t) (end - p) < (size_t) n * 4)
				pq_corrupt("truncated FLOAT data");
			for (i = 0; i < n; i++)
			{
				uint32		x = rd32(p + 4 * i);
				float		f;

				memcpy(&f, &x, 4);
				out[i] = Float4GetDatum(f);
			}
			return p + (size_t) n * 4;
		case PQ_TYPE_DOUBLE:
			if ((size_t) (end - p) < (size_t) n * 8)
				pq_corrupt("truncated DOUBLE data");
			for (i = 0; i < n; i++)
			{
				uint64		x = rd64(p + 8 * i);
				double		d;

				memcpy(&d, &x, 8);
				out[i] = Float8GetDatum(d);
			}
			return p + (size_t) n * 8;
		case PQ_TYPE_BYTE_ARRAY:
			for (i = 0; i < n; i++)
			{
				uint32		len;

				if (end - p < 4)
					pq_corrupt("truncated BYTE_ARRAY length");
				len = rd32(p);
				p += 4;
				if ((uint64) (end - p) < len)
					pq_corrupt("truncated BYTE_ARRAY data");
				conv_bytes(ti, p, len, false, &out[i]);
				p += len;
			}
			return p;
		case PQ_TYPE_FIXED_LEN_BYTE_ARRAY:
			{
				size_t		w = ti->type_length;

				if ((uint64) (end - p) < (uint64) n * w)
					pq_corrupt("truncated FIXED_LEN_BYTE_ARRAY data");
				for (i = 0; i < n; i++)
					conv_bytes(ti, p + w * i, (uint32) w, false, &out[i]);
				return p + (size_t) n * w;
			}
		default:
			pq_corrupt("bad physical type");
	}
	return p;
}

static void
decode_values(PqLeafReader *lr, int encoding, const uint8 *p, const uint8 *end,
			  int n, Datum *out)
{
	PqTypeInfo *ti = lr->ti;
	int			i;

	switch (encoding)
	{
		case PQ_ENC_PLAIN:
			decode_plain(ti, p, end, n, out);
			return;
		case PQ_ENC_PLAIN_DICTIONARY:
		case PQ_ENC_RLE_DICTIONARY:
			{
				uint32	   *idx;

				if (lr->dict == NULL)
					pq_corrupt("dictionary-encoded page without a dictionary");
				if (n == 0)
					return;
				if (p >= end)
					pq_corrupt("truncated dictionary indices");
				idx = grow_idx(lr, n);
				decode_hybrid(p + 1, end - p - 1, p[0], n, idx);
				for (i = 0; i < n; i++)
				{
					if (idx[i] >= (uint32) lr->ndict)
						pq_corrupt("dictionary index out of range");
					out[i] = lr->dict[idx[i]];
				}
				return;
			}
		case PQ_ENC_RLE:
			{
				uint32	   *idx;
				uint32		l;

				if (ti->ptype != PQ_TYPE_BOOLEAN)
					break;
				if (end - p < 4)
					pq_corrupt("truncated boolean RLE data");
				l = rd32(p);
				p += 4;
				if ((uint64) (end - p) < l)
					pq_corrupt("truncated boolean RLE data");
				idx = grow_idx(lr, n);
				decode_hybrid(p, l, 1, n, idx);
				for (i = 0; i < n; i++)
					out[i] = BoolGetDatum(idx[i] != 0);
				return;
			}
		case PQ_ENC_DELTA_BINARY_PACKED:
			{
				int64	   *v;
				int			cnt;

				if (ti->ptype != PQ_TYPE_INT32 && ti->ptype != PQ_TYPE_INT64)
					break;
				decode_delta(p, end - p, n, &v, &cnt);
				if (cnt != n)
					pq_corrupt("value count mismatch in DELTA_BINARY_PACKED page");
				if (ti->ptype == PQ_TYPE_INT32)
					for (i = 0; i < n; i++)
						conv_i32(ti, (int32) v[i], false, &out[i]);
				else
					for (i = 0; i < n; i++)
						conv_i64(ti, v[i], false, &out[i]);
				pfree(v);
				return;
			}
		case PQ_ENC_DELTA_LENGTH_BYTE_ARRAY:
			{
				int64	   *lens;
				int			cnt;
				size_t		used;

				if (ti->ptype != PQ_TYPE_BYTE_ARRAY)
					break;
				used = decode_delta(p, end - p, n, &lens, &cnt);
				if (cnt != n)
					pq_corrupt("value count mismatch in DELTA_LENGTH_BYTE_ARRAY page");
				p += used;
				for (i = 0; i < n; i++)
				{
					if (lens[i] < 0 || lens[i] > end - p)
						pq_corrupt("truncated DELTA_LENGTH_BYTE_ARRAY data");
					conv_bytes(ti, p, (uint32) lens[i], false, &out[i]);
					p += lens[i];
				}
				pfree(lens);
				return;
			}
		case PQ_ENC_DELTA_BYTE_ARRAY:
			{
				int64	   *pre,
						   *suf;
				int			c1,
							c2;
				size_t		used;
				StringInfoData cur;

				if (ti->ptype != PQ_TYPE_BYTE_ARRAY &&
					ti->ptype != PQ_TYPE_FIXED_LEN_BYTE_ARRAY)
					break;
				used = decode_delta(p, end - p, n, &pre, &c1);
				p += used;
				used = decode_delta(p, end - p, n, &suf, &c2);
				p += used;
				if (c1 != n || c2 != n)
					pq_corrupt("value count mismatch in DELTA_BYTE_ARRAY page");
				initStringInfo(&cur);
				for (i = 0; i < n; i++)
				{
					if (pre[i] < 0 || pre[i] > cur.len || suf[i] < 0 || suf[i] > end - p)
						pq_corrupt("bad DELTA_BYTE_ARRAY data");
					cur.len = (int) pre[i];
					appendBinaryStringInfo(&cur, (const char *) p, (int) suf[i]);
					p += suf[i];
					if (ti->ptype == PQ_TYPE_FIXED_LEN_BYTE_ARRAY &&
						cur.len != ti->type_length)
						pq_corrupt("bad DELTA_BYTE_ARRAY value length");
					conv_bytes(ti, (const uint8 *) cur.data, (uint32) cur.len, false, &out[i]);
				}
				pfree(cur.data);
				pfree(pre);
				pfree(suf);
				return;
			}
		case PQ_ENC_BYTE_STREAM_SPLIT:
			{
				int			k;
				uint8	   *buf;
				int			j;

				switch (ti->ptype)
				{
					case PQ_TYPE_FLOAT:
					case PQ_TYPE_INT32:
						k = 4;
						break;
					case PQ_TYPE_DOUBLE:
					case PQ_TYPE_INT64:
						k = 8;
						break;
					case PQ_TYPE_FIXED_LEN_BYTE_ARRAY:
						k = ti->type_length;
						break;
					default:
						k = 0;
						break;
				}
				if (k == 0)
					break;
				if ((uint64) (end - p) < (uint64) n * k)
					pq_corrupt("truncated BYTE_STREAM_SPLIT data");
				buf = palloc((size_t) n * k + 1);
				for (j = 0; j < k; j++)
					for (i = 0; i < n; i++)
						buf[(size_t) i * k + j] = p[(size_t) j * n + i];
				decode_plain(ti, buf, buf + (size_t) n * k, n, out);
				pfree(buf);
				return;
			}
		default:
			break;
	}
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("Parquet encoding %d is not supported for column \"%s\"",
					encoding, lr->leaf->path)));
}

static void
decode_dictionary(PqLeafReader *lr, PqPageHeader *h, const uint8 *p, const uint8 *end)
{
	if (h->encoding != PQ_ENC_PLAIN && h->encoding != PQ_ENC_PLAIN_DICTIONARY)
		pq_corrupt("unsupported dictionary page encoding");
	if (lr->dict != NULL)
		pq_corrupt("more than one dictionary page in a column chunk");
	if ((Size) h->num_values > MaxAllocSize / sizeof(Datum))
		pq_corrupt("dictionary too large");
	/* dictionary values live as long as the row group (reader context) */
	lr->dict = palloc(sizeof(Datum) * Max(h->num_values, 1));
	lr->ndict = h->num_values;
	decode_plain(lr->ti, p, end, h->num_values, lr->dict);
}

/* Read the next page header in the current segment; false at the end */
static bool
next_page_header(PqLeafReader *lr, PqPageHeader *h, const uint8 **body)
{
	while (lr->seg < lr->nsegs)
	{
		PqSegment  *sg = &lr->segs[lr->seg];
		ThriftReader tr;

		if (lr->pos >= sg->len)
		{
			lr->seg++;
			lr->pos = 0;
			continue;
		}
		if (lr->pos == 0 && sg->first_row >= 0)
			lr->next_row = sg->first_row;
		tr.data = sg->p + lr->pos;
		tr.pos = 0;
		tr.len = sg->len - lr->pos;
		parse_page_header(&tr, h);
		lr->pos += tr.pos;
		if ((size_t) h->csize > sg->len - lr->pos)
			pq_corrupt("page extends past its column chunk");
		*body = sg->p + lr->pos;
		lr->pos += h->csize;
		return true;
	}
	return false;
}

/* Decompress (if needed) the part of a page after "skip" bytes */
static const uint8 *
page_payload(PqLeafReader *lr, PqPageHeader *h, const uint8 *body,
			 size_t skip, bool compressed, const uint8 **end)
{
	uint8	   *u;

	if (skip > (size_t) h->csize || skip > (size_t) h->usize)
		pq_corrupt("level lengths exceed page size");
	if (!compressed || lr->codec == PQ_CODEC_UNCOMPRESSED)
	{
		*end = body + h->csize;
		return body;
	}
	if ((size_t) h->usize + 1 > lr->ubuf_cap)
	{
		lr->ubuf_cap = Max((size_t) h->usize + 1, lr->ubuf_cap * 2);
		lr->ubuf = lr->ubuf ? repalloc(lr->ubuf, lr->ubuf_cap)
			: MemoryContextAlloc(lr->cxt, lr->ubuf_cap);
	}
	u = lr->ubuf;
	memcpy(u, body, skip);
	pq_decompress(lr->codec, body + skip, h->csize - skip, u + skip, h->usize - skip);
	*end = u + h->usize;
	return u;
}

static void
decode_data_page(PqLeafReader *lr, PqPageHeader *h, const uint8 *body)
{
	PqLeaf	   *leaf = lr->leaf;
	int			n = h->num_values;
	const uint8 *p;
	const uint8 *end;
	int			nn;
	int			i;
	MemoryContext old;

	MemoryContextReset(lr->page_cxt);
	grow_levels(lr, n);

	if (h->type == PQ_PAGE_DATA)
	{
		p = page_payload(lr, h, body, 0, true, &end);
		if (leaf->max_rep > 0)
		{
			uint32		l;

			if (h->rep_enc != PQ_ENC_RLE)
				goto bad_levels;
			if (end - p < 4)
				pq_corrupt("truncated repetition levels");
			l = rd32(p);
			p += 4;
			if ((uint64) (end - p) < l)
				pq_corrupt("truncated repetition levels");
			decode_hybrid(p, l, bit_width_of(leaf->max_rep), n, (uint32 *) lr->rep);
			p += l;
		}
		if (leaf->max_def > 0)
		{
			uint32		l;

			if (h->def_enc != PQ_ENC_RLE)
				goto bad_levels;
			if (end - p < 4)
				pq_corrupt("truncated definition levels");
			l = rd32(p);
			p += 4;
			if ((uint64) (end - p) < l)
				pq_corrupt("truncated definition levels");
			decode_hybrid(p, l, bit_width_of(leaf->max_def), n, (uint32 *) lr->def);
			p += l;
		}
	}
	else
	{
		size_t		lvl = (size_t) h->rep_len + h->def_len;

		if (lvl > (size_t) h->csize)
			pq_corrupt("level lengths exceed page size");
		if (leaf->max_rep > 0)
			decode_hybrid(body, h->rep_len, bit_width_of(leaf->max_rep), n, (uint32 *) lr->rep);
		if (leaf->max_def > 0)
			decode_hybrid(body + h->rep_len, h->def_len, bit_width_of(leaf->max_def), n,
						  (uint32 *) lr->def);
		p = page_payload(lr, h, body, lvl, h->is_compressed, &end);
		p += lvl;
	}

	if (leaf->max_def == 0)
		nn = n;
	else
	{
		nn = 0;
		for (i = 0; i < n; i++)
		{
			if ((uint32) lr->def[i] > (uint32) leaf->max_def)
				pq_corrupt("definition level out of range");
			if (lr->def[i] == leaf->max_def)
				nn++;
		}
	}
	if (leaf->max_rep > 0)
	{
		for (i = 0; i < n; i++)
			if ((uint32) lr->rep[i] > (uint32) leaf->max_rep)
				pq_corrupt("repetition level out of range");
	}

	grow_vals(lr, nn);
	old = MemoryContextSwitchTo(lr->page_cxt);
	decode_values(lr, h->encoding, p, end, nn, lr->vals);
	MemoryContextSwitchTo(old);

	lr->nlev = n;
	lr->lev_i = 0;
	lr->nvals = nn;
	lr->val_i = 0;
	return;

bad_levels:
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("deprecated BIT_PACKED level encoding in column \"%s\" is not supported",
					leaf->path)));
}

/* Make sure a page with unread entries is loaded; false at chunk end */
static bool
ensure_page(PqLeafReader *lr)
{
	PqPageHeader h;
	const uint8 *body;

	while (lr->lev_i >= lr->nlev)
	{
		if (!next_page_header(lr, &h, &body))
			return false;
		if (h.type == PQ_PAGE_DICTIONARY)
		{
			const uint8 *end;
			const uint8 *p = page_payload(lr, &h, body, 0, true, &end);
			MemoryContext old = MemoryContextSwitchTo(lr->cxt);

			decode_dictionary(lr, &h, p, end);
			MemoryContextSwitchTo(old);
		}
		else if (h.type == PQ_PAGE_DATA || h.type == PQ_PAGE_DATA_V2)
			decode_data_page(lr, &h, body);
		/* other page types are skipped */
	}
	return true;
}

void
pq_reader_init(PqLeafReader *lr, PqFileMeta *fm, int leaf, PqChunkMeta *cm,
			   int64 rg_rows, PqSegment *segs, int nsegs, bool indexed)
{
	memset(lr, 0, sizeof(*lr));
	lr->fm = fm;
	lr->leaf = &fm->leaves[leaf];
	lr->ti = &lr->leaf->ti;
	lr->codec = cm->codec;
	lr->rg_rows = rg_rows;
	lr->segs = segs;
	lr->nsegs = nsegs;
	lr->indexed = indexed;
	lr->cxt = CurrentMemoryContext;
	lr->page_cxt = AllocSetContextCreate(CurrentMemoryContext, "parquet page",
										 ALLOCSET_DEFAULT_SIZES);
	lr->cap_lev = 256;
	lr->def = palloc(sizeof(int32) * lr->cap_lev);
	lr->rep = palloc(sizeof(int32) * lr->cap_lev);
	lr->cap_val = 256;
	lr->vals = palloc(sizeof(Datum) * lr->cap_val);
	lr->cap_idx = 256;
	lr->idx = palloc(sizeof(uint32) * lr->cap_idx);
	if (!pq_codec_supported(lr->codec))
		pq_decompress(lr->codec, NULL, 0, NULL, 0);	/* raises the error */

	/* page-index mode: the first segment holds the dictionary page, if any */
	if (indexed && nsegs > 0 && segs[0].first_row < 0)
	{
		while (lr->pos < segs[0].len)
		{
			PqPageHeader h;
			const uint8 *body;

			if (!next_page_header(lr, &h, &body))
				break;
			if (h.type == PQ_PAGE_DICTIONARY)
			{
				const uint8 *end;
				const uint8 *p = page_payload(lr, &h, body, 0, true, &end);

				decode_dictionary(lr, &h, p, end);
			}
			if (lr->seg != 0)
				break;
		}
		lr->seg = 1;
		lr->pos = 0;
	}
}

/* consume one row; the reader is positioned at a row start */
static void
consume_row(PqLeafReader *lr)
{
	PqLeaf	   *leaf = lr->leaf;

	if (leaf->max_def == 0 || lr->def[lr->lev_i] == leaf->max_def)
		lr->val_i++;
	lr->lev_i++;
	lr->next_row++;
	if (leaf->max_rep == 0)
		return;
	for (;;)
	{
		if (lr->lev_i >= lr->nlev)
		{
			if (lr->indexed || !ensure_page(lr))
				return;
		}
		if (lr->rep[lr->lev_i] == 0)
			return;
		if (leaf->max_def == 0 || lr->def[lr->lev_i] == leaf->max_def)
			lr->val_i++;
		lr->lev_i++;
	}
}

/* Advance so that the next row read is "row" (rows only move forward) */
void
pq_reader_skip_to(PqLeafReader *lr, int64 row)
{
	while (lr->next_row < row)
	{
		if (lr->lev_i >= lr->nlev)
		{
			PqPageHeader h;
			const uint8 *body;

			if (lr->indexed)
			{
				/* jump to the last page starting at or before "row" */
				int			s = lr->seg;

				if (s < lr->nsegs &&
					(lr->pos >= lr->segs[s].len || lr->segs[s].first_row < 0))
					s++;
				if (s >= lr->nsegs)
					pq_corrupt("row outside the pages of the page index");
				while (s + 1 < lr->nsegs && lr->segs[s + 1].first_row >= 0 &&
					   lr->segs[s + 1].first_row <= row)
				{
					s++;
					lr->pages_skipped++;
				}
				if (s != lr->seg)
				{
					lr->seg = s;
					lr->pos = 0;
				}
				if (!ensure_page(lr))
					pq_corrupt("fewer rows in column chunk than in row group");
				continue;
			}
			if (!next_page_header(lr, &h, &body))
				pq_corrupt("fewer rows in column chunk than in row group");
			if (h.type == PQ_PAGE_DICTIONARY)
			{
				const uint8 *end;
				const uint8 *p = page_payload(lr, &h, body, 0, true, &end);
				MemoryContext old = MemoryContextSwitchTo(lr->cxt);

				decode_dictionary(lr, &h, p, end);
				MemoryContextSwitchTo(old);
				continue;
			}
			if (h.type != PQ_PAGE_DATA && h.type != PQ_PAGE_DATA_V2)
				continue;
			if (lr->leaf->max_rep == 0 && lr->next_row + h.num_values <= row)
			{
				/* the whole page is before the target: skip it undecoded */
				lr->next_row += h.num_values;
				lr->pages_skipped++;
				continue;
			}
			decode_data_page(lr, &h, body);
			continue;
		}
		if (lr->leaf->max_rep > 0 && lr->rep[lr->lev_i] != 0)
			pq_corrupt("row does not start at repetition level 0");
		consume_row(lr);
	}
}

void
pq_reader_scalar(PqLeafReader *lr, Datum *val, bool *isnull)
{
	PqLeaf	   *leaf = lr->leaf;

	if (lr->lev_i >= lr->nlev && !ensure_page(lr))
		pq_corrupt("fewer values in column chunk than rows in row group");
	lr->next_row++;
	if (leaf->max_def == 0 || lr->def[lr->lev_i] == leaf->max_def)
	{
		if (lr->val_i >= lr->nvals)
			pq_corrupt("value count mismatch");
		*val = lr->vals[lr->val_i++];
		*isnull = false;
	}
	else
	{
		*val = (Datum) 0;
		*isnull = true;
	}
	lr->lev_i++;
}

static void
rowbuf_add(PqRowBuf *rb, MemoryContext cxt, int32 def, int32 rep, Datum v)
{
	if (rb->n >= rb->cap)
	{
		rb->cap = rb->cap ? rb->cap * 2 : 16;
		if ((Size) rb->cap > MaxAllocSize / sizeof(Datum))
			pq_corrupt("too many values in one row");
		if (rb->def)
		{
			rb->def = repalloc(rb->def, sizeof(int32) * rb->cap);
			rb->rep = repalloc(rb->rep, sizeof(int32) * rb->cap);
			rb->val = repalloc(rb->val, sizeof(Datum) * rb->cap);
		}
		else
		{
			rb->def = MemoryContextAlloc(cxt, sizeof(int32) * rb->cap);
			rb->rep = MemoryContextAlloc(cxt, sizeof(int32) * rb->cap);
			rb->val = MemoryContextAlloc(cxt, sizeof(Datum) * rb->cap);
		}
	}
	rb->def[rb->n] = def;
	rb->rep[rb->n] = rep;
	rb->val[rb->n] = v;
	rb->n++;
}

/*
 * Read the entries of the next row.  The row buffer's arrays must have been
 * allocated in a context that outlives the row (they are reused); values
 * that would not survive loading the next page are copied into the current
 * memory context.
 */
void
pq_reader_row(PqLeafReader *lr, PqRowBuf *rb)
{
	PqLeaf	   *leaf = lr->leaf;
	int			copied = 0;

	rb->n = 0;
	if (lr->lev_i >= lr->nlev && !ensure_page(lr))
		pq_corrupt("fewer values in column chunk than rows in row group");
	if (leaf->max_rep > 0 && lr->rep[lr->lev_i] != 0)
		pq_corrupt("row does not start at repetition level 0");
	lr->next_row++;
	for (;;)
	{
		int32		d = (leaf->max_def == 0) ? 0 : lr->def[lr->lev_i];
		int32		r = (leaf->max_rep == 0) ? 0 : lr->rep[lr->lev_i];
		Datum		v = (Datum) 0;

		if (d == leaf->max_def)
		{
			if (lr->val_i >= lr->nvals)
				pq_corrupt("value count mismatch");
			v = lr->vals[lr->val_i++];
		}
		rowbuf_add(rb, lr->cxt, d, r, v);
		lr->lev_i++;
		if (leaf->max_rep == 0)
			return;
		if (lr->lev_i >= lr->nlev)
		{
			if (lr->indexed)
				return;
			/* values of this page die when the next one is loaded */
			if (!lr->ti->typbyval)
			{
				for (; copied < rb->n; copied++)
					if (rb->def[copied] == leaf->max_def)
						rb->val[copied] = datumCopy(rb->val[copied], false, lr->ti->typlen);
			}
			if (!ensure_page(lr))
				return;
		}
		if (lr->rep[lr->lev_i] == 0)
			return;
	}
}

/* ================================================================
 * Arrays and jsonb from repeated / nested values
 * ================================================================ */

Datum
pq_build_array(PqFileMeta *fm, PqField *f, PqRowBuf *rb, bool *isnull)
{
	PqLeaf	   *leaf = &fm->leaves[f->leaf];
	PqTypeInfo *ti = &leaf->ti;
	Datum	   *vals;
	bool	   *nulls;
	int			dims[1],
				lbs[1];
	int			i;
	int16		typlen;
	bool		typbyval;
	char		align;

	*isnull = false;
	if (rb->n == 0)
		pq_corrupt("empty row");
	if (rb->n == 1 && rb->def[0] < f->list_def)
	{
		if (rb->def[0] < f->list_def - 1)
		{
			*isnull = true;
			return (Datum) 0;
		}
		return PointerGetDatum(construct_empty_array(ti->typid));
	}
	vals = palloc(sizeof(Datum) * rb->n);
	nulls = palloc(sizeof(bool) * rb->n);
	for (i = 0; i < rb->n; i++)
	{
		if (rb->def[i] < f->list_def)
			pq_corrupt("bad definition level in list");
		nulls[i] = (rb->def[i] != leaf->max_def);
		vals[i] = rb->val[i];
	}
	dims[0] = rb->n;
	lbs[0] = 1;
	get_typlenbyvalalign(ti->typid, &typlen, &typbyval, &align);
	return PointerGetDatum(construct_md_array(vals, nulls, 1, dims, lbs, ti->typid,
											  ti->typlen, ti->typbyval, align));
}

void
pq_datum_to_json(StringInfo out, Oid typid, Datum d)
{
	switch (typid)
	{
		case BOOLOID:
			appendStringInfoString(out, DatumGetBool(d) ? "true" : "false");
			return;
		case INT2OID:
			appendStringInfo(out, "%d", (int) DatumGetInt16(d));
			return;
		case INT4OID:
			appendStringInfo(out, "%d", DatumGetInt32(d));
			return;
		case INT8OID:
			appendStringInfo(out, INT64_FORMAT, DatumGetInt64(d));
			return;
		case FLOAT4OID:
		case FLOAT8OID:
			{
				double		v = (typid == FLOAT4OID) ? DatumGetFloat4(d) : DatumGetFloat8(d);
				char		buf[64];

				if (isnan(v))
					appendStringInfoString(out, "\"NaN\"");
				else if (isinf(v))
					appendStringInfoString(out, v > 0 ? "\"Infinity\"" : "\"-Infinity\"");
				else
				{
					if (typid == FLOAT4OID)
						float_to_shortest_decimal_buf((float) v, buf);
					else
						double_to_shortest_decimal_buf(v, buf);
					appendStringInfoString(out, buf);
				}
				return;
			}
		case NUMERICOID:
			appendStringInfoString(out, DatumGetCString(DirectFunctionCall1(numeric_out, d)));
			return;
		case TEXTOID:
			escape_json_text(out, (text *) DatumGetPointer(d));
			return;
		case JSONBOID:
			appendStringInfoString(out, DatumGetCString(DirectFunctionCall1(jsonb_out, d)));
			return;
		case DATEOID:
		case TIMEOID:
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			{
				char		buf[MAXDATELEN + 1];

				JsonEncodeDateTime(buf, d, typid, NULL);
				appendStringInfoChar(out, '"');
				appendStringInfoString(out, buf);
				appendStringInfoChar(out, '"');
				return;
			}
		default:
			{
				Oid			outfn;
				bool		isvarlena;

				getTypeOutputInfo(typid, &outfn, &isvarlena);
				escape_json(out, OidOutputFunctionCall(outfn, d));
				return;
			}
	}
}

typedef struct JsonCtx
{
	PqFileMeta *fm;
	PqRowBuf   *rbs;
	int			base;			/* first leaf of the field */
	StringInfo	out;
} JsonCtx;

static void json_value(JsonCtx *c, int ei, int *st, int *en);

static bool
is_map(PqElem *e)
{
	return e->logical == PQ_LT_MAP || e->converted == PQ_CT_MAP ||
		e->converted == PQ_CT_MAP_KEY_VALUE;
}

/*
 * Iterate over the repetitions of repeated element "ri" within st..en and
 * call json_value on "item" (ri itself or its single child) for each.
 * "as_map" renders key/value pairs as an object.
 */
static void
json_repeated(JsonCtx *c, int ri, int item, bool as_map, int *st, int *en)
{
	PqElem	   *r = &c->fm->elems[ri];
	int			k0 = r->first_leaf - c->base;
	int			nl = r->nleaves;
	int		   *cur = palloc(sizeof(int) * (k0 + nl));
	int		   *pe = palloc(sizeof(int) * (k0 + nl));
	bool		first = true;
	int			k;

	if (st[k0] >= en[k0])
		pq_corrupt("missing entries for repeated field");
	if (c->rbs[k0].def[st[k0]] < r->def_level)
	{
		appendStringInfoString(c->out, as_map ? "{}" : "[]");
		return;
	}
	appendStringInfoChar(c->out, as_map ? '{' : '[');
	for (k = k0; k < k0 + nl; k++)
		cur[k] = st[k];
	while (cur[k0] < en[k0])
	{
		for (k = k0; k < k0 + nl; k++)
		{
			PqRowBuf   *rb = &c->rbs[k];

			if (cur[k] >= en[k])
				pq_corrupt("repeated field entries do not line up");
			pe[k] = cur[k] + 1;
			while (pe[k] < en[k] && rb->rep[pe[k]] > r->rep_level)
				pe[k]++;
		}
		if (!first)
			appendStringInfoChar(c->out, ',');
		first = false;
		if (as_map)
		{
			PqElem	   *kv = r;
			int			key = kv->first_child;
			int			val = (kv->num_children > 1) ? c->fm->elems[key].subtree_end : -1;
			StringInfoData kb;
			StringInfo	save = c->out;

			initStringInfo(&kb);
			c->out = &kb;
			json_value(c, key, cur, pe);
			c->out = save;
			if (kb.len > 0 && kb.data[0] == '"')
				appendBinaryStringInfo(c->out, kb.data, kb.len);
			else
				escape_json(c->out, kb.data);
			appendStringInfoChar(c->out, ':');
			if (val >= 0)
			{
				if (c->fm->elems[val].repetition == PQ_REP_REPEATED)
					json_repeated(c, val, val, false, cur, pe);
				else
					json_value(c, val, cur, pe);
			}
			else
				appendStringInfoString(c->out, "null");
		}
		else
			json_value(c, item, cur, pe);
		for (k = k0; k < k0 + nl; k++)
			cur[k] = pe[k];
	}
	for (k = k0; k < k0 + nl; k++)
		if (cur[k] != en[k])
			pq_corrupt("repeated field entries do not line up");
	appendStringInfoChar(c->out, as_map ? '}' : ']');
}

static void
json_value(JsonCtx *c, int ei, int *st, int *en)
{
	PqFileMeta *fm = c->fm;
	PqElem	   *e = &fm->elems[ei];
	int			k = e->first_leaf - c->base;

	check_stack_depth();
	if (st[k] >= en[k])
		pq_corrupt("missing entries for nested field");
	if (e->repetition != PQ_REP_REPEATED && c->rbs[k].def[st[k]] < e->def_level)
	{
		appendStringInfoString(c->out, "null");
		return;
	}
	if (e->num_children == 0)
	{
		PqLeaf	   *leaf = &fm->leaves[e->leaf];

		if (c->rbs[k].def[st[k]] != leaf->max_def)
			appendStringInfoString(c->out, "null");
		else
			pq_datum_to_json(c->out, leaf->ti.typid, c->rbs[k].val[st[k]]);
		return;
	}
	if (e->num_children == 1 &&
		fm->elems[e->first_child].repetition == PQ_REP_REPEATED &&
		(e->logical == PQ_LT_LIST || e->converted == PQ_CT_LIST || is_map(e)))
	{
		int			ri = e->first_child;
		PqElem	   *r = &fm->elems[ri];

		if (is_map(e) && r->num_children >= 1)
			json_repeated(c, ri, ri, true, st, en);
		else
		{
			int			item = (r->num_children == 1) ? r->first_child : ri;

			json_repeated(c, ri, item, false, st, en);
		}
		return;
	}
	/* a struct */
	{
		int			ci = e->first_child;
		int			i;

		appendStringInfoChar(c->out, '{');
		for (i = 0; i < e->num_children; i++)
		{
			PqElem	   *ch = &fm->elems[ci];

			if (i > 0)
				appendStringInfoChar(c->out, ',');
			escape_json(c->out, ch->name);
			appendStringInfoChar(c->out, ':');
			if (ch->repetition == PQ_REP_REPEATED)
				json_repeated(c, ci, ci, false, st, en);
			else
				json_value(c, ci, st, en);
			ci = ch->subtree_end;
		}
		appendStringInfoChar(c->out, '}');
	}
}

Datum
pq_build_json(PqFileMeta *fm, PqField *f, PqRowBuf *rbs, bool *isnull)
{
	PqElem	   *e = &fm->elems[f->elem];
	JsonCtx		c;
	int		   *st = palloc(sizeof(int) * f->nleaves);
	int		   *en = palloc(sizeof(int) * f->nleaves);
	StringInfoData out;
	int			k;

	for (k = 0; k < f->nleaves; k++)
	{
		st[k] = 0;
		en[k] = rbs[k].n;
	}
	*isnull = false;
	if (e->repetition != PQ_REP_REPEATED && rbs[0].n > 0 &&
		rbs[0].def[0] < e->def_level)
	{
		*isnull = true;
		return (Datum) 0;
	}
	initStringInfo(&out);
	c.fm = fm;
	c.rbs = rbs;
	c.base = f->first_leaf;
	c.out = &out;
	if (e->repetition == PQ_REP_REPEATED)
		json_repeated(&c, f->elem, f->elem, false, st, en);
	else
		json_value(&c, f->elem, st, en);
	return DirectFunctionCall1(jsonb_in, CStringGetDatum(out.data));
}
