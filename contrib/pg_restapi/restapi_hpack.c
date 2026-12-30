/*-------------------------------------------------------------------------
 *
 * restapi_hpack.c
 *	  Minimal HPACK (RFC 7541) decoder for the pg_restapi HTTP/2 receiver.
 *
 *	  Decodes complete header blocks: indexed fields, literals with and
 *	  without indexing (and never-indexed), dynamic table size updates,
 *	  Huffman-coded strings.  The dynamic table is bounded by
 *	  HPACK_TABLE_SIZE (our SETTINGS_HEADER_TABLE_SIZE), and the decoded
 *	  header list by the caller's limit, so a small block that references
 *	  large table entries many times cannot blow up memory.
 *
 *	  Only palloc/pfree are used from the server, so the file can be
 *	  compiled into a standalone fuzz harness (see fuzz/).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_hpack.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "restapi_hpack.h"

/* RFC 7541 Appendix A */
typedef struct HpackStatic
{
	const char *name;
	const char *value;
} HpackStatic;

static const HpackStatic hpack_static[61] = {
	{":authority", ""},
	{":method", "GET"},
	{":method", "POST"},
	{":path", "/"},
	{":path", "/index.html"},
	{":scheme", "http"},
	{":scheme", "https"},
	{":status", "200"},
	{":status", "204"},
	{":status", "206"},
	{":status", "304"},
	{":status", "400"},
	{":status", "404"},
	{":status", "500"},
	{"accept-charset", ""},
	{"accept-encoding", "gzip, deflate"},
	{"accept-language", ""},
	{"accept-ranges", ""},
	{"accept", ""},
	{"access-control-allow-origin", ""},
	{"age", ""},
	{"allow", ""},
	{"authorization", ""},
	{"cache-control", ""},
	{"content-disposition", ""},
	{"content-encoding", ""},
	{"content-language", ""},
	{"content-length", ""},
	{"content-location", ""},
	{"content-range", ""},
	{"content-type", ""},
	{"cookie", ""},
	{"date", ""},
	{"etag", ""},
	{"expect", ""},
	{"expires", ""},
	{"from", ""},
	{"host", ""},
	{"if-match", ""},
	{"if-modified-since", ""},
	{"if-none-match", ""},
	{"if-range", ""},
	{"if-unmodified-since", ""},
	{"last-modified", ""},
	{"link", ""},
	{"location", ""},
	{"max-forwards", ""},
	{"proxy-authenticate", ""},
	{"proxy-authorization", ""},
	{"range", ""},
	{"referer", ""},
	{"refresh", ""},
	{"retry-after", ""},
	{"server", ""},
	{"set-cookie", ""},
	{"strict-transport-security", ""},
	{"transfer-encoding", ""},
	{"user-agent", ""},
	{"vary", ""},
	{"via", ""},
	{"www-authenticate", ""},
};

/*
 * RFC 7541 Appendix B Huffman code, which is canonical: codes of each
 * length are consecutive, in symbol order, so the code lengths alone
 * define it.  huff_count[len] is the number of codes of that length and
 * huff_symbols lists the symbols ordered by (length, symbol).  256 is EOS.
 */
static const uint8 huff_count[31] = {0, 0, 0, 0, 0, 10, 26, 32, 6, 0, 5, 3, 2, 6, 2, 3, 0, 0, 0, 3, 8, 13, 26, 29, 12, 4, 15, 19, 29, 0, 4};
static const uint16 huff_symbols[257] = {
	48, 49, 50, 97, 99, 101, 105, 111, 115, 116, 32, 37,
	45, 46, 47, 51, 52, 53, 54, 55, 56, 57, 61, 65,
	95, 98, 100, 102, 103, 104, 108, 109, 110, 112, 114, 117,
	58, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76,
	77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 89,
	106, 107, 113, 118, 119, 120, 121, 122, 38, 42, 44, 59,
	88, 90, 33, 34, 40, 41, 63, 39, 43, 124, 35, 62,
	0, 36, 64, 91, 93, 126, 94, 125, 60, 96, 123, 92,
	195, 208, 128, 130, 131, 162, 184, 194, 224, 226, 153, 161,
	167, 172, 176, 177, 179, 209, 216, 217, 227, 229, 230, 129,
	132, 133, 134, 136, 146, 154, 156, 160, 163, 164, 169, 170,
	173, 178, 181, 185, 186, 187, 189, 190, 196, 198, 228, 232,
	233, 1, 135, 137, 138, 139, 140, 141, 143, 147, 149, 150,
	151, 152, 155, 157, 158, 165, 166, 168, 174, 175, 180, 182,
	183, 188, 191, 197, 231, 239, 9, 142, 144, 145, 148, 159,
	171, 206, 215, 225, 236, 237, 199, 207, 234, 235, 192, 193,
	200, 201, 202, 205, 210, 213, 218, 219, 238, 240, 242, 243,
	255, 203, 204, 211, 212, 214, 221, 222, 223, 241, 244, 245,
	246, 247, 248, 250, 251, 252, 253, 254, 2, 3, 4, 5,
	6, 7, 8, 11, 12, 14, 15, 16, 17, 18, 19, 20,
	21, 23, 24, 25, 26, 27, 28, 29, 30, 31, 127, 220,
	249, 10, 13, 22, 256,
};

#define HUFF_EOS		256
#define HUFF_MAX_LEN	30

/*
 * Decode len Huffman-coded bytes into out (room for len * 8 / 5 bytes, the
 * shortest code being 5 bits).  Returns the decoded length, or -1 if the
 * input is invalid: EOS inside the string, padding longer than 7 bits or
 * not all ones (RFC 7541 5.2).
 */
static int
huff_decode(const uint8 *in, int len, char *out)
{
	int			olen = 0;
	int			code = 0;		/* bits of the current symbol so far */
	int			first = 0;		/* first code of length clen */
	int			index = 0;		/* index in huff_symbols of that code */
	int			clen = 0;		/* bits in the current symbol */
	bool		all_ones = true;
	int			i;

	for (i = 0; i < len; i++)
	{
		int			bit;

		for (bit = 7; bit >= 0; bit--)
		{
			int			b = (in[i] >> bit) & 1;
			int			count;

			code |= b;
			all_ones = all_ones && b;
			clen++;
			count = huff_count[clen];
			if (code - first < count)
			{
				int			sym = huff_symbols[index + (code - first)];

				if (sym == HUFF_EOS)
					return -1;
				out[olen++] = (char) sym;
				code = first = index = clen = 0;
				all_ones = true;
				continue;
			}
			index += count;
			first = (first + count) << 1;
			code <<= 1;
			if (clen >= HUFF_MAX_LEN)
				return -1;		/* cannot happen: the code is complete */
		}
	}
	/* leftover bits must be a prefix of EOS (all ones), at most 7 of them */
	if (clen > 7 || !all_ones)
		return -1;
	return olen;
}

/*
 * Read an integer with an n-bit prefix (RFC 7541 5.1).  Values are capped
 * well below 2^31; anything larger is treated as malformed.
 */
static bool
read_int(const uint8 **p, const uint8 *end, int n, uint32 *out)
{
	uint32		mask = (1U << n) - 1;
	uint32		v;
	int			shift = 0;

	if (*p >= end)
		return false;
	v = **p & mask;
	(*p)++;
	if (v < mask)
	{
		*out = v;
		return true;
	}
	for (;;)
	{
		uint8		b;

		if (*p >= end || shift > 21)
			return false;
		b = **p;
		(*p)++;
		v += (uint32) (b & 0x7f) << shift;
		shift += 7;
		if (!(b & 0x80))
			break;
	}
	if (v > 0x0fffffff)
		return false;
	*out = v;
	return true;
}

/*
 * Read a string literal.  *str points either into the input or, for
 * Huffman-coded strings, at a palloc'd buffer returned in *alloc (to be
 * freed by the caller).  Returns HPACK_OK or an error code.
 */
static int
read_string(const uint8 **p, const uint8 *end, int max_len,
			const char **str, int *slen, char **alloc)
{
	bool		huff;
	uint32		len;

	*alloc = NULL;
	if (*p >= end)
		return HPACK_ERR_COMPRESSION;
	huff = (**p & 0x80) != 0;
	if (!read_int(p, end, 7, &len))
		return HPACK_ERR_COMPRESSION;
	if (len > (uint32) (end - *p))
		return HPACK_ERR_COMPRESSION;
	if (!huff)
	{
		if ((int) len > max_len)
			return HPACK_ERR_TOO_LARGE;
		*str = (const char *) *p;
		*slen = (int) len;
	}
	else
	{
		char	   *buf = palloc((size_t) len * 8 / 5 + 1);
		int			n = huff_decode(*p, (int) len, buf);

		if (n < 0)
		{
			pfree(buf);
			return HPACK_ERR_COMPRESSION;
		}
		if (n > max_len)
		{
			pfree(buf);
			return HPACK_ERR_TOO_LARGE;
		}
		*alloc = buf;
		*str = buf;
		*slen = n;
	}
	*p += len;
	return HPACK_OK;
}

/* ring position of dynamic entry i (0 = newest) */
#define DYN(d, i)	(&(d)->entries[((d)->first + (i)) % HPACK_MAX_ENTRIES])

static void
evict_to(HpackDecoder *d, uint32 limit)
{
	while (d->count > 0 && d->size > limit)
	{
		HpackEntry *e = DYN(d, d->count - 1);

		d->size -= e->nlen + e->vlen + 32;
		pfree(e->data);
		e->data = NULL;
		d->count--;
	}
}

/* Add a field to the dynamic table (RFC 7541 4.4). */
static void
table_insert(HpackDecoder *d, const char *name, int nlen,
			 const char *value, int vlen)
{
	uint32		esize = (uint32) nlen + (uint32) vlen + 32;
	char	   *data;
	HpackEntry *e;

	if (esize > d->max_size)
	{
		evict_to(d, 0);			/* not an error: the table just empties */
		return;
	}
	/* copy first: name may point into an entry that is about to go */
	data = palloc(nlen + vlen + 1);
	memcpy(data, name, nlen);
	memcpy(data + nlen, value, vlen);
	evict_to(d, d->max_size - esize);
	Assert(d->count < HPACK_MAX_ENTRIES);
	d->first = (d->first + HPACK_MAX_ENTRIES - 1) % HPACK_MAX_ENTRIES;
	e = DYN(d, 0);
	e->data = data;
	e->nlen = nlen;
	e->vlen = vlen;
	d->count++;
	d->size += esize;
}

/* Look up index (1-based, static then dynamic); false if out of range. */
static bool
table_get(HpackDecoder *d, uint32 index, const char **name, int *nlen,
		  const char **value, int *vlen)
{
	if (index == 0)
		return false;
	if (index <= lengthof(hpack_static))
	{
		const HpackStatic *s = &hpack_static[index - 1];

		*name = s->name;
		*nlen = strlen(s->name);
		*value = s->value;
		*vlen = strlen(s->value);
		return true;
	}
	index -= lengthof(hpack_static) + 1;
	if (index >= (uint32) d->count)
		return false;
	{
		HpackEntry *e = DYN(d, index);

		*name = e->data;
		*nlen = e->nlen;
		*value = e->data + e->nlen;
		*vlen = e->vlen;
	}
	return true;
}

void
hpack_decoder_init(HpackDecoder *d)
{
	memset(d, 0, sizeof(*d));
	d->max_size = HPACK_TABLE_SIZE;
}

void
hpack_decoder_free(HpackDecoder *d)
{
	evict_to(d, 0);
}

/*
 * Decode a complete header block, calling cb for each field.  max_list_size
 * bounds the decoded header list (sum of name + value + 32 per field, as
 * SETTINGS_MAX_HEADER_LIST_SIZE counts it).
 *
 * On an error the dynamic table may be left half-updated, so the caller
 * must treat any error as a connection error.
 */
int
hpack_decode(HpackDecoder *d, const uint8 *in, int len, int max_list_size,
			 hpack_field_cb cb, void *arg)
{
	const uint8 *p = in;
	const uint8 *end = in + len;
	int64		list_size = 0;
	bool		size_update_ok = true;

	while (p < end)
	{
		uint8		b = *p;
		const char *name;
		const char *value;
		int			nlen;
		int			vlen;
		char	   *name_alloc = NULL;
		char	   *value_alloc = NULL;
		bool		index_it = false;
		int			rc;

		if (b & 0x80)
		{
			/* indexed header field */
			uint32		idx;

			if (!read_int(&p, end, 7, &idx) ||
				!table_get(d, idx, &name, &nlen, &value, &vlen))
				return HPACK_ERR_COMPRESSION;
		}
		else if ((b & 0xe0) == 0x20)
		{
			/* dynamic table size update: only at the start of a block */
			uint32		sz;

			if (!size_update_ok || !read_int(&p, end, 5, &sz) ||
				sz > HPACK_TABLE_SIZE)
				return HPACK_ERR_COMPRESSION;
			d->max_size = sz;
			evict_to(d, sz);
			continue;
		}
		else
		{
			/* literal: with indexing (01), without (0000) or never (0001) */
			uint32		idx;
			int			room;

			index_it = (b & 0xc0) == 0x40;
			if (!read_int(&p, end, index_it ? 6 : 4, &idx))
				return HPACK_ERR_COMPRESSION;
			room = (int) Min((int64) max_list_size - list_size, PG_INT32_MAX);
			if (idx != 0)
			{
				const char *ivalue;
				int			ivlen;

				if (!table_get(d, idx, &name, &nlen, &ivalue, &ivlen))
					return HPACK_ERR_COMPRESSION;
			}
			else
			{
				rc = read_string(&p, end, room, &name, &nlen, &name_alloc);
				if (rc != HPACK_OK)
					return rc;
			}
			rc = read_string(&p, end, room, &value, &vlen, &value_alloc);
			if (rc != HPACK_OK)
			{
				if (name_alloc)
					pfree(name_alloc);
				return rc;
			}
		}
		size_update_ok = false;

		list_size += (int64) nlen + vlen + 32;
		if (list_size > max_list_size)
		{
			if (name_alloc)
				pfree(name_alloc);
			if (value_alloc)
				pfree(value_alloc);
			return HPACK_ERR_TOO_LARGE;
		}

		cb(arg, name, nlen, value, vlen);
		if (index_it)
			table_insert(d, name, nlen, value, vlen);

		if (name_alloc)
			pfree(name_alloc);
		if (value_alloc)
			pfree(value_alloc);
	}
	return HPACK_OK;
}
