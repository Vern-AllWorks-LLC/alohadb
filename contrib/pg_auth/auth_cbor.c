/*-------------------------------------------------------------------------
 *
 * auth_cbor.c
 *	  A small, strict CBOR (RFC 8949) decoder for WebAuthn attestation
 *	  objects, authenticator data and COSE keys.
 *
 *	  Only what WebAuthn needs is accepted: definite-length integers, byte
 *	  and text strings, arrays, maps (int or text keys, no duplicates),
 *	  false/true/null/undefined and floats (skipped).  Indefinite lengths,
 *	  tags, other simple values, invalid UTF-8 and integers outside int64
 *	  are errors.  Depth and item count are bounded, and every length is
 *	  checked against the remaining input before anything is allocated, so
 *	  hostile input costs at most O(input) memory and time.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_auth/auth_cbor.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "mb/pg_wchar.h"

#include "auth_cbor.h"

typedef struct CborParser
{
	const uint8 *buf;
	size_t		len;
	size_t		pos;
	int			nitems;
	const char *err;
} CborParser;

static bool cbor_item(CborParser *p, CborItem *out, int depth);

/* the argument of the initial byte: false (with p->err) on error */
static bool
cbor_arg(CborParser *p, uint8 ai, uint64 *val)
{
	int			n;

	if (ai < 24)
	{
		*val = ai;
		return true;
	}
	switch (ai)
	{
		case 24:
			n = 1;
			break;
		case 25:
			n = 2;
			break;
		case 26:
			n = 4;
			break;
		case 27:
			n = 8;
			break;
		case 31:
			p->err = "indefinite-length CBOR items are not allowed";
			return false;
		default:
			p->err = "reserved CBOR additional information";
			return false;
	}
	if (p->len - p->pos < (size_t) n)
	{
		p->err = "truncated CBOR";
		return false;
	}
	*val = 0;
	for (int i = 0; i < n; i++)
		*val = (*val << 8) | p->buf[p->pos++];
	return true;
}

static bool
cbor_key_equal(const CborItem *a, const CborItem *b)
{
	if (a->type != b->type)
		return false;
	if (a->type == CBOR_INT)
		return a->ival == b->ival;
	return a->len == b->len && memcmp(a->data, b->data, a->len) == 0;
}

static bool
cbor_item(CborParser *p, CborItem *out, int depth)
{
	uint8		ib;
	uint8		major;
	uint8		ai;
	uint64		val;

	if (depth > CBOR_MAX_DEPTH)
	{
		p->err = "CBOR nesting too deep";
		return false;
	}
	if (++p->nitems > CBOR_MAX_ITEMS)
	{
		p->err = "too many CBOR items";
		return false;
	}
	if (p->pos >= p->len)
	{
		p->err = "truncated CBOR";
		return false;
	}
	memset(out, 0, sizeof(*out));
	ib = p->buf[p->pos++];
	major = ib >> 5;
	ai = ib & 0x1f;

	if (major == 7)
	{
		switch (ai)
		{
			case 20:
				out->type = CBOR_FALSE;
				return true;
			case 21:
				out->type = CBOR_TRUE;
				return true;
			case 22:
				out->type = CBOR_NULL;
				return true;
			case 23:
				out->type = CBOR_UNDEFINED;
				return true;
			case 25:
			case 26:
			case 27:
				{
					size_t		n = (ai == 25) ? 2 : (ai == 26) ? 4 : 8;

					if (p->len - p->pos < n)
					{
						p->err = "truncated CBOR";
						return false;
					}
					p->pos += n;
					out->type = CBOR_FLOAT;
					return true;
				}
			case 31:
				p->err = "unexpected CBOR break";
				return false;
			default:
				p->err = "unsupported CBOR simple value";
				return false;
		}
	}

	if (!cbor_arg(p, ai, &val))
		return false;

	switch (major)
	{
		case 0:
			if (val > (uint64) PG_INT64_MAX)
			{
				p->err = "CBOR integer out of range";
				return false;
			}
			out->type = CBOR_INT;
			out->ival = (int64) val;
			return true;
		case 1:
			if (val > (uint64) PG_INT64_MAX)
			{
				p->err = "CBOR integer out of range";
				return false;
			}
			out->type = CBOR_INT;
			out->ival = -1 - (int64) val;
			return true;
		case 2:
		case 3:
			if (val > p->len - p->pos)
			{
				p->err = "truncated CBOR string";
				return false;
			}
			out->type = (major == 2) ? CBOR_BYTES : CBOR_TEXT;
			out->data = p->buf + p->pos;
			out->len = (size_t) val;
			p->pos += (size_t) val;
			if (major == 3 && out->len > 0 &&
				!pg_verify_mbstr(PG_UTF8, (const char *) out->data, (int) out->len, true))
			{
				p->err = "invalid UTF-8 in CBOR text string";
				return false;
			}
			return true;
		case 4:
		case 5:
			{
				uint64		nchild = (major == 5) ? val * 2 : val;

				/* every item takes at least one byte: bound before allocating */
				if (val > p->len - p->pos || nchild > p->len - p->pos)
				{
					p->err = "truncated CBOR container";
					return false;
				}
				if (nchild > (uint64) (CBOR_MAX_ITEMS - p->nitems))
				{
					p->err = "too many CBOR items";
					return false;
				}
				out->type = (major == 5) ? CBOR_MAP : CBOR_ARRAY;
				out->nitems = (int) val;
				out->items = nchild ? palloc0(sizeof(CborItem) * nchild) : NULL;
				for (uint64 i = 0; i < nchild; i++)
				{
					if (!cbor_item(p, &out->items[i], depth + 1))
						return false;
					if (major == 5 && (i % 2) == 0)
					{
						CborItem   *k = &out->items[i];

						if (k->type != CBOR_INT && k->type != CBOR_TEXT)
						{
							p->err = "CBOR map keys must be integers or text";
							return false;
						}
						for (uint64 j = 0; j < i; j += 2)
							if (cbor_key_equal(&out->items[j], k))
							{
								p->err = "duplicate CBOR map key";
								return false;
							}
					}
				}
				return true;
			}
		case 6:
			p->err = "CBOR tags are not allowed";
			return false;
	}
	p->err = "invalid CBOR";
	return false;
}

CborItem *
cbor_decode(const uint8 *buf, size_t len, size_t *consumed, const char **err)
{
	CborParser	p;
	CborItem   *item = palloc0(sizeof(CborItem));

	p.buf = buf;
	p.len = len;
	p.pos = 0;
	p.nitems = 0;
	p.err = NULL;
	if (!cbor_item(&p, item, 0))
	{
		*err = p.err ? p.err : "invalid CBOR";
		return NULL;
	}
	if (consumed)
		*consumed = p.pos;
	else if (p.pos != len)
	{
		*err = "trailing bytes after CBOR item";
		return NULL;
	}
	return item;
}

const CborItem *
cbor_map_get_int(const CborItem *map, int64 key)
{
	if (map == NULL || map->type != CBOR_MAP)
		return NULL;
	for (int i = 0; i < map->nitems; i++)
		if (map->items[2 * i].type == CBOR_INT && map->items[2 * i].ival == key)
			return &map->items[2 * i + 1];
	return NULL;
}

const CborItem *
cbor_map_get_text(const CborItem *map, const char *key)
{
	size_t		klen = strlen(key);

	if (map == NULL || map->type != CBOR_MAP)
		return NULL;
	for (int i = 0; i < map->nitems; i++)
	{
		const CborItem *k = &map->items[2 * i];

		if (k->type == CBOR_TEXT && k->len == klen && memcmp(k->data, key, klen) == 0)
			return &map->items[2 * i + 1];
	}
	return NULL;
}

void
cbor_to_diag(StringInfo buf, const CborItem *item)
{
	switch (item->type)
	{
		case CBOR_INT:
			appendStringInfo(buf, INT64_FORMAT, item->ival);
			break;
		case CBOR_BYTES:
			appendStringInfoString(buf, "h'");
			for (size_t i = 0; i < item->len; i++)
				appendStringInfo(buf, "%02x", item->data[i]);
			appendStringInfoChar(buf, '\'');
			break;
		case CBOR_TEXT:
			appendStringInfoChar(buf, '"');
			for (size_t i = 0; i < item->len; i++)
			{
				char		c = (char) item->data[i];

				if (c == '"' || c == '\\')
					appendStringInfoChar(buf, '\\');
				appendStringInfoChar(buf, c);
			}
			appendStringInfoChar(buf, '"');
			break;
		case CBOR_ARRAY:
			appendStringInfoChar(buf, '[');
			for (int i = 0; i < item->nitems; i++)
			{
				if (i > 0)
					appendStringInfoString(buf, ", ");
				cbor_to_diag(buf, &item->items[i]);
			}
			appendStringInfoChar(buf, ']');
			break;
		case CBOR_MAP:
			appendStringInfoChar(buf, '{');
			for (int i = 0; i < item->nitems; i++)
			{
				if (i > 0)
					appendStringInfoString(buf, ", ");
				cbor_to_diag(buf, &item->items[2 * i]);
				appendStringInfoString(buf, ": ");
				cbor_to_diag(buf, &item->items[2 * i + 1]);
			}
			appendStringInfoChar(buf, '}');
			break;
		case CBOR_FALSE:
			appendStringInfoString(buf, "false");
			break;
		case CBOR_TRUE:
			appendStringInfoString(buf, "true");
			break;
		case CBOR_NULL:
			appendStringInfoString(buf, "null");
			break;
		case CBOR_UNDEFINED:
			appendStringInfoString(buf, "undefined");
			break;
		case CBOR_FLOAT:
			appendStringInfoString(buf, "float");
			break;
	}
}
