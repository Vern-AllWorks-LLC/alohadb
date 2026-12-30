/*-------------------------------------------------------------------------
 *
 * restapi_ws_deflate.c
 *	  permessage-deflate (RFC 7692) for the WebSocket endpoint of
 *	  pg_restapi, written from the RFC.  Needs zlib (optional at build
 *	  time: without it no offer is accepted and nothing is compressed).
 *
 *	  Negotiation: the first permessage-deflate offer in
 *	  Sec-WebSocket-Extensions whose parameters are all known, valid and
 *	  not repeated is accepted (others are declined, as section 7 requires);
 *	  a malformed header disables compression.  The response always
 *	  carries server_no_context_takeover and client_no_context_takeover
 *	  (section 7.1.1: a server may add both even when the offer lacks
 *	  them), plus server_max_window_bits=N when the client asked for a
 *	  smaller window (offers below 9 are declined: zlib cannot produce
 *	  256-byte-window streams).  Without context takeover on either side,
 *	  no per-connection compression state is needed: one inflate stream and
 *	  one deflate stream per window size serve every connection of the
 *	  worker, reset before each message, so memory does not grow with the
 *	  number of clients.  A client that keeps its context anyway produces
 *	  back references we cannot resolve; that fails the connection (1007).
 *
 *	  Decompression is bounded: output beyond max_out bytes (the message
 *	  size limit) stops inflation at once and fails the connection with
 *	  1009, so a small "decompression bomb" costs at most max_out bytes of
 *	  memory and the time to produce them.
 *
 *	  Compression: messages are deflated with Z_SYNC_FLUSH and the final
 *	  00 00 FF FF removed (section 7.2.1); a message is sent uncompressed
 *	  when that would not make it smaller.  The last input and output are
 *	  remembered, so a broadcast fanned out to many connections is
 *	  compressed once.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_ws_deflate.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <ctype.h>

#ifdef HAVE_LIBZ
#include <zlib.h>
#endif

#include "utils/memutils.h"

#include "restapi_ws_frame.h"
#include "restapi_ws_deflate.h"

#define PMD_TOKEN_MAX	64		/* longer names/values are never valid here */
#define PMD_CACHE_MAX	(256 * 1024)	/* inputs remembered for fan-out */

bool
ws_pmd_compiled(void)
{
#ifdef HAVE_LIBZ
	return true;
#else
	return false;
#endif
}

/* ----------------------------------------------------------------
 * Negotiation
 * ---------------------------------------------------------------- */

static bool
is_tchar(char c)
{
	return c != '\0' &&
		(isalnum((unsigned char) c) || strchr("!#$%&'*+-.^_`|~", c) != NULL);
}

static const char *
skip_ows(const char *p)
{
	while (*p == ' ' || *p == '\t')
		p++;
	return p;
}

/*
 * Read a token (or, if quoted_ok, a quoted-string) at p into out (at most
 * PMD_TOKEN_MAX bytes; longer ones are truncated and flagged *toolong).
 * Returns the position after it, or NULL if there is none or a quoted
 * string is unterminated.
 */
static const char *
read_word(const char *p, char *out, bool quoted_ok, bool *toolong)
{
	size_t		n = 0;

	*toolong = false;
	if (quoted_ok && *p == '"')
	{
		p++;
		while (*p && *p != '"')
		{
			if (*p == '\\')
			{
				p++;
				if (*p == '\0')
					return NULL;
			}
			if ((unsigned char) *p < 0x20 && *p != '\t')
				return NULL;
			if (n < PMD_TOKEN_MAX)
				out[n++] = *p;
			else
				*toolong = true;
			p++;
		}
		if (*p != '"')
			return NULL;
		out[n] = '\0';
		return p + 1;
	}
	if (!is_tchar(*p))
		return NULL;
	while (is_tchar(*p))
	{
		if (n < PMD_TOKEN_MAX)
			out[n++] = *p;
		else
			*toolong = true;
		p++;
	}
	out[n] = '\0';
	return p;
}

/* 8..15 without leading zeros (section 7.1.2) */
static int
window_bits(const char *v)
{
	if (v[0] == '8' || v[0] == '9')
		return v[1] == '\0' ? v[0] - '0' : -1;
	if (v[0] == '1' && v[1] >= '0' && v[1] <= '5' && v[2] == '\0')
		return 10 + (v[1] - '0');
	return -1;
}

typedef struct PmdOffer
{
	bool		bad;			/* decline this offer */
	bool		snct;
	bool		cnct;
	bool		smwb_set;
	bool		cmwb_set;
	int			smwb;
} PmdOffer;

static void
apply_param(PmdOffer *o, const char *name, const char *value, bool toolong)
{
	if (toolong)
		o->bad = true;
	else if (pg_strcasecmp(name, "server_no_context_takeover") == 0)
	{
		if (o->snct || value)
			o->bad = true;
		o->snct = true;
	}
	else if (pg_strcasecmp(name, "client_no_context_takeover") == 0)
	{
		if (o->cnct || value)
			o->bad = true;
		o->cnct = true;
	}
	else if (pg_strcasecmp(name, "server_max_window_bits") == 0)
	{
		if (o->smwb_set || value == NULL || (o->smwb = window_bits(value)) < 0)
			o->bad = true;
		o->smwb_set = true;
	}
	else if (pg_strcasecmp(name, "client_max_window_bits") == 0)
	{
		if (o->cmwb_set || (value && window_bits(value) < 0))
			o->bad = true;
		o->cmwb_set = true;
	}
	else
		o->bad = true;			/* unknown parameter */
}

char *
ws_pmd_negotiate_value(const char *offers, int *server_wbits)
{
	const char *p = offers;
	char		name[PMD_TOKEN_MAX + 1];
	char		pname[PMD_TOKEN_MAX + 1];
	char		pval[PMD_TOKEN_MAX + 1];

	*server_wbits = 0;
	if (!ws_pmd_compiled() || offers == NULL)
		return NULL;
	for (;;)
	{
		PmdOffer	o;
		bool		ours;
		bool		toolong;

		p = skip_ows(p);
		if (*p == ',')
		{
			p++;
			continue;
		}
		if (*p == '\0')
			return NULL;
		p = read_word(p, name, false, &toolong);
		if (p == NULL)
			return NULL;		/* malformed header: no compression */
		memset(&o, 0, sizeof(o));
		ours = !toolong && pg_strcasecmp(name, "permessage-deflate") == 0;
		p = skip_ows(p);
		while (*p == ';')
		{
			bool		has_value = false;
			bool		plong;
			bool		vlong = false;

			p = skip_ows(p + 1);
			p = read_word(p, pname, false, &plong);
			if (p == NULL)
				return NULL;
			p = skip_ows(p);
			if (*p == '=')
			{
				p = skip_ows(p + 1);
				p = read_word(p, pval, true, &vlong);
				if (p == NULL)
					return NULL;
				has_value = true;
				p = skip_ows(p);
			}
			if (ours)
				apply_param(&o, pname, has_value ? pval : NULL, plong || vlong);
		}
		if (*p != ',' && *p != '\0')
			return NULL;
		if (ours && !o.bad && !(o.smwb_set && o.smwb < 9))
		{
			*server_wbits = o.smwb_set ? o.smwb : 15;
			if (o.smwb_set)
				return psprintf("permessage-deflate; server_no_context_takeover; "
								"client_no_context_takeover; server_max_window_bits=%d",
								o.smwb);
			return pstrdup("permessage-deflate; server_no_context_takeover; "
						   "client_no_context_takeover");
		}
	}
}

char *
ws_pmd_negotiate(const char *raw, int hlen, int *server_wbits)
{
	static const char hname[] = "Sec-WebSocket-Extensions";
	const size_t nlen = sizeof(hname) - 1;
	const char *p;
	const char *end = raw + hlen;
	char	   *all = NULL;
	size_t		all_len = 0;
	char	   *result;

	*server_wbits = 0;
	if (hlen <= 0 || (p = memchr(raw, '\n', hlen)) == NULL)
		return NULL;
	p++;						/* skip the request line */
	while (p < end)
	{
		const char *eol = memchr(p, '\n', end - p);
		const char *v;
		const char *ve;

		if (!eol)
			break;
		if ((size_t) (eol - p) > nlen && p[nlen] == ':' &&
			pg_strncasecmp(p, hname, nlen) == 0)
		{
			char	   *n;

			v = p + nlen + 1;
			ve = eol;
			if (ve > v && ve[-1] == '\r')
				ve--;
			/* header lines are joined with "," (RFC 9110 section 5.3) */
			n = palloc(all_len + (ve - v) + 2);
			if (all)
			{
				memcpy(n, all, all_len);
				n[all_len++] = ',';
				pfree(all);
			}
			memcpy(n + all_len, v, ve - v);
			all_len += ve - v;
			n[all_len] = '\0';
			all = n;
		}
		p = eol + 1;
	}
	if (all == NULL)
		return NULL;
	/* NUL bytes inside a header end the value early: harmless */
	result = ws_pmd_negotiate_value(all, server_wbits);
	pfree(all);
	return result;
}

/* ----------------------------------------------------------------
 * Inflate / deflate
 * ---------------------------------------------------------------- */

#ifdef HAVE_LIBZ

static z_stream pmd_inflate;
static bool pmd_inflate_ready = false;
static z_stream pmd_deflate[16];	/* by window bits (9..15) */
static bool pmd_deflate_ready[16];

/* output buffer and last input (fan-out cache) */
static uint8 *pmd_out = NULL;
static size_t pmd_out_cap = 0;
static size_t pmd_out_len = 0;
static uint8 *pmd_last_in = NULL;
static size_t pmd_last_len = 0;
static int	pmd_last_wbits = 0;
static bool pmd_last_valid = false;

int
ws_pmd_inflate(const uint8 *in, size_t len, size_t max_out,
			   char **out, size_t *outlen)
{
	static const uint8 tail[4] = {0x00, 0x00, 0xFF, 0xFF};
	size_t		cap = Min(Max(len * 4, (size_t) 1024), max_out + 1);
	char	   *buf;
	bool		tail_fed = false;
	int			code = 0;

	*out = NULL;
	*outlen = 0;
	if (!pmd_inflate_ready)
	{
		memset(&pmd_inflate, 0, sizeof(pmd_inflate));
		if (inflateInit2(&pmd_inflate, -15) != Z_OK)
			return WS_CLOSE_INTERNAL;
		pmd_inflate_ready = true;
	}
	else if (inflateReset(&pmd_inflate) != Z_OK)
		return WS_CLOSE_INTERNAL;

	buf = palloc(cap);
	pmd_inflate.next_in = (Bytef *) in;
	pmd_inflate.avail_in = (uInt) len;	/* len <= max message (< 1 GB) */
	pmd_inflate.next_out = (Bytef *) buf;
	pmd_inflate.avail_out = (uInt) cap;
	for (;;)
	{
		int			ret;

		if (pmd_inflate.avail_in == 0 && !tail_fed)
		{
			pmd_inflate.next_in = (Bytef *) tail;
			pmd_inflate.avail_in = sizeof(tail);
			tail_fed = true;
		}
		if (pmd_inflate.avail_out == 0)
		{
			size_t		used = cap;

			if (cap > max_out)
			{
				code = WS_CLOSE_TOO_BIG;
				break;
			}
			cap = Min(cap * 2, max_out + 1);
			buf = repalloc(buf, cap);
			pmd_inflate.next_out = (Bytef *) buf + used;
			pmd_inflate.avail_out = (uInt) (cap - used);
		}
		ret = inflate(&pmd_inflate, Z_SYNC_FLUSH);
		if (ret == Z_STREAM_END)
		{
			/* a final block: only our tail may follow */
			if (!tail_fed && pmd_inflate.avail_in > 0)
				code = WS_CLOSE_BAD_DATA;
			break;
		}
		if (ret == Z_BUF_ERROR)
		{
			/* no progress possible: done if all input is consumed */
			if (pmd_inflate.avail_in == 0 && tail_fed)
				break;
			if (pmd_inflate.avail_out == 0 || pmd_inflate.avail_in == 0)
				continue;		/* grow the buffer / feed the tail */
			code = WS_CLOSE_BAD_DATA;
			break;
		}
		if (ret != Z_OK)
		{
			code = WS_CLOSE_BAD_DATA;	/* corrupt, or a back reference
										 * into a context we did not keep */
			break;
		}
		if (pmd_inflate.avail_in == 0 && tail_fed && pmd_inflate.avail_out > 0)
			break;				/* everything flushed */
	}
	if (code == 0 && cap - pmd_inflate.avail_out > max_out)
		code = WS_CLOSE_TOO_BIG;
	if (code != 0)
	{
		pfree(buf);
		return code;
	}
	*out = buf;
	*outlen = cap - pmd_inflate.avail_out;
	return 0;
}

bool
ws_pmd_deflate(const uint8 *in, size_t len, int wbits,
			   const uint8 **out, size_t *outlen)
{
	z_stream   *z;
	size_t		need;

	if (wbits < 9 || wbits > 15 || len == 0 || len > (size_t) 0x3FFFFFFF)
		return false;
	if (pmd_last_valid && pmd_last_wbits == wbits && pmd_last_len == len &&
		memcmp(pmd_last_in, in, len) == 0)
	{
		*out = pmd_out;
		*outlen = pmd_out_len;
		return pmd_out_len < len;
	}
	pmd_last_valid = false;
	z = &pmd_deflate[wbits];
	if (!pmd_deflate_ready[wbits])
	{
		memset(z, 0, sizeof(*z));
		if (deflateInit2(z, Z_DEFAULT_COMPRESSION, Z_DEFLATED, -wbits, 8,
						 Z_DEFAULT_STRATEGY) != Z_OK)
			return false;
		pmd_deflate_ready[wbits] = true;
	}
	else if (deflateReset(z) != Z_OK)
		return false;

	/* deflateBound() is for Z_FINISH; a sync flush adds a few bytes */
	need = deflateBound(z, (uLong) len) + 16;
	if (need > pmd_out_cap || (pmd_out_cap > 4 * 1024 * 1024 && need < pmd_out_cap / 4))
	{
		if (pmd_out)
			pfree(pmd_out);
		pmd_out = MemoryContextAlloc(TopMemoryContext, need);
		pmd_out_cap = need;
	}
	z->next_in = (Bytef *) in;
	z->avail_in = (uInt) len;
	z->next_out = pmd_out;
	z->avail_out = (uInt) pmd_out_cap;
	if (deflate(z, Z_SYNC_FLUSH) != Z_OK || z->avail_in != 0 || z->avail_out == 0)
		return false;
	pmd_out_len = pmd_out_cap - z->avail_out;
	/* drop the empty stored block that ends a sync flush */
	if (pmd_out_len < 4 || memcmp(pmd_out + pmd_out_len - 4, "\x00\x00\xff\xff", 4) != 0)
		return false;
	pmd_out_len -= 4;

	if (len <= PMD_CACHE_MAX)
	{
		if (pmd_last_in == NULL)
			pmd_last_in = MemoryContextAlloc(TopMemoryContext, PMD_CACHE_MAX);
		memcpy(pmd_last_in, in, len);
		pmd_last_len = len;
		pmd_last_wbits = wbits;
		pmd_last_valid = true;
	}
	*out = pmd_out;
	*outlen = pmd_out_len;
	return pmd_out_len < len;
}

#else							/* !HAVE_LIBZ */

int
ws_pmd_inflate(const uint8 *in, size_t len, size_t max_out,
			   char **out, size_t *outlen)
{
	*out = NULL;
	*outlen = 0;
	return WS_CLOSE_PROTOCOL;	/* never negotiated */
}

bool
ws_pmd_deflate(const uint8 *in, size_t len, int wbits,
			   const uint8 **out, size_t *outlen)
{
	return false;
}

#endif							/* HAVE_LIBZ */
