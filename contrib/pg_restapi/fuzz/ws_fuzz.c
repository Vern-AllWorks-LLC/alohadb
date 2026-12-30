/*-------------------------------------------------------------------------
 *
 * ws_fuzz.c
 *	  Standalone fuzz harness for the WebSocket frame parser, message
 *	  reassembly, UTF-8 validation, binary broadcast push parser and
 *	  handshake header helpers of pg_restapi (restapi_ws_frame.c), with
 *	  malloc-based stubs for the few server functions they use, so valgrind
 *	  sees every allocation.  See run_ws_fuzz.sh.
 *
 *	  ws_fuzz roundtrip <iterations> [rngseed]
 *		random valid streams (fragmentation, interleaved control frames,
 *		random masks, all length encodings) fed in random pieces, plus one
 *		injected protocol violation: the decoded events must equal what was
 *		encoded, and the violation must be reported with the right close
 *		code.
 *	  ws_fuzz mutate <iterations> [rngseed]
 *		random mutations of valid streams; invariants only (no crash, no
 *		out-of-bounds access, messages within the limit, text is UTF-8).
 *	  ws_fuzz utf8 <iterations> [rngseed]
 *		ws_utf8_valid() against PostgreSQL's pg_utf8_islegal().
 *	  ws_fuzz misc <iterations> [rngseed]
 *		ws_parse_broadcast_push(), ws_header_value(), ws_header_has_token().
 *	  ws_fuzz deflate <iterations> [rngseed]
 *		permessage-deflate (restapi_ws_deflate.c): streams of messages
 *		compressed by zlib with random settings (window, level, strategy,
 *		sync flush or final block), fragmented, mixed with plain messages
 *		and RSV1/RSV2 violations, corrupt data, decompression bombs and
 *		compressed invalid UTF-8, through the reader and ws_pmd_inflate():
 *		messages must come out unchanged, errors with the right close code.
 *	  ws_fuzz deflatemisc <iterations> [rngseed]
 *		ws_pmd_deflate() checked against zlib and ws_pmd_inflate(); the
 *		inflater on mutated streams with random output limits.
 *	  ws_fuzz negotiate <iterations> [rngseed]
 *		Sec-WebSocket-Extensions parsing and offer selection.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/fuzz/ws_fuzz.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "mb/pg_wchar.h"
#include "utils/memutils.h"

#ifdef HAVE_LIBZ
#include <zlib.h>
#endif

#include "restapi_ws_frame.h"
#include "restapi_ws_deflate.h"

/* ---------------------------------------------------------------- *
 * stubs (each allocation is a separate malloc for valgrind)
 * ---------------------------------------------------------------- */
MemoryContext CurrentMemoryContext;
MemoryContext TopMemoryContext;
static long live;

typedef struct
{
	size_t		size;
	size_t		pad;
} Hdr;

static void *
xalloc(size_t size)
{
	Hdr		   *h;

	if (size > MaxAllocSize)
	{
		fprintf(stderr, "allocation of %zu bytes (over MaxAllocSize)\n", size);
		abort();
	}
	h = malloc(sizeof(Hdr) + size);
	if (!h)
		abort();
	h->size = size;
	live++;
	return h + 1;
}

void *
palloc(Size size)
{
	return xalloc(size);
}

void *
MemoryContextAlloc(MemoryContext context, Size size)
{
	return xalloc(size);
}

void
pfree(void *p)
{
	live--;
	free(((Hdr *) p) - 1);
}

void *
repalloc(void *p, Size size)
{
	Hdr		   *h = ((Hdr *) p) - 1;
	void	   *n = xalloc(size);

	memcpy(n, p, Min(h->size, size));
	pfree(p);
	return n;
}

char *
pnstrdup(const char *in, Size len)
{
	char	   *out = xalloc(len + 1);
	size_t		n = strnlen(in, len);

	memcpy(out, in, n);
	out[n] = '\0';
	return out;
}

char *
pstrdup(const char *in)
{
	return pnstrdup(in, strlen(in));
}

char *
psprintf(const char *fmt,...)
{
	va_list		ap;
	int			n;
	char	   *out;

	va_start(ap, fmt);
	n = vsnprintf(NULL, 0, fmt, ap);
	va_end(ap);
	out = xalloc(n + 1);
	va_start(ap, fmt);
	vsnprintf(out, n + 1, fmt, ap);
	va_end(ap);
	return out;
}

void
ExceptionalCondition(const char *conditionName, const char *fileName, int lineNumber)
{
	fprintf(stderr, "assertion failed: %s at %s:%d\n", conditionName, fileName, lineNumber);
	abort();
}

/* ---------------------------------------------------------------- *
 * helpers
 * ---------------------------------------------------------------- */
static uint64 rng_state;

static uint32
rnd(void)
{
	rng_state ^= rng_state << 13;
	rng_state ^= rng_state >> 7;
	rng_state ^= rng_state << 17;
	return (uint32) (rng_state >> 11);
}

static uint32
rndn(uint32 n)
{
	return n ? rnd() % n : 0;
}

typedef struct Buf
{
	uint8	   *d;
	size_t		len;
	size_t		cap;
} Buf;

static void
buf_put(Buf *b, const void *d, size_t n)
{
	if (b->len + n > b->cap)
	{
		b->cap = Max(b->cap * 2, b->len + n + 64);
		b->d = realloc(b->d, b->cap);
	}
	memcpy(b->d + b->len, d, n);
	b->len += n;
}

#define FAIL(...) do { fprintf(stderr, "iteration %ld: ", iter); fprintf(stderr, __VA_ARGS__); fputc('\n', stderr); abort(); } while (0)
static long iter;

/* encode one client frame; how = 0 normal; also options for violations */
typedef struct FrameOpt
{
	bool		unmasked;
	bool		rsv;
	bool		nonminimal;
	int			force_len_form;	/* 0 auto, 1 = 7 bit, 2 = 16 bit, 3 = 64 bit */
} FrameOpt;

static void
put_frame(Buf *b, uint8 op, bool fin, const uint8 *p, size_t n, const FrameOpt *o)
{
	uint8		h[14];
	int			hl = 2;
	uint8		mask[4];
	int			form;

	h[0] = (fin ? 0x80 : 0) | op | (o && o->rsv ? 0x40 : 0);
	form = n < 126 ? 1 : n <= 0xFFFF ? 2 : 3;
	if (o && o->nonminimal)
		form = n < 126 ? 2 : 3;
	if (o && o->force_len_form)
		form = o->force_len_form;
	if (form == 1)
		h[1] = (uint8) n;
	else if (form == 2)
	{
		h[1] = 126;
		h[2] = (uint8) (n >> 8);
		h[3] = (uint8) n;
		hl = 4;
	}
	else
	{
		h[1] = 127;
		for (int i = 0; i < 8; i++)
			h[2 + i] = (uint8) ((uint64) n >> (56 - 8 * i));
		hl = 10;
	}
	if (!(o && o->unmasked))
	{
		h[1] |= 0x80;
		for (int i = 0; i < 4; i++)
			mask[i] = (uint8) rnd();
		memcpy(h + hl, mask, 4);
		hl += 4;
	}
	buf_put(b, h, hl);
	for (size_t i = 0; i < n; i++)
	{
		uint8		c = p[i];

		if (!(o && o->unmasked))
			c ^= mask[i & 3];
		buf_put(b, &c, 1);
	}
}

/* random valid UTF-8 of about n bytes */
static size_t
gen_utf8(uint8 *out, size_t n)
{
	size_t		len = 0;

	while (len + 4 <= n)
	{
		uint32		cp;
		int			k = rndn(10);

		if (k < 5)
			cp = rndn(0x80);
		else if (k < 7)
			cp = 0x80 + rndn(0x800 - 0x80);
		else if (k < 9)
		{
			do
				cp = 0x800 + rndn(0x10000 - 0x800);
			while (cp >= 0xD800 && cp <= 0xDFFF);
		}
		else
			cp = 0x10000 + rndn(0x110000 - 0x10000);
		len += unicode_utf8len(cp);
		unicode_to_utf8(cp, out + len - unicode_utf8len(cp));
	}
	return len;
}

/* reference: PostgreSQL's validator, one character at a time */
static bool
ref_utf8(const uint8 *s, size_t len)
{
	size_t		i = 0;

	while (i < len)
	{
		int			l = pg_utf_mblen(s + i);

		if (l > 4 || i + l > len || !pg_utf8_islegal(s + i, l))
			return false;
		i += l;
	}
	return true;
}

/* expected event */
typedef struct Exp
{
	int			type;			/* WS_EV_MESSAGE, WS_EV_PING, WS_EV_CLOSE,
								 * WS_EV_ERROR */
	uint8		opcode;
	uint8	   *data;
	size_t		len;
	int			code;
} Exp;

/*
 * Feed stream in random pieces the way restapi_ws_read() does: bytes are
 * appended to an input buffer of at most max_message + WS_MAX_HEADER bytes
 * and complete frames consumed.  Each ws_reader_next() call sees an exact
 * size malloc copy (so valgrind catches reads past the end).  Calls cb for
 * every event; stops after an error.  Returns the number of events.
 */
typedef void (*EvCb) (WsEvent *ev, void *arg);
static bool feed_rsv1_ok = false;

static int
feed(const Buf *stream, size_t max_message, EvCb cb, void *arg)
{
	WsReader	r;
	size_t		cap = Max(max_message, 125) + WS_MAX_HEADER;
	uint8	   *in = malloc(cap + 1);
	size_t		in_len = 0;
	size_t		pos = 0;
	int			nev = 0;
	bool		stop = false;

	memset(&r, 0, sizeof(r));
	r.max_message = max_message;
	r.rsv1_ok = feed_rsv1_ok;
	while (!stop && (pos < stream->len || in_len > 0))
	{
		size_t		room = cap - in_len;
		size_t		piece = 1 + rndn(rndn(4) == 0 ? 70000 : 300);	/* not inside Min() */
		size_t		take = Min(stream->len - pos, piece);

		take = Min(take, room);
		memcpy(in + in_len, stream->d + pos, take);
		in_len += take;
		pos += take;

		for (;;)
		{
			WsEvent		ev;
			uint8	   *tmp;
			int			n;

			if (in_len == 0)
				break;
			tmp = malloc(in_len);
			memcpy(tmp, in, in_len);
			n = ws_reader_next(&r, tmp, in_len, &ev);
			if (n > (int) in_len)
				FAIL("consumed %d of %zu bytes", n, in_len);
			if (n == 0)
			{
				free(tmp);
				if (in_len == cap)
					FAIL("buffer full (%zu bytes) without progress", cap);
				break;
			}
			if (n < 0)
			{
				if (ev.type != WS_EV_ERROR || !ws_close_code_valid(ev.close_code))
					FAIL("bad error event");
				if (getenv("WS_FUZZ_DEBUG"))
				{
					fprintf(stderr, "  error at pos %zu/%zu in_len %zu:", pos, stream->len, in_len);
					for (size_t i = 0; i < Min(in_len, 16); i++)
						fprintf(stderr, " %02x", in[i]);
					fprintf(stderr, "\n");
				}
				cb(&ev, arg);
				nev++;
				free(tmp);
				stop = true;
				break;
			}
			if (ev.type == WS_EV_MESSAGE)
			{
				if (ev.len > max_message)
					FAIL("message of %zu bytes above limit %zu", ev.len, max_message);
				if (ev.compressed && !feed_rsv1_ok)
					FAIL("compressed message without permessage-deflate");
				if (ev.opcode == WS_OP_TEXT && !ev.compressed &&
					!ref_utf8((uint8 *) ev.data, ev.len))
					FAIL("invalid UTF-8 text message accepted");
			}
			if (ev.type != WS_EV_NONE)
			{
				cb(&ev, arg);
				nev++;
			}
			free(tmp);
			memmove(in, in + n, in_len - n);
			in_len -= n;
		}
		if (pos >= stream->len && !stop)
		{
			/* incomplete tail: nothing more will come */
			if (in_len > 0)
			{
				WsEvent		ev;
				uint8	   *tmp = malloc(in_len);

				memcpy(tmp, in, in_len);
				if (ws_reader_next(&r, tmp, in_len, &ev) > 0)
					FAIL("progress on a final incomplete frame");
				free(tmp);
			}
			break;
		}
	}
	if (r.buf)
		pfree(r.buf);
	free(in);
	return nev;
}

/* ---------------------------------------------------------------- *
 * roundtrip
 * ---------------------------------------------------------------- */
typedef struct RtState
{
	Exp		   *exp;
	int			nexp;
	int			got;
} RtState;

static void
check_cb(WsEvent *ev, void *arg)
{
	RtState    *s = arg;
	Exp		   *e;

	if (getenv("WS_FUZZ_DEBUG"))
		fprintf(stderr, "  event %d/%zu code %d\n", ev->type, ev->len, ev->close_code);

	if (s->got >= s->nexp)
		FAIL("unexpected extra event type %d (code %d)", ev->type, ev->close_code);
	e = &s->exp[s->got++];
	if ((int) ev->type != e->type)
		FAIL("event %d: type %d, expected %d (code %d/%d)", s->got - 1, ev->type, e->type,
			 ev->close_code, e->code);
	switch (e->type)
	{
		case WS_EV_MESSAGE:
			if (ev->opcode != e->opcode || ev->len != e->len ||
				(e->len && memcmp(ev->data, e->data, e->len) != 0))
				FAIL("event %d: message differs (len %zu vs %zu)", s->got - 1, ev->len, e->len);
			break;
		case WS_EV_PING:
			if (ev->len != e->len || (e->len && memcmp(ev->data, e->data, e->len) != 0))
				FAIL("ping payload differs");
			break;
		case WS_EV_CLOSE:
		case WS_EV_ERROR:
			if (ev->close_code != e->code)
				FAIL("event %d: close code %d, expected %d", s->got - 1, ev->close_code, e->code);
			break;
	}
}

static void
run_roundtrip(long iters)
{
	for (iter = 0; iter < iters; iter++)
	{
		Buf			st = {0};
		Exp			exp[64];
		int			nexp = 0;
		size_t		max_message = 1 + rndn(rndn(3) ? 2000 : 100000);
		int			nmsg = 1 + rndn(6);
		int			violation = rndn(3) == 0 ? 1 + rndn(13) : 0;
		int			vat = rndn(nmsg);
		RtState		s;
		bool		stopped = false;

		memset(exp, 0, sizeof(exp));

		for (int m = 0; m < nmsg && !stopped; m++)
		{
			bool		text = rndn(2);
			size_t		lim = rndn(4) ? 300 : 70000;	/* not inside Min() */
			size_t		len = rndn(Min(max_message + 1, lim));
			uint8	   *msg = malloc(len + 4);
			int			nfrag = 1 + rndn(4);
			size_t		off = 0;
			FrameOpt	o = {0};

			if (text)
				len = gen_utf8(msg, len);
			else
				for (size_t i = 0; i < len; i++)
					msg[i] = (uint8) rnd();

			if (violation && m == vat)
			{
				int			code = WS_CLOSE_PROTOCOL;
				uint8		junk[200];

				memset(junk, 'a', sizeof(junk));
				switch (violation)
				{
					case 1:
						o.unmasked = true;
						put_frame(&st, WS_OP_TEXT, true, (uint8 *) "x", 1, &o);
						break;
					case 2:
						o.rsv = true;
						put_frame(&st, WS_OP_BINARY, true, junk, 3, &o);
						break;
					case 3:
						put_frame(&st, 3 + rndn(5), true, junk, 2, NULL);	/* reserved
																			 * opcode */
						break;
					case 4:
						put_frame(&st, WS_OP_PING, false, junk, 2, NULL);
						break;
					case 5:
						o.force_len_form = 2;
						put_frame(&st, WS_OP_PING, true, junk, 126, &o);
						break;
					case 6:
						put_frame(&st, WS_OP_CONT, true, junk, 2, NULL);
						break;
					case 7:
						put_frame(&st, WS_OP_TEXT, false, junk, 2, NULL);
						put_frame(&st, WS_OP_BINARY, true, junk, 2, NULL);
						break;
					case 8:
						put_frame(&st, WS_OP_TEXT, true, (uint8 *) "\xc3\x28", 2, NULL);
						code = WS_CLOSE_BAD_DATA;
						break;
					case 9:
						{
							size_t		big = max_message + 1;
							uint8	   *bb = calloc(1, big);

							put_frame(&st, WS_OP_BINARY, true, bb, big, NULL);
							free(bb);
							code = WS_CLOSE_TOO_BIG;
						}
						break;
					case 10:
						put_frame(&st, WS_OP_CLOSE, true, junk, 1, NULL);
						break;
					case 11:
						{
							static const int bad[] = {0, 999, 1004, 1005, 1006, 1015, 1016, 2999, 5000, 65535};
							int			c = bad[rndn(lengthof(bad))];
							uint8		p[2] = {(uint8) (c >> 8), (uint8) c};

							put_frame(&st, WS_OP_CLOSE, true, p, 2, NULL);
						}
						break;
					case 12:
						o.nonminimal = true;
						put_frame(&st, WS_OP_BINARY, true, junk, rndn(126), &o);
						break;
					case 13:
						{
							/* fragmented text that only becomes invalid at the end */
							uint8		a[3] = {'o', 'k', 0xE2};
							uint8		b2[1] = {0x28};

							put_frame(&st, WS_OP_TEXT, false, a, 3, NULL);
							put_frame(&st, WS_OP_CONT, true, b2, 1, NULL);
							code = WS_CLOSE_BAD_DATA;
						}
						break;
				}
				/* the size check of a data frame comes before the rest */
				if ((max_message < 2 && (violation == 6 || violation == 7 || violation == 8)) ||
					(max_message < 4 && violation == 13))
					code = WS_CLOSE_TOO_BIG;
				exp[nexp].type = WS_EV_ERROR;
				exp[nexp].code = code;
				nexp++;
				free(msg);
				stopped = true;
				break;
			}

			for (int f = 0; f < nfrag; f++)
			{
				size_t		flen = f == nfrag - 1 ? len - off : rndn(len - off + 1);
				uint8		op = f == 0 ? (text ? WS_OP_TEXT : WS_OP_BINARY) : WS_OP_CONT;

				put_frame(&st, op, f == nfrag - 1, msg + off, flen, NULL);
				off += flen;
				/* control frames between fragments */
				if (f < nfrag - 1 && rndn(2) && nexp < 60)
				{
					uint8		p[125];
					size_t		pl = rndn(126);

					for (size_t i = 0; i < pl; i++)
						p[i] = (uint8) rnd();
					if (rndn(2))
					{
						put_frame(&st, WS_OP_PING, true, p, pl, NULL);
						exp[nexp].type = WS_EV_PING;
						exp[nexp].data = malloc(pl + 1);
						memcpy(exp[nexp].data, p, pl);
						exp[nexp].len = pl;
						nexp++;
					}
					else
						put_frame(&st, WS_OP_PONG, true, p, pl, NULL);
				}
			}
			exp[nexp].type = WS_EV_MESSAGE;
			exp[nexp].opcode = text ? WS_OP_TEXT : WS_OP_BINARY;
			exp[nexp].data = msg;
			exp[nexp].len = len;
			nexp++;
		}
		if (!stopped && rndn(2))
		{
			int			code = rndn(3) == 0 ? 0 : 1000 + rndn(4);
			uint8		p[20] = {(uint8) (code >> 8), (uint8) code, 'b', 'y', 'e'};

			put_frame(&st, WS_OP_CLOSE, true, p, code ? 2 + rndn(4) : 0, NULL);
			exp[nexp].type = WS_EV_CLOSE;
			exp[nexp].code = code ? code : WS_CLOSE_NO_STATUS;
			nexp++;
		}

		/* messages above the limit cannot have been generated (len <= max) */
		if (getenv("WS_FUZZ_DEBUG"))
		{
			fprintf(stderr, "iter %ld max %zu violation %d vat %d nexp %d:", iter, max_message, violation, vat, nexp);
			for (int i = 0; i < nexp; i++)
				fprintf(stderr, " %d/%zu", exp[i].type, exp[i].len);
			fprintf(stderr, "\n");
		}
		s.exp = exp;
		s.nexp = nexp;
		s.got = 0;
		(void) feed(&st, max_message, check_cb, &s);
		if (s.got != s.nexp)
			FAIL("got %d of %d events", s.got, s.nexp);
		for (int i = 0; i < nexp; i++)
			free(exp[i].data);
		free(st.d);
	}
	printf("roundtrip: %ld streams ok\n", iters);
}

/* ---------------------------------------------------------------- *
 * mutate
 * ---------------------------------------------------------------- */
static void
noop_cb(WsEvent *ev, void *arg)
{
	(*(long *) arg)++;
	if (ev->type == WS_EV_MESSAGE && ev->compressed)
	{
		char	   *plain;
		size_t		plen;

		if (ws_pmd_inflate((uint8 *) ev->data, ev->len, 70000, &plain, &plen) == 0)
		{
			if (plen > 70000)
				FAIL("inflated above the limit");
			pfree(plain);
		}
	}
}

static void
run_mutate(long iters)
{
	long		events = 0;

	for (iter = 0; iter < iters; iter++)
	{
		Buf			st = {0};
		size_t		max_message = 1 + rndn(rndn(2) ? 500 : 70000);
		int			n = 1 + rndn(8);

		for (int i = 0; i < n; i++)
		{
			uint8		p[600];
			size_t		l = rndn(sizeof(p));
			static const uint8 ops[] = {0, 1, 2, 8, 9, 10};
			uint8		op = ops[rndn(lengthof(ops))];

			if (rndn(2))
				l = gen_utf8(p, l);
			else
				for (size_t k = 0; k < l; k++)
					p[k] = (uint8) rnd();
			put_frame(&st, op, rndn(4) != 0, p, op >= 8 ? Min(l, 125) : l, NULL);
		}
		/* mutations */
		for (int k = rndn(6); k > 0 && st.len > 0; k--)
		{
			size_t		at = rndn(st.len);

			switch (rndn(5))
			{
				case 0:
					st.d[at] ^= (uint8) (1 << rndn(8));
					break;
				case 1:
					st.d[at] = (uint8) rnd();
					break;
				case 2:
					st.len = at;	/* truncate */
					break;
				case 3:
					/* huge length field */
					if (at + 10 <= st.len)
					{
						st.d[at] = 0x82;
						st.d[at + 1] = 0xFF;
						for (int b = 2; b < 10; b++)
							st.d[at + b] = (uint8) rnd();
					}
					break;
				case 4:
					{
						uint8		c = (uint8) rnd();

						if (st.len < st.cap)
						{
							memmove(st.d + at + 1, st.d + at, st.len - at);
							st.d[at] = c;
							st.len++;
						}
					}
					break;
			}
		}
		feed_rsv1_ok = rndn(2);
		(void) feed(&st, max_message, noop_cb, &events);
		feed_rsv1_ok = false;
		free(st.d);
	}
	printf("mutate: %ld streams, %ld events ok\n", iters, events);
}

/* ---------------------------------------------------------------- *
 * utf8
 * ---------------------------------------------------------------- */
static void
run_utf8(long iters)
{
	long		valid = 0;

	for (iter = 0; iter < iters; iter++)
	{
		uint8		b[64];
		size_t		l = rndn(sizeof(b));
		uint8	   *h;
		bool		a,
					r;

		if (rndn(2))
		{
			l = gen_utf8(b, l);
			for (int k = rndn(3); k > 0 && l > 0; k--)
				b[rndn(l)] = (uint8) rnd();
		}
		else
			for (size_t i = 0; i < l; i++)
				b[i] = (uint8) (rndn(2) ? 0x80 | rnd() : rnd());
		h = malloc(l ? l : 1);
		memcpy(h, b, l);
		a = ws_utf8_valid(h, l);
		r = ref_utf8(h, l);
		if (a != r)
		{
			fprintf(stderr, "UTF-8 mismatch (ours %d, reference %d):", a, r);
			for (size_t i = 0; i < l; i++)
				fprintf(stderr, " %02x", b[i]);
			fputc('\n', stderr);
			abort();
		}
		valid += a;
		free(h);
	}
	printf("utf8: %ld strings agree (%ld valid)\n", iters, valid);
}

/* ---------------------------------------------------------------- *
 * misc parsers
 * ---------------------------------------------------------------- */
static void
run_misc(long iters)
{
	static const char *names[] = {"Upgrade", "Connection", "Sec-WebSocket-Key", "Sec-WebSocket-Version", "X"};
	long		pushes = 0;

	for (iter = 0; iter < iters; iter++)
	{
		size_t		l = rndn(400);
		uint8	   *b = malloc(l ? l : 1);
		WsBroadcastPush p;

		/* broadcast push: half structured */
		bool		structured = l >= 7 && rndn(2);

		for (size_t i = 0; i < l; i++)
			b[i] = (uint8) (structured || rndn(3) ? 'a' + rndn(26) : rnd());
		if (structured)
		{
			b[0] = 0x03;
			for (int i = 1; i < 6; i++)
				b[i] = (uint8) rndn(rndn(2) ? 20 : 256);
			b[6] = (uint8) rndn(3);
		}
		if (ws_parse_broadcast_push(b, l, &p))
		{
			const uint8 *end = b + l;

			if ((const uint8 *) p.topic + p.topic_len > end ||
				(const uint8 *) p.meta + p.meta_len > end ||
				p.payload + p.payload_len != end || p.encoding > 1)
				FAIL("push fields out of bounds");
			pushes++;
		}
		free(b);

		/* header helpers on random header blocks */
		{
			Buf			h = {0};
			int			nh = rndn(6);
			char	   *hb;
			char	   *v;

			buf_put(&h, "GET / HTTP/1.1\r\n", 16);
			for (int i = 0; i < nh; i++)
			{
				const char *n = names[rndn(lengthof(names))];
				char		val[40];
				int			vl = rndn(sizeof(val));

				for (int k = 0; k < vl; k++)
					val[k] = (char) (rndn(4) ? " ,\tupgradewbsocket"[rndn(18)] : rnd());
				buf_put(&h, n, strlen(n));
				buf_put(&h, ":", 1);
				buf_put(&h, val, vl);
				buf_put(&h, rndn(8) ? "\r\n" : "\n", rndn(8) ? 2 : 1);
			}
			buf_put(&h, "\r\n", 2);
			hb = malloc(h.len);
			memcpy(hb, h.d, h.len);
			for (int i = 0; i < (int) lengthof(names); i++)
			{
				v = ws_header_value(hb, (int) (rndn(4) ? h.len : rndn(h.len + 1)), names[i]);
				if (v)
				{
					(void) ws_header_has_token(v, "upgrade");
					(void) ws_header_has_token(v, "websocket");
					pfree(v);
				}
			}
			free(hb);
			free(h.d);
		}
	}
	if (live != 0)
		FAIL("%ld allocations leaked", live);
	printf("misc: %ld inputs ok (%ld valid pushes)\n", iters, pushes);
}

/* ---------------------------------------------------------------- *
 * permessage-deflate (restapi_ws_deflate.c)
 * ---------------------------------------------------------------- */
#ifdef HAVE_LIBZ

/* reference compressor: zlib with random parameters, as a client might */
static void
ref_deflate(const uint8 *in, size_t len, Buf *out, int wbits, int level,
			bool final_block)
{
	z_stream	z;
	uint8		chunk[4096];
	int			ret;

	memset(&z, 0, sizeof(z));
	if (deflateInit2(&z, level, Z_DEFLATED, -wbits, 1 + rndn(9),
					 rndn(4) ? Z_DEFAULT_STRATEGY : (int) rndn(5)) != Z_OK)
		abort();
	z.next_in = (Bytef *) in;
	z.avail_in = (uInt) len;
	do
	{
		z.next_out = chunk;
		z.avail_out = sizeof(chunk);
		ret = deflate(&z, final_block ? Z_FINISH : Z_SYNC_FLUSH);
		if (ret == Z_STREAM_ERROR)
			abort();
		buf_put(out, chunk, sizeof(chunk) - z.avail_out);
	} while (z.avail_out == 0 || (final_block && ret != Z_STREAM_END));
	deflateEnd(&z);
	/* sync flush: drop the 00 00 FF FF tail (section 7.2.1) */
	if (!final_block)
	{
		if (out->len < 4 || memcmp(out->d + out->len - 4, "\x00\x00\xff\xff", 4) != 0)
			FAIL("zlib sync flush without the empty stored block");
		out->len -= 4;
	}
}

/* reference decompressor for our own output */
static Buf
ref_inflate(const uint8 *in, size_t len)
{
	z_stream	z;
	Buf			out = {0};
	uint8		chunk[4096];
	Buf			src = {0};
	int			ret;

	buf_put(&src, in, len);
	buf_put(&src, "\x00\x00\xff\xff", 4);
	memset(&z, 0, sizeof(z));
	if (inflateInit2(&z, -15) != Z_OK)
		abort();
	z.next_in = src.d;
	z.avail_in = (uInt) src.len;
	do
	{
		z.next_out = chunk;
		z.avail_out = sizeof(chunk);
		ret = inflate(&z, Z_SYNC_FLUSH);
		if (ret != Z_OK && ret != Z_STREAM_END && ret != Z_BUF_ERROR)
			FAIL("reference inflate of our output failed (%d)", ret);
		buf_put(&out, chunk, sizeof(chunk) - z.avail_out);
	} while (z.avail_out == 0);
	inflateEnd(&z);
	free(src.d);
	return out;
}

typedef struct PmdState
{
	Exp		   *exp;
	int			nexp;
	int			got;
	size_t		max_message;
} PmdState;

static void
pmd_cb(WsEvent *ev, void *arg)
{
	PmdState   *s = arg;
	Exp		   *e;
	char	   *plain = NULL;
	size_t		plen = 0;
	int			code = 0;

	if (s->got >= s->nexp)
		FAIL("unexpected extra event type %d (code %d)", ev->type, ev->close_code);
	e = &s->exp[s->got++];
	if (ev->type == WS_EV_MESSAGE && ev->compressed)
	{
		code = ws_pmd_inflate((uint8 *) ev->data, ev->len, s->max_message, &plain, &plen);
		if (code == 0 && ev->opcode == WS_OP_TEXT && !ws_utf8_valid((uint8 *) plain, plen))
			code = WS_CLOSE_BAD_DATA;
		if (code != 0)
		{
			if (e->type != WS_EV_ERROR || e->code != code)
				FAIL("event %d: inflate failed with %d, expected type %d code %d",
					 s->got - 1, code, e->type, e->code);
			if (plain)
				pfree(plain);
			return;
		}
		if (plen > s->max_message)
			FAIL("inflated %zu bytes above limit %zu", plen, s->max_message);
	}
	else
	{
		plain = ev->data;
		plen = ev->len;
	}
	if ((int) ev->type != e->type)
		FAIL("event %d: type %d, expected %d (code %d/%d)", s->got - 1, ev->type, e->type,
			 ev->close_code, e->code);
	if (e->type == WS_EV_MESSAGE &&
		(ev->opcode != e->opcode || plen != e->len || (e->len && memcmp(plain, e->data, e->len) != 0)))
		FAIL("event %d: message differs after inflate (len %zu vs %zu)", s->got - 1, plen, e->len);
	if ((e->type == WS_EV_ERROR || e->type == WS_EV_CLOSE) && ev->close_code != e->code)
		FAIL("event %d: close code %d, expected %d", s->got - 1, ev->close_code, e->code);
	if (ev->compressed && plain)
		pfree(plain);
}

/*
 * Streams of compressed (by zlib with random settings) and plain messages,
 * fragmented, with interleaved control frames and one possible violation:
 * every message must come out of reader + ws_pmd_inflate() unchanged.
 */
static void
run_deflate_roundtrip(long iters)
{
	long		compressed = 0;

	for (iter = 0; iter < iters; iter++)
	{
		Buf			st = {0};
		Exp			exp[64];
		int			nexp = 0;
		size_t		max_message = 64 + rndn(rndn(3) ? 4000 : 200000);
		int			nmsg = 1 + rndn(5);
		int			violation = rndn(4) == 0 ? 1 + rndn(6) : 0;
		int			vat = rndn(nmsg);
		bool		stopped = false;
		PmdState	s;

		memset(exp, 0, sizeof(exp));
		for (int m = 0; m < nmsg && !stopped; m++)
		{
			bool		text = rndn(2);
			bool		comp = rndn(4) != 0;
			/* compressible or random content, sometimes larger than the limit */
			size_t		len = rndn(rndn(5) ? 2000 : 300000);
			uint8	   *msg = malloc(len + 4);
			Buf			body = {0};
			int			nfrag = 1 + rndn(4);
			size_t		off = 0;

			if (text)
				len = rndn(2) ? gen_utf8(msg, len) : (memset(msg, 'a' + rndn(26), len), len);
			else if (rndn(2))
				for (size_t i = 0; i < len; i++)
					msg[i] = (uint8) rnd();
			else
				for (size_t i = 0; i < len; i++)
					msg[i] = (uint8) (i % (1 + rndn(7)));

			if (violation && m == vat)
			{
				uint8		junk[8] = {1, 2, 3, 4, 5, 6, 7, 8};
				FrameOpt	o = {0};
				int			code = WS_CLOSE_PROTOCOL;
				int			type = WS_EV_ERROR;

				switch (violation)
				{
					case 1:		/* RSV1 on a continuation */
						put_frame(&st, WS_OP_BINARY, false, junk, 2, NULL);
						o.rsv = true;
						put_frame(&st, WS_OP_CONT, true, junk, 2, &o);
						break;
					case 2:		/* RSV1 on a control frame */
						o.rsv = true;
						put_frame(&st, WS_OP_PING, true, junk, 2, &o);
						break;
					case 3:		/* garbage "compressed" data */
						o.rsv = true;
						{
							uint8		g[64];

							for (size_t i = 0; i < sizeof(g); i++)
								g[i] = (uint8) rnd();
							g[0] = 0xFF;	/* BTYPE 11: reserved */
							put_frame(&st, WS_OP_BINARY, true, g, sizeof(g), &o);
						}
						code = WS_CLOSE_BAD_DATA;
						type = WS_EV_MESSAGE;	/* reader: ok; inflate: error */
						break;
					case 4:		/* decompression bomb */
						{
							size_t		blen = max_message + 1 + rndn(1000000);
							uint8	   *bb = calloc(1, blen);

							ref_deflate(bb, blen, &body, 15, 9, false);
							free(bb);
							o.rsv = true;
							if (body.len > max_message)
								code = WS_CLOSE_TOO_BIG;	/* compressed size */
							else
							{
								code = WS_CLOSE_TOO_BIG;
								type = WS_EV_MESSAGE;
							}
							put_frame(&st, WS_OP_BINARY, true, body.d, body.len, &o);
						}
						break;
					case 5:		/* compressed invalid UTF-8 */
						ref_deflate((uint8 *) "ok\xc3\x28", 4, &body, 15, 6, false);
						o.rsv = true;
						put_frame(&st, WS_OP_TEXT, true, body.d, body.len, &o);
						code = WS_CLOSE_BAD_DATA;
						type = WS_EV_MESSAGE;
						break;
					case 6:		/* RSV2 */
						st.len = st.len;	/* keep */
						{
							uint8		h[6] = {0x80 | 0x20 | WS_OP_TEXT, 0x80, 0, 0, 0, 0};

							buf_put(&st, h, 6);
						}
						break;
				}
				if (type == WS_EV_MESSAGE)
				{
					/* reader delivers the message, the inflate step fails */
					exp[nexp].type = WS_EV_ERROR;
					exp[nexp].code = code;
				}
				else
				{
					exp[nexp].type = WS_EV_ERROR;
					exp[nexp].code = code;
				}
				nexp++;
				free(body.d);
				free(msg);
				stopped = true;
				break;
			}

			if (comp)
			{
				ref_deflate(msg, len, &body, 9 + rndn(7), rndn(10), rndn(8) == 0);
				compressed++;
			}
			else
				buf_put(&body, msg, len);
			if (body.len > max_message || (!comp && len > max_message))
			{
				/* too big already on the wire: the reader stops with 1009 */
				exp[nexp].type = WS_EV_ERROR;
				exp[nexp].code = WS_CLOSE_TOO_BIG;
				nexp++;
				nfrag = 1;
				stopped = true;
			}
			for (int f = 0; f < nfrag; f++)
			{
				size_t		flen = f == nfrag - 1 ? body.len - off : rndn(body.len - off + 1);
				uint8		op = f == 0 ? (text ? WS_OP_TEXT : WS_OP_BINARY) : WS_OP_CONT;
				FrameOpt	o = {0};

				o.rsv = comp && f == 0;
				put_frame(&st, op, f == nfrag - 1, body.d + off, flen, &o);
				off += flen;
				if (f < nfrag - 1 && rndn(2) && nexp < 60)
				{
					put_frame(&st, WS_OP_PONG, true, (uint8 *) "pp", 2, NULL);
				}
			}
			free(body.d);
			if (stopped)
			{
				free(msg);
				break;
			}
			exp[nexp].type = WS_EV_MESSAGE;
			if (comp && len > max_message)
			{
				/* fits compressed, too big inflated */
				exp[nexp].type = WS_EV_ERROR;
				exp[nexp].code = WS_CLOSE_TOO_BIG;
				nexp++;
				free(msg);
				stopped = true;
				break;
			}
			exp[nexp].opcode = text ? WS_OP_TEXT : WS_OP_BINARY;
			exp[nexp].data = msg;
			exp[nexp].len = len;
			nexp++;
		}
		s.exp = exp;
		s.nexp = nexp;
		s.got = 0;
		s.max_message = max_message;
		feed_rsv1_ok = true;
		(void) feed(&st, max_message, pmd_cb, &s);
		feed_rsv1_ok = false;
		if (s.got != s.nexp)
			FAIL("got %d of %d events", s.got, s.nexp);
		for (int i = 0; i < nexp; i++)
			free(exp[i].data);
		free(st.d);
	}
	printf("deflate roundtrip: %ld streams (%ld compressed messages) ok\n", iters, compressed);
}

/*
 * ws_pmd_deflate() output must be what zlib (and our inflate) decode to the
 * input; ws_pmd_inflate() on random and mutated data must stay in bounds.
 */
static void
run_deflate_misc(long iters)
{
	long		smaller = 0;

	for (iter = 0; iter < iters; iter++)
	{
		size_t		len = 1 + rndn(rndn(4) ? 3000 : 400000);
		uint8	   *msg = malloc(len);
		const uint8 *z;
		size_t		zlen;
		int			wbits = 9 + rndn(7);
		size_t		max_out = 1 + rndn(rndn(2) ? 5000 : 500000);

		if (rndn(2))
			for (size_t i = 0; i < len; i++)
				msg[i] = (uint8) rnd();
		else
			for (size_t i = 0; i < len; i++)
				msg[i] = (uint8) ("abcab"[i % 5] + (rndn(50) == 0));
		for (int twice = 0; twice < 1 + (int) rndn(2); twice++)		/* cache hit */
		{
			if (ws_pmd_deflate(msg, len, wbits, &z, &zlen))
			{
				Buf			back = ref_inflate(z, zlen);
				char	   *plain;
				size_t		plen;
				int			code;

				if (zlen >= len)
					FAIL("compressed output not smaller");
				if (back.len != len || memcmp(back.d, msg, len) != 0)
					FAIL("zlib decodes our output differently");
				free(back.d);
				code = ws_pmd_inflate(z, zlen, max_out, &plain, &plen);
				if (len > max_out ? code != WS_CLOSE_TOO_BIG :
					(code != 0 || plen != len || memcmp(plain, msg, len) != 0))
					FAIL("our inflate of our deflate: code %d len %zu/%zu max %zu", code, plen, len, max_out);
				if (code == 0)
					pfree(plain);
				smaller++;
			}
		}
		/* mutated compressed data */
		{
			Buf			body = {0};
			char	   *plain;
			size_t		plen;
			int			code;

			ref_deflate(msg, len, &body, 15, rndn(10), rndn(4) == 0);
			for (int k = 1 + rndn(4); k > 0 && body.len > 0; k--)
			{
				size_t		at = rndn(body.len);

				switch (rndn(3))
				{
					case 0:
						body.d[at] ^= (uint8) (1 << rndn(8));
						break;
					case 1:
						body.d[at] = (uint8) rnd();
						break;
					case 2:
						body.len = at;
						break;
				}
			}
			code = ws_pmd_inflate(body.d, body.len, max_out, &plain, &plen);
			if (code == 0)
			{
				if (plen > max_out)
					FAIL("inflated %zu above %zu", plen, max_out);
				pfree(plain);
			}
			else if (code != WS_CLOSE_TOO_BIG && code != WS_CLOSE_BAD_DATA)
				FAIL("unexpected inflate result %d", code);
			free(body.d);
		}
		free(msg);
	}
	printf("deflate misc: %ld inputs ok (%ld compressed)\n", iters, smaller);
}

#endif							/* HAVE_LIBZ */

/* Sec-WebSocket-Extensions parsing and offer selection */
static void
run_negotiate(long iters)
{
	static const char *pieces[] = {
		"permessage-deflate", "PerMessage-Deflate", "x-webkit-deflate-frame", "foo",
		"server_no_context_takeover", "client_no_context_takeover",
		"server_max_window_bits", "client_max_window_bits", "=", "=8", "=9", "=10",
		"=15", "=16", "=07", "=\"12\"", "=\"1\\2\"", "=\"", ";", ";", ";", ",", ",",
		" ", "\t", "\"", "=x", "=", "\\", "\x01", "\xc3\xa9",
	};
	long		accepted = 0;
	int			wb;
	char	   *r;

	/* known answers */
	r = ws_pmd_negotiate_value("permessage-deflate; client_max_window_bits", &wb);
	if (ws_pmd_compiled() &&
		(r == NULL || strcmp(r, "permessage-deflate; server_no_context_takeover; client_no_context_takeover") != 0 || wb != 15))
		FAIL("basic offer: %s", r ? r : "(null)");
	if (r)
		pfree(r);
	r = ws_pmd_negotiate_value("permessage-deflate; server_max_window_bits=8, permessage-deflate; server_max_window_bits=\"11\"", &wb);
	if (ws_pmd_compiled() && (r == NULL || strstr(r, "server_max_window_bits=11") == NULL || wb != 11))
		FAIL("window offer: %s", r ? r : "(null)");
	if (r)
		pfree(r);
	r = ws_pmd_negotiate_value("permessage-deflate; server_no_context_takeover=1", &wb);
	if (r)
		FAIL("value on a flag parameter accepted");
	r = ws_pmd_negotiate_value("permessage-deflate; client_max_window_bits; client_max_window_bits", &wb);
	if (r)
		FAIL("duplicate parameter accepted");

	for (iter = 0; iter < iters; iter++)
	{
		Buf			h = {0};
		int			n = rndn(12);
		char	   *v;

		for (int i = 0; i < n; i++)
		{
			const char *p = pieces[rndn(lengthof(pieces))];

			buf_put(&h, p, strlen(p));
		}
		if (rndn(4) == 0)
			for (int i = rndn(80); i > 0; i--)
			{
				char		c = (char) (1 + rndn(255));

				buf_put(&h, &c, 1);
			}
		buf_put(&h, "", 1);
		v = malloc(h.len);
		memcpy(v, h.d, h.len);
		r = ws_pmd_negotiate_value(v, &wb);
		if (r)
		{
			static const char pfx[] = "permessage-deflate; server_no_context_takeover; client_no_context_takeover";

			if (strncmp(r, pfx, sizeof(pfx) - 1) != 0 ||
				wb < 9 || wb > 15)
				FAIL("bad negotiation result \"%s\" (%d) for \"%s\"", r, wb, v);
			accepted++;
			pfree(r);
		}
		/* the same as a raw header block, possibly split over two lines */
		{
			Buf			raw = {0};
			size_t		cut = rndn(h.len);

			buf_put(&raw, "GET / HTTP/1.1\r\nSec-WebSocket-Extensions: ", 42);
			buf_put(&raw, h.d, cut);
			if (rndn(2))
				buf_put(&raw, "\r\nsec-websocket-extensions:", 27);
			buf_put(&raw, h.d + cut, h.len - 1 - cut);
			buf_put(&raw, "\r\n\r\n", 4);
			r = ws_pmd_negotiate((char *) raw.d, (int) (rndn(4) ? raw.len : rndn(raw.len + 1)), &wb);
			if (r)
				pfree(r);
			free(raw.d);
		}
		free(v);
		free(h.d);
	}
	if (live != 0)
		FAIL("%ld allocations leaked", live);
	printf("negotiate: %ld headers ok (%ld accepted)\n", iters, accepted);
}

int
main(int argc, char **argv)
{
	long		n;

	if (argc < 3)
	{
		fprintf(stderr, "usage: %s roundtrip|mutate|utf8|misc|deflate|deflatemisc|negotiate <iterations> [seed]\n", argv[0]);
		return 2;
	}
	n = atol(argv[2]);
	rng_state = argc > 3 ? strtoull(argv[3], NULL, 10) * 2654435761u + 1 : 88172645463325252ull;
	if (strcmp(argv[1], "roundtrip") == 0)
		run_roundtrip(n);
	else if (strcmp(argv[1], "mutate") == 0)
		run_mutate(n);
	else if (strcmp(argv[1], "utf8") == 0)
		run_utf8(n);
	else if (strcmp(argv[1], "misc") == 0)
		run_misc(n);
	else if (strcmp(argv[1], "negotiate") == 0)
		run_negotiate(n);
#ifdef HAVE_LIBZ
	else if (strcmp(argv[1], "deflate") == 0)
		run_deflate_roundtrip(n);
	else if (strcmp(argv[1], "deflatemisc") == 0)
		run_deflate_misc(n);
#endif
	else
		return 2;
	return 0;
}
