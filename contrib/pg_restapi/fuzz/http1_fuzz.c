/*-------------------------------------------------------------------------
 *
 * http1_fuzz.c
 *	  Fuzz harness for the HTTP/1.1 request parser and framing of
 *	  pg_restapi (restapi_http.c, built with -DRESTAPI_HTTP1_FUZZ so that
 *	  only the parsers are compiled): http_parse_request,
 *	  http_header_value, restapi_req_header, and restapi_request_complete
 *	  (header search, Content-Length, chunked bodies, limits).
 *
 *	  Each input is checked twice: delivered at once, and delivered in
 *	  random pieces the way the event loop sees a slow client (the header
 *	  search and the chunked-body scan resume where they stopped).  Both
 *	  must frame the request identically, and a complete request must
 *	  parse with the decoded body length.  Every buffer is malloc'd at its
 *	  exact size, so valgrind reports any read past the data.  See
 *	  run_http1_fuzz.sh.
 *
 *	  http1_fuzz fuzz <iterations> [rngseed]
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/fuzz/http1_fuzz.c
 *
 *-------------------------------------------------------------------------
 */
#include "../restapi_http.c"

#include <stdarg.h>

/* ---------------------------------------------------------------- *
 * arena allocator standing in for palloc
 * ---------------------------------------------------------------- */

typedef struct Blk
{
	struct Blk *next;
	size_t		size;
	char		data[FLEXIBLE_ARRAY_MEMBER];
} Blk;

static Blk *arena;
static long nalloc;

static void *
arena_alloc(size_t size, bool zero)
{
	Blk		   *b = malloc(offsetof(Blk, data) + size);

	if (!b)
		abort();
	b->next = arena;
	b->size = size;
	arena = b;
	nalloc++;
	if (zero)
		memset(b->data, 0, size);
	return b->data;
}

static void
arena_reset(void)
{
	while (arena)
	{
		Blk		   *n = arena->next;

		free(arena);
		arena = n;
	}
}

void *
palloc(Size size)
{
	return arena_alloc(size, false);
}

void *
palloc0(Size size)
{
	return arena_alloc(size, true);
}

void
pfree(void *pointer)
{
	/* freed with the arena */
}

void *
repalloc(void *pointer, Size size)
{
	Blk		   *old = (Blk *) ((char *) pointer - offsetof(Blk, data));
	void	   *n = arena_alloc(size, false);

	memcpy(n, pointer, Min(old->size, size));
	return n;
}

char *
pstrdup(const char *in)
{
	size_t		n = strlen(in);
	char	   *r = palloc(n + 1);

	memcpy(r, in, n + 1);
	return r;
}

char *
pnstrdup(const char *in, Size len)
{
	size_t		n = strnlen(in, len);
	char	   *r = palloc(n + 1);

	memcpy(r, in, n);
	r[n] = '\0';
	return r;
}

char *
psprintf(const char *fmt,...)
{
	va_list		ap;
	int			n;
	char	   *r;

	va_start(ap, fmt);
	n = vsnprintf(NULL, 0, fmt, ap);
	va_end(ap);
	r = palloc(n + 1);
	va_start(ap, fmt);
	vsnprintf(r, n + 1, fmt, ap);
	va_end(ap);
	return r;
}

void
initStringInfo(StringInfo str)
{
	str->maxlen = 64;
	str->data = palloc(str->maxlen);
	str->len = 0;
	str->cursor = 0;
	str->data[0] = '\0';
}

void
resetStringInfo(StringInfo str)
{
	str->len = 0;
	str->data[0] = '\0';
}

void
enlargeStringInfo(StringInfo str, int needed)
{
	int			newlen = str->maxlen;

	needed += str->len + 1;
	if (needed <= str->maxlen)
		return;
	while (needed > newlen)
		newlen *= 2;
	str->data = repalloc(str->data, newlen);
	str->maxlen = newlen;
}

void
appendBinaryStringInfo(StringInfo str, const void *data, int datalen)
{
	enlargeStringInfo(str, datalen);
	memcpy(str->data + str->len, data, datalen);
	str->len += datalen;
	str->data[str->len] = '\0';
}

void
appendStringInfoString(StringInfo str, const char *s)
{
	appendBinaryStringInfo(str, s, strlen(s));
}

void
appendStringInfoChar(StringInfo str, char ch)
{
	appendBinaryStringInfo(str, &ch, 1);
}

void
appendStringInfo(StringInfo str, const char *fmt,...)
{
	va_list		ap;
	int			n;

	va_start(ap, fmt);
	n = vsnprintf(NULL, 0, fmt, ap);
	va_end(ap);
	enlargeStringInfo(str, n);
	va_start(ap, fmt);
	vsnprintf(str->data + str->len, n + 1, fmt, ap);
	va_end(ap);
	str->len += n;
}

/* Assert() support (the headers are configured with assertions) */
void
ExceptionalCondition(const char *conditionName, const char *fileName, int lineNumber)
{
	fprintf(stderr, "assertion failed: %s (%s:%d)\n", conditionName, fileName, lineNumber);
	abort();
}

/* ---------------------------------------------------------------- *
 * the rest of pg_restapi, as far as the parsers need it
 * ---------------------------------------------------------------- */

int			restapi_max_body_size = 64;	/* kB: limits are reachable */

int
restapi_storage_body_limit(void)
{
	return 128 * 1024;
}

void
restapi_conn_send_small(RestApiConn *conn, const char *data, int len)
{
	(void) conn;
	(void) data;
	(void) len;
}

#define CHECK(cond) do { if (!(cond)) { fprintf(stderr, "invariant failed: %s (line %d)\n", #cond, __LINE__); abort(); } } while (0)

/* ---------------------------------------------------------------- *
 * one input
 * ---------------------------------------------------------------- */

static uint64 rng_state;

static uint32
rnd(void)
{
	rng_state ^= rng_state << 13;
	rng_state ^= rng_state >> 7;
	rng_state ^= rng_state << 17;
	return (uint32) rng_state;
}

typedef struct Framed
{
	bool		complete;
	int			error_status;
	int			request_len;
	int			consumed;		/* bytes delivered when it completed */
} Framed;

static void
conn_reset(RestApiConn *c)
{
	memset(c, 0, sizeof(*c));
	c->fd = PGINVALID_SOCKET;
	c->state = RESTAPI_CONN_READING;
	c->body_limit = RESTAPI_MAX_BODY_BYTES();
}

/*
 * Deliver data[0..len) in pieces (piece == 0: all at once) and run the
 * framing after each, as restapi_conn_dispatch does.
 */
static Framed
frame(const char *data, int len, int piece)
{
	RestApiConn c;
	Framed		f = {0};
	int			have = 0;

	conn_reset(&c);
	c.read_buf = malloc(len + 1);
	c.read_buf[0] = '\0';
	while (have < len)
	{
		int			step = piece ? 1 + (int) (rnd() % piece) : len;
		int			n = Min(len - have, step);	/* Min() evaluates twice */

		memcpy(c.read_buf + have, data + have, n);
		have += n;
		c.read_len = have;
		c.read_buf[have] = '\0';
		if (restapi_request_complete(&c))
		{
			f.complete = true;
			break;
		}
	}
	f.error_status = c.error_status;
	f.request_len = c.request_len;
	f.consumed = have;
	if (f.complete && f.error_status == 0)
	{
		CHECK(c.header_len > 0 && c.request_len >= c.header_len && c.request_len <= have);
		if (c.chunked)
			CHECK(c.chunk_pos <= c.request_len - c.header_len);
	}
	free(c.read_buf);
	return f;
}

static long n_complete,
			n_errors,
			n_parsed;

static void
run(const char *data, int len)
{
	Framed		all = frame(data, len, 0);
	Framed		inc = frame(data, len, 1 + rnd() % 64);
	Framed		tiny = frame(data, len, 1);

	/* piecewise delivery frames like delivery at once, given the same bytes */
	if (inc.complete)
	{
		Framed		pre = frame(data, inc.consumed, 0);

		CHECK(pre.complete && pre.error_status == inc.error_status);
		if (inc.error_status == 0)
			CHECK(pre.request_len == inc.request_len);
	}
	if (tiny.complete && tiny.error_status == 0)
		CHECK(inc.complete && inc.error_status == 0 && inc.request_len == tiny.request_len);
	if (all.complete && all.error_status == 0)
		CHECK(tiny.complete);

	if (all.complete && all.error_status == 0)
	{
		/* the request exactly as the worker would parse it */
		char	   *buf = malloc(all.request_len + 1);
		RestApiRequest *req = malloc(sizeof(RestApiRequest));

		memcpy(buf, data, all.request_len);
		buf[all.request_len] = '\0';
		n_complete++;
		if (http_parse_request(buf, all.request_len, req))
		{
			char	   *v;

			n_parsed++;
			CHECK(req->body_len >= 0 && req->body_len <= RESTAPI_MAX_MAX_BODY_KB * 1024);
			CHECK(req->body_len == 0 || req->body != NULL);
			if (req->body)
				CHECK(req->body[req->body_len] == '\0');
			CHECK(strlen(req->method) > 0 && strlen(req->path) > 0);
			CHECK(memchr(req->authorization, '\0', sizeof(req->authorization)) != NULL);
			v = http_header_value(req, "content-length");
			if (v)
				CHECK(strlen(v) < (size_t) all.request_len);
			v = restapi_req_header(req, "x-test");
			(void) v;
			(void) http_header_value(req, "");
		}
		free(req);
		free(buf);
	}
	else if (all.complete)
		n_errors++;
}

/* ---------------------------------------------------------------- *
 * inputs
 * ---------------------------------------------------------------- */

static const char *const seeds[] = {
	"GET /rest/v1/items?select=id HTTP/1.1\r\nHost: h\r\n\r\n",
	"GET / HTTP/1.0\r\n\r\n",
	"POST /rpc/f HTTP/1.1\r\nHost: h\r\nContent-Type: application/json\r\nContent-Length: 7\r\n\r\n{\"a\":1}",
	"POST /rpc/f HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2;ext=1\r\nde\r\n0\r\nTrailer: x\r\n\r\n",
	"POST /storage/v1/object/b/n HTTP/1.1\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\nhello",
	"PUT /storage/v1/object/b/a/b/c HTTP/1.1\r\nTransfer-Encoding: chunked\r\nX-Test: 1\r\nX-Test: 2\r\n\r\n1\r\nx\r\n1\r\ny\r\n0\r\n\r\n",
	"GET /a HTTP/1.1\r\nAuthorization: Bearer abc.def.ghi\r\napikey: k\r\nConnection: close\r\n\r\nGET /b HTTP/1.1\r\n\r\n",
	"POST /x HTTP/1.1\r\nContent-Length: 3\r\nContent-Length: 3\r\n\r\nabc",
	"POST /x HTTP/1.1\r\nContent-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
	"POST /x HTTP/1.1\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n",
	"GET /auth/v1/verify?token=x&type=signup HTTP/1.1\r\nX-PG-Role: anon\r\nContent-Type: text/plain\r\n\r\n",
};

static const char *const tokens[] = {
	"\r\n", "\r\n\r\n", "\r", "\n", ":", ": ", " ", "\t", "Content-Length: ", "Transfer-Encoding: chunked",
	"Expect: 100-continue", "Connection: keep-alive", "0\r\n\r\n", "ffffffff\r\n", "7fffffff", "1\r\nx\r\n",
	";", "0", "9", "a", "F", "-", "+", "\x00", "\xff", "/storage/v1/", "HTTP/1.1", "?", "%", "Host: h",
	"100000\r\n", "10\r\n0123456789abcdef\r\n",
};

static int
mutate(char *out, int cap, const char *seed)
{
	int			len = strlen(seed);
	int			nm = 1 + rnd() % 8;

	memcpy(out, seed, len);
	for (int m = 0; m < nm; m++)
	{
		int			pos = len ? rnd() % (len + 1) : 0;

		switch (rnd() % 6)
		{
			case 0:				/* insert a token (may contain NUL) */
				{
					int			t = rnd() % lengthof(tokens);
					int			tl = tokens[t][0] == '\0' ? 1 : strlen(tokens[t]);

					if (len + tl >= cap)
						break;
					memmove(out + pos + tl, out + pos, len - pos);
					memcpy(out + pos, tokens[t], tl);
					len += tl;
					break;
				}
			case 1:				/* delete a span */
				{
					int			r = rnd() % 8;
					int			n = Min(len - pos, r);

					memmove(out + pos, out + pos + n, len - pos - n);
					len -= n;
					break;
				}
			case 2:				/* random byte */
				if (pos < len)
					out[pos] = (char) (rnd() % 256);
				break;
			case 3:				/* truncate */
				len = pos;
				break;
			case 4:				/* repeat a span (many chunks, long headers) */
				{
					int			r = rnd() % 24;
					int			n = Min(len - pos, r);
					int			k = rnd() % 64;

					for (int r = 0; r < k && len + n < cap; r++)
					{
						memmove(out + pos + n, out + pos, len - pos);
						len += n;
					}
					break;
				}
			default:			/* append another seed (pipelining) */
				{
					const char *o = seeds[rnd() % lengthof(seeds)];
					int			ol = strlen(o);

					if (len + ol < cap)
					{
						memcpy(out + len, o, ol);
						len += ol;
					}
					break;
				}
		}
	}
	return len;
}

static int
fuzz(long iterations, uint64 seed)
{
	int			cap = 160 * 1024;
	char	   *buf = malloc(cap);

	rng_state = seed ? seed * 0x9E3779B97F4A7C15ULL : 88172645463325252ULL;
	for (int i = 0; i < (int) lengthof(seeds); i++)
	{
		run(seeds[i], strlen(seeds[i]));
		arena_reset();
	}
	for (long i = 0; i < iterations; i++)
	{
		int			len = mutate(buf, cap, seeds[rnd() % lengthof(seeds)]);
		char	   *exact = malloc(len ? len : 1);

		memcpy(exact, buf, len);
		run(exact, len);
		free(exact);
		arena_reset();
		/* large framing edge cases now and then */
		if (i % 5000 == 0)
		{
			int			n = 0;

			n += snprintf(buf + n, cap - n, "POST /storage/v1/object/b/x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n");
			while (n + 16 < cap - 1024)
				n += snprintf(buf + n, cap - n, "1\r\n%c\r\n", 'a' + (int) (rnd() % 26));
			n += snprintf(buf + n, cap - n, "0\r\n\r\n");
			run(buf, n);
			arena_reset();
		}
	}
	printf("fuzz: %ld inputs, %ld framed, %ld early errors, %ld parsed, no crashes\n",
		   iterations, n_complete, n_errors, n_parsed);
	free(buf);
	return 0;
}

int
main(int argc, char **argv)
{
	if (argc >= 3 && strcmp(argv[1], "fuzz") == 0)
		return fuzz(atol(argv[2]), argc >= 4 ? strtoull(argv[3], NULL, 10) : 0);
	fprintf(stderr, "usage: http1_fuzz fuzz <iterations> [rngseed]\n");
	return 2;
}
