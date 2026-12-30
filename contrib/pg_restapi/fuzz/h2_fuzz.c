/*-------------------------------------------------------------------------
 *
 * h2_fuzz.c
 *	  Standalone fuzz harness for the pg_restapi HTTP/2 frame parser
 *	  (restapi_grpc.c built with -DRESTAPI_H2_FUZZ) and HPACK decoder
 *	  (restapi_hpack.c), with stubs for the few server functions they use.
 *	  Memory contexts are emulated with malloc'd chunks so valgrind sees
 *	  every allocation.  See run_fuzz.sh.
 *
 *	  h2_fuzz frames <seeddir> <iterations> [rngseed]
 *	  h2_fuzz hpack <seeddir> <iterations> [rngseed]
 *	  h2_fuzz hpackdiff <seeddir>/hpackdiff.bin
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/fuzz/h2_fuzz.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <dirent.h>
#include <stdarg.h>
#include <zlib.h>

#include "lib/stringinfo.h"
#include "utils/memutils.h"

#include "pg_restapi.h"
#include "restapi_hpack.h"

/* ---------------------------------------------------------------- *
 * memory context emulation
 * ---------------------------------------------------------------- */

typedef struct FChunk
{
	struct FChunk *prev;
	struct FChunk *next;
	struct FCxt *cxt;
	size_t		size;
} FChunk;						/* 32 bytes: keeps MAXALIGN */

typedef struct FCxt
{
	struct FCxt *parent;
	struct FCxt *child;
	struct FCxt *next;
	struct FCxt *prev;
	FChunk		chunks;			/* list head */
	const char *name;
} FCxt;

MemoryContext CurrentMemoryContext;
MemoryContext TopMemoryContext;
static long live_chunks;

static FCxt *
fcxt_new(FCxt *parent, const char *name)
{
	FCxt	   *c = calloc(1, sizeof(FCxt));

	c->chunks.next = c->chunks.prev = &c->chunks;
	c->name = name;
	c->parent = parent;
	if (parent)
	{
		c->next = parent->child;
		if (parent->child)
			parent->child->prev = c;
		parent->child = c;
	}
	return c;
}

static void *
fc_alloc(MemoryContext mcxt, size_t size, bool zero)
{
	FCxt	   *c = (FCxt *) mcxt;
	FChunk	   *ch;

	if (size > MaxAllocSize)
	{
		fprintf(stderr, "allocation of %zu bytes (over MaxAllocSize)\n", size);
		abort();
	}
	ch = zero ? calloc(1, sizeof(FChunk) + size) : malloc(sizeof(FChunk) + size);
	if (!ch)
		abort();
	ch->cxt = c;
	ch->size = size;
	ch->next = c->chunks.next;
	ch->prev = &c->chunks;
	c->chunks.next->prev = ch;
	c->chunks.next = ch;
	live_chunks++;
	return ch + 1;
}

void *
palloc(Size size)
{
	return fc_alloc(CurrentMemoryContext, size, false);
}

void *
palloc0(Size size)
{
	return fc_alloc(CurrentMemoryContext, size, true);
}

void *
MemoryContextAlloc(MemoryContext context, Size size)
{
	return fc_alloc(context, size, false);
}

void *
MemoryContextAllocZero(MemoryContext context, Size size)
{
	return fc_alloc(context, size, true);
}

void
pfree(void *pointer)
{
	FChunk	   *ch = ((FChunk *) pointer) - 1;

	ch->prev->next = ch->next;
	ch->next->prev = ch->prev;
	live_chunks--;
	free(ch);
}

void *
repalloc(void *pointer, Size size)
{
	FChunk	   *ch = ((FChunk *) pointer) - 1;
	void	   *n = fc_alloc((MemoryContext) ch->cxt, size, false);

	memcpy(n, pointer, Min(size, ch->size));
	pfree(pointer);
	return n;
}

static void
fcxt_free_chunks(FCxt *c)
{
	while (c->chunks.next != &c->chunks)
		pfree(c->chunks.next + 1);
}

void
MemoryContextDelete(MemoryContext context)
{
	FCxt	   *c = (FCxt *) context;

	while (c->child)
		MemoryContextDelete((MemoryContext) c->child);
	fcxt_free_chunks(c);
	if (c->parent)
	{
		if (c->prev)
			c->prev->next = c->next;
		else
			c->parent->child = c->next;
		if (c->next)
			c->next->prev = c->prev;
	}
	if (CurrentMemoryContext == context)
		CurrentMemoryContext = TopMemoryContext;
	free(c);
}

void
MemoryContextReset(MemoryContext context)
{
	FCxt	   *c = (FCxt *) context;

	while (c->child)
		MemoryContextDelete((MemoryContext) c->child);
	fcxt_free_chunks(c);
}

MemoryContext
AllocSetContextCreateInternal(MemoryContext parent, const char *name,
							  Size minContextSize, Size initBlockSize,
							  Size maxBlockSize)
{
	return (MemoryContext) fcxt_new((FCxt *) parent, name);
}

char *
pstrdup(const char *in)
{
	size_t		n = strlen(in);
	char	   *s = palloc(n + 1);

	memcpy(s, in, n + 1);
	return s;
}

char *
psprintf(const char *fmt,...)
{
	va_list		ap;
	int			n;
	char	   *s;

	va_start(ap, fmt);
	n = vsnprintf(NULL, 0, fmt, ap);
	va_end(ap);
	s = palloc(n + 1);
	va_start(ap, fmt);
	vsnprintf(s, n + 1, fmt, ap);
	va_end(ap);
	return s;
}

/* ---------------------------------------------------------------- *
 * StringInfo
 * ---------------------------------------------------------------- */

void
initStringInfo(StringInfo str)
{
	str->maxlen = 1024;
	str->data = palloc(str->maxlen);
	str->len = 0;
	str->data[0] = '\0';
	str->cursor = 0;
}

void
resetStringInfo(StringInfo str)
{
	str->len = 0;
	str->data[0] = '\0';
	str->cursor = 0;
}

void
enlargeStringInfo(StringInfo str, int needed)
{
	int			newlen;

	if (needed < 0 || (size_t) needed >= MaxAllocSize - (size_t) str->len)
		abort();
	needed += str->len + 1;
	if (needed <= str->maxlen)
		return;
	newlen = 2 * str->maxlen;
	while (needed > newlen)
		newlen = 2 * newlen;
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
appendStringInfoChar(StringInfo str, char ch)
{
	appendBinaryStringInfo(str, &ch, 1);
}

void
appendStringInfo(StringInfo str, const char *fmt,...)
{
	va_list		ap;
	char		buf[256];
	int			n;

	va_start(ap, fmt);
	n = vsnprintf(buf, sizeof(buf), fmt, ap);
	va_end(ap);
	if (n < 0 || n >= (int) sizeof(buf))
		abort();				/* only short formats are used */
	appendBinaryStringInfo(str, buf, n);
}

/* ---------------------------------------------------------------- *
 * elog, misc
 * ---------------------------------------------------------------- */

bool
errstart(int elevel, const char *domain)
{
	if (elevel >= ERROR)
	{
		fprintf(stderr, "ereport(ERROR) reached\n");
		abort();
	}
	return false;
}

bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}

void
errfinish(const char *filename, int lineno, const char *funcname)
{
}

int
errmsg_internal(const char *fmt,...)
{
	return 0;
}

void
ExceptionalCondition(const char *conditionName, const char *fileName,
					 int lineNumber)
{
	fprintf(stderr, "Assert(%s) failed at %s:%d\n", conditionName, fileName,
			lineNumber);
	abort();
}

int
pg_strncasecmp(const char *s1, const char *s2, size_t n)
{
	return strncasecmp(s1, s2, n);
}

/* ---------------------------------------------------------------- *
 * pg_restapi stubs
 * ---------------------------------------------------------------- */

int			restapi_max_body_size = 1024;	/* kB */
static long n_ingest;
static long n_ingest_ok;
static long n_auth_fail;

bool
restapi_otlp_check_enabled(RestApiOtlpResult *r)
{
	return true;
}

bool
restapi_otlp_check_token(const char *authorization, RestApiOtlpResult *r)
{
	if (authorization[0] != '\0' && strncmp(authorization, "Bearer", 6) != 0)
	{
		n_auth_fail++;
		r->status = 401;
		r->grpc_code = GRPC_UNAUTHENTICATED;
		r->message = pstrdup("missing or invalid bearer token");
		return false;
	}
	return true;
}

/* same as restapi_otlp.c */
int
restapi_otlp_inflate(const char *in, int in_len, int max_out,
					 char **out, int *out_len)
{
	z_stream	zs;
	StringInfoData buf;
	int			rc;

	memset(&zs, 0, sizeof(zs));
	if (inflateInit2(&zs, 15 + 32) != Z_OK)
		return 400;
	initStringInfo(&buf);
	zs.next_in = (Bytef *) in;
	zs.avail_in = in_len;
	do
	{
		enlargeStringInfo(&buf, 65536);
		zs.next_out = (Bytef *) (buf.data + buf.len);
		zs.avail_out = buf.maxlen - buf.len - 1;
		rc = inflate(&zs, Z_NO_FLUSH);
		buf.len = buf.maxlen - 1 - zs.avail_out;
		if (buf.len > max_out)
		{
			inflateEnd(&zs);
			pfree(buf.data);
			return 413;
		}
	} while (rc == Z_OK);
	inflateEnd(&zs);
	if (rc != Z_STREAM_END)
	{
		pfree(buf.data);
		return 400;
	}
	buf.data[buf.len] = '\0';
	*out = buf.data;
	*out_len = buf.len;
	return 0;
}

void
restapi_otlp_ingest(const char *body, int body_len, bool pb,
					MemoryContext cxt, RestApiOtlpResult *r)
{
	unsigned	sum = 0;
	int			i;

	MemoryContextSwitchTo(cxt);
	n_ingest++;
	/* touch every byte: valgrind flags reads outside the message */
	for (i = 0; i < body_len; i++)
		sum += (unsigned char) body[i];
	if (body_len % 3 != 0)
	{
		n_ingest_ok++;
		r->status = 200;
		r->grpc_code = 0;
		r->message = NULL;
		return;
	}
	r->status = 400;
	r->grpc_code = GRPC_INVALID_ARGUMENT;
	if (sum % 2)
		r->message = psprintf("bad \x01 100%% caf\xc3\xa9 %u", sum);
	else
	{
		/* long message: grpc-message truncation at a UTF-8 boundary */
		StringInfoData s;

		initStringInfo(&s);
		for (i = 0; i < 700; i++)
			appendBinaryStringInfo(&s, "\xc3\xa9", 2);
		r->message = s.data;
	}
}

/* restapi_grpc.c fuzz entry points */
struct RestApiH2;
extern struct RestApiH2 *h2_fuzz_new(void);
extern int	h2_fuzz_feed(struct RestApiH2 *h2, const uint8 *data, int len);
extern void h2_fuzz_free(struct RestApiH2 *h2);

/* ---------------------------------------------------------------- *
 * seeds, RNG, mutation
 * ---------------------------------------------------------------- */

typedef struct Seed
{
	uint8	   *data;
	int			len;
} Seed;

static Seed seeds[256];
static int	nseeds;
static uint64 rng_state = 88172645463325252ULL;

static uint64
rnd(void)
{
	rng_state ^= rng_state << 13;
	rng_state ^= rng_state >> 7;
	rng_state ^= rng_state << 17;
	return rng_state;
}

#define RND(n) ((int) (rnd() % (uint64) (n)))

static void
load_seeds(const char *dir, const char *suffix)
{
	DIR		   *d = opendir(dir);
	struct dirent *e;

	if (!d)
	{
		perror(dir);
		exit(2);
	}
	while ((e = readdir(d)) && nseeds < (int) lengthof(seeds))
	{
		size_t		l = strlen(e->d_name);
		char		path[1024];
		FILE	   *f;
		long		sz;

		if (l < strlen(suffix) || strcmp(e->d_name + l - strlen(suffix), suffix) != 0)
			continue;
		snprintf(path, sizeof(path), "%s/%s", dir, e->d_name);
		f = fopen(path, "rb");
		fseek(f, 0, SEEK_END);
		sz = ftell(f);
		fseek(f, 0, SEEK_SET);
		seeds[nseeds].data = malloc(sz + 1);
		if (fread(seeds[nseeds].data, 1, sz, f) != (size_t) sz)
			abort();
		seeds[nseeds].len = (int) sz;
		fclose(f);
		nseeds++;
	}
	closedir(d);
	if (nseeds == 0)
	{
		fprintf(stderr, "no %s seeds in %s\n", suffix, dir);
		exit(2);
	}
}

static const uint32 interesting32[] = {
	0, 1, 4, 5, 8, 0x7f, 0x80, 0xff, 0x3fff, 0x4000, 0x4001, 0xffff, 0x10000,
	0x7fffffff, 0x80000000, 0xffffffff, 0x00ffffff, 0x01000000
};

/* Frame header offsets in an h2 stream (after the preface). */
static int
frame_offsets(const uint8 *b, int len, int *offs, int max)
{
	int			pos = 24;
	int			n = 0;

	while (pos + 9 <= len && n < max)
	{
		int			flen = (b[pos] << 16) | (b[pos + 1] << 8) | b[pos + 2];

		offs[n++] = pos;
		pos += 9 + flen;
	}
	return n;
}

/* Apply one mutation to buf (len, capacity cap); returns the new length. */
static int
mutate(uint8 *buf, int len, int cap, bool frames)
{
	int			op = RND(frames ? 10 : 8);

	if (len == 0)
		op = 2;
	switch (op)
	{
		case 0:					/* flip a bit */
			buf[RND(len)] ^= (uint8) (1 << RND(8));
			break;
		case 1:					/* random byte */
			buf[RND(len)] = (uint8) rnd();
			break;
		case 2:					/* insert random bytes */
			{
				int			n = 1 + RND(16);
				int			at = RND(len + 1);
				int			i;

				if (len + n > cap)
					break;
				memmove(buf + at + n, buf + at, len - at);
				for (i = 0; i < n; i++)
					buf[at + i] = (uint8) rnd();
				len += n;
			}
			break;
		case 3:					/* delete a range */
			{
				int			at = RND(len);
				int			n = 1 + RND(Min(len - at, 64));

				memmove(buf + at, buf + at + n, len - at - n);
				len -= n;
			}
			break;
		case 4:					/* duplicate a range */
			{
				int			from = RND(len);
				int			n = 1 + RND(Min(len - from, 256));
				int			at = RND(len + 1);
				uint8		tmp[256];

				if (len + n > cap)
					break;
				memcpy(tmp, buf + from, n);
				memmove(buf + at + n, buf + at, len - at);
				memcpy(buf + at, tmp, n);
				len += n;
			}
			break;
		case 5:					/* splice from another seed */
			{
				Seed	   *s = &seeds[RND(nseeds)];
				int			from = RND(s->len);
				int			n = 1 + RND(Min(s->len - from, 512));
				int			at = RND(len + 1);

				if (at + n > cap)
					break;
				memcpy(buf + at, s->data + from, n);
				len = Max(len, at + n);
			}
			break;
		case 6:					/* interesting 32-bit value */
			{
				uint32		v = interesting32[RND(lengthof(interesting32))];
				int			at = RND(len);
				int			i;

				for (i = 0; i < 4 && at + i < len; i++)
					buf[at + i] = (uint8) (v >> (24 - 8 * i));
			}
			break;
		case 7:					/* truncate */
			len = RND(len + 1);
			break;
		default:				/* frame-aware: mutate one frame header */
			{
				int			offs[512];
				int			n = frame_offsets(buf, len, offs, 512);
				int			f;

				if (n == 0)
					break;
				f = offs[RND(n)];
				switch (RND(5))
				{
					case 0:		/* length */
						{
							int			l = RND(4) == 0 ? (int) (rnd() & 0xffffff) :
								((buf[f] << 16) | (buf[f + 1] << 8) | buf[f + 2]) + RND(9) - 4;

							buf[f] = (uint8) (l >> 16);
							buf[f + 1] = (uint8) (l >> 8);
							buf[f + 2] = (uint8) l;
						}
						break;
					case 1:		/* type */
						buf[f + 3] = (uint8) RND(11);
						break;
					case 2:		/* flags */
						buf[f + 4] ^= (uint8) (1 << RND(8));
						break;
					case 3:		/* stream id */
						buf[f + 8] = (uint8) RND(12);
						buf[f + 5] = buf[f + 6] = buf[f + 7] = RND(8) == 0 ? 0x80 : 0;
						break;
					default:	/* first payload bytes (pad length, ...) */
						if (f + 9 < len)
							buf[f + 9] = (uint8) rnd();
						break;
				}
			}
			break;
	}
	return len;
}

/* ---------------------------------------------------------------- *
 * modes
 * ---------------------------------------------------------------- */

static long n_fields;

static void
field_cb(void *arg, const char *name, int nlen, const char *value, int vlen)
{
	unsigned   *sum = arg;
	int			i;

	for (i = 0; i < nlen; i++)
		*sum += (unsigned char) name[i];
	for (i = 0; i < vlen; i++)
		*sum += (unsigned char) value[i];
	n_fields++;
}

static int
run_frames(long iters)
{
	long		i;
	long		open_end = 0;

	for (i = 0; i < iters; i++)
	{
		Seed	   *s = &seeds[RND(nseeds)];
		int			cap = s->len * 2 + 70000;
		uint8	   *buf = malloc(cap);
		int			len = s->len;
		int			nm = 1 + RND(8);
		int			pos = 0;
		struct RestApiH2 *h2;

		memcpy(buf, s->data, len);
		while (nm-- > 0)
			len = mutate(buf, len, cap, true);
		restapi_max_body_size = RND(4) == 0 ? 64 : 1024;

		h2 = h2_fuzz_new();
		while (pos < len)
		{
			int			n = RND(3) == 0 ? 1 + RND(16) : 1 + RND(len - pos);

			n = Min(n, len - pos);
			if (!h2_fuzz_feed(h2, buf + pos, n))
				break;
			pos += n;
		}
		if (pos >= len)
			open_end++;
		h2_fuzz_free(h2);
		free(buf);
		if (live_chunks != 0)
		{
			fprintf(stderr, "leak: %ld chunks after iteration %ld\n", live_chunks, i);
			abort();
		}
		if ((i + 1) % 1000000 == 0)
			fprintf(stderr, "  %ld iterations\n", i + 1);
	}
	printf("frames: %ld iterations, %ld connections still open at the end, "
		   "%ld messages ingested (%ld ok), %ld auth failures\n",
		   iters, open_end, n_ingest, n_ingest_ok, n_auth_fail);
	return 0;
}

static int
run_hpack(long iters)
{
	long		i;
	long		nok = 0;
	long		nbad = 0;
	long		nbig = 0;

	for (i = 0; i < iters; i++)
	{
		Seed	   *s = &seeds[RND(nseeds)];
		int			cap = s->len * 2 + 4096;
		uint8	   *buf = malloc(cap);
		int			len = s->len;
		int			nm = 1 + RND(6);
		int			pos = 0;
		HpackDecoder *d;
		unsigned	sum = 0;
		int			max_list = RND(4) == 0 ? 200 : 65536;

		memcpy(buf, s->data, len);
		while (nm-- > 0)
			len = mutate(buf, len, cap, false);

		CurrentMemoryContext = TopMemoryContext;
		d = palloc(sizeof(HpackDecoder));
		hpack_decoder_init(d);
		/* blocks are length-prefixed; mutations may garble the prefixes */
		while (pos + 4 <= len)
		{
			uint32		bl = ((uint32) buf[pos] << 24) | (buf[pos + 1] << 16) |
				(buf[pos + 2] << 8) | buf[pos + 3];
			int			rc;

			pos += 4;
			if (bl > (uint32) (len - pos))
				bl = len - pos;
			rc = hpack_decode(d, buf + pos, (int) bl, max_list, field_cb, &sum);
			pos += bl;
			if (rc == HPACK_OK)
				nok++;
			else if (rc == HPACK_ERR_TOO_LARGE)
			{
				nbig++;
				break;
			}
			else
			{
				nbad++;
				break;			/* the connection would end here */
			}
		}
		hpack_decoder_free(d);
		pfree(d);
		free(buf);
		if (live_chunks != 0)
		{
			fprintf(stderr, "leak: %ld chunks after iteration %ld\n", live_chunks, i);
			abort();
		}
	}
	printf("hpack: %ld iterations, %ld blocks decoded, %ld compression errors, "
		   "%ld over the list limit, %ld fields\n", iters, nok, nbad, nbig, n_fields);
	return 0;
}

/* Differential check against blocks encoded by python hpack. */
typedef struct DiffCtx
{
	const uint8 *exp;			/* expected fields */
	int			nexp;
	int			got;
	bool		mismatch;
} DiffCtx;

static uint32
rd32(const uint8 **p)
{
	uint32		v = ((uint32) (*p)[0] << 24) | ((*p)[1] << 16) | ((*p)[2] << 8) | (*p)[3];

	*p += 4;
	return v;
}

static void
diff_cb(void *arg, const char *name, int nlen, const char *value, int vlen)
{
	DiffCtx    *c = arg;
	uint32		en;
	uint32		ev;

	if (c->got >= c->nexp)
	{
		c->mismatch = true;
		return;
	}
	en = rd32(&c->exp);
	if (en != (uint32) nlen || memcmp(c->exp, name, nlen) != 0)
		c->mismatch = true;
	c->exp += en;
	ev = rd32(&c->exp);
	if (ev != (uint32) vlen || memcmp(c->exp, value, vlen) != 0)
		c->mismatch = true;
	c->exp += ev;
	c->got++;
}

static int
run_hpackdiff(const char *file)
{
	FILE	   *f = fopen(file, "rb");
	long		sz;
	uint8	   *data;
	const uint8 *p;
	const uint8 *end;
	HpackDecoder *d;
	long		blocks = 0;
	long		fields = 0;

	if (!f)
	{
		perror(file);
		return 2;
	}
	fseek(f, 0, SEEK_END);
	sz = ftell(f);
	fseek(f, 0, SEEK_SET);
	data = malloc(sz);
	if (fread(data, 1, sz, f) != (size_t) sz)
		abort();
	fclose(f);

	CurrentMemoryContext = TopMemoryContext;
	d = palloc(sizeof(HpackDecoder));
	hpack_decoder_init(d);
	p = data;
	end = data + sz;
	while (p < end)
	{
		uint32		bl = rd32(&p);
		const uint8 *block;
		uint32		nf;
		uint32		k;
		DiffCtx		c;
		int			rc;
		unsigned	dummy = 0;

		if (bl == 0xffffffff)
		{
			hpack_decoder_free(d);
			hpack_decoder_init(d);
			continue;
		}
		block = p;
		p += bl;
		nf = rd32(&p);
		c.exp = p;
		c.nexp = nf;
		c.got = 0;
		c.mismatch = false;
		/* skip the expected fields */
		for (k = 0; k < nf; k++)
		{
			p += rd32(&p);
			p += rd32(&p);
		}
		rc = hpack_decode(d, block, bl, 1 << 30, diff_cb, &c);
		if (rc != HPACK_OK || c.mismatch || c.got != (int) nf)
		{
			fprintf(stderr, "MISMATCH in block %ld: rc %d, %d of %u fields, mismatch %d\n",
					blocks, rc, c.got, nf, c.mismatch);
			return 1;
		}
		blocks++;
		fields += nf;
		(void) dummy;
	}
	hpack_decoder_free(d);
	pfree(d);
	free(data);
	printf("hpackdiff: %ld blocks, %ld fields decoded identically to python hpack\n",
		   blocks, fields);
	return 0;
}

int
main(int argc, char **argv)
{
	long		iters;

	TopMemoryContext = (MemoryContext) fcxt_new(NULL, "TopMemoryContext");
	CurrentMemoryContext = TopMemoryContext;

	if (argc == 3 && strcmp(argv[1], "hpackdiff") == 0)
		return run_hpackdiff(argv[2]);
	if (argc < 4)
	{
		fprintf(stderr, "usage: h2_fuzz frames|hpack <seeddir> <iterations> [rngseed]\n"
				"       h2_fuzz hpackdiff <file>\n");
		return 2;
	}
	iters = atol(argv[3]);
	if (argc > 4)
		rng_state ^= (uint64) atoll(argv[4]) * 0x9E3779B97F4A7C15ULL;
	if (strcmp(argv[1], "frames") == 0)
	{
		load_seeds(argv[2], ".h2");
		return run_frames(iters);
	}
	if (strcmp(argv[1], "hpack") == 0)
	{
		load_seeds(argv[2], ".hpack");
		return run_hpack(iters);
	}
	return 2;
}
