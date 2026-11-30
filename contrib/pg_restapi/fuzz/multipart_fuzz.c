/*
 * Standalone fuzzer for the Storage API's multipart/form-data parser
 * (restapi_multipart.c), which has no PostgreSQL dependencies.
 *
 *   multipart_fuzz roundtrip <iterations> <seed>
 *       build random well-formed bodies (random boundaries, part headers,
 *       binary data containing near-miss delimiters) and check that every
 *       part comes back exactly
 *   multipart_fuzz mutate <iterations> <seed>
 *       mutate such bodies (bit flips, insertions, deletions, truncation,
 *       splices of delimiter fragments) and check memory safety and the
 *       output invariants: parts lie inside the input, in order, and the
 *       iteration terminates
 *   multipart_fuzz ctype <iterations> <seed>
 *       random Content-Type values for multipart_boundary()
 *
 * Every input is copied into a malloc'd buffer of exactly its size, so an
 * over-read shows up under valgrind.
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../restapi_multipart.h"

static unsigned long long rng;

static unsigned
rnd(unsigned n)
{
	rng ^= rng << 13;
	rng ^= rng >> 7;
	rng ^= rng << 17;
	return n ? (unsigned) (rng % n) : 0;
}

#define FAIL(...) do { fprintf(stderr, __VA_ARGS__); fputc('\n', stderr); abort(); } while (0)

typedef struct Buf
{
	char	   *d;
	size_t		len,
				cap;
} Buf;

static void
put(Buf *b, const void *p, size_t n)
{
	if (b->len + n > b->cap)
	{
		b->cap = (b->len + n) * 2 + 64;
		b->d = realloc(b->d, b->cap);
	}
	memcpy(b->d + b->len, p, n);
	b->len += n;
}

static void
puts_(Buf *b, const char *s)
{
	put(b, s, strlen(s));
}

static const char bchars[] =
"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ'()+_,-./:=?";

typedef struct Expect
{
	char		name[32];
	int			has_filename;
	char		filename[32];
	char		ctype[40];
	int			has_ctype;
	size_t		off,
				len;			/* data within the body */
} Expect;

#define MAXPARTS 8

/* a well-formed body with known parts */
static void
gen_body(Buf *b, char *boundary, Expect *ex, int *nparts)
{
	int			bl = 1 + rnd(MULTIPART_MAX_BOUNDARY);
	int			n = rnd(MAXPARTS) + (rnd(8) ? 1 : 0);

	for (int i = 0; i < bl; i++)
		boundary[i] = bchars[rnd(sizeof(bchars) - 2)];	/* no trailing space */
	boundary[bl] = '\0';
	b->len = 0;
	if (rnd(3) == 0)
		puts_(b, "preamble text\r\n");
	for (int i = 0; i < n; i++)
	{
		Expect	   *e = &ex[i];
		size_t		dl = rnd(4) ? rnd(64) : rnd(5000);

		memset(e, 0, sizeof(*e));
		snprintf(e->name, sizeof(e->name), "field%d", (int) rnd(1000));
		puts_(b, i == 0 && b->len == 0 ? "--" : "\r\n--");
		puts_(b, boundary);
		if (rnd(4) == 0)
			puts_(b, "  ");		/* transport padding */
		puts_(b, "\r\n");
		puts_(b, rnd(2) ? "Content-Disposition: form-data; name=\"" : "content-disposition:form-data;name=\"");
		puts_(b, e->name);
		puts_(b, "\"");
		if (rnd(2))
		{
			e->has_filename = 1;
			snprintf(e->filename, sizeof(e->filename), "f%d.bin", (int) rnd(100));
			puts_(b, "; filename=\"");
			puts_(b, e->filename);
			puts_(b, "\"");
		}
		puts_(b, "\r\n");
		if (rnd(2))
		{
			e->has_ctype = 1;
			snprintf(e->ctype, sizeof(e->ctype), "type/sub%d", (int) rnd(100));
			puts_(b, "Content-Type: ");
			puts_(b, e->ctype);
			puts_(b, "\r\n");
		}
		if (rnd(3) == 0)
			puts_(b, "X-Other: whatever\r\n");
		puts_(b, "\r\n");
		e->off = b->len;
		e->len = dl;
		for (size_t k = 0; k < dl; k++)
		{
			/* binary data with near-misses of the delimiter */
			if (rnd(50) == 0 && k + 4 < dl)
			{
				char		frag[] = "\r\n--";

				size_t		fl = 1 + rnd(4);

				for (size_t j = 0; j < fl && k < dl; j++, k++)
					put(b, frag + j, 1);
				k--;
				continue;
			}
			{
				char		c = (char) rnd(256);

				put(b, &c, 1);
			}
		}
	}
	/* make sure no data accidentally contains the full delimiter */
	puts_(b, n == 0 && b->len == 0 ? "--" : "\r\n--");
	puts_(b, boundary);
	puts_(b, "--");
	if (rnd(3) == 0)
		puts_(b, "\r\nepilogue");
	*nparts = n;
}

static int
contains_delim(const char *d, size_t len, const char *boundary)
{
	char		delim[MULTIPART_MAX_BOUNDARY + 5];
	size_t		dl;

	snprintf(delim, sizeof(delim), "\r\n--%s", boundary);
	dl = strlen(delim);
	for (size_t i = 0; i + dl <= len; i++)
		if (memcmp(d + i, delim, dl) == 0)
			return 1;
	return 0;
}

/* parse in, checking invariants; returns number of parts or -1 */
static int
run(const char *data, size_t len, const char *boundary)
{
	char	   *in = malloc(len ? len : 1);
	MultipartIter it;
	MultipartPart p;
	int			r,
				n = 0;
	const char *prev_end;

	memcpy(in, data, len);
	multipart_init(&it, in, len, boundary);
	prev_end = in;
	while ((r = multipart_next(&it, &p)) == 1)
	{
		if (p.data < prev_end || p.data + p.data_len > in + len)
			FAIL("part data outside the input or out of order");
		if (p.name && (p.name < in || p.name + p.name_len > in + len))
			FAIL("name outside the input");
		if (p.filename && (p.filename < in || p.filename + p.filename_len > in + len))
			FAIL("filename outside the input");
		if (p.content_type && (p.content_type < in || p.content_type + p.content_type_len > in + len))
			FAIL("content type outside the input");
		/* touch every byte (valgrind checks the reads) */
		{
			volatile unsigned s = 0;

			for (size_t k = 0; k < p.data_len; k++)
				s += (unsigned char) p.data[k];
		}
		prev_end = p.data + p.data_len;
		if (++n > (int) len + 1)
			FAIL("too many parts: no progress");
	}
	if (r == 0 && multipart_next(&it, &p) != 0)
		FAIL("not idempotent after the end");
	free(in);
	return r < 0 ? -1 : n;
}

static void
roundtrip(long iters)
{
	Buf			b = {0};
	char		boundary[MULTIPART_MAX_BOUNDARY + 1];
	Expect		ex[MAXPARTS + 1];
	int			n;

	for (long i = 0; i < iters; i++)
	{
		char	   *in;
		MultipartIter it;
		MultipartPart p;
		int			k = 0,
					r;

		gen_body(&b, boundary, ex, &n);
		/* skip a body whose random data happens to contain the delimiter */
		{
			int			hit = 0;

			for (int k = 0; k < n; k++)
				hit |= contains_delim(b.d + ex[k].off, ex[k].len, boundary);
			if (hit)
				continue;
		}
		in = malloc(b.len);
		memcpy(in, b.d, b.len);
		multipart_init(&it, in, b.len, boundary);
		while ((r = multipart_next(&it, &p)) == 1)
		{
			Expect	   *e = &ex[k];

			if (k >= n)
				FAIL("iteration %ld: extra part", i);
			if (p.data != in + e->off || p.data_len != e->len)
				FAIL("iteration %ld: part %d data mismatch (len %zu vs %zu)", i, k, p.data_len, e->len);
			if (!p.name || p.name_len != strlen(e->name) || memcmp(p.name, e->name, p.name_len))
				FAIL("iteration %ld: part %d name mismatch", i, k);
			if (e->has_filename != (p.filename != NULL) ||
				(p.filename && (p.filename_len != strlen(e->filename) ||
								memcmp(p.filename, e->filename, p.filename_len))))
				FAIL("iteration %ld: part %d filename mismatch", i, k);
			if (e->has_ctype != (p.content_type != NULL) ||
				(p.content_type && (p.content_type_len != strlen(e->ctype) ||
									memcmp(p.content_type, e->ctype, p.content_type_len))))
				FAIL("iteration %ld: part %d content type mismatch", i, k);
			k++;
		}
		if (r != 0 || k != n)
			FAIL("iteration %ld: got %d of %d parts, result %d", i, k, n, r);
		free(in);
	}
	free(b.d);
}

static void
mutate(long iters)
{
	Buf			b = {0};
	char		boundary[MULTIPART_MAX_BOUNDARY + 1];
	Expect		ex[MAXPARTS + 1];
	int			n;
	long		ok = 0,
				bad = 0;

	for (long i = 0; i < iters; i++)
	{
		int			muts = 1 + rnd(8);

		gen_body(&b, boundary, ex, &n);
		for (int m = 0; m < muts && b.len > 0; m++)
		{
			size_t		pos = rnd(b.len);

			switch (rnd(7))
			{
				case 0:			/* bit flip */
					b.d[pos] ^= (char) (1 << rnd(8));
					break;
				case 1:			/* delete a run */
					{
						size_t		dl = 1 + rnd(16);

						if (pos + dl > b.len)
							dl = b.len - pos;
						memmove(b.d + pos, b.d + pos + dl, b.len - pos - dl);
						b.len -= dl;
					}
					break;
				case 2:			/* truncate */
					b.len = pos;
					break;
				case 3:			/* insert a fragment */
					{
						static const char *frags[] = {"\r\n", "--", "\r\n\r\n", "\"", ";", "=",
						"Content-Disposition: form-data; name=\"", "filename=\"", ":", "\\"};
						const char *f = frags[rnd(10)];
						size_t		fl = strlen(f);
						Buf			t = {0};

						put(&t, b.d, pos);
						put(&t, f, fl);
						put(&t, b.d + pos, b.len - pos);
						free(b.d);
						b = t;
					}
					break;
				case 4:			/* insert a delimiter */
					{
						Buf			t = {0};

						put(&t, b.d, pos);
						puts_(&t, "\r\n--");
						puts_(&t, boundary);
						if (rnd(2))
							puts_(&t, "--");
						put(&t, b.d + pos, b.len - pos);
						free(b.d);
						b = t;
					}
					break;
				case 5:			/* random byte */
					b.d[pos] = (char) rnd(256);
					break;
				default:		/* duplicate a chunk */
					{
						size_t		cl = rnd(b.len - pos + 1);
						Buf			t = {0};

						put(&t, b.d, pos + cl);
						put(&t, b.d + pos, b.len - pos);
						free(b.d);
						b = t;
					}
					break;
			}
		}
		if (run(b.d, b.len, boundary) < 0)
			bad++;
		else
			ok++;
	}
	printf("mutate: %ld parsed, %ld rejected\n", ok, bad);
	free(b.d);
}

static void
ctype(long iters)
{
	static const char *frags[] = {"multipart/form-data", "MULTIPART/FORM-DATA", ";", " ", "\t",
		"boundary=", "BOUNDARY=", "\"", "abc", "x=y", "=", "----WebKitFormBoundary7MA4YWxk", "\\"};
	long		found = 0;

	for (long i = 0; i < iters; i++)
	{
		char		s[256];
		size_t		len = 0;
		int			parts = rnd(8);
		char		out[MULTIPART_MAX_BOUNDARY + 1];
		char	   *in;

		for (int k = 0; k < parts; k++)
		{
			const char *f = frags[rnd(13)];
			size_t		fl = strlen(f);

			if (rnd(5) == 0)
			{
				s[len < sizeof(s) ? len : sizeof(s) - 1] = (char) rnd(256);
				if (len < sizeof(s))
					len++;
				continue;
			}
			if (len + fl >= sizeof(s))
				break;
			memcpy(s + len, f, fl);
			len += fl;
		}
		in = malloc(len ? len : 1);
		memcpy(in, s, len);
		if (multipart_boundary(in, len, out, sizeof(out)) == 0)
		{
			size_t		ol = strlen(out);

			if (ol == 0 || ol > MULTIPART_MAX_BOUNDARY)
				FAIL("bad boundary length %zu", ol);
			found++;
		}
		free(in);
	}
	{
		char		out[MULTIPART_MAX_BOUNDARY + 1];
		const char *t = "multipart/form-data; boundary=----abc123";

		if (multipart_boundary(t, strlen(t), out, sizeof(out)) != 0 || strcmp(out, "----abc123") != 0)
			FAIL("known Content-Type not parsed");
		t = "multipart/form-data; charset=utf-8; boundary=\"quoted b\"";
		if (multipart_boundary(t, strlen(t), out, sizeof(out)) != 0 || strcmp(out, "quoted b") != 0)
			FAIL("quoted boundary not parsed");
		t = "text/plain; boundary=x";
		if (multipart_boundary(t, strlen(t), out, sizeof(out)) == 0)
			FAIL("non-multipart accepted");
	}
	printf("ctype: %ld with a boundary\n", found);
}

int
main(int argc, char **argv)
{
	long		iters;

	if (argc != 4)
	{
		fprintf(stderr, "usage: %s roundtrip|mutate|ctype <iterations> <seed>\n", argv[0]);
		return 2;
	}
	iters = atol(argv[2]);
	rng = 0x9E3779B97F4A7C15ULL ^ (unsigned long long) atoll(argv[3]);
	if (strcmp(argv[1], "roundtrip") == 0)
		roundtrip(iters);
	else if (strcmp(argv[1], "mutate") == 0)
		mutate(iters);
	else if (strcmp(argv[1], "ctype") == 0)
		ctype(iters);
	else
		return 2;
	printf("%s: %ld iterations ok\n", argv[1], iters);
	return 0;
}
