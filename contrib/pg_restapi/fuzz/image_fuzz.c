/*
 * Standalone fuzzer for the Storage image codecs and resampler
 * (restapi_image_codec.c built with RESTAPI_IMAGE_STANDALONE: malloc
 * instead of palloc, no PostgreSQL).
 *
 *   image_fuzz <iterations> <seed> <corpus files...>
 *
 * Each iteration takes a corpus file, mutates it (bit flips, byte
 * overwrites with boundary values, insertions, deletions, truncation,
 * splices from another file, big-endian 16/32-bit fields set to extreme
 * values), picks a random request (size, resize mode, output format,
 * quality) and runs img_transform.  Checked: no crash, no memory error
 * (run under valgrind: also no leak on any error path, including every
 * longjmp out of libpng/libjpeg), the status is one of 200/413/415/422,
 * a 200 result has data and respects the requested bounds, and decoding
 * the result again works and gives the same size.
 *
 * Every input is copied into a malloc'd buffer of exactly its size, so
 * an over-read shows up under valgrind.
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../restapi_image_codec.h"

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
	unsigned char *d;
	size_t		len;
} Buf;

static Buf
load(const char *path)
{
	Buf			b = {0};
	FILE	   *f = fopen(path, "rb");
	long		n;

	if (!f)
		FAIL("cannot open %s", path);
	fseek(f, 0, SEEK_END);
	n = ftell(f);
	fseek(f, 0, SEEK_SET);
	b.d = malloc(n ? n : 1);
	b.len = fread(b.d, 1, n, f);
	fclose(f);
	return b;
}

static void
mutate(Buf *b, const Buf *other)
{
	int			rounds = 1 + rnd(8);

	for (int r = 0; r < rounds; r++)
	{
		size_t		pos = b->len ? rnd((unsigned) b->len) : 0;

		switch (rnd(8))
		{
			case 0:				/* bit flip */
				if (b->len)
					b->d[pos] ^= 1 << rnd(8);
				break;
			case 1:				/* boundary byte */
				if (b->len)
				{
					static const unsigned char v[] = {0, 1, 0x7f, 0x80, 0xff, 0xfe, 0xd8, 0xd9, 0xc0, 0xc2, 0xda};

					b->d[pos] = v[rnd(sizeof(v))];
				}
				break;
			case 2:				/* 16/32-bit field to an extreme value */
				if (b->len >= 4)
				{
					static const unsigned v[] = {0, 1, 0xffff, 0xffffffff, 0x7fffffff, 0x10000, 65500, 30000};
					unsigned	x = v[rnd(sizeof(v) / sizeof(v[0]))];

					pos = rnd((unsigned) (b->len - 3));
					if (rnd(2))
					{
						b->d[pos] = x >> 24;
						b->d[pos + 1] = x >> 16;
						b->d[pos + 2] = x >> 8;
						b->d[pos + 3] = x;
					}
					else
					{
						b->d[pos] = x >> 8;
						b->d[pos + 1] = x;
					}
				}
				break;
			case 3:				/* truncate */
				b->len = pos;
				break;
			case 4:				/* delete a run */
				if (b->len)
				{
					size_t		n = 1 + rnd(64);

					if (n > b->len - pos)
						n = b->len - pos;
					memmove(b->d + pos, b->d + pos + n, b->len - pos - n);
					b->len -= n;
				}
				break;
			case 5:				/* insert random bytes */
				{
					size_t		n = 1 + rnd(32);

					b->d = realloc(b->d, b->len + n);
					memmove(b->d + pos + n, b->d + pos, b->len - pos);
					for (size_t i = 0; i < n; i++)
						b->d[pos + i] = rnd(256);
					b->len += n;
				}
				break;
			case 6:				/* splice from another file */
				if (other->len)
				{
					size_t		from = rnd((unsigned) other->len);
					size_t		n = 1 + rnd(256);

					if (n > other->len - from)
						n = other->len - from;
					b->d = realloc(b->d, b->len + n);
					memmove(b->d + pos + n, b->d + pos, b->len - pos);
					memcpy(b->d + pos, other->d + from, n);
					b->len += n;
				}
				break;
			default:			/* duplicate a run (repeated markers/chunks) */
				if (b->len)
				{
					size_t		n = 1 + rnd(128);

					if (n > b->len - pos)
						n = b->len - pos;
					b->d = realloc(b->d, b->len + n);
					memmove(b->d + pos + n, b->d + pos, b->len - pos);
					b->len += n;
				}
				break;
		}
	}
}

static void
random_request(ImgRequest *rq)
{
	static const int fmts[] = {0, IMG_FMT_JPEG, IMG_FMT_PNG, IMG_FMT_WEBP};

	memset(rq, 0, sizeof(*rq));
	rq->max_dim = 300;
	rq->max_pixels = 4 * 1000 * 1000;
	rq->width = rnd(3) ? 0 : 1 + rnd(300);
	rq->height = rnd(3) ? 0 : 1 + rnd(300);
	rq->resize = rnd(3);
	rq->quality = 20 + rnd(81);
	rq->out_format = fmts[rnd(4)];
	if (!img_format_available(rq->out_format))
		rq->out_format = 0;
}

static void
run_one(const unsigned char *data, size_t len, const ImgRequest *rq, int *ok_count)
{
	unsigned char *exact = malloc(len ? len : 1);
	ImgResult	res;
	const char *keep = getenv("IMAGE_FUZZ_LAST");

	/* IMAGE_FUZZ_LAST=<file>: save each input first, to reproduce a crash */
	if (keep)
	{
		FILE	   *f = fopen(keep, "wb");

		if (f)
		{
			fwrite(data, 1, len, f);
			fclose(f);
		}
	}
	memcpy(exact, data, len);
	img_transform(exact, len, rq, &res);
	free(exact);
	switch (res.status)
	{
		case 200:
			if (res.data == NULL || res.len == 0)
				FAIL("200 without data");
			if (res.width < 1 || res.height < 1 || res.width > rq->max_dim ||
				res.height > rq->max_dim)
				FAIL("bad output size %dx%d", res.width, res.height);
			if (rq->width && rq->height && rq->resize == IMG_RESIZE_FILL &&
				(res.width != rq->width || res.height != rq->height))
				FAIL("fill gave %dx%d for %dx%d", res.width, res.height, rq->width, rq->height);
			if (rq->width && res.width > rq->width)
				FAIL("width %d > requested %d", res.width, rq->width);
			if (rq->height && res.height > rq->height)
				FAIL("height %d > requested %d", res.height, rq->height);
			{
				/* our own output must decode to the same size */
				ImgRequest	again = {0};
				ImgResult	r2;

				again.max_dim = rq->max_dim;
				again.max_pixels = rq->max_pixels;
				again.quality = 80;
				img_transform(res.data, res.len, &again, &r2);
				if (r2.status != 200 || r2.width != res.width || r2.height != res.height)
					FAIL("re-decoding the output failed: %d %s (%dx%d vs %dx%d)", r2.status,
						 r2.message, r2.width, r2.height, res.width, res.height);
				img_result_free(&r2);
			}
			(*ok_count)++;
			break;
		case 413:
		case 415:
		case 422:
			if (res.data != NULL)
				FAIL("error with data");
			if (res.message[0] == '\0' || res.code == NULL)
				FAIL("error without message");
			break;
		default:
			FAIL("unexpected status %d: %s", res.status, res.message);
	}
	img_result_free(&res);
}

int
main(int argc, char **argv)
{
	long		iterations;
	int			nfiles;
	Buf		   *files;
	int			ok = 0;

	if (argc < 4)
		FAIL("usage: image_fuzz <iterations> <seed> <corpus files...>");
	iterations = atol(argv[1]);
	rng = 0x9E3779B97F4A7C15ULL ^ (unsigned long long) atol(argv[2]);
	nfiles = argc - 3;
	files = calloc(nfiles, sizeof(Buf));
	for (int i = 0; i < nfiles; i++)
		files[i] = load(argv[3 + i]);

	/* every corpus file as is */
	for (int i = 0; i < nfiles; i++)
	{
		ImgRequest	rq;

		random_request(&rq);
		run_one(files[i].d, files[i].len, &rq, &ok);
	}
	for (long it = 0; it < iterations; it++)
	{
		const Buf  *src = &files[rnd(nfiles)];
		Buf			b;
		ImgRequest	rq;

		b.len = src->len;
		b.d = malloc(b.len ? b.len : 1);
		memcpy(b.d, src->d, b.len);
		mutate(&b, &files[rnd(nfiles)]);
		random_request(&rq);
		run_one(b.d, b.len, &rq, &ok);
		free(b.d);
	}
	for (int i = 0; i < nfiles; i++)
		free(files[i].d);
	free(files);
	printf("image_fuzz: %ld mutated inputs, %d transformed successfully\n", iterations, ok);
	return 0;
}
