/*-------------------------------------------------------------------------
 *
 * restapi_image_codec.c
 *	  Decode, orient, resample and encode images for the Storage API's
 *	  image transformations (/storage/v1/render/image/...).
 *
 *	  Formats: JPEG, PNG and WebP only -- formats whose patents have
 *	  expired (baseline JPEG) or that are royalty-free (PNG; WebP with
 *	  Google's patent grant), with permissively licensed libraries
 *	  (libjpeg-turbo: IJG/BSD, libpng: libpng licence, libwebp: BSD).
 *	  AVIF, HEIF/HEIC and JPEG XL are recognised and refused: AVIF and
 *	  HEIC rest on AV1/HEVC, which are subject to patent pools, and none of
 *	  them is needed for compatibility.  Each library is optional at build
 *	  time; a format that is not compiled in is refused with 415.
 *
 *	  Safety inside a PostgreSQL process:
 *	  - libpng and libjpeg report errors through a callback that must not
 *	    return.  Ours records the message in a fixed buffer and longjmps
 *	    (gcc's __builtin_longjmp on MinGW-64, like PostgreSQL itself) to
 *	    the setjmp in the decoding/encoding function, which destroys the
 *	    library state and frees our buffers.  No elog/ereport and no
 *	    CHECK_FOR_INTERRUPTS can run while library frames are on the stack:
 *	    allocations there use MCXT_ALLOC_NO_OOM (a failure becomes a codec
 *	    error) and the callbacks only touch the codec state.  All state that
 *	    changes after setjmp lives in a struct owned by the caller's frame,
 *	    so nothing depends on non-volatile locals after a longjmp.
 *	  - Decompression bombs: the source pixel count is checked against
 *	    max_pixels from the header, before any pixel buffer is allocated;
 *	    libpng's ancillary-chunk memory and count and libjpeg's working
 *	    memory and scan count are bounded; output is at most max_dim on
 *	    each side.
 *	  - Our own loops (resampling) run outside library frames and check
 *	    for interrupts.
 *
 *	  Pipeline: decode to 8-bit RGBA -> pick the output size and the
 *	  source region (resize mode, EXIF orientation of JPEGs) -> optional
 *	  integer area-averaging reduction (alpha-weighted) -> separable
 *	  Lanczos-3 resampling on premultiplied alpha, streaming through a ring
 *	  of rows -> apply the orientation -> encode.  JPEG decoding uses
 *	  libjpeg's DCT scaling (1/2, 1/4, 1/8) when the output is small.
 *	  Metadata (EXIF, ICC profiles, text chunks) is not copied.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_image_codec.c
 *
 *-------------------------------------------------------------------------
 */
#ifdef RESTAPI_IMAGE_STANDALONE
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef uint8_t uint8;
typedef uint16_t uint16;
typedef uint32_t uint32;
typedef uint64_t uint64;
typedef int64_t int64;
#define Min(a, b)	((a) < (b) ? (a) : (b))
#define Max(a, b)	((a) > (b) ? (a) : (b))
#define img_alloc(n)		malloc(n)
#define img_realloc(p, n)	realloc((p), (n))
#define img_free(p)			free(p)
#define IMG_CHECK_FOR_INTERRUPTS()	((void) 0)
#define strlcpy_(d, s, n)	snprintf((d), (n), "%s", (s))
#else
#include "postgres.h"
#include "miscadmin.h"
#include "utils/memutils.h"
#define img_alloc(n) \
	MemoryContextAllocExtended(CurrentMemoryContext, (n), MCXT_ALLOC_HUGE | MCXT_ALLOC_NO_OOM)
#define img_realloc(p, n) \
	repalloc_extended((p), (n), MCXT_ALLOC_HUGE | MCXT_ALLOC_NO_OOM)
#define img_free(p)			pfree(p)
#define IMG_CHECK_FOR_INTERRUPTS()	CHECK_FOR_INTERRUPTS()
#define strlcpy_(d, s, n)	strlcpy((d), (s), (n))
#endif

#include <math.h>
#include <stdio.h>
#include <setjmp.h>

#ifdef HAVE_RESTAPI_PNG
#include <png.h>
#endif
#ifdef HAVE_RESTAPI_JPEG
#include <jpeglib.h>
#include <jerror.h>
#endif
#ifdef HAVE_RESTAPI_WEBP
#include <webp/decode.h>
#include <webp/encode.h>
#endif

#include "restapi_image_codec.h"

#define IMG_PI		3.14159265358979323846
/* largest side libpng may report (PNG allows 2^31-1) */
#define IMG_MAX_SIDE	65535
#define IMG_MAX_JPEG_SCANS	1000
#define IMG_MAX_JPEG_WARNINGS	1000

/*
 * setjmp/longjmp for library error callbacks.  MinGW-64's setjmp has
 * problems unwinding through foreign frames; PostgreSQL uses gcc's
 * builtins there (see c.h), and so do we.
 */
#if defined(__MINGW64__)
typedef void *img_jmp_buf[5];
#define IMG_SETJMP(b)	__builtin_setjmp(b)
#define IMG_LONGJMP(b)	__builtin_longjmp((b), 1)
#else
typedef jmp_buf img_jmp_buf;
#define IMG_SETJMP(b)	setjmp(b)
#define IMG_LONGJMP(b)	longjmp((b), 1)
#endif

typedef struct Image
{
	int			w;
	int			h;
	uint8	   *px;				/* RGBA, w * h * 4 */
	bool		alpha;			/* may contain alpha < 255 */
} Image;

/* error helpers */
static void
set_err(ImgResult *res, int status, const char *code, const char *msg)
{
	res->status = status;
	res->code = code;
	strlcpy_(res->message, msg, sizeof(res->message));
}

#define ERR_CORRUPT(res, m)		set_err((res), 422, "InvalidImage", (m))
#define ERR_TOO_LARGE(res, m)	set_err((res), 413, "ImageTooLarge", (m))
#define ERR_UNSUPPORTED(res, m)	set_err((res), 415, "UnsupportedImageFormat", (m))
#define ERR_INTERNAL(res, m)	set_err((res), 500, "InternalError", (m))

static void
img_free_px(Image *im)
{
	if (im->px)
		img_free(im->px);
	im->px = NULL;
}

/* w * h * 4 bytes, or NULL; sizes are checked by the callers */
static uint8 *
alloc_px(int w, int h)
{
	return (uint8 *) img_alloc((size_t) w * (size_t) h * 4);
}

#if defined(HAVE_RESTAPI_JPEG) || defined(HAVE_RESTAPI_PNG) || defined(HAVE_RESTAPI_WEBP)
static bool
too_many_pixels(const ImgRequest *rq, int64 w, int64 h, ImgResult *res)
{
	if (w <= 0 || h <= 0)
	{
		ERR_CORRUPT(res, "image has no pixels");
		return true;
	}
	if (w > IMG_MAX_SIDE || h > IMG_MAX_SIDE || w * h > rq->max_pixels)
	{
		char		m[200];

		snprintf(m, sizeof(m),
				 "source image is %lld x %lld pixels, more than the %lld allowed "
				 "(pg_restapi.storage_image_max_megapixels)",
				 (long long) w, (long long) h, (long long) rq->max_pixels);
		ERR_TOO_LARGE(res, m);
		return true;
	}
	return false;
}
#endif

#if defined(HAVE_RESTAPI_PNG) || defined(HAVE_RESTAPI_WEBP)
/* any pixel not fully opaque? */
static bool
has_alpha(const Image *im)
{
	size_t		n = (size_t) im->w * im->h;

	if (!im->alpha)
		return false;
	for (size_t i = 0; i < n; i++)
		if (im->px[i * 4 + 3] != 0xFF)
			return true;
	return false;
}
#endif

/* ----------------------------------------------------------------
 * Format detection
 * ---------------------------------------------------------------- */

int
img_sniff(const unsigned char *b, size_t n)
{
	if (n >= 3 && b[0] == 0xFF && b[1] == 0xD8 && b[2] == 0xFF)
		return IMG_FMT_JPEG;
	if (n >= 8 && memcmp(b, "\x89PNG\r\n\x1a\n", 8) == 0)
		return IMG_FMT_PNG;
	if (n >= 12 && memcmp(b, "RIFF", 4) == 0 && memcmp(b + 8, "WEBP", 4) == 0)
		return IMG_FMT_WEBP;
	if (n >= 6 && (memcmp(b, "GIF87a", 6) == 0 || memcmp(b, "GIF89a", 6) == 0))
		return IMG_FMT_GIF;
	if (n >= 2 && b[0] == 0xFF && b[1] == 0x0A)
		return IMG_FMT_JXL;
	if (n >= 12 && memcmp(b, "\0\0\0\x0CJXL \r\n\x87\n", 12) == 0)
		return IMG_FMT_JXL;
	if (n >= 12 && memcmp(b + 4, "ftyp", 4) == 0)
	{
		/* ISO base media file: major and compatible brands */
		uint32		boxlen = ((uint32) b[0] << 24) | ((uint32) b[1] << 16) |
			((uint32) b[2] << 8) | b[3];
		size_t		end = Min((size_t) boxlen, n);
		bool		heif = false;

		for (size_t i = 8; i + 4 <= end; i += (i == 8 ? 8 : 4))
		{
			const unsigned char *br = b + i;

			if (memcmp(br, "avif", 4) == 0 || memcmp(br, "avis", 4) == 0)
				return IMG_FMT_AVIF;
			if (memcmp(br, "heic", 4) == 0 || memcmp(br, "heix", 4) == 0 ||
				memcmp(br, "hevc", 4) == 0 || memcmp(br, "hevx", 4) == 0 ||
				memcmp(br, "heim", 4) == 0 || memcmp(br, "heis", 4) == 0 ||
				memcmp(br, "mif1", 4) == 0 || memcmp(br, "msf1", 4) == 0)
				heif = true;
		}
		if (heif)
			return IMG_FMT_HEIF;
		return IMG_FMT_UNKNOWN;
	}
	if (n >= 2 && b[0] == 'B' && b[1] == 'M')
		return IMG_FMT_BMP;
	if (n >= 4 && (memcmp(b, "II*\0", 4) == 0 || memcmp(b, "MM\0*", 4) == 0))
		return IMG_FMT_TIFF;
	{
		size_t		i = 0;

		while (i < n && i < 256 && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' ||
									b[i] == '\n' || b[i] == 0xEF || b[i] == 0xBB || b[i] == 0xBF))
			i++;
		if (n - i >= 5 && (memcmp(b + i, "<?xml", 5) == 0 || memcmp(b + i, "<svg", 4) == 0))
			return IMG_FMT_SVG;
	}
	return IMG_FMT_UNKNOWN;
}

int
img_format_available(int fmt)
{
	switch (fmt)
	{
#ifdef HAVE_RESTAPI_JPEG
		case IMG_FMT_JPEG:
			return 1;
#endif
#ifdef HAVE_RESTAPI_PNG
		case IMG_FMT_PNG:
			return 1;
#endif
#ifdef HAVE_RESTAPI_WEBP
		case IMG_FMT_WEBP:
			return 1;
#endif
		default:
			return 0;
	}
}

const char *
img_format_name(int fmt)
{
	switch (fmt)
	{
		case IMG_FMT_JPEG:
			return "JPEG";
		case IMG_FMT_PNG:
			return "PNG";
		case IMG_FMT_WEBP:
			return "WebP";
		case IMG_FMT_GIF:
			return "GIF";
		case IMG_FMT_AVIF:
			return "AVIF";
		case IMG_FMT_HEIF:
			return "HEIF/HEIC";
		case IMG_FMT_JXL:
			return "JPEG XL";
		case IMG_FMT_BMP:
			return "BMP";
		case IMG_FMT_TIFF:
			return "TIFF";
		case IMG_FMT_SVG:
			return "SVG";
		default:
			return "unknown";
	}
}

const char *
img_format_mime(int fmt)
{
	switch (fmt)
	{
		case IMG_FMT_JPEG:
			return "image/jpeg";
		case IMG_FMT_PNG:
			return "image/png";
		case IMG_FMT_WEBP:
			return "image/webp";
		default:
			return "application/octet-stream";
	}
}

#if defined(HAVE_RESTAPI_PNG) || defined(HAVE_RESTAPI_JPEG)
/* ----------------------------------------------------------------
 * Growable output buffer (used from library callbacks: never errors)
 * ---------------------------------------------------------------- */

typedef struct OutBuf
{
	uint8	   *data;
	size_t		len;
	size_t		cap;
} OutBuf;

static bool
outbuf_reserve(OutBuf *o, size_t extra)
{
	size_t		need = o->len + extra;
	size_t		cap;
	uint8	   *p;

	if (need < o->len)
		return false;
	if (need <= o->cap)
		return true;
	cap = Max(need, Max(o->cap * 2, (size_t) 64 * 1024));
	p = o->data ? img_realloc(o->data, cap) : img_alloc(cap);
	if (p == NULL)
		return false;
	o->data = p;
	o->cap = cap;
	return true;
}

static void
outbuf_free(OutBuf *o)
{
	if (o->data)
		img_free(o->data);
	o->data = NULL;
	o->len = o->cap = 0;
}
#endif

/* ----------------------------------------------------------------
 * PNG
 * ---------------------------------------------------------------- */
#ifdef HAVE_RESTAPI_PNG

typedef struct PngCodec
{
	img_jmp_buf jb;
	png_structp png;
	png_infop	info;
	const uint8 *src;
	size_t		srclen;
	size_t		pos;
	uint8	   *px;
	png_bytep  *rows;
	uint8	   *line;
	OutBuf		out;
	int			status;			/* error status when not 422 */
	char		msg[256];
} PngCodec;

static void
png_err_cb(png_structp png, png_const_charp m)
{
	PngCodec   *c = (PngCodec *) png_get_error_ptr(png);

	if (c->msg[0] == '\0')
		snprintf(c->msg, sizeof(c->msg), "invalid PNG: %s", m ? m : "error");
	IMG_LONGJMP(c->jb);
}

static void
png_warn_cb(png_structp png, png_const_charp m)
{
	(void) png;
	(void) m;
}

static void
png_read_cb(png_structp png, png_bytep data, size_t n)
{
	PngCodec   *c = (PngCodec *) png_get_io_ptr(png);

	if (n > c->srclen - c->pos)
		png_error(png, "truncated file");
	memcpy(data, c->src + c->pos, n);
	c->pos += n;
}

static void
png_decode_inner(PngCodec *c, const ImgRequest *rq, Image *im, ImgResult *res)
{
	png_uint_32 w,
				h;
	int			depth,
				ctype,
				interlace;
	bool		trns;

	c->png = png_create_read_struct(PNG_LIBPNG_VER_STRING, c, png_err_cb, png_warn_cb);
	if (c->png == NULL)
	{
		snprintf(c->msg, sizeof(c->msg), "out of memory");
		c->status = 500;
		IMG_LONGJMP(c->jb);
	}
	c->info = png_create_info_struct(c->png);
	if (c->info == NULL)
		png_error(c->png, "out of memory");
	png_set_user_limits(c->png, IMG_MAX_SIDE, IMG_MAX_SIDE);
	png_set_chunk_cache_max(c->png, 128);
	png_set_chunk_malloc_max(c->png, 4 * 1024 * 1024);
	png_set_read_fn(c->png, c, png_read_cb);
	png_read_info(c->png, c->info);
	png_get_IHDR(c->png, c->info, &w, &h, &depth, &ctype, &interlace, NULL, NULL);
	if (too_many_pixels(rq, w, h, res))
	{
		c->status = res->status;
		strlcpy_(c->msg, res->message, sizeof(c->msg));
		IMG_LONGJMP(c->jb);
	}

	trns = png_get_valid(c->png, c->info, PNG_INFO_tRNS) != 0;
	if (ctype == PNG_COLOR_TYPE_PALETTE)
		png_set_palette_to_rgb(c->png);
	if (ctype == PNG_COLOR_TYPE_GRAY && depth < 8)
		png_set_expand_gray_1_2_4_to_8(c->png);
	if (trns)
		png_set_tRNS_to_alpha(c->png);
	if (depth == 16)
		png_set_strip_16(c->png);
	if (ctype == PNG_COLOR_TYPE_GRAY || ctype == PNG_COLOR_TYPE_GRAY_ALPHA)
		png_set_gray_to_rgb(c->png);
	if (!(ctype & PNG_COLOR_MASK_ALPHA) && !trns)
		png_set_filler(c->png, 0xFF, PNG_FILLER_AFTER);
	(void) png_set_interlace_handling(c->png);
	png_read_update_info(c->png, c->info);
	if (png_get_rowbytes(c->png, c->info) != (size_t) w * 4)
		png_error(c->png, "unexpected row size");

	c->px = alloc_px((int) w, (int) h);
	c->rows = (png_bytep *) img_alloc(sizeof(png_bytep) * h);
	if (c->px == NULL || c->rows == NULL)
	{
		snprintf(c->msg, sizeof(c->msg), "out of memory decoding PNG");
		c->status = 500;
		IMG_LONGJMP(c->jb);
	}
	/* rows libpng leaves out after a benign error must not show old memory */
	memset(c->px, 0, (size_t) w * h * 4);
	for (png_uint_32 y = 0; y < h; y++)
		c->rows[y] = c->px + (size_t) y * w * 4;
	png_read_image(c->png, c->rows);
	/* the end chunks (and trailing data) do not matter */

	im->w = (int) w;
	im->h = (int) h;
	im->alpha = (ctype & PNG_COLOR_MASK_ALPHA) || trns;
}

static bool
png_decode(PngCodec *c, const uint8 *src, size_t len, const ImgRequest *rq,
		   Image *im, ImgResult *res)
{
	memset(c, 0, sizeof(*c));
	c->src = src;
	c->srclen = len;
	if (IMG_SETJMP(c->jb) == 0)
	{
		png_decode_inner(c, rq, im, res);
		png_destroy_read_struct(&c->png, &c->info, NULL);
		img_free(c->rows);
		im->px = c->px;
		return true;
	}
	/* error: from a libpng callback or from png_decode_inner */
	if (c->png)
		png_destroy_read_struct(&c->png, c->info ? &c->info : NULL, NULL);
	if (c->rows)
		img_free(c->rows);
	if (c->px)
		img_free(c->px);
	if (c->status == 413)
		ERR_TOO_LARGE(res, c->msg);
	else if (c->status == 500)
		ERR_INTERNAL(res, c->msg);
	else
		ERR_CORRUPT(res, c->msg[0] ? c->msg : "invalid PNG");
	return false;
}

static void
png_write_cb(png_structp png, png_bytep data, size_t n)
{
	PngCodec   *c = (PngCodec *) png_get_io_ptr(png);

	if (!outbuf_reserve(&c->out, n))
	{
		c->status = 500;
		png_error(png, "out of memory");
	}
	memcpy(c->out.data + c->out.len, data, n);
	c->out.len += n;
}

static void
png_flush_cb(png_structp png)
{
	(void) png;
}

static void
png_encode_inner(PngCodec *c, const Image *im)
{
	bool		alpha = has_alpha(im);

	c->png = png_create_write_struct(PNG_LIBPNG_VER_STRING, c, png_err_cb, png_warn_cb);
	if (c->png == NULL)
	{
		c->status = 500;
		IMG_LONGJMP(c->jb);
	}
	c->info = png_create_info_struct(c->png);
	if (c->info == NULL)
		png_error(c->png, "out of memory");
	png_set_write_fn(c->png, c, png_write_cb, png_flush_cb);
	png_set_compression_level(c->png, 6);
	png_set_IHDR(c->png, c->info, im->w, im->h, 8,
				 alpha ? PNG_COLOR_TYPE_RGB_ALPHA : PNG_COLOR_TYPE_RGB,
				 PNG_INTERLACE_NONE, PNG_COMPRESSION_TYPE_DEFAULT, PNG_FILTER_TYPE_DEFAULT);
	png_write_info(c->png, c->info);
	if (!alpha)
	{
		c->line = img_alloc((size_t) im->w * 3);
		if (c->line == NULL)
		{
			c->status = 500;
			png_error(c->png, "out of memory");
		}
	}
	for (int y = 0; y < im->h; y++)
	{
		const uint8 *row = im->px + (size_t) y * im->w * 4;

		if (alpha)
			png_write_row(c->png, (png_const_bytep) row);
		else
		{
			for (int x = 0; x < im->w; x++)
				memcpy(c->line + x * 3, row + x * 4, 3);
			png_write_row(c->png, c->line);
		}
	}
	png_write_end(c->png, NULL);
}

static bool
png_encode(PngCodec *c, const Image *im, ImgResult *res)
{
	memset(c, 0, sizeof(*c));
	if (IMG_SETJMP(c->jb) == 0)
	{
		png_encode_inner(c, im);
		png_destroy_write_struct(&c->png, &c->info);
		if (c->line)
			img_free(c->line);
		res->data = c->out.data;
		res->len = c->out.len;
		return true;
	}
	if (c->png)
		png_destroy_write_struct(&c->png, c->info ? &c->info : NULL);
	if (c->line)
		img_free(c->line);
	outbuf_free(&c->out);
	ERR_INTERNAL(res, c->msg[0] ? c->msg : "could not encode PNG");
	return false;
}
#endif							/* HAVE_RESTAPI_PNG */

/* ----------------------------------------------------------------
 * JPEG
 * ---------------------------------------------------------------- */
#ifdef HAVE_RESTAPI_JPEG

typedef struct JpegCodec
{
	img_jmp_buf jb;
	struct jpeg_error_mgr err;
	struct jpeg_source_mgr srcmgr;
	struct jpeg_destination_mgr dstmgr;
	struct jpeg_progress_mgr progress;
	struct jpeg_decompress_struct d;
	struct jpeg_compress_struct cc;
	bool		d_created;
	bool		c_created;
	int			warnings;
	uint8	   *px;
	uint8	   *line;
	OutBuf		out;
	int			status;
	char		msg[256];
} JpegCodec;

/* the codec struct holds the error manager: find it from cinfo */
#define JCODEC(cinfo)	((JpegCodec *) ((cinfo)->client_data))

static void
jpeg_error_exit_cb(j_common_ptr cinfo)
{
	JpegCodec  *c = JCODEC(cinfo);
	char		buf[JMSG_LENGTH_MAX];

	if (c->msg[0] == '\0')
	{
		(*cinfo->err->format_message) (cinfo, buf);
		snprintf(c->msg, sizeof(c->msg), "invalid JPEG: %s", buf);
	}
	IMG_LONGJMP(c->jb);
}

static void
jpeg_output_message_cb(j_common_ptr cinfo)
{
	(void) cinfo;
}

static void
jpeg_emit_message_cb(j_common_ptr cinfo, int level)
{
	JpegCodec  *c = JCODEC(cinfo);

	/*
	 * level -1: corrupt-data warning (libjpeg substitutes zero data and
	 * goes on, like browsers); >= 0: trace messages.  Too many warnings
	 * mean garbage that is only slow to decode.
	 */
	if (level >= 0)
		return;
	if (++c->warnings > IMG_MAX_JPEG_WARNINGS)
	{
		char		buf[JMSG_LENGTH_MAX];

		(*cinfo->err->format_message) (cinfo, buf);
		snprintf(c->msg, sizeof(c->msg), "invalid JPEG: %s", buf);
		IMG_LONGJMP(c->jb);
	}
}

static void
jpeg_progress_cb(j_common_ptr cinfo)
{
	JpegCodec  *c = JCODEC(cinfo);

	/* progressive JPEGs with very many scans take quadratic time */
	if (cinfo->is_decompressor &&
		((j_decompress_ptr) cinfo)->input_scan_number > IMG_MAX_JPEG_SCANS)
	{
		snprintf(c->msg, sizeof(c->msg), "invalid JPEG: more than %d scans",
				 IMG_MAX_JPEG_SCANS);
		IMG_LONGJMP(c->jb);
	}
}

/* memory source (not jpeg_mem_src: not in every libjpeg) */
static void
jsrc_init(j_decompress_ptr cinfo)
{
	(void) cinfo;
}

static boolean
jsrc_fill(j_decompress_ptr cinfo)
{
	JpegCodec  *c = JCODEC(cinfo);

	/* all data was handed over at once: this is the end of the file */
	snprintf(c->msg, sizeof(c->msg), "invalid JPEG: truncated file");
	IMG_LONGJMP(c->jb);
	return FALSE;				/* not reached */
}

static void
jsrc_skip(j_decompress_ptr cinfo, long n)
{
	struct jpeg_source_mgr *s = cinfo->src;

	if (n <= 0)
		return;
	if ((size_t) n > s->bytes_in_buffer)
		(void) jsrc_fill(cinfo);
	s->next_input_byte += n;
	s->bytes_in_buffer -= n;
}

static void
jsrc_term(j_decompress_ptr cinfo)
{
	(void) cinfo;
}

/* EXIF orientation (1..8) from a saved APP1 marker; 1 if none */
static int
exif_orientation(j_decompress_ptr d)
{
	for (jpeg_saved_marker_ptr m = d->marker_list; m; m = m->next)
	{
		const uint8 *p = m->data;
		size_t		n = m->data_length;
		bool		le;
		uint32		ifd,
					cnt;

#define RD16(q) (le ? (uint32) ((q)[0] | ((q)[1] << 8)) : (uint32) (((q)[0] << 8) | (q)[1]))
#define RD32(q) (le ? ((uint32) (q)[0] | ((uint32) (q)[1] << 8) | ((uint32) (q)[2] << 16) | ((uint32) (q)[3] << 24)) \
					: (((uint32) (q)[0] << 24) | ((uint32) (q)[1] << 16) | ((uint32) (q)[2] << 8) | (uint32) (q)[3]))
		if (m->marker != JPEG_APP0 + 1 || n < 14 || memcmp(p, "Exif\0\0", 6) != 0)
			continue;
		p += 6;
		n -= 6;
		if (memcmp(p, "II*\0", 4) == 0)
			le = true;
		else if (memcmp(p, "MM\0*", 4) == 0)
			le = false;
		else
			return 1;
		ifd = RD32(p + 4);
		if (ifd < 8 || ifd > n - 2)
			return 1;
		cnt = RD16(p + ifd);
		for (uint32 i = 0; i < cnt; i++)
		{
			size_t		e = (size_t) ifd + 2 + (size_t) i * 12;

			if (e + 12 > n)
				return 1;
			if (RD16(p + e) == 0x0112)
			{
				uint32		type = RD16(p + e + 2);
				uint32		v = RD16(p + e + 8);

				return (type == 3 && v >= 1 && v <= 8) ? (int) v : 1;
			}
		}
		return 1;
#undef RD16
#undef RD32
	}
	return 1;
}

static void
jpeg_setup_common(JpegCodec *c, j_common_ptr cinfo)
{
	cinfo->err = jpeg_std_error(&c->err);
	c->err.error_exit = jpeg_error_exit_cb;
	c->err.output_message = jpeg_output_message_cb;
	c->err.emit_message = jpeg_emit_message_cb;
	cinfo->client_data = c;
}

typedef int (*JpegScaleFn) (void *arg, int w, int h, int orientation);

static void
jpeg_decode_inner(JpegCodec *c, const uint8 *src, size_t len, const ImgRequest *rq,
				  JpegScaleFn scale_fn, void *scale_arg, Image *im, ImgResult *res,
				  int *orientation)
{
	j_decompress_ptr d = &c->d;
	int			ncomp;
	size_t		ow;

	jpeg_setup_common(c, (j_common_ptr) d);
	c->d_created = true;		/* jpeg_destroy copes with a failed create */
	jpeg_create_decompress(d);
	d->client_data = c;			/* jpeg_create_decompress clears it */
	/* bound working memory (coefficient buffers of progressive JPEGs) */
	d->mem->max_memory_to_use = (long) Min((int64) rq->max_pixels * 8 + 64 * 1024 * 1024,
										   (int64) 1024 * 1024 * 1024);
	c->progress.progress_monitor = jpeg_progress_cb;
	d->progress = &c->progress;

	c->srcmgr.init_source = jsrc_init;
	c->srcmgr.fill_input_buffer = jsrc_fill;
	c->srcmgr.skip_input_data = jsrc_skip;
	c->srcmgr.resync_to_restart = jpeg_resync_to_restart;
	c->srcmgr.term_source = jsrc_term;
	c->srcmgr.next_input_byte = src;
	c->srcmgr.bytes_in_buffer = len;
	d->src = &c->srcmgr;

	jpeg_save_markers(d, JPEG_APP0 + 1, 0xFFFF);
	(void) jpeg_read_header(d, TRUE);
	if (too_many_pixels(rq, d->image_width, d->image_height, res))
	{
		c->status = res->status;
		strlcpy_(c->msg, res->message, sizeof(c->msg));
		IMG_LONGJMP(c->jb);
	}
	*orientation = exif_orientation(d);

	switch (d->jpeg_color_space)
	{
		case JCS_GRAYSCALE:
			d->out_color_space = JCS_GRAYSCALE;
			break;
		case JCS_CMYK:
		case JCS_YCCK:
			d->out_color_space = JCS_CMYK;
			break;
		default:
			d->out_color_space = JCS_RGB;
			break;
	}
	d->scale_num = 1;
	d->scale_denom = scale_fn(scale_arg, (int) d->image_width, (int) d->image_height,
							  *orientation);
	jpeg_start_decompress(d);
	ncomp = d->output_components;
	ow = d->output_width;
	if ((ncomp != 1 && ncomp != 3 && ncomp != 4) || ow == 0 || d->output_height == 0 ||
		ow > d->image_width || d->output_height > d->image_height)
	{
		snprintf(c->msg, sizeof(c->msg), "invalid JPEG: unsupported colour layout");
		IMG_LONGJMP(c->jb);
	}
	c->px = alloc_px((int) ow, (int) d->output_height);
	c->line = img_alloc(ow * ncomp);
	if (c->px == NULL || c->line == NULL)
	{
		snprintf(c->msg, sizeof(c->msg), "out of memory decoding JPEG");
		c->status = 500;
		IMG_LONGJMP(c->jb);
	}
	while (d->output_scanline < d->output_height)
	{
		JSAMPROW	row = c->line;
		uint8	   *o = c->px + (size_t) d->output_scanline * ow * 4;

		if (jpeg_read_scanlines(d, &row, 1) != 1)
		{
			snprintf(c->msg, sizeof(c->msg), "invalid JPEG: truncated file");
			IMG_LONGJMP(c->jb);
		}
		for (size_t x = 0; x < ow; x++, o += 4)
		{
			const uint8 *s = c->line + x * ncomp;

			if (ncomp == 1)
				o[0] = o[1] = o[2] = s[0];
			else if (ncomp == 3)
				memcpy(o, s, 3);
			else
			{
				/* Adobe CMYK is stored inverted */
				unsigned	cc = s[0],
							m = s[1],
							yy = s[2],
							k = s[3];

				if (!d->saw_Adobe_marker)
				{
					cc = 255 - cc;
					m = 255 - m;
					yy = 255 - yy;
					k = 255 - k;
				}
				o[0] = (uint8) ((cc * k + 127) / 255);
				o[1] = (uint8) ((m * k + 127) / 255);
				o[2] = (uint8) ((yy * k + 127) / 255);
			}
			o[3] = 0xFF;
		}
	}
	/* no jpeg_finish_decompress: trailing data does not matter */
	im->w = (int) ow;
	im->h = (int) d->output_height;
	im->alpha = false;
}

static bool
jpeg_decode(JpegCodec *c, const uint8 *src, size_t len, const ImgRequest *rq,
			JpegScaleFn scale_fn, void *scale_arg, Image *im, ImgResult *res, int *orientation)
{
	memset(c, 0, sizeof(*c));
	if (IMG_SETJMP(c->jb) == 0)
	{
		jpeg_decode_inner(c, src, len, rq, scale_fn, scale_arg, im, res, orientation);
		jpeg_destroy_decompress(&c->d);
		img_free(c->line);
		im->px = c->px;
		return true;
	}
	if (c->d_created)
		jpeg_destroy_decompress(&c->d);
	if (c->line)
		img_free(c->line);
	if (c->px)
		img_free(c->px);
	if (c->status == 413)
		ERR_TOO_LARGE(res, c->msg);
	else if (c->status == 500)
		ERR_INTERNAL(res, c->msg);
	else
		ERR_CORRUPT(res, c->msg[0] ? c->msg : "invalid JPEG");
	return false;
}

/* memory destination */
#define JDST_CHUNK	(64 * 1024)

static void
jdst_init(j_compress_ptr cinfo)
{
	JpegCodec  *c = JCODEC(cinfo);

	if (!outbuf_reserve(&c->out, JDST_CHUNK))
	{
		c->status = 500;
		snprintf(c->msg, sizeof(c->msg), "out of memory");
		IMG_LONGJMP(c->jb);
	}
	cinfo->dest->next_output_byte = c->out.data;
	cinfo->dest->free_in_buffer = c->out.cap;
}

static boolean
jdst_empty(j_compress_ptr cinfo)
{
	JpegCodec  *c = JCODEC(cinfo);

	/* the whole buffer is full */
	c->out.len = c->out.cap;
	if (!outbuf_reserve(&c->out, JDST_CHUNK))
	{
		c->status = 500;
		snprintf(c->msg, sizeof(c->msg), "out of memory");
		IMG_LONGJMP(c->jb);
	}
	cinfo->dest->next_output_byte = c->out.data + c->out.len;
	cinfo->dest->free_in_buffer = c->out.cap - c->out.len;
	return TRUE;
}

static void
jdst_term(j_compress_ptr cinfo)
{
	JpegCodec  *c = JCODEC(cinfo);

	c->out.len = c->out.cap - cinfo->dest->free_in_buffer;
}

static void
jpeg_encode_inner(JpegCodec *c, const Image *im, int quality)
{
	j_compress_ptr cc = &c->cc;

	jpeg_setup_common(c, (j_common_ptr) cc);
	c->c_created = true;
	jpeg_create_compress(cc);
	cc->client_data = c;
	c->dstmgr.init_destination = jdst_init;
	c->dstmgr.empty_output_buffer = jdst_empty;
	c->dstmgr.term_destination = jdst_term;
	cc->dest = &c->dstmgr;
	cc->image_width = im->w;
	cc->image_height = im->h;
	cc->input_components = 3;
	cc->in_color_space = JCS_RGB;
	jpeg_set_defaults(cc);
	jpeg_set_quality(cc, quality, TRUE);
	cc->optimize_coding = TRUE;
	c->line = img_alloc((size_t) im->w * 3);
	if (c->line == NULL)
	{
		c->status = 500;
		snprintf(c->msg, sizeof(c->msg), "out of memory");
		IMG_LONGJMP(c->jb);
	}
	jpeg_start_compress(cc, TRUE);
	while (cc->next_scanline < cc->image_height)
	{
		const uint8 *s = im->px + (size_t) cc->next_scanline * im->w * 4;
		JSAMPROW	row = c->line;

		/* flatten transparency onto white */
		for (int x = 0; x < im->w; x++, s += 4)
			for (int k = 0; k < 3; k++)
				c->line[x * 3 + k] = (uint8) ((s[k] * s[3] + 255 * (255 - s[3]) + 127) / 255);
		(void) jpeg_write_scanlines(cc, &row, 1);
	}
	jpeg_finish_compress(cc);
}

static bool
jpeg_encode(JpegCodec *c, const Image *im, int quality, ImgResult *res)
{
	memset(c, 0, sizeof(*c));
	if (IMG_SETJMP(c->jb) == 0)
	{
		jpeg_encode_inner(c, im, quality);
		jpeg_destroy_compress(&c->cc);
		img_free(c->line);
		res->data = c->out.data;
		res->len = c->out.len;
		return true;
	}
	if (c->c_created)
		jpeg_destroy_compress(&c->cc);
	if (c->line)
		img_free(c->line);
	outbuf_free(&c->out);
	ERR_INTERNAL(res, c->msg[0] ? c->msg : "could not encode JPEG");
	return false;
}
#endif							/* HAVE_RESTAPI_JPEG */

/* ----------------------------------------------------------------
 * WebP (no longjmp: plain return codes)
 * ---------------------------------------------------------------- */
#ifdef HAVE_RESTAPI_WEBP

static bool
webp_decode(const uint8 *src, size_t len, const ImgRequest *rq, Image *im, ImgResult *res)
{
	WebPBitstreamFeatures f;
	size_t		size;

	if (WebPGetFeatures(src, len, &f) != VP8_STATUS_OK)
	{
		ERR_CORRUPT(res, "invalid WebP image");
		return false;
	}
	if (f.has_animation)
	{
		ERR_UNSUPPORTED(res, "animated WebP images cannot be transformed");
		return false;
	}
	if (too_many_pixels(rq, f.width, f.height, res))
		return false;
	size = (size_t) f.width * f.height * 4;
	im->px = alloc_px(f.width, f.height);
	if (im->px == NULL)
	{
		ERR_INTERNAL(res, "out of memory decoding WebP");
		return false;
	}
	if (WebPDecodeRGBAInto(src, len, im->px, size, f.width * 4) == NULL)
	{
		img_free_px(im);
		ERR_CORRUPT(res, "invalid WebP image");
		return false;
	}
	im->w = f.width;
	im->h = f.height;
	im->alpha = f.has_alpha != 0;
	return true;
}

static bool
webp_encode(const Image *im, int quality, ImgResult *res)
{
	uint8_t    *out = NULL;
	size_t		n;

	if (has_alpha(im))
		n = WebPEncodeRGBA(im->px, im->w, im->h, im->w * 4, (float) quality, &out);
	else
	{
		/* opaque: hand over RGB so no alpha plane is written */
		uint8	   *rgb = img_alloc((size_t) im->w * im->h * 3);
		size_t		np = (size_t) im->w * im->h;

		if (rgb == NULL)
		{
			ERR_INTERNAL(res, "out of memory encoding WebP");
			return false;
		}
		for (size_t i = 0; i < np; i++)
			memcpy(rgb + i * 3, im->px + i * 4, 3);
		n = WebPEncodeRGB(rgb, im->w, im->h, im->w * 3, (float) quality, &out);
		img_free(rgb);
	}
	if (n == 0 || out == NULL)
	{
		if (out)
			WebPFree(out);
		ERR_INTERNAL(res, "could not encode WebP");
		return false;
	}
	res->data = img_alloc(n);
	if (res->data == NULL)
	{
		WebPFree(out);
		ERR_INTERNAL(res, "out of memory encoding WebP");
		return false;
	}
	memcpy(res->data, out, n);
	res->len = n;
	WebPFree(out);
	return true;
}
#endif							/* HAVE_RESTAPI_WEBP */

/* ----------------------------------------------------------------
 * Geometry
 *
 * Plan in the displayed (oriented) frame: output size and the source
 * region (continuous pixel-edge coordinates) that maps onto it.
 * ---------------------------------------------------------------- */

typedef struct Plan
{
	int			out_w;
	int			out_h;
	double		rx,
				ry,
				rw,
				rh;
} Plan;

static int
iround_pos(double v)
{
	int			r = (int) floor(v + 0.5);

	return r < 1 ? 1 : r;
}

static void
plan_geometry(const ImgRequest *rq, int sw, int sh, Plan *p)
{
	int			W = rq->width,
				H = rq->height;
	int			md = rq->max_dim;
	double		s;

	p->rx = p->ry = 0;
	p->rw = sw;
	p->rh = sh;
	if (W && H && rq->resize == IMG_RESIZE_FILL)
	{
		/* stretch to exactly W x H */
		p->out_w = W;
		p->out_h = H;
		return;
	}
	if (W && H && rq->resize == IMG_RESIZE_COVER)
	{
		double		cw,
					ch;

		s = Max((double) W / sw, (double) H / sh);
		if (s > 1)
			s = 1;				/* never enlarge */
		cw = Min((double) W, sw * s);
		ch = Min((double) H, sh * s);
		p->out_w = iround_pos(cw);
		p->out_h = iround_pos(ch);
		p->rw = Min((double) sw, p->out_w / s);
		p->rh = Min((double) sh, p->out_h / s);
		p->rx = (sw - p->rw) / 2;
		p->ry = (sh - p->rh) / 2;
		return;
	}
	/* contain, one dimension, or none: keep the aspect ratio */
	if (W && H)
		s = Min((double) W / sw, (double) H / sh);
	else if (W)
		s = (double) W / sw;
	else if (H)
		s = (double) H / sh;
	else
		s = 1;
	if (s > 1)
		s = 1;
	/* and never more than max_dim on either side */
	s = Min(s, Min((double) md / sw, (double) md / sh));
	p->out_w = Min(iround_pos(sw * s), md);
	p->out_h = Min(iround_pos(sh * s), md);
}

/* does the orientation swap width and height? */
#define ORIENT_SWAPS(o)		((o) >= 5)

/*
 * Map a region of the oriented image (size ow x oh after orientation) to
 * raw (stored) coordinates; rw0/rh0 is the raw size.
 */
static void
region_to_raw(int o, double rw0, double rh0, const Plan *p,
			  double *x, double *y, double *w, double *h)
{
	double		u0 = p->rx,
				v0 = p->ry,
				u1 = p->rx + p->rw,
				v1 = p->ry + p->rh;
	double		xa,
				ya,
				xb,
				yb;

	switch (o)
	{
		case 2:
			xa = rw0 - u0; xb = rw0 - u1; ya = v0; yb = v1;
			break;
		case 3:
			xa = rw0 - u0; xb = rw0 - u1; ya = rh0 - v0; yb = rh0 - v1;
			break;
		case 4:
			xa = u0; xb = u1; ya = rh0 - v0; yb = rh0 - v1;
			break;
		case 5:
			xa = v0; xb = v1; ya = u0; yb = u1;
			break;
		case 6:
			xa = v0; xb = v1; ya = rh0 - u0; yb = rh0 - u1;
			break;
		case 7:
			xa = rw0 - v0; xb = rw0 - v1; ya = rh0 - u0; yb = rh0 - u1;
			break;
		case 8:
			xa = rw0 - v0; xb = rw0 - v1; ya = u0; yb = u1;
			break;
		default:
			xa = u0; xb = u1; ya = v0; yb = v1;
			break;
	}
	*x = Min(xa, xb);
	*y = Min(ya, yb);
	*w = fabs(xb - xa);
	*h = fabs(yb - ya);
}

/* Rotate/flip a raw image into display orientation. */
static bool
apply_orientation(Image *im, int o, ImgResult *res)
{
	int			dw = im->w,
				dh = im->h;
	int			ow = ORIENT_SWAPS(o) ? dh : dw;
	int			oh = ORIENT_SWAPS(o) ? dw : dh;
	uint8	   *out;
	const uint32 *s;
	uint32	   *d;

	if (o <= 1 || o > 8)
		return true;
	out = alloc_px(ow, oh);
	if (out == NULL)
	{
		ERR_INTERNAL(res, "out of memory");
		return false;
	}
	s = (const uint32 *) im->px;
	d = (uint32 *) out;
	for (int v = 0; v < oh; v++)
		for (int u = 0; u < ow; u++)
		{
			int			x,
						y;

			switch (o)
			{
				case 2: x = dw - 1 - u; y = v; break;
				case 3: x = dw - 1 - u; y = dh - 1 - v; break;
				case 4: x = u; y = dh - 1 - v; break;
				case 5: x = v; y = u; break;
				case 6: x = v; y = dh - 1 - u; break;
				case 7: x = dw - 1 - v; y = dh - 1 - u; break;
				default: x = dw - 1 - v; y = u; break;	/* 8 */
			}
			d[(size_t) v * ow + u] = s[(size_t) y * dw + x];
		}
	img_free(im->px);
	im->px = out;
	im->w = ow;
	im->h = oh;
	return true;
}

/* ----------------------------------------------------------------
 * Resampling
 * ---------------------------------------------------------------- */

/* Alpha-weighted k x k area average, in place. */
static bool
box_reduce(Image *im, int kx, int ky, ImgResult *res)
{
	int			ow = (im->w + kx - 1) / kx;
	int			oh = (im->h + ky - 1) / ky;
	uint64	   *acc = img_alloc(sizeof(uint64) * 4 * (size_t) ow);

	if (acc == NULL)
	{
		ERR_INTERNAL(res, "out of memory");
		return false;
	}
	for (int oy = 0; oy < oh; oy++)
	{
		int			y0 = oy * ky,
					y1 = Min(im->h, y0 + ky);
		uint8	   *o = im->px + (size_t) oy * ow * 4;

		if ((oy & 31) == 0)
			IMG_CHECK_FOR_INTERRUPTS();
		memset(acc, 0, sizeof(uint64) * 4 * (size_t) ow);
		for (int y = y0; y < y1; y++)
		{
			const uint8 *p = im->px + (size_t) y * im->w * 4;
			int			ox = 0,
						cnt = 0;

			for (int x = 0; x < im->w; x++, p += 4)
			{
				uint64		a = p[3];
				uint64	   *q = acc + (size_t) ox * 4;

				q[0] += p[0] * a;
				q[1] += p[1] * a;
				q[2] += p[2] * a;
				q[3] += a;
				if (++cnt == kx)
				{
					cnt = 0;
					ox++;
				}
			}
		}
		/* row oy of the output lies before the next block of input rows */
		for (int ox = 0; ox < ow; ox++)
		{
			uint64	   *q = acc + (size_t) ox * 4;
			uint64		n = (uint64) (Min(im->w, (ox + 1) * kx) - ox * kx) * (y1 - y0);
			uint64		a = q[3];

			if (a == 0)
				memset(o + ox * 4, 0, 4);
			else
			{
				o[ox * 4 + 0] = (uint8) ((q[0] + a / 2) / a);
				o[ox * 4 + 1] = (uint8) ((q[1] + a / 2) / a);
				o[ox * 4 + 2] = (uint8) ((q[2] + a / 2) / a);
				o[ox * 4 + 3] = (uint8) ((a + n / 2) / n);
			}
		}
	}
	img_free(acc);
	im->w = ow;
	im->h = oh;
	return true;
}

typedef struct Contrib
{
	int		   *start;
	int		   *count;
	float	   *w;
	int			maxn;
} Contrib;

static double
lanczos3(double x)
{
	double		px;

	x = fabs(x);
	if (x < 1e-9)
		return 1.0;
	if (x >= 3.0)
		return 0.0;
	px = IMG_PI * x;
	return 3.0 * sin(px) * sin(px / 3.0) / (px * px);
}

static void
contrib_free(Contrib *c)
{
	if (c->start)
		img_free(c->start);
	if (c->count)
		img_free(c->count);
	if (c->w)
		img_free(c->w);
	memset(c, 0, sizeof(*c));
}

/* Filter taps for dstn outputs from source span [off, off + len) of srcn. */
static bool
make_contrib(int srcn, double off, double len, int dstn, Contrib *c)
{
	double		scale = len / dstn;
	double		fs = Max(scale, 1.0);
	double		support = 3.0 * fs;

	c->maxn = (int) ceil(support) * 2 + 3;
	c->start = img_alloc(sizeof(int) * dstn);
	c->count = img_alloc(sizeof(int) * dstn);
	c->w = img_alloc(sizeof(float) * (size_t) dstn * c->maxn);
	if (!c->start || !c->count || !c->w)
		return false;
	for (int i = 0; i < dstn; i++)
	{
		double		center = off + (i + 0.5) * scale;
		int			lo = (int) floor(center - support);
		int			hi = (int) ceil(center + support);
		float	   *w = c->w + (size_t) i * c->maxn;
		double		sum = 0;
		int			n;

		lo = Max(lo, 0);
		hi = Min(hi, srcn - 1);
		if (hi - lo + 1 > c->maxn)
			hi = lo + c->maxn - 1;
		if (hi < lo)
		{
			/* region outside the image (cannot happen): nearest pixel */
			lo = hi = Min(Max((int) center, 0), srcn - 1);
		}
		n = hi - lo + 1;
		for (int j = 0; j < n; j++)
		{
			double		v = lanczos3((lo + j + 0.5 - center) / fs);

			w[j] = (float) v;
			sum += v;
		}
		if (fabs(sum) < 1e-9)
		{
			int			near = Min(Max((int) floor(center), lo), hi);

			for (int j = 0; j < n; j++)
				w[j] = (lo + j == near) ? 1.0f : 0.0f;
		}
		else
			for (int j = 0; j < n; j++)
				w[j] = (float) (w[j] / sum);
		c->start[i] = lo;
		c->count[i] = n;
	}
	return true;
}

static uint8
clamp8(float v)
{
	if (!(v > 0))
		return 0;
	if (v >= 255)
		return 255;
	return (uint8) (v + 0.5f);
}

/*
 * Resample region (rx, ry, rw, rh) of src to dw x dh.  Lanczos-3 on
 * premultiplied RGBA; the vertical pass streams through a ring of
 * horizontally filtered rows, so memory is O(taps * dw).
 */
static bool
resample(Image *src, double rx, double ry, double rw, double rh, int dw, int dh,
		 Image *dst, ImgResult *res)
{
	Contrib		cx = {0},
				cy = {0};
	float	   *ring = NULL;
	int		   *ring_row = NULL;
	float	   *prow = NULL;
	uint8	   *out = NULL;
	bool		ok = false;
	int			kx = 1,
				ky = 1;
	int			xlo,
				xhi;

	/* big reductions: integer area averaging first, Lanczos for the rest */
	if (rw / dw >= 4)
		kx = (int) (rw / dw / 2);
	if (rh / dh >= 4)
		ky = (int) (rh / dh / 2);
	if (kx > 1 || ky > 1)
	{
		if (!box_reduce(src, kx, ky, res))
			return false;
		rx /= kx;
		rw /= kx;
		ry /= ky;
		rh /= ky;
		rw = Min(rw, src->w - rx);
		rh = Min(rh, src->h - ry);
	}

	out = alloc_px(dw, dh);
	prow = img_alloc(sizeof(float) * 4 * (size_t) src->w);
	if (out == NULL || prow == NULL ||
		!make_contrib(src->w, rx, rw, dw, &cx) || !make_contrib(src->h, ry, rh, dh, &cy))
		goto oom;
	ring = img_alloc(sizeof(float) * 4 * (size_t) dw * cy.maxn);
	ring_row = img_alloc(sizeof(int) * cy.maxn);
	if (ring == NULL || ring_row == NULL)
		goto oom;
	for (int i = 0; i < cy.maxn; i++)
		ring_row[i] = -1;
	/* source columns any tap reads */
	xlo = src->w;
	xhi = 0;
	for (int x = 0; x < dw; x++)
	{
		xlo = Min(xlo, cx.start[x]);
		xhi = Max(xhi, cx.start[x] + cx.count[x]);
	}

	for (int y = 0; y < dh; y++)
	{
		int			s0 = cy.start[y],
					n = cy.count[y];
		const float *wy = cy.w + (size_t) y * cy.maxn;
		uint8	   *o = out + (size_t) y * dw * 4;

		if ((y & 15) == 0)
			IMG_CHECK_FOR_INTERRUPTS();
		/* horizontally filtered source rows s0 .. s0+n-1 */
		for (int r = s0; r < s0 + n; r++)
		{
			int			slot = r % cy.maxn;
			float	   *hr = ring + (size_t) slot * dw * 4;
			const uint8 *sp = src->px + (size_t) r * src->w * 4;

			if (ring_row[slot] == r)
				continue;
			/* premultiply the part of the row the taps read */
			for (int x = xlo; x < xhi; x++)
			{
				float		a = sp[x * 4 + 3];

				prow[x * 4 + 0] = sp[x * 4 + 0] * a * (1.0f / 255);
				prow[x * 4 + 1] = sp[x * 4 + 1] * a * (1.0f / 255);
				prow[x * 4 + 2] = sp[x * 4 + 2] * a * (1.0f / 255);
				prow[x * 4 + 3] = a;
			}
			for (int x = 0; x < dw; x++)
			{
				const float *wx = cx.w + (size_t) x * cx.maxn;
				const float *p = prow + (size_t) cx.start[x] * 4;
				float		a0 = 0,
							a1 = 0,
							a2 = 0,
							a3 = 0;

				for (int k = 0; k < cx.count[x]; k++, p += 4)
				{
					a0 += wx[k] * p[0];
					a1 += wx[k] * p[1];
					a2 += wx[k] * p[2];
					a3 += wx[k] * p[3];
				}
				hr[x * 4 + 0] = a0;
				hr[x * 4 + 1] = a1;
				hr[x * 4 + 2] = a2;
				hr[x * 4 + 3] = a3;
			}
			ring_row[slot] = r;
		}
		for (int x = 0; x < dw; x++)
		{
			float		a0 = 0,
						a1 = 0,
						a2 = 0,
						a3 = 0;

			for (int k = 0; k < n; k++)
			{
				const float *hr = ring + ((size_t) ((s0 + k) % cy.maxn) * dw + x) * 4;

				a0 += wy[k] * hr[0];
				a1 += wy[k] * hr[1];
				a2 += wy[k] * hr[2];
				a3 += wy[k] * hr[3];
			}
			if (a3 < 0.5f)
				memset(o + x * 4, 0, 4);
			else
			{
				float		inv = 255.0f / a3;

				o[x * 4 + 0] = clamp8(a0 * inv);
				o[x * 4 + 1] = clamp8(a1 * inv);
				o[x * 4 + 2] = clamp8(a2 * inv);
				o[x * 4 + 3] = clamp8(a3);
			}
		}
	}
	dst->w = dw;
	dst->h = dh;
	dst->px = out;
	dst->alpha = src->alpha;
	out = NULL;
	ok = true;
	goto done;

oom:
	ERR_INTERNAL(res, "out of memory resampling");
done:
	contrib_free(&cx);
	contrib_free(&cy);
	if (ring)
		img_free(ring);
	if (ring_row)
		img_free(ring_row);
	if (prow)
		img_free(prow);
	if (out)
		img_free(out);
	return ok;
}

/* Crop without filtering (output size equals the integer region size). */
static bool
crop(const Image *src, int x0, int y0, int w, int h, Image *dst, ImgResult *res)
{
	uint8	   *out = alloc_px(w, h);

	if (out == NULL)
	{
		ERR_INTERNAL(res, "out of memory");
		return false;
	}
	for (int y = 0; y < h; y++)
		memcpy(out + (size_t) y * w * 4, src->px + ((size_t) (y0 + y) * src->w + x0) * 4,
			   (size_t) w * 4);
	dst->w = w;
	dst->h = h;
	dst->px = out;
	dst->alpha = src->alpha;
	return true;
}

/* ----------------------------------------------------------------
 * img_transform
 * ---------------------------------------------------------------- */

#ifdef HAVE_RESTAPI_JPEG
/* libjpeg DCT scaling: the largest 1/n that keeps the region >= output */
static int
jpeg_pick_scale(void *arg, int w, int h, int orientation)
{
	const ImgRequest *rq = (const ImgRequest *) arg;
	Plan		p;
	double		x,
				y,
				rw,
				rh;
	int			ow,
				oh;

	plan_geometry(rq, ORIENT_SWAPS(orientation) ? h : w,
				  ORIENT_SWAPS(orientation) ? w : h, &p);
	region_to_raw(orientation, w, h, &p, &x, &y, &rw, &rh);
	ow = ORIENT_SWAPS(orientation) ? p.out_h : p.out_w;
	oh = ORIENT_SWAPS(orientation) ? p.out_w : p.out_h;
	for (int d = 8; d > 1; d /= 2)
		if (rw / d >= ow && rh / d >= oh)
			return d;
	return 1;
}
#endif

void
img_result_free(ImgResult *res)
{
	if (res->data)
		img_free(res->data);
	res->data = NULL;
	res->len = 0;
}

void
img_transform(const unsigned char *src, size_t len, const ImgRequest *rq, ImgResult *res)
{
	int			fmt = img_sniff(src, len);
	int			outfmt;
	Image		im = {0};
	Image		rs = {0};
	int			orientation = 1;
	int			raw_w = 0,
				raw_h = 0;		/* size before DCT scaling */
	Plan		p;
	double		x,
				y,
				w,
				h;
	int			dw,
				dh;
	bool		ok = false;

	memset(res, 0, sizeof(*res));
	res->status = 200;
	res->src_format = fmt;

	switch (fmt)
	{
		case IMG_FMT_JPEG:
		case IMG_FMT_PNG:
		case IMG_FMT_WEBP:
			if (!img_format_available(fmt))
			{
				char		m[200];

				snprintf(m, sizeof(m), "%s images are not supported by this server "
						 "(built without the codec library)", img_format_name(fmt));
				ERR_UNSUPPORTED(res, m);
				return;
			}
			break;
		case IMG_FMT_AVIF:
		case IMG_FMT_HEIF:
		case IMG_FMT_JXL:
			{
				char		m[200];

				snprintf(m, sizeof(m), "%s images are not supported (only royalty-free "
						 "formats: JPEG, PNG, WebP)", img_format_name(fmt));
				ERR_UNSUPPORTED(res, m);
				return;
			}
		case IMG_FMT_UNKNOWN:
			ERR_UNSUPPORTED(res, "the object is not a supported image (JPEG, PNG or WebP)");
			return;
		default:
			{
				char		m[200];

				snprintf(m, sizeof(m), "%s images cannot be transformed (supported: JPEG, "
						 "PNG, WebP)", img_format_name(fmt));
				ERR_UNSUPPORTED(res, m);
				return;
			}
	}
	outfmt = rq->out_format ? rq->out_format : fmt;
	if (!img_format_available(outfmt))
	{
		char		m[200];

		snprintf(m, sizeof(m), "%s output is not supported by this server "
				 "(built without the codec library)", img_format_name(outfmt));
		ERR_UNSUPPORTED(res, m);
		return;
	}

	/* decode */
	switch (fmt)
	{
#ifdef HAVE_RESTAPI_JPEG
		case IMG_FMT_JPEG:
			{
				JpegCodec  *c = img_alloc(sizeof(JpegCodec));

				if (c == NULL)
				{
					ERR_INTERNAL(res, "out of memory");
					return;
				}
				ok = jpeg_decode(c, src, len, rq, jpeg_pick_scale, (void *) rq, &im, res,
								 &orientation);
				/* the header size, for the region mapping */
				if (ok)
				{
					raw_w = (int) c->d.image_width;
					raw_h = (int) c->d.image_height;
				}
				img_free(c);
				break;
			}
#endif
#ifdef HAVE_RESTAPI_PNG
		case IMG_FMT_PNG:
			{
				PngCodec   *c = img_alloc(sizeof(PngCodec));

				if (c == NULL)
				{
					ERR_INTERNAL(res, "out of memory");
					return;
				}
				ok = png_decode(c, src, len, rq, &im, res);
				img_free(c);
				break;
			}
#endif
#ifdef HAVE_RESTAPI_WEBP
		case IMG_FMT_WEBP:
			ok = webp_decode(src, len, rq, &im, res);
			break;
#endif
		default:
			ERR_INTERNAL(res, "no decoder");
			break;
	}
	if (!ok)
		return;
	if (fmt != IMG_FMT_JPEG)
	{
		raw_w = im.w;
		raw_h = im.h;
	}

	/* geometry in display orientation, then back to raw coordinates */
	if (ORIENT_SWAPS(orientation))
		plan_geometry(rq, raw_h, raw_w, &p);
	else
		plan_geometry(rq, raw_w, raw_h, &p);
	region_to_raw(orientation, raw_w, raw_h, &p, &x, &y, &w, &h);
	dw = ORIENT_SWAPS(orientation) ? p.out_h : p.out_w;
	dh = ORIENT_SWAPS(orientation) ? p.out_w : p.out_h;
	/* DCT scaling shrank the decoded image */
	if (im.w != raw_w || im.h != raw_h)
	{
		double		sx = (double) im.w / raw_w,
					sy = (double) im.h / raw_h;

		x *= sx;
		w *= sx;
		y *= sy;
		h *= sy;
	}
	x = Max(0, x);
	y = Max(0, y);
	w = Min(w, im.w - x);
	h = Min(h, im.h - y);

	if (fabs(w - dw) < 1e-6 && fabs(h - dh) < 1e-6 &&
		fabs(x - floor(x + 0.5)) < 1e-6 && fabs(y - floor(y + 0.5)) < 1e-6)
	{
		int			ix = (int) floor(x + 0.5),
					iy = (int) floor(y + 0.5);

		if (ix == 0 && iy == 0 && dw == im.w && dh == im.h)
		{
			rs = im;
			im.px = NULL;
			ok = true;
		}
		else
			ok = crop(&im, ix, iy, dw, dh, &rs, res);
	}
	else
		ok = resample(&im, x, y, w, h, dw, dh, &rs, res);
	img_free_px(&im);
	if (!ok)
		return;
	if (!apply_orientation(&rs, orientation, res))
	{
		img_free_px(&rs);
		return;
	}

	/* encode */
	ok = false;
	switch (outfmt)
	{
#ifdef HAVE_RESTAPI_JPEG
		case IMG_FMT_JPEG:
			{
				JpegCodec  *c = img_alloc(sizeof(JpegCodec));

				if (c == NULL)
					ERR_INTERNAL(res, "out of memory");
				else
				{
					ok = jpeg_encode(c, &rs, rq->quality, res);
					img_free(c);
				}
				break;
			}
#endif
#ifdef HAVE_RESTAPI_PNG
		case IMG_FMT_PNG:
			{
				PngCodec   *c = img_alloc(sizeof(PngCodec));

				if (c == NULL)
					ERR_INTERNAL(res, "out of memory");
				else
				{
					ok = png_encode(c, &rs, res);
					img_free(c);
				}
				break;
			}
#endif
#ifdef HAVE_RESTAPI_WEBP
		case IMG_FMT_WEBP:
			ok = webp_encode(&rs, rq->quality, res);
			break;
#endif
		default:
			ERR_INTERNAL(res, "no encoder");
			break;
	}
	if (ok)
	{
		res->status = 200;
		res->format = outfmt;
		res->width = rs.w;
		res->height = rs.h;
	}
	img_free_px(&rs);
}
