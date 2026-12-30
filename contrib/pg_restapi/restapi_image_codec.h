/*-------------------------------------------------------------------------
 *
 * restapi_image_codec.h
 *	  Image decoding, resampling and encoding for Storage image
 *	  transformations (restapi_image_codec.c).
 *
 *	  Only royalty-free formats: JPEG (libjpeg / libjpeg-turbo), PNG
 *	  (libpng) and WebP (libwebp), each optional at build time
 *	  (HAVE_RESTAPI_JPEG, HAVE_RESTAPI_PNG, HAVE_RESTAPI_WEBP).  AVIF, HEIF/
 *	  HEIC and JPEG XL are recognised only to be refused.
 *
 *	  The codec has no PostgreSQL dependencies when compiled with
 *	  RESTAPI_IMAGE_STANDALONE (the fuzz harness in fuzz/image_fuzz.c);
 *	  in the server it allocates with palloc in CurrentMemoryContext.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_image_codec.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_IMAGE_CODEC_H
#define RESTAPI_IMAGE_CODEC_H

#include <stddef.h>
#include <stdint.h>

/* formats (sniffed from the bytes, never from the stored content type) */
#define IMG_FMT_UNKNOWN		0
#define IMG_FMT_JPEG		1
#define IMG_FMT_PNG			2
#define IMG_FMT_WEBP		3
/* recognised, never decoded */
#define IMG_FMT_GIF			4
#define IMG_FMT_AVIF		5
#define IMG_FMT_HEIF		6
#define IMG_FMT_JXL			7
#define IMG_FMT_BMP			8
#define IMG_FMT_TIFF		9
#define IMG_FMT_SVG			10

#define IMG_RESIZE_COVER	0
#define IMG_RESIZE_CONTAIN	1
#define IMG_RESIZE_FILL		2

typedef struct ImgRequest
{
	int			width;			/* 0 = not given */
	int			height;			/* 0 = not given */
	int			resize;			/* IMG_RESIZE_* */
	int			quality;		/* 1..100 (JPEG, WebP) */
	int			out_format;		/* IMG_FMT_JPEG/PNG/WEBP, 0 = as the source */
	int			max_dim;		/* output width/height limit */
	int64_t		max_pixels;		/* source width * height limit */
} ImgRequest;

typedef struct ImgResult
{
	int			status;			/* 200, or the HTTP error status */
	const char *code;			/* error code (static string) */
	char		message[256];	/* error message */
	unsigned char *data;		/* encoded output (img_alloc'd) */
	size_t		len;
	int			format;			/* output format */
	int			src_format;		/* sniffed input format */
	int			width;			/* output size */
	int			height;
} ImgResult;

extern int	img_sniff(const unsigned char *buf, size_t len);
extern int	img_format_available(int fmt);
extern const char *img_format_name(int fmt);
extern const char *img_format_mime(int fmt);
extern void img_transform(const unsigned char *src, size_t len, const ImgRequest *rq,
						  ImgResult *res);
extern void img_result_free(ImgResult *res);

#endif							/* RESTAPI_IMAGE_CODEC_H */
