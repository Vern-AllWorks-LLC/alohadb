/*-------------------------------------------------------------------------
 *
 * restapi_image.h
 *	  Storage API image transformations: parameters, settings, cache
 *	  (restapi_image.c) on top of the codecs in restapi_image_codec.c.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_image.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_IMAGE_H
#define RESTAPI_IMAGE_H

#include "utils/jsonb.h"

/* largest width/height a client may ask for (the API's documented limit) */
#define RESTAPI_IMAGE_MAX_DIMENSION		3000
#define RESTAPI_IMAGE_DEFAULT_QUALITY	80

#define RESTAPI_IMG_FORMAT_AUTO		0	/* WebP if the client accepts it */
#define RESTAPI_IMG_FORMAT_ORIGIN	1
#define RESTAPI_IMG_FORMAT_WEBP		2
#define RESTAPI_IMG_FORMAT_JPEG		3
#define RESTAPI_IMG_FORMAT_PNG		4

typedef struct RestApiImageTransform
{
	int			width;			/* 0 = not given */
	int			height;
	int			resize;			/* IMG_RESIZE_* (cover by default) */
	int			quality;		/* 0 = default */
	int			format;			/* RESTAPI_IMG_FORMAT_* */
} RestApiImageTransform;

typedef struct RestApiImageResult
{
	int			status;			/* 200 or an HTTP error status */
	const char *code;			/* error code */
	char	   *message;		/* error message */
	char	   *data;			/* image bytes (palloc'd) */
	size_t		len;
	const char *content_type;
} RestApiImageResult;

extern void restapi_image_define_gucs(void);

/* NULL if transformations can run, else why not (answer 501) */
extern const char *restapi_image_unavailable(void);
/* largest stored object that is transformed */
extern int64 restapi_image_max_source_bytes(void);

/* Parse request parameters (NULL = absent); NULL or an error message. */
extern const char *restapi_image_parse(RestApiImageTransform *t, const char *width,
									   const char *height, const char *resize,
									   const char *quality, const char *format);
extern const char *restapi_image_parse_jsonb(RestApiImageTransform *t, Jsonb *jb);
extern const char *restapi_image_parse_canonical(RestApiImageTransform *t, const char *s);
/* canonical "width=..&height=.." form (for signed tokens) */
extern char *restapi_image_canonical(const RestApiImageTransform *t);

/*
 * object_key identifies the stored bytes (database, object id, version);
 * accept is the request's Accept header.  restapi_image_lookup answers
 * from the cache if it can; restapi_image_render transforms src.
 */
extern bool restapi_image_lookup(const char *object_key, const RestApiImageTransform *t,
								 const char *accept, RestApiImageResult *res);
extern void restapi_image_render(const char *object_key, const char *src, size_t len,
								 const RestApiImageTransform *t, const char *accept,
								 RestApiImageResult *res);

#endif							/* RESTAPI_IMAGE_H */
