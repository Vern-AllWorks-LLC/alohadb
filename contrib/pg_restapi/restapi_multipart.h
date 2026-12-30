/*-------------------------------------------------------------------------
 *
 * restapi_multipart.h
 *	  multipart/form-data parser (RFC 7578) for the Storage API.
 *
 *	  Plain C without PostgreSQL dependencies, so the fuzz harness can
 *	  build it on its own.  The parser never copies or allocates: parts
 *	  point into the caller's buffer.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/restapi_multipart.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_MULTIPART_H
#define RESTAPI_MULTIPART_H

#include <stddef.h>

#define MULTIPART_MAX_BOUNDARY	70		/* RFC 2046 5.1.1 */
#define MULTIPART_MAX_HEADERS	8192	/* header block of one part */

typedef struct MultipartPart
{
	const char *name;			/* name="..." of Content-Disposition, or NULL */
	size_t		name_len;
	const char *filename;		/* filename="..." or NULL (not a file) */
	size_t		filename_len;
	const char *content_type;	/* Content-Type of the part, or NULL */
	size_t		content_type_len;
	const char *data;			/* the part's body */
	size_t		data_len;
} MultipartPart;

typedef struct MultipartIter
{
	const char *buf;
	size_t		len;
	size_t		pos;			/* where the next delimiter is expected */
	char		delim[MULTIPART_MAX_BOUNDARY + 5];	/* "\r\n--" boundary */
	size_t		delim_len;
	int			state;			/* 0 = before first part, 1 = in parts,
								 * 2 = done */
} MultipartIter;

/*
 * Extract the boundary parameter of a multipart/form-data Content-Type
 * value.  Returns 0 and fills out (NUL-terminated) on success, -1 if the
 * type is not multipart/form-data or the boundary is missing or invalid.
 */
extern int	multipart_boundary(const char *content_type, size_t ct_len,
							   char *out, size_t outsz);

extern void multipart_init(MultipartIter *it, const char *buf, size_t len,
						   const char *boundary);

/*
 * Next part: 1 and *part filled, 0 at the closing delimiter, -1 if the
 * body is malformed (also for a missing closing delimiter).
 */
extern int	multipart_next(MultipartIter *it, MultipartPart *part);

#endif							/* RESTAPI_MULTIPART_H */
