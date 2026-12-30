/*-------------------------------------------------------------------------
 *
 * auth_cbor.h
 *	  A small, strict CBOR (RFC 8949) decoder for WebAuthn data.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_auth/auth_cbor.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef AUTH_CBOR_H
#define AUTH_CBOR_H

#include "lib/stringinfo.h"

/* nesting depth and total number of data items accepted in one decode */
#define CBOR_MAX_DEPTH		16
#define CBOR_MAX_ITEMS		4096

typedef enum CborType
{
	CBOR_INT,					/* unsigned or negative integer (fits int64) */
	CBOR_BYTES,
	CBOR_TEXT,
	CBOR_ARRAY,
	CBOR_MAP,
	CBOR_FALSE,
	CBOR_TRUE,
	CBOR_NULL,
	CBOR_UNDEFINED,
	CBOR_FLOAT					/* value not kept */
} CborType;

typedef struct CborItem
{
	CborType	type;
	int64		ival;			/* CBOR_INT */
	const uint8 *data;			/* CBOR_BYTES / CBOR_TEXT (points into input) */
	size_t		len;
	int			nitems;			/* CBOR_ARRAY: elements; CBOR_MAP: pairs */
	struct CborItem *items;		/* CBOR_MAP: key0, value0, key1, value1, ... */
} CborItem;

/*
 * Decode one data item from buf[0..len).  On success returns the item and
 * stores the number of bytes it used in *consumed (when consumed is NULL,
 * trailing bytes are an error).  On failure returns NULL with a static
 * message in *err.  Indefinite lengths, tags, duplicate or non-int/text map
 * keys, invalid UTF-8, integers beyond int64, nesting deeper than
 * CBOR_MAX_DEPTH and more than CBOR_MAX_ITEMS items are rejected.
 */
extern CborItem *cbor_decode(const uint8 *buf, size_t len, size_t *consumed,
							 const char **err);

extern const CborItem *cbor_map_get_int(const CborItem *map, int64 key);
extern const CborItem *cbor_map_get_text(const CborItem *map, const char *key);

/* RFC 8949 diagnostic notation (for tests) */
extern void cbor_to_diag(StringInfo buf, const CborItem *item);

#endif							/* AUTH_CBOR_H */
