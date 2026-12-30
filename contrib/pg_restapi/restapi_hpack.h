/*-------------------------------------------------------------------------
 *
 * restapi_hpack.h
 *	  Minimal HPACK (RFC 7541) decoder for the pg_restapi HTTP/2 receiver.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/restapi_hpack.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_HPACK_H
#define RESTAPI_HPACK_H

/*
 * Dynamic table size we allow the peer's encoder to use: the HTTP/2 default
 * of SETTINGS_HEADER_TABLE_SIZE, which we never change.  Every entry takes
 * at least 32 bytes, which bounds the number of entries.
 */
#define HPACK_TABLE_SIZE		4096
#define HPACK_MAX_ENTRIES		(HPACK_TABLE_SIZE / 32)

/* hpack_decode() results */
#define HPACK_OK				0
#define HPACK_ERR_COMPRESSION	1	/* malformed block: COMPRESSION_ERROR */
#define HPACK_ERR_TOO_LARGE		2	/* decoded header list over the limit */

typedef struct HpackEntry
{
	char	   *data;			/* name followed by value (not terminated) */
	uint32		nlen;
	uint32		vlen;
} HpackEntry;

typedef struct HpackDecoder
{
	uint32		max_size;		/* current limit, set by size updates */
	uint32		size;			/* RFC 7541 4.1 size of the entries */
	int			first;			/* ring index of the newest entry */
	int			count;			/* number of entries */
	HpackEntry	entries[HPACK_MAX_ENTRIES];
} HpackDecoder;

/*
 * Called for each decoded header field.  name/value are not NUL-terminated
 * and only valid during the call.
 */
typedef void (*hpack_field_cb) (void *arg, const char *name, int nlen,
								const char *value, int vlen);

extern void hpack_decoder_init(HpackDecoder *d);
extern void hpack_decoder_free(HpackDecoder *d);
extern int	hpack_decode(HpackDecoder *d, const uint8 *in, int len,
						 int max_list_size, hpack_field_cb cb, void *arg);

#endif							/* RESTAPI_HPACK_H */
