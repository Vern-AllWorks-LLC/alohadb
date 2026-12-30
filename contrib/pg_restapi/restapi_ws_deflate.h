/*-------------------------------------------------------------------------
 *
 * restapi_ws_deflate.h
 *	  permessage-deflate (RFC 7692) for pg_restapi's WebSocket endpoint:
 *	  negotiation, bounded decompression and compression.  No sockets, no
 *	  SQL: the fuzz harness links this alone.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/restapi_ws_deflate.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_WS_DEFLATE_H
#define RESTAPI_WS_DEFLATE_H

/* was pg_restapi built with zlib? */
extern bool ws_pmd_compiled(void);

/*
 * Pick the first acceptable permessage-deflate offer of a
 * Sec-WebSocket-Extensions value (all such header lines joined by ",").
 * Returns the palloc'd response value, or NULL to not use compression;
 * *server_wbits receives the window size the server must compress with.
 */
extern char *ws_pmd_negotiate_value(const char *offers, int *server_wbits);

/* the same over a raw HTTP/1.1 header block (every such header line) */
extern char *ws_pmd_negotiate(const char *raw, int hlen, int *server_wbits);

/*
 * Decompress one message (RSV1 payload, without the 00 00 FF FF tail).
 * Returns 0 and a palloc'd *out of *outlen bytes, WS_CLOSE_TOO_BIG if it
 * would exceed max_out bytes, or WS_CLOSE_BAD_DATA if it is not a valid
 * deflate stream (or needs a context the client should not have kept).
 */
extern int	ws_pmd_inflate(const uint8 *in, size_t len, size_t max_out,
						   char **out, size_t *outlen);

/*
 * Compress one message with no context takeover and a window of wbits.
 * Returns false if compression is unavailable or would not make it
 * smaller; otherwise *out (valid until the next call) holds *outlen bytes
 * to send with RSV1 set.
 */
extern bool ws_pmd_deflate(const uint8 *in, size_t len, int wbits,
						   const uint8 **out, size_t *outlen);

#endif							/* RESTAPI_WS_DEFLATE_H */
