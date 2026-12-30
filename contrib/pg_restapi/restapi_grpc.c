/*-------------------------------------------------------------------------
 *
 * restapi_grpc.c
 *	  OTLP/gRPC trace receiver for the pg_restapi extension: a minimal
 *	  HTTP/2 server (RFC 9113: cleartext with prior knowledge, "h2c", or
 *	  over TLS with ALPN "h2" when pg_restapi.ssl is on, restapi_tls.c) that
 *	  serves one unary method,
 *
 *		/opentelemetry.proto.collector.trace.v1.TraceService/Export
 *
 *	  Connections accepted on pg_restapi.otlp_grpc_port are driven by the
 *	  worker's event loop in restapi_http.c (restapi_h2_*); requests are
 *	  processed synchronously when a stream's request is complete, by the
 *	  same code as POST /v1/traces with protobuf bodies
 *	  (restapi_otlp_ingest), so conversion, role switching, the bearer
 *	  token and the error mapping are identical.
 *
 *	  HTTP/2 support: connection preface, SETTINGS, PING, WINDOW_UPDATE,
 *	  RST_STREAM, GOAWAY, PRIORITY (ignored), HEADERS + CONTINUATION with
 *	  padding and priority fields, DATA with padding, flow control in both
 *	  directions, several concurrent streams.  HPACK decoding is in
 *	  restapi_hpack.c; responses are encoded with literals (no indexing,
 *	  no Huffman).  No server push.
 *
 *	  gRPC: 5-byte length-prefixed messages, gzip-compressed messages
 *	  ("grpc-encoding: gzip") when built with zlib, "authorization: Bearer"
 *	  metadata checked against pg_restapi.otlp_token, errors as grpc-status
 *	  / grpc-message trailers.
 *
 *	  Limits: pg_restapi.max_body_size applies to each message (before and
 *	  after decompression), H2_MAX_STREAMS concurrent streams, header blocks
 *	  up to H2_MAX_HEADER_BLOCK bytes encoded / H2_MAX_HEADER_LIST decoded,
 *	  a 4 kB HPACK dynamic table.  Protocol violations end the connection
 *	  with GOAWAY (or the stream with RST_STREAM).
 *
 *	  Built with -DRESTAPI_H2_FUZZ, the socket functions are left out and
 *	  the frame parser can be driven by the fuzz harness in fuzz/.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_grpc.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#ifndef RESTAPI_H2_FUZZ
/* same socket wrappers as restapi_http.c (pgwin32_* on Windows) */
#include <sys/socket.h>
#include <errno.h>

#include "storage/waiteventset.h"
#endif

#include "lib/stringinfo.h"
#include "utils/memutils.h"

#include "pg_restapi.h"
#include "restapi_hpack.h"

/* ----------------------------------------------------------------
 * Limits and settings we advertise
 * ---------------------------------------------------------------- */

#define H2_MAX_FRAME_SIZE		16384	/* SETTINGS_MAX_FRAME_SIZE (default) */
#define H2_MAX_STREAMS			16		/* SETTINGS_MAX_CONCURRENT_STREAMS */
#define H2_MAX_HEADER_BLOCK		(64 * 1024) /* encoded HEADERS+CONTINUATION */
#define H2_MAX_HEADER_LIST		(64 * 1024) /* SETTINGS_MAX_HEADER_LIST_SIZE */
#define H2_INITIAL_WINDOW		(1 << 20)	/* SETTINGS_INITIAL_WINDOW_SIZE */
#define H2_CONN_WINDOW			(1 << 24)	/* connection receive window */
#define H2_WINDOW_UPDATE_MIN	16384	/* batch WINDOW_UPDATEs */
#define H2_READ_BUF				(64 * 1024)
#define H2_OUT_HIGH_WATER		(256 * 1024)	/* stop reading above this */
#define H2_OUT_MAX				(1024 * 1024)	/* peer is not reading: drop */
#define H2_MAX_WINDOW			0x7fffffff
#define H2_GRPC_MESSAGE_MAX		1024	/* grpc-message bytes before encoding */

#define H2_PREFACE				"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
#define H2_PREFACE_LEN			24

#define OTLP_GRPC_EXPORT_PATH	"/opentelemetry.proto.collector.trace.v1.TraceService/Export"

/* frame types */
#define H2_DATA					0x0
#define H2_HEADERS				0x1
#define H2_PRIORITY				0x2
#define H2_RST_STREAM			0x3
#define H2_SETTINGS				0x4
#define H2_PUSH_PROMISE			0x5
#define H2_PING					0x6
#define H2_GOAWAY				0x7
#define H2_WINDOW_UPDATE		0x8
#define H2_CONTINUATION			0x9

/* frame flags */
#define H2_FLAG_END_STREAM		0x01
#define H2_FLAG_ACK				0x01
#define H2_FLAG_END_HEADERS		0x04
#define H2_FLAG_PADDED			0x08
#define H2_FLAG_PRIORITY		0x20

/* error codes */
#define H2_NO_ERROR				0x0
#define H2_PROTOCOL_ERROR		0x1
#define H2_INTERNAL_ERROR		0x2
#define H2_FLOW_CONTROL_ERROR	0x3
#define H2_STREAM_CLOSED		0x5
#define H2_FRAME_SIZE_ERROR		0x6
#define H2_REFUSED_STREAM		0x7
#define H2_COMPRESSION_ERROR	0x9
#define H2_ENHANCE_YOUR_CALM	0xb

/* settings */
#define H2_SET_HEADER_TABLE_SIZE		0x1
#define H2_SET_ENABLE_PUSH				0x2
#define H2_SET_MAX_CONCURRENT_STREAMS	0x3
#define H2_SET_INITIAL_WINDOW_SIZE		0x4
#define H2_SET_MAX_FRAME_SIZE			0x5
#define H2_SET_MAX_HEADER_LIST_SIZE		0x6

typedef enum H2State
{
	H2_STATE_PREFACE,			/* waiting for the client preface */
	H2_STATE_OPEN,
	H2_STATE_CLOSING			/* GOAWAY sent: flush output, then close */
} H2State;

typedef struct H2Stream
{
	bool		in_use;
	uint32		id;
	bool		end_stream;		/* request complete (half-closed remote) */
	int64		recv_window;	/* what the peer may still send us */
	int64		send_window;	/* what we may still send */
	uint32		recv_unacked;	/* consumed, not yet in a WINDOW_UPDATE */

	/* request body: gRPC length-prefixed message(s) */
	char	   *body;
	int			body_len;
	int			body_cap;

	/* request headers we use */
	bool		malformed;
	bool		seen_regular;	/* a regular header was seen */
	bool		have_method;
	bool		have_scheme;
	bool		have_path;
	bool		have_authority;
	char		method[8];
	char		path[128];
	int			path_len;		/* full length (path may be truncated) */
	char		content_type[64];
	char		grpc_encoding[32];
	char		authorization[1024];

	/* successful response waiting for flow-control window */
	bool		resp_pending;
	int			resp_sent;		/* bytes of the 5-byte message frame sent */
} H2Stream;

typedef struct RestApiH2
{
	MemoryContext cxt;			/* everything below lives here */
	MemoryContext scratch;		/* reset after each input round */
	H2State		state;
	bool		settings_received;

	uint8	   *in;				/* unparsed input */
	int			in_len;
	StringInfoData out;			/* pending output */
	int			out_pos;

	HpackDecoder hpack;

	/* header block in progress (HEADERS + CONTINUATION) */
	uint32		hb_stream;		/* != 0 while CONTINUATION is expected */
	bool		hb_end_stream;
	StringInfoData hb;

	uint32		last_stream_id; /* highest client stream id seen */
	int64		conn_recv_window;
	uint32		conn_recv_unacked;
	int64		conn_send_window;
	int64		peer_initial_window;
	uint32		peer_max_frame;
	int64		buffered;		/* request body bytes held by all streams */

	H2Stream	streams[H2_MAX_STREAMS];
} RestApiH2;

static void h2_respond(RestApiH2 *h2, H2Stream *s, int http_status,
					   int grpc_code, const char *message);

/* ----------------------------------------------------------------
 * Output helpers
 * ---------------------------------------------------------------- */

static inline uint32
get32(const uint8 *p)
{
	return ((uint32) p[0] << 24) | ((uint32) p[1] << 16) |
		((uint32) p[2] << 8) | (uint32) p[3];
}

static void
put32(StringInfo out, uint32 v)
{
	char		b[4];

	b[0] = (char) (v >> 24);
	b[1] = (char) (v >> 16);
	b[2] = (char) (v >> 8);
	b[3] = (char) v;
	appendBinaryStringInfo(out, b, 4);
}

static void
put_frame_header(StringInfo out, uint32 len, uint8 type, uint8 flags,
				 uint32 stream_id)
{
	char		h[5];

	Assert(len <= 0xffffff);
	h[0] = (char) (len >> 16);
	h[1] = (char) (len >> 8);
	h[2] = (char) len;
	h[3] = (char) type;
	h[4] = (char) flags;
	appendBinaryStringInfo(out, h, 5);
	put32(out, stream_id & 0x7fffffff);
}

static void
send_window_update(RestApiH2 *h2, uint32 stream_id, uint32 increment)
{
	put_frame_header(&h2->out, 4, H2_WINDOW_UPDATE, 0, stream_id);
	put32(&h2->out, increment);
}

static void
send_rst_stream(RestApiH2 *h2, uint32 stream_id, uint32 code)
{
	put_frame_header(&h2->out, 4, H2_RST_STREAM, 0, stream_id);
	put32(&h2->out, code);
}

/*
 * Connection error: send GOAWAY and stop reading.  The connection closes
 * once the output is flushed.
 */
static void
conn_error(RestApiH2 *h2, uint32 code, const char *debug)
{
	int			dlen;

	if (h2->state == H2_STATE_CLOSING)
		return;
	dlen = Min((int) strlen(debug), 256);
	put_frame_header(&h2->out, 8 + dlen, H2_GOAWAY, 0, 0);
	put32(&h2->out, h2->last_stream_id);
	put32(&h2->out, code);
	appendBinaryStringInfo(&h2->out, debug, dlen);
	h2->state = H2_STATE_CLOSING;
	elog(DEBUG1, "pg_restapi: HTTP/2 connection error 0x%x: %s", code, debug);
}

/* HPACK integer with an n-bit prefix; first carries the pattern bits */
static void
hp_put_int(StringInfo out, uint8 first, int n, uint32 v)
{
	uint32		mask = (1U << n) - 1;

	if (v < mask)
	{
		appendStringInfoChar(out, (char) (first | v));
		return;
	}
	appendStringInfoChar(out, (char) (first | mask));
	v -= mask;
	while (v >= 128)
	{
		appendStringInfoChar(out, (char) ((v & 0x7f) | 0x80));
		v >>= 7;
	}
	appendStringInfoChar(out, (char) v);
}

/* literal header field without indexing, new name, no Huffman */
static void
hp_put_field(StringInfo out, const char *name, const char *value, int vlen)
{
	int			nlen = strlen(name);

	appendStringInfoChar(out, 0x00);
	hp_put_int(out, 0x00, 7, nlen);
	appendBinaryStringInfo(out, name, nlen);
	hp_put_int(out, 0x00, 7, vlen);
	appendBinaryStringInfo(out, value, vlen);
}

/*
 * Start a header block.  Every block begins with a dynamic table size
 * update to 0: we never index, and this stays valid whatever
 * SETTINGS_HEADER_TABLE_SIZE the peer announces.
 */
static void
hp_begin(StringInfo blk)
{
	initStringInfo(blk);
	appendStringInfoChar(blk, 0x20);
}

static void
send_headers(RestApiH2 *h2, uint32 stream_id, StringInfo blk, bool end_stream)
{
	/* our blocks are small; grpc-message is capped */
	Assert(blk->len <= H2_MAX_FRAME_SIZE);
	put_frame_header(&h2->out, blk->len, H2_HEADERS,
					 H2_FLAG_END_HEADERS | (end_stream ? H2_FLAG_END_STREAM : 0),
					 stream_id);
	appendBinaryStringInfo(&h2->out, blk->data, blk->len);
}

/*
 * grpc-message: percent-encode everything but printable ASCII other than
 * '%' (gRPC over HTTP/2 spec), after capping the length at a UTF-8 boundary.
 */
static void
put_grpc_message(StringInfo blk, const char *message)
{
	StringInfoData enc;
	int			len = strlen(message);
	int			i;

	if (len > H2_GRPC_MESSAGE_MAX)
	{
		len = H2_GRPC_MESSAGE_MAX;
		while (len > 0 && (message[len] & 0xc0) == 0x80)
			len--;
	}
	initStringInfo(&enc);
	for (i = 0; i < len; i++)
	{
		unsigned char c = (unsigned char) message[i];

		if (c >= 0x20 && c <= 0x7e && c != '%')
			appendStringInfoChar(&enc, (char) c);
		else
			appendStringInfo(&enc, "%%%02X", c);
	}
	hp_put_field(blk, "grpc-message", enc.data, enc.len);
	pfree(enc.data);
}

/* ----------------------------------------------------------------
 * Streams
 * ---------------------------------------------------------------- */

static H2Stream *
stream_find(RestApiH2 *h2, uint32 id)
{
	int			i;

	for (i = 0; i < H2_MAX_STREAMS; i++)
		if (h2->streams[i].in_use && h2->streams[i].id == id)
			return &h2->streams[i];
	return NULL;
}

/* A new stream, or NULL if H2_MAX_STREAMS are open. */
static H2Stream *
stream_new(RestApiH2 *h2, uint32 id)
{
	int			i;

	for (i = 0; i < H2_MAX_STREAMS; i++)
	{
		H2Stream   *s = &h2->streams[i];

		if (s->in_use)
			continue;
		memset(s, 0, sizeof(*s));
		s->in_use = true;
		s->id = id;
		s->recv_window = H2_INITIAL_WINDOW;
		s->send_window = h2->peer_initial_window;
		return s;
	}
	return NULL;
}

static void
stream_free(RestApiH2 *h2, H2Stream *s)
{
	if (s->body)
		pfree(s->body);
	h2->buffered -= s->body_len;
	s->body = NULL;
	s->in_use = false;
}

/* The response is complete: end the stream on our side and forget it. */
static void
stream_done(RestApiH2 *h2, H2Stream *s)
{
	/*
	 * Answered before the request was complete (an early error): tell the
	 * client to stop sending (RFC 9113 8.1).
	 */
	if (!s->end_stream)
		send_rst_stream(h2, s->id, H2_NO_ERROR);
	stream_free(h2, s);
}

/* Stream error: RST_STREAM and forget the stream. */
static void
stream_error(RestApiH2 *h2, H2Stream *s, uint32 code)
{
	send_rst_stream(h2, s->id, code);
	stream_free(h2, s);
}

/*
 * Send what flow control allows of a pending successful response: the
 * empty ExportTraceServiceResponse message frame (5 bytes), then the
 * trailers.
 */
static void
stream_flush(RestApiH2 *h2, H2Stream *s)
{
	static const char empty_msg[5] = {0, 0, 0, 0, 0};
	StringInfoData blk;

	while (s->resp_sent < (int) sizeof(empty_msg))
	{
		int64		n = sizeof(empty_msg) - s->resp_sent;

		n = Min(n, h2->conn_send_window);
		n = Min(n, s->send_window);
		if (n <= 0)
			return;				/* wait for WINDOW_UPDATE */
		put_frame_header(&h2->out, (uint32) n, H2_DATA, 0, s->id);
		appendBinaryStringInfo(&h2->out, empty_msg + s->resp_sent, (int) n);
		s->resp_sent += (int) n;
		h2->conn_send_window -= n;
		s->send_window -= n;
	}

	hp_begin(&blk);
	hp_put_field(&blk, "grpc-status", "0", 1);
	send_headers(h2, s->id, &blk, true);
	pfree(blk.data);
	s->resp_pending = false;
	stream_done(h2, s);
}

static void
flush_pending(RestApiH2 *h2)
{
	int			i;

	for (i = 0; i < H2_MAX_STREAMS; i++)
		if (h2->streams[i].in_use && h2->streams[i].resp_pending)
			stream_flush(h2, &h2->streams[i]);
}

/*
 * Answer a request.  grpc_code 0: headers, empty response message,
 * trailers.  Otherwise a trailers-only response carrying grpc-status and
 * grpc-message.  The stream is done afterwards (or pending flow control).
 */
static void
h2_respond(RestApiH2 *h2, H2Stream *s, int http_status, int grpc_code,
		   const char *message)
{
	MemoryContext old = MemoryContextSwitchTo(h2->scratch);
	StringInfoData blk;
	char		num[16];

	hp_begin(&blk);
	snprintf(num, sizeof(num), "%d", http_status);
	hp_put_field(&blk, ":status", num, strlen(num));
	hp_put_field(&blk, "content-type", "application/grpc", 16);
#ifdef HAVE_LIBZ
	hp_put_field(&blk, "grpc-accept-encoding", "gzip", 4);
#endif
	if (grpc_code == GRPC_OK)
	{
		send_headers(h2, s->id, &blk, false);
		s->resp_pending = true;
		s->resp_sent = 0;
		stream_flush(h2, s);
	}
	else
	{
		snprintf(num, sizeof(num), "%d", grpc_code);
		hp_put_field(&blk, "grpc-status", num, strlen(num));
		if (message && message[0] != '\0')
			put_grpc_message(&blk, message);
		send_headers(h2, s->id, &blk, true);
		stream_done(h2, s);
	}
	MemoryContextSwitchTo(old);
}

/* ----------------------------------------------------------------
 * Request headers
 * ---------------------------------------------------------------- */

#define FIELD_IS(name, nlen, lit) \
	((nlen) == (int) sizeof(lit) - 1 && memcmp((name), (lit), (nlen)) == 0)

static void
copy_field(char *dst, int dstlen, const char *value, int vlen)
{
	if (vlen >= dstlen)
		vlen = 0;				/* too long to be valid: treat as empty */
	memcpy(dst, value, vlen);
	dst[vlen] = '\0';
}

/*
 * hpack_field_cb for a request's header block: keep what we use and
 * check the RFC 9113 8.2/8.3 rules that make a request malformed.
 */
static void
request_field(void *arg, const char *name, int nlen, const char *value, int vlen)
{
	H2Stream   *s = (H2Stream *) arg;
	int			i;

	if (nlen == 0)
	{
		s->malformed = true;
		return;
	}
	for (i = 0; i < nlen; i++)
	{
		if (name[i] >= 'A' && name[i] <= 'Z')
			s->malformed = true;
	}
	for (i = 0; i < vlen; i++)
	{
		if (value[i] == '\0' || value[i] == '\r' || value[i] == '\n')
			s->malformed = true;
	}

	if (name[0] == ':')
	{
		bool	   *have;

		if (s->seen_regular)
			s->malformed = true;
		if (FIELD_IS(name, nlen, ":method"))
		{
			have = &s->have_method;
			copy_field(s->method, sizeof(s->method), value, vlen);
		}
		else if (FIELD_IS(name, nlen, ":path"))
		{
			have = &s->have_path;
			copy_field(s->path, sizeof(s->path), value, vlen);
			s->path_len = vlen;
		}
		else if (FIELD_IS(name, nlen, ":scheme"))
			have = &s->have_scheme;
		else if (FIELD_IS(name, nlen, ":authority"))
			have = &s->have_authority;
		else
		{
			s->malformed = true;	/* :status, :protocol, unknown */
			return;
		}
		if (*have)
			s->malformed = true;	/* duplicate pseudo-header */
		*have = true;
		return;
	}

	s->seen_regular = true;
	if (FIELD_IS(name, nlen, "connection") ||
		FIELD_IS(name, nlen, "keep-alive") ||
		FIELD_IS(name, nlen, "proxy-connection") ||
		FIELD_IS(name, nlen, "transfer-encoding") ||
		FIELD_IS(name, nlen, "upgrade"))
		s->malformed = true;
	else if (FIELD_IS(name, nlen, "te"))
	{
		if (!(vlen == 8 && memcmp(value, "trailers", 8) == 0))
			s->malformed = true;
	}
	else if (FIELD_IS(name, nlen, "content-type"))
		copy_field(s->content_type, sizeof(s->content_type), value, vlen);
	else if (FIELD_IS(name, nlen, "grpc-encoding"))
		copy_field(s->grpc_encoding, sizeof(s->grpc_encoding), value, vlen);
	else if (FIELD_IS(name, nlen, "authorization"))
		copy_field(s->authorization, sizeof(s->authorization), value, vlen);
}

/* hpack_field_cb for trailers and refused streams: decode, ignore */
static void
ignore_field(void *arg, const char *name, int nlen, const char *value, int vlen)
{
}

/* "application/grpc", optionally followed by "+proto" or ";params" */
static bool
is_grpc_content_type(const char *ct)
{
	if (pg_strncasecmp(ct, "application/grpc", 16) != 0)
		return false;
	return ct[16] == '\0' || ct[16] == '+' || ct[16] == ';';
}

/*
 * Checks that need only the headers, so bad requests are answered without
 * buffering their bodies.  Returns false if the stream was answered.
 */
static bool
check_request(RestApiH2 *h2, H2Stream *s)
{
	MemoryContext old;
	RestApiOtlpResult r;
	bool		ok = false;

	if (s->malformed || !s->have_method || !s->have_scheme || !s->have_path)
	{
		stream_error(h2, s, H2_PROTOCOL_ERROR);
		return false;
	}

	old = MemoryContextSwitchTo(h2->scratch);
	if (strcmp(s->method, "POST") != 0)
		h2_respond(h2, s, 405, GRPC_UNIMPLEMENTED, "gRPC requires POST");
	else if (!is_grpc_content_type(s->content_type))
		h2_respond(h2, s, 415, GRPC_UNIMPLEMENTED,
				   "content-type must be application/grpc");
	else if (s->path_len != (int) strlen(OTLP_GRPC_EXPORT_PATH) ||
			 strcmp(s->path, OTLP_GRPC_EXPORT_PATH) != 0)
		h2_respond(h2, s, 200, GRPC_UNIMPLEMENTED,
				   psprintf("unknown method %s; only %s is served",
							s->path_len < (int) sizeof(s->path) ? s->path : "(too long)",
							OTLP_GRPC_EXPORT_PATH));
	else if (!restapi_otlp_check_enabled(&r))
		h2_respond(h2, s, 200, r.grpc_code, r.message);
	else if (!restapi_otlp_check_token(s->authorization, &r))
		h2_respond(h2, s, 200, r.grpc_code, r.message);
	else if (s->grpc_encoding[0] != '\0' &&
			 strcmp(s->grpc_encoding, "identity") != 0 &&
			 strcmp(s->grpc_encoding, "gzip") != 0)
		h2_respond(h2, s, 200, GRPC_UNIMPLEMENTED,
				   "unsupported grpc-encoding (use gzip or identity)");
#ifndef HAVE_LIBZ
	else if (strcmp(s->grpc_encoding, "gzip") == 0)
		h2_respond(h2, s, 200, GRPC_UNIMPLEMENTED,
				   "compressed messages are not supported by this build (no zlib); "
				   "set OTEL_EXPORTER_OTLP_COMPRESSION=none");
#endif
	else
		ok = true;
	MemoryContextSwitchTo(old);
	return ok;
}

/* ----------------------------------------------------------------
 * Request body and processing
 * ---------------------------------------------------------------- */

/*
 * Append DATA payload to the stream's message buffer, enforcing
 * pg_restapi.max_body_size on the gRPC message and a per-connection cap on
 * buffered bytes.  Returns false if the stream was answered.
 */
/* the message for an oversized gRPC message, in the scratch context (not
 * the connection's, where it would stay until the connection closes) */
static char *
body_too_large_msg(RestApiH2 *h2)
{
	MemoryContext old = MemoryContextSwitchTo(h2->scratch);
	char	   *msg = psprintf("gRPC message exceeds pg_restapi.max_body_size (%d kB)",
							   restapi_max_body_size);

	MemoryContextSwitchTo(old);
	return msg;
}

static bool
body_append(RestApiH2 *h2, H2Stream *s, const uint8 *data, int n)
{
	int64		limit = (int64) RESTAPI_MAX_BODY_BYTES() + 5;

	if (n == 0)
		return true;
	if ((int64) s->body_len + n > limit)
	{
		h2_respond(h2, s, 200, GRPC_RESOURCE_EXHAUSTED, body_too_large_msg(h2));
		return false;
	}
	if (h2->buffered + n > 2 * limit)
	{
		h2_respond(h2, s, 200, GRPC_RESOURCE_EXHAUSTED,
				   "too many concurrent request bytes on this connection");
		return false;
	}
	if (s->body_len + n > s->body_cap)
	{
		int64		cap = Max((int64) s->body_cap * 2, 16384);

		cap = Max(cap, (int64) s->body_len + n);
		cap = Min(cap, limit);
		if (s->body == NULL)
			s->body = MemoryContextAlloc(h2->cxt, cap);
		else
			s->body = repalloc(s->body, cap);
		s->body_cap = (int) cap;
	}
	memcpy(s->body + s->body_len, data, n);
	s->body_len += n;
	h2->buffered += n;

	/* reject an oversized message as soon as its length prefix is in */
	if (s->body_len >= 5 &&
		get32((const uint8 *) s->body + 1) > (uint32) RESTAPI_MAX_BODY_BYTES())
	{
		h2_respond(h2, s, 200, GRPC_RESOURCE_EXHAUSTED, body_too_large_msg(h2));
		return false;
	}
	return true;
}

/* The request is complete: unpack the message, ingest it, answer. */
static void
finish_request(RestApiH2 *h2, H2Stream *s)
{
	uint8		flag;
	uint32		mlen;
	char	   *msg;
	int			len;
	MemoryContext work;
	RestApiOtlpResult r;

	if (s->body_len < 5)
	{
		h2_respond(h2, s, 200, GRPC_INTERNAL, "missing gRPC request message");
		return;
	}
	flag = (uint8) s->body[0];
	mlen = get32((const uint8 *) s->body + 1);
	if ((int64) mlen + 5 > s->body_len)
	{
		h2_respond(h2, s, 200, GRPC_INTERNAL, "truncated gRPC request message");
		return;
	}
	if ((int64) mlen + 5 < s->body_len)
	{
		h2_respond(h2, s, 200, GRPC_INTERNAL,
				   "more than one request message in a unary call");
		return;
	}
	if (flag > 1)
	{
		h2_respond(h2, s, 200, GRPC_INTERNAL, "invalid gRPC message flags");
		return;
	}
	if (flag == 1 && strcmp(s->grpc_encoding, "gzip") != 0)
	{
		h2_respond(h2, s, 200, GRPC_INTERNAL,
				   "compressed message without grpc-encoding");
		return;
	}

	work = AllocSetContextCreate(h2->cxt, "restapi grpc request",
								 ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(work);
	msg = s->body + 5;
	len = (int) mlen;
	r.status = 200;
	if (flag == 1)
	{
		char	   *plain = NULL;
		int			plain_len = 0;
		int			rc = restapi_otlp_inflate(msg, len, RESTAPI_MAX_BODY_BYTES(),
											  &plain, &plain_len);

		if (rc == 413)
		{
			r.status = 413;
			r.grpc_code = GRPC_RESOURCE_EXHAUSTED;
			r.message = psprintf("decompressed message exceeds pg_restapi.max_body_size (%d kB)",
								 restapi_max_body_size);
		}
		else if (rc == 415)
		{
			r.status = 415;
			r.grpc_code = GRPC_UNIMPLEMENTED;
			r.message = "compressed messages are not supported by this build (no zlib)";
		}
		else if (rc != 0)
		{
			r.status = 400;
			r.grpc_code = GRPC_INVALID_ARGUMENT;
			r.message = "corrupt compressed message";
		}
		msg = plain;
		len = plain_len;
	}
	if (r.status == 200)
		restapi_otlp_ingest(msg, len, true, work, &r);
	MemoryContextSwitchTo(h2->cxt);

	if (r.status == 200)
		h2_respond(h2, s, 200, GRPC_OK, NULL);
	else
		h2_respond(h2, s, 200, r.grpc_code, r.message);
	MemoryContextDelete(work);
}

/* ----------------------------------------------------------------
 * Frames
 * ---------------------------------------------------------------- */

/* A complete header block (HEADERS [+ CONTINUATION]) arrived. */
static void
header_block_done(RestApiH2 *h2)
{
	uint32		id = h2->hb_stream;
	bool		end_stream = h2->hb_end_stream;
	H2Stream   *s = stream_find(h2, id);
	int			rc;

	h2->hb_stream = 0;

	if (s != NULL)
	{
		/* trailers (gRPC clients normally send none) */
		if (s->end_stream)
		{
			conn_error(h2, H2_STREAM_CLOSED, "HEADERS on a half-closed stream");
			return;
		}
		rc = hpack_decode(&h2->hpack, (const uint8 *) h2->hb.data, h2->hb.len,
						  H2_MAX_HEADER_LIST, ignore_field, NULL);
		if (rc != HPACK_OK)
		{
			conn_error(h2, rc == HPACK_ERR_TOO_LARGE ? H2_ENHANCE_YOUR_CALM :
					   H2_COMPRESSION_ERROR, "invalid header block");
			return;
		}
		if (!end_stream)
		{
			stream_error(h2, s, H2_PROTOCOL_ERROR);	/* trailers must end it */
			return;
		}
		s->end_stream = true;
		finish_request(h2, s);
		return;
	}

	if (id <= h2->last_stream_id)
	{
		conn_error(h2, H2_PROTOCOL_ERROR, "HEADERS on a closed stream");
		return;
	}
	h2->last_stream_id = id;

	s = stream_new(h2, id);
	rc = hpack_decode(&h2->hpack, (const uint8 *) h2->hb.data, h2->hb.len,
					  H2_MAX_HEADER_LIST, s ? request_field : ignore_field, s);
	if (rc != HPACK_OK)
	{
		if (s)
			stream_free(h2, s);
		conn_error(h2, rc == HPACK_ERR_TOO_LARGE ? H2_ENHANCE_YOUR_CALM :
				   H2_COMPRESSION_ERROR,
				   rc == HPACK_ERR_TOO_LARGE ? "header list too large" :
				   "invalid header block");
		return;
	}
	if (s == NULL)
	{
		send_rst_stream(h2, id, H2_REFUSED_STREAM);
		return;
	}
	s->end_stream = end_stream;
	if (!check_request(h2, s))
		return;
	if (s->end_stream)
		finish_request(h2, s);
}

static void
hb_append(RestApiH2 *h2, const uint8 *p, int n)
{
	if (h2->hb.len + n > H2_MAX_HEADER_BLOCK)
	{
		conn_error(h2, H2_ENHANCE_YOUR_CALM, "header block too large");
		return;
	}
	appendBinaryStringInfo(&h2->hb, (const char *) p, n);
}

static void
frame_headers(RestApiH2 *h2, uint8 flags, uint32 id, const uint8 *p, uint32 len)
{
	uint32		pad = 0;

	if (id == 0 || (id & 1) == 0)
	{
		conn_error(h2, H2_PROTOCOL_ERROR, "HEADERS on an invalid stream id");
		return;
	}
	if (flags & H2_FLAG_PADDED)
	{
		if (len < 1)
		{
			conn_error(h2, H2_FRAME_SIZE_ERROR, "HEADERS too short");
			return;
		}
		pad = p[0];
		p++;
		len--;
	}
	if (flags & H2_FLAG_PRIORITY)
	{
		if (len < 5)
		{
			conn_error(h2, H2_FRAME_SIZE_ERROR, "HEADERS too short");
			return;
		}
		if ((get32(p) & 0x7fffffff) == id)
		{
			conn_error(h2, H2_PROTOCOL_ERROR, "stream depends on itself");
			return;
		}
		p += 5;
		len -= 5;
	}
	if (pad > len)
	{
		conn_error(h2, H2_PROTOCOL_ERROR, "HEADERS padding exceeds payload");
		return;
	}
	len -= pad;

	resetStringInfo(&h2->hb);
	h2->hb_stream = id;
	h2->hb_end_stream = (flags & H2_FLAG_END_STREAM) != 0;
	hb_append(h2, p, (int) len);
	if (h2->state == H2_STATE_OPEN && (flags & H2_FLAG_END_HEADERS))
		header_block_done(h2);
}

static void
frame_data(RestApiH2 *h2, uint8 flags, uint32 id, const uint8 *p, uint32 len)
{
	uint32		flen = len;		/* flow control counts the whole payload */
	uint32		pad = 0;
	H2Stream   *s;

	if (id == 0)
	{
		conn_error(h2, H2_PROTOCOL_ERROR, "DATA on stream 0");
		return;
	}
	if (flags & H2_FLAG_PADDED)
	{
		if (len < 1)
		{
			conn_error(h2, H2_FRAME_SIZE_ERROR, "DATA too short");
			return;
		}
		pad = p[0];
		p++;
		len--;
		if (pad > len)
		{
			conn_error(h2, H2_PROTOCOL_ERROR, "DATA padding exceeds payload");
			return;
		}
		len -= pad;
	}
	if (flen > h2->conn_recv_window)
	{
		conn_error(h2, H2_FLOW_CONTROL_ERROR, "connection window exceeded");
		return;
	}
	h2->conn_recv_window -= flen;
	h2->conn_recv_unacked += flen;

	s = stream_find(h2, id);
	if (s == NULL)
	{
		if (id > h2->last_stream_id)
			conn_error(h2, H2_PROTOCOL_ERROR, "DATA on an idle stream");
		/* else a stream we already answered and reset: discard */
		return;
	}
	if (s->end_stream)
	{
		stream_error(h2, s, H2_STREAM_CLOSED);
		return;
	}
	if (flen > s->recv_window)
	{
		stream_error(h2, s, H2_FLOW_CONTROL_ERROR);
		return;
	}
	s->recv_window -= flen;
	s->recv_unacked += flen;

	if (!body_append(h2, s, p, (int) len))
		return;
	if (flags & H2_FLAG_END_STREAM)
	{
		s->end_stream = true;
		finish_request(h2, s);
	}
}

static void
frame_settings(RestApiH2 *h2, uint8 flags, uint32 id, const uint8 *p, uint32 len)
{
	uint32		i;

	if (id != 0)
	{
		conn_error(h2, H2_PROTOCOL_ERROR, "SETTINGS on a stream");
		return;
	}
	if (flags & H2_FLAG_ACK)
	{
		if (len != 0)
			conn_error(h2, H2_FRAME_SIZE_ERROR, "SETTINGS ACK with payload");
		return;
	}
	if (len % 6 != 0)
	{
		conn_error(h2, H2_FRAME_SIZE_ERROR, "SETTINGS length");
		return;
	}
	for (i = 0; i < len; i += 6)
	{
		uint16		key = (uint16) ((p[i] << 8) | p[i + 1]);
		uint32		val = get32(p + i + 2);

		switch (key)
		{
			case H2_SET_ENABLE_PUSH:
				if (val > 1)
				{
					conn_error(h2, H2_PROTOCOL_ERROR, "SETTINGS_ENABLE_PUSH");
					return;
				}
				break;
			case H2_SET_INITIAL_WINDOW_SIZE:
				{
					int64		delta;
					int			k;

					if (val > H2_MAX_WINDOW)
					{
						conn_error(h2, H2_FLOW_CONTROL_ERROR,
								   "SETTINGS_INITIAL_WINDOW_SIZE");
						return;
					}
					delta = (int64) val - h2->peer_initial_window;
					for (k = 0; k < H2_MAX_STREAMS; k++)
					{
						H2Stream   *s = &h2->streams[k];

						if (!s->in_use)
							continue;
						s->send_window += delta;
						if (s->send_window > H2_MAX_WINDOW)
						{
							conn_error(h2, H2_FLOW_CONTROL_ERROR,
									   "stream window overflow");
							return;
						}
					}
					h2->peer_initial_window = val;
				}
				break;
			case H2_SET_MAX_FRAME_SIZE:
				if (val < 16384 || val > 16777215)
				{
					conn_error(h2, H2_PROTOCOL_ERROR, "SETTINGS_MAX_FRAME_SIZE");
					return;
				}
				h2->peer_max_frame = val;
				break;
			default:
				/*
				 * HEADER_TABLE_SIZE: we never index (and reset the table at
				 * the start of every block); MAX_CONCURRENT_STREAMS: we
				 * never open streams; MAX_HEADER_LIST_SIZE: our headers are
				 * tiny; unknown settings are ignored.
				 */
				break;
		}
	}
	h2->settings_received = true;
	put_frame_header(&h2->out, 0, H2_SETTINGS, H2_FLAG_ACK, 0);
	flush_pending(h2);
}

static void
frame_window_update(RestApiH2 *h2, uint32 id, const uint8 *p, uint32 len)
{
	uint32		inc;
	H2Stream   *s;

	if (len != 4)
	{
		conn_error(h2, H2_FRAME_SIZE_ERROR, "WINDOW_UPDATE length");
		return;
	}
	inc = get32(p) & 0x7fffffff;
	if (id == 0)
	{
		if (inc == 0)
		{
			conn_error(h2, H2_PROTOCOL_ERROR, "WINDOW_UPDATE of 0");
			return;
		}
		h2->conn_send_window += inc;
		if (h2->conn_send_window > H2_MAX_WINDOW)
		{
			conn_error(h2, H2_FLOW_CONTROL_ERROR, "connection window overflow");
			return;
		}
		flush_pending(h2);
		return;
	}
	s = stream_find(h2, id);
	if (s == NULL)
	{
		if (id > h2->last_stream_id)
			conn_error(h2, H2_PROTOCOL_ERROR, "WINDOW_UPDATE on an idle stream");
		return;
	}
	if (inc == 0)
	{
		stream_error(h2, s, H2_PROTOCOL_ERROR);
		return;
	}
	s->send_window += inc;
	if (s->send_window > H2_MAX_WINDOW)
	{
		stream_error(h2, s, H2_FLOW_CONTROL_ERROR);
		return;
	}
	if (s->resp_pending)
		stream_flush(h2, s);
}

static void
handle_frame(RestApiH2 *h2, uint8 type, uint8 flags, uint32 id,
			 const uint8 *p, uint32 len)
{
	/* the client preface ends with a SETTINGS frame */
	if (!h2->settings_received &&
		(type != H2_SETTINGS || (flags & H2_FLAG_ACK)))
	{
		conn_error(h2, H2_PROTOCOL_ERROR, "expected SETTINGS after the preface");
		return;
	}
	/* nothing may come between HEADERS and its CONTINUATIONs */
	if (h2->hb_stream != 0 && (type != H2_CONTINUATION || id != h2->hb_stream))
	{
		conn_error(h2, H2_PROTOCOL_ERROR, "expected CONTINUATION");
		return;
	}

	switch (type)
	{
		case H2_DATA:
			frame_data(h2, flags, id, p, len);
			break;
		case H2_HEADERS:
			frame_headers(h2, flags, id, p, len);
			break;
		case H2_CONTINUATION:
			if (h2->hb_stream == 0)
			{
				conn_error(h2, H2_PROTOCOL_ERROR, "unexpected CONTINUATION");
				return;
			}
			hb_append(h2, p, (int) len);
			if (h2->state == H2_STATE_OPEN && (flags & H2_FLAG_END_HEADERS))
				header_block_done(h2);
			break;
		case H2_PRIORITY:
			if (id == 0)
				conn_error(h2, H2_PROTOCOL_ERROR, "PRIORITY on stream 0");
			else if (len != 5)
			{
				H2Stream   *s = stream_find(h2, id);

				if (s)
					stream_error(h2, s, H2_FRAME_SIZE_ERROR);
				else
					send_rst_stream(h2, id, H2_FRAME_SIZE_ERROR);
			}
			/* otherwise ignored: we process requests in arrival order */
			break;
		case H2_RST_STREAM:
			if (id == 0)
				conn_error(h2, H2_PROTOCOL_ERROR, "RST_STREAM on stream 0");
			else if (len != 4)
				conn_error(h2, H2_FRAME_SIZE_ERROR, "RST_STREAM length");
			else if (id > h2->last_stream_id)
				conn_error(h2, H2_PROTOCOL_ERROR, "RST_STREAM on an idle stream");
			else
			{
				H2Stream   *s = stream_find(h2, id);

				if (s)
					stream_free(h2, s);
			}
			break;
		case H2_SETTINGS:
			frame_settings(h2, flags, id, p, len);
			break;
		case H2_PUSH_PROMISE:
			conn_error(h2, H2_PROTOCOL_ERROR, "PUSH_PROMISE from a client");
			break;
		case H2_PING:
			if (id != 0)
				conn_error(h2, H2_PROTOCOL_ERROR, "PING on a stream");
			else if (len != 8)
				conn_error(h2, H2_FRAME_SIZE_ERROR, "PING length");
			else if (!(flags & H2_FLAG_ACK))
			{
				put_frame_header(&h2->out, 8, H2_PING, H2_FLAG_ACK, 0);
				appendBinaryStringInfo(&h2->out, (const char *) p, 8);
			}
			break;
		case H2_GOAWAY:
			/*
			 * The client opens no more streams; it closes the connection
			 * when it is done with the ones it has.
			 */
			if (id != 0)
				conn_error(h2, H2_PROTOCOL_ERROR, "GOAWAY on a stream");
			else if (len < 8)
				conn_error(h2, H2_FRAME_SIZE_ERROR, "GOAWAY length");
			break;
		case H2_WINDOW_UPDATE:
			frame_window_update(h2, id, p, len);
			break;
		default:
			break;				/* unknown frame types are ignored */
	}
}

/* Give back the receive window consumed by DATA frames. */
static void
send_window_updates(RestApiH2 *h2)
{
	int			i;

	if (h2->conn_recv_unacked >= H2_WINDOW_UPDATE_MIN)
	{
		send_window_update(h2, 0, h2->conn_recv_unacked);
		h2->conn_recv_window += h2->conn_recv_unacked;
		h2->conn_recv_unacked = 0;
	}
	for (i = 0; i < H2_MAX_STREAMS; i++)
	{
		H2Stream   *s = &h2->streams[i];

		if (s->in_use && !s->end_stream &&
			s->recv_unacked >= H2_WINDOW_UPDATE_MIN)
		{
			send_window_update(h2, s->id, s->recv_unacked);
			s->recv_window += s->recv_unacked;
			s->recv_unacked = 0;
		}
	}
}

/* Parse and handle all complete frames in the input buffer. */
static void
h2_process_input(RestApiH2 *h2)
{
	MemoryContext old = MemoryContextSwitchTo(h2->cxt);
	int			pos = 0;

	if (h2->state == H2_STATE_PREFACE)
	{
		int			n = Min(h2->in_len, H2_PREFACE_LEN);

		if (memcmp(h2->in, H2_PREFACE, n) != 0)
		{
			elog(LOG, "pg_restapi: client on the OTLP/gRPC port did not send the HTTP/2 preface "
				 "(the gRPC receiver speaks HTTP/2 with prior knowledge, TLS if pg_restapi.ssl is on)");
			conn_error(h2, H2_PROTOCOL_ERROR, "expected the HTTP/2 connection preface");
		}
		else if (h2->in_len >= H2_PREFACE_LEN)
		{
			pos = H2_PREFACE_LEN;
			h2->state = H2_STATE_OPEN;
		}
	}

	while (h2->state == H2_STATE_OPEN && h2->in_len - pos >= 9)
	{
		const uint8 *f = h2->in + pos;
		uint32		len = ((uint32) f[0] << 16) | ((uint32) f[1] << 8) | f[2];

		if (len > H2_MAX_FRAME_SIZE)
		{
			conn_error(h2, H2_FRAME_SIZE_ERROR, "frame larger than SETTINGS_MAX_FRAME_SIZE");
			break;
		}
		if ((uint32) (h2->in_len - pos) < 9 + len)
			break;
		handle_frame(h2, f[3], f[4], get32(f + 5) & 0x7fffffff, f + 9, len);
		pos += 9 + len;
	}

	if (h2->state == H2_STATE_OPEN)
		send_window_updates(h2);

	if (h2->state == H2_STATE_CLOSING)
		h2->in_len = 0;
	else if (pos > 0)
	{
		memmove(h2->in, h2->in + pos, h2->in_len - pos);
		h2->in_len -= pos;
	}
	MemoryContextReset(h2->scratch);
	MemoryContextSwitchTo(old);
}

/* New connection state; queues our SETTINGS and connection WINDOW_UPDATE. */
static RestApiH2 *
h2_create(void)
{
	MemoryContext cxt = AllocSetContextCreate(TopMemoryContext,
											  "restapi h2 connection",
											  ALLOCSET_SMALL_SIZES);
	MemoryContext old = MemoryContextSwitchTo(cxt);
	RestApiH2  *h2 = palloc0(sizeof(RestApiH2));

	h2->cxt = cxt;
	h2->scratch = AllocSetContextCreate(cxt, "restapi h2 scratch",
										ALLOCSET_SMALL_SIZES);
	h2->state = H2_STATE_PREFACE;
	h2->in = palloc(H2_READ_BUF);
	initStringInfo(&h2->out);
	initStringInfo(&h2->hb);
	hpack_decoder_init(&h2->hpack);
	h2->conn_recv_window = H2_CONN_WINDOW;
	h2->conn_send_window = 65535;
	h2->peer_initial_window = 65535;
	h2->peer_max_frame = 16384;

	/* server preface */
	put_frame_header(&h2->out, 18, H2_SETTINGS, 0, 0);
	appendStringInfoChar(&h2->out, 0);
	appendStringInfoChar(&h2->out, H2_SET_MAX_CONCURRENT_STREAMS);
	put32(&h2->out, H2_MAX_STREAMS);
	appendStringInfoChar(&h2->out, 0);
	appendStringInfoChar(&h2->out, H2_SET_INITIAL_WINDOW_SIZE);
	put32(&h2->out, H2_INITIAL_WINDOW);
	appendStringInfoChar(&h2->out, 0);
	appendStringInfoChar(&h2->out, H2_SET_MAX_HEADER_LIST_SIZE);
	put32(&h2->out, H2_MAX_HEADER_LIST);
	send_window_update(h2, 0, H2_CONN_WINDOW - 65535);

	MemoryContextSwitchTo(old);
	return h2;
}

#ifdef RESTAPI_H2_FUZZ

/* ----------------------------------------------------------------
 * Fuzz harness entry points (fuzz/h2_fuzz.c)
 * ---------------------------------------------------------------- */

RestApiH2  *h2_fuzz_new(void);
int			h2_fuzz_feed(RestApiH2 *h2, const uint8 *data, int len);
void		h2_fuzz_free(RestApiH2 *h2);

RestApiH2 *
h2_fuzz_new(void)
{
	return h2_create();
}

/* Feed bytes like recv() would; returns 0 once the connection is closing. */
int
h2_fuzz_feed(RestApiH2 *h2, const uint8 *data, int len)
{
	while (len > 0 && h2->state != H2_STATE_CLOSING)
	{
		int			n = Min(len, H2_READ_BUF - h2->in_len);

		memcpy(h2->in + h2->in_len, data, n);
		h2->in_len += n;
		data += n;
		len -= n;
		h2_process_input(h2);
		/* the server would stop reading / drop a peer that does not read */
		if (h2->out.len > H2_OUT_MAX)
			return 0;
		resetStringInfo(&h2->out);
	}
	return h2->state != H2_STATE_CLOSING;
}

void
h2_fuzz_free(RestApiH2 *h2)
{
	MemoryContextDelete(h2->cxt);
}

#else							/* !RESTAPI_H2_FUZZ */

/* ----------------------------------------------------------------
 * Socket side, called from the event loop in restapi_http.c
 * ---------------------------------------------------------------- */

/* Make conn (just accepted on the gRPC port) an HTTP/2 connection. */
void
restapi_h2_init(RestApiConn *conn)
{
	conn->h2 = h2_create();
	if (conn->read_buf)
	{
		pfree(conn->read_buf);
		conn->read_buf = NULL;
		conn->read_len = conn->read_cap = 0;
	}
}

/* WL_SOCKET_* events to wait for; 0 means the connection should close. */
uint32
restapi_h2_wait_events(RestApiConn *conn)
{
	RestApiH2  *h2 = conn->h2;
	int			pending = h2->out.len - h2->out_pos;
	uint32		ev = 0;

	if (h2->state != H2_STATE_CLOSING && pending < H2_OUT_HIGH_WATER)
		ev |= WL_SOCKET_READABLE;
	if (pending > 0)
		ev |= WL_SOCKET_WRITEABLE;
	return ev;
}

/*
 * Send pending output.  Returns false when the connection should close:
 * a socket error, or GOAWAY sent and everything flushed.
 */
bool
restapi_h2_write(RestApiConn *conn)
{
	RestApiH2  *h2 = conn->h2;

	while (h2->out_pos < h2->out.len)
	{
		ssize_t		n = restapi_conn_send(conn, h2->out.data + h2->out_pos,
										  h2->out.len - h2->out_pos);

		if (n > 0)
			h2->out_pos += n;
		else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK ||
						   errno == EINTR))
			break;
		else
			return false;
	}
	if (h2->out_pos >= h2->out.len)
	{
		resetStringInfo(&h2->out);
		h2->out_pos = 0;
		/* do not keep a large buffer around for an idle connection */
		if (h2->out.maxlen > 65536)
		{
			MemoryContext old = MemoryContextSwitchTo(h2->cxt);

			pfree(h2->out.data);
			initStringInfo(&h2->out);
			MemoryContextSwitchTo(old);
		}
		if (h2->state == H2_STATE_CLOSING)
			return false;
	}
	else if (h2->out_pos > 65536)
	{
		/* compact */
		memmove(h2->out.data, h2->out.data + h2->out_pos,
				h2->out.len - h2->out_pos);
		h2->out.len -= h2->out_pos;
		h2->out.data[h2->out.len] = '\0';
		h2->out_pos = 0;
	}
	return true;
}

/*
 * Read and process what has arrived, then try to send the answers.
 * Returns false when the connection should close.
 */
bool
restapi_h2_read(RestApiConn *conn)
{
	RestApiH2  *h2 = conn->h2;
	ssize_t		n;

	if (h2->state == H2_STATE_CLOSING)
		return restapi_h2_write(conn);

	n = restapi_conn_recv(conn, h2->in + h2->in_len, H2_READ_BUF - h2->in_len);
	if (n == 0)
		return false;			/* peer closed */
	if (n < 0)
	{
		if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
			return true;
		return false;
	}
	h2->in_len += n;
	h2_process_input(h2);

	if (h2->out.len - h2->out_pos > H2_OUT_MAX)
	{
		elog(DEBUG1, "pg_restapi: HTTP/2 client is not reading its responses, closing");
		return false;
	}
	return restapi_h2_write(conn);
}

void
restapi_h2_free(RestApiConn *conn)
{
	if (conn->h2)
	{
		MemoryContextDelete(conn->h2->cxt);
		conn->h2 = NULL;
	}
}

#endif							/* RESTAPI_H2_FUZZ */
