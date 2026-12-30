/*-------------------------------------------------------------------------
 *
 * restapi_ws.c
 *	  WebSocket (RFC 6455) connections of the pg_restapi worker, used by the
 *	  Realtime endpoint GET /realtime/v1/websocket.
 *
 *	  An HTTP/1.1 request on that path with "Upgrade: websocket" is answered
 *	  with 101 Switching Protocols (Sec-WebSocket-Accept = base64(SHA-1(key +
 *	  GUID))); from then on the connection (RestApiConn.ws != NULL) is driven
 *	  by the worker's event loop through restapi_ws_wait_events/_read/_write,
 *	  like the HTTP/2 connections of restapi_grpc.c.  permessage-deflate
 *	  (RFC 7692) is negotiated when offered (restapi_ws_deflate.c); no
 *	  subprotocol is.
 *
 *	  Received bytes are reassembled into messages by restapi_ws_frame.c and
 *	  handed to the Phoenix channel layer (restapi_realtime.c).  Outgoing
 *	  frames are queued in a per-connection buffer limited by
 *	  pg_restapi.realtime_max_buffer: a client that does not read fast
 *	  enough to stay below it is disconnected rather than allowed to grow
 *	  the worker's memory or stall it (all socket I/O is non-blocking).
 *	  Pings are answered with pongs; a close frame is echoed and the socket
 *	  closed once the echo is written.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_ws.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <sys/socket.h>
#include <errno.h>

#include "common/base64.h"
#include "common/cryptohash.h"
#include "common/sha1.h"
#include "storage/latch.h"
#include "storage/waiteventset.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/timestamp.h"

#include "pg_restapi.h"
#include "restapi_realtime.h"
#include "restapi_ws_frame.h"
#include "restapi_ws_deflate.h"

#define WS_GUID		"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
#define WS_PATH		"/realtime/v1/websocket"
#define WS_CONTROL_SLACK	1024	/* control frames may exceed the buffer cap */

struct RestApiWs
{
	RestApiConn *conn;
	MemoryContext cxt;
	/* input */
	uint8	   *in;
	size_t		in_len;
	size_t		in_cap;
	WsReader	reader;
	/* output */
	char	   *out;
	size_t		out_len;
	size_t		out_pos;
	size_t		out_cap;
	bool		closing;		/* close frame queued: no more data frames,
								 * close the socket once it is written */
	bool		dead;			/* drop without further writes */
	TimestampTz linger_until;	/* after a close we initiated: discard input
								 * until EOF or this time, so that closing
								 * the socket does not reset it before the
								 * peer has read our close frame */
	TimestampTz last_recv;
	RtClient   *rt;
	int			pmd_wbits;		/* permessage-deflate window, 0 if off */
};

static size_t
ws_max_message(void)
{
	return (size_t) rt_max_message_kb * 1024;
}

static size_t
ws_max_buffer(void)
{
	return (size_t) rt_max_buffer_kb * 1024;
}

bool
restapi_ws_is_upgrade_path(const char *path)
{
	return strcmp(path, WS_PATH) == 0;
}

/* ----------------------------------------------------------------
 * Handshake
 * ---------------------------------------------------------------- */

static void ws_process_input(RestApiWs *ws);
static ResourceOwner ws_owner = NULL;

static RestApiResponse *
ws_http_error(int status, const char *msg)
{
	return restapi_error_response(status, msg);
}

/*
 * restapi_ws_upgrade
 *		Answer a GET on the realtime path.  On success the connection becomes
 *		a WebSocket connection (conn->ws), the 101 response is queued and NULL
 *		is returned; otherwise the HTTP error response to send.
 */
RestApiResponse *
restapi_ws_upgrade(RestApiConn *conn, RestApiRequest *req)
{
	const char *raw = conn->read_buf;
	int			hlen = conn->header_len;
	char	   *upgrade;
	char	   *connection;
	char	   *version;
	char	   *key;
	uint8		keybin[32];
	uint8		digest[SHA1_DIGEST_LENGTH];
	char		accept[64];
	int			n;
	pg_cryptohash_ctx *sha;
	char	   *query = NULL;
	RestApiWs  *ws;
	MemoryContext cxt;
	MemoryContext old;
	StringInfoData resp;
	ResourceOwner saved_owner;
	char	   *pmd = NULL;
	int			pmd_wbits = 0;

	if (!rt_enabled)
		return ws_http_error(404, "realtime is disabled (pg_restapi.realtime)");
	if (strcmp(req->method, "GET") != 0)
		return ws_http_error(405, "the realtime endpoint needs a WebSocket upgrade (GET)");
	if (hlen <= 0)
		return ws_http_error(400, "malformed HTTP request");

	upgrade = ws_header_value(raw, hlen, "Upgrade");
	connection = ws_header_value(raw, hlen, "Connection");
	version = ws_header_value(raw, hlen, "Sec-WebSocket-Version");
	key = ws_header_value(raw, hlen, "Sec-WebSocket-Key");

	if (!upgrade || !ws_header_has_token(upgrade, "websocket") ||
		!connection || !ws_header_has_token(connection, "upgrade"))
		return ws_http_error(400, "expected a WebSocket upgrade request");
	if (!version || strcmp(version, "13") != 0)
		return ws_http_error(400, "unsupported Sec-WebSocket-Version (13 required)");
	if (!key || strlen(key) != 24 ||
		pg_b64_decode(key, 24, keybin, sizeof(keybin)) != 16)
		return ws_http_error(400, "invalid Sec-WebSocket-Key");

	/*
	 * With OpenSSL the hash context is tracked by a resource owner; the event
	 * loop runs outside any transaction, so use one of our own.
	 */
	if (ws_owner == NULL)
		ws_owner = ResourceOwnerCreate(NULL, "restapi websocket");
	saved_owner = CurrentResourceOwner;
	CurrentResourceOwner = ws_owner;
	sha = pg_cryptohash_create(PG_SHA1);
	CurrentResourceOwner = saved_owner;
	if (sha == NULL ||
		pg_cryptohash_init(sha) < 0 ||
		pg_cryptohash_update(sha, (const uint8 *) key, strlen(key)) < 0 ||
		pg_cryptohash_update(sha, (const uint8 *) WS_GUID, strlen(WS_GUID)) < 0 ||
		pg_cryptohash_final(sha, digest, sizeof(digest)) < 0)
	{
		pg_cryptohash_free(sha);
		return ws_http_error(500, "SHA-1 failed");
	}
	pg_cryptohash_free(sha);
	n = pg_b64_encode(digest, sizeof(digest), accept, sizeof(accept) - 1);
	if (n <= 0)
		return ws_http_error(500, "base64 failed");
	accept[n] = '\0';

	if (rt_compression)
		pmd = ws_pmd_negotiate(raw, hlen, &pmd_wbits);

	/* query string of the request line */
	{
		const char *sp = memchr(raw, ' ', hlen);
		const char *eol = memchr(raw, '\r', hlen);

		if (sp && eol && sp < eol)
		{
			const char *q = memchr(sp + 1, '?', eol - sp - 1);
			const char *qe;

			if (q)
			{
				qe = memchr(q, ' ', eol - q);
				if (!qe)
					qe = eol;
				query = pnstrdup(q + 1, qe - q - 1);
			}
		}
	}

	cxt = AllocSetContextCreate(TopMemoryContext, "restapi websocket",
								ALLOCSET_SMALL_SIZES);
	old = MemoryContextSwitchTo(cxt);
	ws = palloc0(sizeof(RestApiWs));
	ws->conn = conn;
	ws->cxt = cxt;
	ws->in_cap = 16384;
	ws->in = palloc(ws->in_cap);
	ws->reader.cxt = cxt;
	ws->reader.max_message = ws_max_message();
	ws->out_cap = 4096;
	ws->out = palloc(ws->out_cap);
	ws->last_recv = GetCurrentTimestamp();
	if (pmd)
	{
		ws->pmd_wbits = pmd_wbits;
		ws->reader.rsv1_ok = true;
	}

	initStringInfo(&resp);
	appendStringInfo(&resp,
					 "HTTP/1.1 101 Switching Protocols\r\n"
					 "Upgrade: websocket\r\n"
					 "Connection: Upgrade\r\n"
					 "Sec-WebSocket-Accept: %s\r\n", accept);
	if (pmd)
		appendStringInfo(&resp, "Sec-WebSocket-Extensions: %s\r\n", pmd);
	appendStringInfoString(&resp, "\r\n");
	memcpy(ws->out, resp.data, resp.len);
	ws->out_len = resp.len;
	pfree(resp.data);

	/* bytes the client sent after the request (frames sent early) */
	if (conn->read_len > hlen)
	{
		size_t		extra = conn->read_len - hlen;

		if (extra > ws->in_cap)
		{
			ws->in = repalloc(ws->in, extra);
			ws->in_cap = extra;
		}
		memcpy(ws->in, conn->read_buf + hlen, extra);
		ws->in_len = extra;
	}
	MemoryContextSwitchTo(old);

	conn->ws = ws;
	conn->state = RESTAPI_CONN_READING;
	if (conn->read_buf)
	{
		pfree(conn->read_buf);
		conn->read_buf = NULL;
		conn->read_len = conn->read_cap = 0;
	}

	ws->rt = rt_client_open(ws, query ? query : "");

	/* frames that arrived together with the request */
	if (ws->in_len > 0)
		ws_process_input(ws);
	return NULL;
}

/* ----------------------------------------------------------------
 * Output
 * ---------------------------------------------------------------- */

static bool
ws_queue(RestApiWs *ws, uint8 opcode, const char *data, size_t len, bool control)
{
	uint8		hdr[10];
	int			hl = ws_frame_header(hdr, opcode, len);
	size_t		pending = ws->out_len - ws->out_pos;
	size_t		need = pending + hl + len;
	size_t		cap = ws_max_buffer() + (control ? WS_CONTROL_SLACK : 0);

	if (ws->dead)
		return false;
	if (need > cap)
	{
		restapi_ws_kill(ws, LOG, "client too slow: write buffer full (pg_restapi.realtime_max_buffer)");
		return false;
	}
	/* compact, then grow */
	if (ws->out_pos > 0 && ws->out_len + hl + len > ws->out_cap)
	{
		memmove(ws->out, ws->out + ws->out_pos, pending);
		ws->out_len = pending;
		ws->out_pos = 0;
	}
	if (ws->out_len + hl + len > ws->out_cap)
	{
		size_t		ncap = ws->out_cap * 2;

		while (ncap < ws->out_len + hl + len)
			ncap *= 2;
		ws->out = repalloc(ws->out, ncap);
		ws->out_cap = ncap;
	}
	memcpy(ws->out + ws->out_len, hdr, hl);
	ws->out_len += hl;
	if (len > 0)
		memcpy(ws->out + ws->out_len, data, len);
	ws->out_len += len;
	return true;
}

bool
restapi_ws_send(RestApiWs *ws, uint8 opcode, const char *data, size_t len)
{
	if (ws->closing || ws->dead)
		return false;
	if (ws->pmd_wbits && len >= RT_COMPRESS_MIN)
	{
		const uint8 *z;
		size_t		zlen;

		if (ws_pmd_deflate((const uint8 *) data, len, ws->pmd_wbits, &z, &zlen))
			return ws_queue(ws, opcode | WS_RSV1, (const char *) z, zlen, false);
	}
	return ws_queue(ws, opcode, data, len, false);
}

void
restapi_ws_close(RestApiWs *ws, int code, const char *reason)
{
	char		buf[125];
	size_t		rlen = reason ? Min(strlen(reason), sizeof(buf) - 2) : 0;

	if (ws->closing || ws->dead)
		return;
	buf[0] = (char) (code >> 8);
	buf[1] = (char) (code & 0xFF);
	if (rlen > 0)
		memcpy(buf + 2, reason, rlen);
	(void) ws_queue(ws, WS_OP_CLOSE, buf, 2 + rlen, true);
	ws->closing = true;
	ws->linger_until = GetCurrentTimestamp() + USECS_PER_SEC;
}

void
restapi_ws_kill(RestApiWs *ws, int elevel, const char *why)
{
	if (!ws->dead)
		elog(elevel, "pg_restapi: dropping realtime connection: %s", why);
	ws->dead = true;
}

TimestampTz
restapi_ws_last_recv(RestApiWs *ws)
{
	return ws->last_recv;
}

bool
restapi_ws_alive(RestApiWs *ws)
{
	return !ws->dead && !ws->closing;
}

/* ----------------------------------------------------------------
 * Event loop interface
 * ---------------------------------------------------------------- */

uint32
restapi_ws_wait_events(RestApiConn *conn)
{
	RestApiWs  *ws = conn->ws;
	uint32		ev = 0;

	if (ws->dead)
		return 0;
	if (ws->out_pos < ws->out_len)
		ev |= WL_SOCKET_WRITEABLE;
	else if (ws->closing &&
			 (ws->linger_until == 0 || GetCurrentTimestamp() >= ws->linger_until))
		return 0;				/* close frame written: done */
	ev |= WL_SOCKET_READABLE;
	return ev;
}

/* Handle the complete frames in the input buffer. */
static void
ws_process_input(RestApiWs *ws)
{
	size_t		off = 0;

	while (off < ws->in_len && !ws->closing && !ws->dead)
	{
		WsEvent		ev;
		int			r = ws_reader_next(&ws->reader, ws->in + off, ws->in_len - off, &ev);

		if (r == 0)
			break;
		if (r < 0)
		{
			restapi_ws_close(ws, ev.close_code,
							 ev.close_code == WS_CLOSE_TOO_BIG ? "message too big" :
							 ev.close_code == WS_CLOSE_BAD_DATA ? "invalid UTF-8" :
							 "protocol error");
			off = ws->in_len;
			break;
		}
		off += r;
		switch (ev.type)
		{
			case WS_EV_MESSAGE:
				if (ev.compressed)
				{
					char	   *plain;
					size_t		plen;
					int			code = ws_pmd_inflate((const uint8 *) ev.data, ev.len,
													  ws_max_message(), &plain, &plen);

					if (code == 0 && ev.opcode == WS_OP_TEXT &&
						!ws_utf8_valid((const uint8 *) plain, plen))
					{
						pfree(plain);
						code = WS_CLOSE_BAD_DATA;
					}
					if (code != 0)
					{
						restapi_ws_close(ws, code,
										 code == WS_CLOSE_TOO_BIG ? "message too big" :
										 code == WS_CLOSE_BAD_DATA ? "invalid compressed data or UTF-8" :
										 "decompression failed");
						off = ws->in_len;
						break;
					}
					if (ws->rt)
					{
						MemoryContext old = MemoryContextSwitchTo(ws->cxt);

						if (!rt_client_message(ws->rt, plain, plen, ev.opcode == WS_OP_BINARY))
							code = WS_CLOSE_INTERNAL;
						MemoryContextSwitchTo(old);
					}
					pfree(plain);
					if (code != 0)
					{
						restapi_ws_close(ws, code, "internal error");
						off = ws->in_len;
						break;
					}
				}
				else if (ws->rt)
				{
					MemoryContext old = MemoryContextSwitchTo(ws->cxt);
					bool		ok = rt_client_message(ws->rt, ev.data, ev.len,
													   ev.opcode == WS_OP_BINARY);

					MemoryContextSwitchTo(old);
					if (!ok)
					{
						restapi_ws_close(ws, WS_CLOSE_INTERNAL, "internal error");
						off = ws->in_len;
						break;
					}
				}
				break;
			case WS_EV_PING:
				(void) ws_queue(ws, WS_OP_PONG, ev.data, ev.len, true);
				break;
			case WS_EV_CLOSE:
				{
					char		buf[2];

					/* echo the status code (none if the peer sent none) */
					buf[0] = (char) (ev.close_code >> 8);
					buf[1] = (char) (ev.close_code & 0xFF);
					(void) ws_queue(ws, WS_OP_CLOSE, buf,
									ev.close_code == WS_CLOSE_NO_STATUS ? 0 : 2, true);
					ws->closing = true;
				}
				break;
			default:
				break;
		}
	}
	if (off > 0)
	{
		if (off < ws->in_len)
			memmove(ws->in, ws->in + off, ws->in_len - off);
		ws->in_len -= off;
	}
	if (ws->closing || ws->dead)
		ws->in_len = 0;
	/* shrink a buffer that grew for one large message */
	if (ws->in_len == 0 && ws->in_cap > 65536)
	{
		pfree(ws->in);
		ws->in_cap = 16384;
		ws->in = MemoryContextAlloc(ws->cxt, ws->in_cap);
	}
}

bool
restapi_ws_read(RestApiConn *conn)
{
	RestApiWs  *ws = conn->ws;
	ssize_t		n;
	size_t		limit = Max(ws_max_message(), 125) + WS_MAX_HEADER;

	if (ws->dead)
		return false;
	if (ws->closing)
	{
		char		sink[8192];

		/* discard until EOF (or the linger time ends) */
		n = restapi_conn_recv(conn, sink, sizeof(sink));
		if (n == 0)
			return false;
		if (n < 0)
			return (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR);
		return true;
	}

	if (ws->in_len == ws->in_cap)
	{
		size_t		ncap = Min(ws->in_cap * 2, Max(limit, ws->in_cap));

		if (ncap <= ws->in_cap)
		{
			/* cannot happen: the parser rejects frames above the limit */
			restapi_ws_close(ws, WS_CLOSE_TOO_BIG, "message too big");
			return true;
		}
		ws->in = repalloc(ws->in, ncap);
		ws->in_cap = ncap;
	}
	n = restapi_conn_recv(conn, (char *) ws->in + ws->in_len, ws->in_cap - ws->in_len);
	if (n == 0)
		return false;
	if (n < 0)
		return (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR);
	ws->in_len += n;
	ws->last_recv = GetCurrentTimestamp();
	ws_process_input(ws);
	return !ws->dead;
}

bool
restapi_ws_write(RestApiConn *conn)
{
	RestApiWs  *ws = conn->ws;
	ssize_t		n;

	if (ws->dead)
		return false;
	if (ws->out_pos >= ws->out_len)
		return !ws->closing;
	n = restapi_conn_send(conn, ws->out + ws->out_pos, ws->out_len - ws->out_pos);
	if (n < 0)
		return (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR);
	ws->out_pos += n;
	if (ws->out_pos >= ws->out_len)
	{
		ws->out_pos = ws->out_len = 0;
		if (ws->out_cap > 65536)
		{
			pfree(ws->out);
			ws->out_cap = 4096;
			ws->out = MemoryContextAlloc(ws->cxt, ws->out_cap);
		}
		if (ws->closing && ws->linger_until == 0)
			return false;
	}
	return true;
}

void
restapi_ws_free(RestApiConn *conn)
{
	RestApiWs  *ws = conn->ws;

	if (ws == NULL)
		return;
	conn->ws = NULL;
	if (ws->rt)
	{
		RtClient   *rt = ws->rt;

		ws->rt = NULL;
		ws->dead = true;
		rt_client_closed(rt);
	}
	MemoryContextDelete(ws->cxt);
}
