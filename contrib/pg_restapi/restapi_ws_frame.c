/*-------------------------------------------------------------------------
 *
 * restapi_ws_frame.c
 *	  WebSocket frame parser and message reassembly (RFC 6455, sections 5
 *	  and 7), written from the RFC.
 *
 *	  Server side rules enforced here: every client frame must be masked;
 *	  RSV bits must be zero, except RSV1 on the first frame of a data
 *	  message when permessage-deflate (RFC 7692) was negotiated (the
 *	  message is then reported as compressed, and decompressed and UTF-8
 *	  checked by the caller, see restapi_ws_deflate.c); unknown opcodes,
 *	  fragmented or oversized (> 125 bytes) control frames, non-minimal
 *	  length encodings, a continuation without a started message and a new
 *	  data frame inside a fragmented message are protocol errors (1002);
 *	  a message above the size limit is 1009 (detected from the frame
 *	  header, before the payload is buffered); a text message or a close
 *	  reason that is not valid UTF-8 is 1007; close codes must be ones an
 *	  endpoint may send.  Control frames may arrive between fragments.
 *
 *	  The caller keeps the received bytes in one buffer and calls
 *	  ws_reader_next() until it returns 0 (needs more data): a frame is
 *	  only parsed once it is complete, so the buffer must be able to hold
 *	  max_message + WS_MAX_HEADER bytes.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_ws_frame.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "utils/memutils.h"

#include "restapi_ws_frame.h"

/*
 * Parse one complete client frame at buf.  Returns its total length (the
 * payload is unmasked in place), 0 if more bytes are needed, or minus the
 * close code for a protocol violation.  max_payload must be well below
 * INT_MAX.
 */
int
ws_parse_frame(uint8 *buf, size_t len, uint64 max_payload, bool rsv1_ok, WsFrame *f)
{
	size_t		pos = 2;
	uint64		plen;
	uint8		op;
	const uint8 *mask;

	if (len < 2)
		return 0;
	if (buf[0] & 0x30)
		return -WS_CLOSE_PROTOCOL;	/* RSV2-3: no extension defines them */
	op = buf[0] & 0x0F;
	/* RSV1 only with permessage-deflate, only on a message's first frame */
	if ((buf[0] & WS_RSV1) && (!rsv1_ok || op == WS_OP_CONT || op >= WS_OP_CLOSE))
		return -WS_CLOSE_PROTOCOL;
	switch (op)
	{
		case WS_OP_CONT:
		case WS_OP_TEXT:
		case WS_OP_BINARY:
			break;
		case WS_OP_CLOSE:
		case WS_OP_PING:
		case WS_OP_PONG:
			if (!(buf[0] & 0x80) || (buf[1] & 0x7F) > 125)
				return -WS_CLOSE_PROTOCOL;
			break;
		default:
			return -WS_CLOSE_PROTOCOL;
	}
	if (!(buf[1] & 0x80))
		return -WS_CLOSE_PROTOCOL;	/* client frames must be masked */

	plen = buf[1] & 0x7F;
	if (plen == 126)
	{
		if (len < 4)
			return 0;
		plen = ((uint64) buf[2] << 8) | buf[3];
		if (plen < 126)
			return -WS_CLOSE_PROTOCOL;	/* not the minimal encoding */
		pos = 4;
	}
	else if (plen == 127)
	{
		int			i;

		if (len < 10)
			return 0;
		if (buf[2] & 0x80)
			return -WS_CLOSE_PROTOCOL;	/* most significant bit must be 0 */
		plen = 0;
		for (i = 0; i < 8; i++)
			plen = (plen << 8) | buf[2 + i];
		if (plen <= 0xFFFF)
			return -WS_CLOSE_PROTOCOL;
		pos = 10;
	}
	if (plen > max_payload && op < WS_OP_CLOSE)
		return -WS_CLOSE_TOO_BIG;	/* control frames are <= 125 anyway */
	if (len < pos + 4)
		return 0;
	mask = buf + pos;
	pos += 4;
	if (len - pos < plen)
		return 0;

	for (uint64 i = 0; i < plen; i++)
		buf[pos + i] ^= mask[i & 3];

	f->fin = (buf[0] & 0x80) != 0;
	f->rsv1 = (buf[0] & WS_RSV1) != 0;
	f->opcode = op;
	f->payload = buf + pos;
	f->len = plen;
	return (int) (pos + plen);
}

/* Strict UTF-8 (RFC 3629): no overlongs, no surrogates, <= U+10FFFF. */
bool
ws_utf8_valid(const uint8 *s, size_t len)
{
	size_t		i = 0;

	while (i < len)
	{
		uint8		c = s[i];
		int			n;
		uint32		cp;

		if (c < 0x80)
		{
			i++;
			continue;
		}
		if (c >= 0xC2 && c <= 0xDF)
			n = 1, cp = c & 0x1F;
		else if (c >= 0xE0 && c <= 0xEF)
			n = 2, cp = c & 0x0F;
		else if (c >= 0xF0 && c <= 0xF4)
			n = 3, cp = c & 0x07;
		else
			return false;
		if (len - i <= (size_t) n)
			return false;
		for (int k = 1; k <= n; k++)
		{
			if ((s[i + k] & 0xC0) != 0x80)
				return false;
			cp = (cp << 6) | (s[i + k] & 0x3F);
		}
		if ((n == 2 && cp < 0x800) || (n == 3 && cp < 0x10000) ||
			cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF))
			return false;
		i += n + 1;
	}
	return true;
}

/* May a peer send this close code? (section 7.4, IANA registry) */
bool
ws_close_code_valid(int code)
{
	return (code >= 1000 && code <= 1003) ||
		(code >= 1007 && code <= 1014) ||
		(code >= 3000 && code <= 4999);
}

static void
reader_append(WsReader *r, const uint8 *data, size_t len)
{
	if (r->len + len > r->cap)
	{
		size_t		ncap = Max(r->cap * 2, (size_t) 4096);

		while (ncap < r->len + len)
			ncap *= 2;
		if (r->buf == NULL)
			r->buf = MemoryContextAlloc(r->cxt, ncap);
		else
			r->buf = repalloc(r->buf, ncap);
		r->cap = ncap;
	}
	if (len > 0)
		memcpy(r->buf + r->len, data, len);
	r->len += len;
}

/*
 * Consume the next complete frame of buf (len bytes) and report what it
 * means in *ev.  Returns the number of bytes consumed (> 0), 0 if the frame
 * is not complete yet, or -1 on a protocol error (ev->type = WS_EV_ERROR,
 * ev->close_code says why).  After an error the connection must be closed.
 */
int
ws_reader_next(WsReader *r, uint8 *buf, size_t len, WsEvent *ev)
{
	WsFrame		f;
	int			n;

	memset(ev, 0, sizeof(*ev));
	n = ws_parse_frame(buf, len, r->max_message, r->rsv1_ok, &f);
	if (n == 0)
		return 0;
	if (n < 0)
	{
		ev->type = WS_EV_ERROR;
		ev->close_code = -n;
		return -1;
	}

	switch (f.opcode)
	{
		case WS_OP_CLOSE:
			ev->type = WS_EV_CLOSE;
			if (f.len == 0)
				ev->close_code = WS_CLOSE_NO_STATUS;
			else if (f.len == 1)
			{
				ev->type = WS_EV_ERROR;
				ev->close_code = WS_CLOSE_PROTOCOL;
				return -1;
			}
			else
			{
				int			code = (f.payload[0] << 8) | f.payload[1];

				if (!ws_close_code_valid(code))
				{
					ev->type = WS_EV_ERROR;
					ev->close_code = WS_CLOSE_PROTOCOL;
					return -1;
				}
				if (!ws_utf8_valid(f.payload + 2, f.len - 2))
				{
					ev->type = WS_EV_ERROR;
					ev->close_code = WS_CLOSE_BAD_DATA;
					return -1;
				}
				ev->close_code = code;
			}
			return n;

		case WS_OP_PING:
			ev->type = WS_EV_PING;
			ev->data = (char *) f.payload;
			ev->len = f.len;
			return n;

		case WS_OP_PONG:
			ev->type = WS_EV_NONE;
			return n;

		case WS_OP_CONT:
			if (r->msg_opcode == 0)
			{
				ev->type = WS_EV_ERROR;
				ev->close_code = WS_CLOSE_PROTOCOL;
				return -1;
			}
			if (r->len + f.len > r->max_message)
			{
				ev->type = WS_EV_ERROR;
				ev->close_code = WS_CLOSE_TOO_BIG;
				return -1;
			}
			reader_append(r, f.payload, f.len);
			if (!f.fin)
			{
				ev->type = WS_EV_NONE;
				return n;
			}
			ev->opcode = r->msg_opcode;
			ev->compressed = r->msg_compressed;
			ev->data = r->buf;
			ev->len = r->len;
			r->msg_opcode = 0;
			r->msg_compressed = false;
			r->len = 0;			/* buffer content stays valid until the next
								 * append */
			break;

		default:				/* TEXT, BINARY */
			if (r->msg_opcode != 0)
			{
				ev->type = WS_EV_ERROR;
				ev->close_code = WS_CLOSE_PROTOCOL;
				return -1;
			}
			if (!f.fin)
			{
				r->msg_opcode = f.opcode;
				r->msg_compressed = f.rsv1;
				r->len = 0;
				reader_append(r, f.payload, f.len);
				ev->type = WS_EV_NONE;
				return n;
			}
			ev->opcode = f.opcode;
			ev->compressed = f.rsv1;
			ev->data = (char *) f.payload;
			ev->len = f.len;
			break;
	}

	/* a complete message (compressed text is checked once inflated) */
	if (ev->opcode == WS_OP_TEXT && !ev->compressed &&
		!ws_utf8_valid((uint8 *) ev->data, ev->len))
	{
		ev->type = WS_EV_ERROR;
		ev->close_code = WS_CLOSE_BAD_DATA;
		return -1;
	}
	ev->type = WS_EV_MESSAGE;
	return n;
}

/*
 * Header of an unmasked server frame with FIN set (opcode may include
 * WS_RSV1).  out must have room for 10 bytes.  Returns the header length.
 */
int
ws_frame_header(uint8 *out, uint8 opcode, uint64 len)
{
	out[0] = 0x80 | opcode;
	if (len < 126)
	{
		out[1] = (uint8) len;
		return 2;
	}
	if (len <= 0xFFFF)
	{
		out[1] = 126;
		out[2] = (uint8) (len >> 8);
		out[3] = (uint8) len;
		return 4;
	}
	out[1] = 127;
	for (int i = 0; i < 8; i++)
		out[2 + i] = (uint8) (len >> (56 - 8 * i));
	return 10;
}

/*
 * Binary broadcast push: type 0x03, then 1-byte sizes of join_ref, ref,
 * topic, event and metadata, the payload encoding, the five fields and the
 * payload (rest of the message).
 */
bool
ws_parse_broadcast_push(const uint8 *d, size_t len, WsBroadcastPush *p)
{
	size_t		off = 7;

	memset(p, 0, sizeof(*p));
	if (len < 7 || d[0] != 0x03 || d[6] > 1)
		return false;
	p->join_ref_len = d[1];
	p->ref_len = d[2];
	p->topic_len = d[3];
	p->event_len = d[4];
	p->meta_len = d[5];
	p->encoding = d[6];
	if (len < off + (size_t) p->join_ref_len + p->ref_len + p->topic_len +
		p->event_len + p->meta_len)
		return false;
	p->join_ref = (const char *) d + off;
	off += p->join_ref_len;
	p->ref = (const char *) d + off;
	off += p->ref_len;
	p->topic = (const char *) d + off;
	off += p->topic_len;
	p->event = (const char *) d + off;
	off += p->event_len;
	p->meta = (const char *) d + off;
	off += p->meta_len;
	p->payload = d + off;
	p->payload_len = len - off;
	return ws_utf8_valid((const uint8 *) p->topic, p->topic_len) &&
		ws_utf8_valid((const uint8 *) p->event, p->event_len) &&
		ws_utf8_valid((const uint8 *) p->join_ref, p->join_ref_len) &&
		ws_utf8_valid((const uint8 *) p->ref, p->ref_len) &&
		ws_utf8_valid((const uint8 *) p->meta, p->meta_len) &&
		memchr(p->topic, 0, p->topic_len) == NULL &&
		memchr(p->event, 0, p->event_len) == NULL &&
		memchr(p->join_ref, 0, p->join_ref_len) == NULL &&
		memchr(p->ref, 0, p->ref_len) == NULL &&
		memchr(p->meta, 0, p->meta_len) == NULL;
}

/*
 * Value of header "name" in a raw HTTP/1.1 header block of hlen bytes (the
 * request line is skipped), trimmed, palloc'd; NULL if absent.
 */
char *
ws_header_value(const char *raw, int hlen, const char *name)
{
	const char *p = memchr(raw, '\n', hlen);
	const char *end = raw + hlen;
	size_t		nlen = strlen(name);

	if (!p)
		return NULL;
	p++;
	while (p < end)
	{
		const char *eol = memchr(p, '\n', end - p);
		const char *v;
		const char *ve;

		if (!eol)
			break;
		if ((size_t) (eol - p) > nlen && p[nlen] == ':' &&
			pg_strncasecmp(p, name, nlen) == 0)
		{
			v = p + nlen + 1;
			ve = eol;
			if (ve > v && ve[-1] == '\r')
				ve--;
			while (v < ve && (*v == ' ' || *v == '\t'))
				v++;
			while (ve > v && (ve[-1] == ' ' || ve[-1] == '\t'))
				ve--;
			return pnstrdup(v, ve - v);
		}
		p = eol + 1;
	}
	return NULL;
}

/* Does a comma-separated header value contain token (case-insensitive)? */
bool
ws_header_has_token(const char *value, const char *token)
{
	size_t		tlen = strlen(token);
	const char *p = value;

	while (p && *p)
	{
		const char *e;
		const char *s;

		while (*p == ' ' || *p == '\t' || *p == ',')
			p++;
		s = p;
		e = strchr(p, ',');
		if (!e)
			e = p + strlen(p);
		p = e;
		while (e > s && (e[-1] == ' ' || e[-1] == '\t'))
			e--;
		if (e > s && (size_t) (e - s) == tlen && pg_strncasecmp(s, token, tlen) == 0)
			return true;
	}
	return false;
}
