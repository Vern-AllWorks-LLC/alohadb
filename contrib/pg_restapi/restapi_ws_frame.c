/*-------------------------------------------------------------------------
 *
 * restapi_ws_frame.c
 *	  WebSocket frame parser and message reassembly (RFC 6455, sections 5
 *	  and 7), written from the RFC.
 *
 *	  Server side rules enforced here: every client frame must be masked;
 *	  RSV bits must be zero (no extension is negotiated); unknown opcodes,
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
 * Copyright (c) 2026, AlohaDB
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
ws_parse_frame(uint8 *buf, size_t len, uint64 max_payload, WsFrame *f)
{
	size_t		pos = 2;
	uint64		plen;
	uint8		op;
	const uint8 *mask;

	if (len < 2)
		return 0;
	if (buf[0] & 0x70)
		return -WS_CLOSE_PROTOCOL;	/* RSV1-3 without an extension */
	op = buf[0] & 0x0F;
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
	if (plen > max_payload)
		return -WS_CLOSE_TOO_BIG;
	if (len < pos + 4)
		return 0;
	mask = buf + pos;
	pos += 4;
	if (len - pos < plen)
		return 0;

	for (uint64 i = 0; i < plen; i++)
		buf[pos + i] ^= mask[i & 3];

	f->fin = (buf[0] & 0x80) != 0;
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
	n = ws_parse_frame(buf, len, r->max_message, &f);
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
			ev->data = r->buf;
			ev->len = r->len;
			r->msg_opcode = 0;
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
				r->len = 0;
				reader_append(r, f.payload, f.len);
				ev->type = WS_EV_NONE;
				return n;
			}
			ev->opcode = f.opcode;
			ev->data = (char *) f.payload;
			ev->len = f.len;
			break;
	}

	/* a complete message */
	if (ev->opcode == WS_OP_TEXT && !ws_utf8_valid((uint8 *) ev->data, ev->len))
	{
		ev->type = WS_EV_ERROR;
		ev->close_code = WS_CLOSE_BAD_DATA;
		return -1;
	}
	ev->type = WS_EV_MESSAGE;
	return n;
}

/*
 * Header of an unmasked server frame with FIN set.  out must have room for
 * 10 bytes.  Returns the header length.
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
