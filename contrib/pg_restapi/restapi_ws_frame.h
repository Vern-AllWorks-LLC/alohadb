/*-------------------------------------------------------------------------
 *
 * restapi_ws_frame.h
 *	  WebSocket (RFC 6455) frame parsing and message reassembly for
 *	  pg_restapi.  No sockets, no SQL: the fuzz harness links this alone.
 *
 * Copyright (c) 2026, AlohaDB
 *
 * contrib/pg_restapi/restapi_ws_frame.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_WS_FRAME_H
#define RESTAPI_WS_FRAME_H

/* opcodes (RFC 6455 section 5.2) */
#define WS_OP_CONT		0x0
#define WS_OP_TEXT		0x1
#define WS_OP_BINARY	0x2
#define WS_OP_CLOSE		0x8
#define WS_OP_PING		0x9
#define WS_OP_PONG		0xA

/* close codes (section 7.4.1) */
#define WS_CLOSE_NORMAL			1000
#define WS_CLOSE_GOING_AWAY		1001
#define WS_CLOSE_PROTOCOL		1002
#define WS_CLOSE_NO_STATUS		1005	/* never sent on the wire */
#define WS_CLOSE_BAD_DATA		1007	/* invalid UTF-8 in a text message */
#define WS_CLOSE_POLICY			1008
#define WS_CLOSE_TOO_BIG		1009
#define WS_CLOSE_INTERNAL		1011
#define WS_CLOSE_TRY_AGAIN		1013

#define WS_MAX_HEADER			14		/* 2 + 8 (length) + 4 (mask) */

typedef struct WsFrame
{
	bool		fin;
	uint8		opcode;
	uint8	   *payload;		/* unmasked in place */
	uint64		len;
} WsFrame;

/* event reported by ws_reader_next() */
typedef enum WsEventType
{
	WS_EV_NONE,					/* frame consumed, nothing to report (a
								 * fragment, a pong) */
	WS_EV_MESSAGE,				/* complete text or binary message */
	WS_EV_PING,
	WS_EV_CLOSE,				/* close frame: close_code (1005 if none) */
	WS_EV_ERROR					/* protocol error: close with close_code */
} WsEventType;

typedef struct WsEvent
{
	WsEventType type;
	uint8		opcode;			/* WS_OP_TEXT / WS_OP_BINARY for messages */
	char	   *data;			/* valid until the next ws_reader_next() */
	size_t		len;
	int			close_code;
} WsEvent;

/* reassembly state of one connection */
typedef struct WsReader
{
	MemoryContext cxt;			/* for the fragment buffer */
	size_t		max_message;	/* limit for a (reassembled) message */
	uint8		msg_opcode;		/* opcode of the fragmented message being
								 * assembled, 0 if none */
	char	   *buf;
	size_t		len;
	size_t		cap;
} WsReader;

extern int	ws_parse_frame(uint8 *buf, size_t len, uint64 max_payload, WsFrame *f);
extern int	ws_reader_next(WsReader *r, uint8 *buf, size_t len, WsEvent *ev);
extern int	ws_frame_header(uint8 *out, uint8 opcode, uint64 len);
extern bool ws_utf8_valid(const uint8 *s, size_t len);
extern bool ws_close_code_valid(int code);

#endif							/* RESTAPI_WS_FRAME_H */
