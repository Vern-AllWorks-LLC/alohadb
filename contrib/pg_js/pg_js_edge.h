/*-------------------------------------------------------------------------
 *
 * pg_js_edge.h
 *	  Hand-off of an HTTP response from a JavaScript edge function to the
 *	  HTTP API server (contrib/pg_restapi), within one backend.
 *
 *	  Before calling a function written in pg_js's language for
 *	  /functions/v1/<name>, pg_restapi points the rendezvous variable
 *	  PGJS_EDGE_RENDEZVOUS at a PgJsEdgeResponse with fn_oid set.  When that
 *	  function (the outermost JavaScript call) returns a Response object,
 *	  pg_js copies its status, headers and body bytes into the struct
 *	  (allocated in mcxt), sets filled, and returns SQL NULL.  pg_restapi
 *	  then sends the struct's response.  The variable is reset to NULL
 *	  after the call.  Neither module links against the other.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_js/pg_js_edge.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_JS_EDGE_H
#define PG_JS_EDGE_H

#define PGJS_EDGE_RENDEZVOUS	"pg_js_edge_response"
#define PGJS_EDGE_VERSION		1

/* the name of the language pg_js defines */
#define PGJS_LANGUAGE_NAME		"js"

typedef struct PgJsEdgeResponse
{
	int			version;		/* PGJS_EDGE_VERSION */
	Oid			fn_oid;			/* the function pg_restapi calls */
	MemoryContext mcxt;			/* where pg_js allocates the fields below */

	/* set by pg_js */
	bool		filled;
	int			status;			/* 200..599 */
	char	   *content_type;	/* or NULL */
	char	   *headers;		/* "Name: value\r\n" lines (validated; no
								 * Content-Type, Content-Length, hop-by-hop or
								 * CORS headers), or NULL */
	char	   *body;			/* body bytes, or NULL */
	int			body_len;
} PgJsEdgeResponse;

#endif							/* PG_JS_EDGE_H */
