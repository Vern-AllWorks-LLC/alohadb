/*-------------------------------------------------------------------------
 *
 * pg_js.h
 *	  Internal declarations of the JavaScript procedural language.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_js/pg_js.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_JS_H
#define PG_JS_H

#include "access/htup.h"
#include "fmgr.h"
#include "lib/ilist.h"
#include "storage/itemptr.h"
#include "utils/timestamp.h"

#include "quickjs.h"

/* settings (pg_js.c) */
extern int	pgjs_memory_limit_kb;
extern int	pgjs_time_limit_ms;
extern int	pgjs_max_time_limit_ms;
extern int	pgjs_max_contexts;
extern bool pgjs_context_reuse;
extern char *pgjs_fetch_allowed_hosts;
extern int	pgjs_fetch_timeout_ms;
extern int	pgjs_fetch_max_bytes;
extern int	pgjs_console_level;

/*
 * A JavaScript context: one runtime (heap) per function per calling role,
 * cached in the backend.  See README "pg_js" for the isolation model.
 */
typedef struct PgJsEntry
{
	dlist_node	lru;
	Oid			fn_oid;			/* InvalidOid for DO blocks / validation */
	Oid			userid;			/* role the code runs as */
	Oid			owner;			/* function owner (env access check) */
	TransactionId fn_xmin;
	ItemPointerData fn_tid;
	char	   *name;			/* "schema.function", for messages */
	MemoryContext mcxt;			/* long-lived allocations of this entry */

	JSRuntime  *rt;
	JSContext  *ctx;
	MemoryContext heap;			/* the engine heap (child of mcxt) */
	JSValue		internals;		/* object returned by the prelude */
	JSValue		func;			/* compiled function or handler */
	JSValue		this_val;		/* `this` for func (default export object) */
	bool		is_module;		/* source uses import/export */
	bool		is_edge;		/* module whose function takes (request jsonb) */
	bool		readonly;		/* STABLE/IMMUTABLE: SPI read-only */
	bool		is_trigger;

	/* argument / result type information */
	int			nargs;
	Oid		   *argtypes;
	Oid			rettype;
	bool		retset;

	/* per-call state */
	int			depth;			/* nesting of calls into this entry */
	TimestampTz deadline;		/* 0 = none */
	int			time_limit_ms;	/* the limit behind deadline */
	bool		timed_out;
	bool		broken;			/* an error escaped through the engine */
} PgJsEntry;

/* pg_js.c */
extern PgJsEntry *pgjs_current_entry(JSContext *ctx);
extern JSValue pgjs_throw_pg_error(JSContext *ctx, ErrorData *edata);
extern bool pgjs_interrupt_requested(PgJsEntry *e);

/* pg_js_convert.c */
extern JSValue pgjs_datum_to_js(JSContext *ctx, Datum d, bool isnull, Oid typoid);
extern Datum pgjs_js_to_datum(JSContext *ctx, JSValueConst v, Oid typoid, int32 typmod,
							  bool *isnull);
extern JSValue pgjs_tuple_to_js(JSContext *ctx, HeapTuple tup, TupleDesc desc);
extern HeapTuple pgjs_js_to_tuple(JSContext *ctx, JSValueConst v, TupleDesc desc);
extern char *pgjs_to_server_cstring(JSContext *ctx, JSValueConst v, size_t *len);
extern JSValue pgjs_new_string(JSContext *ctx, const char *s, size_t len);
extern void pgjs_check_exception(JSContext *ctx, JSValue v);

/* pg_js_native.c */
extern void pgjs_add_native(JSContext *ctx, JSValue native);
extern void pgjs_fetch_cleanup(void);

#endif							/* PG_JS_H */
