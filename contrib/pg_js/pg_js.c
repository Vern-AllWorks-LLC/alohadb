/*-------------------------------------------------------------------------
 *
 * pg_js.c
 *	  JavaScript procedural language ("js"), built on an embedded ES2023+
 *	  engine (engine/: vendored source, MIT licence; see NOTICE).
 *
 *	  Two styles of function body:
 *
 *	  - A plain body: the statements of an async function whose parameters
 *	    are the SQL arguments (named as declared, or $1, $2, ...).  Its
 *	    return value (awaited) is converted to the SQL return type.
 *
 *	  - An ES module (the body uses import/export): its default export is
 *	    a function or an object with a fetch() method.  For a function
 *	    declared (request jsonb) -- an edge function served at
 *	    /functions/v1/<name> -- the handler gets a web-platform Request,
 *	    the env object and a context ({claims, role, waitUntil}); it may
 *	    return a Response.  Other module functions get the SQL arguments.
 *
 *	  Runtime model.  Each (function, calling role) pair gets its own engine
 *	  runtime and context, created on first use and cached in the backend
 *	  (LRU, pg_js.max_contexts), so module-level state survives between
 *	  calls by the same role in the same backend but is never shared with
 *	  another role or another function.  pg_js.context_reuse = off gives
 *	  every outermost call a fresh context.  Each runtime has a heap limit
 *	  (pg_js.memory_limit), a stack limit, and an interrupt handler that
 *	  stops the script on query cancel, statement_timeout, termination or
 *	  pg_js.time_limit.
 *
 *	  Error discipline.  SQL errors (longjmp) must never unwind through
 *	  engine frames.  Every native callback that can raise one catches it
 *	  (PG_TRY, with a subtransaction around SQL) and rethrows it as a
 *	  JavaScript exception; the call handler raises SQL errors only when
 *	  no engine frame of the runtime is active below the catch point.  An
 *	  entry whose engine state is suspect is dropped (and leaked), never
 *	  reused.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_js/pg_js.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <limits.h>

#include "access/htup_details.h"
#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "commands/trigger.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"

#include "pg_js.h"
#include "pg_js_edge.h"
#include "pg_js_prelude.h"
#include "utils/tuplestore.h"

PG_MODULE_MAGIC_EXT(.name = "pg_js",.version = "1.0");

PG_FUNCTION_INFO_V1(pg_js_call_handler);
PG_FUNCTION_INFO_V1(pg_js_inline_handler);
PG_FUNCTION_INFO_V1(pg_js_validator);
PG_FUNCTION_INFO_V1(pg_js_reset);
PG_FUNCTION_INFO_V1(pg_js_contexts);
PG_FUNCTION_INFO_V1(pg_js_engine_version);

/* settings */
int			pgjs_memory_limit_kb = 65536;
int			pgjs_time_limit_ms = 10000;
int			pgjs_max_time_limit_ms = 0;
int			pgjs_max_contexts = 32;
bool		pgjs_context_reuse = true;
char	   *pgjs_fetch_allowed_hosts = NULL;
int			pgjs_fetch_timeout_ms = 10000;
int			pgjs_fetch_max_bytes = 10 * 1024 * 1024;
int			pgjs_console_level = LOG;

static const struct config_enum_entry console_level_options[] = {
	{"debug5", DEBUG5, false},
	{"debug4", DEBUG4, false},
	{"debug3", DEBUG3, false},
	{"debug2", DEBUG2, false},
	{"debug1", DEBUG1, false},
	{"debug", DEBUG2, true},
	{"log", LOG, false},
	{"info", INFO, true},
	{"notice", NOTICE, false},
	{"warning", WARNING, false},
	{NULL, 0, false}
};

/*
 * Engine stack allowance per outermost call into a runtime: what the
 * kernel limit leaves above max_stack_depth (check_stack_depth() guards
 * every entry), between 256kB and 8MB.
 */
static size_t
pgjs_stack_size(void)
{
	ssize_t		rl = get_stack_depth_rlimit();
	ssize_t		a;

	if (rl <= 0)
		return 512 * 1024;
	a = rl - (ssize_t) max_stack_depth * 1024 - STACK_DEPTH_SLOP;
	return (size_t) Min(Max(a, 256 * 1024), 8 * 1024 * 1024);
}
#define PGJS_STACK_SIZE		pgjs_stack_size()

/* cached contexts, most recently used first */
static dlist_head entries = DLIST_STATIC_INIT(entries);
static int	n_entries = 0;

/* nesting of JavaScript calls in this backend */
static int	pgjs_call_depth = 0;

/* per-call state not kept in the entry */
typedef struct PgJsCall
{
	PgJsEntry  *entry;
	int			saved_in_engine;
	ErrorData  *stashed;		/* cancel/terminate error seen by a callback */
} PgJsCall;

static int	in_engine_count(PgJsEntry *e);

/* ----------------------------------------------------------------
 * Engine entry points: count frames so that an error escaping through
 * the engine can be detected and the entry discarded.
 * ---------------------------------------------------------------- */
static int	engine_frames = 0;	/* engine frames of all runtimes */

static inline JSValue
js_call(PgJsEntry *e, JSValueConst f, JSValueConst this_val, int argc, JSValueConst *argv)
{
	JSValue		r;

	engine_frames++;
	r = JS_Call(e->ctx, f, this_val, argc, argv);
	engine_frames--;
	return r;
}

static inline JSValue
js_eval(PgJsEntry *e, const char *src, size_t len, const char *name, int flags)
{
	JSValue		r;

	engine_frames++;
	r = JS_Eval(e->ctx, src, len, name, flags);
	engine_frames--;
	return r;
}

static inline int
js_run_job(PgJsEntry *e)
{
	JSContext  *jctx;
	int			r;

	engine_frames++;
	r = JS_ExecutePendingJob(e->rt, &jctx);
	engine_frames--;
	return r;
}

static int
in_engine_count(PgJsEntry *e)
{
	(void) e;
	return engine_frames;
}

/* ----------------------------------------------------------------
 * Errors
 * ---------------------------------------------------------------- */

PgJsEntry *
pgjs_current_entry(JSContext *ctx)
{
	return (PgJsEntry *) JS_GetContextOpaque(ctx);
}

static PgJsCall *current_call = NULL;

/* palloc'd copy of String(v), or NULL; never raises a SQL error */
static char *
safe_string(JSContext *ctx, JSValueConst v)
{
	const char *s = JS_ToCString(ctx, v);
	char	   *r;

	if (s == NULL)
	{
		JS_FreeValue(ctx, JS_GetException(ctx));
		return NULL;
	}
	r = pstrdup(s);
	JS_FreeCString(ctx, s);
	return r;
}

static char *
safe_prop_string(JSContext *ctx, JSValueConst obj, const char *prop)
{
	JSValue		v;
	char	   *r = NULL;

	if (!JS_IsObject(obj))
		return NULL;
	v = JS_GetPropertyStr(ctx, obj, prop);
	if (JS_IsException(v))
	{
		JS_FreeValue(ctx, JS_GetException(ctx));
		return NULL;
	}
	if (JS_IsString(v))
		r = safe_string(ctx, v);
	JS_FreeValue(ctx, v);
	return r;
}

/* JS UTF-8 text to the server encoding, falling back to the raw bytes */
static char *
to_server(char *s)
{
	char	   *volatile r = s;

	if (s == NULL || GetDatabaseEncoding() == PG_UTF8)
		return s;
	PG_TRY();
	{
		r = pg_any_to_server(s, strlen(s), PG_UTF8);
	}
	PG_CATCH();
	{
		FlushErrorState();
	}
	PG_END_TRY();
	return r;
}

/*
 * A stack trace for messages: frames of the built-in prelude dropped,
 * trailing white space trimmed; NULL if nothing is left.
 */
static char *
clean_stack(char *stack)
{
	StringInfoData out;
	char	   *line;
	char	   *save;

	if (stack == NULL)
		return NULL;
	initStringInfo(&out);
	for (line = strtok_r(stack, "\n", &save); line; line = strtok_r(NULL, "\n", &save))
	{
		if (strstr(line, "<pg_js prelude>") != NULL || strspn(line, " \t\r") == strlen(line))
			continue;
		if (out.len > 0)
			appendStringInfoChar(&out, '\n');
		appendStringInfoString(&out, line);
	}
	return out.len > 0 ? out.data : NULL;
}

/*
 * Raise the pending JavaScript exception of e as a SQL error.
 */
pg_noreturn static void
report_exception(PgJsEntry *e)
{
	JSContext  *ctx = e->ctx;
	JSValue		exc = JS_GetException(ctx);
	char	   *msg = NULL;
	char	   *stack;
	char	   *sqlstate;
	char	   *detail;
	char	   *hint;
	int			code = ERRCODE_EXTERNAL_ROUTINE_EXCEPTION;

	if (current_call && current_call->stashed)
	{
		ErrorData  *ed = current_call->stashed;

		current_call->stashed = NULL;
		JS_FreeValue(ctx, exc);
		ReThrowError(ed);
	}
	if (QueryCancelPending || ProcDiePending)
	{
		JS_FreeValue(ctx, exc);
		CHECK_FOR_INTERRUPTS();
		ereport(ERROR,
				(errcode(ERRCODE_QUERY_CANCELED),
				 errmsg("JavaScript function \"%s\" was interrupted", e->name)));
	}
	if (e->timed_out)
	{
		JS_FreeValue(ctx, exc);
		ereport(ERROR,
				(errcode(ERRCODE_QUERY_CANCELED),
				 errmsg("JavaScript function \"%s\" exceeded the time limit of %d ms",
						e->name, e->time_limit_ms),
				 errhint("The limit is set by pg_js.time_limit.")));
	}

	if (JS_IsNull(exc) || JS_IsUninitialized(exc))
	{
		/*
		 * The engine could not even allocate its out-of-memory error.  The
		 * heap's blocks stay allocated after the objects are freed, so its
		 * size shows whether the limit was reached.
		 */
		if (e->heap && pgjs_memory_limit_kb > 0 &&
			MemoryContextMemAllocated(e->heap, true) >= (Size) pgjs_memory_limit_kb * 1024 * 9 / 10)
			msg = pstrdup("InternalError: out of memory");
	}
	if (msg == NULL && (JS_IsError(exc) || JS_IsObject(exc)))
	{
		char	   *name = safe_prop_string(ctx, exc, "name");
		char	   *message = safe_prop_string(ctx, exc, "message");

		if (name && message && message[0])
			msg = psprintf("%s: %s", name, message);
		else if (JS_IsError(exc))
			msg = name ? name : message;
	}
	if (msg == NULL)
	{
		/* a thrown non-Error: its JSON form when it has one */
		JSValue		j = JS_IsObject(exc) ? JS_JSONStringify(ctx, exc, JS_UNDEFINED, JS_UNDEFINED) : JS_UNDEFINED;

		if (JS_IsException(j))
			JS_FreeValue(ctx, JS_GetException(ctx));
		else if (JS_IsString(j))
			msg = safe_string(ctx, j);
		JS_FreeValue(ctx, j);
		if (msg == NULL)
			msg = safe_string(ctx, exc);
		if (msg)
			msg = psprintf("uncaught exception: %s", msg);
		else
			msg = "uncaught exception";
	}
	stack = safe_prop_string(ctx, exc, "stack");
	sqlstate = safe_prop_string(ctx, exc, "sqlstate");
	detail = safe_prop_string(ctx, exc, "detail");
	hint = safe_prop_string(ctx, exc, "hint");
	if (sqlstate && strlen(sqlstate) == 5 &&
		strspn(sqlstate, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ") == 5)
		code = MAKE_SQLSTATE(sqlstate[0], sqlstate[1], sqlstate[2], sqlstate[3], sqlstate[4]);
	else if (strstr(msg, "out of memory") && strncmp(msg, "InternalError", 13) == 0)
	{
		code = ERRCODE_PROGRAM_LIMIT_EXCEEDED;
		hint = "The JavaScript heap of each context is limited by pg_js.memory_limit.";
		e->broken = true;		/* not corrupt, but full: start afresh */
	}
	else if (strstr(msg, "stack overflow") && strncmp(msg, "InternalError", 13) == 0)
		code = ERRCODE_STATEMENT_TOO_COMPLEX;
	JS_FreeValue(ctx, exc);
	stack = clean_stack(stack);
	ereport(ERROR,
			(errcode(code),
			 errmsg("%s", to_server(msg)),
			 detail ? errdetail("%s", to_server(detail)) : 0,
			 hint ? errhint("%s", to_server(hint)) : 0,
			 stack ? errcontext("JavaScript stack:\n%s", to_server(stack)) : 0,
			 errcontext("JavaScript function \"%s\"", e->name)));
	pg_unreachable();
}

void
pgjs_check_exception(JSContext *ctx, JSValue v)
{
	if (JS_IsException(v))
		report_exception(pgjs_current_entry(ctx));
}

/*
 * Turn a caught SQL error into a JavaScript exception (SqlError with
 * sqlstate, detail, hint).  Cancel / timeout / shutdown errors are made
 * uncatchable and re-raised as themselves when the call unwinds.  Takes
 * ownership of ed (allocated in the caller's memory context, which lives
 * as long as the current call).
 */
JSValue
pgjs_throw_pg_error(JSContext *ctx, ErrorData *ed)
{
	JSValue		err;
	char	   *msg = ed->message ? ed->message : "error";
	bool		stashed = false;

	if (GetDatabaseEncoding() != PG_UTF8)
	{
		PG_TRY();
		{
			msg = pg_server_to_any(msg, strlen(msg), PG_UTF8);
		}
		PG_CATCH();
		{
			FlushErrorState();
		}
		PG_END_TRY();
	}
	JS_ThrowPlainError(ctx, "%s", msg);
	err = JS_GetException(ctx);
	JS_SetPropertyStr(ctx, err, "name", JS_NewString(ctx, "SqlError"));
	JS_SetPropertyStr(ctx, err, "sqlstate", JS_NewString(ctx, unpack_sql_state(ed->sqlerrcode)));
	if (ed->detail)
		JS_SetPropertyStr(ctx, err, "detail", JS_NewString(ctx, ed->detail));
	if (ed->hint)
		JS_SetPropertyStr(ctx, err, "hint", JS_NewString(ctx, ed->hint));
	if (ERRCODE_TO_CATEGORY(ed->sqlerrcode) == ERRCODE_OPERATOR_INTERVENTION ||
		ed->sqlerrcode == ERRCODE_QUERY_CANCELED)
	{
		if (current_call && current_call->stashed == NULL)
		{
			current_call->stashed = ed;
			stashed = true;
		}
		JS_SetUncatchableError(ctx, err);
	}
	if (!stashed)
		FreeErrorData(ed);
	return JS_Throw(ctx, err);
}

bool
pgjs_interrupt_requested(PgJsEntry *e)
{
	if (QueryCancelPending || ProcDiePending)
		return true;
	if (e && e->deadline != 0 && GetCurrentTimestamp() >= e->deadline)
	{
		e->timed_out = true;
		return true;
	}
	return false;
}

static int
interrupt_handler(JSContext *ctx, void *opaque)
{
	return pgjs_interrupt_requested((PgJsEntry *) opaque) ? 1 : 0;
}

/* ----------------------------------------------------------------
 * Engine memory: each runtime allocates from its own memory context, so
 * dropping a runtime frees everything it ever allocated, whatever state
 * an error left its objects in.  Allocation failures return NULL (the
 * engine then throws its own out-of-memory error), never a SQL error.
 * ---------------------------------------------------------------- */
#define PGJS_ALLOC_FLAGS	(MCXT_ALLOC_HUGE | MCXT_ALLOC_NO_OOM)

/*
 * Each block starts with its requested size: the engine writes up to the
 * "usable size" of a block (it grows strings in place), so that must be
 * exactly what was asked for, never the allocator's rounded-up chunk.
 */
#define PGJS_HDR	MAXALIGN(sizeof(size_t))

static void *
pgjs_alloc(MemoryContext cxt, size_t size, int flags)
{
	char	   *p;

	if (size > SIZE_MAX - PGJS_HDR)
		return NULL;
	p = MemoryContextAllocExtended(cxt, size + PGJS_HDR, PGJS_ALLOC_FLAGS | flags);
	if (p == NULL)
		return NULL;
	*(size_t *) p = size;
	return p + PGJS_HDR;
}

static void *
pgjs_calloc(void *opaque, size_t count, size_t size)
{
	if (size != 0 && count > SIZE_MAX / size)
		return NULL;
	return pgjs_alloc((MemoryContext) opaque, count * size, MCXT_ALLOC_ZERO);
}

static void *
pgjs_malloc(void *opaque, size_t size)
{
	return pgjs_alloc((MemoryContext) opaque, size, 0);
}

static void
pgjs_free(void *opaque, void *ptr)
{
	if (ptr)
		pfree((char *) ptr - PGJS_HDR);
}

static void *
pgjs_realloc(void *opaque, void *ptr, size_t size)
{
	char	   *p;

	if (ptr == NULL)
		return pgjs_malloc(opaque, size);
	if (size > SIZE_MAX - PGJS_HDR)
		return NULL;
	p = repalloc_extended((char *) ptr - PGJS_HDR, size + PGJS_HDR, PGJS_ALLOC_FLAGS);
	if (p == NULL)
		return NULL;
	*(size_t *) p = size;
	return p + PGJS_HDR;
}

static size_t
pgjs_usable_size(const void *ptr)
{
	return ptr ? *(const size_t *) ((const char *) ptr - PGJS_HDR) : 0;
}

static const JSMallocFunctions pgjs_malloc_funcs = {
	pgjs_calloc, pgjs_malloc, pgjs_free, pgjs_realloc, pgjs_usable_size
};

/* a runtime whose memory lives in cxt (deleted with it) */
static JSRuntime *
new_js_runtime(MemoryContext cxt, MemoryContext *heap)
{
	MemoryContext rtcxt = AllocSetContextCreate(cxt, "pg_js heap", ALLOCSET_DEFAULT_SIZES);
	JSRuntime  *rt = JS_NewRuntime2(&pgjs_malloc_funcs, rtcxt);

	if (heap)
		*heap = rtcxt;

	if (rt == NULL)
		ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("could not create a JavaScript runtime")));
	JS_SetMemoryLimit(rt, (size_t) pgjs_memory_limit_kb * 1024);
	JS_SetCanBlock(rt, false);
	JS_UpdateStackTop(rt);
	JS_SetMaxStackSize(rt, PGJS_STACK_SIZE);
	return rt;
}

/* ----------------------------------------------------------------
 * Entries (contexts)
 * ---------------------------------------------------------------- */

/*
 * Free an entry and its runtime.  The engine heap is a child of e->mcxt,
 * so this releases all of it without running the engine's own teardown
 * (which would trip over objects an error left unreferenced).
 */
static void
free_entry(PgJsEntry *e)
{
	Assert(e->depth == 0);
	MemoryContextDelete(e->mcxt);
}

static void
drop_entry(PgJsEntry *e)
{
	dlist_delete(&e->lru);
	n_entries--;
	free_entry(e);
}

/* the prelude compiled once per backend (engine bytecode, our own source) */
static uint8_t *prelude_bytecode = NULL;
static size_t prelude_bytecode_len = 0;

/* evaluate the prelude script in e, returning its function */
static JSValue
load_prelude(PgJsEntry *e)
{
	JSContext  *ctx = e->ctx;
	JSValue		fn;
	JSValue		r;

	if (prelude_bytecode == NULL)
	{
		size_t		len;
		uint8_t    *buf;

		fn = js_eval(e, pgjs_prelude_src, strlen(pgjs_prelude_src), "<pg_js prelude>",
					 JS_EVAL_TYPE_GLOBAL | JS_EVAL_FLAG_COMPILE_ONLY);
		if (JS_IsException(fn))
			report_exception(e);
		buf = JS_WriteObject(ctx, &len, fn, JS_WRITE_OBJ_BYTECODE);
		if (buf)
		{
			uint8_t    *copy = MemoryContextAlloc(TopMemoryContext, len);

			memcpy(copy, buf, len);
			js_free(ctx, buf);
			prelude_bytecode = copy;
			prelude_bytecode_len = len;
		}
		else
			JS_FreeValue(ctx, JS_GetException(ctx));
	}
	else
	{
		fn = JS_ReadObject(ctx, prelude_bytecode, prelude_bytecode_len, JS_READ_OBJ_BYTECODE);
		if (JS_IsException(fn))
			report_exception(e);
	}
	engine_frames++;
	r = JS_EvalFunction(ctx, fn);
	engine_frames--;
	if (JS_IsException(r))
		report_exception(e);
	return r;
}

/* a runtime and context with the web APIs installed */
static void
init_runtime(PgJsEntry *e)
{
	JSValue		prelude;
	JSValue		native;

	e->rt = new_js_runtime(e->mcxt, &e->heap);
	JS_SetInterruptHandler(e->rt, interrupt_handler, e);
	e->ctx = JS_NewContext(e->rt);
	if (e->ctx == NULL)
		ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("could not create a JavaScript context")));
	JS_SetContextOpaque(e->ctx, e);
	JS_AddIntrinsicDOMException(e->ctx);
	e->internals = JS_UNDEFINED;
	e->func = JS_UNDEFINED;
	e->this_val = JS_UNDEFINED;

	prelude = load_prelude(e);
	native = JS_NewObject(e->ctx);
	pgjs_add_native(e->ctx, native);
	e->internals = js_call(e, prelude, JS_UNDEFINED, 1, (JSValueConst *) &native);
	JS_FreeValue(e->ctx, prelude);
	JS_FreeValue(e->ctx, native);
	if (JS_IsException(e->internals))
	{
		e->internals = JS_UNDEFINED;
		report_exception(e);
	}
}

static bool
valid_identifier(const char *s)
{
	static const char *const reserved[] = {
		"arguments", "await", "break", "case", "catch", "class", "const", "continue",
		"debugger", "default", "delete", "do", "else", "enum", "eval", "export", "extends",
		"false", "finally", "for", "function", "if", "implements", "import", "in",
		"instanceof", "interface", "let", "new", "null", "package", "private",
		"protected", "public", "return", "static", "super", "switch", "this", "throw",
		"true", "try", "typeof", "var", "void", "while", "with", "yield", NULL
	};

	if (!(isalpha((unsigned char) s[0]) || s[0] == '_' || s[0] == '$'))
		return false;
	for (const char *p = s + 1; *p; p++)
		if (!(isalnum((unsigned char) *p) || *p == '_' || *p == '$'))
			return false;
	for (int i = 0; reserved[i]; i++)
		if (strcmp(s, reserved[i]) == 0)
			return false;
	return true;
}

/* the source of a plain body wrapped as an async function */
static char *
wrap_body(const char *src, int nargs, char **argnames, bool is_trigger)
{
	StringInfoData buf;

	initStringInfo(&buf);
	appendStringInfoString(&buf, "(async function (");
	if (is_trigger)
		appendStringInfoString(&buf, "NEW, OLD, TG");
	else
		for (int i = 0; i < nargs; i++)
		{
			if (i > 0)
				appendStringInfoString(&buf, ", ");
			if (argnames && argnames[i] && argnames[i][0] && valid_identifier(argnames[i]))
				appendStringInfoString(&buf, argnames[i]);
			else
				appendStringInfo(&buf, "$%d", i + 1);
		}
	/* the body starts on line 1, so engine line numbers are body lines */
	appendStringInfo(&buf, ") {%s\n})", src);
	return buf.data;
}

/*
 * Does the source contain an import or export statement?  Scans tokens,
 * skipping comments and string / template literals; `import(` and
 * `import.meta` are expressions, not statements.
 */
static bool
source_is_module(const char *s)
{
	const char *p = s;
	char		prev = ';';		/* last significant character */

	while (*p)
	{
		if (p[0] == '/' && p[1] == '/')
		{
			while (*p && *p != '\n')
				p++;
			continue;
		}
		if (p[0] == '/' && p[1] == '*')
		{
			p += 2;
			while (*p && !(p[0] == '*' && p[1] == '/'))
				p++;
			if (*p)
				p += 2;
			continue;
		}
		if (*p == '"' || *p == '\'' || *p == '`')
		{
			char		q = *p++;

			while (*p && *p != q)
			{
				if (*p == '\\' && p[1])
					p++;
				p++;
			}
			if (*p)
				p++;
			prev = q;
			continue;
		}
		if (isalpha((unsigned char) *p) || *p == '_' || *p == '$')
		{
			const char *w = p;
			size_t		n;

			while (isalnum((unsigned char) *p) || *p == '_' || *p == '$')
				p++;
			n = p - w;
			/* a statement keyword: after ; { } or at the start */
			if ((prev == ';' || prev == '{' || prev == '}') &&
				((n == 6 && strncmp(w, "export", 6) == 0) ||
				 (n == 6 && strncmp(w, "import", 6) == 0)))
			{
				const char *q = p;

				while (*q == ' ' || *q == '\t' || *q == '\n' || *q == '\r')
					q++;
				if (w[0] == 'e' && (isalpha((unsigned char) *q) || *q == '{' || *q == '*'))
					return true;
				if (w[0] == 'i' && (isalpha((unsigned char) *q) || *q == '{' || *q == '*' ||
									*q == '"' || *q == '\'' || *q == '_' || *q == '$'))
					return true;
			}
			prev = 'a';
			continue;
		}
		if (!isspace((unsigned char) *p))
			prev = *p;
		else if (*p == '\n' && prev != ',' && prev != '(' && prev != '=' && prev != '.')
			prev = ';';			/* a line break may end a statement */
		p++;
	}
	return false;
}

typedef struct PgJsSource
{
	char	   *src;
	int			nargs;
	char	  **argnames;
	bool		is_trigger;
	bool		is_module;
} PgJsSource;

static void
load_source(HeapTuple procTup, PgJsSource *s)
{
	Form_pg_proc proc = (Form_pg_proc) GETSTRUCT(procTup);
	Datum		d;
	Oid		   *types;
	d = SysCacheGetAttrNotNull(PROCOID, procTup, Anum_pg_proc_prosrc);
	s->src = TextDatumGetCString(d);
	s->is_trigger = proc->prorettype == TRIGGEROID;
	{
		char	   *modes;

		s->nargs = get_func_arg_info(procTup, &types, &s->argnames, &modes);
		/* only IN arguments are parameters */
		if (modes)
		{
			int			j = 0;

			for (int i = 0; i < s->nargs; i++)
				if (modes[i] == PROARGMODE_IN || modes[i] == PROARGMODE_INOUT ||
					modes[i] == PROARGMODE_VARIADIC)
				{
					if (s->argnames)
						s->argnames[j] = s->argnames[i];
					j++;
				}
			s->nargs = j;
		}
	}
	s->is_module = source_is_module(s->src);
}

/* qualified name for messages and stack traces */
static char *
proc_name(Form_pg_proc proc)
{
	char	   *nsp = get_namespace_name(proc->pronamespace);

	return psprintf("%s.%s", nsp ? nsp : "?", NameStr(proc->proname));
}

static JSValue await_value(PgJsEntry *e, JSValue v);

/*
 * Compile the function (and, for a module, evaluate it).  Runs user code,
 * so it is called with the per-call limits in place.
 */
static void
compile_entry(PgJsEntry *e, const PgJsSource *s)
{
	JSContext  *ctx = e->ctx;

	e->is_module = s->is_module;
	if (!s->is_module)
	{
		char	   *wrapped = wrap_body(s->src, s->nargs, s->argnames, s->is_trigger);
		JSValue		f = js_eval(e, wrapped, strlen(wrapped), e->name, JS_EVAL_TYPE_GLOBAL);

		pfree(wrapped);
		if (JS_IsException(f))
			report_exception(e);
		e->func = f;
		e->this_val = JS_UNDEFINED;
		return;
	}
	{
		JSValue		mod = js_eval(e, s->src, strlen(s->src), e->name,
								  JS_EVAL_TYPE_MODULE | JS_EVAL_FLAG_COMPILE_ONLY);
		JSModuleDef *m;
		JSValue		r;
		JSValue		ns;
		JSValue		def;

		if (JS_IsException(mod))
			report_exception(e);
		m = (JSModuleDef *) JS_VALUE_GET_PTR(mod);
		engine_frames++;
		r = JS_EvalFunction(ctx, mod);
		engine_frames--;
		if (JS_IsException(r))
			report_exception(e);
		r = await_value(e, r);
		JS_FreeValue(ctx, r);
		ns = JS_GetModuleNamespace(ctx, m);
		if (JS_IsException(ns))
			report_exception(e);
		def = JS_GetPropertyStr(ctx, ns, "default");
		JS_FreeValue(ctx, ns);
		if (JS_IsException(def))
			report_exception(e);
		if (!OidIsValid(e->fn_oid))
		{
			/* a DO block: running the module was the point */
			JS_FreeValue(ctx, def);
			e->func = JS_NULL;
			return;
		}
		if (JS_IsFunction(ctx, def))
		{
			e->func = def;
			e->this_val = JS_UNDEFINED;
		}
		else if (JS_IsObject(def))
		{
			JSValue		f = JS_GetPropertyStr(ctx, def, "fetch");

			if (JS_IsException(f))
				report_exception(e);
			if (!JS_IsFunction(ctx, f))
			{
				JS_FreeValue(ctx, f);
				JS_FreeValue(ctx, def);
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_FUNCTION_DEFINITION),
						 errmsg("the default export of JavaScript module \"%s\" has no fetch() method", e->name)));
			}
			e->func = f;
			e->this_val = def;
		}
		else
		{
			JS_FreeValue(ctx, def);
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_FUNCTION_DEFINITION),
					 errmsg("JavaScript module \"%s\" must export default a function or an object with a fetch() method",
							e->name)));
		}
	}
}

static PgJsEntry *
new_entry(Oid fn_oid, const char *name, Oid owner)
{
	MemoryContext mcxt = AllocSetContextCreate(TopMemoryContext, "pg_js context",
											   ALLOCSET_SMALL_SIZES);
	PgJsEntry  *e = MemoryContextAllocZero(mcxt, sizeof(PgJsEntry));

	e->mcxt = mcxt;
	e->fn_oid = fn_oid;
	e->userid = GetUserId();
	e->owner = owner;
	e->name = MemoryContextStrdup(mcxt, name);
	e->func = JS_UNDEFINED;
	e->this_val = JS_UNDEFINED;
	e->internals = JS_UNDEFINED;
	return e;
}

/*
 * The cached entry for a function and the current role, creating (but not
 * compiling) it as needed.  *src is set when the entry needs compiling.
 */
static PgJsEntry *
get_entry(Oid fn_oid, PgJsSource *src, bool *fresh)
{
	HeapTuple	procTup;
	Form_pg_proc proc;
	Oid			userid = GetUserId();
	PgJsEntry  *e = NULL;
	dlist_mutable_iter it;

	procTup = SearchSysCache1(PROCOID, ObjectIdGetDatum(fn_oid));
	if (!HeapTupleIsValid(procTup))
		elog(ERROR, "cache lookup failed for function %u", fn_oid);
	proc = (Form_pg_proc) GETSTRUCT(procTup);

	dlist_foreach_modify(it, &entries)
	{
		PgJsEntry  *c = dlist_container(PgJsEntry, lru, it.cur);

		if (c->fn_oid != fn_oid || c->userid != userid)
			continue;
		if (c->broken || !pgjs_context_reuse ||
			c->fn_xmin != HeapTupleHeaderGetRawXmin(procTup->t_data) ||
			!ItemPointerEquals(&c->fn_tid, &procTup->t_self))
		{
			if (c->depth == 0)
				drop_entry(c);
			continue;
		}
		e = c;
		break;
	}
	if (e)
	{
		dlist_move_head(&entries, &e->lru);
		ReleaseSysCache(procTup);
		*fresh = false;
		return e;
	}

	e = new_entry(fn_oid, proc_name(proc), proc->proowner);
	e->fn_xmin = HeapTupleHeaderGetRawXmin(procTup->t_data);
	e->fn_tid = procTup->t_self;
	e->readonly = proc->provolatile != PROVOLATILE_VOLATILE;
	e->rettype = proc->prorettype;
	e->retset = proc->proretset;
	{
		MemoryContext old = MemoryContextSwitchTo(e->mcxt);

		load_source(procTup, src);
		MemoryContextSwitchTo(old);
	}
	e->nargs = src->nargs;
	e->is_trigger = src->is_trigger;
	e->is_edge = src->is_module && src->nargs == 1 && proc->pronargs == 1 &&
		proc->proargtypes.values[0] == JSONBOID;
	ReleaseSysCache(procTup);

	/* evict the least recently used idle entries beyond the cap */
	while (n_entries >= pgjs_max_contexts)
	{
		dlist_iter	rit;
		PgJsEntry  *victim = NULL;

		dlist_reverse_foreach(rit, &entries)
		{
			PgJsEntry  *c = dlist_container(PgJsEntry, lru, rit.cur);

			if (c->depth == 0)
			{
				victim = c;
				break;
			}
		}
		if (victim == NULL)
			break;
		drop_entry(victim);
	}

	PG_TRY();
	{
		init_runtime(e);
	}
	PG_CATCH();
	{
		free_entry(e);
		PG_RE_THROW();
	}
	PG_END_TRY();
	dlist_push_head(&entries, &e->lru);
	n_entries++;
	*fresh = true;
	return e;
}

/* ----------------------------------------------------------------
 * Promises, jobs and timers
 * ---------------------------------------------------------------- */

static void
check_deadline(PgJsEntry *e)
{
	CHECK_FOR_INTERRUPTS();
	if (e->deadline != 0 && GetCurrentTimestamp() >= e->deadline)
	{
		e->timed_out = true;
		ereport(ERROR,
				(errcode(ERRCODE_QUERY_CANCELED),
				 errmsg("JavaScript function \"%s\" exceeded the time limit of %d ms",
						e->name, e->time_limit_ms),
				 errhint("The limit is set by pg_js.time_limit.")));
	}
}

/* run timers that are due; returns ms until the next one, or -1 */
static double
run_timers(PgJsEntry *e)
{
	JSValue		f = JS_GetPropertyStr(e->ctx, e->internals, "runTimers");
	JSValue		r = js_call(e, f, e->internals, 0, NULL);
	double		d = -1;

	JS_FreeValue(e->ctx, f);
	if (JS_IsException(r))
		report_exception(e);
	JS_ToFloat64(e->ctx, &d, r);
	JS_FreeValue(e->ctx, r);
	return d;
}

static void
sleep_ms(PgJsEntry *e, double ms)
{
	TimestampTz until = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), (int64) ceil(ms));

	for (;;)
	{
		TimestampTz now = GetCurrentTimestamp();
		long		left;

		check_deadline(e);
		if (now >= until)
			break;
		left = (long) ((until - now) / 1000);
		pg_usleep(Min(Max(left, 1), 10) * 1000L);
	}
}

/* run queued jobs (promise reactions) until none is left */
static void
drain_jobs(PgJsEntry *e)
{
	for (;;)
	{
		int			r = js_run_job(e);

		if (r < 0)
			report_exception(e);
		if (r == 0)
			break;
	}
}

/* Settle v if it is a promise, running jobs and timers; consumes v. */
static JSValue
await_value(PgJsEntry *e, JSValue v)
{
	JSContext  *ctx = e->ctx;

	if (!JS_IsPromise(v))
		return v;
	for (;;)
	{
		JSPromiseStateEnum st = JS_PromiseState(ctx, v);

		if (st == JS_PROMISE_FULFILLED)
		{
			JSValue		r = JS_PromiseResult(ctx, v);

			JS_FreeValue(ctx, v);
			return r;
		}
		if (st == JS_PROMISE_REJECTED)
		{
			JSValue		r = JS_PromiseResult(ctx, v);

			JS_FreeValue(ctx, v);
			JS_Throw(ctx, r);
			report_exception(e);
		}
		{
			int			r = js_run_job(e);

			if (r < 0)
			{
				JS_FreeValue(ctx, v);
				report_exception(e);
			}
			if (r > 0)
				continue;
		}
		{
			double		d = run_timers(e);

			if (d == 0)
				continue;
			if (d < 0)
			{
				JS_FreeValue(ctx, v);
				ereport(ERROR,
						(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
						 errmsg("the promise returned by JavaScript function \"%s\" never settled", e->name),
						 errdetail("No promise jobs or timers were pending.")));
			}
			sleep_ms(e, d);
		}
	}
}

/* ----------------------------------------------------------------
 * Calls
 * ---------------------------------------------------------------- */

static void
begin_outer_call(PgJsEntry *e)
{
	JS_UpdateStackTop(e->rt);
	JS_SetMaxStackSize(e->rt, PGJS_STACK_SIZE);
	JS_SetMemoryLimit(e->rt, (size_t) pgjs_memory_limit_kb * 1024);
	e->timed_out = false;
	/* pg_js.time_limit, capped by pg_js.max_time_limit */
	e->time_limit_ms = pgjs_time_limit_ms;
	if (pgjs_max_time_limit_ms > 0 &&
		(e->time_limit_ms == 0 || e->time_limit_ms > pgjs_max_time_limit_ms))
		e->time_limit_ms = pgjs_max_time_limit_ms;
	e->deadline = e->time_limit_ms > 0 ?
		TimestampTzPlusMilliseconds(GetCurrentTimestamp(), e->time_limit_ms) : 0;
}

static void
end_outer_call(PgJsEntry *e)
{
	e->deadline = 0;
	if (!e->broken && !JS_IsUndefined(e->internals))
	{
		JSValue		f = JS_GetPropertyStr(e->ctx, e->internals, "clearTimers");
		JSValue		r = js_call(e, f, e->internals, 0, NULL);

		JS_FreeValue(e->ctx, f);
		if (JS_IsException(r))
			JS_FreeValue(e->ctx, JS_GetException(e->ctx));
		JS_FreeValue(e->ctx, r);
	}
}

static JSValue
call_internal(PgJsEntry *e, const char *name, int argc, JSValueConst *argv)
{
	JSValue		f = JS_GetPropertyStr(e->ctx, e->internals, name);
	JSValue		r = js_call(e, f, e->internals, argc, argv);

	JS_FreeValue(e->ctx, f);
	if (JS_IsException(r))
		report_exception(e);
	return r;
}

static bool
is_response(PgJsEntry *e, JSValueConst v)
{
	JSValue		r;
	bool		b;

	if (!JS_IsObject(v))
		return false;
	r = call_internal(e, "isResponse", 1, &v);
	b = JS_ToBool(e->ctx, r);
	JS_FreeValue(e->ctx, r);
	return b;
}

static bool
header_ok(const char *name, const char *value)
{
	static const char *const dropped[] = {
		"content-type", "content-length", "transfer-encoding", "connection", "keep-alive",
		"upgrade", "te", "trailer", "proxy-connection", "access-control-allow-origin",
		"access-control-allow-methods", "access-control-allow-headers", NULL
	};

	if (name[0] == '\0' || strlen(name) > 256 || strlen(value) > 8192)
		return false;
	for (const char *p = name; *p; p++)
		if (!(isalnum((unsigned char) *p) || strchr("!#$%&'*+-.^_`|~", *p)))
			return false;
	for (const char *p = value; *p; p++)
		if (*p == '\r' || *p == '\n')
			return false;
	for (int i = 0; dropped[i]; i++)
		if (pg_strcasecmp(name, dropped[i]) == 0)
			return false;
	return true;
}

/* copy a Response into pg_restapi's hand-off struct */
static void
fill_edge_response(PgJsEntry *e, JSValueConst parts, PgJsEdgeResponse *out)
{
	JSContext  *ctx = e->ctx;
	MemoryContext old = MemoryContextSwitchTo(out->mcxt);
	StringInfoData hdrs;
	JSValue		st = JS_GetPropertyStr(ctx, parts, "status");
	JSValue		list = JS_GetPropertyStr(ctx, parts, "headers");
	JSValue		body = JS_GetPropertyStr(ctx, parts, "body");
	int32		status = 200;
	int64		n = 0;

	JS_ToInt32(ctx, &status, st);
	JS_FreeValue(ctx, st);
	initStringInfo(&hdrs);
	out->content_type = NULL;
	if (JS_GetLength(ctx, list, &n) < 0)
		JS_FreeValue(ctx, JS_GetException(ctx));
	for (int64 i = 0; i < n; i++)
	{
		JSValue		pair = JS_GetPropertyUint32(ctx, list, (uint32) i);
		JSValue		k = JS_GetPropertyUint32(ctx, pair, 0);
		JSValue		v = JS_GetPropertyUint32(ctx, pair, 1);
		char	   *ks = safe_string(ctx, k);
		char	   *vs = safe_string(ctx, v);

		JS_FreeValue(ctx, k);
		JS_FreeValue(ctx, v);
		JS_FreeValue(ctx, pair);
		if (ks == NULL || vs == NULL)
			continue;
		if (pg_strcasecmp(ks, "content-type") == 0)
		{
			if (strlen(vs) < 256 && strpbrk(vs, "\r\n") == NULL)
				out->content_type = vs;
			continue;
		}
		if (header_ok(ks, vs))
			appendStringInfo(&hdrs, "%s: %s\r\n", ks, vs);
	}
	JS_FreeValue(ctx, list);
	out->headers = hdrs.len > 0 ? hdrs.data : NULL;
	out->body = NULL;
	out->body_len = 0;
	if (!JS_IsNull(body))
	{
		size_t		len;
		uint8_t    *p = JS_GetUint8Array(ctx, &len, body);

		if (p == NULL)
			JS_FreeValue(ctx, JS_GetException(ctx));
		else
		{
			if (len > MaxAllocSize - 1)
				ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("response body too large")));
			out->body = palloc(len + 1);
			memcpy(out->body, p, len);
			out->body[len] = '\0';
			out->body_len = (int) len;
		}
	}
	JS_FreeValue(ctx, body);
	out->status = (status >= 200 && status <= 599) ? status : 500;
	out->filled = true;
	MemoryContextSwitchTo(old);
}

/* the hand-off struct if pg_restapi is waiting for this call's Response */
static PgJsEdgeResponse *
edge_capture(PgJsEntry *e)
{
	void	  **rv = find_rendezvous_variable(PGJS_EDGE_RENDEZVOUS);
	PgJsEdgeResponse *cap = (PgJsEdgeResponse *) *rv;

	if (cap == NULL || cap->version != PGJS_EDGE_VERSION || cap->filled ||
		cap->fn_oid != e->fn_oid || pgjs_call_depth != 1)
		return NULL;
	return cap;
}

/* convert the (settled) result r to the SQL result; consumes r */
static Datum
convert_result(PgJsEntry *e, FunctionCallInfo fcinfo, JSValue r, MemoryContext callcxt)
{
	JSContext  *ctx = e->ctx;
	Oid			rettype = e->rettype;
	TupleDesc	tupdesc = NULL;
	TypeFuncClass tfc;
	Datum		result = (Datum) 0;
	MemoryContext old;

	if (is_response(e, r))
	{
		JSValue		parts = call_internal(e, "responseParts", 1, (JSValueConst *) &r);
		PgJsEdgeResponse *cap = edge_capture(e);

		JS_FreeValue(ctx, r);
		if (cap)
		{
			fill_edge_response(e, parts, cap);
			JS_FreeValue(ctx, parts);
			fcinfo->isnull = true;
			return (Datum) 0;
		}
		if (rettype == BYTEAOID || (!e->retset && rettype == VOIDOID))
		{
			r = JS_GetPropertyStr(ctx, parts, "body");
		}
		else if (rettype == TEXTOID || rettype == VARCHAROID)
			r = call_internal(e, "responseText", 1, (JSValueConst *) &parts);
		else
		{
			JSValue		args[2];

			args[0] = parts;
			args[1] = JS_NewBool(ctx, rettype == JSONOID || rettype == JSONBOID);
			r = call_internal(e, "responseEnvelope", 2, args);
		}
		JS_FreeValue(ctx, parts);
	}

	old = MemoryContextSwitchTo(callcxt);
	PG_TRY();
	{
		if (e->retset)
		{
			ReturnSetInfo *rsi = (ReturnSetInfo *) fcinfo->resultinfo;
			JSValue		arr = call_internal(e, "toArray", 1, (JSValueConst *) &r);
			int64		n = 0;
			bool		scalar;

			tfc = get_call_result_type(fcinfo, NULL, NULL);
			scalar = (tfc != TYPEFUNC_COMPOSITE && tfc != TYPEFUNC_COMPOSITE_DOMAIN);
			InitMaterializedSRF(fcinfo, (rsi->expectedDesc ? MAT_SRF_USE_EXPECTED_DESC : 0) | MAT_SRF_BLESS);
			if (JS_GetLength(ctx, arr, &n) < 0)
				report_exception(e);
			for (int64 i = 0; i < n; i++)
			{
				JSValue		el = JS_GetPropertyUint32(ctx, arr, (uint32) i);

				pgjs_check_exception(ctx, el);
				if (scalar)
				{
					Datum		v;
					bool		isnull;
					Form_pg_attribute att = TupleDescAttr(rsi->setDesc, 0);

					v = pgjs_js_to_datum(ctx, el, att->atttypid, att->atttypmod, &isnull);
					tuplestore_putvalues(rsi->setResult, rsi->setDesc, &v, &isnull);
				}
				else
				{
					HeapTuple	tup = pgjs_js_to_tuple(ctx, el, rsi->setDesc);

					tuplestore_puttuple(rsi->setResult, tup);
					heap_freetuple(tup);
				}
				JS_FreeValue(ctx, el);
			}
			JS_FreeValue(ctx, arr);
			result = (Datum) 0;
			fcinfo->isnull = true;
		}
		else if (rettype == VOIDOID)
			result = (Datum) 0;
		else
		{
			tfc = get_call_result_type(fcinfo, &rettype, &tupdesc);
			if (tfc == TYPEFUNC_COMPOSITE || tfc == TYPEFUNC_COMPOSITE_DOMAIN)
			{
				if (JS_IsNull(r) || JS_IsUndefined(r))
					fcinfo->isnull = true;
				else if (JS_IsString(r) && tfc == TYPEFUNC_COMPOSITE)
				{
					bool		isnull;

					/* the row in its text form */
					result = pgjs_js_to_datum(ctx, r, tupdesc->tdtypeid, tupdesc->tdtypmod, &isnull);
				}
				else
				{
					HeapTuple	tup;

					tupdesc = BlessTupleDesc(tupdesc);
					tup = pgjs_js_to_tuple(ctx, r, tupdesc);
					result = HeapTupleGetDatum(tup);
					if (tfc == TYPEFUNC_COMPOSITE_DOMAIN)
						domain_check(result, false, rettype, NULL, NULL);
				}
			}
			else if (tfc == TYPEFUNC_RECORD)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("function returning record called in context that cannot accept type record")));
			else
			{
				bool		isnull;

				result = pgjs_js_to_datum(ctx, r, rettype, -1, &isnull);
				fcinfo->isnull = isnull;
			}
		}
	}
	PG_FINALLY();
	{
		JS_FreeValue(ctx, r);
		MemoryContextSwitchTo(old);
	}
	PG_END_TRY();
	return result;
}

static const char *
trigger_when(TriggerEvent ev)
{
	if (TRIGGER_FIRED_BEFORE(ev))
		return "BEFORE";
	if (TRIGGER_FIRED_AFTER(ev))
		return "AFTER";
	return "INSTEAD OF";
}

static const char *
trigger_op(TriggerEvent ev)
{
	if (TRIGGER_FIRED_BY_INSERT(ev))
		return "INSERT";
	if (TRIGGER_FIRED_BY_UPDATE(ev))
		return "UPDATE";
	if (TRIGGER_FIRED_BY_DELETE(ev))
		return "DELETE";
	return "TRUNCATE";
}

/* call a trigger function: (NEW, OLD, TG) */
static Datum
call_trigger(PgJsEntry *e, FunctionCallInfo fcinfo, MemoryContext callcxt)
{
	JSContext  *ctx = e->ctx;
	TriggerData *td = (TriggerData *) fcinfo->context;
	TupleDesc	desc = RelationGetDescr(td->tg_relation);
	TriggerEvent ev = td->tg_event;
	bool		row = TRIGGER_FIRED_FOR_ROW(ev);
	JSValue		args[3] = {JS_NULL, JS_NULL, JS_UNDEFINED};
	JSValue		r;
	Datum		result = PointerGetDatum(NULL);

	if (row && (TRIGGER_FIRED_BY_INSERT(ev)))
		args[0] = pgjs_tuple_to_js(ctx, td->tg_trigtuple, desc);
	else if (row && TRIGGER_FIRED_BY_UPDATE(ev))
	{
		args[0] = pgjs_tuple_to_js(ctx, td->tg_newtuple, desc);
		args[1] = pgjs_tuple_to_js(ctx, td->tg_trigtuple, desc);
	}
	else if (row && TRIGGER_FIRED_BY_DELETE(ev))
		args[1] = pgjs_tuple_to_js(ctx, td->tg_trigtuple, desc);
	{
		JSValue		tg = JS_NewObject(ctx);
		JSValue		targs = JS_NewArray(ctx);
		char	   *nsp = get_namespace_name(RelationGetNamespace(td->tg_relation));

		JS_SetPropertyStr(ctx, tg, "name", pgjs_new_string(ctx, td->tg_trigger->tgname, strlen(td->tg_trigger->tgname)));
		JS_SetPropertyStr(ctx, tg, "when", JS_NewString(ctx, trigger_when(ev)));
		JS_SetPropertyStr(ctx, tg, "level", JS_NewString(ctx, row ? "ROW" : "STATEMENT"));
		JS_SetPropertyStr(ctx, tg, "op", JS_NewString(ctx, trigger_op(ev)));
		JS_SetPropertyStr(ctx, tg, "table", pgjs_new_string(ctx, RelationGetRelationName(td->tg_relation),
															strlen(RelationGetRelationName(td->tg_relation))));
		JS_SetPropertyStr(ctx, tg, "schema", pgjs_new_string(ctx, nsp, strlen(nsp)));
		JS_SetPropertyStr(ctx, tg, "relid", JS_NewInt64(ctx, RelationGetRelid(td->tg_relation)));
		for (int i = 0; i < td->tg_trigger->tgnargs; i++)
			JS_SetPropertyUint32(ctx, targs, i, pgjs_new_string(ctx, td->tg_trigger->tgargs[i],
																strlen(td->tg_trigger->tgargs[i])));
		JS_SetPropertyStr(ctx, tg, "args", targs);
		args[2] = tg;
	}

	r = js_call(e, e->func, JS_UNDEFINED, 3, args);
	if (JS_IsException(r))
	{
		for (int i = 0; i < 3; i++)
			JS_FreeValue(ctx, args[i]);
		report_exception(e);
	}
	r = await_value(e, r);
	drain_jobs(e);

	if (row && (TRIGGER_FIRED_BEFORE(ev) || TRIGGER_FIRED_INSTEAD(ev)))
	{
		MemoryContext old = MemoryContextSwitchTo(callcxt);

		if (TRIGGER_FIRED_BY_DELETE(ev))
		{
			if (JS_IsUndefined(r))
				result = PointerGetDatum(td->tg_trigtuple);
			else if (!JS_IsNull(r))
				result = PointerGetDatum(td->tg_trigtuple);
		}
		else if (!JS_IsNull(r))
		{
			JSValueConst src = JS_IsUndefined(r) ? args[0] : r;
			HeapTuple	tup = pgjs_js_to_tuple(ctx, src, desc);

			result = PointerGetDatum(tup);
		}
		MemoryContextSwitchTo(old);
	}
	JS_FreeValue(ctx, r);
	for (int i = 0; i < 3; i++)
		JS_FreeValue(ctx, args[i]);
	return result;
}

/* call a function: arguments, call, await, result */
static Datum
call_function(PgJsEntry *e, FunctionCallInfo fcinfo, MemoryContext callcxt)
{
	JSContext  *ctx = e->ctx;
	JSValue		args[FUNC_MAX_ARGS];
	int			argc = 0;
	volatile int nconv = 0;
	JSValue		r;

	PG_TRY();
	{
		if (e->is_edge)
		{
			JSValue		j = pgjs_datum_to_js(ctx, fcinfo->args[0].value, fcinfo->args[0].isnull, JSONBOID);
			JSValue		g;

			args[0] = call_internal(e, "makeRequest", 1, (JSValueConst *) &j);
			nconv = 1;
			g = JS_GetGlobalObject(ctx);

			args[1] = JS_GetPropertyStr(ctx, g, "env");
			JS_FreeValue(ctx, g);
			nconv = 2;
			args[2] = call_internal(e, "makeContext", 1, (JSValueConst *) &j);
			nconv = 3;
			JS_FreeValue(ctx, j);
		}
		else
		{
			for (int i = 0; i < e->nargs; i++)
			{
				Oid			t = e->argtypes ? e->argtypes[i] : InvalidOid;

				if (!OidIsValid(t) || IsPolymorphicType(t))
					t = get_fn_expr_argtype(fcinfo->flinfo, i);
				args[i] = pgjs_datum_to_js(ctx, fcinfo->args[i].value, fcinfo->args[i].isnull, t);
				nconv = i + 1;
			}
		}
	}
	PG_CATCH();
	{
		for (int i = 0; i < nconv; i++)
			JS_FreeValue(ctx, args[i]);
		PG_RE_THROW();
	}
	PG_END_TRY();
	argc = nconv;

	r = js_call(e, e->func, e->this_val, argc, args);
	for (int i = 0; i < argc; i++)
		JS_FreeValue(ctx, args[i]);
	if (JS_IsException(r))
		report_exception(e);
	r = await_value(e, r);
	drain_jobs(e);
	if (e->is_edge)
	{
		/* finish ctx.waitUntil() work (there is no later) */
		JSValue		w = call_internal(e, "waitAll", 0, NULL);

		JS_FreeValue(ctx, await_value(e, w));
	}
	return convert_result(e, fcinfo, r, callcxt);
}

/* argument types of the function (for polymorphic resolution) */
static void
load_argtypes(PgJsEntry *e)
{
	HeapTuple	procTup = SearchSysCache1(PROCOID, ObjectIdGetDatum(e->fn_oid));
	Oid		   *types;
	char	  **names;
	char	   *modes;
	int			n;
	int			j = 0;

	if (!HeapTupleIsValid(procTup))
		elog(ERROR, "cache lookup failed for function %u", e->fn_oid);
	n = get_func_arg_info(procTup, &types, &names, &modes);
	e->argtypes = MemoryContextAlloc(e->mcxt, sizeof(Oid) * Max(n, 1));
	for (int i = 0; i < n; i++)
		if (modes == NULL || modes[i] == PROARGMODE_IN || modes[i] == PROARGMODE_INOUT ||
			modes[i] == PROARGMODE_VARIADIC)
			e->argtypes[j++] = types[i];
	ReleaseSysCache(procTup);
}

/*
 * Run one call of entry e: limits, compile when fresh, call, cleanup.
 */
static Datum
run_entry(PgJsEntry *e, PgJsSource *src, FunctionCallInfo fcinfo, MemoryContext callcxt)
{
	bool		outer = (e->depth == 0);
	PgJsCall	call;
	PgJsCall   *volatile saved_call = current_call;
	volatile Datum result = (Datum) 0;

	call.entry = e;
	call.saved_in_engine = in_engine_count(e);
	call.stashed = NULL;
	if (outer)
		begin_outer_call(e);
	e->depth++;
	pgjs_call_depth++;
	current_call = &call;
	PG_TRY();
	{
		if (JS_IsUndefined(e->func))
		{
			if (src == NULL)
				elog(ERROR, "pg_js: entry \"%s\" has no compiled code", e->name);
			compile_entry(e, src);
		}
		if (fcinfo == NULL)
		{
			/* DO block: a module ran when compiled; call a plain body */
			if (!e->is_module)
			{
				JSValue		r = js_call(e, e->func, JS_UNDEFINED, 0, NULL);

				if (JS_IsException(r))
					report_exception(e);
				r = await_value(e, r);
				drain_jobs(e);
				JS_FreeValue(e->ctx, r);
			}
		}
		else if (e->is_trigger)
			result = call_trigger(e, fcinfo, callcxt);
		else
			result = call_function(e, fcinfo, callcxt);
	}
	PG_FINALLY();
	{
		current_call = saved_call;
		pgjs_call_depth--;
		e->depth--;
		/* an error that skipped engine frames leaves the runtime unusable */
		if (in_engine_count(e) != call.saved_in_engine)
		{
			e->broken = true;
			engine_frames = call.saved_in_engine;
		}
		if (outer)
			end_outer_call(e);
	}
	PG_END_TRY();
	return result;
}

/*
 * Does an idle context keep too much memory?  The heap keeps its blocks
 * after objects are freed; a context that grew past half the heap limit
 * (at most 32MB) is rebuilt on its next call rather than kept.
 */
static bool
heap_too_big(PgJsEntry *e)
{
	Size		cap = Min((Size) pgjs_memory_limit_kb * 1024 / 2, (Size) 32 * 1024 * 1024);

	return e->heap != NULL && MemoryContextMemAllocated(e->heap, true) > cap;
}

/* ----------------------------------------------------------------
 * Handlers
 * ---------------------------------------------------------------- */

Datum
pg_js_call_handler(PG_FUNCTION_ARGS)
{
	Oid			fn_oid = fcinfo->flinfo->fn_oid;
	MemoryContext callcxt = CurrentMemoryContext;
	PgJsSource	src;
	bool		fresh;
	PgJsEntry  *e;
	Datum		result;

	check_stack_depth();
	memset(&src, 0, sizeof(src));
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "SPI_connect failed");
	e = get_entry(fn_oid, &src, &fresh);
	if (e->argtypes == NULL && !e->is_trigger)
		load_argtypes(e);
	PG_TRY();
	{
		result = run_entry(e, fresh ? &src : NULL, fcinfo, callcxt);
	}
	PG_CATCH();
	{
		/*
		 * An error that escaped the call may have left values unreferenced
		 * in the engine heap: start afresh next time (dropping the entry
		 * frees its whole heap).
		 */
		if (e->depth == 0)
			drop_entry(e);
		else
			e->broken = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (e->depth == 0 && (e->broken || !pgjs_context_reuse || heap_too_big(e)))
		drop_entry(e);
	if (SPI_finish() != SPI_OK_FINISH)
		elog(ERROR, "SPI_finish failed");
	return result;
}

Datum
pg_js_inline_handler(PG_FUNCTION_ARGS)
{
	InlineCodeBlock *codeblock = (InlineCodeBlock *) DatumGetPointer(PG_GETARG_DATUM(0));
	PgJsSource	src;
	PgJsEntry  *volatile e;

	check_stack_depth();
	memset(&src, 0, sizeof(src));
	src.src = codeblock->source_text;
	src.is_module = source_is_module(src.src);
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "SPI_connect failed");
	e = new_entry(InvalidOid, "DO block", GetUserId());
	e->rettype = VOIDOID;
	PG_TRY();
	{
		init_runtime(e);
		run_entry(e, &src, NULL, CurrentMemoryContext);
	}
	PG_FINALLY();
	{
		free_entry(e);
	}
	PG_END_TRY();
	SPI_finish();
	PG_RETURN_VOID();
}

/* compile-only check of a function body (syntax errors at CREATE) */
Datum
pg_js_validator(PG_FUNCTION_ARGS)
{
	Oid			funcoid = PG_GETARG_OID(0);
	HeapTuple	procTup;
	Form_pg_proc proc;
	PgJsSource	src;
	JSRuntime  *rt;
	JSContext  *ctx;
	char	   *code;
	char	   *name;
	JSValue		r;
	MemoryContext vcxt;

	if (!CheckFunctionValidatorAccess(fcinfo->flinfo->fn_oid, funcoid))
		PG_RETURN_VOID();

	procTup = SearchSysCache1(PROCOID, ObjectIdGetDatum(funcoid));
	if (!HeapTupleIsValid(procTup))
		elog(ERROR, "cache lookup failed for function %u", funcoid);
	proc = (Form_pg_proc) GETSTRUCT(procTup);

	/* pseudo-type results other than void, trigger, record and polymorphic */
	if (get_typtype(proc->prorettype) == TYPTYPE_PSEUDO &&
		proc->prorettype != VOIDOID && proc->prorettype != TRIGGEROID &&
		proc->prorettype != RECORDOID && !IsPolymorphicType(proc->prorettype))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("JavaScript functions cannot return type %s", format_type_be(proc->prorettype))));
	for (int i = 0; i < proc->pronargs; i++)
	{
		Oid			t = proc->proargtypes.values[i];

		if (get_typtype(t) == TYPTYPE_PSEUDO && !IsPolymorphicType(t))
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("JavaScript functions cannot accept type %s", format_type_be(t))));
	}
	if (proc->prorettype == TRIGGEROID && proc->pronargs != 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_FUNCTION_DEFINITION),
				 errmsg("trigger functions cannot have declared arguments")));

	if (!check_function_bodies)
	{
		ReleaseSysCache(procTup);
		PG_RETURN_VOID();
	}
	memset(&src, 0, sizeof(src));
	load_source(procTup, &src);
	name = proc_name(proc);
	ReleaseSysCache(procTup);

	code = src.is_module ? src.src : wrap_body(src.src, src.nargs, src.argnames, src.is_trigger);
	vcxt = AllocSetContextCreate(CurrentMemoryContext, "pg_js validator", ALLOCSET_DEFAULT_SIZES);
	rt = new_js_runtime(vcxt, NULL);
	ctx = JS_NewContext(rt);
	if (ctx == NULL)
		ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("could not create a JavaScript context")));
	r = JS_Eval(ctx, code, strlen(code), name,
				(src.is_module ? JS_EVAL_TYPE_MODULE : JS_EVAL_TYPE_GLOBAL) | JS_EVAL_FLAG_COMPILE_ONLY);
	if (JS_IsException(r))
	{
		JSValue		exc = JS_GetException(ctx);
		char	   *msg = safe_string(ctx, exc);
		char	   *stack = clean_stack(safe_prop_string(ctx, exc, "stack"));

		ereport(ERROR,
				(errcode(ERRCODE_SYNTAX_ERROR),
				 errmsg("%s", msg ? to_server(msg) : "JavaScript syntax error"),
				 stack ? errcontext("JavaScript stack:\n%s", to_server(stack)) : 0,
				 errcontext("JavaScript function \"%s\"", name)));
	}
	MemoryContextDelete(vcxt);
	PG_RETURN_VOID();
}

/* pg_js_reset(): drop this backend's cached contexts; returns how many */
Datum
pg_js_reset(PG_FUNCTION_ARGS)
{
	dlist_mutable_iter it;
	int			n = 0;

	dlist_foreach_modify(it, &entries)
	{
		PgJsEntry  *e = dlist_container(PgJsEntry, lru, it.cur);

		if (e->depth > 0)
			continue;
		drop_entry(e);
		n++;
	}
	PG_RETURN_INT32(n);
}

/* pg_js_contexts(): this backend's cached contexts */
Datum
pg_js_contexts(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsi = (ReturnSetInfo *) fcinfo->resultinfo;
	dlist_iter	it;

	InitMaterializedSRF(fcinfo, 0);
	dlist_foreach(it, &entries)
	{
		PgJsEntry  *e = dlist_container(PgJsEntry, lru, it.cur);
		Datum		values[5];
		bool		nulls[5] = {false, false, false, false, false};
		JSMemoryUsage mu;

		JS_ComputeMemoryUsage(e->rt, &mu);
		values[0] = ObjectIdGetDatum(e->fn_oid);
		values[1] = CStringGetTextDatum(e->name);
		values[2] = ObjectIdGetDatum(e->userid);
		values[3] = Int64GetDatum(mu.memory_used_size);
		values[4] = BoolGetDatum(e->is_module);
		tuplestore_putvalues(rsi->setResult, rsi->setDesc, values, nulls);
	}
	return (Datum) 0;
}

Datum
pg_js_engine_version(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text(JS_GetVersion()));
}

/* ----------------------------------------------------------------
 * Module initialization
 * ---------------------------------------------------------------- */
void
_PG_init(void)
{
	DefineCustomIntVariable("pg_js.memory_limit",
							"Heap limit of each JavaScript context.",
							NULL, &pgjs_memory_limit_kb, 65536, 1024, INT_MAX / 1024,
							PGC_SUSET, GUC_UNIT_KB, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_js.time_limit",
							"Time limit of each outermost JavaScript call (0 = none).",
							"Capped by pg_js.max_time_limit; statement_timeout and query cancel also stop a running script.",
							&pgjs_time_limit_ms, 10000, 0, INT_MAX,
							PGC_USERSET, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_js.max_time_limit",
							"Upper bound of pg_js.time_limit (0 = no bound).",
							NULL,
							&pgjs_max_time_limit_ms, 0, 0, INT_MAX,
							PGC_SUSET, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_js.max_contexts",
							"Number of JavaScript contexts (function, role) cached per backend.",
							NULL, &pgjs_max_contexts, 32, 1, 10000,
							PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_js.context_reuse",
							 "Reuse a function's JavaScript context for later calls by the same role.",
							 "When off, every outermost call gets a fresh context.",
							 &pgjs_context_reuse, true,
							 PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomStringVariable("pg_js.fetch_allowed_hosts",
							   "Hosts JavaScript fetch() may connect to (comma-separated; empty disables fetch).",
							   "Entries: host, host:port, *.domain, or * for any host.",
							   &pgjs_fetch_allowed_hosts, "",
							   PGC_SUSET, 0, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_js.fetch_timeout",
							"Timeout of each JavaScript fetch() request.",
							NULL, &pgjs_fetch_timeout_ms, 10000, 1, INT_MAX,
							PGC_SUSET, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_js.fetch_max_bytes",
							"Largest response body JavaScript fetch() accepts.",
							NULL, &pgjs_fetch_max_bytes, 10 * 1024 * 1024, 1024, MaxAllocSize - 1,
							PGC_SUSET, GUC_UNIT_BYTE, NULL, NULL, NULL);
	DefineCustomEnumVariable("pg_js.console_level",
							 "Message level of JavaScript console.log() output.",
							 "console.debug() always uses DEBUG1.",
							 &pgjs_console_level, LOG, console_level_options,
							 PGC_SUSET, 0, NULL, NULL, NULL);
	MarkGUCPrefixReserved("pg_js");
}
