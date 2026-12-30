/*-------------------------------------------------------------------------
 *
 * pg_js_native.c
 *	  Native helpers behind pg_js's web-platform APIs: UTF-8, base64,
 *	  randomness, hashing/HMAC, console output, SQL (db.query / sql``),
 *	  secrets (env), and outbound HTTP (fetch, through libcurl).
 *
 *	  Every callback that can raise a SQL error catches it (PG_TRY) and
 *	  returns it as a JavaScript exception; SQL runs in a subtransaction so
 *	  that a failed statement can be caught by the script.  See pg_js.c.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_js/pg_js_native.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_type.h"
#include "commands/extension.h"
#include "common/base64.h"
#include "common/cryptohash.h"
#include "common/hmac.h"
#include "executor/spi.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/params.h"
#include "parser/parse_param.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/resowner.h"

#ifdef PGJS_HAVE_CURL
#include <curl/curl.h>
#endif

#include "pg_js.h"

/*
 * Run `body` with SQL errors turned into a JavaScript exception: on error,
 * `ret` becomes the thrown exception.
 */
#define PGJS_GUARD(ctx, ret, ...) \
	do { \
		MemoryContext guard_cxt_ = CurrentMemoryContext; \
		PG_TRY(); \
		{ \
			__VA_ARGS__; \
		} \
		PG_CATCH(); \
		{ \
			ErrorData  *ed_; \
			MemoryContextSwitchTo(guard_cxt_); \
			ed_ = CopyErrorData(); \
			FlushErrorState(); \
			(ret) = pgjs_throw_pg_error((ctx), ed_); \
		} \
		PG_END_TRY(); \
	} while (0)

/* ----------------------------------------------------------------
 * Bytes helpers
 * ---------------------------------------------------------------- */

/* bytes of a Uint8Array (or other typed array / ArrayBuffer) argument */
static uint8_t *
get_bytes(JSContext *ctx, JSValueConst v, size_t *len)
{
	uint8_t    *p;
	size_t		off,
				elsz;
	JSValue		buf;

	p = JS_GetUint8Array(ctx, len, v);
	if (p)
		return p;
	JS_FreeValue(ctx, JS_GetException(ctx));
	p = JS_GetArrayBuffer(ctx, len, v);
	if (p)
		return p;
	JS_FreeValue(ctx, JS_GetException(ctx));
	buf = JS_GetTypedArrayBuffer(ctx, v, &off, len, &elsz);
	if (JS_IsException(buf))
		return NULL;
	{
		size_t		blen;

		p = JS_GetArrayBuffer(ctx, &blen, buf);
		JS_FreeValue(ctx, buf);
		if (p)
			return p + off;
	}
	return NULL;
}

/* ----------------------------------------------------------------
 * UTF-8
 * ---------------------------------------------------------------- */

static JSValue
n_utf8_encode(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	size_t		len;
	const char *s = JS_ToCStringLen2(ctx, &len, argv[0], false);
	JSValue		r;
	uint8_t    *b;

	if (s == NULL)
		return JS_EXCEPTION;
	r = JS_NewUint8ArrayCopy(ctx, (const uint8_t *) s, len);
	JS_FreeCString(ctx, s);
	if (JS_IsException(r))
		return r;
	/* lone surrogates come out as ED A0..BF xx: replace with U+FFFD */
	b = JS_GetUint8Array(ctx, &len, r);
	for (size_t i = 0; b && i + 2 < len; i++)
		if (b[i] == 0xED && b[i + 1] >= 0xA0 && b[i + 1] <= 0xBF)
		{
			b[i] = 0xEF;
			b[i + 1] = 0xBF;
			b[i + 2] = 0xBD;
			i += 2;
		}
	return r;
}

/* length of the valid UTF-8 sequence at p (1..4), or 0 if invalid */
static int
utf8_seq(const uint8_t *p, size_t left)
{
	uint8_t		c = p[0];
	int			n;
	uint32_t	cp;

	if (c < 0x80)
		return 1;
	if (c >= 0xC2 && c <= 0xDF)
		n = 2, cp = c & 0x1F;
	else if (c >= 0xE0 && c <= 0xEF)
		n = 3, cp = c & 0x0F;
	else if (c >= 0xF0 && c <= 0xF4)
		n = 4, cp = c & 0x07;
	else
		return 0;
	if ((size_t) n > left)
		return 0;
	for (int i = 1; i < n; i++)
	{
		if ((p[i] & 0xC0) != 0x80)
			return 0;
		cp = (cp << 6) | (p[i] & 0x3F);
	}
	if ((n == 3 && (cp < 0x800 || (cp >= 0xD800 && cp <= 0xDFFF))) ||
		(n == 4 && (cp < 0x10000 || cp > 0x10FFFF)))
		return 0;
	return n;
}

/* utf8Decode(bytes, fatal, ignoreBOM) */
static JSValue
n_utf8_decode(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	size_t		len;
	uint8_t    *p = get_bytes(ctx, argv[0], &len);
	bool		fatal = argc > 1 && JS_ToBool(ctx, argv[1]);
	bool		ignore_bom = argc > 2 && JS_ToBool(ctx, argv[2]);
	size_t		i = 0;
	size_t		o = 0;
	char	   *out;
	JSValue		r;

	if (p == NULL)
		return JS_ThrowTypeError(ctx, "expected a Uint8Array");
	if (!ignore_bom && len >= 3 && p[0] == 0xEF && p[1] == 0xBB && p[2] == 0xBF)
		i = 3;
	/* fast path: all valid */
	{
		size_t		j = i;

		while (j < len)
		{
			int			n = utf8_seq(p + j, len - j);

			if (n == 0)
				break;
			j += n;
		}
		if (j == len)
			return JS_NewStringLen(ctx, (const char *) p + i, len - i);
	}
	if (fatal)
		return JS_ThrowTypeError(ctx, "The encoded data was not valid utf-8");
	out = js_malloc(ctx, (len - i) * 3 + 1);
	if (out == NULL)
		return JS_EXCEPTION;
	while (i < len)
	{
		int			n = utf8_seq(p + i, len - i);

		if (n > 0)
		{
			memcpy(out + o, p + i, n);
			o += n;
			i += n;
		}
		else
		{
			/* U+FFFD for the maximal invalid subpart */
			out[o++] = (char) 0xEF;
			out[o++] = (char) 0xBF;
			out[o++] = (char) 0xBD;
			i++;
			while (i < len && (p[i] & 0xC0) == 0x80 && utf8_seq(p + i, len - i) == 0 &&
				   (p[i - 1] & 0xC0) != 0x80)
				i++;
		}
	}
	r = JS_NewStringLen(ctx, out, o);
	js_free(ctx, out);
	return r;
}

/* ----------------------------------------------------------------
 * base64, random, hashing
 * ---------------------------------------------------------------- */

static JSValue
n_b64encode(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	size_t		len;
	uint8_t    *p = get_bytes(ctx, argv[0], &len);
	char	   *out;
	int			n;
	JSValue		r;

	if (p == NULL)
		return JS_ThrowTypeError(ctx, "expected bytes");
	if (len > (size_t) (MaxAllocSize / 2))
		return JS_ThrowRangeError(ctx, "value too large");
	out = js_malloc(ctx, pg_b64_enc_len((int) len) + 1);
	if (out == NULL)
		return JS_EXCEPTION;
	n = pg_b64_encode(p, (int) len, out, pg_b64_enc_len((int) len));
	if (n < 0)
	{
		js_free(ctx, out);
		return JS_ThrowInternalError(ctx, "base64 encoding failed");
	}
	r = JS_NewStringLen(ctx, out, n);
	js_free(ctx, out);
	return r;
}

static JSValue
n_b64decode(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	size_t		len;
	const char *s = JS_ToCStringLen(ctx, &len, argv[0]);
	uint8_t    *out;
	int			n;
	JSValue		r;

	if (s == NULL)
		return JS_EXCEPTION;
	if (len > (size_t) (MaxAllocSize / 2))
	{
		JS_FreeCString(ctx, s);
		return JS_ThrowRangeError(ctx, "value too large");
	}
	out = js_malloc(ctx, pg_b64_dec_len((int) len) + 1);
	if (out == NULL)
	{
		JS_FreeCString(ctx, s);
		return JS_EXCEPTION;
	}
	n = pg_b64_decode(s, (int) len, out, pg_b64_dec_len((int) len));
	JS_FreeCString(ctx, s);
	if (n < 0)
	{
		js_free(ctx, out);
		return JS_ThrowTypeError(ctx, "invalid base64 data");
	}
	r = JS_NewUint8ArrayCopy(ctx, out, n);
	js_free(ctx, out);
	return r;
}

static JSValue
n_random_fill(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	size_t		len;
	uint8_t    *p = JS_GetUint8Array(ctx, &len, argv[0]);

	if (p == NULL)
		return JS_EXCEPTION;
	if (len > 0 && !pg_strong_random(p, len))
		return JS_ThrowInternalError(ctx, "could not generate random values");
	return JS_UNDEFINED;
}

static bool
hash_type(const char *name, pg_cryptohash_type *t, size_t *len)
{
	if (strcmp(name, "SHA-1") == 0)
		*t = PG_SHA1, *len = 20;
	else if (strcmp(name, "SHA-256") == 0)
		*t = PG_SHA256, *len = 32;
	else if (strcmp(name, "SHA-384") == 0)
		*t = PG_SHA384, *len = 48;
	else if (strcmp(name, "SHA-512") == 0)
		*t = PG_SHA512, *len = 64;
	else
		return false;
	return true;
}

/* digest(name, bytes) -> ArrayBuffer */
static JSValue
n_digest(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	const char *name = JS_ToCString(ctx, argv[0]);
	size_t		len;
	uint8_t    *p;
	pg_cryptohash_type t;
	size_t		dlen;
	uint8_t		out[64];
	volatile bool ok = false;
	JSValue		ret = JS_UNDEFINED;

	if (name == NULL)
		return JS_EXCEPTION;
	if (!hash_type(name, &t, &dlen))
	{
		JS_FreeCString(ctx, name);
		return JS_ThrowTypeError(ctx, "unsupported hash");
	}
	JS_FreeCString(ctx, name);
	p = get_bytes(ctx, argv[1], &len);
	if (p == NULL)
		return JS_ThrowTypeError(ctx, "expected bytes");
	PGJS_GUARD(ctx, ret, {
		pg_cryptohash_ctx *h = pg_cryptohash_create(t);

		if (h && pg_cryptohash_init(h) == 0 && pg_cryptohash_update(h, p, len) == 0 &&
			pg_cryptohash_final(h, out, sizeof(out)) == 0)
			ok = true;
		pg_cryptohash_free(h);
	});
	if (JS_IsException(ret))
		return ret;
	if (!ok)
		return JS_ThrowInternalError(ctx, "hash computation failed");
	return JS_NewArrayBufferCopy(ctx, out, dlen);
}

/* hmac(name, key, bytes) -> ArrayBuffer */
static JSValue
n_hmac(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	const char *name = JS_ToCString(ctx, argv[0]);
	size_t		klen,
				len;
	uint8_t    *k;
	uint8_t    *p;
	pg_cryptohash_type t;
	size_t		dlen;
	uint8_t		out[64];
	volatile bool ok = false;
	JSValue		ret = JS_UNDEFINED;

	if (name == NULL)
		return JS_EXCEPTION;
	if (!hash_type(name, &t, &dlen))
	{
		JS_FreeCString(ctx, name);
		return JS_ThrowTypeError(ctx, "unsupported hash");
	}
	JS_FreeCString(ctx, name);
	k = get_bytes(ctx, argv[1], &klen);
	if (k == NULL)
		return JS_ThrowTypeError(ctx, "expected key bytes");
	p = get_bytes(ctx, argv[2], &len);
	if (p == NULL)
		return JS_ThrowTypeError(ctx, "expected bytes");
	PGJS_GUARD(ctx, ret, {
		pg_hmac_ctx *h = pg_hmac_create(t);

		if (h && pg_hmac_init(h, k, klen) == 0 && pg_hmac_update(h, p, len) == 0 &&
			pg_hmac_final(h, out, sizeof(out)) == 0)
			ok = true;
		pg_hmac_free(h);
	});
	if (JS_IsException(ret))
		return ret;
	if (!ok)
		return JS_ThrowInternalError(ctx, "HMAC computation failed");
	return JS_NewArrayBufferCopy(ctx, out, dlen);
}

/* ----------------------------------------------------------------
 * console -> server log
 * ---------------------------------------------------------------- */

static JSValue
n_log(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	int32		lvl = 0;
	const char *msg;
	PgJsEntry  *e = pgjs_current_entry(ctx);
	JSValue		ret = JS_UNDEFINED;
	int			elevel;
	const char *tag;

	JS_ToInt32(ctx, &lvl, argv[0]);
	msg = JS_ToCString(ctx, argv[1]);
	if (msg == NULL)
		return JS_EXCEPTION;
	elevel = lvl < 0 ? DEBUG1 : pgjs_console_level;
	tag = lvl < 0 ? "debug" : lvl == 0 ? "log" : lvl == 1 ? "warn" : "error";
	PGJS_GUARD(ctx, ret, {
		char	   *m = (GetDatabaseEncoding() == PG_UTF8) ? (char *) msg :
			pg_any_to_server(msg, strlen(msg), PG_UTF8);

		ereport(elevel,
				(errmsg_internal("[js %s] %s: %s", tag, e ? e->name : "?", m),
				 errhidestmt(true), errhidecontext(true)));
	});
	JS_FreeCString(ctx, msg);
	return ret;
}

/* ----------------------------------------------------------------
 * SQL: query(text, params) -> {rows, rowCount, command}
 * ---------------------------------------------------------------- */

typedef struct PgJsParamState
{
	Oid		   *types;
	int			n;
} PgJsParamState;

static void
param_setup(ParseState *pstate, void *arg)
{
	PgJsParamState *ps = (PgJsParamState *) arg;

	setup_parse_variable_parameters(pstate, &ps->types, &ps->n);
}

static const char *
command_name(int rc)
{
	switch (rc)
	{
		case SPI_OK_SELECT:
		case SPI_OK_SELINTO:
			return "SELECT";
		case SPI_OK_INSERT:
		case SPI_OK_INSERT_RETURNING:
			return "INSERT";
		case SPI_OK_UPDATE:
		case SPI_OK_UPDATE_RETURNING:
			return "UPDATE";
		case SPI_OK_DELETE:
		case SPI_OK_DELETE_RETURNING:
			return "DELETE";
		case SPI_OK_MERGE:
		case SPI_OK_MERGE_RETURNING:
			return "MERGE";
		case SPI_OK_UTILITY:
			return "UTILITY";
		default:
			return "OK";
	}
}

/* runs inside the subtransaction; *out accumulates the result */
static void
run_query(JSContext *ctx, PgJsEntry *e, JSValueConst textv, JSValueConst params,
		  JSValue *out)
{
	char	   *text = pgjs_to_server_cstring(ctx, textv, NULL);
	int64		nparams = 0;
	PgJsParamState ps;
	SPIPrepareOptions popts;
	SPIExecuteOptions eopts;
	SPIPlanPtr	plan;
	ParamListInfo pl = NULL;
	int			rc;
	JSValue		rows;

	if (JS_GetLength(ctx, params, &nparams) < 0)
		pgjs_check_exception(ctx, JS_EXCEPTION);
	if (nparams > PG_UINT16_MAX)
		ereport(ERROR,
				(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
				 errmsg("too many query parameters (%lld)", (long long) nparams)));
	ps.n = (int) nparams;
	ps.types = palloc(sizeof(Oid) * Max(ps.n, 1));
	for (int i = 0; i < ps.n; i++)
		ps.types[i] = UNKNOWNOID;

	memset(&popts, 0, sizeof(popts));
	popts.parserSetup = param_setup;
	popts.parserSetupArg = &ps;
	popts.parseMode = RAW_PARSE_DEFAULT;
	plan = SPI_prepare_extended(text, &popts);
	if (plan == NULL)
		elog(ERROR, "SPI_prepare_extended failed: %s", SPI_result_code_string(SPI_result));
	if (ps.n > nparams)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_PARAMETER),
				 errmsg("the query uses parameter $%d but only %lld values were given",
						ps.n, (long long) nparams)));
	if (nparams > 0)
	{
		pl = makeParamList((int) nparams);
		pl->numParams = (int) nparams;
		for (int i = 0; i < nparams; i++)
		{
			Oid			t = ps.types[i] == UNKNOWNOID || !OidIsValid(ps.types[i]) ? TEXTOID : ps.types[i];
			JSValue		v = JS_GetPropertyUint32(ctx, params, i);
			ParamExternData *prm = &pl->params[i];

			pgjs_check_exception(ctx, v);
			prm->value = pgjs_js_to_datum(ctx, v, t, -1, &prm->isnull);
			JS_FreeValue(ctx, v);
			prm->pflags = PARAM_FLAG_CONST;
			prm->ptype = t;
		}
	}
	memset(&eopts, 0, sizeof(eopts));
	eopts.params = pl;
	eopts.read_only = e ? e->readonly : false;
	rc = SPI_execute_plan_extended(plan, &eopts);
	if (rc < 0)
		elog(ERROR, "query failed: %s", SPI_result_code_string(rc));

	*out = JS_NewObject(ctx);
	pgjs_check_exception(ctx, *out);
	rows = JS_NewArray(ctx);
	pgjs_check_exception(ctx, rows);
	JS_SetPropertyStr(ctx, *out, "rows", rows);
	if (SPI_tuptable)
	{
		for (uint64 i = 0; i < SPI_processed; i++)
		{
			CHECK_FOR_INTERRUPTS();
			JS_SetPropertyUint32(ctx, rows, (uint32) i,
								 pgjs_tuple_to_js(ctx, SPI_tuptable->vals[i], SPI_tuptable->tupdesc));
		}
		SPI_freetuptable(SPI_tuptable);
	}
	JS_SetPropertyStr(ctx, *out, "rowCount", JS_NewInt64(ctx, (int64) SPI_processed));
	JS_SetPropertyStr(ctx, *out, "command", JS_NewString(ctx, command_name(rc)));
	SPI_freeplan(plan);
}

static JSValue
n_query(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	PgJsEntry  *e = pgjs_current_entry(ctx);
	MemoryContext oldcxt = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;
	JSValue		out = JS_UNDEFINED;
	JSValue		ret = JS_UNDEFINED;

	if (!IsTransactionState())
		return JS_ThrowInternalError(ctx, "db.query(): no transaction");
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(oldcxt);
	PG_TRY();
	{
		run_query(ctx, e, argv[0], argv[1], &out);
		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldcxt);
		CurrentResourceOwner = oldowner;
		ret = out;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldcxt);
		edata = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldcxt);
		CurrentResourceOwner = oldowner;
		JS_FreeValue(ctx, out);
		ret = pgjs_throw_pg_error(ctx, edata);
	}
	PG_END_TRY();
	return ret;
}

/* ----------------------------------------------------------------
 * env.get(name): <extension schema>.pg_js_env, read as the function owner
 * ---------------------------------------------------------------- */

static void
env_lookup(JSContext *ctx, PgJsEntry *e, const char *name, JSValue *out)
{
	Oid			extoid = get_extension_oid("pg_js", true);
	char	   *nsp;
	Oid			argtypes[1] = {TEXTOID};
	Datum		values[1];
	Oid			save_userid;
	int			save_sec;
	char	   *value = NULL;
	char	   *vault_key = NULL;

	if (!OidIsValid(extoid))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("env.get() needs the pg_js extension in this database")));
	nsp = get_namespace_name(get_extension_schema(extoid));
	values[0] = CStringGetTextDatum(name);

	GetUserIdAndSecContext(&save_userid, &save_sec);
	SetUserIdAndSecContext(e ? e->owner : save_userid,
						   save_sec | SECURITY_LOCAL_USERID_CHANGE | SECURITY_RESTRICTED_OPERATION);
	if (SPI_execute_with_args(psprintf("SELECT value, vault_key FROM %s.pg_js_env WHERE name = $1",
									   quote_identifier(nsp)),
							  1, argtypes, values, NULL, true, 1) != SPI_OK_SELECT)
		elog(ERROR, "env lookup failed");
	if (SPI_processed == 1)
	{
		value = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
		vault_key = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
	}
	if (value == NULL && vault_key != NULL)
	{
		Oid			voext = get_extension_oid("pg_vault", true);

		if (!OidIsValid(voext))
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("secret \"%s\" is stored in the vault, but pg_vault is not installed", name)));
		values[0] = CStringGetTextDatum(vault_key);
		if (SPI_execute_with_args(psprintf("SELECT %s.pg_vault_fetch($1)",
										   quote_identifier(get_namespace_name(get_extension_schema(voext)))),
								  1, argtypes, values, NULL, false, 1) != SPI_OK_SELECT)
			elog(ERROR, "vault lookup failed");
		if (SPI_processed == 1)
			value = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	}
	SetUserIdAndSecContext(save_userid, save_sec);
	*out = value ? pgjs_new_string(ctx, value, strlen(value)) : JS_UNDEFINED;
}

static JSValue
n_env_get(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
	PgJsEntry  *e = pgjs_current_entry(ctx);
	MemoryContext oldcxt = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;
	JSValue		out = JS_UNDEFINED;
	JSValue		ret = JS_UNDEFINED;
	const char *name = JS_ToCString(ctx, argv[0]);
	char	   *pname;

	if (name == NULL)
		return JS_EXCEPTION;
	pname = pstrdup(name);
	JS_FreeCString(ctx, name);
	if (!IsTransactionState())
		return JS_ThrowInternalError(ctx, "env.get(): no transaction");
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(oldcxt);
	PG_TRY();
	{
		env_lookup(ctx, e, pname, &out);
		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldcxt);
		CurrentResourceOwner = oldowner;
		ret = out;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldcxt);
		edata = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldcxt);
		CurrentResourceOwner = oldowner;
		JS_FreeValue(ctx, out);
		ret = pgjs_throw_pg_error(ctx, edata);
	}
	PG_END_TRY();
	return ret;
}

/* ----------------------------------------------------------------
 * fetch(method, url, headers, body, redirect, timeoutMs)
 * ---------------------------------------------------------------- */

#ifdef PGJS_HAVE_CURL

static CURL *curl_handle = NULL;

typedef struct FetchBuf
{
	char	   *data;			/* malloc'd: curl callbacks must not palloc */
	size_t		len;
	size_t		cap;
	size_t		limit;
	bool		too_large;
} FetchBuf;

typedef struct FetchState
{
	FetchBuf	body;
	FetchBuf	headers;		/* raw header lines of the last response */
	PgJsEntry  *entry;
	bool		interrupted;
} FetchState;

static bool
buf_append(FetchBuf *b, const char *p, size_t n)
{
	if (b->len + n > b->limit)
	{
		b->too_large = true;
		return false;
	}
	if (b->len + n + 1 > b->cap)
	{
		size_t		cap = Max(b->cap * 2, b->len + n + 1);
		char	   *d;

		cap = Max(cap, 4096);
		d = realloc(b->data, cap);
		if (d == NULL)
			return false;
		b->data = d;
		b->cap = cap;
	}
	memcpy(b->data + b->len, p, n);
	b->len += n;
	b->data[b->len] = '\0';
	return true;
}

static size_t
write_cb(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	FetchState *st = (FetchState *) userdata;

	return buf_append(&st->body, ptr, size * nmemb) ? size * nmemb : 0;
}

static size_t
header_cb(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	FetchState *st = (FetchState *) userdata;
	size_t		n = size * nmemb;

	/* a new status line (after 1xx) starts a new header block */
	if (n >= 5 && strncmp(ptr, "HTTP/", 5) == 0)
		st->headers.len = 0;
	return buf_append(&st->headers, ptr, n) ? n : 0;
}

static int
progress_cb(void *clientp, curl_off_t dltotal, curl_off_t dlnow, curl_off_t ultotal, curl_off_t ulnow)
{
	FetchState *st = (FetchState *) clientp;

	if (pgjs_interrupt_requested(st->entry))
	{
		st->interrupted = true;
		return 1;
	}
	return 0;
}

/* host[:port] of an http(s) URL as libcurl parses it */
static bool
url_host_port(const char *url, char **host, int *port, char **err)
{
#if LIBCURL_VERSION_NUM >= 0x073e00
	CURLU	   *u = curl_url();
	char	   *h = NULL;
	char	   *p = NULL;
	char	   *scheme = NULL;
	bool		ok = false;

	if (u == NULL)
	{
		*err = "out of memory";
		return false;
	}
	if (curl_url_set(u, CURLUPART_URL, url, 0) != CURLUE_OK ||
		curl_url_get(u, CURLUPART_SCHEME, &scheme, 0) != CURLUE_OK ||
		curl_url_get(u, CURLUPART_HOST, &h, 0) != CURLUE_OK ||
		curl_url_get(u, CURLUPART_PORT, &p, CURLU_DEFAULT_PORT) != CURLUE_OK)
		*err = "invalid URL";
	else if (pg_strcasecmp(scheme, "http") != 0 && pg_strcasecmp(scheme, "https") != 0)
		*err = "only http and https URLs are supported";
	else
	{
		*host = pstrdup(h);
		*port = atoi(p);
		ok = true;
	}
	curl_free(scheme);
	curl_free(h);
	curl_free(p);
	curl_url_cleanup(u);
	return ok;
#else
	/* old libcurl: accept only the canonical form the URL class produces */
	const char *p;
	const char *end;
	const char *colon;
	bool		https;

	if (pg_strncasecmp(url, "http://", 7) == 0)
		p = url + 7, https = false;
	else if (pg_strncasecmp(url, "https://", 8) == 0)
		p = url + 8, https = true;
	else
	{
		*err = "only http and https URLs are supported";
		return false;
	}
	end = p + strcspn(p, "/?#");
	if (memchr(p, '@', end - p) || memchr(p, '\\', end - p) || memchr(p, '%', end - p) || end == p)
	{
		*err = "URLs with user information or escaped host names are not supported by this libcurl";
		return false;
	}
	colon = (*p == '[') ? memchr(p, ']', end - p) : p;
	colon = colon ? memchr(colon, ':', end - colon) : NULL;
	*host = pnstrdup(p, (colon ? colon : end) - p);
	*port = colon ? atoi(colon + 1) : (https ? 443 : 80);
	return true;
#endif
}

/* is host:port allowed by pg_js.fetch_allowed_hosts? */
static bool
host_allowed(const char *host, int port)
{
	char	   *list;
	char	   *tok;
	char	   *save;
	char		h[256];

	if (pgjs_fetch_allowed_hosts == NULL || pgjs_fetch_allowed_hosts[0] == '\0')
		return false;
	/* brackets of an IPv6 literal are not part of the compared name */
	strlcpy(h, host, sizeof(h));
	if (h[0] == '[')
	{
		memmove(h, h + 1, strlen(h));
		if (h[0] && h[strlen(h) - 1] == ']')
			h[strlen(h) - 1] = '\0';
	}
	for (char *c = h; *c; c++)
		*c = pg_tolower((unsigned char) *c);
	list = pstrdup(pgjs_fetch_allowed_hosts);
	for (tok = strtok_r(list, ", \t", &save); tok; tok = strtok_r(NULL, ", \t", &save))
	{
		char		pat[256];
		char	   *pp;
		int			pport = 0;

		if (strcmp(tok, "*") == 0)
			return true;
		strlcpy(pat, tok, sizeof(pat));
		for (char *c = pat; *c; c++)
			*c = pg_tolower((unsigned char) *c);
		/* optional :port (after any IPv6 brackets) */
		pp = strrchr(pat, ':');
		if (pp && (pat[0] != '[' || (strchr(pat, ']') && pp > strchr(pat, ']'))))
		{
			*pp = '\0';
			pport = atoi(pp + 1);
		}
		if (pat[0] == '[')
		{
			memmove(pat, pat + 1, strlen(pat));
			if (pat[0] && pat[strlen(pat) - 1] == ']')
				pat[strlen(pat) - 1] = '\0';
		}
		if (pport != 0 && pport != port)
			continue;
		if (strncmp(pat, "*.", 2) == 0)
		{
			size_t		hl = strlen(h),
						sl = strlen(pat + 1);

			if (hl > sl && strcmp(h + hl - sl, pat + 1) == 0)
				return true;
		}
		else if (strcmp(pat, h) == 0)
			return true;
	}
	return false;
}

static void
fetch_reset_state(FetchState *st)
{
	free(st->body.data);
	free(st->headers.data);
	memset(&st->body, 0, sizeof(st->body));
	memset(&st->headers, 0, sizeof(st->headers));
	st->body.limit = (size_t) pgjs_fetch_max_bytes;
	st->headers.limit = 256 * 1024;
	st->interrupted = false;
}

void
pgjs_fetch_cleanup(void)
{
	if (curl_handle)
		curl_easy_cleanup(curl_handle);
	curl_handle = NULL;
}

/* parse st->headers into [[name, value], ...]; returns status text */
static JSValue
parse_headers(JSContext *ctx, FetchState *st, char **status_text, char **location)
{
	JSValue		arr = JS_NewArray(ctx);
	char	   *p = st->headers.data;
	char	   *end = p ? p + st->headers.len : NULL;
	uint32		n = 0;
	bool		first = true;

	*status_text = NULL;
	*location = NULL;
	while (p && p < end)
	{
		char	   *eol = memchr(p, '\n', end - p);
		char	   *line_end = eol ? eol : end;
		char	   *colon;

		if (line_end > p && line_end[-1] == '\r')
			line_end--;
		if (first)
		{
			/* HTTP/1.1 200 OK */
			char	   *sp = memchr(p, ' ', line_end - p);

			if (sp)
				sp = memchr(sp + 1, ' ', line_end - sp - 1);
			if (sp)
				*status_text = pnstrdup(sp + 1, line_end - sp - 1);
			first = false;
		}
		else if (line_end > p && (colon = memchr(p, ':', line_end - p)) != NULL)
		{
			char	   *v = colon + 1;
			char	   *ve = line_end;
			JSValue		pair = JS_NewArray(ctx);

			while (v < ve && (*v == ' ' || *v == '\t'))
				v++;
			while (ve > v && (ve[-1] == ' ' || ve[-1] == '\t'))
				ve--;
			JS_SetPropertyUint32(ctx, pair, 0, JS_NewStringLen(ctx, p, colon - p));
			JS_SetPropertyUint32(ctx, pair, 1, JS_NewStringLen(ctx, v, ve - v));
			JS_SetPropertyUint32(ctx, arr, n++, pair);
			if (colon - p == 8 && pg_strncasecmp(p, "location", 8) == 0)
				*location = pnstrdup(v, ve - v);
		}
		p = eol ? eol + 1 : end;
	}
	return arr;
}

static JSValue
do_fetch(JSContext *ctx, int argc, JSValueConst *argv)
{
	PgJsEntry  *e = pgjs_current_entry(ctx);
	const char *method_c = JS_ToCString(ctx, argv[0]);
	const char *url_c = JS_ToCString(ctx, argv[1]);
	const char *redirect_c = JS_ToCString(ctx, argv[4]);
	char	   *method;
	char	   *url;
	char	   *redirect;
	int32		timeout_ms = 0;
	struct curl_slist *hdrs = NULL;
	uint8_t    *body = NULL;
	size_t		body_len = 0;
	FetchState	st;
	long		status = 0;
	int			redirects = 0;
	bool		redirected = false;
	JSValue		result = JS_UNDEFINED;
	char		errbuf[CURL_ERROR_SIZE];

	if (method_c == NULL || url_c == NULL || redirect_c == NULL)
	{
		JS_FreeCString(ctx, method_c);
		JS_FreeCString(ctx, url_c);
		JS_FreeCString(ctx, redirect_c);
		return JS_EXCEPTION;
	}
	method = pstrdup(method_c);
	url = pstrdup(url_c);
	redirect = pstrdup(redirect_c);
	JS_FreeCString(ctx, method_c);
	JS_FreeCString(ctx, url_c);
	JS_FreeCString(ctx, redirect_c);
	JS_ToInt32(ctx, &timeout_ms, argv[5]);
	if (timeout_ms <= 0 || timeout_ms > pgjs_fetch_timeout_ms)
		timeout_ms = pgjs_fetch_timeout_ms;
	if (e && e->deadline != 0)
	{
		long		left = (long) ((e->deadline - GetCurrentTimestamp()) / 1000);

		if (left <= 0)
			return JS_ThrowInternalError(ctx, "time limit reached");
		timeout_ms = Min(timeout_ms, (int32) left);
	}

	if (!JS_IsNull(argv[3]) && !JS_IsUndefined(argv[3]))
	{
		body = get_bytes(ctx, argv[3], &body_len);
		if (body == NULL)
			return JS_ThrowTypeError(ctx, "fetch: invalid body");
	}

	/* request headers */
	{
		int64		n = 0;

		if (JS_GetLength(ctx, argv[2], &n) < 0)
			return JS_EXCEPTION;
		for (int64 i = 0; i < n; i++)
		{
			JSValue		pair = JS_GetPropertyUint32(ctx, argv[2], (uint32) i);
			JSValue		k = JS_GetPropertyUint32(ctx, pair, 0);
			JSValue		v = JS_GetPropertyUint32(ctx, pair, 1);
			const char *ks = JS_ToCString(ctx, k);
			const char *vs = JS_ToCString(ctx, v);

			if (ks && vs && strpbrk(ks, "\r\n:") == NULL && strpbrk(vs, "\r\n") == NULL &&
				pg_strcasecmp(ks, "host") != 0 && pg_strcasecmp(ks, "content-length") != 0 &&
				pg_strcasecmp(ks, "transfer-encoding") != 0 && pg_strcasecmp(ks, "connection") != 0)
			{
				char	   *line = psprintf("%s: %s", ks, vs);
				struct curl_slist *nh = curl_slist_append(hdrs, line);

				if (nh)
					hdrs = nh;
			}
			JS_FreeCString(ctx, ks);
			JS_FreeCString(ctx, vs);
			JS_FreeValue(ctx, k);
			JS_FreeValue(ctx, v);
			JS_FreeValue(ctx, pair);
		}
		/* no 100-continue round trip */
		hdrs = curl_slist_append(hdrs, "Expect:");
	}

	memset(&st, 0, sizeof(st));
	st.entry = e;
	st.body.limit = (size_t) pgjs_fetch_max_bytes;
	st.headers.limit = 256 * 1024;

	for (;;)
	{
		char	   *host = NULL;
		int			port = 0;
		char	   *err = NULL;
		CURLcode	cc;
		char	   *status_text;
		char	   *location;
		JSValue		hdr_arr;

		if (!url_host_port(url, &host, &port, &err))
		{
			result = JS_ThrowTypeError(ctx, "%s", err);
			break;
		}
		if (!host_allowed(host, port))
		{
			result = JS_ThrowTypeError(ctx,
									   (pgjs_fetch_allowed_hosts == NULL || pgjs_fetch_allowed_hosts[0] == '\0') ?
									   "fetch() is disabled on this server (pg_js.fetch_allowed_hosts is empty)" :
									   "host \"%s\" is not in pg_js.fetch_allowed_hosts", host);
			break;
		}
		if (curl_handle == NULL)
		{
			curl_handle = curl_easy_init();
			if (curl_handle == NULL)
			{
				result = JS_ThrowInternalError(ctx, "could not initialize the HTTP client");
				break;
			}
		}
		else
			curl_easy_reset(curl_handle);
		fetch_reset_state(&st);
		errbuf[0] = '\0';
		curl_easy_setopt(curl_handle, CURLOPT_URL, url);
#if LIBCURL_VERSION_NUM >= 0x075500
		curl_easy_setopt(curl_handle, CURLOPT_PROTOCOLS_STR, "http,https");
#else
		curl_easy_setopt(curl_handle, CURLOPT_PROTOCOLS, (long) (CURLPROTO_HTTP | CURLPROTO_HTTPS));
#endif
		curl_easy_setopt(curl_handle, CURLOPT_NOSIGNAL, 1L);
		curl_easy_setopt(curl_handle, CURLOPT_FOLLOWLOCATION, 0L);
		curl_easy_setopt(curl_handle, CURLOPT_TIMEOUT_MS, (long) timeout_ms);
		curl_easy_setopt(curl_handle, CURLOPT_CONNECTTIMEOUT_MS, (long) timeout_ms);
		curl_easy_setopt(curl_handle, CURLOPT_MAXFILESIZE_LARGE, (curl_off_t) pgjs_fetch_max_bytes);
		curl_easy_setopt(curl_handle, CURLOPT_USERAGENT, "AlohaDB-pg_js/1.0");
		curl_easy_setopt(curl_handle, CURLOPT_HTTPHEADER, hdrs);
		curl_easy_setopt(curl_handle, CURLOPT_WRITEFUNCTION, write_cb);
		curl_easy_setopt(curl_handle, CURLOPT_WRITEDATA, &st);
		curl_easy_setopt(curl_handle, CURLOPT_HEADERFUNCTION, header_cb);
		curl_easy_setopt(curl_handle, CURLOPT_HEADERDATA, &st);
		curl_easy_setopt(curl_handle, CURLOPT_XFERINFOFUNCTION, progress_cb);
		curl_easy_setopt(curl_handle, CURLOPT_XFERINFODATA, &st);
		curl_easy_setopt(curl_handle, CURLOPT_NOPROGRESS, 0L);
		curl_easy_setopt(curl_handle, CURLOPT_ERRORBUFFER, errbuf);
		if (strcmp(method, "GET") == 0)
			curl_easy_setopt(curl_handle, CURLOPT_HTTPGET, 1L);
		else if (strcmp(method, "HEAD") == 0)
			curl_easy_setopt(curl_handle, CURLOPT_NOBODY, 1L);
		else
		{
			curl_easy_setopt(curl_handle, CURLOPT_CUSTOMREQUEST, method);
			if (body != NULL || strcmp(method, "POST") == 0 || strcmp(method, "PUT") == 0 ||
				strcmp(method, "PATCH") == 0)
			{
				curl_easy_setopt(curl_handle, CURLOPT_POSTFIELDSIZE_LARGE, (curl_off_t) body_len);
				curl_easy_setopt(curl_handle, CURLOPT_POSTFIELDS, body ? (const char *) body : "");
			}
		}

		cc = curl_easy_perform(curl_handle);
		if (cc != CURLE_OK)
		{
			if (st.interrupted)
				result = JS_ThrowInternalError(ctx, "interrupted");
			else if (st.body.too_large || cc == CURLE_FILESIZE_EXCEEDED)
				result = JS_ThrowRangeError(ctx, "response body exceeds pg_js.fetch_max_bytes (%d bytes)",
											pgjs_fetch_max_bytes);
			else if (cc == CURLE_OPERATION_TIMEDOUT)
				result = JS_ThrowTypeError(ctx, "request timed out after %d ms", timeout_ms);
			else
				result = JS_ThrowTypeError(ctx, "%s", errbuf[0] ? errbuf : curl_easy_strerror(cc));
			break;
		}
		curl_easy_getinfo(curl_handle, CURLINFO_RESPONSE_CODE, &status);
		hdr_arr = parse_headers(ctx, &st, &status_text, &location);

		if ((status == 301 || status == 302 || status == 303 || status == 307 || status == 308) &&
			location != NULL && strcmp(redirect, "manual") != 0)
		{
			char	   *next = NULL;

			JS_FreeValue(ctx, hdr_arr);
			if (strcmp(redirect, "error") == 0)
			{
				result = JS_ThrowTypeError(ctx, "redirect to %s refused (redirect: \"error\")", location);
				break;
			}
			if (++redirects > 20)
			{
				result = JS_ThrowTypeError(ctx, "too many redirects");
				break;
			}
#if LIBCURL_VERSION_NUM >= 0x073e00
			{
				CURLU	   *u = curl_url();
				char	   *s = NULL;

				if (u && curl_url_set(u, CURLUPART_URL, url, 0) == CURLUE_OK &&
					curl_url_set(u, CURLUPART_URL, location, 0) == CURLUE_OK &&
					curl_url_get(u, CURLUPART_URL, &s, 0) == CURLUE_OK)
					next = pstrdup(s);
				curl_free(s);
				curl_url_cleanup(u);
			}
#else
			if (pg_strncasecmp(location, "http://", 7) == 0 || pg_strncasecmp(location, "https://", 8) == 0)
				next = pstrdup(location);
#endif
			if (next == NULL)
			{
				result = JS_ThrowTypeError(ctx, "invalid redirect location");
				break;
			}
			url = next;
			redirected = true;
			/* 303, and 301/302 after POST, continue as GET without a body */
			if (status == 303 || ((status == 301 || status == 302) && strcmp(method, "POST") == 0))
			{
				if (strcmp(method, "HEAD") != 0)
					method = "GET";
				body = NULL;
				body_len = 0;
			}
			continue;
		}

		result = JS_NewObject(ctx);
		JS_SetPropertyStr(ctx, result, "status", JS_NewInt32(ctx, (int32) status));
		JS_SetPropertyStr(ctx, result, "statusText", JS_NewString(ctx, status_text ? status_text : ""));
		JS_SetPropertyStr(ctx, result, "url", JS_NewString(ctx, url));
		JS_SetPropertyStr(ctx, result, "redirected", JS_NewBool(ctx, redirected));
		JS_SetPropertyStr(ctx, result, "headers", hdr_arr);
		JS_SetPropertyStr(ctx, result, "body",
						  JS_NewUint8ArrayCopy(ctx, (const uint8_t *) (st.body.data ? st.body.data : ""),
											   st.body.len));
		break;
	}
	fetch_reset_state(&st);
	curl_slist_free_all(hdrs);
	return result;
}

#else							/* !PGJS_HAVE_CURL */

void
pgjs_fetch_cleanup(void)
{
}

#endif

static JSValue
n_fetch(JSContext *ctx, JSValueConst this_val, int argc, JSValueConst *argv)
{
#ifdef PGJS_HAVE_CURL
	JSValue		ret = JS_UNDEFINED;

	if (argc < 6)
		return JS_ThrowTypeError(ctx, "fetch: bad arguments");
	PGJS_GUARD(ctx, ret, {
		ret = do_fetch(ctx, argc, argv);
	});
	return ret;
#else
	return JS_ThrowTypeError(ctx, "fetch() is not available: this server was built without libcurl");
#endif
}

/* ----------------------------------------------------------------
 * Installation
 * ---------------------------------------------------------------- */

static const JSCFunctionListEntry native_funcs[] = {
	JS_CFUNC_DEF("utf8Encode", 1, n_utf8_encode),
	JS_CFUNC_DEF("utf8Decode", 3, n_utf8_decode),
	JS_CFUNC_DEF("b64encode", 1, n_b64encode),
	JS_CFUNC_DEF("b64decode", 1, n_b64decode),
	JS_CFUNC_DEF("randomFill", 1, n_random_fill),
	JS_CFUNC_DEF("digest", 2, n_digest),
	JS_CFUNC_DEF("hmac", 3, n_hmac),
	JS_CFUNC_DEF("log", 2, n_log),
	JS_CFUNC_DEF("query", 2, n_query),
	JS_CFUNC_DEF("envGet", 1, n_env_get),
	JS_CFUNC_DEF("fetch", 6, n_fetch),
};

void
pgjs_add_native(JSContext *ctx, JSValue native)
{
	JS_SetPropertyFunctionList(ctx, native, native_funcs, lengthof(native_funcs));
}
