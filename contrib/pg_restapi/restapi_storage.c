/*-------------------------------------------------------------------------
 *
 * restapi_storage.c
 *	  Supabase-Storage-compatible file storage API at /storage/v1.
 *
 *	  Implemented from Supabase Storage's public API documentation and the
 *	  observed behaviour of the storage-js client (requests it sends,
 *	  responses it parses); no code from supabase/storage or storage-js.
 *
 *	  Metadata lives in the "storage" schema of the pg_storage extension
 *	  (storage.buckets, storage.objects, same names as Supabase so access
 *	  policies port over).  Every request runs in one transaction as the
 *	  authenticated role (restapi_authenticate: apikey / JWT / API key /
 *	  default role), so the row-level security policies the user wrote on
 *	  storage.objects and storage.buckets decide what it may do.  A few
 *	  lookups that Supabase also does with elevated rights run as the
 *	  worker's own (superuser) role, with search_path = pg_catalog: bucket
 *	  settings for uploads, public-bucket downloads, signed-URL downloads
 *	  and uploads, and the byte store itself.
 *
 *	  Bytes are stored by object id and version (a fresh UUID per write),
 *	  never under user-supplied names:
 *	    file backend:     <pg_restapi.storage_path>/<db oid>/<id[0:2]>/<id>/<version>
 *	    database backend: storage.object_blobs (object_id, version, data)
 *	  A write first stores the bytes (temp file, fsync, rename), then
 *	  commits the row; the replaced or deleted version is unlinked after
 *	  the commit, a new file is unlinked if the transaction aborts.  A
 *	  crash in between leaves an unreferenced file, which storage.gc()
 *	  (also run by the worker about once an hour) removes.  Binding the
 *	  path to the object id means a user who can UPDATE a row cannot point
 *	  it at another object's bytes: ids are unique.
 *
 *	  Not supported: image transformations (render/image, transform
 *	  options; they would need image codecs), object versioning, S3
 *	  protocol, bucket lifecycle and analytics/vector buckets.
 *
 * Copyright (c) 2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_storage.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/xact.h"
#include "catalog/pg_type.h"
#include "common/base64.h"
#include "common/cryptohash.h"
#include "common/file_perm.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/miscnodes.h"
#include "pgstat.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#include "pg_restapi.h"
#include "restapi_multipart.h"

#ifndef O_NOFOLLOW
#define O_NOFOLLOW 0
#endif

PG_FUNCTION_INFO_V1(pg_restapi_storage_gc);

/* ----------------------------------------------------------------
 * Settings
 * ---------------------------------------------------------------- */

char	   *restapi_storage_path = NULL;
int			restapi_storage_backend = RESTAPI_STORAGE_BACKEND_FILE;
int			restapi_storage_max_file_size = 50 * 1024;	/* kB */

static const struct config_enum_entry storage_backend_options[] = {
	{"file", RESTAPI_STORAGE_BACKEND_FILE, false},
	{"database", RESTAPI_STORAGE_BACKEND_DATABASE, false},
	{NULL, 0, false}
};

void
restapi_storage_define_gucs(void)
{
	DefineCustomStringVariable("pg_restapi.storage_path",
							   "Directory for Storage API object bytes (file backend); empty disables it.",
							   "Must be an absolute path the server can write.  Files are named by "
							   "object id and version, never by object name.",
							   &restapi_storage_path,
							   "",
							   PGC_SIGHUP,
							   GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomEnumVariable("pg_restapi.storage_backend",
							 "Where the Storage API stores new object bytes: file or database.",
							 "\"database\" keeps them in storage.object_blobs (bytea), for small deployments.",
							 &restapi_storage_backend,
							 RESTAPI_STORAGE_BACKEND_FILE,
							 storage_backend_options,
							 PGC_SIGHUP,
							 0,
							 NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.storage_max_file_size",
							"Largest object the Storage API accepts (buckets may set a lower limit).",
							"Uploads to /storage/v1/ may exceed pg_restapi.max_body_size up to this "
							"size; the request is buffered in memory.",
							&restapi_storage_max_file_size,
							50 * 1024,
							1,
							RESTAPI_MAX_MAX_BODY_KB,
							PGC_SIGHUP,
							GUC_UNIT_KB,
							NULL, NULL, NULL);
}

/* Request body limit for /storage/v1/: the object plus form overhead. */
int
restapi_storage_body_limit(void)
{
	return (int) Min((int64) restapi_storage_max_file_size * 1024 + 1024 * 1024,
					 (int64) RESTAPI_MAX_MAX_BODY_KB * 1024 + 1024 * 1024);
}

#define STORAGE_MAX_FILE_BYTES()	((int64) restapi_storage_max_file_size * 1024)
#define STORAGE_MAX_NAME			1024
#define STORAGE_MAX_BUCKET			100
#define STORAGE_SIGNED_UPLOAD_SECS	7200
#define STORAGE_GC_INTERVAL_SECS	3600

/* on every storage response */
#define STORAGE_COMMON_HEADERS \
	"Access-Control-Expose-Headers: Content-Range, Content-Length, Content-Disposition, " \
	"ETag, Last-Modified, Location, Upload-Offset, Upload-Length, Tus-Resumable, " \
	"Tus-Version, Tus-Max-Size, Tus-Extension\r\n" \
	"X-Content-Type-Options: nosniff\r\n"

/* ----------------------------------------------------------------
 * Request state
 * ---------------------------------------------------------------- */

typedef struct StorageReq
{
	RestApiRequest *req;
	MemoryContext resp_cxt;		/* outlives the transaction */
	char	   *route;			/* path after /storage/v1/, raw */
	char	   *role;			/* authenticated role, NULL before auth */
	char	   *sub;			/* request.jwt.claim.sub, "" if none */
	bool		priv;			/* running as the worker's own role */
	List	   *unlink_commit;	/* "id/version" to unlink after commit */
	List	   *unlink_abort;	/* ... after abort */
	/* error mapping overrides for the statement in progress */
	int			fk_status;
	const char *fk_code;
	const char *fk_message;
} StorageReq;

/* ----------------------------------------------------------------
 * Responses
 * ---------------------------------------------------------------- */

RestApiResponse *
restapi_storage_error(int status, const char *code, const char *message)
{
	RestApiResponse *resp = palloc0(sizeof(RestApiResponse));
	StringInfoData buf;

	initStringInfo(&buf);
	appendStringInfo(&buf, "{\"statusCode\": \"%d\", \"code\": ", status);
	escape_json(&buf, code);
	appendStringInfoString(&buf, ", \"error\": ");
	escape_json(&buf, code);
	appendStringInfoString(&buf, ", \"message\": ");
	escape_json(&buf, message);
	appendStringInfoChar(&buf, '}');
	resp->status_code = status;
	resp->body = buf.data;
	resp->body_len = buf.len;
	resp->extra_headers = STORAGE_COMMON_HEADERS;
	return resp;
}

static RestApiResponse *
sr_error(StorageReq *sr, int status, const char *code, const char *message)
{
	MemoryContext old = MemoryContextSwitchTo(sr->resp_cxt);
	RestApiResponse *r = restapi_storage_error(status, code, message);

	MemoryContextSwitchTo(old);
	return r;
}

/* JSON (or other) response, copied into resp_cxt */
static RestApiResponse *
sr_resp(StorageReq *sr, int status, const char *body, int len,
		const char *ctype, const char *extra)
{
	RestApiResponse *r = MemoryContextAllocZero(sr->resp_cxt, sizeof(RestApiResponse));

	r->status_code = status;
	if (body)
	{
		r->body = MemoryContextAlloc(sr->resp_cxt, len + 1);
		memcpy(r->body, body, len);
		r->body[len] = '\0';
		r->body_len = len;
	}
	r->content_type = ctype ? MemoryContextStrdup(sr->resp_cxt, ctype) : NULL;
	r->extra_headers = MemoryContextStrdup(sr->resp_cxt,
										   psprintf("%s%s", STORAGE_COMMON_HEADERS, extra ? extra : ""));
	return r;
}

static RestApiResponse *
sr_json(StorageReq *sr, int status, const char *json)
{
	return sr_resp(sr, status, json, strlen(json), NULL, NULL);
}

static RestApiResponse *
sr_message(StorageReq *sr, const char *message)
{
	StringInfoData b;

	initStringInfo(&b);
	appendStringInfoString(&b, "{\"message\": ");
	escape_json(&b, message);
	appendStringInfoChar(&b, '}');
	return sr_json(sr, 200, b.data);
}

#define ERR_BAD(sr, msg)		sr_error(sr, 400, "InvalidRequest", msg)
#define ERR_NO_OBJECT(sr)		sr_error(sr, 404, "NoSuchKey", "Object not found")
#define ERR_NO_BUCKET(sr)		sr_error(sr, 404, "NoSuchBucket", "Bucket not found")

/* ----------------------------------------------------------------
 * SPI helpers: all parameters are text (NULL = SQL NULL)
 * ---------------------------------------------------------------- */

static uint64
sqlv(const char *sql, int nargs, const char *const *args)
{
	Oid			types[16];
	Datum		vals[16];
	char		nulls[16];
	int			ret;

	Assert(nargs <= 16);
	for (int i = 0; i < nargs; i++)
	{
		types[i] = TEXTOID;
		nulls[i] = args[i] ? ' ' : 'n';
		vals[i] = args[i] ? CStringGetTextDatum(args[i]) : (Datum) 0;
	}
	ret = SPI_execute_with_args(sql, nargs, types, vals, nargs ? nulls : NULL, false, 0);
	if (ret < 0)
		elog(ERROR, "pg_restapi storage: SPI error %s", SPI_result_code_string(ret));
	return SPI_processed;
}

#define SQL(sql, ...) \
	sqlv((sql), lengthof(((const char *const[]) {__VA_ARGS__})), (const char *const[]) {__VA_ARGS__})
#define SQL0(sql)	sqlv((sql), 0, NULL)

/* value of row r, column c (1-based) of the last result; NULL if null */
static char *
V(uint64 r, int c)
{
	return SPI_getvalue(SPI_tuptable->vals[r], SPI_tuptable->tupdesc, c);
}

/* owner and owner_id columns from the sub claim in parameter $n */
#define OWNER_SQL(n) \
	"CASE WHEN $" n " ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' " \
	"THEN $" n "::uuid END, NULLIF($" n ", '')"

/* ----------------------------------------------------------------
 * Roles
 * ---------------------------------------------------------------- */

/* Switch to the worker's own role for an internal lookup. */
static void
priv_on(StorageReq *sr)
{
	if (sr->priv)
		return;
	SQL0("SET LOCAL ROLE NONE");
	SQL0("SET LOCAL search_path = pg_catalog, pg_temp");
	sr->priv = true;
}

/* Back to the request's role (no-op for unauthenticated requests). */
static void
priv_off(StorageReq *sr)
{
	if (!sr->priv || sr->role == NULL)
		return;
	SQL0("SET LOCAL search_path TO DEFAULT");
	SQL0(psprintf("SET LOCAL ROLE %s", quote_identifier(sr->role)));
	sr->priv = false;
}

/* Authenticate and run as that role from now on; NULL or an error. */
static RestApiResponse *
sr_auth(StorageReq *sr)
{
	RestApiResponse *r = restapi_authenticate(sr->req, "Storage API");

	if (r != NULL)
	{
		/* restapi_authenticate answers {"error": msg}: reshape it */
		char	   *msg = "unauthorized";
		Datum		d;
		ErrorSaveContext escontext = {T_ErrorSaveContext};

		if (r->body && DirectInputFunctionCallSafe(jsonb_in, r->body, InvalidOid, -1,
												   (Node *) &escontext, &d))
		{
			Jsonb	   *jb = DatumGetJsonbP(d);
			JsonbValue	k;
			JsonbValue *v;

			k.type = jbvString;
			k.val.string.val = "error";
			k.val.string.len = 5;
			if (JB_ROOT_IS_OBJECT(jb) &&
				(v = findJsonbValueFromContainer(&jb->root, JB_FOBJECT, &k)) != NULL &&
				v->type == jbvString)
				msg = pnstrdup(v->val.string.val, v->val.string.len);
		}
		return sr_error(sr, r->status_code,
						r->status_code == 401 ? "InvalidJWT" : "AccessDenied", msg);
	}
	sr->role = pstrdup(sr->req->role);
	sr->priv = false;
	SQL0("SET LOCAL search_path TO DEFAULT");
	if (SQL0("SELECT pg_catalog.current_setting('request.jwt.claim.sub', true)") == 1)
		sr->sub = V(0, 1);
	if (sr->sub == NULL)
		sr->sub = "";
	return NULL;
}

/* ----------------------------------------------------------------
 * Validation and decoding
 * ---------------------------------------------------------------- */

static int
hexval(int c)
{
	if (c >= '0' && c <= '9')
		return c - '0';
	if (c >= 'a' && c <= 'f')
		return c - 'a' + 10;
	if (c >= 'A' && c <= 'F')
		return c - 'A' + 10;
	return -1;
}

/* Percent-decode len bytes ('+' -> ' ' if plus); NULL if malformed or %00. */
static char *
pct_decode(const char *s, int len, bool plus)
{
	char	   *out = palloc(len + 1);
	int			o = 0;

	for (int i = 0; i < len; i++)
	{
		if (s[i] == '%')
		{
			int			h,
						l;

			if (i + 2 >= len)
				return NULL;
			h = hexval((unsigned char) s[i + 1]);
			l = hexval((unsigned char) s[i + 2]);
			if (h < 0 || l < 0 || (h == 0 && l == 0))
				return NULL;
			out[o++] = (char) (h * 16 + l);
			i += 2;
		}
		else if (plus && s[i] == '+')
			out[o++] = ' ';
		else
			out[o++] = s[i];
	}
	out[o] = '\0';
	return out;
}

/* Percent-encode for a URL query value (unreserved characters stay). */
static void
pct_encode(StringInfo b, const char *s, bool keep_slash)
{
	for (; *s; s++)
	{
		unsigned char c = (unsigned char) *s;

		if (isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~' ||
			(keep_slash && c == '/'))
			appendStringInfoChar(b, c);
		else
			appendStringInfo(b, "%%%02X", c);
	}
}

/* Value of a query parameter (decoded), "" if present without a value, or NULL. */
static char *
query_param(RestApiRequest *req, const char *name)
{
	const char *q = req->query;

	while (q && *q)
	{
		const char *amp = strchr(q, '&');
		int			len = amp ? amp - q : (int) strlen(q);
		const char *eq = memchr(q, '=', len);
		int			klen = eq ? eq - q : len;
		char	   *key = pct_decode(q, klen, true);

		if (key && strcmp(key, name) == 0)
			return eq ? pct_decode(eq + 1, len - klen - 1, true) : pstrdup("");
		q = amp ? amp + 1 : NULL;
	}
	return NULL;
}

/* Names that are also routes under /object/ cannot be bucket ids. */
static const char *const reserved_buckets[] = {
	"list", "list-v2", "move", "copy", "sign", "upload", "info", "public",
	"authenticated", "render", "bucket", "object", NULL
};

static bool
valid_bucket_id(const char *s)
{
	int			n = strlen(s);

	if (n == 0 || n > STORAGE_MAX_BUCKET || strcmp(s, ".") == 0 || strcmp(s, "..") == 0)
		return false;
	for (int i = 0; i < n; i++)
	{
		unsigned char c = (unsigned char) s[i];

		if (!(isalnum(c) || c == '_' || c == '-' || c == '.'))
			return false;
	}
	for (int i = 0; reserved_buckets[i]; i++)
		if (pg_strcasecmp(s, reserved_buckets[i]) == 0)
			return false;
	return true;
}

/*
 * Object names: 1..1024 bytes of valid text, no control characters or
 * backslashes, '/'-separated segments that are neither empty nor "." / "..".
 */
static bool
valid_object_name(const char *s)
{
	int			n = strlen(s);
	const char *seg = s;

	if (n == 0 || n > STORAGE_MAX_NAME)
		return false;
	if (!pg_verifymbstr(s, n, true))
		return false;
	for (int i = 0; i <= n; i++)
	{
		unsigned char c = (unsigned char) s[i];

		if (c == '/' || c == '\0')
		{
			int			sl = (s + i) - seg;

			if (sl == 0 || (sl == 1 && seg[0] == '.') ||
				(sl == 2 && seg[0] == '.' && seg[1] == '.'))
				return false;
			seg = s + i + 1;
			continue;
		}
		if (c < 0x20 || c == 0x7f || c == '\\')
			return false;
	}
	return true;
}

/* A header value we may echo back: printable ASCII, bounded. */
static bool
safe_header_value(const char *s, int maxlen)
{
	int			n = 0;

	for (; *s; s++, n++)
		if ((unsigned char) *s < 0x20 || (unsigned char) *s > 0x7e || n >= maxlen)
			return false;
	return true;
}

static bool
token_char(int c)
{
	return isalnum(c) || (c != '\0' && strchr("!#$%&'*+-.^_`|~", c) != NULL);
}

/* type/subtype[; params], printable ASCII; returns lower-cased base type or NULL */
static char *
mime_base(const char *ct)
{
	const char *p = ct;
	const char *slash = NULL;
	char	   *base;
	int			n;

	if (!safe_header_value(ct, 255))
		return NULL;
	while (*p && *p != ';')
	{
		if (*p == '/')
		{
			if (slash)
				return NULL;
			slash = p;
		}
		else if (*p == ' ')
			break;
		else if (!token_char((unsigned char) *p))
			return NULL;
		p++;
	}
	if (!slash || slash == ct || slash + 1 == p)
		return NULL;
	n = p - ct;
	base = pnstrdup(ct, n);
	for (int i = 0; i < n; i++)
		base[i] = pg_tolower((unsigned char) base[i]);
	return base;
}

static bool
valid_uuid(const char *s)
{
	if (s == NULL || strlen(s) != 36)
		return false;
	for (int i = 0; i < 36; i++)
	{
		if (i == 8 || i == 13 || i == 18 || i == 23)
		{
			if (s[i] != '-')
				return false;
		}
		else if (!((s[i] >= '0' && s[i] <= '9') || (s[i] >= 'a' && s[i] <= 'f')))
			return false;
	}
	return true;
}

static char *
new_uuid(void)
{
	uint8		b[16];

	if (!pg_strong_random(b, sizeof(b)))
		elog(ERROR, "could not generate random UUID");
	b[6] = (b[6] & 0x0f) | 0x40;
	b[8] = (b[8] & 0x3f) | 0x80;
	return psprintf("%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
					b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
					b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]);
}

static char *
md5_hex(const char *data, size_t len)
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_MD5);
	uint8		d[16];
	char	   *out = palloc(33);

	if (ctx == NULL || pg_cryptohash_init(ctx) < 0 ||
		pg_cryptohash_update(ctx, (const uint8 *) data, len) < 0 ||
		pg_cryptohash_final(ctx, d, sizeof(d)) < 0)
		elog(ERROR, "could not compute MD5");
	pg_cryptohash_free(ctx);
	for (int i = 0; i < 16; i++)
		sprintf(out + i * 2, "%02x", d[i]);
	return out;
}

/* ----------------------------------------------------------------
 * JSON request bodies
 * ---------------------------------------------------------------- */

/* The body as a JSON object; an empty body is {}; NULL if invalid. */
static Jsonb *
body_json(RestApiRequest *req)
{
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Datum		d;
	Jsonb	   *jb;

	if (req->body == NULL || req->body_len == 0)
		return DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum("{}")));
	if ((int) strlen(req->body) != req->body_len)
		return NULL;
	if (!DirectInputFunctionCallSafe(jsonb_in, req->body, InvalidOid, -1,
									 (Node *) &escontext, &d))
		return NULL;
	jb = DatumGetJsonbP(d);
	return JB_ROOT_IS_OBJECT(jb) ? jb : NULL;
}

static JsonbValue *
jv(Jsonb *jb, const char *key)
{
	JsonbValue	k;

	k.type = jbvString;
	k.val.string.val = (char *) key;
	k.val.string.len = strlen(key);
	return findJsonbValueFromContainer(&jb->root, JB_FOBJECT, &k);
}

/* string member; NULL if absent or null; *bad if another type */
static char *
jstr(Jsonb *jb, const char *key, bool *bad)
{
	JsonbValue *v = jv(jb, key);

	if (v == NULL || v->type == jbvNull)
		return NULL;
	if (v->type != jbvString)
	{
		*bad = true;
		return NULL;
	}
	return pnstrdup(v->val.string.val, v->val.string.len);
}

/* number (or numeric string) member; false if absent or null */
static bool
jnum(Jsonb *jb, const char *key, double *out, bool *bad)
{
	JsonbValue *v = jv(jb, key);
	char	   *end;

	if (v == NULL || v->type == jbvNull)
		return false;
	if (v->type == jbvNumeric)
	{
		*out = DatumGetFloat8(DirectFunctionCall1(numeric_float8,
												  NumericGetDatum(v->val.numeric)));
		return true;
	}
	if (v->type == jbvString)
	{
		char	   *s = pnstrdup(v->val.string.val, v->val.string.len);

		*out = strtod(s, &end);
		if (end != s && *end == '\0')
			return true;
	}
	*bad = true;
	return false;
}

/* boolean member (or "true"/"false"); def if absent */
static bool
jbool(Jsonb *jb, const char *key, bool def, bool *bad)
{
	JsonbValue *v = jv(jb, key);

	if (v == NULL || v->type == jbvNull)
		return def;
	if (v->type == jbvBool)
		return v->val.boolean;
	if (v->type == jbvString && v->val.string.len == 4 &&
		strncmp(v->val.string.val, "true", 4) == 0)
		return true;
	if (v->type == jbvString && v->val.string.len == 5 &&
		strncmp(v->val.string.val, "false", 5) == 0)
		return false;
	*bad = true;
	return def;
}

/* array-of-strings member as a List of char *; NIL if absent */
static List *
jstrlist(Jsonb *jb, const char *key, bool *bad)
{
	JsonbValue *v = jv(jb, key);
	List	   *l = NIL;
	JsonbIterator *it;
	JsonbValue	e;
	JsonbIteratorToken tok;

	if (v == NULL || v->type == jbvNull)
		return NIL;
	if (v->type != jbvBinary || !JsonContainerIsArray(v->val.binary.data))
	{
		*bad = true;
		return NIL;
	}
	it = JsonbIteratorInit(v->val.binary.data);
	while ((tok = JsonbIteratorNext(&it, &e, true)) != WJB_DONE)
	{
		if (tok != WJB_ELEM)
			continue;
		if (e.type != jbvString)
		{
			*bad = true;
			return NIL;
		}
		l = lappend(l, pnstrdup(e.val.string.val, e.val.string.len));
	}
	return l;
}

/* A List of strings as a JSON array (text) */
static char *
json_array_of(List *l)
{
	StringInfoData b;
	ListCell   *lc;

	initStringInfo(&b);
	appendStringInfoChar(&b, '[');
	foreach(lc, l)
	{
		if (lc != list_head(l))
			appendStringInfoChar(&b, ',');
		escape_json(&b, (char *) lfirst(lc));
	}
	appendStringInfoChar(&b, ']');
	return b.data;
}

/*
 * File size limits: a number of bytes, or a string with an optional unit
 * (B, KB, MB, GB, TB; 1024-based).  -1 if invalid.
 */
static int64
parse_size(Jsonb *jb, const char *key, bool *present)
{
	JsonbValue *v = jv(jb, key);
	double		n;
	char	   *s;
	char	   *end;

	*present = v != NULL;
	if (v == NULL || v->type == jbvNull)
		return 0;
	if (v->type == jbvNumeric)
	{
		n = DatumGetFloat8(DirectFunctionCall1(numeric_float8, NumericGetDatum(v->val.numeric)));
		return (n < 0 || n > PG_INT64_MAX / 2) ? -1 : (int64) n;
	}
	if (v->type != jbvString)
		return -1;
	s = pnstrdup(v->val.string.val, v->val.string.len);
	n = strtod(s, &end);
	if (end == s || n < 0)
		return -1;
	while (*end == ' ')
		end++;
	if (*end == '\0' || pg_strcasecmp(end, "B") == 0)
		;
	else if (pg_strcasecmp(end, "KB") == 0)
		n *= 1024.0;
	else if (pg_strcasecmp(end, "MB") == 0)
		n *= 1024.0 * 1024;
	else if (pg_strcasecmp(end, "GB") == 0)
		n *= 1024.0 * 1024 * 1024;
	else if (pg_strcasecmp(end, "TB") == 0)
		n *= 1024.0 * 1024 * 1024 * 1024;
	else
		return -1;
	return n > PG_INT64_MAX / 2 ? -1 : (int64) n;
}

/* ----------------------------------------------------------------
 * Byte store
 * ---------------------------------------------------------------- */

static bool
file_backend_configured(void)
{
	return restapi_storage_path != NULL && restapi_storage_path[0] != '\0';
}

static char *
blob_root(void)
{
	if (!file_backend_configured())
		ereport(ERROR,
				(errcode(ERRCODE_CONFIG_FILE_ERROR),
				 errmsg("storage is not configured: set pg_restapi.storage_path")));
	if (!is_absolute_path(restapi_storage_path))
		ereport(ERROR,
				(errcode(ERRCODE_CONFIG_FILE_ERROR),
				 errmsg("pg_restapi.storage_path must be an absolute path")));
	return psprintf("%s/%u", restapi_storage_path, MyDatabaseId);
}

static char *
blob_dir(const char *id)
{
	if (!valid_uuid(id))
		elog(ERROR, "invalid object id \"%s\"", id);
	return psprintf("%s/%.2s/%s", blob_root(), id, id);
}

static char *
blob_file(const char *id, const char *version)
{
	if (!valid_uuid(version))
		elog(ERROR, "invalid object version");
	return psprintf("%s/%s", blob_dir(id), version);
}

static void
make_dirs(const char *dir)
{
	char	   *d = pstrdup(dir);
	char	   *parent = pstrdup(dir);

	if (pg_mkdir_p(d, pg_dir_create_mode) != 0 && errno != EEXIST)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create directory \"%s\": %m", dir)));
	/* make the new directory entries durable */
	get_parent_directory(parent);
	fsync_fname(parent, true);
}

/* write all of data to fd, unlinking path and raising an error on failure */
static void
write_all(int fd, const char *path, const char *data, size_t len)
{
	while (len > 0)
	{
		ssize_t		n = write(fd, data, Min(len, (size_t) 1024 * 1024));

		if (n <= 0)
		{
			int			save = errno ? errno : ENOSPC;

			CloseTransientFile(fd);
			unlink(path);
			errno = save;
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not write file \"%s\": %m", path)));
		}
		data += n;
		len -= n;
	}
}

/* Store bytes for a new (id, version) in the file backend. */
static void
file_put(const char *id, const char *version, const char *data, size_t len)
{
	char	   *dir = blob_dir(id);
	char	   *final = blob_file(id, version);
	char	   *tmp = psprintf("%s/.tmp.%s", dir, version);
	int			fd;

	make_dirs(dir);
	fd = OpenTransientFile(tmp, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create file \"%s\": %m", tmp)));
	write_all(fd, tmp, data, len);
	if (pg_fsync(fd) != 0)
	{
		int			save = errno;

		CloseTransientFile(fd);
		unlink(tmp);
		errno = save;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not fsync file \"%s\": %m", tmp)));
	}
	CloseTransientFile(fd);
	if (durable_rename(tmp, final, LOG) != 0)
	{
		unlink(tmp);
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not store object data")));
	}
}

/* Remove the bytes of "id/version" (file backend), and the id directory if empty. */
static void
file_unlink(const char *idver)
{
	char		id[37];
	const char *ver = strchr(idver, '/');

	if (ver == NULL || ver - idver != 36 || !file_backend_configured())
		return;
	memcpy(id, idver, 36);
	id[36] = '\0';
	ver++;
	if (!valid_uuid(id) || !valid_uuid(ver))
		return;
	PG_TRY();
	{
		char	   *path = blob_file(id, ver);

		if (unlink(path) != 0 && errno != ENOENT)
			elog(LOG, "pg_restapi storage: could not remove \"%s\": %m", path);
		(void) rmdir(blob_dir(id));
	}
	PG_CATCH();
	{
		FlushErrorState();
	}
	PG_END_TRY();
}

static void
remember(StorageReq *sr, List **list, const char *id, const char *version)
{
	MemoryContext old = MemoryContextSwitchTo(sr->resp_cxt);

	*list = lappend(*list, psprintf("%s/%s", id, version));
	MemoryContextSwitchTo(old);
}

/* Store the bytes of a new version (configured backend). */
static void
blob_write(StorageReq *sr, const char *id, const char *version,
		   const char *data, size_t len)
{
	if (restapi_storage_backend == RESTAPI_STORAGE_BACKEND_FILE)
	{
		remember(sr, &sr->unlink_abort, id, version);
		file_put(id, version, data, len);
	}
	else
	{
		bool		was = sr->priv;
		bytea	   *b = palloc(len + VARHDRSZ);
		Oid			types[3] = {TEXTOID, TEXTOID, BYTEAOID};
		Datum		vals[3];

		SET_VARSIZE(b, len + VARHDRSZ);
		memcpy(VARDATA(b), data, len);
		vals[0] = CStringGetTextDatum(id);
		vals[1] = CStringGetTextDatum(version);
		vals[2] = PointerGetDatum(b);
		priv_on(sr);
		if (SPI_execute_with_args("INSERT INTO storage.object_blobs (object_id, version, data) "
								  "VALUES ($1::uuid, $2, $3)", 3, types, vals, NULL, false, 0) < 0)
			elog(ERROR, "could not store object data");
		if (!was)
			priv_off(sr);
		pfree(b);
	}
}

/* The bytes of an old version go away when the transaction commits. */
static void
blob_delete_later(StorageReq *sr, const char *id, const char *version)
{
	bool		was = sr->priv;

	if (id == NULL || version == NULL || !valid_uuid(id) || !valid_uuid(version))
		return;
	remember(sr, &sr->unlink_commit, id, version);
	priv_on(sr);
	SQL("DELETE FROM storage.object_blobs WHERE object_id = $1::uuid AND version = $2", id, version);
	if (!was)
		priv_off(sr);
}

/*
 * blob_delete_later() for (id, version) pairs collected from a result
 * (it runs SQL itself, so the result must be copied out first).
 */
static void
delete_versions_later(StorageReq *sr, List *pairs)
{
	for (int i = 0; i + 1 < list_length(pairs); i += 2)
		blob_delete_later(sr, list_nth(pairs, i), list_nth(pairs, i + 1));
}

typedef struct BlobHandle
{
	int			fd;				/* file backend, or -1 */
	char	   *id;
	char	   *version;
	int64		size;
} BlobHandle;

/* Find the bytes of (id, version): false if there are none. */
static bool
blob_open(StorageReq *sr, const char *id, const char *version, BlobHandle *h)
{
	bool		was = sr->priv;
	bool		found = false;

	h->fd = -1;
	h->id = pstrdup(id ? id : "");
	h->version = pstrdup(version ? version : "");
	h->size = 0;
	if (!valid_uuid(h->id) || !valid_uuid(h->version))
		return false;

	if (file_backend_configured())
	{
		char	   *path = blob_file(id, version);
		int			fd = OpenTransientFile(path, O_RDONLY | O_NOFOLLOW | PG_BINARY);
		struct stat st;

		if (fd >= 0)
		{
			if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
			{
				CloseTransientFile(fd);
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("could not stat \"%s\": %m", path)));
			}
			h->fd = fd;
			h->size = st.st_size;
			return true;
		}
		if (errno != ENOENT)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not open \"%s\": %m", path)));
	}
	priv_on(sr);
	if (SQL("SELECT pg_catalog.octet_length(data) FROM storage.object_blobs "
			"WHERE object_id = $1::uuid AND version = $2", id, version) == 1)
	{
		h->size = pg_strtoint64(V(0, 1));
		found = true;
	}
	if (!was)
		priv_off(sr);
	if (!found && restapi_storage_backend == RESTAPI_STORAGE_BACKEND_FILE)
		(void) blob_root();		/* report a missing configuration */
	return found;
}

/* Read len bytes at off into a buffer allocated in cxt. */
static char *
blob_read(StorageReq *sr, BlobHandle *h, int64 off, int64 len, MemoryContext cxt)
{
	char	   *buf = MemoryContextAllocHuge(cxt, len + 1);

	if (h->fd >= 0)
	{
		int64		done = 0;

		while (done < len)
		{
			ssize_t		n = pg_pread(h->fd, buf + done, Min(len - done, 1024 * 1024),
									 off + done);

			if (n <= 0)
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("could not read object data: %m")));
			done += n;
		}
	}
	else
	{
		bool		was = sr->priv;
		bool		isnull;
		Datum		d;
		bytea	   *b;

		priv_on(sr);
		if (SQL("SELECT pg_catalog.substr(data, $3::int + 1, $4::int) "
				"FROM storage.object_blobs WHERE object_id = $1::uuid AND version = $2",
				h->id, h->version, psprintf(INT64_FORMAT, off), psprintf(INT64_FORMAT, len)) != 1)
			elog(ERROR, "object data disappeared");
		d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
		b = DatumGetByteaPP(d);
		if (isnull || VARSIZE_ANY_EXHDR(b) != len)
			elog(ERROR, "object data has an unexpected size");
		memcpy(buf, VARDATA_ANY(b), len);
		if (!was)
			priv_off(sr);
	}
	buf[len] = '\0';
	return buf;
}

static void
blob_close(BlobHandle *h)
{
	if (h->fd >= 0)
		CloseTransientFile(h->fd);
	h->fd = -1;
}

/* Copy (id, version) to (new_id, new_version), in the source's backend. */
static bool
blob_copy(StorageReq *sr, const char *id, const char *version,
		  const char *new_id, const char *new_version)
{
	BlobHandle	h;

	if (!blob_open(sr, id, version, &h))
		return false;
	if (h.fd >= 0)
	{
		char	   *src = blob_file(id, version);
		char	   *dir = blob_dir(new_id);
		char	   *dst = blob_file(new_id, new_version);

		make_dirs(dir);
		remember(sr, &sr->unlink_abort, new_id, new_version);
		/* versions are immutable, so a hard link is a copy */
		if (link(src, dst) == 0)
		{
			fsync_fname(dir, true);
			blob_close(&h);
		}
		else
		{
			char	   *data = blob_read(sr, &h, 0, h.size, CurrentMemoryContext);

			blob_close(&h);
			file_put(new_id, new_version, data, h.size);
			pfree(data);
		}
	}
	else
	{
		bool		was = sr->priv;

		priv_on(sr);
		SQL("INSERT INTO storage.object_blobs (object_id, version, data) "
			"SELECT $3::uuid, $4, data FROM storage.object_blobs "
			"WHERE object_id = $1::uuid AND version = $2",
			id, version, new_id, new_version);
		if (!was)
			priv_off(sr);
	}
	return true;
}

/* ----------------------------------------------------------------
 * Garbage collection of unreferenced files
 * ---------------------------------------------------------------- */

/*
 * Remove files under <storage_path>/<db oid> (and rows of
 * storage.object_blobs) that no storage.objects row references and that
 * are older than min_age seconds (so uploads in progress are left alone).  Needs SPI and a transaction; runs its queries
 * as the current role, which must be able to read storage.objects (the
 * caller makes sure it is a superuser).  Returns the number of files
 * removed.
 */
static int64
storage_gc_files(int64 min_age)
{
	char	   *root;
	DIR		   *d1;
	struct dirent *e1;
	time_t		now = time(NULL);
	int64		removed = 0;

	/* database backend: blobs whose version no row references */
	removed += SQL("DELETE FROM storage.object_blobs b WHERE b.created_at < pg_catalog.now() - "
				   "pg_catalog.make_interval(secs => $1::double precision) "
				   "AND NOT EXISTS (SELECT 1 FROM storage.objects o "
				   "WHERE o.id = b.object_id AND o.version = b.version)",
				   psprintf(INT64_FORMAT, min_age));
	if (!file_backend_configured())
		return removed;
	root = blob_root();
	d1 = AllocateDir(root);
	if (d1 == NULL)
		return removed;			/* nothing stored yet */
	while ((e1 = ReadDirExtended(d1, root, LOG)) != NULL)
	{
		char	   *p1 = psprintf("%s/%s", root, e1->d_name);
		DIR		   *d2;
		struct dirent *e2;

		if (strlen(e1->d_name) != 2 || e1->d_name[0] == '.')
			continue;
		d2 = AllocateDir(p1);
		while (d2 && (e2 = ReadDirExtended(d2, p1, LOG)) != NULL)
		{
			char	   *p2 = psprintf("%s/%s", p1, e2->d_name);
			DIR		   *d3;
			struct dirent *e3;

			if (!valid_uuid(e2->d_name))
				continue;
			d3 = AllocateDir(p2);
			while (d3 && (e3 = ReadDirExtended(d3, p2, LOG)) != NULL)
			{
				char	   *p3 = psprintf("%s/%s", p2, e3->d_name);
				struct stat st;
				bool		orphan;

				if (strcmp(e3->d_name, ".") == 0 || strcmp(e3->d_name, "..") == 0)
					continue;
				if (lstat(p3, &st) != 0 || !S_ISREG(st.st_mode) ||
					now - st.st_mtime < min_age)
					continue;
				if (strncmp(e3->d_name, ".tmp.", 5) == 0)
					orphan = true;	/* an upload that never finished */
				else if (valid_uuid(e3->d_name))
					orphan = SQL("SELECT 1 FROM storage.objects WHERE id = $1::uuid AND version = $2",
								 e2->d_name, e3->d_name) == 0;
				else
					continue;
				if (orphan && unlink(p3) == 0)
					removed++;
			}
			if (d3)
				FreeDir(d3);
			(void) rmdir(p2);	/* fails unless empty */
		}
		if (d2)
			FreeDir(d2);
	}
	FreeDir(d1);

	/* chunk files of resumable uploads that no longer exist */
	{
		char	   *ud = psprintf("%s/uploads", root);
		DIR		   *d = AllocateDir(ud);
		struct dirent *e;

		while (d && (e = ReadDirExtended(d, ud, LOG)) != NULL)
		{
			char	   *p = psprintf("%s/%s", ud, e->d_name);
			struct stat st;

			if (!valid_uuid(e->d_name) || lstat(p, &st) != 0 || !S_ISREG(st.st_mode) ||
				now - st.st_mtime < min_age)
				continue;
			if (SQL("SELECT 1 FROM storage.resumable_uploads WHERE id = $1::uuid", e->d_name) == 0 &&
				unlink(p) == 0)
				removed++;
		}
		if (d)
			FreeDir(d);
	}
	return removed;
}

/* storage.gc(min_age interval) RETURNS bigint (pg_storage) */
Datum
pg_restapi_storage_gc(PG_FUNCTION_ARGS)
{
	Interval   *iv = PG_GETARG_INTERVAL_P(0);
	int64		secs;
	int64		removed;

	if (!superuser())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser to run storage.gc()")));
	secs = iv->time / USECS_PER_SEC + (int64) iv->day * SECS_PER_DAY +
		(int64) iv->month * DAYS_PER_MONTH * SECS_PER_DAY;
	SPI_connect();
	removed = storage_gc_files(Max(secs, 0));
	SPI_finish();
	PG_RETURN_INT64(removed);
}

/* ----------------------------------------------------------------
 * Signed tokens
 *
 * HS256 JWTs signed with a key derived from pg_restapi.jwt_secret, so a
 * storage token is never a valid login token and vice versa.  Claims:
 * url ("bucket/name"), typ ("storage-url" or "storage-upload"), iat, exp,
 * and for uploads owner and upsert.
 * ---------------------------------------------------------------- */

static char *
storage_signing_key(void)
{
	if (restapi_jwt_secret == NULL || strlen(restapi_jwt_secret) < 32)
		return NULL;
	return psprintf("pg_restapi storage signing key:%s", restapi_jwt_secret);
}

static int64
now_unix(void)
{
	return (int64) (GetCurrentTimestamp() / USECS_PER_SEC +
					(POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE) * SECS_PER_DAY);
}

static char *
make_token(const char *typ, const char *bucket, const char *name, int64 expires_in,
		   const char *owner, bool upsert)
{
	StringInfoData p;
	int64		now = now_unix();
	char	   *url = psprintf("%s/%s", bucket, name);

	initStringInfo(&p);
	appendStringInfoString(&p, "{\"url\":");
	escape_json(&p, url);
	appendStringInfoString(&p, ",\"typ\":");
	escape_json(&p, typ);
	appendStringInfo(&p, ",\"iat\":" INT64_FORMAT ",\"exp\":" INT64_FORMAT, now, now + expires_in);
	if (owner)
	{
		appendStringInfoString(&p, ",\"owner\":");
		escape_json(&p, owner);
		appendStringInfo(&p, ",\"upsert\":%s", upsert ? "true" : "false");
	}
	appendStringInfoChar(&p, '}');
	return restapi_jwt_sign(p.data, storage_signing_key());
}

/*
 * Check a token for (typ, bucket, name).  NULL if valid (claims in
 * *claims), else the error response.
 */
static RestApiResponse *
check_token(StorageReq *sr, const char *token, const char *typ,
			const char *bucket, const char *name, Jsonb **claims)
{
	char	   *key = storage_signing_key();
	char	   *payload;
	const char *err;
	Jsonb	   *jb;
	bool		bad = false;
	char	   *url;
	char	   *t;
	double		exp;
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Datum		d;

	if (key == NULL)
		return sr_error(sr, 500, "InternalError",
						"signed URLs need pg_restapi.jwt_secret (at least 32 characters)");
	if (token == NULL || token[0] == '\0')
		return sr_error(sr, 400, "InvalidSignature", "Missing token");
	if (!restapi_jwt_decode(token, key, &payload, &err))
		return sr_error(sr, 400, "InvalidSignature", "Invalid signature");
	if (!DirectInputFunctionCallSafe(jsonb_in, payload, InvalidOid, -1,
									 (Node *) &escontext, &d))
		return sr_error(sr, 400, "InvalidSignature", "Invalid signature");
	jb = DatumGetJsonbP(d);
	url = jstr(jb, "url", &bad);
	t = jstr(jb, "typ", &bad);
	if (bad || url == NULL || t == NULL || strcmp(t, typ) != 0 ||
		!jnum(jb, "exp", &exp, &bad))
		return sr_error(sr, 400, "InvalidSignature", "Invalid signature");
	if ((double) now_unix() > exp)
		return sr_error(sr, 400, "InvalidJWT", "jwt expired");
	if (strcmp(url, psprintf("%s/%s", bucket, name)) != 0)
		return sr_error(sr, 400, "InvalidSignature", "The signature does not match this object");
	*claims = jb;
	return NULL;
}

/* ----------------------------------------------------------------
 * Bucket settings (looked up as the worker's role, like Supabase)
 * ---------------------------------------------------------------- */

typedef struct BucketCfg
{
	bool		is_public;
	int64		size_limit;		/* bytes; 0 = none */
	List	   *mime_types;		/* allowed patterns, lower case; NIL = any */
} BucketCfg;

static bool
bucket_cfg(StorageReq *sr, const char *bucket, BucketCfg *cfg)
{
	bool		was = sr->priv;
	bool		found = false;

	memset(cfg, 0, sizeof(*cfg));
	priv_on(sr);
	if (SQL("SELECT b.public, b.file_size_limit, "
			"pg_catalog.array_to_string(b.allowed_mime_types, E'\\n') "
			"FROM storage.buckets b WHERE b.id = $1", bucket) == 1)
	{
		char	   *lim = V(0, 2);
		char	   *types = V(0, 3);

		found = true;
		cfg->is_public = strcmp(V(0, 1), "t") == 0;
		cfg->size_limit = lim ? pg_strtoint64(lim) : 0;
		if (types && types[0])
		{
			char	   *tok;
			char	   *save;

			for (tok = strtok_r(types, "\n", &save); tok; tok = strtok_r(NULL, "\n", &save))
			{
				for (char *c = tok; *c; c++)
					*c = pg_tolower((unsigned char) *c);
				cfg->mime_types = lappend(cfg->mime_types, tok);
			}
		}
	}
	if (!was)
		priv_off(sr);
	return found;
}

static bool
mime_allowed(BucketCfg *cfg, const char *base)
{
	ListCell   *lc;

	if (cfg->mime_types == NIL)
		return true;
	foreach(lc, cfg->mime_types)
	{
		const char *pat = lfirst(lc);
		int			pl = strlen(pat);

		if (strcmp(pat, base) == 0 || strcmp(pat, "*") == 0 || strcmp(pat, "*/*") == 0)
			return true;
		if (pl >= 2 && strcmp(pat + pl - 2, "/*") == 0 &&
			strncmp(pat, base, pl - 1) == 0)
			return true;
	}
	return false;
}

/* ----------------------------------------------------------------
 * Upload bodies: raw or multipart/form-data
 * ---------------------------------------------------------------- */

typedef struct UploadBody
{
	const char *data;
	size_t		len;
	char	   *mimetype;
	char	   *cache_control;
	char	   *user_metadata;	/* JSON object text, or NULL */
	char	   *content_encoding;
} UploadBody;

static char *
cache_control_value(const char *v)
{
	bool		digits = v[0] != '\0';

	for (const char *c = v; *c; c++)
		if (!isdigit((unsigned char) *c))
			digits = false;
	return digits ? psprintf("max-age=%s", v) : pstrdup(v);
}

static bool
valid_json_object(const char *s)
{
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Datum		d;

	return DirectInputFunctionCallSafe(jsonb_in, (char *) s, InvalidOid, -1,
									   (Node *) &escontext, &d) &&
		JB_ROOT_IS_OBJECT(DatumGetJsonbP(d));
}

/* NULL if ok, else the error response */
static RestApiResponse *
parse_upload(StorageReq *sr, UploadBody *u)
{
	RestApiRequest *req = sr->req;
	char	   *ct = http_header_value(req, "Content-Type");
	char		boundary[MULTIPART_MAX_BOUNDARY + 1];

	memset(u, 0, sizeof(*u));
	if (ct && multipart_boundary(ct, strlen(ct), boundary, sizeof(boundary)) == 0)
	{
		MultipartIter it;
		MultipartPart p;
		int			r;
		bool		have_file = false;

		multipart_init(&it, req->body ? req->body : "", req->body_len, boundary);
		while ((r = multipart_next(&it, &p)) == 1)
		{
			char	   *name = p.name ? pnstrdup(p.name, p.name_len) : pstrdup("");

			if (p.filename != NULL)
			{
				if (have_file)
					continue;	/* the first file wins */
				have_file = true;
				u->data = p.data;
				u->len = p.data_len;
				u->mimetype = p.content_type ? pnstrdup(p.content_type, p.content_type_len) : NULL;
			}
			else if (memchr(p.data, '\0', p.data_len) != NULL)
				return ERR_BAD(sr, "form fields must be text");
			else if (strcmp(name, "cacheControl") == 0)
				u->cache_control = cache_control_value(pnstrdup(p.data, p.data_len));
			else if (strcmp(name, "metadata") == 0)
				u->user_metadata = pnstrdup(p.data, p.data_len);
			else if (strcmp(name, "contentEncoding") == 0)
				u->content_encoding = pnstrdup(p.data, p.data_len);
			else if (strcmp(name, "contentType") == 0 && u->mimetype == NULL)
				u->mimetype = pnstrdup(p.data, p.data_len);
		}
		if (r < 0)
			return ERR_BAD(sr, "malformed multipart/form-data body");
		if (!have_file)
			return ERR_BAD(sr, "no file in the form data");
	}
	else
	{
		char	   *meta = http_header_value(req, "x-metadata");

		u->data = req->body ? req->body : "";
		u->len = req->body_len;
		u->mimetype = ct;
		u->cache_control = http_header_value(req, "Cache-Control");
		u->content_encoding = req->content_encoding[0] ? pstrdup(req->content_encoding) : NULL;
		if (meta)
		{
			int			n = pg_b64_dec_len(strlen(meta));
			char	   *dec = palloc(n + 1);

			n = pg_b64_decode(meta, strlen(meta), (uint8 *) dec, n);
			if (n < 0 || memchr(dec, '\0', n))
				return ERR_BAD(sr, "invalid x-metadata header (base64 JSON object expected)");
			dec[n] = '\0';
			u->user_metadata = dec;
		}
	}
	if (u->mimetype == NULL || u->mimetype[0] == '\0')
		u->mimetype = pstrdup("application/octet-stream");
	if (mime_base(u->mimetype) == NULL)
		return ERR_BAD(sr, "invalid content type");
	if (u->cache_control == NULL || u->cache_control[0] == '\0')
		u->cache_control = pstrdup("no-cache");
	if (!safe_header_value(u->cache_control, 255))
		return ERR_BAD(sr, "invalid cache control value");
	if (u->content_encoding)
	{
		for (char *c = u->content_encoding; *c; c++)
			if (!token_char((unsigned char) *c))
				return ERR_BAD(sr, "invalid content encoding");
		if (u->content_encoding[0] == '\0' || strlen(u->content_encoding) > 64)
			return ERR_BAD(sr, "invalid content encoding");
	}
	if (u->user_metadata && !valid_json_object(u->user_metadata))
		return ERR_BAD(sr, "metadata must be a JSON object");
	return NULL;
}

/* Size and type checks against the global and bucket limits */
static RestApiResponse *
check_limits(StorageReq *sr, BucketCfg *cfg, int64 size, const char *mimetype)
{
	int64		limit = STORAGE_MAX_FILE_BYTES();

	if (cfg->size_limit > 0 && cfg->size_limit < limit)
		limit = cfg->size_limit;
	if (size > limit)
		return sr_error(sr, 413, "EntityTooLarge", "The object exceeded the maximum allowed size");
	if (!mime_allowed(cfg, mime_base(mimetype)))
		return sr_error(sr, 415, "InvalidMimeType",
						psprintf("mime type %s is not supported", mime_base(mimetype)));
	return NULL;
}

#define METADATA_SQL(etag, size, mime, cc, enc) \
	"pg_catalog.jsonb_build_object('eTag', $" etag ", 'size', $" size "::bigint, " \
	"'mimetype', $" mime ", 'cacheControl', $" cc ", " \
	"'lastModified', pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'), " \
	"'contentLength', $" size "::bigint, 'httpStatusCode', 200) || " \
	"CASE WHEN $" enc " IS NULL THEN '{}'::jsonb ELSE pg_catalog.jsonb_build_object('contentEncoding', $" enc ") END"

/* ----------------------------------------------------------------
 * Creating and replacing objects
 * ---------------------------------------------------------------- */

typedef enum StoreMode
{
	STORE_INSERT,				/* POST: must not exist */
	STORE_UPSERT,				/* POST with x-upsert: true */
	STORE_UPDATE				/* PUT: must exist */
} StoreMode;

/*
 * Write the bytes and the row for bucket/name.  Runs as the current role
 * (the request's, or the worker's for signed uploads).  owner is the sub
 * to record.  On success *id_out is the object id.
 */
static RestApiResponse *
store_object(StorageReq *sr, const char *bucket, const char *name, StoreMode mode,
			 const char *owner, const char *data, size_t len, const char *mimetype,
			 const char *cache_control, const char *user_metadata,
			 const char *content_encoding, const char **id_out)
{
	char	   *old_id = NULL;
	char	   *old_version = NULL;
	char	   *id;
	char	   *version = new_uuid();
	char	   *etag = psprintf("\"%s\"", md5_hex(data, len));
	char	   *size = psprintf("%zu", len);

	if (mode != STORE_INSERT)
	{
		/* lock the row; RLS hides rows the role may not see or update */
		if (SQL("SELECT o.id::text, o.version FROM storage.objects o "
				"WHERE o.bucket_id = $1 AND o.name = $2 FOR UPDATE", bucket, name) == 1)
		{
			old_id = V(0, 1);
			old_version = V(0, 2);
		}
		else if (mode == STORE_UPDATE)
			return ERR_NO_OBJECT(sr);
	}
	id = old_id ? old_id : new_uuid();
	blob_write(sr, id, version, data, len);

	if (old_id)
	{
		if (SQL("UPDATE storage.objects SET version = $2, "
				"metadata = " METADATA_SQL("3", "4", "5", "6", "7") ", "
				"user_metadata = $8::jsonb, (owner, owner_id) = (" OWNER_SQL("9") "), "
				"updated_at = pg_catalog.now(), last_accessed_at = pg_catalog.now() "
				"WHERE id = $1::uuid",
				id, version, etag, size, mimetype, cache_control, content_encoding,
				user_metadata, owner) != 1)
			return sr_error(sr, 403, "AccessDenied", "new row violates row-level security policy");
		blob_delete_later(sr, old_id, old_version);
	}
	else
	{
		/* no RETURNING: an upload needs only an INSERT policy */
		sr->fk_status = 404;
		sr->fk_code = "NoSuchBucket";
		sr->fk_message = "Bucket not found";
		SQL("INSERT INTO storage.objects (id, bucket_id, name, owner, owner_id, metadata, "
			"user_metadata, version) VALUES ($1::uuid, $2, $3, " OWNER_SQL("4") ", "
			METADATA_SQL("5", "6", "7", "8", "9") ", $10::jsonb, $11)",
			id, bucket, name, owner, etag, size, mimetype, cache_control,
			content_encoding, user_metadata, version);
		sr->fk_status = 0;
	}
	*id_out = id;
	return NULL;
}

static RestApiResponse *
key_response(StorageReq *sr, const char *id, const char *bucket, const char *name)
{
	StringInfoData b;

	initStringInfo(&b);
	appendStringInfoString(&b, "{\"Id\": ");
	escape_json(&b, id);
	appendStringInfoString(&b, ", \"Key\": ");
	escape_json(&b, psprintf("%s/%s", bucket, name));
	appendStringInfoChar(&b, '}');
	return sr_json(sr, 200, b.data);
}

static bool
header_true(RestApiRequest *req, const char *name)
{
	char	   *v = http_header_value(req, name);

	return v && pg_strcasecmp(v, "true") == 0;
}

/* POST (create) / PUT (update) /object/{bucket}/{name}; signed uploads */
static RestApiResponse *
upload(StorageReq *sr, const char *bucket, const char *name, StoreMode mode,
	   const char *owner)
{
	BucketCfg	cfg;
	UploadBody	u;
	RestApiResponse *r;
	const char *id;

	if (!bucket_cfg(sr, bucket, &cfg))
		return ERR_NO_BUCKET(sr);
	if ((r = parse_upload(sr, &u)) != NULL)
		return r;
	if ((r = check_limits(sr, &cfg, u.len, u.mimetype)) != NULL)
		return r;
	r = store_object(sr, bucket, name, mode, owner, u.data, u.len, u.mimetype,
					 u.cache_control, u.user_metadata, u.content_encoding, &id);
	if (r != NULL)
		return r;
	return key_response(sr, id, bucket, name);
}

/* ----------------------------------------------------------------
 * Downloads
 * ---------------------------------------------------------------- */

typedef struct ObjRow
{
	char	   *id;
	char	   *version;
	char	   *mimetype;
	char	   *cache_control;
	char	   *etag;
	char	   *content_encoding;
	char	   *last_modified;	/* HTTP-date */
} ObjRow;

#define OBJROW_SQL \
	"SELECT o.id::text, o.version, o.metadata->>'mimetype', o.metadata->>'cacheControl', " \
	"o.metadata->>'eTag', o.metadata->>'contentEncoding', " \
	"pg_catalog.to_char(o.updated_at AT TIME ZONE 'UTC', 'Dy, DD Mon YYYY HH24:MI:SS \"GMT\"') " \
	"FROM storage.objects o WHERE o.bucket_id = $1 AND o.name = $2"

static bool
fetch_objrow(const char *sql, const char *bucket, const char *name, ObjRow *o)
{
	if (SQL(sql, bucket, name) != 1)
		return false;
	o->id = V(0, 1);
	o->version = V(0, 2);
	o->mimetype = V(0, 3);
	o->cache_control = V(0, 4);
	o->etag = V(0, 5);
	o->content_encoding = V(0, 6);
	o->last_modified = V(0, 7);
	return true;
}

/* Content-Disposition filename parameters (ASCII fallback + RFC 8187) */
static void
append_disposition(StringInfo h, const char *kind, const char *filename)
{
	appendStringInfo(h, "Content-Disposition: %s; filename=\"", kind);
	for (const char *c = filename; *c; c++)
	{
		unsigned char ch = (unsigned char) *c;

		appendStringInfoChar(h, (isalnum(ch) || (ch && strchr(" ._-()+,", ch))) ? ch : '_');
	}
	appendStringInfoString(h, "\"; filename*=UTF-8''");
	pct_encode(h, filename, false);
	appendStringInfoString(h, "\r\n");
}

/* Parse a single "bytes=" range; false to ignore the header. */
static bool
parse_range(const char *v, int64 size, int64 *start, int64 *end, bool *unsatisfiable)
{
	char	   *p;
	int64		a = -1,
				b = -1;

	*unsatisfiable = false;
	if (v == NULL || strncmp(v, "bytes=", 6) != 0 || strchr(v, ',') != NULL)
		return false;
	v += 6;
	while (*v == ' ')
		v++;
	if (*v == '-')
	{
		/* suffix: the last n bytes */
		errno = 0;
		b = strtoi64(v + 1, &p, 10);
		if (errno || p == v + 1 || *p != '\0' || b < 0)
			return false;
		if (b == 0 || size == 0)
		{
			*unsatisfiable = true;
			return true;
		}
		*start = size > b ? size - b : 0;
		*end = size - 1;
		return true;
	}
	errno = 0;
	a = strtoi64(v, &p, 10);
	if (errno || p == v || *p != '-' || a < 0)
		return false;
	v = p + 1;
	if (*v != '\0')
	{
		b = strtoi64(v, &p, 10);
		if (errno || p == v || *p != '\0' || b < a)
			return false;
	}
	if (a >= size)
	{
		*unsatisfiable = true;
		return true;
	}
	*start = a;
	*end = (b < 0 || b >= size) ? size - 1 : b;
	return true;
}

/* Serve the bytes of a found object (GET or HEAD), honouring Range */
static RestApiResponse *
serve_object(StorageReq *sr, ObjRow *o, const char *bucket, const char *name)
{
	RestApiRequest *req = sr->req;
	bool		head = strcmp(req->method, "HEAD") == 0;
	BlobHandle	h;
	StringInfoData hd;
	char	   *ctype;
	char	   *download = query_param(req, "download");
	char	   *inm = http_header_value(req, "If-None-Match");
	int64		start = 0,
				end;
	bool		partial = false;
	bool		unsat = false;
	int			status = 200;
	RestApiResponse *r;

	if (!blob_open(sr, o->id, o->version, &h))
		return sr_error(sr, 404, "NoSuchKey", "Object data not found");

	initStringInfo(&hd);
	ctype = (o->mimetype && mime_base(o->mimetype)) ? o->mimetype : "application/octet-stream";
	if (o->cache_control && safe_header_value(o->cache_control, 255))
		appendStringInfo(&hd, "Cache-Control: %s\r\n", o->cache_control);
	if (o->etag && safe_header_value(o->etag, 100))
		appendStringInfo(&hd, "ETag: %s\r\n", o->etag);
	if (o->last_modified)
		appendStringInfo(&hd, "Last-Modified: %s\r\n", o->last_modified);
	if (o->content_encoding && safe_header_value(o->content_encoding, 64) &&
		strchr(o->content_encoding, ' ') == NULL)
		appendStringInfo(&hd, "Content-Encoding: %s\r\n", o->content_encoding);
	appendStringInfoString(&hd, "Accept-Ranges: bytes\r\n"
						   "Content-Security-Policy: default-src 'none'; sandbox\r\n");
	{
		const char *base = strrchr(name, '/') ? strrchr(name, '/') + 1 : name;

		if (download)
			append_disposition(&hd, "attachment", download[0] ? download : base);
		else
			append_disposition(&hd, "inline", base);
	}
	(void) bucket;

	/* conditional GET */
	if (inm && o->etag && (strcmp(inm, o->etag) == 0 || strcmp(inm, "*") == 0))
	{
		blob_close(&h);
		return sr_resp(sr, 304, NULL, 0, ctype, hd.data);
	}

	end = h.size - 1;
	if (!head && parse_range(http_header_value(req, "Range"), h.size, &start, &end, &unsat))
	{
		if (unsat)
		{
			blob_close(&h);
			appendStringInfo(&hd, "Content-Range: bytes */" INT64_FORMAT "\r\n", h.size);
			r = sr_error(sr, 416, "InvalidRange", "The requested range is not satisfiable");
			r->extra_headers = MemoryContextStrdup(sr->resp_cxt,
												   psprintf("%s%s", r->extra_headers, hd.data));
			return r;
		}
		partial = true;
		status = 206;
		appendStringInfo(&hd, "Content-Range: bytes " INT64_FORMAT "-" INT64_FORMAT "/" INT64_FORMAT "\r\n",
						 start, end, h.size);
	}

	if ((partial ? end - start + 1 : h.size) > (int64) MaxAllocSize - 64 * 1024)
	{
		blob_close(&h);
		return sr_error(sr, 500, "InternalError",
						"object too large for one response: request it in parts with Range");
	}
	r = sr_resp(sr, status, NULL, 0, ctype, hd.data);
	if (head)
		r->body_len = (int) h.size;	/* Content-Length without a body */
	else if (h.size > 0)
	{
		int64		n = partial ? end - start + 1 : h.size;

		r->body = blob_read(sr, &h, start, n, sr->resp_cxt);
		r->body_len = (int) n;
	}
	blob_close(&h);
	return r;
}

static bool
has_transform_params(RestApiRequest *req)
{
	static const char *const params[] = {"width", "height", "resize", "format", "quality", NULL};

	for (int i = 0; params[i]; i++)
		if (query_param(req, params[i]) != NULL)
			return true;
	return false;
}

#define ERR_TRANSFORM(sr) \
	sr_error(sr, 501, "NotSupported", \
			 "Image transformations are not supported by this server (no image codecs)")

/* ----------------------------------------------------------------
 * Object endpoints
 * ---------------------------------------------------------------- */

#define OBJECT_JSON \
	"pg_catalog.json_build_object('name', o.name, 'id', o.id, 'bucket_id', o.bucket_id, " \
	"'owner', COALESCE(o.owner_id, o.owner::text), 'owner_id', o.owner_id, 'version', o.version, " \
	"'created_at', o.created_at, 'updated_at', o.updated_at, " \
	"'last_accessed_at', o.last_accessed_at, 'metadata', o.metadata, 'user_metadata', o.user_metadata)"

/* GET /object/info/[authenticated/|public/]{bucket}/{name} */
static RestApiResponse *
object_info(StorageReq *sr, const char *bucket, const char *name, bool public_route)
{
	const char *sql =
		"SELECT pg_catalog.json_build_object('id', o.id, 'version', o.version, 'name', o.name, "
		"'bucket_id', o.bucket_id, 'owner', COALESCE(o.owner_id, o.owner::text), "
		"'created_at', o.created_at, 'updated_at', o.updated_at, "
		"'last_accessed_at', o.last_accessed_at, 'size', o.metadata->'size', "
		"'content_type', o.metadata->>'mimetype', 'cache_control', o.metadata->>'cacheControl', "
		"'content_encoding', o.metadata->>'contentEncoding', 'etag', o.metadata->>'eTag', "
		"'last_modified', o.metadata->>'lastModified', 'metadata', o.user_metadata)::text "
		"FROM storage.objects o WHERE o.bucket_id = $1 AND o.name = $2";

	if (public_route)
	{
		priv_on(sr);
		sql = psprintf("%s AND EXISTS (SELECT 1 FROM storage.buckets b "
					   "WHERE b.id = o.bucket_id AND b.public)", sql);
	}
	if (SQL(sql, bucket, name) != 1)
		return ERR_NO_OBJECT(sr);
	return sr_json(sr, 200, V(0, 1));
}

/* POST /object/list/{bucket} */
static RestApiResponse *
object_list(StorageReq *sr, const char *bucket)
{
	Jsonb	   *jb = body_json(sr->req);
	bool		bad = false;
	char	   *prefix;
	char	   *search;
	double		limit = 100,
				offset = 0;
	char	   *col = "name";
	char	   *order = "asc";
	JsonbValue *sort;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	prefix = jstr(jb, "prefix", &bad);
	search = jstr(jb, "search", &bad);
	(void) jnum(jb, "limit", &limit, &bad);
	(void) jnum(jb, "offset", &offset, &bad);
	sort = jv(jb, "sortBy");
	if (sort && sort->type == jbvBinary && JsonContainerIsObject(sort->val.binary.data))
	{
		JsonbValue	k;
		JsonbValue *c;

		k.type = jbvString;
		k.val.string.val = "column";
		k.val.string.len = 6;
		c = findJsonbValueFromContainer(sort->val.binary.data, JB_FOBJECT, &k);
		if (c && c->type == jbvString)
			col = pnstrdup(c->val.string.val, c->val.string.len);
		k.val.string.val = "order";
		k.val.string.len = 5;
		c = findJsonbValueFromContainer(sort->val.binary.data, JB_FOBJECT, &k);
		if (c && c->type == jbvString)
			order = pnstrdup(c->val.string.val, c->val.string.len);
	}
	if (bad || limit < 1 || limit > 10000 || offset < 0 || offset > PG_INT32_MAX)
		return ERR_BAD(sr, "invalid list options");
	if (strcmp(col, "name") != 0 && strcmp(col, "updated_at") != 0 &&
		strcmp(col, "created_at") != 0 && strcmp(col, "last_accessed_at") != 0)
		return ERR_BAD(sr, "sortBy.column must be name, updated_at, created_at or last_accessed_at");
	if (pg_strcasecmp(order, "asc") != 0 && pg_strcasecmp(order, "desc") != 0)
		return ERR_BAD(sr, "sortBy.order must be asc or desc");

	SQL("SELECT COALESCE(pg_catalog.json_agg(pg_catalog.json_build_object("
		"'name', l.name, 'id', l.id, 'updated_at', l.updated_at, 'created_at', l.created_at, "
		"'last_accessed_at', l.last_accessed_at, 'metadata', l.metadata) ORDER BY l.ord), '[]')::text "
		"FROM storage.list_objects($1, COALESCE($2, ''), COALESCE($3, ''), $4::int, $5::int, $6, "
		"pg_catalog.lower($7)) WITH ORDINALITY "
		"AS l(name, id, updated_at, created_at, last_accessed_at, metadata, ord)",
		bucket, prefix, search, psprintf("%d", (int) limit), psprintf("%d", (int) offset),
		col, order);
	return sr_json(sr, 200, V(0, 1));
}

/* POST /object/list-v2/{bucket} */
static RestApiResponse *
object_list_v2(StorageReq *sr, const char *bucket)
{
	Jsonb	   *jb = body_json(sr->req);
	bool		bad = false;
	char	   *prefix;
	char	   *cursor;
	double		limit = 1000;
	bool		delim;
	char	   *col = "name";
	char	   *order = "asc";
	JsonbValue *sort;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	prefix = jstr(jb, "prefix", &bad);
	cursor = jstr(jb, "cursor", &bad);
	(void) jnum(jb, "limit", &limit, &bad);
	delim = jbool(jb, "with_delimiter", false, &bad);
	sort = jv(jb, "sortBy");
	if (sort && sort->type == jbvBinary && JsonContainerIsObject(sort->val.binary.data))
	{
		JsonbValue	k;
		JsonbValue *c;

		k.type = jbvString;
		k.val.string.val = "column";
		k.val.string.len = 6;
		c = findJsonbValueFromContainer(sort->val.binary.data, JB_FOBJECT, &k);
		if (c && c->type == jbvString)
			col = pnstrdup(c->val.string.val, c->val.string.len);
		k.val.string.val = "order";
		k.val.string.len = 5;
		c = findJsonbValueFromContainer(sort->val.binary.data, JB_FOBJECT, &k);
		if (c && c->type == jbvString)
			order = pnstrdup(c->val.string.val, c->val.string.len);
	}
	if (bad || limit < 1 || limit > 10000)
		return ERR_BAD(sr, "invalid list options");
	if (cursor && cursor[0])
	{
		for (char *c = cursor; *c; c++)
			if (!isdigit((unsigned char) *c) || c - cursor > 9)
				return ERR_BAD(sr, "invalid cursor");
	}
	if (strcmp(col, "name") != 0 && strcmp(col, "updated_at") != 0 && strcmp(col, "created_at") != 0)
		return ERR_BAD(sr, "sortBy.column must be name, updated_at or created_at");
	if (pg_strcasecmp(order, "asc") != 0 && pg_strcasecmp(order, "desc") != 0)
		return ERR_BAD(sr, "sortBy.order must be asc or desc");
	SQL("SELECT storage.list_objects_v2($1, COALESCE($2, ''), COALESCE(NULLIF($3, ''), '0')::int, "
		"$4::int, $5::boolean, $6, pg_catalog.lower($7))::text",
		bucket, prefix, cursor, psprintf("%d", (int) limit), delim ? "true" : "false", col, order);
	return sr_json(sr, 200, V(0, 1));
}

/* DELETE /object/{bucket} {"prefixes": [...]} */
static RestApiResponse *
object_remove(StorageReq *sr, const char *bucket)
{
	Jsonb	   *jb = body_json(sr->req);
	bool		bad = false;
	List	   *names;
	ListCell   *lc;
	uint64		n;
	StringInfoData out;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	names = jstrlist(jb, "prefixes", &bad);
	if (bad || names == NIL)
		return ERR_BAD(sr, "prefixes must be a non-empty array of object names");
	if (list_length(names) > 1000)
		return ERR_BAD(sr, "at most 1000 objects can be removed at once");
	foreach(lc, names)
		if (!valid_object_name((char *) lfirst(lc)))
			return sr_error(sr, 400, "InvalidKey", psprintf("Invalid key: %s", (char *) lfirst(lc)));

	n = SQL("WITH d AS (DELETE FROM storage.objects o WHERE o.bucket_id = $1 "
			"AND o.name = ANY (ARRAY(SELECT pg_catalog.jsonb_array_elements_text($2::jsonb))) "
			"RETURNING o.*) "
			"SELECT o.id::text, o.version, " OBJECT_JSON "::text FROM d o",
			bucket, json_array_of(names));
	initStringInfo(&out);
	appendStringInfoChar(&out, '[');
	names = NIL;
	for (uint64 i = 0; i < n; i++)
	{
		if (i > 0)
			appendStringInfoChar(&out, ',');
		appendStringInfoString(&out, V(i, 3));
		names = lappend(names, V(i, 1));
		names = lappend(names, V(i, 2));
	}
	appendStringInfoChar(&out, ']');
	delete_versions_later(sr, names);
	return sr_json(sr, 200, out.data);
}

/* DELETE /object/{bucket}/{name} */
static RestApiResponse *
object_delete_one(StorageReq *sr, const char *bucket, const char *name)
{
	if (SQL("DELETE FROM storage.objects o WHERE o.bucket_id = $1 AND o.name = $2 "
			"RETURNING o.id::text, o.version", bucket, name) != 1)
		return ERR_NO_OBJECT(sr);
	blob_delete_later(sr, V(0, 1), V(0, 2));
	return sr_message(sr, "Successfully deleted");
}

/* move/copy bodies */
static RestApiResponse *
move_copy_args(StorageReq *sr, Jsonb *jb, char **sb, char **sk, char **db, char **dk)
{
	bool		bad = false;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	*sb = jstr(jb, "bucketId", &bad);
	*sk = jstr(jb, "sourceKey", &bad);
	*dk = jstr(jb, "destinationKey", &bad);
	*db = jstr(jb, "destinationBucket", &bad);
	if (bad || *sb == NULL || *sk == NULL || *dk == NULL)
		return ERR_BAD(sr, "bucketId, sourceKey and destinationKey are required");
	if (*db == NULL)
		*db = *sb;
	if (jv(jb, "sourceVersionId") && jv(jb, "sourceVersionId")->type != jbvNull)
		return sr_error(sr, 400, "NotSupported", "object versioning is not supported");
	if (!valid_bucket_id(*sb) || !valid_bucket_id(*db))
		return ERR_BAD(sr, "invalid bucket id");
	if (!valid_object_name(*sk))
		return sr_error(sr, 400, "InvalidKey", psprintf("Invalid key: %s", *sk));
	if (!valid_object_name(*dk))
		return sr_error(sr, 400, "InvalidKey", psprintf("Invalid key: %s", *dk));
	return NULL;
}

/* POST /object/move */
static RestApiResponse *
object_move(StorageReq *sr)
{
	char	   *sb,
			   *sk,
			   *db,
			   *dk;
	RestApiResponse *r = move_copy_args(sr, body_json(sr->req), &sb, &sk, &db, &dk);

	if (r)
		return r;
	if (strcmp(sb, db) == 0 && strcmp(sk, dk) == 0)
		return sr_message(sr, "Successfully moved");
	sr->fk_status = 404;
	sr->fk_code = "NoSuchBucket";
	sr->fk_message = "Bucket not found";
	if (SQL("UPDATE storage.objects SET bucket_id = $3, name = $4, updated_at = pg_catalog.now() "
			"WHERE bucket_id = $1 AND name = $2", sb, sk, db, dk) != 1)
		return ERR_NO_OBJECT(sr);
	sr->fk_status = 0;
	return sr_message(sr, "Successfully moved");
}

/* POST /object/copy */
static RestApiResponse *
object_copy(StorageReq *sr)
{
	Jsonb	   *jb = body_json(sr->req);
	char	   *sb,
			   *sk,
			   *db,
			   *dk;
	RestApiResponse *r = move_copy_args(sr, jb, &sb, &sk, &db, &dk);
	char	   *src_id,
			   *src_ver,
			   *mime,
			   *cc,
			   *enc,
			   *umeta;
	int64		size;
	BucketCfg	cfg;
	BlobHandle	h;
	char	   *old_id = NULL;
	char	   *old_ver = NULL;
	char	   *id;
	char	   *ver = new_uuid();
	bool		upsert = header_true(sr->req, "x-upsert");
	bool		bad = false;
	char	   *etag;

	if (r)
		return r;
	if (SQL("SELECT o.id::text, o.version, o.metadata->>'mimetype', o.metadata->>'cacheControl', "
			"o.metadata->>'contentEncoding', o.user_metadata::text, o.metadata->>'eTag' "
			"FROM storage.objects o WHERE o.bucket_id = $1 AND o.name = $2", sb, sk) != 1)
		return ERR_NO_OBJECT(sr);
	src_id = V(0, 1);
	src_ver = V(0, 2);
	mime = V(0, 3) ? V(0, 3) : "application/octet-stream";
	cc = V(0, 4) ? V(0, 4) : "no-cache";
	enc = V(0, 5);
	umeta = V(0, 6);
	etag = V(0, 7);

	/* copyMetadata: false replaces the metadata with the given one */
	if (!jbool(jb, "copyMetadata", true, &bad))
	{
		JsonbValue *m = jv(jb, "metadata");

		umeta = NULL;
		if (m && m->type == jbvBinary && JsonContainerIsObject(m->val.binary.data))
		{
			Jsonb	   *mj = JsonbValueToJsonb(m);
			char	   *v;

			if ((v = jstr(mj, "mimetype", &bad)) != NULL)
				mime = v;
			if ((v = jstr(mj, "cacheControl", &bad)) != NULL)
				cc = cache_control_value(v);
			if ((v = jstr(mj, "contentEncoding", &bad)) != NULL)
				enc = v;
		}
		if (mime_base(mime) == NULL || !safe_header_value(cc, 255) ||
			(enc && !safe_header_value(enc, 64)))
			return ERR_BAD(sr, "invalid metadata");
	}
	if (bad)
		return ERR_BAD(sr, "invalid copy options");

	if (!bucket_cfg(sr, db, &cfg))
		return ERR_NO_BUCKET(sr);
	if (!blob_open(sr, src_id, src_ver, &h))
		return sr_error(sr, 404, "NoSuchKey", "Object data not found");
	size = h.size;
	blob_close(&h);
	if ((r = check_limits(sr, &cfg, size, mime)) != NULL)
		return r;

	if (upsert &&
		SQL("SELECT o.id::text, o.version FROM storage.objects o "
			"WHERE o.bucket_id = $1 AND o.name = $2 FOR UPDATE", db, dk) == 1)
	{
		old_id = V(0, 1);
		old_ver = V(0, 2);
	}
	id = old_id ? old_id : new_uuid();
	if (!blob_copy(sr, src_id, src_ver, id, ver))
		return sr_error(sr, 404, "NoSuchKey", "Object data not found");
	if (etag == NULL)
		etag = "";
	if (old_id)
	{
		if (SQL("UPDATE storage.objects SET version = $2, "
				"metadata = " METADATA_SQL("3", "4", "5", "6", "7") ", "
				"user_metadata = $8::jsonb, (owner, owner_id) = (" OWNER_SQL("9") "), "
				"updated_at = pg_catalog.now() WHERE id = $1::uuid",
				id, ver, etag, psprintf(INT64_FORMAT, size), mime, cc, enc, umeta, sr->sub) != 1)
			return sr_error(sr, 403, "AccessDenied", "new row violates row-level security policy");
		blob_delete_later(sr, old_id, old_ver);
	}
	else
	{
		SQL("INSERT INTO storage.objects (id, bucket_id, name, owner, owner_id, metadata, "
			"user_metadata, version) VALUES ($1::uuid, $2, $3, " OWNER_SQL("4") ", "
			METADATA_SQL("5", "6", "7", "8", "9") ", $10::jsonb, $11)",
			id, db, dk, sr->sub, etag, psprintf(INT64_FORMAT, size), mime, cc, enc, umeta, ver);
	}
	return key_response(sr, id, db, dk);
}

static int
expires_in(Jsonb *jb, bool *ok)
{
	double		e = 0;
	bool		bad = false;

	*ok = jnum(jb, "expiresIn", &e, &bad) && !bad && e >= 1 && e <= 10.0 * 365 * 86400;
	return (int) e;
}

static void
append_signed_path(StringInfo b, const char *route, const char *bucket, const char *name,
				   const char *token)
{
	/* raw path: the client runs encodeURI() over it */
	appendStringInfo(b, "/object/%s/%s/%s?token=%s", route, bucket, name, token);
}

/* POST /object/sign/{bucket}/{name} {"expiresIn": n} */
static RestApiResponse *
object_sign(StorageReq *sr, const char *bucket, const char *name)
{
	Jsonb	   *jb = body_json(sr->req);
	bool		ok;
	int			exp;
	StringInfoData url;
	StringInfoData out;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	exp = expires_in(jb, &ok);
	if (!ok)
		return ERR_BAD(sr, "expiresIn must be a positive number of seconds");
	if (jv(jb, "transform") != NULL)
		return ERR_TRANSFORM(sr);
	if (jv(jb, "versionId") != NULL)
		return sr_error(sr, 400, "NotSupported", "object versioning is not supported");
	if (storage_signing_key() == NULL)
		return sr_error(sr, 500, "InternalError",
						"signed URLs need pg_restapi.jwt_secret (at least 32 characters)");
	if (SQL("SELECT 1 FROM storage.objects o WHERE o.bucket_id = $1 AND o.name = $2",
			bucket, name) != 1)
		return ERR_NO_OBJECT(sr);
	initStringInfo(&url);
	append_signed_path(&url, "sign", bucket, name,
					   make_token("storage-url", bucket, name, exp, NULL, false));
	initStringInfo(&out);
	appendStringInfoString(&out, "{\"signedURL\": ");
	escape_json(&out, url.data);
	appendStringInfoChar(&out, '}');
	return sr_json(sr, 200, out.data);
}

/* POST /object/sign/{bucket} {"expiresIn": n, "paths": [...]} */
static RestApiResponse *
object_sign_many(StorageReq *sr, const char *bucket)
{
	Jsonb	   *jb = body_json(sr->req);
	bool		ok;
	bool		bad = false;
	int			exp;
	List	   *paths;
	ListCell   *lc;
	StringInfoData out;
	int			i = 0;
	uint64		n;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	exp = expires_in(jb, &ok);
	paths = jstrlist(jb, "paths", &bad);
	if (!ok)
		return ERR_BAD(sr, "expiresIn must be a positive number of seconds");
	if (bad || paths == NIL || list_length(paths) > 1000)
		return ERR_BAD(sr, "paths must be an array of 1 to 1000 object names");
	if (storage_signing_key() == NULL)
		return sr_error(sr, 500, "InternalError",
						"signed URLs need pg_restapi.jwt_secret (at least 32 characters)");
	n = SQL("SELECT EXISTS (SELECT 1 FROM storage.objects o WHERE o.bucket_id = $1 AND o.name = p.p) "
			"FROM pg_catalog.jsonb_array_elements_text($2::jsonb) WITH ORDINALITY AS p(p, ord) "
			"ORDER BY p.ord", bucket, json_array_of(paths));
	Assert(n == (uint64) list_length(paths));
	initStringInfo(&out);
	appendStringInfoChar(&out, '[');
	foreach(lc, paths)
	{
		const char *p = lfirst(lc);
		bool		found = (uint64) i < n && strcmp(V(i, 1), "t") == 0 && valid_object_name(p);

		if (i > 0)
			appendStringInfoChar(&out, ',');
		appendStringInfoString(&out, "{\"error\": ");
		if (found)
		{
			StringInfoData url;

			initStringInfo(&url);
			append_signed_path(&url, "sign", bucket, p,
							   make_token("storage-url", bucket, p, exp, NULL, false));
			appendStringInfoString(&out, "null, \"path\": ");
			escape_json(&out, p);
			appendStringInfoString(&out, ", \"signedURL\": ");
			escape_json(&out, url.data);
		}
		else
		{
			escape_json(&out, "Either the object does not exist or you do not have access to it");
			appendStringInfoString(&out, ", \"path\": ");
			escape_json(&out, p);
			appendStringInfoString(&out, ", \"signedURL\": null");
		}
		appendStringInfoChar(&out, '}');
		i++;
	}
	appendStringInfoChar(&out, ']');
	return sr_json(sr, 200, out.data);
}

/*
 * Would the current role be allowed to INSERT bucket/name?  Tried in a
 * subtransaction that is always rolled back.  NULL if yes.
 */
static RestApiResponse *
try_insert(StorageReq *sr, const char *bucket, const char *name, bool upsert)
{
	MemoryContext oldcxt = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;
	ErrorData  *edata = NULL;

	BeginInternalSubTransaction(NULL);
	PG_TRY();
	{
		SQL("INSERT INTO storage.objects (bucket_id, name, owner, owner_id, metadata) "
			"VALUES ($1, $2, " OWNER_SQL("3") ", '{}')", bucket, name, sr->sub);
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(oldcxt);
		edata = CopyErrorData();
		FlushErrorState();
	}
	PG_END_TRY();
	RollbackAndReleaseCurrentSubTransaction();
	MemoryContextSwitchTo(oldcxt);
	CurrentResourceOwner = oldowner;

	if (edata == NULL)
		return NULL;
	if (edata->sqlerrcode == ERRCODE_UNIQUE_VIOLATION)
		return upsert ? NULL : sr_error(sr, 409, "Duplicate", "The resource already exists");
	if (edata->sqlerrcode == ERRCODE_INSUFFICIENT_PRIVILEGE)
		return sr_error(sr, 403, "AccessDenied", edata->message);
	if (edata->sqlerrcode == ERRCODE_FOREIGN_KEY_VIOLATION)
		return ERR_NO_BUCKET(sr);
	ReThrowError(edata);
	return NULL;				/* keep compiler quiet */
}

/* POST /object/upload/sign/{bucket}/{name} */
static RestApiResponse *
object_upload_sign(StorageReq *sr, const char *bucket, const char *name)
{
	bool		upsert = header_true(sr->req, "x-upsert");
	BucketCfg	cfg;
	RestApiResponse *r;
	char	   *token;
	StringInfoData url;
	StringInfoData out;

	if (storage_signing_key() == NULL)
		return sr_error(sr, 500, "InternalError",
						"signed URLs need pg_restapi.jwt_secret (at least 32 characters)");
	if (!bucket_cfg(sr, bucket, &cfg))
		return ERR_NO_BUCKET(sr);
	if ((r = try_insert(sr, bucket, name, upsert)) != NULL)
		return r;
	token = make_token("storage-upload", bucket, name, STORAGE_SIGNED_UPLOAD_SECS, sr->sub, upsert);
	initStringInfo(&url);
	append_signed_path(&url, "upload/sign", bucket, name, token);
	initStringInfo(&out);
	appendStringInfoString(&out, "{\"url\": ");
	escape_json(&out, url.data);
	appendStringInfoString(&out, ", \"token\": ");
	escape_json(&out, token);
	appendStringInfoChar(&out, '}');
	return sr_json(sr, 200, out.data);
}

/* PUT /object/upload/sign/{bucket}/{name}?token=... (no other credentials) */
static RestApiResponse *
object_upload_signed(StorageReq *sr, const char *bucket, const char *name)
{
	Jsonb	   *claims;
	RestApiResponse *r = check_token(sr, query_param(sr->req, "token"), "storage-upload",
									 bucket, name, &claims);
	bool		bad = false;
	char	   *owner;
	bool		upsert;

	if (r)
		return r;
	owner = jstr(claims, "owner", &bad);
	upsert = jbool(claims, "upsert", false, &bad);
	/* runs as the worker's role: the token stands for the signer's rights */
	priv_on(sr);
	return upload(sr, bucket, name, upsert ? STORE_UPSERT : STORE_INSERT, owner ? owner : "");
}

/* GET /object/sign/{bucket}/{name}?token=... */
static RestApiResponse *
object_signed_download(StorageReq *sr, const char *bucket, const char *name)
{
	Jsonb	   *claims;
	RestApiResponse *r = check_token(sr, query_param(sr->req, "token"), "storage-url",
									 bucket, name, &claims);
	ObjRow		o;

	if (r)
		return r;
	if (has_transform_params(sr->req))
		return ERR_TRANSFORM(sr);
	priv_on(sr);
	if (!fetch_objrow(OBJROW_SQL, bucket, name, &o))
		return ERR_NO_OBJECT(sr);
	return serve_object(sr, &o, bucket, name);
}

/* ----------------------------------------------------------------
 * Bucket endpoints
 * ---------------------------------------------------------------- */

#define BUCKET_JSON \
	"pg_catalog.json_build_object('id', b.id, 'name', b.name, " \
	"'owner', COALESCE(b.owner_id, b.owner::text, ''), 'owner_id', b.owner_id, " \
	"'public', b.public, 'type', 'STANDARD', 'file_size_limit', b.file_size_limit, " \
	"'allowed_mime_types', b.allowed_mime_types, 'created_at', b.created_at, " \
	"'updated_at', b.updated_at)"

static RestApiResponse *
bucket_list(StorageReq *sr)
{
	char	   *limit = query_param(sr->req, "limit");
	char	   *offset = query_param(sr->req, "offset");
	char	   *search = query_param(sr->req, "search");
	char	   *col = query_param(sr->req, "sortColumn");
	char	   *order = query_param(sr->req, "sortOrder");
	int			lim = -1,
				off = 0;

	if (limit && (!(lim = atoi(limit)) || lim < 1))
		return ERR_BAD(sr, "invalid limit");
	if (offset && ((off = atoi(offset)) < 0))
		return ERR_BAD(sr, "invalid offset");
	if (col == NULL)
		col = "name";
	if (strcmp(col, "id") != 0 && strcmp(col, "name") != 0 &&
		strcmp(col, "created_at") != 0 && strcmp(col, "updated_at") != 0)
		return ERR_BAD(sr, "sortColumn must be id, name, created_at or updated_at");
	if (order == NULL)
		order = "asc";
	if (pg_strcasecmp(order, "asc") != 0 && pg_strcasecmp(order, "desc") != 0)
		return ERR_BAD(sr, "sortOrder must be asc or desc");
	SQL(psprintf("SELECT COALESCE(pg_catalog.json_agg(x.j ORDER BY x.ord), '[]')::text FROM ("
				 "SELECT " BUCKET_JSON " AS j, pg_catalog.row_number() OVER (ORDER BY b.%s %s, b.id) AS ord "
				 "FROM storage.buckets b "
				 "WHERE $1 IS NULL OR b.name ILIKE '%%' || storage.like_escape($1) || '%%' "
				 "ORDER BY b.%s %s, b.id LIMIT $2::int OFFSET $3::int) x",
				 col, order, col, order),
		search, lim > 0 ? psprintf("%d", lim) : NULL, psprintf("%d", off));
	return sr_json(sr, 200, V(0, 1));
}

static RestApiResponse *
bucket_get(StorageReq *sr, const char *id)
{
	if (SQL("SELECT " BUCKET_JSON "::text FROM storage.buckets b WHERE b.id = $1", id) != 1)
		return ERR_NO_BUCKET(sr);
	return sr_json(sr, 200, V(0, 1));
}

/* common checks of bucket options; NULL if fine */
static RestApiResponse *
bucket_options(StorageReq *sr, Jsonb *jb, int64 *limit, bool *limit_set,
			   char **types_json, bool *types_set)
{
	bool		bad = false;
	List	   *types;
	ListCell   *lc;

	*limit = parse_size(jb, "file_size_limit", limit_set);
	if (*limit < 0)
		return ERR_BAD(sr, "invalid file_size_limit");
	if (*limit > STORAGE_MAX_FILE_BYTES())
		return sr_error(sr, 413, "EntityTooLarge",
						"file_size_limit exceeds the server limit (pg_restapi.storage_max_file_size)");
	*types_set = jv(jb, "allowed_mime_types") != NULL;
	types = jstrlist(jb, "allowed_mime_types", &bad);
	if (bad)
		return ERR_BAD(sr, "allowed_mime_types must be an array of strings");
	foreach(lc, types)
	{
		const char *t = lfirst(lc);

		if (!(strcmp(t, "*") == 0 || strcmp(t, "*/*") == 0 ||
			  (mime_base(t) && strchr(t, ';') == NULL && strchr(t, ' ') == NULL)))
			return ERR_BAD(sr, psprintf("invalid mime type \"%s\"", t));
	}
	*types_json = types ? json_array_of(types) : NULL;
	return NULL;
}

static RestApiResponse *
bucket_create(StorageReq *sr)
{
	Jsonb	   *jb = body_json(sr->req);
	bool		bad = false;
	char	   *id;
	char	   *name;
	bool		pub;
	int64		limit;
	bool		limit_set,
				types_set;
	char	   *types;
	RestApiResponse *r;
	StringInfoData out;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	id = jstr(jb, "id", &bad);
	name = jstr(jb, "name", &bad);
	pub = jbool(jb, "public", false, &bad);
	if (id == NULL)
		id = name;
	if (bad || id == NULL)
		return ERR_BAD(sr, "id is required");
	if (name && strcmp(name, id) != 0)
		return ERR_BAD(sr, "name must equal id");
	if (!valid_bucket_id(id))
		return ERR_BAD(sr, "Bucket name invalid: use 1-100 letters, digits, '.', '_' or '-' "
					   "(and not a reserved route name)");
	if (jv(jb, "type") && jstr(jb, "type", &bad) && strcmp(jstr(jb, "type", &bad), "STANDARD") != 0)
		return sr_error(sr, 400, "NotSupported", "only STANDARD buckets are supported");
	if ((r = bucket_options(sr, jb, &limit, &limit_set, &types, &types_set)) != NULL)
		return r;
	sr->fk_status = 0;
	SQL("INSERT INTO storage.buckets (id, name, owner, owner_id, public, file_size_limit, "
		"allowed_mime_types) VALUES ($1, $1, " OWNER_SQL("2") ", $3::boolean, "
		"NULLIF($4::bigint, 0), CASE WHEN $5 IS NULL OR $5 = '[]' THEN NULL ELSE "
		"ARRAY(SELECT pg_catalog.jsonb_array_elements_text($5::jsonb)) END)",
		id, sr->sub, pub ? "true" : "false", psprintf(INT64_FORMAT, limit), types);
	initStringInfo(&out);
	appendStringInfoString(&out, "{\"name\": ");
	escape_json(&out, id);
	appendStringInfoChar(&out, '}');
	return sr_json(sr, 200, out.data);
}

static RestApiResponse *
bucket_update(StorageReq *sr, const char *id)
{
	Jsonb	   *jb = body_json(sr->req);
	bool		bad = false;
	bool		pub_set;
	bool		pub;
	int64		limit;
	bool		limit_set,
				types_set;
	char	   *types;
	RestApiResponse *r;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	pub_set = jv(jb, "public") != NULL && jv(jb, "public")->type != jbvNull;
	pub = jbool(jb, "public", false, &bad);
	if (bad)
		return ERR_BAD(sr, "public must be a boolean");
	if ((r = bucket_options(sr, jb, &limit, &limit_set, &types, &types_set)) != NULL)
		return r;
	if (SQL("UPDATE storage.buckets b SET "
			"public = CASE WHEN $2::boolean THEN $3::boolean ELSE b.public END, "
			"file_size_limit = CASE WHEN $4::boolean THEN NULLIF($5::bigint, 0) ELSE b.file_size_limit END, "
			"allowed_mime_types = CASE WHEN $6::boolean THEN (CASE WHEN $7 IS NULL OR $7 = '[]' THEN NULL ELSE "
			"ARRAY(SELECT pg_catalog.jsonb_array_elements_text($7::jsonb)) END) "
			"ELSE b.allowed_mime_types END, updated_at = pg_catalog.now() WHERE b.id = $1",
			id, pub_set ? "true" : "false", pub ? "true" : "false",
			limit_set ? "true" : "false", psprintf(INT64_FORMAT, limit),
			types_set ? "true" : "false", types) != 1)
		return ERR_NO_BUCKET(sr);
	return sr_message(sr, "Successfully updated");
}

static RestApiResponse *
bucket_empty(StorageReq *sr, const char *id)
{
	uint64		n;
	List	   *gone = NIL;

	if (SQL("SELECT 1 FROM storage.buckets b WHERE b.id = $1", id) != 1)
		return ERR_NO_BUCKET(sr);
	n = SQL("DELETE FROM storage.objects o WHERE o.bucket_id = $1 "
			"RETURNING o.id::text, o.version", id);
	for (uint64 i = 0; i < n; i++)
	{
		gone = lappend(gone, V(i, 1));
		gone = lappend(gone, V(i, 2));
	}
	delete_versions_later(sr, gone);
	return sr_message(sr, "Successfully emptied");
}

static RestApiResponse *
bucket_delete(StorageReq *sr, const char *id)
{
	bool		nonempty;

	if (SQL("SELECT 1 FROM storage.buckets b WHERE b.id = $1", id) != 1)
		return ERR_NO_BUCKET(sr);
	priv_on(sr);
	nonempty = SQL("SELECT 1 FROM storage.objects o WHERE o.bucket_id = $1 LIMIT 1", id) == 1;
	priv_off(sr);
	if (nonempty)
		return sr_error(sr, 409, "InvalidRequest", "The bucket you tried to delete is not empty");
	sr->fk_status = 409;
	sr->fk_code = "InvalidRequest";
	sr->fk_message = "The bucket you tried to delete is not empty";
	if (SQL("DELETE FROM storage.buckets b WHERE b.id = $1", id) != 1)
		return sr_error(sr, 403, "AccessDenied", "You do not have permission to delete this bucket");
	sr->fk_status = 0;
	return sr_message(sr, "Successfully deleted");
}

/* ----------------------------------------------------------------
 * Routing
 * ---------------------------------------------------------------- */

/* Split "bucket/name..." (raw, percent-encoded) and validate both parts. */
static RestApiResponse *
split_object(StorageReq *sr, const char *raw, char **bucket, char **name, bool name_required)
{
	const char *slash = strchr(raw, '/');
	int			blen = slash ? slash - raw : (int) strlen(raw);

	*bucket = pct_decode(raw, blen, false);
	*name = NULL;
	if (*bucket == NULL || !valid_bucket_id(*bucket))
		return ERR_BAD(sr, "invalid bucket id");
	if (slash && slash[1] != '\0')
	{
		*name = pct_decode(slash + 1, strlen(slash + 1), false);
		if (*name == NULL || !valid_object_name(*name))
			return sr_error(sr, 400, "InvalidKey",
							psprintf("Invalid key: %s", *name ? *name : slash + 1));
	}
	if (name_required && *name == NULL)
		return sr_error(sr, 400, "InvalidKey", "object name is required");
	if (!name_required && *name != NULL)
		return sr_error(sr, 404, "NotFound", "Route not found");
	return NULL;
}

static bool
starts(const char *s, const char *prefix, const char **rest)
{
	size_t		n = strlen(prefix);

	if (strncmp(s, prefix, n) != 0)
		return false;
	*rest = s + n;
	return true;
}

#define METHOD_IS(sr, m)	(strcmp((sr)->req->method, (m)) == 0)
#define ERR_METHOD(sr)		sr_error(sr, 405, "MethodNotAllowed", "Method not allowed")

/* Routes that act without request credentials (signed tokens, public) */
static RestApiResponse *
dispatch_unauthenticated(StorageReq *sr, bool *handled)
{
	const char *rest;
	char	   *bucket;
	char	   *name;
	RestApiResponse *r;
	bool		get = METHOD_IS(sr, "GET") || METHOD_IS(sr, "HEAD");

	*handled = true;
	if (starts(sr->route, "object/public/", &rest) && get)
	{
		ObjRow		o;

		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL)
			return r;
		if (has_transform_params(sr->req))
			return ERR_TRANSFORM(sr);
		if (!fetch_objrow(OBJROW_SQL " AND EXISTS (SELECT 1 FROM storage.buckets b "
						  "WHERE b.id = o.bucket_id AND b.public)", bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_object(sr, &o, bucket, name);
	}
	if (starts(sr->route, "object/info/public/", &rest) && get)
	{
		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL)
			return r;
		return object_info(sr, bucket, name, true);
	}
	if (starts(sr->route, "object/sign/", &rest) && get)
	{
		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL)
			return r;
		return object_signed_download(sr, bucket, name);
	}
	if (starts(sr->route, "object/upload/sign/", &rest) && METHOD_IS(sr, "PUT"))
	{
		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL)
			return r;
		return object_upload_signed(sr, bucket, name);
	}
	*handled = false;
	return NULL;
}

static RestApiResponse *
dispatch_authenticated(StorageReq *sr)
{
	const char *route = sr->route;
	const char *rest;
	char	   *bucket;
	char	   *name;
	char	   *id;
	RestApiResponse *r;
	bool		get = METHOD_IS(sr, "GET") || METHOD_IS(sr, "HEAD");

	/* buckets */
	if (strcmp(route, "bucket") == 0 || strcmp(route, "bucket/") == 0)
	{
		if (get)
			return bucket_list(sr);
		if (METHOD_IS(sr, "POST"))
			return bucket_create(sr);
		return ERR_METHOD(sr);
	}
	if (starts(route, "bucket/", &rest))
	{
		const char *slash = strchr(rest, '/');
		bool		empty = slash && strcmp(slash, "/empty") == 0;

		if (slash && !empty)
			return sr_error(sr, 404, "NotFound", "Route not found");
		id = pct_decode(rest, slash ? slash - rest : (int) strlen(rest), false);
		if (id == NULL || !valid_bucket_id(id))
			return ERR_NO_BUCKET(sr);
		if (empty)
			return METHOD_IS(sr, "POST") ? bucket_empty(sr, id) : ERR_METHOD(sr);
		if (get)
			return bucket_get(sr, id);
		if (METHOD_IS(sr, "PUT"))
			return bucket_update(sr, id);
		if (METHOD_IS(sr, "DELETE"))
			return bucket_delete(sr, id);
		return ERR_METHOD(sr);
	}

	if (!starts(route, "object/", &rest))
		return sr_error(sr, 404, "NotFound", "Route not found");
	route = rest;

	if (strcmp(route, "move") == 0)
		return METHOD_IS(sr, "POST") ? object_move(sr) : ERR_METHOD(sr);
	if (strcmp(route, "copy") == 0)
		return METHOD_IS(sr, "POST") ? object_copy(sr) : ERR_METHOD(sr);
	if (starts(route, "list/", &rest))
	{
		if ((r = split_object(sr, rest, &bucket, &name, false)) != NULL)
			return r;
		return METHOD_IS(sr, "POST") ? object_list(sr, bucket) : ERR_METHOD(sr);
	}
	if (starts(route, "list-v2/", &rest))
	{
		if ((r = split_object(sr, rest, &bucket, &name, false)) != NULL)
			return r;
		return METHOD_IS(sr, "POST") ? object_list_v2(sr, bucket) : ERR_METHOD(sr);
	}
	if (starts(route, "upload/sign/", &rest))
	{
		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL)
			return r;
		return METHOD_IS(sr, "POST") ? object_upload_sign(sr, bucket, name) : ERR_METHOD(sr);
	}
	if (starts(route, "sign/", &rest))
	{
		if (strchr(rest, '/') == NULL || strchr(rest, '/')[1] == '\0')
		{
			if ((r = split_object(sr, rest, &bucket, &name, false)) != NULL)
				return r;
			return METHOD_IS(sr, "POST") ? object_sign_many(sr, bucket) : ERR_METHOD(sr);
		}
		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL)
			return r;
		return METHOD_IS(sr, "POST") ? object_sign(sr, bucket, name) : ERR_METHOD(sr);
	}
	if (starts(route, "info/", &rest))
	{
		(void) starts(rest, "authenticated/", &rest);
		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL)
			return r;
		return get ? object_info(sr, bucket, name, false) : ERR_METHOD(sr);
	}
	if (starts(route, "authenticated/", &rest))
	{
		ObjRow		o;

		if (!get)
			return ERR_METHOD(sr);
		route = rest;
		if ((r = split_object(sr, route, &bucket, &name, true)) != NULL)
			return r;
		if (has_transform_params(sr->req))
			return ERR_TRANSFORM(sr);
		if (!fetch_objrow(OBJROW_SQL, bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_object(sr, &o, bucket, name);
	}

	/* /object/{bucket}[/{name}] */
	if (strchr(route, '/') == NULL || strchr(route, '/')[1] == '\0')
	{
		if ((r = split_object(sr, route, &bucket, &name, false)) != NULL)
			return r;
		return METHOD_IS(sr, "DELETE") ? object_remove(sr, bucket) : ERR_METHOD(sr);
	}
	if ((r = split_object(sr, route, &bucket, &name, true)) != NULL)
		return r;
	if (get)
	{
		ObjRow		o;

		if (has_transform_params(sr->req))
			return ERR_TRANSFORM(sr);
		if (!fetch_objrow(OBJROW_SQL, bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_object(sr, &o, bucket, name);
	}
	if (METHOD_IS(sr, "POST"))
		return upload(sr, bucket, name,
					  header_true(sr->req, "x-upsert") ? STORE_UPSERT : STORE_INSERT, sr->sub);
	if (METHOD_IS(sr, "PUT"))
		return upload(sr, bucket, name, STORE_UPDATE, sr->sub);
	if (METHOD_IS(sr, "DELETE"))
		return object_delete_one(sr, bucket, name);
	return ERR_METHOD(sr);
}

/* defined below (TUS resumable uploads) */
static RestApiResponse *dispatch_tus(StorageReq *sr, const char *rest);

static RestApiResponse *
dispatch(StorageReq *sr)
{
	RestApiResponse *r;
	bool		handled;
	const char *rest;

	if (SQL0("SELECT pg_catalog.to_regclass('storage.objects') IS NOT NULL "
			 "AND pg_catalog.to_regclass('storage.object_blobs') IS NOT NULL") != 1 ||
		strcmp(V(0, 1), "t") != 0)
		return sr_error(sr, 503, "StorageNotReady",
						"Storage is not set up in this database: CREATE EXTENSION pg_storage");

	if (starts(sr->route, "render/", &rest))
		return ERR_TRANSFORM(sr);

	r = dispatch_unauthenticated(sr, &handled);
	if (handled)
		return r;

	if ((r = sr_auth(sr)) != NULL)
		return r;
	if (starts(sr->route, "upload/resumable", &rest))
		return dispatch_tus(sr, rest);
	return dispatch_authenticated(sr);
}

/* ----------------------------------------------------------------
 * TUS resumable uploads (tus.io protocol 1.0.0: creation, termination)
 *
 *   POST   /upload/resumable          Upload-Length, Upload-Metadata
 *          (bucketName, objectName, contentType, cacheControl, metadata),
 *          x-upsert -> 201, Location: .../upload/resumable/<id>
 *   HEAD   /upload/resumable/<id>     -> Upload-Offset, Upload-Length
 *   PATCH  /upload/resumable/<id>     Upload-Offset, application/offset+octet-stream
 *          -> 204, Upload-Offset; the last chunk creates the object
 *   DELETE /upload/resumable/<id>     -> 204
 *
 * Chunks are appended to <storage_path>/<db oid>/uploads/<id> (file
 * backend required), state lives in storage.resumable_uploads.  Every
 * request must authenticate as the role that created the upload; the
 * object is created as that role, so storage.objects policies apply.
 * Each chunk is one HTTP request, so it is limited by the body limit,
 * but the object may be as large as pg_restapi.storage_max_file_size.
 * ---------------------------------------------------------------- */

#define TUS_HEADERS \
	"Tus-Resumable: 1.0.0\r\nTus-Version: 1.0.0\r\nTus-Extension: creation,termination\r\n"

static char *
upload_dir(void)
{
	return psprintf("%s/uploads", blob_root());
}

static RestApiResponse *
tus_resp(StorageReq *sr, int status, const char *extra)
{
	return sr_resp(sr, status, NULL, 0, NULL,
				   psprintf("%sCache-Control: no-store\r\n%s", TUS_HEADERS, extra ? extra : ""));
}

/* Upload-Metadata: key base64,key base64,... -> value of key or NULL */
static char *
tus_meta(const char *hdr, const char *key)
{
	char	   *copy;
	char	   *tok;
	char	   *save;

	if (hdr == NULL)
		return NULL;
	copy = pstrdup(hdr);
	for (tok = strtok_r(copy, ",", &save); tok; tok = strtok_r(NULL, ",", &save))
	{
		char	   *sp;
		char	   *val;
		int			n;
		char	   *dec;

		while (*tok == ' ')
			tok++;
		sp = strchr(tok, ' ');
		if (sp)
			*sp = '\0';
		if (strcmp(tok, key) != 0)
			continue;
		val = sp ? sp + 1 : "";
		n = pg_b64_dec_len(strlen(val));
		dec = palloc(n + 1);
		n = pg_b64_decode(val, strlen(val), (uint8 *) dec, n);
		if (n < 0 || memchr(dec, '\0', n))
			return NULL;
		dec[n] = '\0';
		return dec;
	}
	return NULL;
}

static RestApiResponse *
tus_create(StorageReq *sr)
{
	char	   *len_h = http_header_value(sr->req, "Upload-Length");
	char	   *meta = http_header_value(sr->req, "Upload-Metadata");
	char	   *bucket = tus_meta(meta, "bucketName");
	char	   *name = tus_meta(meta, "objectName");
	char	   *ctype = tus_meta(meta, "contentType");
	char	   *cc = tus_meta(meta, "cacheControl");
	char	   *umeta = tus_meta(meta, "metadata");
	bool		upsert = header_true(sr->req, "x-upsert");
	int64		length;
	char	   *end;
	BucketCfg	cfg;
	RestApiResponse *r;
	char	   *id = new_uuid();
	char	   *path;
	int			fd;
	char	   *host;

	if (len_h == NULL)
		return ERR_BAD(sr, "Upload-Length is required (Upload-Defer-Length is not supported)");
	errno = 0;
	length = strtoi64(len_h, &end, 10);
	if (errno || end == len_h || *end != '\0' || length < 0)
		return ERR_BAD(sr, "invalid Upload-Length");
	if (bucket == NULL || name == NULL)
		return ERR_BAD(sr, "Upload-Metadata must contain bucketName and objectName");
	if (!valid_bucket_id(bucket))
		return ERR_BAD(sr, "invalid bucket id");
	if (!valid_object_name(name))
		return sr_error(sr, 400, "InvalidKey", psprintf("Invalid key: %s", name));
	if (ctype == NULL || ctype[0] == '\0')
		ctype = "application/octet-stream";
	if (mime_base(ctype) == NULL)
		return ERR_BAD(sr, "invalid content type");
	cc = cache_control_value(cc && cc[0] ? cc : "no-cache");
	if (!safe_header_value(cc, 255))
		return ERR_BAD(sr, "invalid cache control value");
	if (umeta && !valid_json_object(umeta))
		return ERR_BAD(sr, "metadata must be a JSON object");
	if (!bucket_cfg(sr, bucket, &cfg))
		return ERR_NO_BUCKET(sr);
	if ((r = check_limits(sr, &cfg, length, ctype)) != NULL)
		return r;
	if ((r = try_insert(sr, bucket, name, upsert)) != NULL)
		return r;

	/* the (empty) chunk file, then the state row */
	make_dirs(upload_dir());
	path = psprintf("%s/%s", upload_dir(), id);
	fd = OpenTransientFile(path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create file \"%s\": %m", path)));
	CloseTransientFile(fd);
	{
		MemoryContext old = MemoryContextSwitchTo(sr->resp_cxt);

		sr->unlink_abort = lappend(sr->unlink_abort, psprintf("upload:%s", id));
		MemoryContextSwitchTo(old);
	}
	priv_on(sr);
	SQL("INSERT INTO storage.resumable_uploads (id, bucket_id, name, role, owner_id, "
		"upload_length, content_type, cache_control, user_metadata, upsert) "
		"VALUES ($1::uuid, $2, $3, $4, NULLIF($5, ''), $6::bigint, $7, $8, $9::jsonb, $10::boolean)",
		id, bucket, name, sr->role, sr->sub, psprintf(INT64_FORMAT, length), ctype, cc, umeta,
		upsert ? "true" : "false");
	priv_off(sr);

	host = http_header_value(sr->req, "Host");
	if (host == NULL || !safe_header_value(host, 255) || strchr(host, ' '))
		host = "localhost";
	{
		char	   *fwd = http_header_value(sr->req, "X-Forwarded-Proto");
		const char *proto = (sr->req->tls || (fwd && strcmp(fwd, "https") == 0)) ? "https" : "http";

		return tus_resp(sr, 201, psprintf("Location: %s://%s/storage/v1/upload/resumable/%s\r\n"
										  "Upload-Offset: 0\r\n", proto, host, id));
	}
}

typedef struct TusRow
{
	char	   *bucket;
	char	   *name;
	char	   *owner;
	int64		length;
	int64		offset;
	char	   *ctype;
	char	   *cc;
	char	   *umeta;
	bool		upsert;
} TusRow;

/* the upload, if it belongs to the request's role and sub; locked */
static bool
tus_fetch(StorageReq *sr, const char *id, TusRow *t)
{
	bool		found = false;

	priv_on(sr);
	if (SQL("SELECT bucket_id, name, COALESCE(owner_id, ''), upload_length, upload_offset, "
			"content_type, cache_control, user_metadata::text, upsert "
			"FROM storage.resumable_uploads WHERE id = $1::uuid AND role = $2 "
			"AND COALESCE(owner_id, '') = $3 AND created_at > pg_catalog.now() - interval '1 day' "
			"FOR UPDATE", id, sr->role, sr->sub) == 1)
	{
		found = true;
		t->bucket = V(0, 1);
		t->name = V(0, 2);
		t->owner = V(0, 3);
		t->length = pg_strtoint64(V(0, 4));
		t->offset = pg_strtoint64(V(0, 5));
		t->ctype = V(0, 6);
		t->cc = V(0, 7);
		t->umeta = V(0, 8);
		t->upsert = strcmp(V(0, 9), "t") == 0;
	}
	priv_off(sr);
	return found;
}

/* Last chunk in: move the chunk file in as the object's first version. */
static RestApiResponse *
tus_finish(StorageReq *sr, const char *upload_id, TusRow *t)
{
	char	   *path = psprintf("%s/%s", upload_dir(), upload_id);
	BucketCfg	cfg;
	RestApiResponse *r;
	char	   *data;
	int			fd;
	const char *id;
	int64		done = 0;

	/*
	 * The object goes through the same path as a buffered upload; the file
	 * is read back once (it is at most pg_restapi.storage_max_file_size).
	 */
	if (!bucket_cfg(sr, t->bucket, &cfg))
		return ERR_NO_BUCKET(sr);
	if ((r = check_limits(sr, &cfg, t->length, t->ctype)) != NULL)
		return r;
	fd = OpenTransientFile(path, O_RDONLY | O_NOFOLLOW | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open \"%s\": %m", path)));
	data = MemoryContextAllocHuge(CurrentMemoryContext, t->length + 1);
	while (done < t->length)
	{
		ssize_t		n = pg_pread(fd, data + done, Min(t->length - done, 1024 * 1024), done);

		if (n <= 0)
		{
			CloseTransientFile(fd);
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not read \"%s\": %m", path)));
		}
		done += n;
	}
	CloseTransientFile(fd);
	r = store_object(sr, t->bucket, t->name, t->upsert ? STORE_UPSERT : STORE_INSERT,
					 t->owner, data, t->length, t->ctype, t->cc, t->umeta, NULL, &id);
	if (r)
		return r;
	priv_on(sr);
	SQL("DELETE FROM storage.resumable_uploads WHERE id = $1::uuid", upload_id);
	priv_off(sr);
	{
		MemoryContext old = MemoryContextSwitchTo(sr->resp_cxt);

		sr->unlink_commit = lappend(sr->unlink_commit, psprintf("upload:%s", upload_id));
		MemoryContextSwitchTo(old);
	}
	return NULL;
}

static RestApiResponse *
tus_patch(StorageReq *sr, const char *id, TusRow *t)
{
	char	   *off_h = http_header_value(sr->req, "Upload-Offset");
	char	   *ct = http_header_value(sr->req, "Content-Type");
	char	   *path = psprintf("%s/%s", upload_dir(), id);
	int64		off;
	char	   *end;
	int			fd;
	struct stat st;
	RestApiResponse *r;

	if (ct == NULL || pg_strcasecmp(ct, "application/offset+octet-stream") != 0)
		return sr_error(sr, 415, "InvalidRequest", "Content-Type must be application/offset+octet-stream");
	if (off_h == NULL)
		return ERR_BAD(sr, "Upload-Offset is required");
	errno = 0;
	off = strtoi64(off_h, &end, 10);
	if (errno || end == off_h || *end != '\0' || off != t->offset)
		return sr_error(sr, 409, "InvalidRequest", "Upload-Offset does not match the upload");
	if ((int64) sr->req->body_len > t->length - t->offset)
		return sr_error(sr, 413, "EntityTooLarge", "chunk exceeds Upload-Length");

	fd = OpenTransientFile(path, O_WRONLY | O_NOFOLLOW | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open \"%s\": %m", path)));
	/* a chunk from a failed earlier attempt may be there: cut it off */
	if (fstat(fd, &st) != 0 || (st.st_size != off && ftruncate(fd, off) != 0) ||
		lseek(fd, off, SEEK_SET) != off)
	{
		CloseTransientFile(fd);
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not prepare \"%s\": %m", path)));
	}
	if (sr->req->body_len > 0)
		write_all(fd, path, sr->req->body, sr->req->body_len);
	if (pg_fsync(fd) != 0)
	{
		CloseTransientFile(fd);
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not fsync \"%s\": %m", path)));
	}
	CloseTransientFile(fd);
	t->offset += sr->req->body_len;
	priv_on(sr);
	SQL("UPDATE storage.resumable_uploads SET upload_offset = $2::bigint WHERE id = $1::uuid",
		id, psprintf(INT64_FORMAT, t->offset));
	priv_off(sr);
	if (t->offset == t->length && (r = tus_finish(sr, id, t)) != NULL)
		return r;
	return tus_resp(sr, 204, psprintf("Upload-Offset: " INT64_FORMAT "\r\n", t->offset));
}

static RestApiResponse *
dispatch_tus(StorageReq *sr, const char *rest)
{
	TusRow		t;
	char	   *id;
	char	   *v = http_header_value(sr->req, "Tus-Resumable");

	if (v == NULL || strcmp(v, "1.0.0") != 0)
		return sr_resp(sr, 412, NULL, 0, NULL, TUS_HEADERS);
	if (restapi_storage_backend != RESTAPI_STORAGE_BACKEND_FILE || !file_backend_configured())
		return sr_error(sr, 501, "NotSupported",
						"resumable uploads need the file backend (pg_restapi.storage_path)");
	if (rest[0] == '\0' || strcmp(rest, "/") == 0)
		return METHOD_IS(sr, "POST") ? tus_create(sr) : ERR_METHOD(sr);
	if (rest[0] != '/' || !valid_uuid(rest + 1))
		return sr_error(sr, 404, "NotFound", "Upload not found");
	id = pstrdup(rest + 1);
	if (!tus_fetch(sr, id, &t))
		return sr_error(sr, 404, "NotFound", "Upload not found");
	if (METHOD_IS(sr, "HEAD"))
		return tus_resp(sr, 200, psprintf("Upload-Offset: " INT64_FORMAT "\r\n"
										  "Upload-Length: " INT64_FORMAT "\r\n",
										  t.offset, t.length));
	if (METHOD_IS(sr, "PATCH"))
		return tus_patch(sr, id, &t);
	if (METHOD_IS(sr, "DELETE"))
	{
		MemoryContext old;

		priv_on(sr);
		SQL("DELETE FROM storage.resumable_uploads WHERE id = $1::uuid", id);
		priv_off(sr);
		old = MemoryContextSwitchTo(sr->resp_cxt);
		sr->unlink_commit = lappend(sr->unlink_commit, psprintf("upload:%s", id));
		MemoryContextSwitchTo(old);
		return tus_resp(sr, 204, NULL);
	}
	return ERR_METHOD(sr);
}

/* ----------------------------------------------------------------
 * Transaction wrapper
 * ---------------------------------------------------------------- */

static void
cleanup_files(List *l)
{
	ListCell   *lc;

	foreach(lc, l)
	{
		const char *s = lfirst(lc);

		if (strncmp(s, "upload:", 7) == 0)
		{
			if (valid_uuid(s + 7) && file_backend_configured())
			{
				PG_TRY();
				{
					(void) unlink(psprintf("%s/%s", upload_dir(), s + 7));
				}
				PG_CATCH();
				{
					FlushErrorState();
				}
				PG_END_TRY();
			}
		}
		else
			file_unlink(s);
	}
}

static RestApiResponse *
error_response(StorageReq *sr, ErrorData *edata)
{
	const char *state = unpack_sql_state(edata->sqlerrcode);

	if (edata->sqlerrcode == ERRCODE_UNIQUE_VIOLATION)
		return sr_error(sr, 409, "Duplicate", "The resource already exists");
	if (edata->sqlerrcode == ERRCODE_FOREIGN_KEY_VIOLATION && sr->fk_status)
		return sr_error(sr, sr->fk_status, sr->fk_code, sr->fk_message);
	if (edata->sqlerrcode == ERRCODE_INSUFFICIENT_PRIVILEGE)
		return sr_error(sr, 403, "AccessDenied", edata->message);
	if (edata->sqlerrcode == ERRCODE_CONFIG_FILE_ERROR)
		return sr_error(sr, 503, "StorageNotReady", edata->message);
	if (strncmp(state, "22", 2) == 0 || strncmp(state, "23", 2) == 0 ||
		strcmp(state, "P0001") == 0)
		return sr_error(sr, 400, "InvalidRequest", edata->message);
	if (strncmp(state, "40", 2) == 0 || strncmp(state, "53", 2) == 0 ||
		strncmp(state, "57", 2) == 0 || strcmp(state, "55P03") == 0)
		return sr_error(sr, 503, "DatabaseTimeout", "the database is busy, try again");
	ereport(LOG,
			(errmsg("pg_restapi storage: %s %s failed: %s", sr->req->method, sr->route,
					edata->message ? edata->message : "error")));
	return sr_error(sr, 500, "InternalError", "internal error");
}

/* Opportunistic orphan collection, about once an hour, in its own transaction. */
static void
maybe_gc(void)
{
	static TimestampTz last = 0;
	TimestampTz now = GetCurrentTimestamp();

	if (!TimestampDifferenceExceeds(last, now, STORAGE_GC_INTERVAL_SECS * 1000))
		return;
	last = now;
	PG_TRY();
	{
		int64		n;

		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		SQL0("SET LOCAL search_path = pg_catalog, pg_temp");
		if (SQL0("SELECT pg_catalog.to_regclass('storage.resumable_uploads') IS NOT NULL") == 1 &&
			strcmp(V(0, 1), "t") == 0)
		{
			/* abandoned resumable uploads: rows and chunk files */
			uint64		k = SQL0("DELETE FROM storage.resumable_uploads "
								 "WHERE created_at < pg_catalog.now() - interval '1 day' "
								 "RETURNING id::text");
			List	   *gone = NIL;

			for (uint64 i = 0; i < k; i++)
				gone = lappend(gone, psprintf("upload:%s", V(i, 1)));
			n = storage_gc_files(STORAGE_GC_INTERVAL_SECS);
			PopActiveSnapshot();
			SPI_finish();
			CommitTransactionCommand();
			cleanup_files(gone);
			if (n > 0)
				elog(LOG, "pg_restapi storage: removed " INT64_FORMAT " unreferenced files", n);
		}
		else
		{
			PopActiveSnapshot();
			SPI_finish();
			CommitTransactionCommand();
		}
	}
	PG_CATCH();
	{
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
	}
	PG_END_TRY();
}

/* ----------------------------------------------------------------
 * restapi_handle_storage
 *		Entry point for /storage/v1/...: one transaction per request.
 * ---------------------------------------------------------------- */
RestApiResponse *
restapi_handle_storage(RestApiRequest *req, MemoryContext resp_cxt)
{
	StorageReq	sr;
	RestApiResponse *volatile resp = NULL;
	ErrorData  *volatile edata = NULL;
	volatile bool committed = false;
	const char *target = req->target ? req->target : req->path;
	const char *q = strchr(target, '?');

	memset(&sr, 0, sizeof(sr));
	sr.req = req;
	sr.resp_cxt = resp_cxt;
	sr.sub = "";
	sr.priv = true;
	sr.route = pnstrdup(target + strlen(RESTAPI_STORAGE_PREFIX),
						(q ? q - target : (int) strlen(target)) - strlen(RESTAPI_STORAGE_PREFIX));

	maybe_gc();

	PG_TRY();
	{
		RestApiResponse *r;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, "pg_restapi: storage");
		SQL0("SET LOCAL search_path = pg_catalog, pg_temp");

		r = dispatch(&sr);
		resp = r;

		PopActiveSnapshot();
		SPI_finish();
		if (r->status_code >= 400)
			AbortCurrentTransaction();
		else
		{
			CommitTransactionCommand();
			committed = true;
		}
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(resp_cxt);
		edata = CopyErrorData();
		FlushErrorState();
		AbortCurrentTransaction();
	}
	PG_END_TRY();

	MemoryContextSwitchTo(resp_cxt);
	pgstat_report_activity(STATE_IDLE, NULL);
	cleanup_files(committed ? sr.unlink_commit : sr.unlink_abort);
	if (edata)
		resp = error_response(&sr, edata);
	return resp;
}
