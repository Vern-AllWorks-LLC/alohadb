/*-------------------------------------------------------------------------
 *
 * restapi_storage.c
 *	  File storage API at /storage/v1.
 *
 *	  Clean-room implementation written from public API documentation and
 *	  the observed behaviour of the JavaScript storage client (requests it
 *	  sends, responses it parses).
 *
 *	  Metadata lives in the "storage" schema of the pg_storage extension
 *	  (storage.buckets, storage.objects, the names client tools expect, so
 *	  access policies port over).  Every request runs in one transaction as
 *	  the authenticated role (restapi_authenticate: apikey / JWT / API key /
 *	  default role), so the row-level security policies the user wrote on
 *	  storage.objects and storage.buckets decide what it may do.  A few
 *	  lookups that need elevated rights run as the worker's own
 *	  (superuser) role, with search_path = pg_catalog: bucket
 *	  settings for uploads, public-bucket downloads, signed-URL downloads
 *	  and uploads, and the byte store itself.
 *
 *	  Bytes are stored by object id and version (a fresh UUID per write),
 *	  never under user-supplied names:
 *	    file backend:     <pg_restapi.storage_path>/<db oid>/<id[0:2]>/<id>/<version>
 *	    database backend: storage.object_blobs (object_id, version, data)
 *	    s3 backend:       key <storage_s3_prefix><db oid>/<id[0:2]>/<id>/<version>
 *	                      in pg_restapi.storage_s3_bucket (restapi_s3.c)
 *	  A write first stores the bytes (temp file, fsync, rename; or a
 *	  complete S3 PUT under the new, unique key), then commits the row;
 *	  the replaced or deleted version is removed after the commit, a new
 *	  file or S3 object is removed if the transaction aborts.  A crash (or
 *	  an unreachable S3) in between leaves an unreferenced file or S3
 *	  object, which storage.gc() (also run by the worker about once an
 *	  hour) removes; it also aborts abandoned S3 multipart uploads.  So
 *	  the database is the truth: a row never points at bytes that were not
 *	  completely written, and stray bytes are only garbage.  Binding the
 *	  path to the object id means a user who can UPDATE a row cannot point
 *	  it at another object's bytes: ids are unique.  Reads look for a
 *	  version in the file store, then the database, then S3, so changing
 *	  the backend keeps older objects readable.
 *
 *	  Image transformations (render/image, transform options) are served
 *	  by restapi_image.c after the same access checks as plain downloads.
 *
 *	  Not supported: object versioning, S3 protocol, bucket lifecycle and
 *	  analytics/vector buckets.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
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
#include <time.h>
#include <utime.h>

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
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"

#include "pg_restapi.h"
#include "restapi_image.h"
#include "restapi_multipart.h"
#include "restapi_s3.h"

/*
 * Hard link (object versions and finished uploads are immutable, so a link
 * is a copy).  Callers fall back to copying the bytes when this fails.
 */
static int
storage_hard_link(const char *from, const char *to)
{
#ifdef WIN32
	if (!CreateHardLinkA(to, from, NULL))
		return -1;
#else
	if (link(from, to) != 0)
		return -1;
#endif

	/*
	 * A link keeps the old modification time, but storage.gc() takes files
	 * older than its min_age without a committed row for orphans: mark the
	 * file as new until the row that refers to it commits.  (The source
	 * shares the inode and only becomes "newer" too, which is harmless.)
	 */
	(void) utime(to, NULL);
	return 0;
}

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
	{"s3", RESTAPI_STORAGE_BACKEND_S3, false},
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
							 "Where the Storage API stores new object bytes: file, database or s3.",
							 "\"database\" keeps them in storage.object_blobs (bytea), for small deployments; "
							 "\"s3\" in an S3-compatible bucket (pg_restapi.storage_s3_*).",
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
	restapi_s3_define_gucs();
	/* pg_restapi.storage_image_* */
	restapi_image_define_gucs();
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
#define STORAGE_GC_S3_PAGES_SQL		100 /* x 1000 keys, storage.gc() */
#define STORAGE_GC_S3_PAGES_WORKER	10	/* x 1000 keys, hourly */
#define STORAGE_TUS_MAX_UPLOADS		100 /* in progress, per role and user */
#define STORAGE_TUS_MAX_PARTS		1000	/* partial uploads in one concatenation */

/* on every storage response */
#define STORAGE_COMMON_HEADERS \
	"Access-Control-Expose-Headers: Content-Range, Content-Length, Content-Disposition, " \
	"ETag, Last-Modified, Location, Upload-Offset, Upload-Length, Upload-Defer-Length, " \
	"Upload-Concat, Tus-Resumable, Tus-Version, Tus-Max-Size, Tus-Extension\r\n" \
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

/*
 * Things to clean up after the commit or the abort (cleanup_files):
 *   "<id>/<version>"          file of an object version
 *   "upload:<id>"             chunk file of a resumable upload
 *   "s3:<key>"                S3 object
 *   "s3mpu:<key>\n<upload>"   S3 multipart upload to abort
 */
static void
remember_str(StorageReq *sr, List **list, const char *s)
{
	MemoryContext old = MemoryContextSwitchTo(sr->resp_cxt);

	*list = lappend(*list, pstrdup(s));
	MemoryContextSwitchTo(old);
}

static void
remember(StorageReq *sr, List **list, const char *id, const char *version)
{
	remember_str(sr, list, psprintf("%s/%s", id, version));
}

/* S3 keys: <prefix><db oid>/<id[0:2]>/<id>/<version> and .../uploads/<upload id> */
static char *
s3_base_key(void)
{
	return psprintf("%s%u/", restapi_s3_key_prefix(), MyDatabaseId);
}

static char *
s3_blob_key(const char *id, const char *version)
{
	if (!valid_uuid(id) || !valid_uuid(version))
		elog(ERROR, "invalid object id or version");
	return psprintf("%s%.2s/%s/%s", s3_base_key(), id, id, version);
}

static char *
s3_upload_key(const char *upload_id)
{
	if (!valid_uuid(upload_id))
		elog(ERROR, "invalid upload id");
	return psprintf("%suploads/%s", s3_base_key(), upload_id);
}

static void
remember_s3(StorageReq *sr, List **list, const char *key)
{
	remember_str(sr, list, psprintf("s3:%s", key));
}

/* Is there a file for (id, version) in the file store? */
static bool
file_version_exists(const char *id, const char *version)
{
	struct stat st;

	return file_backend_configured() && is_absolute_path(restapi_storage_path) &&
		valid_uuid(id) && valid_uuid(version) && stat(blob_file(id, version), &st) == 0;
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
	else if (restapi_storage_backend == RESTAPI_STORAGE_BACKEND_S3)
	{
		char	   *key = s3_blob_key(id, version);

		/* a unique key: nothing else refers to it until the row commits */
		remember_s3(sr, &sr->unlink_abort, key);
		(void) restapi_s3_put(key, data, len);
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
	/* neither in the database nor a file: S3 */
	if (SQL("DELETE FROM storage.object_blobs WHERE object_id = $1::uuid AND version = $2",
			id, version) == 0 &&
		restapi_s3_configured() && !file_version_exists(id, version))
		remember_s3(sr, &sr->unlink_commit, s3_blob_key(id, version));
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
	char	   *s3key;			/* s3 backend, or NULL */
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
	h->s3key = NULL;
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
	if (!found && restapi_s3_configured())
	{
		char	   *key = s3_blob_key(id, version);

		if (restapi_s3_head(key, &h->size))
		{
			h->s3key = key;
			found = true;
		}
	}
	/* report a missing configuration */
	if (!found && restapi_storage_backend == RESTAPI_STORAGE_BACKEND_FILE)
		(void) blob_root();
	if (!found && restapi_storage_backend == RESTAPI_STORAGE_BACKEND_S3)
		restapi_s3_check_ready();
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
	else if (h->s3key)
		restapi_s3_get_range(h->s3key, off, len, buf);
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
	if (h.s3key)
	{
		/* server-side copy */
		char	   *dst = s3_blob_key(new_id, new_version);

		remember_s3(sr, &sr->unlink_abort, dst);
		(void) restapi_s3_copy(h.s3key, dst, h.size);
	}
	else if (h.fd >= 0)
	{
		char	   *src = blob_file(id, version);
		char	   *dir = blob_dir(new_id);
		char	   *dst = blob_file(new_id, new_version);

		make_dirs(dir);
		remember(sr, &sr->unlink_abort, new_id, new_version);
		/* versions are immutable, so a hard link is a copy */
		if (storage_hard_link(src, dst) == 0)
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
storage_gc_local(int64 min_age)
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

/* object version key relative to s3_base_key(): "xx/<id>/<version>" */
static bool
s3_rel_version_key(const char *rel, char *id, char *ver)
{
	if (strlen(rel) != 2 + 1 + 36 + 1 + 36 || rel[2] != '/' || rel[39] != '/')
		return false;
	memcpy(id, rel + 3, 36);
	id[36] = '\0';
	memcpy(ver, rel + 40, 36);
	ver[36] = '\0';
	return valid_uuid(id) && valid_uuid(ver) && strncmp(rel, id, 2) == 0;
}

/*
 * S3 part of the garbage collection: objects under this database's key
 * prefix that no storage.objects row (or in-progress resumable upload)
 * references, and multipart uploads no resumable upload references, all
 * older than min_age.  Lists at most max_pages pages of 1000 keys.
 */
static int64
storage_gc_s3(int64 min_age, int max_pages)
{
	char	   *base = s3_base_key();
	char	   *after = NULL;
	bool		truncated = true;
	int64		removed = 0;
	char	   *age = psprintf(INT64_FORMAT, min_age);
	List	   *ups;
	ListCell   *lc;
	StringInfoData js;
	uint64		n;

	for (int page = 0; page < max_pages && truncated; page++)
	{
		List	   *ents = restapi_s3_list(base, after, 1000, &truncated);
		List	   *gone = NIL;
		bool		any = false;

		initStringInfo(&js);
		appendStringInfoChar(&js, '[');
		foreach(lc, ents)
		{
			RestApiS3Entry *e = lfirst(lc);
			const char *rel;
			char		id[37],
						ver[37];

			after = e->key;
			if (strncmp(e->key, base, strlen(base)) != 0)
				continue;
			rel = e->key + strlen(base);
			if (any)
				appendStringInfoChar(&js, ',');
			appendStringInfoString(&js, "{\"key\": ");
			escape_json(&js, e->key);
			appendStringInfoString(&js, ", \"t\": ");
			escape_json(&js, e->time);
			if (s3_rel_version_key(rel, id, ver))
				appendStringInfo(&js, ", \"oid\": \"%s\", \"ver\": \"%s\"}", id, ver);
			else if (strncmp(rel, "uploads/", 8) == 0 && valid_uuid(rel + 8))
				appendStringInfo(&js, ", \"upl\": \"%s\"}", rel + 8);
			else
			{
				/* not ours: never touched */
				appendStringInfoString(&js, ", \"skip\": true}");
			}
			any = true;
		}
		appendStringInfoChar(&js, ']');
		if (!any)
			continue;
		n = SQL("SELECT k.key FROM pg_catalog.jsonb_to_recordset($1::jsonb) "
				"AS k(key text, t timestamptz, oid uuid, ver text, upl uuid, skip boolean) "
				"WHERE k.skip IS NOT TRUE AND k.t < pg_catalog.now() - "
				"pg_catalog.make_interval(secs => $2::double precision) AND CASE "
				"WHEN k.oid IS NOT NULL THEN NOT EXISTS (SELECT 1 FROM storage.objects o "
				"  WHERE o.id = k.oid AND o.version = k.ver) "
				"  AND NOT EXISTS (SELECT 1 FROM storage.resumable_uploads r "
				"  WHERE r.object_id = k.oid AND r.version = k.ver) "
				"ELSE NOT EXISTS (SELECT 1 FROM storage.resumable_uploads r WHERE r.id = k.upl) END",
				js.data, age);
		for (uint64 i = 0; i < n; i++)
			gone = lappend(gone, V(i, 1));
		if (gone)
			restapi_s3_delete_many(gone);
		removed += list_length(gone);
	}

	/* abandoned multipart uploads */
	ups = restapi_s3_list_uploads(base, 1000);
	if (ups == NIL)
		return removed;
	initStringInfo(&js);
	appendStringInfoChar(&js, '[');
	foreach(lc, ups)
	{
		RestApiS3Entry *e = lfirst(lc);

		if (lc != list_head(ups))
			appendStringInfoChar(&js, ',');
		appendStringInfoString(&js, "{\"key\": ");
		escape_json(&js, e->key);
		appendStringInfoString(&js, ", \"uid\": ");
		escape_json(&js, e->upload_id);
		appendStringInfoString(&js, ", \"t\": ");
		escape_json(&js, e->time);
		appendStringInfoChar(&js, '}');
	}
	appendStringInfoChar(&js, ']');
	n = SQL("SELECT k.key, k.uid FROM pg_catalog.jsonb_to_recordset($1::jsonb) "
			"AS k(key text, uid text, t timestamptz) "
			"WHERE k.t < pg_catalog.now() - pg_catalog.make_interval(secs => $2::double precision) "
			"AND NOT EXISTS (SELECT 1 FROM storage.resumable_uploads r WHERE r.s3_upload_id = k.uid)",
			js.data, age);
	{
		List	   *keys = NIL;
		List	   *uids = NIL;

		for (uint64 i = 0; i < n; i++)
		{
			keys = lappend(keys, V(i, 1));
			uids = lappend(uids, V(i, 2));
		}
		for (int i = 0; i < list_length(keys); i++)
			restapi_s3_mpu_abort(list_nth(keys, i), list_nth(uids, i));
		removed += list_length(keys);
	}
	return removed;
}

/*
 * Garbage collection of the file store, storage.object_blobs and (when
 * pg_restapi.storage_s3_bucket is set) S3.
 */
static int64
storage_gc_files(int64 min_age, int max_s3_pages)
{
	int64		removed = storage_gc_local(min_age);

	if (restapi_s3_configured() && restapi_s3_available())
		removed += storage_gc_s3(min_age, max_s3_pages);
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
	removed = storage_gc_files(Max(secs, 0), STORAGE_GC_S3_PAGES_SQL);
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

/* transform: canonical image transformation the token is limited to, or NULL */
static char *
make_token_ex(const char *typ, const char *bucket, const char *name, int64 expires_in,
			  const char *owner, bool upsert, const char *transform)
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
	if (transform)
	{
		appendStringInfoString(&p, ",\"transform\":");
		escape_json(&p, transform);
	}
	appendStringInfoChar(&p, '}');
	return restapi_jwt_sign(p.data, storage_signing_key());
}

static char *
make_token(const char *typ, const char *bucket, const char *name, int64 expires_in,
		   const char *owner, bool upsert)
{
	return make_token_ex(typ, bucket, name, expires_in, owner, upsert, NULL);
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
 * Bucket settings (looked up as the worker's role)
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

/* A resumable (tus) upload: a row of storage.resumable_uploads */
typedef struct TusRow
{
	char	   *id;
	char	   *bucket;			/* NULL for partial uploads without one */
	char	   *name;
	char	   *owner;
	int64		length;			/* -1 while deferred (Upload-Defer-Length) */
	int64		offset;
	char	   *ctype;
	char	   *cc;
	char	   *umeta;
	bool		upsert;
	bool		partial;		/* Upload-Concat: partial */
	int			backend;		/* RESTAPI_STORAGE_BACKEND_* chosen at creation */
	char	   *object_id;		/* s3: the object key chosen at creation */
	char	   *version;
	char	   *s3_key;
	char	   *s3_upload_id;	/* multipart upload, NULL until the first part */
	List	   *s3_parts;		/* ETags of the uploaded parts */
	char	   *s3_etag;		/* S3 finished the upload in this request */
} TusRow;

/* Where the bytes of a new version come from */
typedef struct BlobSrc
{
	const char *data;			/* in memory ... */
	size_t		len;
	List	   *uploads;		/* ... or finished uploads (TusRow *), concatenated */
	int64		size;			/* their total size */
} BlobSrc;

static char *upload_path(const char *upload_id);

static char *
quoted_etag(const char *e)
{
	return e[0] == '"' ? pstrdup(e) : psprintf("\"%s\"", e);
}

/* MD5 of the first len bytes of an open file (quoted, like an ETag) */
static char *
md5_fd(int fd, const char *path, int64 len, char *buf, int bufsize)
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_MD5);
	uint8		d[16];
	char		hex[33];
	int64		done = 0;

	if (ctx == NULL || pg_cryptohash_init(ctx) < 0)
		elog(ERROR, "could not compute MD5");
	while (done < len)
	{
		ssize_t		n = pg_pread(fd, buf, Min(len - done, bufsize), done);

		if (n <= 0)
		{
			pg_cryptohash_free(ctx);
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not read \"%s\": %m", path)));
		}
		if (pg_cryptohash_update(ctx, (const uint8 *) buf, n) < 0)
			elog(ERROR, "could not compute MD5");
		done += n;
	}
	if (pg_cryptohash_final(ctx, d, sizeof(d)) < 0)
		elog(ERROR, "could not compute MD5");
	pg_cryptohash_free(ctx);
	for (int i = 0; i < 16; i++)
		sprintf(hex + i * 2, "%02x", d[i]);
	return psprintf("\"%s\"", hex);
}

/*
 * File backend: the chunk files of finished uploads become (id, version).
 * One whole upload is hard-linked; a concatenation is copied 1 MB at a
 * time into a temporary file, fsynced and renamed.  Returns the ETag.
 */
static char *
file_assemble(StorageReq *sr, const char *id, const char *version, BlobSrc *src)
{
	char	   *dir = blob_dir(id);
	char	   *final = blob_file(id, version);
	char	   *tmp = psprintf("%s/.tmp.%s", dir, version);
	int			bufsize = 1024 * 1024;
	char	   *buf = palloc(bufsize);
	TusRow	   *t0 = linitial(src->uploads);
	int			fd;
	ListCell   *lc;
	char	   *etag;

	make_dirs(dir);
	remember(sr, &sr->unlink_abort, id, version);
	if (list_length(src->uploads) == 1)
	{
		char	   *up = upload_path(t0->id);
		struct stat st;

		/* uploads are never written again once complete: link it */
		if (stat(up, &st) == 0 && st.st_size == t0->length && storage_hard_link(up, final) == 0)
		{
			fsync_fname(dir, true);
			fd = OpenTransientFile(final, O_RDONLY | O_NOFOLLOW | PG_BINARY);
			if (fd < 0)
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("could not open \"%s\": %m", final)));
			etag = md5_fd(fd, final, t0->length, buf, bufsize);
			CloseTransientFile(fd);
			return etag;
		}
	}

	fd = OpenTransientFile(tmp, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not create file \"%s\": %m", tmp)));
	{
		pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_MD5);
		uint8		d[16];
		char		hex[33];

		if (ctx == NULL || pg_cryptohash_init(ctx) < 0)
			elog(ERROR, "could not compute MD5");
		foreach(lc, src->uploads)
		{
			TusRow	   *t = lfirst(lc);
			char	   *up = upload_path(t->id);
			int			in = OpenTransientFile(up, O_RDONLY | O_NOFOLLOW | PG_BINARY);
			int64		done = 0;

			if (in < 0)
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("could not open \"%s\": %m", up)));
			while (done < t->length)
			{
				ssize_t		n = pg_pread(in, buf, Min(t->length - done, bufsize), done);

				if (n <= 0)
					ereport(ERROR,
							(errcode_for_file_access(),
							 errmsg("could not read \"%s\": %m", up)));
				write_all(fd, tmp, buf, n);
				if (pg_cryptohash_update(ctx, (const uint8 *) buf, n) < 0)
					elog(ERROR, "could not compute MD5");
				done += n;
			}
			CloseTransientFile(in);
		}
		if (pg_cryptohash_final(ctx, d, sizeof(d)) < 0)
			elog(ERROR, "could not compute MD5");
		pg_cryptohash_free(ctx);
		for (int i = 0; i < 16; i++)
			sprintf(hex + i * 2, "%02x", d[i]);
		etag = psprintf("\"%s\"", hex);
	}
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
	return etag;
}

/* Database backend: the chunks of finished uploads become one blob. */
static char *
db_assemble(StorageReq *sr, const char *id, const char *version, BlobSrc *src)
{
	bool		was = sr->priv;
	List	   *ids = NIL;
	ListCell   *lc;
	char	   *etag;

	foreach(lc, src->uploads)
		ids = lappend(ids, ((TusRow *) lfirst(lc))->id);
	priv_on(sr);
	if (SQL("INSERT INTO storage.object_blobs (object_id, version, data) "
			"SELECT $1::uuid, $2, COALESCE((SELECT pg_catalog.string_agg(c.data, ''::bytea "
			"ORDER BY u.ord, c.chunk_offset) "
			"FROM pg_catalog.jsonb_array_elements_text($3::jsonb) WITH ORDINALITY AS u(id, ord) "
			"JOIN storage.resumable_upload_chunks c ON c.upload_id = u.id::uuid), ''::bytea) "
			"RETURNING pg_catalog.md5(data), pg_catalog.octet_length(data)",
			id, version, json_array_of(ids)) != 1 ||
		pg_strtoint64(V(0, 2)) != src->size)
		elog(ERROR, "resumable upload data is incomplete");
	etag = psprintf("\"%s\"", V(0, 1));
	if (!was)
		priv_off(sr);
	return etag;
}

/*
 * S3 backend.  A whole upload already sits at the key chosen when it was
 * created, which normally is the object's key; otherwise (an upsert that
 * found a different object) it is copied server-side.  A concatenation of
 * partial uploads (each a finished S3 object) becomes a new multipart
 * upload: pieces of at least 5 MB are copied server-side (UploadPartCopy),
 * smaller ones are read and gathered into parts of storage_s3_part_size,
 * so at most one part is held in memory.
 */
static char *
s3_assemble(StorageReq *sr, const char *id, const char *version, BlobSrc *src)
{
	char	   *dst = s3_blob_key(id, version);
	TusRow	   *t0 = linitial(src->uploads);
	int64		part = restapi_s3_part_bytes();
	char	   *buf;
	int64		blen = 0;
	char	   *uid = NULL;
	List	   *etags = NIL;
	int			pn = 0;
	ListCell   *lc;
	char	   *etag;

	if (list_length(src->uploads) == 1 && !t0->partial)
	{
		if (strcmp(t0->s3_key, dst) == 0)
		{
			if (t0->s3_etag == NULL)
				elog(ERROR, "resumable upload is not complete");
			/* completed in this request: useless if the row is not stored */
			remember_s3(sr, &sr->unlink_abort, dst);
			return quoted_etag(t0->s3_etag);
		}
		remember_s3(sr, &sr->unlink_abort, dst);
		etag = restapi_s3_copy(t0->s3_key, dst, t0->length);
		remember_s3(sr, &sr->unlink_commit, t0->s3_key);
		return quoted_etag(etag);
	}

	remember_s3(sr, &sr->unlink_abort, dst);
	buf = palloc(part);
	foreach(lc, src->uploads)
	{
		TusRow	   *t = lfirst(lc);
		int64		off = 0;

		while (off < t->length)
		{
			if (blen == 0 && t->length - off >= S3_MIN_PART_SIZE)
			{
				int64		n = Min(t->length - off, (int64) 1024 * 1024 * 1024);

				if (uid == NULL)
				{
					uid = restapi_s3_mpu_create(dst);
					remember_str(sr, &sr->unlink_abort, psprintf("s3mpu:%s\n%s", dst, uid));
				}
				if (pn >= S3_MAX_PARTS)
					elog(ERROR, "too many S3 parts");
				etags = lappend(etags, restapi_s3_mpu_part_copy(dst, uid, ++pn, t->s3_key, off, n));
				off += n;
			}
			else
			{
				int64		take = Min(t->length - off, part - blen);

				restapi_s3_get_range(t->s3_key, off, take, buf + blen);
				blen += take;
				off += take;
				if (blen >= part)
				{
					if (uid == NULL)
					{
						uid = restapi_s3_mpu_create(dst);
						remember_str(sr, &sr->unlink_abort, psprintf("s3mpu:%s\n%s", dst, uid));
					}
					if (pn >= S3_MAX_PARTS)
						elog(ERROR, "too many S3 parts");
					etags = lappend(etags, restapi_s3_mpu_part(dst, uid, ++pn, buf, blen));
					blen = 0;
				}
			}
			CHECK_FOR_INTERRUPTS();
		}
	}
	if (uid == NULL)
	{
		/* everything fitted in one part */
		(void) restapi_s3_put(dst, buf, blen);
		return psprintf("\"%s\"", md5_hex(buf, blen));
	}
	if (blen > 0)
		etags = lappend(etags, restapi_s3_mpu_part(dst, uid, ++pn, buf, blen));
	return quoted_etag(restapi_s3_mpu_complete(dst, uid, etags));
}

/* Store the bytes of a new version; returns its ETag. */
static char *
blob_store(StorageReq *sr, const char *id, const char *version, BlobSrc *src)
{
	TusRow	   *t0;

	if (src->uploads == NIL)
	{
		blob_write(sr, id, version, src->data, src->len);
		return psprintf("\"%s\"", md5_hex(src->data, src->len));
	}
	t0 = linitial(src->uploads);
	if (t0->backend == RESTAPI_STORAGE_BACKEND_FILE)
		return file_assemble(sr, id, version, src);
	if (t0->backend == RESTAPI_STORAGE_BACKEND_DATABASE)
		return db_assemble(sr, id, version, src);
	return s3_assemble(sr, id, version, src);
}

/*
 * Write the bytes and the row for bucket/name.  Runs as the current role
 * (the request's, or the worker's for signed uploads).  owner is the sub
 * to record.  On success *id_out is the object id.
 */
static RestApiResponse *
store_object(StorageReq *sr, const char *bucket, const char *name, StoreMode mode,
			 const char *owner, BlobSrc *src, const char *mimetype,
			 const char *cache_control, const char *user_metadata,
			 const char *content_encoding, const char **id_out)
{
	char	   *old_id = NULL;
	char	   *old_version = NULL;
	char	   *id;
	char	   *version;
	char	   *etag;
	char	   *size = psprintf(INT64_FORMAT, src->uploads ? src->size : (int64) src->len);
	TusRow	   *pref = NULL;

	/* an S3 upload chose the object's key when it was created */
	if (list_length(src->uploads) == 1 &&
		((TusRow *) linitial(src->uploads))->object_id != NULL &&
		!((TusRow *) linitial(src->uploads))->partial)
		pref = linitial(src->uploads);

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
	if (pref && old_id == NULL)
	{
		bool		was = sr->priv;
		bool		taken;

		/* the id chosen then may belong to an object renamed since */
		priv_on(sr);
		taken = SQL("SELECT 1 FROM storage.objects WHERE id = $1::uuid", pref->object_id) > 0;
		if (!was)
			priv_off(sr);
		if (taken)
			pref = NULL;
	}
	id = old_id ? old_id : (pref ? pref->object_id : new_uuid());
	version = (pref && strcmp(id, pref->object_id) == 0) ? pref->version : new_uuid();
	etag = blob_store(sr, id, version, src);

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
	BlobSrc		src = {0};
	RestApiResponse *r;
	const char *id;

	if (!bucket_cfg(sr, bucket, &cfg))
		return ERR_NO_BUCKET(sr);
	if ((r = parse_upload(sr, &u)) != NULL)
		return r;
	if ((r = check_limits(sr, &cfg, u.len, u.mimetype)) != NULL)
		return r;
	src.data = u.data;
	src.len = u.len;
	r = store_object(sr, bucket, name, mode, owner, &src, u.mimetype,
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

/* Transformation parameters of the query string; NULL or a 400 response. */
static RestApiResponse *
query_transform(StorageReq *sr, RestApiImageTransform *t)
{
	RestApiRequest *req = sr->req;
	const char *err = restapi_image_parse(t, query_param(req, "width"),
										  query_param(req, "height"),
										  query_param(req, "resize"),
										  query_param(req, "quality"),
										  query_param(req, "format"));

	return err ? ERR_BAD(sr, err) : NULL;
}

/* Serve a found object transformed by t (GET or HEAD); see restapi_image.c */
static RestApiResponse *
serve_image(StorageReq *sr, ObjRow *o, const char *name, const RestApiImageTransform *t)
{
	RestApiRequest *req = sr->req;
	const char *why = restapi_image_unavailable();
	const char *accept = http_header_value(req, "Accept");
	char	   *download = query_param(req, "download");
	const char *base = strrchr(name, '/') ? strrchr(name, '/') + 1 : name;
	RestApiImageResult ir;
	StringInfoData hd;
	char	   *key;
	RestApiResponse *r;

	if (why)
		return sr_error(sr, 501, "NotSupported", why);
	key = psprintf("%u/%s/%s", MyDatabaseId, o->id ? o->id : "", o->version ? o->version : "");
	if (!restapi_image_lookup(key, t, accept, &ir))
	{
		BlobHandle	h;
		char	   *src;

		if (!blob_open(sr, o->id, o->version, &h))
			return sr_error(sr, 404, "NoSuchKey", "Object data not found");
		if (h.size > restapi_image_max_source_bytes())
		{
			blob_close(&h);
			return sr_error(sr, 413, "ImageTooLarge",
							"the object is larger than pg_restapi.storage_image_max_source_size");
		}
		src = blob_read(sr, &h, 0, h.size, CurrentMemoryContext);
		blob_close(&h);
		restapi_image_render(key, src, (size_t) h.size, t, accept, &ir);
		pfree(src);
		if (ir.status != 200)
			return sr_error(sr, ir.status, ir.code, ir.message);
	}
	initStringInfo(&hd);
	if (o->cache_control && safe_header_value(o->cache_control, 255))
		appendStringInfo(&hd, "Cache-Control: %s\r\n", o->cache_control);
	if (o->last_modified)
		appendStringInfo(&hd, "Last-Modified: %s\r\n", o->last_modified);
	appendStringInfoString(&hd, "Vary: Accept\r\n"
						   "Content-Security-Policy: default-src 'none'; sandbox\r\n");
	append_disposition(&hd, download ? "attachment" : "inline",
					   (download && download[0]) ? download : base);
	if (strcmp(req->method, "HEAD") == 0)
	{
		r = sr_resp(sr, 200, NULL, 0, ir.content_type, hd.data);
		r->body_len = (int) ir.len;	/* Content-Length without a body */
	}
	else
		r = sr_resp(sr, 200, ir.data, (int) ir.len, ir.content_type, hd.data);
	return r;
}

/* GET on an object route: plain bytes, or transformed if parameters are given */
static RestApiResponse *
serve_maybe_image(StorageReq *sr, ObjRow *o, const char *bucket, const char *name)
{
	RestApiImageTransform t;
	RestApiResponse *r;

	if (!has_transform_params(sr->req))
		return serve_object(sr, o, bucket, name);
	if ((r = query_transform(sr, &t)) != NULL)
		return r;
	return serve_image(sr, o, name, &t);
}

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
	if (strcmp(sb, db) != 0)
	{
		/* into another bucket: its size limit and types apply, as for copy */
		BucketCfg	cfg;
		char	   *size;
		char	   *mime;

		if (SQL("SELECT o.metadata->>'size', COALESCE(o.metadata->>'mimetype', 'application/octet-stream') "
				"FROM storage.objects o WHERE o.bucket_id = $1 AND o.name = $2", sb, sk) != 1)
			return ERR_NO_OBJECT(sr);
		size = V(0, 1);
		mime = V(0, 2);
		if (!bucket_cfg(sr, db, &cfg))
			return ERR_NO_BUCKET(sr);
		if ((r = check_limits(sr, &cfg, size ? strtoi64(size, NULL, 10) : 0, mime)) != NULL)
			return r;
	}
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
	char	   *transform = NULL;
	JsonbValue *tv;

	if (jb == NULL)
		return ERR_BAD(sr, "invalid JSON body");
	exp = expires_in(jb, &ok);
	if (!ok)
		return ERR_BAD(sr, "expiresIn must be a positive number of seconds");
	if ((tv = jv(jb, "transform")) != NULL && tv->type != jbvNull)
	{
		RestApiImageTransform t;
		const char *err;

		/* the transformation becomes part of the token */
		if (tv->type != jbvBinary)
			return ERR_BAD(sr, "transform must be an object");
		err = restapi_image_parse_jsonb(&t, JsonbValueToJsonb(tv));
		if (err)
			return ERR_BAD(sr, err);
		transform = restapi_image_canonical(&t);
	}
	if (jv(jb, "versionId") != NULL)
		return sr_error(sr, 400, "NotSupported", "object versioning is not supported");
	if (storage_signing_key() == NULL)
		return sr_error(sr, 500, "InternalError",
						"signed URLs need pg_restapi.jwt_secret (at least 32 characters)");
	if (SQL("SELECT 1 FROM storage.objects o WHERE o.bucket_id = $1 AND o.name = $2",
			bucket, name) != 1)
		return ERR_NO_OBJECT(sr);
	initStringInfo(&url);
	if (transform)
		appendStringInfo(&url, "/render/image/sign/%s/%s?token=%s", bucket, name,
						 make_token_ex("storage-url", bucket, name, exp, NULL, false, transform));
	else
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
 * Would the current role be allowed to INSERT bucket/name (or, with upsert
 * and an existing object, to UPDATE it)?  Tried in a subtransaction that is
 * always rolled back.  NULL if yes.
 *
 * The signed upload runs later as the worker's role, so whatever the token
 * allows must be checked here: an existing object is replaced only if the
 * signer could see and update it, as for a direct upload with upsert.
 */
static RestApiResponse *
try_insert(StorageReq *sr, const char *bucket, const char *name, bool upsert)
{
	MemoryContext oldcxt = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;
	ErrorData  *edata = NULL;
	bool		updatable = false;

	BeginInternalSubTransaction(NULL);
	PG_TRY();
	{
		/*
		 * An existing object must be visible to the signer and updatable
		 * by it (an object it cannot see counts as not updatable).
		 */
		if (upsert)
			updatable = SQL("UPDATE storage.objects SET owner = owner "
							"WHERE bucket_id = $1 AND name = $2", bucket, name) > 0;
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
	{
		if (!upsert)
			return sr_error(sr, 409, "Duplicate", "The resource already exists");
		if (!updatable)
			return sr_error(sr, 403, "AccessDenied",
							"new row violates row-level security policy (UPDATE of the existing object)");
		return NULL;
	}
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
	if (jv(claims, "transform") != NULL)
		return sr_error(sr, 400, "InvalidSignature",
						"This token is for a transformed image (/render/image/sign/)");
	if (has_transform_params(sr->req))
		return ERR_BAD(sr, "transformations of a signed URL must be signed: "
					   "pass transform to createSignedUrl");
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
		if (!fetch_objrow(OBJROW_SQL " AND EXISTS (SELECT 1 FROM storage.buckets b "
						  "WHERE b.id = o.bucket_id AND b.public)", bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_maybe_image(sr, &o, bucket, name);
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
		if (!fetch_objrow(OBJROW_SQL, bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_maybe_image(sr, &o, bucket, name);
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

		if (!fetch_objrow(OBJROW_SQL, bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_maybe_image(sr, &o, bucket, name);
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

/*
 * GET /render/image/public/{bucket}/{name}?width=...
 *     /render/image/authenticated/{bucket}/{name}?width=...
 *     /render/image/sign/{bucket}/{name}?token=...  (transform from the token)
 * Same access rules as /object/public, /object/authenticated, /object/sign.
 */
static RestApiResponse *
render_image(StorageReq *sr, const char *route)
{
	const char *rest;
	char	   *bucket;
	char	   *name;
	RestApiResponse *r;
	RestApiImageTransform t;
	ObjRow		o;

	if (!starts(route, "image/", &route))
		return sr_error(sr, 404, "NotFound", "Route not found");
	if (!METHOD_IS(sr, "GET") && !METHOD_IS(sr, "HEAD"))
		return ERR_METHOD(sr);
	if (starts(route, "public/", &rest))
	{
		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL ||
			(r = query_transform(sr, &t)) != NULL)
			return r;
		if (!fetch_objrow(OBJROW_SQL " AND EXISTS (SELECT 1 FROM storage.buckets b "
						  "WHERE b.id = o.bucket_id AND b.public)", bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_image(sr, &o, name, &t);
	}
	if (starts(route, "sign/", &rest))
	{
		Jsonb	   *claims;
		bool		bad = false;
		char	   *signed_t;
		const char *err;

		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL)
			return r;
		if ((r = check_token(sr, query_param(sr->req, "token"), "storage-url",
							 bucket, name, &claims)) != NULL)
			return r;
		signed_t = jstr(claims, "transform", &bad);
		if (bad || signed_t == NULL)
			return sr_error(sr, 400, "InvalidSignature",
							"This token does not cover an image transformation");
		if ((err = restapi_image_parse_canonical(&t, signed_t)) != NULL)
			return sr_error(sr, 400, "InvalidSignature", err);
		/* the signed transformation cannot be changed in the URL */
		if (has_transform_params(sr->req))
		{
			RestApiImageTransform q;

			if ((r = query_transform(sr, &q)) != NULL)
				return r;
			if (strcmp(restapi_image_canonical(&q), signed_t) != 0)
				return sr_error(sr, 400, "InvalidSignature",
								"The transformation does not match the signed URL");
		}
		priv_on(sr);
		if (!fetch_objrow(OBJROW_SQL, bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_image(sr, &o, name, &t);
	}
	if (starts(route, "authenticated/", &rest))
	{
		if ((r = sr_auth(sr)) != NULL)
			return r;
		if ((r = split_object(sr, rest, &bucket, &name, true)) != NULL ||
			(r = query_transform(sr, &t)) != NULL)
			return r;
		if (!fetch_objrow(OBJROW_SQL, bucket, name, &o))
			return ERR_NO_OBJECT(sr);
		return serve_image(sr, &o, name, &t);
	}
	return sr_error(sr, 404, "NotFound", "Route not found");
}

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
		return render_image(sr, rest);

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
 * TUS resumable uploads (tus.io protocol 1.0.0; extensions creation,
 * creation-defer-length, termination and concatenation)
 *
 *   POST   /upload/resumable          Upload-Length or Upload-Defer-Length: 1,
 *          Upload-Metadata (bucketName, objectName, contentType, cacheControl,
 *          metadata), x-upsert -> 201, Location: .../upload/resumable/<id>
 *          With Upload-Concat: partial the upload is a part that never
 *          becomes an object by itself (bucketName/objectName optional);
 *          Upload-Concat: final;<url> <url>... creates the object from
 *          finished partial uploads (no Upload-Length, no PATCH).
 *   HEAD   /upload/resumable/<id>     -> Upload-Offset, Upload-Length (or
 *          Upload-Defer-Length: 1), Upload-Concat: partial
 *   PATCH  /upload/resumable/<id>     Upload-Offset, application/offset+octet-stream,
 *          Upload-Length once known -> 204, Upload-Offset; the last chunk
 *          creates the object
 *   DELETE /upload/resumable/<id>     -> 204
 *
 * State lives in storage.resumable_uploads; the bytes collect in the
 * backend chosen at creation: a file <storage_path>/<db oid>/uploads/<id>
 * (file), rows of storage.resumable_upload_chunks (database), or an S3
 * multipart upload whose parts are sent as the chunks arrive (s3; a tail
 * below S3's 5 MB part minimum waits in resumable_upload_chunks until it
 * fills a part or the upload ends).  Every request must authenticate as
 * the role and user that created the upload; the object is created as
 * that role, so storage.objects policies apply.  Partial uploads that name
 * no bucket are checked against the global size limit only, and the final
 * upload against the bucket and the policies.  Each role and user may
 * have STORAGE_TUS_MAX_UPLOADS uploads in progress.  Each chunk is one
 * HTTP request, so it is limited by the body limit, but the object may be
 * as large as pg_restapi.storage_max_file_size.
 * ---------------------------------------------------------------- */

#define TUS_HEADERS \
	"Tus-Resumable: 1.0.0\r\nTus-Version: 1.0.0\r\n" \
	"Tus-Extension: creation,creation-defer-length,termination,concatenation\r\n"

static char *
upload_dir(void)
{
	return psprintf("%s/uploads", blob_root());
}

static char *
upload_path(const char *upload_id)
{
	if (!valid_uuid(upload_id))
		elog(ERROR, "invalid upload id");
	return psprintf("%s/%s", upload_dir(), upload_id);
}

static RestApiResponse *
tus_resp(StorageReq *sr, int status, const char *extra)
{
	return sr_resp(sr, status, NULL, 0, NULL,
				   psprintf("%sTus-Max-Size: " INT64_FORMAT "\r\nCache-Control: no-store\r\n%s",
							TUS_HEADERS, STORAGE_MAX_FILE_BYTES(), extra ? extra : ""));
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

/* a non-negative decimal header value */
static bool
parse_length(const char *s, int64 *out)
{
	char	   *end;

	if (s == NULL || !isdigit((unsigned char) s[0]))
		return false;
	errno = 0;
	*out = strtoi64(s, &end, 10);
	return errno == 0 && *end == '\0' && *out >= 0;
}

/* largest object an upload may become (bucket limit, if known) */
static int64
tus_limit(BucketCfg *cfg)
{
	int64		limit = STORAGE_MAX_FILE_BYTES();

	if (cfg && cfg->size_limit > 0 && cfg->size_limit < limit)
		limit = cfg->size_limit;
	return limit;
}

/*
 * Partial uploads that name no bucket are not checked against any policy
 * until the final upload, so together they may hold at most
 * storage_max_file_size per role and user (enough for one object).
 * NULL if `more` bytes fit, besides those of upload `except`.
 */
static RestApiResponse *
tus_check_unbound(StorageReq *sr, const char *except, int64 more)
{
	int64		used;

	priv_on(sr);
	SQL("SELECT COALESCE(pg_catalog.sum(COALESCE(upload_length, upload_offset)), 0) "
		"FROM storage.resumable_uploads WHERE role = $1 AND COALESCE(owner_id, '') = $2 "
		"AND is_partial AND bucket_id IS NULL AND id::text <> COALESCE($3, '') "
		"AND created_at > pg_catalog.now() - interval '1 day'",
		sr->role, sr->sub, except);
	used = pg_strtoint64(V(0, 1));
	priv_off(sr);
	if (used + more > STORAGE_MAX_FILE_BYTES())
		return sr_error(sr, 413, "EntityTooLarge",
						"partial uploads without a bucket exceed the maximum object size together");
	return NULL;
}

static const char *
backend_name(int b)
{
	return b == RESTAPI_STORAGE_BACKEND_S3 ? "s3" :
		b == RESTAPI_STORAGE_BACKEND_DATABASE ? "database" : "file";
}

#define TUS_COLS \
	"id::text, bucket_id, name, COALESCE(owner_id, ''), upload_length, upload_offset, " \
	"content_type, cache_control, user_metadata::text, upsert, is_partial, backend, " \
	"object_id::text, version, s3_key, s3_upload_id, pg_catalog.array_to_string(s3_parts, E'\\n')"

/* the upload, if it belongs to the request's role and sub; locked */
static bool
tus_fetch(StorageReq *sr, const char *id, TusRow *t)
{
	bool		found = false;

	memset(t, 0, sizeof(*t));
	priv_on(sr);
	if (SQL("SELECT " TUS_COLS " FROM storage.resumable_uploads WHERE id = $1::uuid AND role = $2 "
			"AND COALESCE(owner_id, '') = $3 AND created_at > pg_catalog.now() - interval '1 day' "
			"FOR UPDATE", id, sr->role, sr->sub) == 1)
	{
		char	   *b;
		char	   *parts;

		found = true;
		t->id = V(0, 1);
		t->bucket = V(0, 2);
		t->name = V(0, 3);
		t->owner = V(0, 4);
		t->length = V(0, 5) ? pg_strtoint64(V(0, 5)) : -1;
		t->offset = pg_strtoint64(V(0, 6));
		t->ctype = V(0, 7);
		t->cc = V(0, 8);
		t->umeta = V(0, 9);
		t->upsert = strcmp(V(0, 10), "t") == 0;
		t->partial = strcmp(V(0, 11), "t") == 0;
		b = V(0, 12);
		t->backend = strcmp(b, "s3") == 0 ? RESTAPI_STORAGE_BACKEND_S3 :
			strcmp(b, "database") == 0 ? RESTAPI_STORAGE_BACKEND_DATABASE :
			RESTAPI_STORAGE_BACKEND_FILE;
		t->object_id = V(0, 13);
		t->version = V(0, 14);
		t->s3_key = V(0, 15);
		t->s3_upload_id = V(0, 16);
		parts = V(0, 17);
		if (parts && parts[0])
		{
			char	   *save;

			for (char *tok = strtok_r(parts, "\n", &save); tok; tok = strtok_r(NULL, "\n", &save))
				t->s3_parts = lappend(t->s3_parts, tok);
		}
	}
	priv_off(sr);
	return found;
}

/* write back offset, length and S3 progress */
static void
tus_save(StorageReq *sr, TusRow *t)
{
	priv_on(sr);
	SQL("UPDATE storage.resumable_uploads SET upload_length = $2::bigint, upload_offset = $3::bigint, "
		"s3_upload_id = $4, s3_parts = ARRAY(SELECT pg_catalog.jsonb_array_elements_text($5::jsonb)) "
		"WHERE id = $1::uuid",
		t->id, t->length >= 0 ? psprintf(INT64_FORMAT, t->length) : NULL,
		psprintf(INT64_FORMAT, t->offset), t->s3_upload_id, json_array_of(t->s3_parts));
	priv_off(sr);
}

/* append a chunk row (database backend; S3 tails); runs privileged */
static void
chunk_insert(StorageReq *sr, const char *upload_id, int64 off, const char *data, size_t len)
{
	bytea	   *b = palloc(len + VARHDRSZ);
	Oid			types[3] = {TEXTOID, INT8OID, BYTEAOID};
	Datum		vals[3];

	SET_VARSIZE(b, len + VARHDRSZ);
	memcpy(VARDATA(b), data, len);
	vals[0] = CStringGetTextDatum(upload_id);
	vals[1] = Int64GetDatum(off);
	vals[2] = PointerGetDatum(b);
	priv_on(sr);
	if (SPI_execute_with_args("INSERT INTO storage.resumable_upload_chunks (upload_id, chunk_offset, data) "
							  "VALUES ($1::uuid, $2, $3)", 3, types, vals, NULL, false, 0) < 0)
		elog(ERROR, "could not store upload data");
	priv_off(sr);
	pfree(b);
}

/* all chunk rows of an upload, concatenated; runs privileged */
static char *
chunks_load(StorageReq *sr, const char *upload_id, int64 *len)
{
	bool		isnull;
	bytea	   *b;
	char	   *out;

	priv_on(sr);
	if (SQL("SELECT COALESCE(pg_catalog.string_agg(data, ''::bytea ORDER BY chunk_offset), ''::bytea) "
			"FROM storage.resumable_upload_chunks WHERE upload_id = $1::uuid", upload_id) != 1)
		elog(ERROR, "could not read upload data");
	b = DatumGetByteaPP(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
	*len = isnull ? 0 : VARSIZE_ANY_EXHDR(b);
	out = palloc(*len + 1);
	if (*len > 0)
		memcpy(out, VARDATA_ANY(b), *len);
	priv_off(sr);
	return out;
}

/*
 * S3: take a chunk.  Once the waiting tail plus the chunk reach 5 MB (or
 * the upload ends) they are sent as the next part of the multipart
 * upload; a whole upload that never filled a part is one PutObject.
 * When completing, the object (s3_key) is finished and t->s3_etag set.
 * A failed request leaves the row as it was, so the client's retry sends
 * the same part number again, which replaces the part.
 */
static RestApiResponse *
tus_s3_append(StorageReq *sr, TusRow *t, const char *data, size_t len, bool completing)
{
	int64		plen;
	char	   *pend = chunks_load(sr, t->id, &plen);
	int64		total = plen + (int64) len;
	const char *buf = data;

	if (!completing && total < S3_MIN_PART_SIZE)
	{
		if (len > 0)
			chunk_insert(sr, t->id, t->offset, data, len);
		return NULL;
	}
	if (plen > 0)
	{
		char	   *b = palloc(total + 1);

		memcpy(b, pend, plen);
		if (len > 0)
			memcpy(b + plen, data, len);
		buf = b;
	}
	if (t->s3_upload_id == NULL && completing)
		t->s3_etag = restapi_s3_put(t->s3_key, buf ? buf : "", total);
	else
	{
		if (total > 0)
		{
			if (list_length(t->s3_parts) >= S3_MAX_PARTS)
				return sr_error(sr, 413, "EntityTooLarge",
								"too many chunks for one upload: send larger chunks");
			if (t->s3_upload_id == NULL)
				t->s3_upload_id = restapi_s3_mpu_create(t->s3_key);
			t->s3_parts = lappend(t->s3_parts,
								  restapi_s3_mpu_part(t->s3_key, t->s3_upload_id,
													  list_length(t->s3_parts) + 1, buf, total));
		}
		if (completing)
			t->s3_etag = restapi_s3_mpu_complete(t->s3_key, t->s3_upload_id, t->s3_parts);
	}
	if (plen > 0)
	{
		priv_on(sr);
		SQL("DELETE FROM storage.resumable_upload_chunks WHERE upload_id = $1::uuid", t->id);
		priv_off(sr);
	}
	return NULL;
}

/*
 * The upload is gone (finished, consumed by a concatenation, or
 * terminated): drop its row and, after the commit, its bytes.
 */
static void
tus_drop(StorageReq *sr, TusRow *t)
{
	bool		complete = t->length >= 0 && t->offset == t->length;

	priv_on(sr);
	SQL("DELETE FROM storage.resumable_uploads WHERE id = $1::uuid", t->id);
	priv_off(sr);
	if (t->backend == RESTAPI_STORAGE_BACKEND_FILE)
		remember_str(sr, &sr->unlink_commit, psprintf("upload:%s", t->id));
	else if (t->backend == RESTAPI_STORAGE_BACKEND_S3)
	{
		if (!complete && t->s3_upload_id)
			remember_str(sr, &sr->unlink_commit, psprintf("s3mpu:%s\n%s", t->s3_key, t->s3_upload_id));
		if (t->partial && complete)
			remember_s3(sr, &sr->unlink_commit, t->s3_key);
	}
	/* database: the chunk rows go with the row (ON DELETE CASCADE) */
}

/* Last chunk in: the upload becomes the object. */
static RestApiResponse *
tus_finish(StorageReq *sr, TusRow *t)
{
	BucketCfg	cfg;
	BlobSrc		src = {0};
	RestApiResponse *r;
	const char *id;

	if (!bucket_cfg(sr, t->bucket, &cfg))
		return ERR_NO_BUCKET(sr);
	if ((r = check_limits(sr, &cfg, t->length, t->ctype)) != NULL)
		return r;
	src.uploads = list_make1(t);
	src.size = t->length;
	r = store_object(sr, t->bucket, t->name, t->upsert ? STORE_UPSERT : STORE_INSERT,
					 t->owner, &src, t->ctype, t->cc, t->umeta, NULL, &id);
	if (r)
		return r;
	tus_drop(sr, t);
	return NULL;
}

/* metadata common to normal and final uploads; NULL if valid */
typedef struct TusMeta
{
	char	   *bucket;
	char	   *name;
	char	   *ctype;
	char	   *cc;
	char	   *umeta;
} TusMeta;

static RestApiResponse *
tus_parse_meta(StorageReq *sr, TusMeta *m, bool name_required)
{
	char	   *meta = http_header_value(sr->req, "Upload-Metadata");

	m->bucket = tus_meta(meta, "bucketName");
	m->name = tus_meta(meta, "objectName");
	m->ctype = tus_meta(meta, "contentType");
	m->cc = tus_meta(meta, "cacheControl");
	m->umeta = tus_meta(meta, "metadata");
	if (m->bucket || m->name || name_required)
	{
		if (m->bucket == NULL || m->name == NULL)
			return ERR_BAD(sr, "Upload-Metadata must contain bucketName and objectName");
		if (!valid_bucket_id(m->bucket))
			return ERR_BAD(sr, "invalid bucket id");
		if (!valid_object_name(m->name))
			return sr_error(sr, 400, "InvalidKey", psprintf("Invalid key: %s", m->name));
	}
	if (m->ctype == NULL || m->ctype[0] == '\0')
		m->ctype = "application/octet-stream";
	if (mime_base(m->ctype) == NULL)
		return ERR_BAD(sr, "invalid content type");
	m->cc = cache_control_value(m->cc && m->cc[0] ? m->cc : "no-cache");
	if (!safe_header_value(m->cc, 255))
		return ERR_BAD(sr, "invalid cache control value");
	if (m->umeta && !valid_json_object(m->umeta))
		return ERR_BAD(sr, "metadata must be a JSON object");
	return NULL;
}

static RestApiResponse *
tus_created(StorageReq *sr, const char *id, int64 offset)
{
	char	   *host = http_header_value(sr->req, "Host");
	char	   *fwd = http_header_value(sr->req, "X-Forwarded-Proto");
	const char *proto = (sr->req->tls || (fwd && strcmp(fwd, "https") == 0)) ? "https" : "http";

	if (host == NULL || !safe_header_value(host, 255) || strchr(host, ' '))
		host = "localhost";
	return tus_resp(sr, 201, psprintf("Location: %s://%s/storage/v1/upload/resumable/%s\r\n"
									  "Upload-Offset: " INT64_FORMAT "\r\n", proto, host, id, offset));
}

/* POST with Upload-Concat: final;<urls>: build the object from partial uploads */
static RestApiResponse *
tus_concat(StorageReq *sr, const char *urls)
{
	TusMeta		m;
	RestApiResponse *r;
	bool		upsert = header_true(sr->req, "x-upsert");
	List	   *parts = NIL;
	char	   *copy = pstrdup(urls);
	char	   *save;
	int64		total = 0;
	BucketCfg	cfg;
	BlobSrc		src = {0};
	const char *oid;
	ListCell   *lc;

	if (http_header_value(sr->req, "Upload-Length") || http_header_value(sr->req, "Upload-Defer-Length"))
		return ERR_BAD(sr, "a final upload takes no Upload-Length: it is the sum of its parts");
	if ((r = tus_parse_meta(sr, &m, true)) != NULL)
		return r;
	for (char *tok = strtok_r(copy, " ", &save); tok; tok = strtok_r(NULL, " ", &save))
	{
		char	   *seg = strrchr(tok, '/') ? strrchr(tok, '/') + 1 : tok;
		TusRow	   *p = palloc0(sizeof(TusRow));

		if (!valid_uuid(seg))
			return ERR_BAD(sr, "Upload-Concat: final needs the URLs of partial uploads");
		if (list_length(parts) >= STORAGE_TUS_MAX_PARTS)
			return ERR_BAD(sr, "too many partial uploads");
		if (!tus_fetch(sr, seg, p))
			return sr_error(sr, 404, "NotFound", psprintf("Upload not found: %s", seg));
		if (!p->partial)
			return ERR_BAD(sr, psprintf("upload %s is not a partial upload", seg));
		if (p->length < 0 || p->offset != p->length)
			return ERR_BAD(sr, psprintf("partial upload %s is not complete", seg));
		if (parts && p->backend != ((TusRow *) linitial(parts))->backend)
			return ERR_BAD(sr, "partial uploads use different storage backends");
		total += p->length;
		if (total > STORAGE_MAX_FILE_BYTES())
			return sr_error(sr, 413, "EntityTooLarge", "The object exceeded the maximum allowed size");
		parts = lappend(parts, p);
	}
	if (parts == NIL)
		return ERR_BAD(sr, "Upload-Concat: final needs the URLs of partial uploads");
	if (!bucket_cfg(sr, m.bucket, &cfg))
		return ERR_NO_BUCKET(sr);
	if ((r = check_limits(sr, &cfg, total, m.ctype)) != NULL)
		return r;
	src.uploads = parts;
	src.size = total;
	r = store_object(sr, m.bucket, m.name, upsert ? STORE_UPSERT : STORE_INSERT, sr->sub, &src,
					 m.ctype, m.cc, m.umeta, NULL, &oid);
	if (r)
		return r;
	foreach(lc, parts)
	{
		TusRow	   *p = lfirst(lc);
		bool		seen = false;

		/* the same part may be listed twice */
		for (ListCell *l2 = list_head(parts); l2 != lc; l2 = lnext(parts, l2))
			if (strcmp(((TusRow *) lfirst(l2))->id, p->id) == 0)
				seen = true;
		if (!seen)
			tus_drop(sr, p);
	}
	return tus_created(sr, new_uuid(), total);
}

static RestApiResponse *
tus_create(StorageReq *sr)
{
	char	   *concat = http_header_value(sr->req, "Upload-Concat");
	char	   *len_h = http_header_value(sr->req, "Upload-Length");
	char	   *defer_h = http_header_value(sr->req, "Upload-Defer-Length");
	bool		upsert = header_true(sr->req, "x-upsert");
	bool		partial = false;
	TusMeta		m;
	TusRow		t;
	int64		length = -1;
	BucketCfg	cfg;
	RestApiResponse *r;

	if (concat)
	{
		if (strncmp(concat, "final;", 6) == 0)
			return tus_concat(sr, concat + 6);
		if (strcmp(concat, "partial") != 0)
			return ERR_BAD(sr, "Upload-Concat must be partial or final;<urls>");
		partial = true;
	}
	if (len_h && defer_h)
		return ERR_BAD(sr, "send either Upload-Length or Upload-Defer-Length");
	if (len_h)
	{
		if (!parse_length(len_h, &length))
			return ERR_BAD(sr, "invalid Upload-Length");
	}
	else if (defer_h == NULL || strcmp(defer_h, "1") != 0)
		return ERR_BAD(sr, "Upload-Length (or Upload-Defer-Length: 1) is required");
	if ((r = tus_parse_meta(sr, &m, !partial)) != NULL)
		return r;
	if (m.bucket)
	{
		if (!bucket_cfg(sr, m.bucket, &cfg))
			return ERR_NO_BUCKET(sr);
		if ((r = check_limits(sr, &cfg, Max(length, 0), m.ctype)) != NULL)
			return r;
		if ((r = try_insert(sr, m.bucket, m.name, upsert)) != NULL)
			return r;
	}
	else if (length > STORAGE_MAX_FILE_BYTES())
		return sr_error(sr, 413, "EntityTooLarge", "The object exceeded the maximum allowed size");
	else if ((r = tus_check_unbound(sr, NULL, Max(length, 0))) != NULL)
		return r;

	memset(&t, 0, sizeof(t));
	t.id = new_uuid();
	t.bucket = m.bucket;
	t.name = m.name;
	t.owner = sr->sub;
	t.length = length;
	t.ctype = m.ctype;
	t.cc = m.cc;
	t.umeta = m.umeta;
	t.upsert = upsert;
	t.partial = partial;
	t.backend = restapi_storage_backend;

	priv_on(sr);
	if (SQL("SELECT pg_catalog.count(*) >= $3::int FROM storage.resumable_uploads "
			"WHERE role = $1 AND COALESCE(owner_id, '') = $2 "
			"AND created_at > pg_catalog.now() - interval '1 day'",
			sr->role, sr->sub, psprintf("%d", STORAGE_TUS_MAX_UPLOADS)) == 1 &&
		strcmp(V(0, 1), "t") == 0)
	{
		priv_off(sr);
		return sr_error(sr, 429, "TooManyUploads",
						"too many resumable uploads in progress: finish or terminate some");
	}

	/* where the bytes will collect */
	if (t.backend == RESTAPI_STORAGE_BACKEND_FILE)
	{
		char	   *path = upload_path(t.id);
		int			fd;

		make_dirs(upload_dir());
		fd = OpenTransientFile(path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | PG_BINARY);
		if (fd < 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not create file \"%s\": %m", path)));
		CloseTransientFile(fd);
		remember_str(sr, &sr->unlink_abort, psprintf("upload:%s", t.id));
	}
	else if (t.backend == RESTAPI_STORAGE_BACKEND_S3)
	{
		restapi_s3_check_ready();
		if (partial)
			t.s3_key = s3_upload_key(t.id);
		else
		{
			/* the object's key, so finishing needs no copy */
			if (upsert && SQL("SELECT id::text FROM storage.objects WHERE bucket_id = $1 AND name = $2",
							  m.bucket, m.name) == 1)
				t.object_id = V(0, 1);
			else
				t.object_id = new_uuid();
			t.version = new_uuid();
			t.s3_key = s3_blob_key(t.object_id, t.version);
		}
	}
	SQL("INSERT INTO storage.resumable_uploads (id, bucket_id, name, role, owner_id, "
		"upload_length, content_type, cache_control, user_metadata, upsert, is_partial, backend, "
		"object_id, version, s3_key) "
		"VALUES ($1::uuid, $2, $3, $4, NULLIF($5, ''), $6::bigint, $7, $8, $9::jsonb, $10::boolean, "
		"$11::boolean, $12, $13::uuid, $14, $15)",
		t.id, t.bucket, t.name, sr->role, sr->sub,
		length >= 0 ? psprintf(INT64_FORMAT, length) : NULL, t.ctype, t.cc, t.umeta,
		upsert ? "true" : "false", partial ? "true" : "false", backend_name(t.backend),
		t.object_id, t.version, t.s3_key);
	priv_off(sr);

	/* an empty upload is complete at once */
	if (length == 0)
	{
		if (t.backend == RESTAPI_STORAGE_BACKEND_S3 &&
			(r = tus_s3_append(sr, &t, "", 0, true)) != NULL)
			return r;
		if (!partial && (r = tus_finish(sr, &t)) != NULL)
			return r;
	}
	return tus_created(sr, t.id, 0);
}

static RestApiResponse *
tus_patch(StorageReq *sr, TusRow *t)
{
	char	   *off_h = http_header_value(sr->req, "Upload-Offset");
	char	   *ct = http_header_value(sr->req, "Content-Type");
	char	   *len_h = http_header_value(sr->req, "Upload-Length");
	int64		blen = sr->req->body_len;
	int64		off;
	int64		limit;
	bool		completing;
	BucketCfg	cfg;
	RestApiResponse *r;

	if (ct == NULL || pg_strcasecmp(ct, "application/offset+octet-stream") != 0)
		return sr_error(sr, 415, "InvalidRequest", "Content-Type must be application/offset+octet-stream");
	if (off_h == NULL)
		return ERR_BAD(sr, "Upload-Offset is required");
	if (!parse_length(off_h, &off) || off != t->offset)
		return sr_error(sr, 409, "InvalidRequest", "Upload-Offset does not match the upload");
	if (t->length >= 0 && t->offset == t->length)
	{
		/* only a finished partial upload is left behind */
		if (blen > 0 || (len_h && strcmp(len_h, psprintf(INT64_FORMAT, t->length)) != 0))
			return ERR_BAD(sr, "the upload is complete");
		return tus_resp(sr, 204, psprintf("Upload-Offset: " INT64_FORMAT "\r\n", t->offset));
	}
	if (t->bucket)
	{
		if (!bucket_cfg(sr, t->bucket, &cfg))
			return ERR_NO_BUCKET(sr);
		limit = tus_limit(&cfg);
	}
	else
		limit = tus_limit(NULL);
	if (len_h)
	{
		int64		newlen;

		if (!parse_length(len_h, &newlen))
			return ERR_BAD(sr, "invalid Upload-Length");
		if (t->length >= 0 && newlen != t->length)
			return ERR_BAD(sr, "Upload-Length cannot change");
		if (newlen > limit)
			return sr_error(sr, 413, "EntityTooLarge", "The object exceeded the maximum allowed size");
		if (newlen < t->offset)
			return ERR_BAD(sr, "Upload-Length is smaller than the data already uploaded");
		t->length = newlen;
	}
	if (t->length >= 0 && blen > t->length - t->offset)
		return sr_error(sr, 413, "EntityTooLarge", "chunk exceeds Upload-Length");
	if (t->offset + blen > limit)
		return sr_error(sr, 413, "EntityTooLarge", "The object exceeded the maximum allowed size");
	if (t->bucket == NULL &&
		(r = tus_check_unbound(sr, t->id, t->length >= 0 ? t->length : t->offset + blen)) != NULL)
		return r;
	completing = t->length >= 0 && t->offset + blen == t->length;

	if (t->backend == RESTAPI_STORAGE_BACKEND_FILE)
	{
		char	   *path = upload_path(t->id);
		int			fd;
		struct stat st;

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
		if (blen > 0)
			write_all(fd, path, sr->req->body, blen);
		if (pg_fsync(fd) != 0)
		{
			CloseTransientFile(fd);
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not fsync \"%s\": %m", path)));
		}
		CloseTransientFile(fd);
	}
	else if (t->backend == RESTAPI_STORAGE_BACKEND_DATABASE)
	{
		if (blen > 0)
			chunk_insert(sr, t->id, t->offset, sr->req->body, blen);
	}
	else if ((r = tus_s3_append(sr, t, sr->req->body ? sr->req->body : "", blen, completing)) != NULL)
		return r;
	t->offset += blen;
	tus_save(sr, t);
	if (completing && !t->partial && (r = tus_finish(sr, t)) != NULL)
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
	if (rest[0] == '\0' || strcmp(rest, "/") == 0)
		return METHOD_IS(sr, "POST") ? tus_create(sr) : ERR_METHOD(sr);
	if (rest[0] != '/' || !valid_uuid(rest + 1))
		return sr_error(sr, 404, "NotFound", "Upload not found");
	id = pstrdup(rest + 1);
	if (!tus_fetch(sr, id, &t))
		return sr_error(sr, 404, "NotFound", "Upload not found");
	if (METHOD_IS(sr, "HEAD"))
		return tus_resp(sr, 200, psprintf("Upload-Offset: " INT64_FORMAT "\r\n%s%s",
										  t.offset,
										  t.length >= 0 ? psprintf("Upload-Length: " INT64_FORMAT "\r\n", t.length)
										  : "Upload-Defer-Length: 1\r\n",
										  t.partial ? "Upload-Concat: partial\r\n" : ""));
	if (METHOD_IS(sr, "PATCH"))
		return tus_patch(sr, &t);
	if (METHOD_IS(sr, "DELETE"))
	{
		tus_drop(sr, &t);
		return tus_resp(sr, 204, NULL);
	}
	return ERR_METHOD(sr);
}

/* ----------------------------------------------------------------
 * Transaction wrapper
 * ---------------------------------------------------------------- */

/* log a caught error (S3 cleanup is best effort: storage.gc() retries) */
static void
log_cleanup_error(MemoryContext cxt, const char *what)
{
	ErrorData  *edata;

	MemoryContextSwitchTo(cxt);
	edata = CopyErrorData();
	FlushErrorState();
	ereport(LOG,
			(errmsg("pg_restapi storage: could not %s (storage.gc() will retry): %s",
					what, edata->message ? edata->message : "error")));
	FreeErrorData(edata);
}

/*
 * Remove what remember_str() collected (see there).  Outside any
 * transaction.  S3 is skipped when the request failed because S3 could
 * not be reached: storage.gc() collects those leftovers later.
 */
static void
cleanup_files(List *l, bool s3_reachable)
{
	MemoryContext cxt = CurrentMemoryContext;
	List	   *s3keys = NIL;
	List	   *mpus = NIL;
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
					(void) unlink(upload_path(s + 7));
				}
				PG_CATCH();
				{
					MemoryContextSwitchTo(cxt);
					FlushErrorState();
				}
				PG_END_TRY();
			}
		}
		else if (strncmp(s, "s3:", 3) == 0)
			s3keys = lappend(s3keys, (char *) s + 3);
		else if (strncmp(s, "s3mpu:", 6) == 0)
			mpus = lappend(mpus, (char *) s + 6);
		else
			file_unlink(s);
	}
	if ((s3keys != NIL || mpus != NIL) && s3_reachable)
	{
		/* hashing (OpenSSL contexts) needs a resource owner */
		ResourceOwner save = CurrentResourceOwner;
		ResourceOwner owner = ResourceOwnerCreate(NULL, "pg_restapi storage cleanup");

		CurrentResourceOwner = owner;
		foreach(lc, mpus)
		{
			const char *s = lfirst(lc);
			const char *nl = strchr(s, '\n');

			if (nl == NULL)
				continue;
			PG_TRY();
			{
				restapi_s3_mpu_abort(pnstrdup(s, nl - s), nl + 1);
			}
			PG_CATCH();
			{
				log_cleanup_error(cxt, "abort an S3 multipart upload");
			}
			PG_END_TRY();
		}
		if (s3keys != NIL)
		{
			PG_TRY();
			{
				restapi_s3_delete_many(s3keys);
			}
			PG_CATCH();
			{
				log_cleanup_error(cxt, "remove S3 objects");
			}
			PG_END_TRY();
		}
		CurrentResourceOwner = save;
		ResourceOwnerRelease(owner, RESOURCE_RELEASE_BEFORE_LOCKS, false, true);
		ResourceOwnerRelease(owner, RESOURCE_RELEASE_LOCKS, false, true);
		ResourceOwnerRelease(owner, RESOURCE_RELEASE_AFTER_LOCKS, false, true);
		ResourceOwnerDelete(owner);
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
	if (edata->sqlerrcode == ERRCODE_CONNECTION_FAILURE)
	{
		/* S3 unreachable, timed out or 5xx: retryable */
		ereport(LOG,
				(errmsg("pg_restapi storage: %s %s: %s", sr->req->method, sr->route,
						edata->message ? edata->message : "error")));
		return sr_error(sr, 503, "StorageUnavailable",
						"the object store is unavailable, try again later");
	}
	if (edata->sqlerrcode == ERRCODE_FEATURE_NOT_SUPPORTED)
		return sr_error(sr, 501, "NotSupported", edata->message);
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

/*
 * Opportunistic orphan collection, about once an hour, in its own
 * transaction.  With several HTTP workers one of them claims each hour.
 */
static void
maybe_gc(void)
{
	TimestampTz now = GetCurrentTimestamp();
	MemoryContext outer = CurrentMemoryContext;

	if (!restapi_storage_gc_claim(now, STORAGE_GC_INTERVAL_SECS))
		return;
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
			{
				MemoryContext old = MemoryContextSwitchTo(outer);

				gone = lappend(gone, psprintf("upload:%s", V(i, 1)));
				MemoryContextSwitchTo(old);
			}
			n = storage_gc_files(STORAGE_GC_INTERVAL_SECS, STORAGE_GC_S3_PAGES_WORKER);
			PopActiveSnapshot();
			SPI_finish();
			CommitTransactionCommand();
			cleanup_files(gone, false);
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
		MemoryContextSwitchTo(outer);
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
	cleanup_files(committed ? sr.unlink_commit : sr.unlink_abort,
				  edata == NULL || edata->sqlerrcode != ERRCODE_CONNECTION_FAILURE);
	if (edata)
		resp = error_response(&sr, edata);
	return resp;
}
