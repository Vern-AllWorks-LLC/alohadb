/*-------------------------------------------------------------------------
 *
 * restapi_s3.c
 *	  Minimal S3 client for the Storage API's "s3" byte backend: AWS
 *	  Signature Version 4 (implemented here, on src/common's SHA-256 and
 *	  HMAC) over libcurl.  Works with AWS S3 and S3-compatible stores
 *	  (MinIO, Cloudflare R2, Ceph RGW, ...).
 *
 *	  Written from the public Amazon S3 API reference and the Signature
 *	  Version 4 documentation.
 *
 *	  Every request is bounded: pg_restapi.storage_s3_timeout for the
 *	  whole transfer (connect: at most 10 s), response bodies of known
 *	  size go straight into the caller's buffer and others are capped,
 *	  redirects are not followed, only http and https are allowed, and a
 *	  pending shutdown aborts the transfer.  Secrets never appear in
 *	  messages.
 *
 *	  libcurl is optional at build time (USE_RESTAPI_CURL); without it
 *	  every operation fails with ERRCODE_FEATURE_NOT_SUPPORTED.
 *
 * Copyright (c) 2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_s3.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <time.h>

#include "common/base64.h"
#include "common/cryptohash.h"
#include "common/hmac.h"
#include "common/sha2.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "pgtime.h"
#include "utils/guc.h"
#include "utils/memutils.h"

#include "restapi_s3.h"

#ifdef USE_RESTAPI_CURL
#include <curl/curl.h>
#endif

/* ----------------------------------------------------------------
 * Settings
 * ---------------------------------------------------------------- */

static char *s3_endpoint = NULL;
static char *s3_region = NULL;
static char *s3_bucket = NULL;
static char *s3_prefix_guc = NULL;
static char *s3_access_key_id = NULL;
static char *s3_secret_shown = NULL;	/* always "********" */
static char *s3_token_shown = NULL;
static const char *s3_secret = "";	/* the real values (GUC extra) */
static const char *s3_token = "";
static int	s3_url_style = 0;
static int	s3_timeout_ms = 30000;
int			restapi_s3_part_size = 16 * 1024;	/* kB */

#define S3_STYLE_AUTO		0
#define S3_STYLE_PATH		1
#define S3_STYLE_VIRTUAL	2

static const struct config_enum_entry s3_url_style_options[] = {
	{"auto", S3_STYLE_AUTO, false},
	{"path", S3_STYLE_PATH, false},
	{"virtual", S3_STYLE_VIRTUAL, false},
	{NULL, 0, false}
};

#define S3_SECRET_MASK	"********"

/*
 * Secrets: the setting itself always reads "********" and the real value
 * travels as the GUC "extra".  Since the shown value never changes, a
 * configuration reload never logs it ("parameter ... changed to ..."), and
 * SHOW / pg_settings never reveal it, not even to superusers.
 */
static bool
check_secret(char **newval, void **extra, GucSource source)
{
	char	   *real = guc_strdup(LOG, *newval ? *newval : "");
	char	   *mask;

	if (real == NULL)
		return false;
	mask = guc_strdup(LOG, S3_SECRET_MASK);
	if (mask == NULL)
	{
		guc_free(real);
		return false;
	}
	guc_free(*newval);
	*newval = mask;
	*extra = real;
	return true;
}

static void
assign_secret(const char *newval, void *extra)
{
	s3_secret = extra ? (const char *) extra : "";
}

static void
assign_token(const char *newval, void *extra)
{
	s3_token = extra ? (const char *) extra : "";
}

void
restapi_s3_define_gucs(void)
{
	DefineCustomStringVariable("pg_restapi.storage_s3_endpoint",
							   "S3 endpoint URL for storage_backend = s3 (empty: AWS, https://s3.<region>.amazonaws.com).",
							   "For example http://127.0.0.1:9000 (MinIO) or https://<account>.r2.cloudflarestorage.com.",
							   &s3_endpoint, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.storage_s3_region",
							   "S3 region used for request signing.",
							   "R2 uses \"auto\"; MinIO accepts any region, usually us-east-1.",
							   &s3_region, "us-east-1", PGC_SIGHUP, GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.storage_s3_bucket",
							   "S3 bucket that holds Storage API object bytes (storage_backend = s3).",
							   NULL,
							   &s3_bucket, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.storage_s3_prefix",
							   "Key prefix inside the S3 bucket (a '/' is added if missing).",
							   "Keys are <prefix><database oid>/<id[0:2]>/<object id>/<version>.",
							   &s3_prefix_guc, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomEnumVariable("pg_restapi.storage_s3_url_style",
							 "S3 addressing: path (endpoint/bucket/key), virtual (bucket.endpoint/key) or auto.",
							 "auto uses virtual-hosted style for AWS (no endpoint set) and path style otherwise.",
							 &s3_url_style, S3_STYLE_AUTO, s3_url_style_options,
							 PGC_SIGHUP, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.storage_s3_access_key_id",
							   "S3 access key id (empty: the AWS_ACCESS_KEY_ID environment variable).",
							   NULL,
							   &s3_access_key_id, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.storage_s3_secret_access_key",
							   "S3 secret access key (empty: AWS_SECRET_ACCESS_KEY).  Always shown as ********.",
							   NULL,
							   &s3_secret_shown, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY | GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE,
							   check_secret, assign_secret, NULL);
	DefineCustomStringVariable("pg_restapi.storage_s3_session_token",
							   "S3 session token for temporary credentials (empty: AWS_SESSION_TOKEN).  Always shown as ********.",
							   NULL,
							   &s3_token_shown, "", PGC_SIGHUP, GUC_SUPERUSER_ONLY | GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE,
							   check_secret, assign_token, NULL);
	DefineCustomIntVariable("pg_restapi.storage_s3_timeout",
							"Time limit for one S3 request (connecting: at most 10 s).",
							"The worker serves one request at a time, so keep it short.",
							&s3_timeout_ms, 30000, 1000, 600000,
							PGC_SIGHUP, GUC_UNIT_MS, NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.storage_s3_part_size",
							"Part size of S3 multipart uploads; larger objects are uploaded in parts.",
							NULL,
							&restapi_s3_part_size, 16 * 1024, 5 * 1024, 512 * 1024,
							PGC_SIGHUP, GUC_UNIT_KB, NULL, NULL, NULL);
}

bool
restapi_s3_available(void)
{
#ifdef USE_RESTAPI_CURL
	return true;
#else
	return false;
#endif
}

bool
restapi_s3_configured(void)
{
	return s3_bucket != NULL && s3_bucket[0] != '\0';
}

int64
restapi_s3_part_bytes(void)
{
	return Max((int64) restapi_s3_part_size * 1024, S3_MIN_PART_SIZE);
}

/* ----------------------------------------------------------------
 * Hashing and signing (AWS Signature Version 4)
 * ---------------------------------------------------------------- */

static void
hex_encode_lower(const uint8 *d, int n, char *out)
{
	static const char hx[] = "0123456789abcdef";

	for (int i = 0; i < n; i++)
	{
		out[i * 2] = hx[d[i] >> 4];
		out[i * 2 + 1] = hx[d[i] & 15];
	}
	out[n * 2] = '\0';
}

#ifdef USE_RESTAPI_CURL
/* lower-case hex SHA-256 of data (65 bytes, palloc'd) */
static char *
sha256_hex(const char *data, size_t len)
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_SHA256);
	uint8		d[PG_SHA256_DIGEST_LENGTH];
	char	   *out = palloc(PG_SHA256_DIGEST_LENGTH * 2 + 1);

	if (ctx == NULL || pg_cryptohash_init(ctx) < 0 ||
		pg_cryptohash_update(ctx, (const uint8 *) data, len) < 0 ||
		pg_cryptohash_final(ctx, d, sizeof(d)) < 0)
	{
		pg_cryptohash_free(ctx);
		elog(ERROR, "could not compute SHA-256");
	}
	pg_cryptohash_free(ctx);
	hex_encode_lower(d, sizeof(d), out);
	return out;
}
#endif

static void
hmac_sha256(const uint8 *key, size_t keylen, const char *msg, uint8 *out)
{
	pg_hmac_ctx *ctx = pg_hmac_create(PG_SHA256);

	if (ctx == NULL || pg_hmac_init(ctx, key, keylen) < 0 ||
		pg_hmac_update(ctx, (const uint8 *) msg, strlen(msg)) < 0 ||
		pg_hmac_final(ctx, out, PG_SHA256_DIGEST_LENGTH) < 0)
	{
		pg_hmac_free(ctx);
		elog(ERROR, "could not compute HMAC-SHA256");
	}
	pg_hmac_free(ctx);
}

/*
 * Signature = HEX(HMAC(kSigning, StringToSign)) where
 * kSigning = HMAC(HMAC(HMAC(HMAC("AWS4" + secret, date), region), "s3"), "aws4_request").
 */
char *
restapi_s3_sigv4(const char *secret, const char *date8, const char *region,
				 const char *string_to_sign)
{
	char	   *k0 = psprintf("AWS4%s", secret);
	uint8		k1[PG_SHA256_DIGEST_LENGTH];
	uint8		k2[PG_SHA256_DIGEST_LENGTH];
	uint8		k3[PG_SHA256_DIGEST_LENGTH];
	uint8		k4[PG_SHA256_DIGEST_LENGTH];
	uint8		sig[PG_SHA256_DIGEST_LENGTH];
	char	   *out = palloc(PG_SHA256_DIGEST_LENGTH * 2 + 1);

	hmac_sha256((const uint8 *) k0, strlen(k0), date8, k1);
	explicit_bzero(k0, strlen(k0));
	pfree(k0);
	hmac_sha256(k1, sizeof(k1), region, k2);
	hmac_sha256(k2, sizeof(k2), "s3", k3);
	hmac_sha256(k3, sizeof(k3), "aws4_request", k4);
	hmac_sha256(k4, sizeof(k4), string_to_sign, sig);
	explicit_bzero(k1, sizeof(k1));
	explicit_bzero(k4, sizeof(k4));
	hex_encode_lower(sig, sizeof(sig), out);
	return out;
}

/* RFC 3986 percent-encoding as SigV4 wants it (upper-case hex) */
static void
uri_encode(StringInfo b, const char *s, bool keep_slash)
{
	for (; *s; s++)
	{
		unsigned char c = (unsigned char) *s;

		if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' || (keep_slash && c == '/'))
			appendStringInfoChar(b, (char) c);
		else
			appendStringInfo(b, "%%%02X", c);
	}
}

/* ----------------------------------------------------------------
 * Configuration checks
 * ---------------------------------------------------------------- */

typedef struct S3Target
{
	const char *scheme;			/* "http" or "https" */
	char	   *host;			/* Host header value (host[:port]) */
	char	   *base;			/* path prefix ("" or "/x") incl. bucket for path style */
	const char *akid;
	const char *secret;
	const char *token;
	const char *region;
} S3Target;

static bool
safe_text(const char *s, int maxlen)
{
	int			n = 0;

	for (; *s; s++, n++)
		if ((unsigned char) *s < 0x21 || (unsigned char) *s > 0x7e || n >= maxlen)
			return false;
	return true;
}

static void
config_error(const char *msg)
{
	ereport(ERROR,
			(errcode(ERRCODE_CONFIG_FILE_ERROR),
			 errmsg("S3 storage is not configured: %s", msg)));
}

static void
s3_target(S3Target *t)
{
	const char *ep = s3_endpoint ? s3_endpoint : "";
	const char *rest;
	const char *slash;
	char	   *hostport;
	char	   *path;
	bool		virt;
	const char *region = (s3_region && s3_region[0]) ? s3_region : "us-east-1";

	if (!restapi_s3_available())
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("the s3 storage backend is not available: pg_restapi was built without libcurl")));
	if (!restapi_s3_configured())
		config_error("set pg_restapi.storage_s3_bucket");
	if (!safe_text(s3_bucket, 255) || strchr(s3_bucket, '/') || strchr(s3_bucket, '?') ||
		strchr(s3_bucket, '#') || strchr(s3_bucket, '%'))
		config_error("invalid pg_restapi.storage_s3_bucket");
	if (!safe_text(region, 64) || strchr(region, '/'))
		config_error("invalid pg_restapi.storage_s3_region");

	if (ep[0] == '\0')
	{
		t->scheme = "https";
		hostport = psprintf("s3.%s.amazonaws.com", region);
		path = "";
	}
	else
	{
		if (pg_strncasecmp(ep, "https://", 8) == 0)
		{
			t->scheme = "https";
			rest = ep + 8;
		}
		else if (pg_strncasecmp(ep, "http://", 7) == 0)
		{
			t->scheme = "http";
			rest = ep + 7;
		}
		else
		{
			config_error("pg_restapi.storage_s3_endpoint must start with http:// or https://");
			return;
		}
		slash = strchr(rest, '/');
		hostport = slash ? pnstrdup(rest, slash - rest) : pstrdup(rest);
		path = slash ? pstrdup(slash) : "";
		/* no trailing slash on the base path */
		while (path[0] && path[strlen(path) - 1] == '/')
			path[strlen(path) - 1] = '\0';
		if (hostport[0] == '\0' || !safe_text(hostport, 255) || strchr(hostport, '@') ||
			!safe_text(path[0] ? path : "x", 255) || strchr(path, '?') || strchr(path, '#'))
			config_error("invalid pg_restapi.storage_s3_endpoint");
		for (const char *c = hostport; *c; c++)
			if (!(isalnum((unsigned char) *c) || strchr(".-:[]_", *c)))
				config_error("invalid host in pg_restapi.storage_s3_endpoint");
	}
	virt = s3_url_style == S3_STYLE_VIRTUAL ||
		(s3_url_style == S3_STYLE_AUTO && ep[0] == '\0' && strchr(s3_bucket, '.') == NULL);
	if (virt)
	{
		t->host = psprintf("%s.%s", s3_bucket, hostport);
		t->base = path;
	}
	else
	{
		StringInfoData b;

		initStringInfo(&b);
		appendStringInfoString(&b, path);
		appendStringInfoChar(&b, '/');
		uri_encode(&b, s3_bucket, false);
		t->host = hostport;
		t->base = b.data;
	}
	t->region = region;

	/* credentials: settings, else the server's environment */
	if (s3_access_key_id && s3_access_key_id[0])
	{
		t->akid = s3_access_key_id;
		t->secret = s3_secret;
		t->token = s3_token;
	}
	else
	{
		const char *e1 = getenv("AWS_ACCESS_KEY_ID");
		const char *e2 = getenv("AWS_SECRET_ACCESS_KEY");
		const char *e3 = getenv("AWS_SESSION_TOKEN");

		t->akid = e1 ? e1 : "";
		t->secret = e2 ? e2 : "";
		t->token = (s3_token[0] || e3 == NULL) ? s3_token : e3;
	}
	if (t->akid[0] == '\0' || t->secret[0] == '\0')
		config_error("set pg_restapi.storage_s3_access_key_id and storage_s3_secret_access_key "
					 "(or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY)");
	if (!safe_text(t->akid, 128) || strchr(t->akid, '/') || strchr(t->akid, ','))
		config_error("invalid pg_restapi.storage_s3_access_key_id");
	if (!safe_text(t->token[0] ? t->token : "x", 8192))
		config_error("invalid session token");
}

void
restapi_s3_check_ready(void)
{
	S3Target	t;

	s3_target(&t);
	(void) restapi_s3_key_prefix();
}

/* pg_restapi.storage_s3_prefix, with a trailing '/' unless empty */
char *
restapi_s3_key_prefix(void)
{
	const char *p = s3_prefix_guc ? s3_prefix_guc : "";
	size_t		n = strlen(p);

	if (n == 0)
		return pstrdup("");
	if (!safe_text(p, 512) || p[0] == '/' || strstr(p, "..") || strchr(p, '\\') ||
		strstr(p, "//"))
		config_error("invalid pg_restapi.storage_s3_prefix");
	return p[n - 1] == '/' ? pstrdup(p) : psprintf("%s/", p);
}

#ifdef USE_RESTAPI_CURL

/* ----------------------------------------------------------------
 * Requests
 * ---------------------------------------------------------------- */

#define S3_MAX_XML_RESPONSE	(8 * 1024 * 1024)

typedef struct S3Request
{
	const char *method;
	const char *key;			/* object key (unencoded), NULL: the bucket */
	const char *query[8];		/* name, value pairs, sorted by name; NULL-ended */
	const char *hdrs[8];		/* extra signed headers: lower-case name, value */
	const char *body;
	size_t		body_len;
	char	   *out;			/* response body buffer of out_cap bytes, or NULL */
	int64		out_cap;
} S3Request;

typedef struct S3Response
{
	long		status;
	StringInfoData body;		/* when no out buffer was given */
	int64		out_len;
	int			http_status;	/* from the status line, while receiving */
	bool		overflow;
	char	   *etag;
	int64		content_length;
} S3Response;

static bool curl_ready = false;

typedef struct S3WriteCtx
{
	S3Request  *rq;
	S3Response *rs;
} S3WriteCtx;

static size_t
s3_write_cb(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	S3WriteCtx *ctx = userdata;
	size_t		n = size * nmemb;

	/* a ranged GET: a success body goes into the caller's buffer */
	if (ctx->rq->out && ctx->rs->http_status >= 200 && ctx->rs->http_status < 300)
	{
		if (ctx->rs->out_len + (int64) n > ctx->rq->out_cap)
		{
			ctx->rs->overflow = true;
			return 0;
		}
		memcpy(ctx->rq->out + ctx->rs->out_len, ptr, n);
		ctx->rs->out_len += n;
		return n;
	}
	/* XML documents (or an error document instead of object bytes) */
	if (ctx->rs->body.len + n > (ctx->rq->out ? 64 * 1024 : S3_MAX_XML_RESPONSE))
	{
		ctx->rs->overflow = true;
		return 0;
	}
	appendBinaryStringInfo(&ctx->rs->body, ptr, n);
	return n;
}

static size_t
s3_header_cb(char *buffer, size_t size, size_t nitems, void *userdata)
{
	S3Response *rs = userdata;
	size_t		n = size * nitems;

	if (n > 6 && pg_strncasecmp(buffer, "ETag:", 5) == 0 && n < 512)
	{
		char	   *v = pnstrdup(buffer + 5, n - 5);
		char	   *e = v + strlen(v);

		while (*v == ' ' || *v == '\t')
			v++;
		while (e > v && (e[-1] == '\r' || e[-1] == '\n' || e[-1] == ' '))
			*--e = '\0';
		rs->etag = v;
	}
	else if (n > 15 && pg_strncasecmp(buffer, "Content-Length:", 15) == 0 && n < 64)
	{
		char	   *v = pnstrdup(buffer + 15, n - 15);
		char	   *end;
		int64		cl;

		errno = 0;
		cl = strtoi64(v, &end, 10);
		if (errno == 0 && end != v && cl >= 0)
			rs->content_length = cl;
	}
	else if (n > 5 && pg_strncasecmp(buffer, "HTTP/", 5) == 0)
	{
		/* a new response (after 100 Continue): forget earlier headers */
		const char *sp = memchr(buffer, ' ', n);

		rs->etag = NULL;
		rs->content_length = -1;
		rs->http_status = (sp && sp + 4 <= buffer + n) ? atoi(sp + 1) : 0;
	}
	return n;
}

static int
s3_progress_cb(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
			   curl_off_t ultotal, curl_off_t ulnow)
{
	/* abort on shutdown (SIGTERM) or query cancel */
	return (InterruptPending && (ProcDiePending || QueryCancelPending)) ? 1 : 0;
}

static void
amz_dates(char *date8, char *stamp)
{
	pg_time_t	now = (pg_time_t) time(NULL);
	struct pg_tm *tm = pg_gmtime(&now);

	snprintf(date8, 9, "%04d%02d%02d", tm->tm_year + 1900, tm->tm_mon + 1, tm->tm_mday);
	snprintf(stamp, 17, "%04d%02d%02dT%02d%02d%02dZ", tm->tm_year + 1900, tm->tm_mon + 1,
			 tm->tm_mday, tm->tm_hour, tm->tm_min, tm->tm_sec);
}

/*
 * Perform one signed request.  Raises an error if S3 could not be
 * reached; otherwise fills *rs (any HTTP status).
 */
static void
s3_perform(S3Request *rq, S3Response *rs)
{
	S3Target	t;
	StringInfoData path;
	StringInfoData query;
	StringInfoData canon;
	StringInfoData signed_names;
	StringInfoData url;
	char		date8[9];
	char		stamp[17];
	char	   *payload_hash;
	char	   *scope;
	char	   *sts;
	char	   *sig;
	const char *names[16];
	const char *values[16];
	int			nh = 0;
	CURL	   *volatile curl = NULL;
	struct curl_slist *volatile headers = NULL;
	char		errbuf[CURL_ERROR_SIZE];
	CURLcode	res = CURLE_OK;
	S3WriteCtx	wctx;

	s3_target(&t);
	memset(rs, 0, sizeof(*rs));
	initStringInfo(&rs->body);
	rs->content_length = -1;

	/* canonical URI = the path we send */
	initStringInfo(&path);
	appendStringInfoString(&path, t.base);
	appendStringInfoChar(&path, '/');
	if (rq->key)
		uri_encode(&path, rq->key, true);

	/* canonical query string = the query we send (already sorted) */
	initStringInfo(&query);
	for (int i = 0; rq->query[i]; i += 2)
	{
		if (i > 0)
			appendStringInfoChar(&query, '&');
		uri_encode(&query, rq->query[i], false);
		appendStringInfoChar(&query, '=');
		uri_encode(&query, rq->query[i + 1] ? rq->query[i + 1] : "", false);
	}

	amz_dates(date8, stamp);
	payload_hash = sha256_hex(rq->body ? rq->body : "", rq->body ? rq->body_len : 0);

	/* signed headers, sorted by name */
	names[nh] = "host";
	values[nh++] = t.host;
	for (int i = 0; rq->hdrs[i]; i += 2)
	{
		names[nh] = rq->hdrs[i];
		values[nh++] = rq->hdrs[i + 1];
	}
	names[nh] = "x-amz-content-sha256";
	values[nh++] = payload_hash;
	names[nh] = "x-amz-date";
	values[nh++] = stamp;
	if (t.token[0])
	{
		names[nh] = "x-amz-security-token";
		values[nh++] = t.token;
	}
	for (int i = 1; i < nh; i++)
		for (int j = i; j > 0 && strcmp(names[j - 1], names[j]) > 0; j--)
		{
			const char *tn = names[j];
			const char *tv = values[j];

			names[j] = names[j - 1];
			values[j] = values[j - 1];
			names[j - 1] = tn;
			values[j - 1] = tv;
		}

	initStringInfo(&canon);
	initStringInfo(&signed_names);
	appendStringInfo(&canon, "%s\n%s\n%s\n", rq->method, path.data, query.data);
	for (int i = 0; i < nh; i++)
	{
		appendStringInfo(&canon, "%s:%s\n", names[i], values[i]);
		if (i > 0)
			appendStringInfoChar(&signed_names, ';');
		appendStringInfoString(&signed_names, names[i]);
	}
	appendStringInfo(&canon, "\n%s\n%s", signed_names.data, payload_hash);

	scope = psprintf("%s/%s/s3/aws4_request", date8, t.region);
	sts = psprintf("AWS4-HMAC-SHA256\n%s\n%s\n%s", stamp, scope,
				   sha256_hex(canon.data, canon.len));
	sig = restapi_s3_sigv4(t.secret, date8, t.region, sts);

	initStringInfo(&url);
	appendStringInfo(&url, "%s://%s%s", t.scheme, t.host, path.data);
	if (query.len > 0)
		appendStringInfo(&url, "?%s", query.data);

	if (!curl_ready)
	{
		if (curl_global_init(CURL_GLOBAL_ALL) != CURLE_OK)
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("could not initialize libcurl")));
		curl_ready = true;
	}

	errbuf[0] = '\0';
	wctx.rq = rq;
	wctx.rs = rs;
	PG_TRY();
	{
		curl = curl_easy_init();
		if (curl == NULL)
			elog(ERROR, "curl_easy_init failed");
		for (int i = 0; i < nh; i++)
			headers = curl_slist_append(headers, psprintf("%s: %s", names[i], values[i]));
		headers = curl_slist_append(headers, psprintf("Authorization: AWS4-HMAC-SHA256 Credential=%s/%s, "
													  "SignedHeaders=%s, Signature=%s",
													  t.akid, scope, signed_names.data, sig));
		headers = curl_slist_append(headers, "Expect:");
		headers = curl_slist_append(headers, "Accept:");
		if (rq->body)
			headers = curl_slist_append(headers, "Content-Type: application/octet-stream");

		curl_easy_setopt(curl, CURLOPT_URL, url.data);
#if LIBCURL_VERSION_NUM >= 0x075500
		curl_easy_setopt(curl, CURLOPT_PROTOCOLS_STR, "http,https");
#else
		curl_easy_setopt(curl, CURLOPT_PROTOCOLS, (long) (CURLPROTO_HTTP | CURLPROTO_HTTPS));
#endif
		if (strcmp(rq->method, "HEAD") == 0)
			curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
		else if (strcmp(rq->method, "GET") == 0)
			curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
		else
		{
			curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, rq->method);
			if (rq->body)
			{
				curl_easy_setopt(curl, CURLOPT_POSTFIELDS, rq->body);
				curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE_LARGE, (curl_off_t) rq->body_len);
			}
		}
		curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
		curl_easy_setopt(curl, CURLOPT_USERAGENT, "pg_restapi");
		curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 0L);
		curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, s3_write_cb);
		curl_easy_setopt(curl, CURLOPT_WRITEDATA, &wctx);
		curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, s3_header_cb);
		curl_easy_setopt(curl, CURLOPT_HEADERDATA, rs);
		curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, (long) s3_timeout_ms);
		curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS, (long) Min(s3_timeout_ms, 10000));
		curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
		curl_easy_setopt(curl, CURLOPT_NOPROGRESS, 0L);
		curl_easy_setopt(curl, CURLOPT_XFERINFOFUNCTION, s3_progress_cb);
		curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, errbuf);

		res = curl_easy_perform(curl);
		if (res == CURLE_OK)
			curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &rs->status);
	}
	PG_FINALLY();
	{
		if (headers)
			curl_slist_free_all(headers);
		if (curl)
			curl_easy_cleanup(curl);
		explicit_bzero(sig, strlen(sig));
	}
	PG_END_TRY();

	CHECK_FOR_INTERRUPTS();
	if (res != CURLE_OK && !(res == CURLE_WRITE_ERROR && rs->overflow))
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("S3 %s request failed: %s", rq->method,
						errbuf[0] ? errbuf : curl_easy_strerror(res))));
	if (rs->overflow)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 %s response is larger than expected", rq->method)));
}

/* text of the first <tag>...</tag> in [s, end); NULL if absent */
static char *
xml_tag(const char *s, const char *end, const char *tag, const char **after)
{
	char	   *open = psprintf("<%s>", tag);
	char	   *close = psprintf("</%s>", tag);
	const char *a;
	const char *b;
	StringInfoData out;

	if (end == NULL)
		end = s + strlen(s);
	a = strstr(s, open);
	if (a == NULL || a >= end)
		return NULL;
	a += strlen(open);
	b = strstr(a, close);
	if (b == NULL || b > end)
		return NULL;
	if (after)
		*after = b + strlen(close);
	/* entity references */
	initStringInfo(&out);
	while (a < b)
	{
		if (*a == '&')
		{
			const char *semi = memchr(a, ';', b - a);

			if (semi)
			{
				int			n = semi - a;

				if (n == 4 && strncmp(a, "&amp", 4) == 0)
					appendStringInfoChar(&out, '&');
				else if (n == 3 && strncmp(a, "&lt", 3) == 0)
					appendStringInfoChar(&out, '<');
				else if (n == 3 && strncmp(a, "&gt", 3) == 0)
					appendStringInfoChar(&out, '>');
				else if (n == 5 && strncmp(a, "&quot", 5) == 0)
					appendStringInfoChar(&out, '"');
				else if (n == 5 && strncmp(a, "&apos", 5) == 0)
					appendStringInfoChar(&out, '\'');
				else if (n > 2 && a[1] == '#')
				{
					long		c = (a[2] == 'x') ? strtol(a + 3, NULL, 16) : strtol(a + 2, NULL, 10);

					if (c > 0 && c < 128)
						appendStringInfoChar(&out, (char) c);
				}
				a = semi + 1;
				continue;
			}
		}
		appendStringInfoChar(&out, *a++);
	}
	return out.data;
}

/* A printable, bounded copy of S3's error code and message for messages. */
static char *
s3_error_text(S3Response *rs)
{
	char	   *code = rs->body.len ? xml_tag(rs->body.data, NULL, "Code", NULL) : NULL;
	char	   *msg = rs->body.len ? xml_tag(rs->body.data, NULL, "Message", NULL) : NULL;
	char	   *s = psprintf("%s%s%s", code ? code : "", (code && msg) ? ": " : "", msg ? msg : "");

	if (strlen(s) > 200)
		s[200] = '\0';
	for (char *c = s; *c; c++)
		if ((unsigned char) *c < 0x20 || (unsigned char) *c > 0x7e)
			*c = '?';
	return s;
}

static void
s3_fail(const char *what, S3Response *rs)
{
	char	   *detail = s3_error_text(rs);

	if (rs->status >= 500 || rs->status == 429)
		ereport(ERROR,
				(errcode(ERRCODE_CONNECTION_FAILURE),
				 errmsg("S3 is unavailable (%s: HTTP %ld%s%s)", what, rs->status,
						detail[0] ? " " : "", detail)));
	ereport(ERROR,
			(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
			 errmsg("S3 %s failed: HTTP %ld%s%s", what, rs->status,
					detail[0] ? " " : "", detail)));
}

/* S3 may answer 200 with an <Error> document (Copy, CompleteMultipartUpload) */
static void
s3_check_xml_ok(const char *what, S3Response *rs)
{
	if (rs->status != 200)
		s3_fail(what, rs);
	if (rs->body.len > 0 && strstr(rs->body.data, "<Error>") != NULL)
	{
		char	   *detail = s3_error_text(rs);

		if (strstr(detail, "InternalError") || strstr(detail, "SlowDown"))
			ereport(ERROR,
					(errcode(ERRCODE_CONNECTION_FAILURE),
					 errmsg("S3 is unavailable (%s: %s)", what, detail)));
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 %s failed: %s", what, detail)));
	}
}

static char *
md5_base64(const char *data, size_t len)
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_MD5);
	uint8		d[16];
	char	   *out = palloc(pg_b64_enc_len(16) + 1);
	int			n;

	if (ctx == NULL || pg_cryptohash_init(ctx) < 0 ||
		pg_cryptohash_update(ctx, (const uint8 *) data, len) < 0 ||
		pg_cryptohash_final(ctx, d, sizeof(d)) < 0)
	{
		pg_cryptohash_free(ctx);
		elog(ERROR, "could not compute MD5");
	}
	pg_cryptohash_free(ctx);
	n = pg_b64_encode(d, 16, out, pg_b64_enc_len(16));
	if (n < 0)
		elog(ERROR, "could not encode MD5");
	out[n] = '\0';
	return out;
}

static char *
xml_escape(const char *s)
{
	StringInfoData b;

	initStringInfo(&b);
	for (; *s; s++)
	{
		if (*s == '&')
			appendStringInfoString(&b, "&amp;");
		else if (*s == '<')
			appendStringInfoString(&b, "&lt;");
		else if (*s == '>')
			appendStringInfoString(&b, "&gt;");
		else if (*s == '"')
			appendStringInfoString(&b, "&quot;");
		else
			appendStringInfoChar(&b, *s);
	}
	return b.data;
}

static char *
etag_or_fail(const char *what, S3Response *rs)
{
	if (rs->etag == NULL || rs->etag[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 %s answered without an ETag", what)));
	return rs->etag;
}

/* ----------------------------------------------------------------
 * Operations
 * ---------------------------------------------------------------- */

static char *
put_single(const char *key, const char *data, size_t len)
{
	S3Request	rq = {.method = "PUT",.key = key,.body = data ? data : "",.body_len = len};
	S3Response	rs;
	char	   *md5 = md5_base64(data ? data : "", len);

	rq.hdrs[0] = "content-md5";
	rq.hdrs[1] = md5;
	s3_perform(&rq, &rs);
	if (rs.status != 200)
		s3_fail("PutObject", &rs);
	return etag_or_fail("PutObject", &rs);
}

/* Store an object; larger than the part size: a multipart upload. */
char *
restapi_s3_put(const char *key, const char *data, size_t len)
{
	int64		part = restapi_s3_part_bytes();
	char	   *volatile upload_id = NULL;
	char	   *volatile etag = NULL;
	MemoryContext cxt = CurrentMemoryContext;

	if ((int64) len <= part)
		return put_single(key, data, len);

	upload_id = restapi_s3_mpu_create(key);
	PG_TRY();
	{
		List	   *etags = NIL;
		int			n = 0;

		for (size_t off = 0; off < len; off += part)
		{
			size_t		l = Min((size_t) part, len - off);

			etags = lappend(etags, restapi_s3_mpu_part(key, upload_id, ++n, data + off, l));
		}
		etag = restapi_s3_mpu_complete(key, upload_id, etags);
	}
	PG_CATCH();
	{
		/* best effort: leftover parts are also aborted by storage.gc() */
		ErrorData  *edata;

		MemoryContextSwitchTo(cxt);
		edata = CopyErrorData();
		FlushErrorState();
		PG_TRY(2);
		{
			restapi_s3_mpu_abort(key, upload_id);
		}
		PG_CATCH(2);
		{
			FlushErrorState();
		}
		PG_END_TRY(2);
		MemoryContextSwitchTo(cxt);
		ReThrowError(edata);
	}
	PG_END_TRY();
	return etag;
}

bool
restapi_s3_head(const char *key, int64 *size)
{
	S3Request	rq = {.method = "HEAD",.key = key};
	S3Response	rs;

	s3_perform(&rq, &rs);
	if (rs.status == 404)
		return false;
	if (rs.status != 200)
		s3_fail("HeadObject", &rs);
	if (rs.content_length < 0)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 HeadObject answered without a Content-Length")));
	*size = rs.content_length;
	return true;
}

/* Read exactly len bytes at off into buf. */
void
restapi_s3_get_range(const char *key, int64 off, int64 len, char *buf)
{
	S3Request	rq = {.method = "GET",.key = key,.out = buf,.out_cap = len};
	S3Response	rs;
	char	   *range = psprintf("bytes=" INT64_FORMAT "-" INT64_FORMAT, off, off + len - 1);

	if (len <= 0)
		return;
	rq.hdrs[0] = "range";
	rq.hdrs[1] = range;
	s3_perform(&rq, &rs);
	if (rs.status == 404)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("object data not found in S3")));
	if (rs.status != 206 && !(rs.status == 200 && off == 0))
		s3_fail("GetObject", &rs);
	if (rs.out_len != len)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 GetObject returned " INT64_FORMAT " bytes instead of " INT64_FORMAT,
						rs.out_len, len)));
}

void
restapi_s3_delete(const char *key)
{
	S3Request	rq = {.method = "DELETE",.key = key};
	S3Response	rs;

	s3_perform(&rq, &rs);
	if (rs.status != 204 && rs.status != 200 && rs.status != 404)
		s3_fail("DeleteObject", &rs);
}

/* DeleteObjects in batches of up to 1000 keys */
void
restapi_s3_delete_many(List *keys)
{
	int			n = list_length(keys);

	if (n == 1)
	{
		restapi_s3_delete(linitial(keys));
		return;
	}
	for (int start = 0; start < n; start += 1000)
	{
		StringInfoData x;
		S3Request	rq = {.method = "POST"};
		S3Response	rs;
		char	   *md5;

		initStringInfo(&x);
		appendStringInfoString(&x, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
							   "<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Quiet>true</Quiet>");
		for (int i = start; i < Min(n, start + 1000); i++)
			appendStringInfo(&x, "<Object><Key>%s</Key></Object>",
							 xml_escape(list_nth(keys, i)));
		appendStringInfoString(&x, "</Delete>");
		md5 = md5_base64(x.data, x.len);
		rq.query[0] = "delete";
		rq.query[1] = "";
		rq.hdrs[0] = "content-md5";
		rq.hdrs[1] = md5;
		rq.body = x.data;
		rq.body_len = x.len;
		s3_perform(&rq, &rs);
		s3_check_xml_ok("DeleteObjects", &rs);
		pfree(x.data);
	}
}

static char *
copy_source(const char *src_key)
{
	StringInfoData b;

	initStringInfo(&b);
	appendStringInfoChar(&b, '/');
	uri_encode(&b, s3_bucket, false);
	appendStringInfoChar(&b, '/');
	uri_encode(&b, src_key, true);
	return b.data;
}

/* Server-side copy; objects over 5 GB go through a multipart copy. */
char *
restapi_s3_copy(const char *src_key, const char *dst_key, int64 size)
{
	S3Request	rq = {.method = "PUT",.key = dst_key};
	S3Response	rs;
	char	   *etag;

	if (size > (int64) 5 * 1024 * 1024 * 1024)
	{
		char	   *upload_id = restapi_s3_mpu_create(dst_key);
		List	   *etags = NIL;
		int64		part = (int64) 1024 * 1024 * 1024;
		int			n = 0;

		for (int64 off = 0; off < size; off += part)
			etags = lappend(etags, restapi_s3_mpu_part_copy(dst_key, upload_id, ++n, src_key,
															off, Min(part, size - off)));
		return restapi_s3_mpu_complete(dst_key, upload_id, etags);
	}
	rq.hdrs[0] = "x-amz-copy-source";
	rq.hdrs[1] = copy_source(src_key);
	s3_perform(&rq, &rs);
	s3_check_xml_ok("CopyObject", &rs);
	etag = xml_tag(rs.body.data, NULL, "ETag", NULL);
	if (etag == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 CopyObject answered without an ETag")));
	return etag;
}

char *
restapi_s3_mpu_create(const char *key)
{
	S3Request	rq = {.method = "POST",.key = key,.body = "",.body_len = 0};
	S3Response	rs;
	char	   *id;

	rq.query[0] = "uploads";
	rq.query[1] = "";
	s3_perform(&rq, &rs);
	s3_check_xml_ok("CreateMultipartUpload", &rs);
	id = xml_tag(rs.body.data, NULL, "UploadId", NULL);
	if (id == NULL || id[0] == '\0' || !safe_text(id, 1024))
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 CreateMultipartUpload answered without a valid UploadId")));
	return id;
}

char *
restapi_s3_mpu_part(const char *key, const char *upload_id, int part,
					const char *data, size_t len)
{
	S3Request	rq = {.method = "PUT",.key = key,.body = data,.body_len = len};
	S3Response	rs;

	rq.query[0] = "partNumber";
	rq.query[1] = psprintf("%d", part);
	rq.query[2] = "uploadId";
	rq.query[3] = upload_id;
	rq.hdrs[0] = "content-md5";
	rq.hdrs[1] = md5_base64(data, len);
	s3_perform(&rq, &rs);
	if (rs.status != 200)
		s3_fail("UploadPart", &rs);
	return etag_or_fail("UploadPart", &rs);
}

char *
restapi_s3_mpu_part_copy(const char *key, const char *upload_id, int part,
						 const char *src_key, int64 off, int64 len)
{
	S3Request	rq = {.method = "PUT",.key = key};
	S3Response	rs;
	char	   *etag;

	rq.query[0] = "partNumber";
	rq.query[1] = psprintf("%d", part);
	rq.query[2] = "uploadId";
	rq.query[3] = upload_id;
	rq.hdrs[0] = "x-amz-copy-source";
	rq.hdrs[1] = copy_source(src_key);
	rq.hdrs[2] = "x-amz-copy-source-range";
	rq.hdrs[3] = psprintf("bytes=" INT64_FORMAT "-" INT64_FORMAT, off, off + len - 1);
	s3_perform(&rq, &rs);
	s3_check_xml_ok("UploadPartCopy", &rs);
	etag = xml_tag(rs.body.data, NULL, "ETag", NULL);
	if (etag == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 UploadPartCopy answered without an ETag")));
	return etag;
}

char *
restapi_s3_mpu_complete(const char *key, const char *upload_id, List *etags)
{
	S3Request	rq = {.method = "POST",.key = key};
	S3Response	rs;
	StringInfoData x;
	ListCell   *lc;
	int			n = 0;
	char	   *etag;

	initStringInfo(&x);
	appendStringInfoString(&x, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
						   "<CompleteMultipartUpload xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
	foreach(lc, etags)
		appendStringInfo(&x, "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>",
						 ++n, xml_escape(lfirst(lc)));
	appendStringInfoString(&x, "</CompleteMultipartUpload>");
	rq.query[0] = "uploadId";
	rq.query[1] = upload_id;
	rq.body = x.data;
	rq.body_len = x.len;
	s3_perform(&rq, &rs);
	s3_check_xml_ok("CompleteMultipartUpload", &rs);
	etag = xml_tag(rs.body.data, NULL, "ETag", NULL);
	if (etag == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_EXTERNAL_ROUTINE_EXCEPTION),
				 errmsg("S3 CompleteMultipartUpload answered without an ETag")));
	return etag;
}

void
restapi_s3_mpu_abort(const char *key, const char *upload_id)
{
	S3Request	rq = {.method = "DELETE",.key = key};
	S3Response	rs;

	rq.query[0] = "uploadId";
	rq.query[1] = upload_id;
	s3_perform(&rq, &rs);
	if (rs.status != 204 && rs.status != 200 && rs.status != 404)
		s3_fail("AbortMultipartUpload", &rs);
}

List *
restapi_s3_list(const char *prefix, const char *start_after, int max_keys, bool *truncated)
{
	S3Request	rq = {.method = "GET"};
	S3Response	rs;
	List	   *out = NIL;
	const char *p;
	const char *item;
	char	   *t;
	int			q = 0;

	rq.query[q++] = "list-type";
	rq.query[q++] = "2";
	rq.query[q++] = "max-keys";
	rq.query[q++] = psprintf("%d", Min(Max(max_keys, 1), 1000));
	rq.query[q++] = "prefix";
	rq.query[q++] = prefix;
	if (start_after && start_after[0])
	{
		rq.query[q++] = "start-after";
		rq.query[q++] = start_after;
	}
	s3_perform(&rq, &rs);
	s3_check_xml_ok("ListObjectsV2", &rs);
	p = rs.body.data;
	while ((item = strstr(p, "<Contents>")) != NULL)
	{
		const char *end = strstr(item, "</Contents>");
		RestApiS3Entry *e;

		if (end == NULL)
			break;
		e = palloc0(sizeof(RestApiS3Entry));
		e->key = xml_tag(item, end, "Key", NULL);
		e->time = xml_tag(item, end, "LastModified", NULL);
		if (e->key && e->time)
			out = lappend(out, e);
		p = end;
	}
	t = xml_tag(rs.body.data, NULL, "IsTruncated", NULL);
	*truncated = t && strcmp(t, "true") == 0;
	return out;
}

List *
restapi_s3_list_uploads(const char *prefix, int max_uploads)
{
	S3Request	rq = {.method = "GET"};
	S3Response	rs;
	List	   *out = NIL;
	const char *p;
	const char *item;

	rq.query[0] = "max-uploads";
	rq.query[1] = psprintf("%d", Min(Max(max_uploads, 1), 1000));
	rq.query[2] = "prefix";
	rq.query[3] = prefix;
	rq.query[4] = "uploads";
	rq.query[5] = "";
	s3_perform(&rq, &rs);
	s3_check_xml_ok("ListMultipartUploads", &rs);
	p = rs.body.data;
	while ((item = strstr(p, "<Upload>")) != NULL)
	{
		const char *end = strstr(item, "</Upload>");
		RestApiS3Entry *e;

		if (end == NULL)
			break;
		e = palloc0(sizeof(RestApiS3Entry));
		e->key = xml_tag(item, end, "Key", NULL);
		e->upload_id = xml_tag(item, end, "UploadId", NULL);
		e->time = xml_tag(item, end, "Initiated", NULL);
		if (e->key && e->upload_id && e->time)
			out = lappend(out, e);
		p = end;
	}
	return out;
}

#else							/* !USE_RESTAPI_CURL */

static void
no_curl(void)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("the s3 storage backend is not available: pg_restapi was built without libcurl")));
}

char *
restapi_s3_put(const char *key, const char *data, size_t len)
{
	no_curl();
	return NULL;
}

bool
restapi_s3_head(const char *key, int64 *size)
{
	no_curl();
	return false;
}

void
restapi_s3_get_range(const char *key, int64 off, int64 len, char *buf)
{
	no_curl();
}

void
restapi_s3_delete(const char *key)
{
	no_curl();
}

void
restapi_s3_delete_many(List *keys)
{
	no_curl();
}

char *
restapi_s3_copy(const char *src_key, const char *dst_key, int64 size)
{
	no_curl();
	return NULL;
}

char *
restapi_s3_mpu_create(const char *key)
{
	no_curl();
	return NULL;
}

char *
restapi_s3_mpu_part(const char *key, const char *upload_id, int part,
					const char *data, size_t len)
{
	no_curl();
	return NULL;
}

char *
restapi_s3_mpu_part_copy(const char *key, const char *upload_id, int part,
						 const char *src_key, int64 off, int64 len)
{
	no_curl();
	return NULL;
}

char *
restapi_s3_mpu_complete(const char *key, const char *upload_id, List *etags)
{
	no_curl();
	return NULL;
}

void
restapi_s3_mpu_abort(const char *key, const char *upload_id)
{
	no_curl();
}

List *
restapi_s3_list(const char *prefix, const char *start_after, int max_keys, bool *truncated)
{
	no_curl();
	return NIL;
}

List *
restapi_s3_list_uploads(const char *prefix, int max_uploads)
{
	no_curl();
	return NIL;
}

#endif							/* USE_RESTAPI_CURL */
