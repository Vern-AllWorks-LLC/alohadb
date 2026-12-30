/*-------------------------------------------------------------------------
 *
 * pq_remote.c
 *	  Remote byte-range reads for the typed Parquet reader: HTTP(S) range
 *	  requests and S3-compatible object storage (GET with Range, HEAD,
 *	  ListObjectsV2), over libcurl.
 *
 *	  S3 requests are signed with AWS Signature Version 4 (the publicly
 *	  documented request signing scheme, HMAC-SHA256 per RFC 2104), using
 *	  the server's own SHA-256 / HMAC implementation (src/common).  Requests
 *	  without credentials are sent unsigned (public buckets).
 *
 *	  Safety: redirects are not followed, only http and https are allowed,
 *	  connections time out (pg_parquetio.remote_timeout), responses are
 *	  bounded by the caller's buffer, query cancel aborts a transfer, and
 *	  neither credentials nor signed query strings appear in messages.
 *
 *	  Without libcurl the extension still builds; remote locations then
 *	  raise a "not supported by this build" error.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_remote.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <time.h>

#ifdef PQ_HAVE_LIBCURL
#include <curl/curl.h>
#endif

#include "common/cryptohash.h"
#include "common/hmac.h"
#include "common/sha2.h"
#include "miscadmin.h"
#include "pgtime.h"
#include "utils/builtins.h"

#include "pq_internal.h"

#ifndef PQ_HAVE_LIBCURL

bool
pq_remote_available(void)
{
	return false;
}

void
pq_remote_get(PqLocation *loc, PqRemoteOpts *ro, const char *method,
			  const char *query, int64 off, int64 len, bool suffix,
			  StringInfo body, uint8 *dst, int64 dst_cap, PqHttpResult *res)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("remote Parquet files are not supported by this build"),
			 errdetail("pg_parquetio was built without libcurl.")));
}

List *
pq_s3_list(PqRemoteOpts *ro, const char *bucket, const char *prefix)
{
	pq_remote_get(NULL, ro, "GET", NULL, 0, 0, false, NULL, NULL, 0, NULL);
	return NIL;
}

#else							/* PQ_HAVE_LIBCURL */

static CURL *pq_curl = NULL;

bool
pq_remote_available(void)
{
	return true;
}

/* ----------------------------------------------------------------
 * SigV4 helpers
 * ----------------------------------------------------------------
 */
static void
to_hex(const uint8 *in, int len, char *out)
{
	static const char hex[] = "0123456789abcdef";
	int			i;

	for (i = 0; i < len; i++)
	{
		out[2 * i] = hex[in[i] >> 4];
		out[2 * i + 1] = hex[in[i] & 15];
	}
	out[2 * len] = '\0';
}

static void
sha256_hex(const char *data, size_t len, char *out)
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_SHA256);
	uint8		dig[PG_SHA256_DIGEST_LENGTH];

	if (ctx == NULL || pg_cryptohash_init(ctx) < 0 ||
		pg_cryptohash_update(ctx, (const uint8 *) data, len) < 0 ||
		pg_cryptohash_final(ctx, dig, sizeof(dig)) < 0)
		elog(ERROR, "SHA-256 computation failed");
	pg_cryptohash_free(ctx);
	to_hex(dig, sizeof(dig), out);
}

static void
hmac256(const uint8 *key, size_t keylen, const char *data, uint8 *out)
{
	pg_hmac_ctx *ctx = pg_hmac_create(PG_SHA256);

	if (ctx == NULL || pg_hmac_init(ctx, key, keylen) < 0 ||
		pg_hmac_update(ctx, (const uint8 *) data, strlen(data)) < 0 ||
		pg_hmac_final(ctx, out, PG_SHA256_DIGEST_LENGTH) < 0)
		elog(ERROR, "HMAC-SHA256 computation failed");
	pg_hmac_free(ctx);
}

/* RFC 3986 percent-encoding; '/' kept when keep_slash */
static void
uri_encode(StringInfo out, const char *s, bool keep_slash)
{
	static const char hex[] = "0123456789ABCDEF";

	for (; *s; s++)
	{
		unsigned char c = (unsigned char) *s;

		if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' ||
			c == '~' || (keep_slash && c == '/'))
			appendStringInfoChar(out, (char) c);
		else
		{
			appendStringInfoChar(out, '%');
			appendStringInfoChar(out, hex[c >> 4]);
			appendStringInfoChar(out, hex[c & 15]);
		}
	}
}

/* ----------------------------------------------------------------
 * Request building
 * ----------------------------------------------------------------
 */
typedef struct PqRequest
{
	char	   *url;			/* full request URL */
	char	   *host;			/* Host header value */
	char	   *canon_uri;		/* S3: canonical URI */
	char	   *canon_query;	/* S3: canonical query string */
	bool		is_s3;
} PqRequest;

static void
split_endpoint(const char *endpoint, char **scheme, char **authority)
{
	const char *p = strstr(endpoint, "://");
	const char *a;
	const char *e;

	if (p == NULL)
	{
		*scheme = pstrdup("https");
		a = endpoint;
	}
	else
	{
		*scheme = pnstrdup(endpoint, p - endpoint);
		a = p + 3;
	}
	e = a;
	while (*e && *e != '/')
		e++;
	*authority = pnstrdup(a, e - a);
}

static void
build_s3_request(PqRequest *rq, PqRemoteOpts *ro, const char *bucket,
				 const char *key, const char *query)
{
	char	   *scheme;
	char	   *authority;
	bool		path_style;
	StringInfoData uri;
	StringInfoData url;

	if (ro->endpoint && ro->endpoint[0])
	{
		split_endpoint(ro->endpoint, &scheme, &authority);
		path_style = ro->path_style_set ? ro->path_style : true;
	}
	else
	{
		scheme = pstrdup("https");
		authority = psprintf("s3.%s.amazonaws.com",
							 ro->region ? ro->region : "us-east-1");
		/* dotted bucket names do not match the wildcard certificate */
		path_style = ro->path_style_set ? ro->path_style : (strchr(bucket, '.') != NULL);
	}

	initStringInfo(&uri);
	if (path_style)
	{
		appendStringInfoChar(&uri, '/');
		uri_encode(&uri, bucket, false);
		appendStringInfoChar(&uri, '/');
		rq->host = authority;
	}
	else
	{
		appendStringInfoChar(&uri, '/');
		rq->host = psprintf("%s.%s", bucket, authority);
	}
	if (key)
		uri_encode(&uri, key, true);
	rq->canon_uri = uri.data;
	rq->canon_query = query ? pstrdup(query) : pstrdup("");

	initStringInfo(&url);
	appendStringInfo(&url, "%s://%s%s", scheme, rq->host, uri.data);
	if (query && query[0])
		appendStringInfo(&url, "?%s", query);
	rq->url = url.data;
	rq->is_s3 = true;
}

static struct curl_slist *
sign_s3(PqRequest *rq, PqRemoteOpts *ro, const char *method,
		struct curl_slist *headers)
{
	static const char *empty_hash =
		"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
	pg_time_t	now = (pg_time_t) time(NULL);
	struct pg_tm *tmv;
	char		amzdate[32];
	char		datestamp[16];
	StringInfoData creq;
	StringInfoData sts;
	StringInfoData hdr;
	char		creq_hash[PG_SHA256_DIGEST_STRING_LENGTH];
	uint8		k1[PG_SHA256_DIGEST_LENGTH],
				k2[PG_SHA256_DIGEST_LENGTH];
	uint8		sig[PG_SHA256_DIGEST_LENGTH];
	char		sighex[PG_SHA256_DIGEST_STRING_LENGTH];
	char	   *secret_key;
	const char *region = ro->region ? ro->region : "us-east-1";
	const char *signed_headers;

	headers = curl_slist_append(headers, psprintf("x-amz-content-sha256: %s", empty_hash));
	if (ro->access_key == NULL || ro->secret_key == NULL)
		return headers;			/* anonymous request */

	tmv = pg_gmtime(&now);
	pg_strftime(amzdate, sizeof(amzdate), "%Y%m%dT%H%M%SZ", tmv);
	pg_strftime(datestamp, sizeof(datestamp), "%Y%m%d", tmv);

	signed_headers = ro->session_token
		? "host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
		: "host;x-amz-content-sha256;x-amz-date";

	initStringInfo(&creq);
	appendStringInfo(&creq, "%s\n%s\n%s\n", method, rq->canon_uri, rq->canon_query);
	appendStringInfo(&creq, "host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
					 rq->host, empty_hash, amzdate);
	if (ro->session_token)
		appendStringInfo(&creq, "x-amz-security-token:%s\n", ro->session_token);
	appendStringInfo(&creq, "\n%s\n%s", signed_headers, empty_hash);
	sha256_hex(creq.data, creq.len, creq_hash);

	initStringInfo(&sts);
	appendStringInfo(&sts, "AWS4-HMAC-SHA256\n%s\n%s/%s/s3/aws4_request\n%s",
					 amzdate, datestamp, region, creq_hash);

	secret_key = psprintf("AWS4%s", ro->secret_key);
	hmac256((const uint8 *) secret_key, strlen(secret_key), datestamp, k1);
	explicit_bzero(secret_key, strlen(secret_key));
	pfree(secret_key);
	hmac256(k1, sizeof(k1), region, k2);
	hmac256(k2, sizeof(k2), "s3", k1);
	hmac256(k1, sizeof(k1), "aws4_request", k2);
	hmac256(k2, sizeof(k2), sts.data, sig);
	explicit_bzero(k1, sizeof(k1));
	explicit_bzero(k2, sizeof(k2));
	to_hex(sig, sizeof(sig), sighex);

	headers = curl_slist_append(headers, psprintf("x-amz-date: %s", amzdate));
	if (ro->session_token)
		headers = curl_slist_append(headers,
									psprintf("x-amz-security-token: %s", ro->session_token));
	initStringInfo(&hdr);
	appendStringInfo(&hdr,
					 "Authorization: AWS4-HMAC-SHA256 Credential=%s/%s/%s/s3/aws4_request, "
					 "SignedHeaders=%s, Signature=%s",
					 ro->access_key, datestamp, region, signed_headers, sighex);
	headers = curl_slist_append(headers, hdr.data);
	explicit_bzero(hdr.data, hdr.len);
	pfree(hdr.data);
	return headers;
}

/* ----------------------------------------------------------------
 * Transfer
 * ----------------------------------------------------------------
 */
typedef struct PqSink
{
	uint8	   *dst;			/* fixed buffer, or NULL */
	int64		cap;
	StringInfo	si;				/* growing buffer, or NULL */
	int64		limit;			/* for si */
	int64		skip;			/* bytes to drop first (server ignored Range) */
	int64		got;
	bool		full;			/* stopped on purpose after "cap" bytes */
	bool		overflow;
	long		status;
	StringInfoData err;			/* error body (truncated) */
	PqHttpResult *res;
	CURL	   *curl;
} PqSink;

static size_t
sink_write(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	PqSink	   *s = (PqSink *) userdata;
	size_t		n = size * nmemb;
	size_t		total = n;

	if (s->status == 0)
		curl_easy_getinfo(s->curl, CURLINFO_RESPONSE_CODE, &s->status);
	if (s->status >= 300)
	{
		if (s->err.len < 4096)
			appendBinaryStringInfo(&s->err, ptr, Min(n, (size_t) (4096 - s->err.len)));
		return total;
	}
	if (s->skip > 0)
	{
		size_t		k = (size_t) Min((int64) n, s->skip);

		s->skip -= k;
		ptr += k;
		n -= k;
		if (n == 0)
			return total;
	}
	if (s->dst)
	{
		size_t		room = (size_t) (s->cap - s->got);
		size_t		k = Min(n, room);

		memcpy(s->dst + s->got, ptr, k);
		s->got += k;
		if (k < n)
		{
			/* more than requested: stop the transfer */
			s->full = true;
			return 0;
		}
		return total;
	}
	if (s->got + (int64) n > s->limit)
	{
		s->overflow = true;
		return 0;
	}
	appendBinaryStringInfo(s->si, ptr, n);
	s->got += n;
	return total;
}

static bool
header_is(const char *line, size_t len, const char *name, const char **val)
{
	size_t		nl = strlen(name);

	if (len <= nl + 1 || pg_strncasecmp(line, name, nl) != 0 || line[nl] != ':')
		return false;
	*val = line + nl + 1;
	while (**val == ' ' || **val == '\t')
		(*val)++;
	return true;
}

static char *
header_value(const char *v, const char *end)
{
	const char *e = end;

	while (e > v && (e[-1] == '\r' || e[-1] == '\n' || e[-1] == ' '))
		e--;
	return pnstrdup(v, e - v);
}

static size_t
sink_header(char *buffer, size_t size, size_t nitems, void *userdata)
{
	PqSink	   *s = (PqSink *) userdata;
	size_t		n = size * nitems;
	const char *v;
	const char *end = buffer + n;

	if (n >= 5 && strncmp(buffer, "HTTP/", 5) == 0)
	{
		/* a new response (e.g. after 100 Continue): reset */
		s->res->total_size = -1;
		s->status = 0;
		return n;
	}
	if (header_is(buffer, n, "Content-Range", &v))
	{
		const char *slash = memchr(v, '/', end - v);

		if (slash && slash[1] != '*')
			s->res->total_size = strtoi64(slash + 1, NULL, 10);
	}
	else if (header_is(buffer, n, "Content-Length", &v))
	{
		if (s->res->total_size < 0)
			s->res->total_size = -2 - strtoi64(v, NULL, 10);	/* provisional */
	}
	else if (header_is(buffer, n, "ETag", &v))
		s->res->etag = header_value(v, end);
	else if (header_is(buffer, n, "Last-Modified", &v))
		s->res->last_modified = header_value(v, end);
	return n;
}

static int
sink_progress(void *clientp, curl_off_t dltotal, curl_off_t dlnow,
			  curl_off_t ultotal, curl_off_t ulnow)
{
	return InterruptPending ? 1 : 0;
}

/* extract <tag>value</tag> from an XML body (first match) */
static char *
xml_tag(const char *xml, const char *tag, const char **after)
{
	char	   *open = psprintf("<%s>", tag);
	char	   *close = psprintf("</%s>", tag);
	const char *s = strstr(xml, open);
	const char *e;
	StringInfoData out;

	if (s == NULL)
		return NULL;
	s += strlen(open);
	e = strstr(s, close);
	if (e == NULL)
		return NULL;
	if (after)
		*after = e + strlen(close);
	/* decode the five predefined entities */
	initStringInfo(&out);
	while (s < e)
	{
		if (*s == '&')
		{
			static const char *const ent[] = {"&amp;", "&lt;", "&gt;", "&quot;", "&apos;"};
			static const char rep[] = {'&', '<', '>', '"', '\''};
			int			i;
			bool		done = false;

			for (i = 0; i < 5; i++)
				if (strncmp(s, ent[i], strlen(ent[i])) == 0)
				{
					appendStringInfoChar(&out, rep[i]);
					s += strlen(ent[i]);
					done = true;
					break;
				}
			if (done)
				continue;
		}
		appendStringInfoChar(&out, *s++);
	}
	return out.data;
}

/*
 * Perform one request.  "loc" names an http(s) URL or an S3 object; when
 * NULL, "bucket"/"key" come from the caller via an S3 listing request (see
 * pq_s3_list).  Range: "off"/"len" (len > 0), or the last "len" bytes when
 * "suffix".  The body goes to "dst" (capacity dst_cap) or to "body".
 */
static void
do_request(PqRequest *rq, PqRemoteOpts *ro, const char *display,
		   const char *method, int64 off, int64 len, bool suffix,
		   StringInfo body, uint8 *dst, int64 dst_cap, PqHttpResult *res)
{
	int			attempt;
	char		errbuf[CURL_ERROR_SIZE];
	int64		skip = 0;		/* server ignores Range: drop this many bytes */

	for (attempt = 0;; attempt++)
	{
		PqSink		s;
		struct curl_slist *headers = NULL;
		CURLcode	rc;
		long		status = 0;
		bool		retry = false;
		char	   *range = NULL;
		bool		is_head = (strcmp(method, "HEAD") == 0);

		CHECK_FOR_INTERRUPTS();
		if (pq_curl == NULL)
		{
			if (curl_global_init(CURL_GLOBAL_ALL) != CURLE_OK)
				elog(ERROR, "could not initialize libcurl");
			pq_curl = curl_easy_init();
			if (pq_curl == NULL)
				elog(ERROR, "could not create a libcurl handle");
		}
		else
			curl_easy_reset(pq_curl);	/* keeps the connection cache */

		memset(&s, 0, sizeof(s));
		initStringInfo(&s.err);
		s.curl = pq_curl;
		s.res = res;
		s.skip = skip;
		res->status = 0;
		res->total_size = -1;
		res->etag = NULL;
		res->last_modified = NULL;
		res->nbytes = 0;
		if (dst)
		{
			s.dst = dst;
			s.cap = dst_cap;
		}
		else if (body)
		{
			resetStringInfo(body);
			s.si = body;
			s.limit = (int64) pq_max_footer_mb * 1024 * 1024 + 65536;
		}
		else
		{
			s.si = makeStringInfo();
			s.limit = 1024 * 1024;
		}

		headers = curl_slist_append(headers, psprintf("Host: %s", rq->host));
		if (rq->is_s3)
			headers = sign_s3(rq, ro, method, headers);
		if (skip > 0)
			range = NULL;
		else if (suffix)
			range = psprintf("-" INT64_FORMAT, len);
		else if (len > 0)
			range = psprintf(INT64_FORMAT "-" INT64_FORMAT, off, off + len - 1);

		errbuf[0] = '\0';
		curl_easy_setopt(pq_curl, CURLOPT_URL, rq->url);
		curl_easy_setopt(pq_curl, CURLOPT_HTTPHEADER, headers);
		curl_easy_setopt(pq_curl, CURLOPT_ERRORBUFFER, errbuf);
		curl_easy_setopt(pq_curl, CURLOPT_FOLLOWLOCATION, 0L);
#if LIBCURL_VERSION_NUM >= 0x075500
		curl_easy_setopt(pq_curl, CURLOPT_PROTOCOLS_STR, "http,https");
#else
		curl_easy_setopt(pq_curl, CURLOPT_PROTOCOLS, (long) (CURLPROTO_HTTP | CURLPROTO_HTTPS));
#endif
		curl_easy_setopt(pq_curl, CURLOPT_NOSIGNAL, 1L);
		curl_easy_setopt(pq_curl, CURLOPT_CONNECTTIMEOUT, (long) Min(pq_remote_timeout, 30));
		curl_easy_setopt(pq_curl, CURLOPT_LOW_SPEED_LIMIT, 1L);
		curl_easy_setopt(pq_curl, CURLOPT_LOW_SPEED_TIME, (long) pq_remote_timeout);
		curl_easy_setopt(pq_curl, CURLOPT_USERAGENT, "AlohaDB pg_parquetio");
		curl_easy_setopt(pq_curl, CURLOPT_WRITEFUNCTION, sink_write);
		curl_easy_setopt(pq_curl, CURLOPT_WRITEDATA, &s);
		curl_easy_setopt(pq_curl, CURLOPT_HEADERFUNCTION, sink_header);
		curl_easy_setopt(pq_curl, CURLOPT_HEADERDATA, &s);
		curl_easy_setopt(pq_curl, CURLOPT_NOPROGRESS, 0L);
		curl_easy_setopt(pq_curl, CURLOPT_XFERINFOFUNCTION, sink_progress);
		if (is_head)
			curl_easy_setopt(pq_curl, CURLOPT_NOBODY, 1L);
		if (range)
			curl_easy_setopt(pq_curl, CURLOPT_RANGE, range);

		rc = curl_easy_perform(pq_curl);
		curl_easy_getinfo(pq_curl, CURLINFO_RESPONSE_CODE, &status);
		curl_slist_free_all(headers);
		res->status = status;
		res->nbytes = s.got;
		if (res->total_size < -1)
			res->total_size = -2 - res->total_size;	/* from Content-Length */

		if (rc == CURLE_ABORTED_BY_CALLBACK)
		{
			CHECK_FOR_INTERRUPTS();
			continue;			/* an interrupt that did not cancel: redo */
		}
		if (rc == CURLE_WRITE_ERROR && s.full)
			rc = CURLE_OK;
		if (rc == CURLE_WRITE_ERROR && s.overflow)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("response from \"%s\" is too large", display)));
		if (rc != CURLE_OK)
		{
			if (attempt < 2)
				retry = true;
			else
				ereport(ERROR,
						(errcode(ERRCODE_CONNECTION_FAILURE),
						 errmsg("could not read \"%s\": %s", display,
								errbuf[0] ? errbuf : curl_easy_strerror(rc))));
		}
		else if (status >= 500 && attempt < 2)
			retry = true;
		else if (status == 200 && !is_head && skip == 0 && !suffix && len > 0 && off > 0)
		{
			/* the server ignored Range: read again, dropping the prefix */
			if (off > 64 * 1024 * 1024)
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("server for \"%s\" does not support range requests",
								display)));
			skip = off;
			continue;
		}

		if (retry)
		{
			pg_usleep(200000L << attempt);
			continue;
		}

		if (status >= 300 || status == 0)
		{
			char	   *code = s.err.len ? xml_tag(s.err.data, "Code", NULL) : NULL;

			ereport(ERROR,
					(errcode(status == 404 ? ERRCODE_UNDEFINED_FILE :
							 (status == 401 || status == 403) ? ERRCODE_INSUFFICIENT_PRIVILEGE :
							 ERRCODE_CONNECTION_FAILURE),
					 errmsg("could not read \"%s\": HTTP status %ld%s%s", display, status,
							code ? ", " : "", code ? code : "")));
		}
		if (status == 200 && suffix && !is_head && s.si)
		{
			/* the server sent the whole object instead of its tail */
			int64		total = s.si->len;

			res->total_size = total;
			if (total > len)
			{
				memmove(s.si->data, s.si->data + total - len, len);
				s.si->len = (int) len;
				s.si->data[len] = '\0';
			}
		}
		if (dst && len > 0 && s.got < len)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("short read from \"%s\": got " INT64_FORMAT " of " INT64_FORMAT " bytes",
							display, s.got, len)));
		return;
	}
}

void
pq_remote_get(PqLocation *loc, PqRemoteOpts *ro, const char *method,
			  const char *query, int64 off, int64 len, bool suffix,
			  StringInfo body, uint8 *dst, int64 dst_cap, PqHttpResult *res)
{
	PqRequest	rq;
	PqHttpResult dummy;

	memset(&rq, 0, sizeof(rq));
	if (res == NULL)
		res = &dummy;
	if (loc->kind == PQS_S3)
		build_s3_request(&rq, ro, loc->bucket, loc->key, query);
	else
	{
		char	   *scheme,
				   *authority;

		rq.url = loc->name;
		split_endpoint(loc->name, &scheme, &authority);
		/* drop any userinfo from the Host header */
		if (strchr(authority, '@'))
			authority = pstrdup(strrchr(authority, '@') + 1);
		rq.host = authority;
	}
	do_request(&rq, ro, pq_redact(loc->name), method, off, len, suffix,
			   body, dst, dst_cap, res);
}

/* ListObjectsV2: all keys under "prefix" (capped) */
List *
pq_s3_list(PqRemoteOpts *ro, const char *bucket, const char *prefix)
{
	List	   *keys = NIL;
	char	   *token = NULL;
	StringInfoData body;
	char	   *display = psprintf("s3://%s/%s", bucket, prefix);

	initStringInfo(&body);
	for (;;)
	{
		PqRequest	rq;
		PqHttpResult res;
		StringInfoData q;
		const char *p;
		char	   *k;
		char	   *trunc;

		/* canonical query: parameters sorted by name */
		initStringInfo(&q);
		if (token)
		{
			appendStringInfoString(&q, "continuation-token=");
			uri_encode(&q, token, false);
			appendStringInfoChar(&q, '&');
		}
		appendStringInfoString(&q, "list-type=2&prefix=");
		uri_encode(&q, prefix, false);

		memset(&rq, 0, sizeof(rq));
		build_s3_request(&rq, ro, bucket, NULL, q.data);
		do_request(&rq, ro, display, "GET", 0, 0, false, &body, NULL, 0, &res);

		p = body.data;
		for (;;)
		{
			const char *after;
			const char *c = strstr(p, "<Contents>");

			if (c == NULL)
				break;
			k = xml_tag(c, "Key", &after);
			if (k == NULL)
				break;
			keys = lappend(keys, k);
			p = after;
			if (list_length(keys) > 100000)
				ereport(ERROR,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("more than 100000 objects under \"%s\"", display)));
		}
		trunc = xml_tag(body.data, "IsTruncated", NULL);
		if (trunc == NULL || strcmp(trunc, "true") != 0)
			break;
		token = xml_tag(body.data, "NextContinuationToken", NULL);
		if (token == NULL)
			break;
		CHECK_FOR_INTERRUPTS();
	}
	return keys;
}

#endif							/* PQ_HAVE_LIBCURL */
