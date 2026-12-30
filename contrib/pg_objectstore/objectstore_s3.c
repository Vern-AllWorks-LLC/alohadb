/*-------------------------------------------------------------------------
 *
 * objectstore_s3.c
 *	  AWS S3 operations using SigV4 request signing.
 *
 *	  Requests are signed with AWS Signature Version 4, the publicly
 *	  documented signing scheme (HMAC-SHA256, RFC 2104 / FIPS 198), the
 *	  same way pg_parquetio signs its requests.
 *
 *	  HTTP transport: libcurl (MIT license).
 *	  SHA-256/HMAC: OpenSSL EVP_MAC (Apache 2.0 / OpenSSL license).
 *
 * Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_objectstore/objectstore_s3.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "varatt.h"

#include "pg_objectstore.h"

#include <curl/curl.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>
#include <time.h>
#include <string.h>
#include <stdio.h>

/* ----------------------------------------------------------------
 * JSON field extractor
 *
 * Extremely lightweight: find "key":"value" in a JSON object.
 * Only handles simple string values (no nesting needed here).
 * ---------------------------------------------------------------- */
static bool
json_extract_str(const char *json, const char *key,
				 char *out, size_t out_len)
{
	const char *p;
	char		search[256];
	size_t		key_len;

	snprintf(search, sizeof(search), "\"%s\"", key);
	p = strstr(json, search);
	if (!p)
		return false;

	p += strlen(search);
	while (*p == ' ' || *p == ':' || *p == ' ') p++;
	if (*p != '"')
		return false;
	p++;

	key_len = 0;
	while (*p && *p != '"' && key_len < out_len - 1)
		out[key_len++] = *p++;
	out[key_len] = '\0';
	return key_len > 0;
}

/* ----------------------------------------------------------------
 * s3_hex_encode: encode raw bytes as lowercase hex string.
 * out must have at least 2*len+1 bytes.
 * ---------------------------------------------------------------- */
static void
s3_hex_encode(const unsigned char *in, size_t len, char *out)
{
	static const char hex[] = "0123456789abcdef";
	size_t i;

	for (i = 0; i < len; i++)
	{
		out[2*i]   = hex[(in[i] >> 4) & 0xf];
		out[2*i+1] = hex[in[i] & 0xf];
	}
	out[2*len] = '\0';
}

/* ----------------------------------------------------------------
 * hmac_sha256: compute HMAC-SHA256 of data with key.
 * out must be at least SHA256_DIGEST_LENGTH (32) bytes.
 * ---------------------------------------------------------------- */
static void
hmac_sha256(const unsigned char *key, size_t key_len,
			const char *data, size_t data_len,
			unsigned char *out)
{
	unsigned int out_len = SHA256_DIGEST_LENGTH;

	HMAC(EVP_sha256(), key, (int) key_len,
		 (const unsigned char *) data, data_len,
		 out, &out_len);
}

/* ----------------------------------------------------------------
 * sha256_hex: SHA-256 hash of data, returned as hex string.
 * out_hex must be at least 65 bytes.
 * ---------------------------------------------------------------- */
static void
sha256_hex(const char *data, size_t data_len, char *out_hex)
{
	unsigned char hash[SHA256_DIGEST_LENGTH];

	SHA256((const unsigned char *) data, data_len, hash);
	s3_hex_encode(hash, SHA256_DIGEST_LENGTH, out_hex);
}

/* ----------------------------------------------------------------
 * Request signing: AWS Signature Version 4, as publicly specified
 * (canonical request -> string to sign -> HMAC-SHA256 key derivation).
 * The same scheme pg_parquetio uses.
 * ---------------------------------------------------------------- */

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

/* One S3 request: where to send it and what to sign */
typedef struct S3Request
{
	char	   *url;			/* full URL */
	char	   *host;			/* Host header */
	char	   *canon_uri;		/* canonical URI (encoded, leading '/') */
	char	   *canon_query;	/* canonical query string (sorted, encoded) */
	char		region[64];
	char		access_key[128];
	char		secret_key[256];
	char		session_token[2048];
} S3Request;

/*
 * Build the request for bucket/key (key may be NULL for bucket-level
 * requests) with an already canonical query string.
 *
 * Without an "endpoint" the request goes to the regional S3 host in
 * virtual-hosted style (bucket.s3.region.amazonaws.com; path style for
 * bucket names with dots, which do not match the wildcard certificate).
 * With an "endpoint" (a host, host:port or URL; http:// is allowed for
 * local S3-compatible services) path style is used: endpoint/bucket/key.
 */
static void
s3_build_request(S3Request *rq, const char *config_json,
				 const char *bucket, const char *key, const char *canon_query)
{
	char		endpoint[512];
	char	   *scheme;
	char	   *authority;
	bool		path_style;
	StringInfoData uri;
	StringInfoData url;

	if (!json_extract_str(config_json, "region", rq->region, sizeof(rq->region)))
		strlcpy(rq->region, "us-east-1", sizeof(rq->region));

	/*
	 * Credentials are required for SigV4 signing.  Never sign with
	 * uninitialized buffers: a credential registered without keys used to
	 * crash the backend.
	 */
	rq->access_key[0] = rq->secret_key[0] = rq->session_token[0] = '\0';
	if (!json_extract_str(config_json, "access_key_id", rq->access_key, sizeof(rq->access_key)) ||
		!json_extract_str(config_json, "secret_access_key", rq->secret_key, sizeof(rq->secret_key)))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("pg_objectstore: S3 credential is missing \"access_key_id\" or \"secret_access_key\"")));
	(void) json_extract_str(config_json, "session_token", rq->session_token,
							sizeof(rq->session_token));

	if (json_extract_str(config_json, "endpoint", endpoint, sizeof(endpoint)) &&
		endpoint[0] != '\0')
	{
		const char *p = strstr(endpoint, "://");
		const char *a = p ? p + 3 : endpoint;
		const char *e = a;

		scheme = p ? pnstrdup(endpoint, p - endpoint) : pstrdup("https");
		if (strcmp(scheme, "https") != 0 && strcmp(scheme, "http") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("pg_objectstore: endpoint must use http or https")));
		while (*e && *e != '/')
			e++;
		authority = pnstrdup(a, e - a);
		path_style = true;
	}
	else
	{
		scheme = pstrdup("https");
		authority = psprintf("s3.%s.amazonaws.com", rq->region);
		path_style = (strchr(bucket, '.') != NULL);
	}

	initStringInfo(&uri);
	appendStringInfoChar(&uri, '/');
	if (path_style)
	{
		uri_encode(&uri, bucket, false);
		appendStringInfoChar(&uri, '/');
		rq->host = authority;
	}
	else
		rq->host = psprintf("%s.%s", bucket, authority);
	if (key)
		uri_encode(&uri, key, true);
	rq->canon_uri = uri.data;
	rq->canon_query = pstrdup(canon_query ? canon_query : "");

	initStringInfo(&url);
	appendStringInfo(&url, "%s://%s%s", scheme, rq->host, uri.data);
	if (rq->canon_query[0])
		appendStringInfo(&url, "?%s", rq->canon_query);
	rq->url = url.data;
}

/*
 * Add the SigV4 headers (x-amz-content-sha256, x-amz-date, optionally
 * x-amz-security-token, Authorization) for this request and payload.
 */
static struct curl_slist *
s3_sign(S3Request *rq, const char *method, const char *payload_hash,
		struct curl_slist *headers)
{
	time_t		now;
	struct tm	gmt;
	char		amzdate[20];
	char		datestamp[16];
	const char *signed_headers;
	StringInfoData creq;
	StringInfoData sts;
	StringInfoData hdr;
	char		creq_hash[65];
	char		key_secret[300];
	unsigned char k1[SHA256_DIGEST_LENGTH];
	unsigned char k2[SHA256_DIGEST_LENGTH];
	char		sighex[65];

	time(&now);
	gmtime_r(&now, &gmt);
	strftime(amzdate, sizeof(amzdate), "%Y%m%dT%H%M%SZ", &gmt);
	strftime(datestamp, sizeof(datestamp), "%Y%m%d", &gmt);

	signed_headers = rq->session_token[0]
		? "host;x-amz-content-sha256;x-amz-date;x-amz-security-token"
		: "host;x-amz-content-sha256;x-amz-date";

	initStringInfo(&creq);
	appendStringInfo(&creq, "%s\n%s\n%s\n", method, rq->canon_uri, rq->canon_query);
	appendStringInfo(&creq, "host:%s\nx-amz-content-sha256:%s\nx-amz-date:%s\n",
					 rq->host, payload_hash, amzdate);
	if (rq->session_token[0])
		appendStringInfo(&creq, "x-amz-security-token:%s\n", rq->session_token);
	appendStringInfo(&creq, "\n%s\n%s", signed_headers, payload_hash);
	sha256_hex(creq.data, creq.len, creq_hash);

	initStringInfo(&sts);
	appendStringInfo(&sts, "AWS4-HMAC-SHA256\n%s\n%s/%s/s3/aws4_request\n%s",
					 amzdate, datestamp, rq->region, creq_hash);

	snprintf(key_secret, sizeof(key_secret), "AWS4%s", rq->secret_key);
	hmac_sha256((const unsigned char *) key_secret, strlen(key_secret),
				datestamp, strlen(datestamp), k1);
	explicit_bzero(key_secret, sizeof(key_secret));
	hmac_sha256(k1, sizeof(k1), rq->region, strlen(rq->region), k2);
	hmac_sha256(k2, sizeof(k2), "s3", 2, k1);
	hmac_sha256(k1, sizeof(k1), "aws4_request", strlen("aws4_request"), k2);
	hmac_sha256(k2, sizeof(k2), sts.data, sts.len, k1);
	s3_hex_encode(k1, SHA256_DIGEST_LENGTH, sighex);
	explicit_bzero(k1, sizeof(k1));
	explicit_bzero(k2, sizeof(k2));

	headers = curl_slist_append(headers, psprintf("x-amz-content-sha256: %s", payload_hash));
	headers = curl_slist_append(headers, psprintf("x-amz-date: %s", amzdate));
	if (rq->session_token[0])
		headers = curl_slist_append(headers,
									psprintf("x-amz-security-token: %s", rq->session_token));
	initStringInfo(&hdr);
	appendStringInfo(&hdr,
					 "Authorization: AWS4-HMAC-SHA256 Credential=%s/%s/%s/s3/aws4_request, "
					 "SignedHeaders=%s, Signature=%s",
					 rq->access_key, datestamp, rq->region, signed_headers, sighex);
	headers = curl_slist_append(headers, hdr.data);
	explicit_bzero(hdr.data, hdr.len);
	pfree(hdr.data);
	return headers;
}

/* ----------------------------------------------------------------
 * libcurl response buffer
 * ---------------------------------------------------------------- */
typedef struct CurlBuffer
{
	char   *data;
	size_t	len;
	size_t	alloc;
} CurlBuffer;

static size_t
curl_write_cb(char *ptr, size_t size, size_t nmemb, void *userdata)
{
	CurlBuffer *buf = (CurlBuffer *) userdata;
	size_t		total = size * nmemb;

	if (buf->len + total + 1 > buf->alloc)
	{
		size_t	new_alloc = buf->alloc * 2 + total + 1024;
		buf->data = repalloc(buf->data, new_alloc);
		buf->alloc = new_alloc;
	}
	memcpy(buf->data + buf->len, ptr, total);
	buf->len += total;
	buf->data[buf->len] = '\0';
	return total;
}

/* ----------------------------------------------------------------
 * s3_do_request
 *
 * Send a signed request.  Returns the response body as a palloc'd
 * bytea, or NULL (with a WARNING) on a transport error or a non-2xx
 * status.  Redirects are not followed (they would be re-signed for
 * another host).
 * ---------------------------------------------------------------- */
static bytea *
s3_do_request(S3Request *rq, const char *method,
			  const char *body, size_t body_len)
{
	CURL	   *curl;
	ObjectstoreUpload upload;
	CURLcode	res;
	CurlBuffer	buf;
	struct curl_slist *headers = NULL;
	char		payload_hash[65];
	bytea	   *result = NULL;

	sha256_hex(body ? body : "", body_len, payload_hash);
	headers = s3_sign(rq, method, payload_hash, headers);

	buf.alloc = 4096;
	buf.len = 0;
	buf.data = palloc(buf.alloc);

	curl = curl_easy_init();
	if (!curl)
	{
		curl_slist_free_all(headers);
		return NULL;
	}

	curl_easy_setopt(curl, CURLOPT_URL, rq->url);
	curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
	curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curl_write_cb);
	curl_easy_setopt(curl, CURLOPT_WRITEDATA, &buf);
	curl_easy_setopt(curl, CURLOPT_TIMEOUT, 30L);
	curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 0L);
	curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
#if LIBCURL_VERSION_NUM >= 0x075500
	curl_easy_setopt(curl, CURLOPT_PROTOCOLS_STR, "http,https");
#else
	curl_easy_setopt(curl, CURLOPT_PROTOCOLS, (long) (CURLPROTO_HTTP | CURLPROTO_HTTPS));
#endif

	if (strcmp(method, "GET") == 0)
		curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
	else if (strcmp(method, "DELETE") == 0)
		curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "DELETE");
	else if (strcmp(method, "PUT") == 0)
	{
		/*
		 * Without a read function libcurl treats READDATA as a FILE * and
		 * crashed the backend.
		 */
		upload.data = body;
		upload.len = body_len;
		upload.pos = 0;
		curl_easy_setopt(curl, CURLOPT_UPLOAD, 1L);
		curl_easy_setopt(curl, CURLOPT_READFUNCTION, objectstore_upload_read);
		curl_easy_setopt(curl, CURLOPT_READDATA, &upload);
		curl_easy_setopt(curl, CURLOPT_INFILESIZE_LARGE,
						 (curl_off_t) body_len);
	}

	res = curl_easy_perform(curl);

	if (res == CURLE_OK)
	{
		long		http_code = 0;

		curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_code);
		if (http_code >= 200 && http_code < 300)
		{
			result = (bytea *) palloc(VARHDRSZ + buf.len);
			SET_VARSIZE(result, VARHDRSZ + buf.len);
			memcpy(VARDATA(result), buf.data, buf.len);
		}
		else
			elog(WARNING, "pg_objectstore: S3 returned HTTP %ld for %s %s",
				 http_code, method, rq->url);
	}
	else
		elog(WARNING, "pg_objectstore: S3 request failed: %s", curl_easy_strerror(res));

	curl_slist_free_all(headers);
	curl_easy_cleanup(curl);
	pfree(buf.data);

	return result;
}

/* ----------------------------------------------------------------
 * s3://bucket/key -> bucket and key
 * ---------------------------------------------------------------- */
static void
parse_s3_uri(const char *uri, char **bucket, char **key)
{
	const char *p = uri;
	const char *slash;

	if (strncmp(p, "s3://", 5) == 0)
		p += 5;
	slash = strchr(p, '/');
	if (slash)
	{
		*bucket = pnstrdup(p, slash - p);
		*key = pstrdup(slash + 1);
	}
	else
	{
		*bucket = pstrdup(p);
		*key = pstrdup("");
	}
	if ((*bucket)[0] == '\0')
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("pg_objectstore: no bucket in \"%s\"", uri),
				 errhint("Use s3://bucket/key.")));
}

/* ----------------------------------------------------------------
 * Public S3 operations
 * ---------------------------------------------------------------- */

bytea *
s3_object_get(const char *uri, const char *config_json)
{
	char	   *bucket;
	char	   *key;
	S3Request	rq;

	parse_s3_uri(uri, &bucket, &key);
	s3_build_request(&rq, config_json, bucket, key, NULL);
	return s3_do_request(&rq, "GET", NULL, 0);
}

bool
s3_object_put(const char *uri, bytea *data, const char *config_json)
{
	char	   *bucket;
	char	   *key;
	S3Request	rq;

	parse_s3_uri(uri, &bucket, &key);
	s3_build_request(&rq, config_json, bucket, key, NULL);
	return s3_do_request(&rq, "PUT", VARDATA_ANY(data),
						 VARSIZE_ANY_EXHDR(data)) != NULL;
}

bool
s3_object_delete(const char *uri, const char *config_json)
{
	char	   *bucket;
	char	   *key;
	S3Request	rq;

	parse_s3_uri(uri, &bucket, &key);
	s3_build_request(&rq, config_json, bucket, key, NULL);
	return s3_do_request(&rq, "DELETE", NULL, 0) != NULL;
}

/* ISO 8601 "2026-12-15T10:00:00.000Z" -> Unix seconds, 0 if unparsable */
static int64
parse_iso8601(const char *s)
{
	struct tm	tm;
	int			n;

	memset(&tm, 0, sizeof(tm));
	n = sscanf(s, "%4d-%2d-%2dT%2d:%2d:%2d",
			   &tm.tm_year, &tm.tm_mon, &tm.tm_mday,
			   &tm.tm_hour, &tm.tm_min, &tm.tm_sec);
	if (n != 6)
		return 0;
	{
		/* days since 1970-01-01 (proleptic Gregorian; no timegm on Windows) */
		int			y = tm.tm_year - (tm.tm_mon <= 2);
		int			era = (y >= 0 ? y : y - 399) / 400;
		int			yoe = y - era * 400;
		int			mp = (tm.tm_mon + 9) % 12;
		int			doy = (153 * mp + 2) / 5 + tm.tm_mday - 1;
		int			doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
		int64		days = (int64) era * 146097 + doe - 719468;

		return days * 86400 + tm.tm_hour * 3600 + tm.tm_min * 60 + tm.tm_sec;
	}
}

/* Decode the XML entities S3 uses in keys */
static void
xml_unescape(char *s)
{
	char	   *r = s;
	char	   *w = s;

	while (*r)
	{
		if (*r == '&')
		{
			if (strncmp(r, "&amp;", 5) == 0) { *w++ = '&'; r += 5; continue; }
			if (strncmp(r, "&lt;", 4) == 0) { *w++ = '<'; r += 4; continue; }
			if (strncmp(r, "&gt;", 4) == 0) { *w++ = '>'; r += 4; continue; }
			if (strncmp(r, "&quot;", 6) == 0) { *w++ = '"'; r += 6; continue; }
			if (strncmp(r, "&apos;", 6) == 0) { *w++ = '\''; r += 6; continue; }
		}
		*w++ = *r++;
	}
	*w = '\0';
}

/* ----------------------------------------------------------------
 * s3_object_list: ListObjectsV2 of s3://bucket/prefix.
 *
 * S3 returns XML like:
 *   <Contents><Key>...</Key><Size>N</Size>
 *             <LastModified>...</LastModified><ETag>...</ETag></Contents>
 *
 * We use a minimal hand-written XML scanner (no libxml2 needed).
 * ---------------------------------------------------------------- */
ObjstoreListResult *
s3_object_list(const char *prefix, const char *config_json,
			   int max_keys, int *out_nresults)
{
	char	   *bucket;
	char	   *key_prefix;
	S3Request	rq;
	StringInfoData query;
	bytea	   *response;
	ObjstoreListResult *results;
	int			cap = 64,
				n = 0;
	char	   *body;
	char	   *p;

	parse_s3_uri(prefix, &bucket, &key_prefix);

	/* canonical query: parameters sorted by name, values URI-encoded */
	initStringInfo(&query);
	appendStringInfo(&query, "list-type=2&max-keys=%d&prefix=", max_keys);
	uri_encode(&query, key_prefix, false);

	s3_build_request(&rq, config_json, bucket, NULL, query.data);
	response = s3_do_request(&rq, "GET", NULL, 0);
	if (!response)
	{
		*out_nresults = 0;
		return NULL;
	}

	/* NUL-terminated copy of the body */
	body = pnstrdup(VARDATA_ANY(response), VARSIZE_ANY_EXHDR(response));

	results = palloc(sizeof(ObjstoreListResult) * cap);

	p = body;
	while ((p = strstr(p, "<Contents>")) != NULL)
	{
		char		key[1024] = "";
		char		size_str[32] = "0";
		char		lmod[64] = "";
		char		etag[128] = "";
		char	   *end;

		end = strstr(p, "</Contents>");
		if (!end)
			break;
		*end = '\0';			/* look only inside this <Contents> */

#define EXTRACT_XML(tag, buf, bufsz) do { \
	char *_s = strstr(p, "<" tag ">"); \
	char *_e = _s ? strstr(_s, "</" tag ">") : NULL; \
	if (_s && _e) { \
		size_t _l; \
		_s += strlen("<" tag ">"); \
		_l = (size_t)(_e - _s); \
		if (_l >= (bufsz)) _l = (bufsz) - 1; \
		memcpy(buf, _s, _l); \
		buf[_l] = '\0'; \
	} \
} while(0)

		EXTRACT_XML("Key", key, sizeof(key));
		EXTRACT_XML("Size", size_str, sizeof(size_str));
		EXTRACT_XML("LastModified", lmod, sizeof(lmod));
		EXTRACT_XML("ETag", etag, sizeof(etag));
#undef EXTRACT_XML

		xml_unescape(key);
		xml_unescape(etag);

		if (n >= cap)
		{
			cap *= 2;
			results = repalloc(results, sizeof(ObjstoreListResult) * cap);
		}

		strlcpy(results[n].key, key, sizeof(results[n].key));
		results[n].size_bytes = (int64) strtoll(size_str, NULL, 10);
		results[n].last_modified = parse_iso8601(lmod);
		strlcpy(results[n].etag, etag, sizeof(results[n].etag));
		n++;

		p = end + strlen("</Contents>");
	}

	*out_nresults = n;
	return results;
}
