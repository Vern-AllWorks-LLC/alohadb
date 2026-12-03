/*-------------------------------------------------------------------------
 *
 * restapi_http.c
 *	  HTTP server background worker for the pg_restapi extension.
 *
 *	  Implements a non-blocking TCP HTTP/1.1 server that accepts
 *	  connections, parses HTTP requests, dispatches them to the
 *	  REST-to-SQL handler (or the OTLP receiver), and sends back JSON
 *	  responses.
 *
 *	  When pg_restapi.otlp_grpc_port is set, a second listen socket accepts
 *	  OTLP/gRPC (HTTP/2) connections; those are handled by
 *	  restapi_grpc.c (RestApiConn.h2 != NULL) inside the same event loop.
 *
 *	  With pg_restapi.ssl = on both ports speak TLS (restapi_tls.c): the
 *	  handshake is driven by this loop and all socket I/O goes through
 *	  restapi_conn_recv()/restapi_conn_send().
 *
 *	  Connections are persistent (HTTP/1.1 keep-alive): after a response
 *	  the connection waits for the next request, up to
 *	  pg_restapi.keepalive_timeout idle and pg_restapi.keepalive_requests
 *	  requests, unless the client asked for "Connection: close" (or spoke
 *	  HTTP/1.0 without "Connection: keep-alive") or the request could not
 *	  be read completely.  Pipelined requests are answered in order.  When
 *	  all connection slots are taken, the longest-idle connection is closed
 *	  to make room for a new one.  Request bodies are framed by
 *	  Content-Length or Transfer-Encoding: chunked and limited by
 *	  pg_restapi.max_body_size; "Expect: 100-continue" is answered so
 *	  clients that wait for it do not stall.
 *
 * Copyright (c) 2025, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_http.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

/*
 * Networking.  On Windows these headers are PostgreSQL's winsock wrappers
 * (src/include/port/win32), and socket()/accept()/recv()/send() map to the
 * pgwin32_* emulation; the event loop uses WaitEventSet on all platforms.
 */
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>

#ifndef SHUT_WR
#define SHUT_WR SD_SEND			/* Windows */
#endif

/* Background worker essentials */
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/waiteventset.h"
#include "utils/wait_event.h"

/* SPI and transaction management */
#include "access/xact.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "pgstat.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/varlena.h"

#include "pg_restapi.h"

/* ----------------------------------------------------------------
 * Forward declarations
 * ---------------------------------------------------------------- */

/*
 * Error recovery in the event loop (see pg_restapi_worker_main): the
 * connection being serviced and the request's memory, if any.
 */
static RestApiConn *volatile restapi_current_conn = NULL;
static sigjmp_buf restapi_error_jmp;
static uint64 restapi_round = 1;
static MemoryContext restapi_current_work_cxt = NULL;

static void restapi_conn_init(RestApiConn *conn, pgsocket fd);
static void restapi_conn_close(RestApiConn *conn);
static bool restapi_conn_read(RestApiConn *conn);
static bool restapi_conn_write(RestApiConn *conn);
static bool restapi_request_complete(RestApiConn *conn);
static void restapi_process_conn(RestApiConn *conn);
static void restapi_conn_next_request(RestApiConn *conn);
static bool restapi_conn_idle(RestApiConn *conn);
static bool restapi_conn_stalled(RestApiConn *conn, TimestampTz now, long *timeout);
static const char *http_status_reason(int status);
static int	find_header_end(const char *buf, int len);
static int	chunked_scan(const char *p, int len, char *out, int *out_len,
						 int *resume_pos, int *resume_decoded);
static bool parse_content_length(const char *val, int vlen, int *result);

/* ----------------------------------------------------------------
 * http_status_reason
 *
 * Map an HTTP status code to its standard reason phrase.
 * ---------------------------------------------------------------- */
static const char *
http_status_reason(int status)
{
	switch (status)
	{
		case 200:
			return "OK";
		case 201:
			return "Created";
		case 204:
			return "No Content";
		case 206:
			return "Partial Content";
		case 302:
			return "Found";
		case 303:
			return "See Other";
		case 304:
			return "Not Modified";
		case 300:
			return "Multiple Choices";
		case 400:
			return "Bad Request";
		case 401:
			return "Unauthorized";
		case 403:
			return "Forbidden";
		case 404:
			return "Not Found";
		case 405:
			return "Method Not Allowed";
		case 406:
			return "Not Acceptable";
		case 409:
			return "Conflict";
		case 411:
			return "Length Required";
		case 412:
			return "Precondition Failed";
		case 413:
			return "Content Too Large";
		case 415:
			return "Unsupported Media Type";
		case 416:
			return "Range Not Satisfiable";
		case 422:
			return "Unprocessable Content";
		case 429:
			return "Too Many Requests";
		case 431:
			return "Request Header Fields Too Large";
		case 500:
			return "Internal Server Error";
		case 501:
			return "Not Implemented";
		case 503:
			return "Service Unavailable";
		default:
			return "Unknown";
	}
}

/*
 * Offset just past the "\r\n\r\n" that ends the headers, or -1.  Bounded by
 * len (the buffer may hold binary body bytes, so no strstr()).
 */
static int
find_header_end(const char *buf, int len)
{
	int			i;

	for (i = 0; i + 3 < len; i++)
	{
		if (buf[i] == '\r' && buf[i + 1] == '\n' &&
			buf[i + 2] == '\r' && buf[i + 3] == '\n')
			return i + 4;
	}
	return -1;
}

/*
 * Strict Content-Length parser: digits only (surrounding blanks allowed),
 * no overflow.  Returns false if malformed or larger than INT_MAX.
 */
static bool
parse_content_length(const char *val, int vlen, int *result)
{
	int64		v = 0;
	int			i = 0;
	bool		any = false;

	while (i < vlen && (val[i] == ' ' || val[i] == '\t'))
		i++;
	for (; i < vlen && val[i] >= '0' && val[i] <= '9'; i++)
	{
		v = v * 10 + (val[i] - '0');
		if (v > PG_INT32_MAX)
			return false;
		any = true;
	}
	while (i < vlen && (val[i] == ' ' || val[i] == '\t'))
		i++;
	if (!any || i != vlen)
		return false;
	*result = (int) v;
	return true;
}

/*
 * Scan (and optionally decode into out) a chunked body starting at p.
 * Returns the number of bytes consumed when the terminating chunk and
 * trailers are complete, 0 if more data is needed, -1 if malformed.
 * *out_len receives the decoded length.
 *
 * With resume_pos (and out == NULL), scanning starts at *resume_pos with
 * *resume_decoded body bytes before it, and both are advanced past every
 * complete chunk: a body that arrives in many small reads is then scanned
 * once in total, not once per read (which is quadratic in the number of
 * chunks and lets one client stall the worker).
 */
static int
chunked_scan(const char *p, int len, char *out, int *out_len,
			 int *resume_pos, int *resume_decoded)
{
	int			pos = 0;
	int			decoded = 0;

	Assert(resume_pos == NULL || out == NULL);
	if (resume_pos)
	{
		pos = *resume_pos;
		decoded = *resume_decoded;
	}

	for (;;)
	{
		int64		size = 0;
		int			line_start = pos;
		bool		any = false;
		bool		in_ext = false;

		/* chunk-size [; extensions] CRLF */
		while (pos < len && p[pos] != '\r')
		{
			char		c = p[pos];

			if (!in_ext)
			{
				int			d;

				if (c >= '0' && c <= '9')
					d = c - '0';
				else if (c >= 'a' && c <= 'f')
					d = c - 'a' + 10;
				else if (c >= 'A' && c <= 'F')
					d = c - 'A' + 10;
				else if (c == ';' || c == ' ' || c == '\t')
					d = -1, in_ext = true;
				else
					return -1;
				if (d >= 0)
				{
					size = size * 16 + d;
					any = true;
					if (size > PG_INT32_MAX / 2)
						return -1;
				}
			}
			pos++;
			if (pos - line_start > 1024)
				return -1;
		}
		if (pos + 1 >= len)
			return 0;
		if (!any || p[pos + 1] != '\n')
			return -1;
		pos += 2;

		if (size == 0)
		{
			/* trailers: header lines until an empty line */
			for (;;)
			{
				int			ls = pos;

				while (pos < len && p[pos] != '\r')
					pos++;
				if (pos + 1 >= len)
					return 0;
				if (p[pos + 1] != '\n')
					return -1;
				pos += 2;
				if (pos - ls == 2)
				{
					*out_len = decoded;
					return pos;
				}
			}
		}

		if ((int64) pos + size + 2 > len)
			return 0;
		if (p[pos + size] != '\r' || p[pos + size + 1] != '\n')
			return -1;
		if (out)
			memcpy(out + decoded, p + pos, size);
		decoded += (int) size;
		pos += (int) size + 2;
		if (resume_pos)
		{
			*resume_pos = pos;
			*resume_decoded = decoded;
		}
	}
}

/*
 * Header iteration shared by restapi_request_complete (framing, before the
 * body is in) and http_parse_request (full parse), so both always agree.
 *
 * *pos starts just after the request line; end points at the final CRLF of
 * the header block.  Returns false when there are no more header lines.
 * Lines without a colon are skipped (name_len = 0 is never returned).
 */
static bool
next_header(const char **pos, const char *end,
			const char **name, int *name_len, const char **val, int *vlen)
{
	while (*pos < end)
	{
		const char *p = *pos;
		const char *nl = memchr(p, '\r', end + 1 - p);
		const char *colon;
		const char *v;
		int			n;

		if (!nl || nl > end)
			return false;
		*pos = nl + 2;
		colon = memchr(p, ':', nl - p);
		if (!colon || colon == p)
			continue;
		v = colon + 1;
		while (v < nl && (*v == ' ' || *v == '\t'))
			v++;
		n = nl - v;
		while (n > 0 && (v[n - 1] == ' ' || v[n - 1] == '\t'))
			n--;
		*name = p;
		*name_len = colon - p;
		*val = v;
		*vlen = n;
		return true;
	}
	return false;
}

#define HDR_IS(name, name_len, lit) \
	((name_len) == (int) strlen(lit) && pg_strncasecmp((name), (lit), (name_len)) == 0)

typedef struct HttpFraming
{
	bool		have_length;
	int			content_length;
	bool		chunked;
	bool		expect_continue;
	bool		keep_alive;		/* the client lets the connection persist */
} HttpFraming;

/* Does a Connection header value (a comma-separated list) contain token? */
static bool
connection_has(const char *val, int vlen, const char *token)
{
	int			tlen = strlen(token);
	int			i = 0;

	while (i < vlen)
	{
		int			start,
					end;

		while (i < vlen && (val[i] == ' ' || val[i] == '\t' || val[i] == ','))
			i++;
		start = i;
		while (i < vlen && val[i] != ',')
			i++;
		end = i;
		while (end > start && (val[end - 1] == ' ' || val[end - 1] == '\t'))
			end--;
		if (end - start == tlen && pg_strncasecmp(val + start, token, tlen) == 0)
			return true;
	}
	return false;
}

/*
 * Is the header block (raw .. raw+hlen, ending in the blank line) well
 * formed?  Every line ends in CRLF (no bare CR or LF, no NUL), and every
 * header line is "name: value" with a name of token characters (no
 * whitespace before the colon, no obsolete line folding).  Such requests
 * are refused (RFC 9112 5.1, 5.2) rather than read leniently, so that a
 * proxy in front cannot frame a request differently than this server does.
 */
static bool
headers_well_formed(const char *raw, int hlen)
{
	const char *line;
	const char *end = raw + hlen - 2;	/* the blank line's CRLF */

	for (int i = 0; i < hlen; i++)
	{
		if (raw[i] == '\0' ||
			(raw[i] == '\r' && (i + 1 >= hlen || raw[i + 1] != '\n')) ||
			(raw[i] == '\n' && (i == 0 || raw[i - 1] != '\r')))
			return false;
	}
	line = memchr(raw, '\r', hlen);
	if (line == NULL)
		return false;
	line += 2;
	while (line < end)
	{
		const char *nl = memchr(line, '\r', end + 1 - line);
		const char *p = line;

		if (nl == NULL)
			return false;
		while (p < nl && (isalnum((unsigned char) *p) || strchr("!#$%&'*+-.^_`|~", *p) != NULL))
			p++;
		if (p == line || p >= nl || *p != ':')
			return false;
		line = nl + 2;
	}
	return true;
}

/*
 * Parse the framing headers of a header block (raw .. raw+hlen).
 * Returns 0, or the HTTP status of the error: 400 for a bad or ambiguous
 * Content-Length, 501 for any Transfer-Encoding other than exactly
 * "chunked" (no other transfer codings are implemented).
 */
static int
http_parse_framing(const char *raw, int hlen, HttpFraming *f)
{
	bool		close = false;
	const char *pos = memchr(raw, '\r', hlen);
	const char *end = raw + hlen - 2;
	const char *name;
	const char *val;
	int			name_len;
	int			vlen;

	memset(f, 0, sizeof(*f));
	if (!pos || !headers_well_formed(raw, hlen))
		return 400;
	/* HTTP/1.1 connections persist by default, HTTP/1.0 ones only on request */
	f->keep_alive = (pos - raw >= 8 && strncmp(pos - 8, "HTTP/1.1", 8) == 0);
	pos += 2;
	while (next_header(&pos, end, &name, &name_len, &val, &vlen))
	{
		if (HDR_IS(name, name_len, "Connection"))
		{
			if (connection_has(val, vlen, "close"))
				close = true;
			else if (connection_has(val, vlen, "keep-alive"))
				f->keep_alive = true;
			continue;
		}
		if (HDR_IS(name, name_len, "Content-Length"))
		{
			int			len;

			if (!parse_content_length(val, vlen, &len) ||
				(f->have_length && len != f->content_length))
				return 400;
			f->content_length = len;
			f->have_length = true;
		}
		else if (HDR_IS(name, name_len, "Transfer-Encoding"))
		{
			if (vlen != 7 || pg_strncasecmp(val, "chunked", 7) != 0 || f->chunked)
				return 501;
			f->chunked = true;
		}
		else if (HDR_IS(name, name_len, "Expect") &&
				 vlen == 12 && pg_strncasecmp(val, "100-continue", 12) == 0)
			f->expect_continue = true;
	}
	if (close)
		f->keep_alive = false;
	if (f->chunked && f->have_length)
		return 400;				/* ambiguous framing (RFC 9112 6.3) */
	return 0;
}

/* Copy a header value into a fixed buffer (truncating). */
static void
copy_header_value(char *dst, int dstlen, const char *val, int vlen)
{
	if (vlen >= dstlen)
		vlen = dstlen - 1;
	memcpy(dst, val, vlen);
	dst[vlen] = '\0';
}

/* ----------------------------------------------------------------
 * http_parse_request
 *
 * Parse a complete raw HTTP/1.1 request buffer into a RestApiRequest
 * struct: method, path, the headers we use, and the body (de-chunked if
 * needed).
 *
 * Returns true if a complete, well-formed request was parsed, false if
 * it is incomplete or malformed.
 * ---------------------------------------------------------------- */
bool
http_parse_request(const char *raw, int raw_len, RestApiRequest *req)
{
	int			header_len;
	const char *headers_end;
	const char *line_end;
	const char *body_start;
	const char *p;
	int			method_len;
	int			path_len;
	const char *path_start;
	const char *path_end;
	bool		have_length = false;

	Assert(req != NULL);
	memset(req, 0, sizeof(RestApiRequest));

	header_len = find_header_end(raw, raw_len);
	if (header_len < 0)
		return false;			/* incomplete headers */

	headers_end = raw + header_len - 2;		/* points at the final CRLF */
	body_start = raw + header_len;

	/* Request line: "METHOD /path HTTP/1.x\r\n" */
	line_end = memchr(raw, '\r', header_len);
	if (!line_end)
		return false;

	p = raw;
	while (p < line_end && *p != ' ')
		p++;
	method_len = p - raw;
	if (method_len <= 0 || method_len >= (int) sizeof(req->method))
		return false;
	memcpy(req->method, raw, method_len);
	req->method[method_len] = '\0';

	if (p >= line_end || *p != ' ')
		return false;
	p++;

	/* Path (up to the next space; stop at '?' for query strings) */
	path_start = p;
	while (p < line_end && *p != ' ' && *p != '?')
		p++;
	path_end = p;
	path_len = path_end - path_start;
	if (path_len <= 0)
		return false;
	if (path_len >= (int) sizeof(req->path))
	{
		/* object names make storage paths long: they use req->target */
		if (strncmp(path_start, RESTAPI_STORAGE_PREFIX, strlen(RESTAPI_STORAGE_PREFIX)) != 0)
			return false;
		path_len = sizeof(req->path) - 1;
	}
	memcpy(req->path, path_start, path_len);
	req->path[path_len] = '\0';

	/* full request target and query string */
	while (p < line_end && *p != ' ')
		p++;
	req->target = pnstrdup(path_start, p - path_start);
	{
		char	   *q = strchr(req->target, '?');

		req->query = q ? pstrdup(q + 1) : NULL;
	}
	req->headers = pnstrdup(line_end + 2, headers_end - (line_end + 2));
	req->headers_len = headers_end - (line_end + 2);
	req->hdr_start = line_end + 2;
	req->hdr_end = headers_end;

	/* Framing (same rules as restapi_request_complete) */
	{
		HttpFraming f;

		if (http_parse_framing(raw, header_len, &f) != 0)
			return false;
		req->chunked = f.chunked;
		req->content_length = f.content_length;
		have_length = f.have_length;
	}

	/* The headers we use */
	{
		const char *pos = line_end + 2;
		const char *name;
		const char *val;
		int			name_len;
		int			vlen;

		while (next_header(&pos, headers_end, &name, &name_len, &val, &vlen))
		{
			if (HDR_IS(name, name_len, "X-PG-Role"))
				copy_header_value(req->role, NAMEDATALEN, val, vlen);
			else if (HDR_IS(name, name_len, "Content-Type"))
				copy_header_value(req->content_type, sizeof(req->content_type), val, vlen);
			else if (HDR_IS(name, name_len, "Content-Encoding"))
				copy_header_value(req->content_encoding, sizeof(req->content_encoding), val, vlen);
			else if (HDR_IS(name, name_len, "Authorization"))
				copy_header_value(req->authorization, sizeof(req->authorization), val, vlen);
			else if (HDR_IS(name, name_len, "apikey"))
				copy_header_value(req->apikey, sizeof(req->apikey), val, vlen);
		}
	}

	if (req->chunked)
	{
		int			decoded_len = 0;
		int			body_avail = raw_len - header_len;

		if (chunked_scan(body_start, body_avail, NULL, &decoded_len, NULL, NULL) <= 0)
			return false;
		req->body = palloc(decoded_len + 1);
		(void) chunked_scan(body_start, body_avail, req->body, &decoded_len, NULL, NULL);
		req->body[decoded_len] = '\0';
		req->body_len = decoded_len;
		req->content_length = decoded_len;
	}
	else if (have_length && req->content_length > 0)
	{
		if (raw_len - header_len < req->content_length)
			return false;		/* body not fully received */

		req->body = palloc(req->content_length + 1);
		memcpy(req->body, body_start, req->content_length);
		req->body[req->content_length] = '\0';
		req->body_len = req->content_length;
	}
	else
	{
		req->body = NULL;
		req->body_len = 0;
	}

	return true;
}

/*
 * http_header_value
 *		Value of the first request header with this name (case-insensitive),
 *		palloc'd, or NULL if absent.
 */
char *
http_header_value(RestApiRequest *req, const char *name)
{
	const char *pos;
	const char *end;
	const char *hname;
	const char *val;
	int			name_len;
	int			vlen;

	if (req->headers == NULL)
		return NULL;
	pos = req->headers;
	end = req->headers + req->headers_len;
	while (pos < end)
	{
		const char *nl = memchr(pos, '\r', end - pos);
		const char *line_end = nl ? nl : end;
		const char *colon = memchr(pos, ':', line_end - pos);

		if (colon && colon > pos)
		{
			hname = pos;
			name_len = colon - pos;
			val = colon + 1;
			while (val < line_end && (*val == ' ' || *val == '\t'))
				val++;
			vlen = line_end - val;
			while (vlen > 0 && (val[vlen - 1] == ' ' || val[vlen - 1] == '\t'))
				vlen--;
			if (HDR_IS(hname, name_len, name))
				return pnstrdup(val, vlen);
		}
		pos = nl ? nl + 2 : end;
	}
	return NULL;
}

/*
 * restapi_req_header
 *		Value of request header "name" (case-insensitive), palloc'd; repeated
 *		headers are joined with ", ".  NULL if absent.  Only valid while the
 *		connection's read buffer is (during request processing).
 */
char *
restapi_req_header(RestApiRequest *req, const char *name)
{
	const char *pos = req->hdr_start;
	const char *hname;
	const char *val;
	int			name_len;
	int			vlen;
	StringInfoData buf;
	bool		found = false;

	if (pos == NULL || req->hdr_end == NULL)
		return NULL;
	initStringInfo(&buf);
	while (next_header(&pos, req->hdr_end, &hname, &name_len, &val, &vlen))
	{
		if (!HDR_IS(hname, name_len, name))
			continue;
		if (found)
			appendStringInfoString(&buf, ", ");
		appendBinaryStringInfo(&buf, val, vlen);
		found = true;
	}
	if (!found)
	{
		pfree(buf.data);
		return NULL;
	}
	return buf.data;
}

/* ----------------------------------------------------------------
 * http_format_response
 *
 * Build a complete HTTP/1.1 response string from a RestApiResponse.
 * The result is palloc'd; its length is stored in *out_len.
 * ---------------------------------------------------------------- */
char *
http_format_response(RestApiResponse *resp, int keepalive_secs, int *out_len)
{
	StringInfoData buf;
	const char *reason;
	int			body_len;
	int			content_length;
	char		conn_hdr[64];

	Assert(resp != NULL);
	Assert(out_len != NULL);

	if (keepalive_secs > 0)
		snprintf(conn_hdr, sizeof(conn_hdr),
				 "Connection: keep-alive\r\nKeep-Alive: timeout=%d\r\n", keepalive_secs);
	else
		strlcpy(conn_hdr, "Connection: close\r\n", sizeof(conn_hdr));

	reason = http_status_reason(resp->status_code);
	body_len = (resp->body != NULL) ? resp->body_len : 0;

	/*
	 * A response to HEAD may leave out the body but give its length:
	 * body == NULL with body_len > 0.
	 */
	content_length = (resp->body == NULL && resp->body_len > 0) ? resp->body_len : body_len;

	initStringInfo(&buf);
	/* one allocation for large bodies (the result can be big downloads) */
	enlargeStringInfo(&buf, body_len + 2048 +
					  (resp->extra_headers ? strlen(resp->extra_headers) : 0));
	appendStringInfo(&buf,
					 "HTTP/1.1 %d %s\r\n"
					 "Content-Type: %s\r\n"
					 "Content-Length: %d\r\n"
					 "%s"
					 "Access-Control-Allow-Origin: *\r\n"
					 "Access-Control-Allow-Methods: GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS\r\n"
					 "Access-Control-Allow-Headers: Content-Type, Content-Encoding, Authorization, X-PG-Role, apikey, Prefer, Range, x-client-info, Accept-Profile, Content-Profile, Range-Unit, x-supabase-api-version\r\n",
					 resp->status_code, reason,
					 resp->content_type ? resp->content_type : "application/json",
					 content_length,
					 conn_hdr);
	if (resp->status_code == 401)
		appendStringInfoString(&buf, "WWW-Authenticate: Bearer\r\n");
	/* request headers of the Storage API (JavaScript storage client, tus) */
	appendStringInfoString(&buf, "Access-Control-Allow-Headers: x-upsert, cache-control, x-metadata, "
						   "tus-resumable, upload-length, upload-offset, upload-metadata, upload-defer-length, upload-concat\r\n"
						   "Access-Control-Allow-Methods: HEAD, PATCH\r\n");
	if (resp->extra_headers)
		appendStringInfoString(&buf, resp->extra_headers);
	if (resp->headers)
		appendStringInfoString(&buf, resp->headers);
	appendStringInfoString(&buf, "\r\n");

	if (body_len > 0)
		appendBinaryStringInfo(&buf, resp->body, body_len);

	*out_len = buf.len;
	return buf.data;
}

#ifndef RESTAPI_HTTP1_FUZZ		/* fuzz/http1_fuzz.c: parsers and framing only */

/* ----------------------------------------------------------------
 * Connection management helpers
 * ---------------------------------------------------------------- */

static void
restapi_conn_init(RestApiConn *conn, pgsocket fd)
{
	conn->fd = fd;
	conn->state = RESTAPI_CONN_READING;
	conn->read_buf = palloc(RESTAPI_READ_BUF_SIZE);
	conn->read_len = 0;
	conn->read_cap = RESTAPI_READ_BUF_SIZE;
	conn->write_buf = NULL;
	conn->write_len = 0;
	conn->write_pos = 0;
	conn->header_len = 0;
	conn->content_length = 0;
	conn->chunked = false;
	conn->error_status = 0;
	conn->body_limit = RESTAPI_MAX_BODY_BYTES();
	conn->h2 = NULL;
	conn->ws = NULL;
	conn->tls = NULL;
	conn->request_len = 0;
	conn->keep_alive = false;
	conn->requests = 0;
	conn->idle_since = GetCurrentTimestamp();
	conn->request_start = conn->progress_at = conn->idle_since;
	conn->scan_pos = conn->chunk_pos = conn->chunk_decoded = 0;
}

/*
 * Get a persistent connection ready for its next request once a response
 * has been sent.  Bytes of pipelined requests stay in the read buffer; a
 * complete one is processed right away.
 */
static void
restapi_conn_next_request(RestApiConn *conn)
{
	if (conn->write_buf)
	{
		pfree(conn->write_buf);
		conn->write_buf = NULL;
	}
	conn->write_len = conn->write_pos = 0;
	conn->header_len = 0;
	conn->content_length = 0;
	conn->chunked = false;
	conn->error_status = 0;
	conn->request_len = 0;
	conn->keep_alive = false;
	conn->body_limit = RESTAPI_MAX_BODY_BYTES();
	conn->idle_since = GetCurrentTimestamp();
	/* pipelined bytes already received start the next request */
	conn->request_start = conn->progress_at = conn->idle_since;
	conn->scan_pos = conn->chunk_pos = conn->chunk_decoded = 0;
	conn->state = RESTAPI_CONN_READING;
	if (conn->read_len > 0 && restapi_request_complete(conn))
		restapi_process_conn(conn);
}

/*
 * Has an HTTP/1.1 connection in the middle of a request or response run out
 * of pg_restapi.request_timeout?  The headers must arrive within the timeout
 * of the request's first byte; a body being received, or a response being
 * sent, must make some progress within it.  Otherwise lowers *timeout (ms)
 * to the deadline.  Without this a client that sends a request very slowly,
 * or never reads its response, holds its slot (and its buffers, which can
 * be as large as a body or download) for ever.
 */
static bool
restapi_conn_stalled(RestApiConn *conn, TimestampTz now, long *timeout)
{
	TimestampTz since;
	TimestampTz deadline;
	long		ms;

	if (conn->fd == PGINVALID_SOCKET || conn->h2 != NULL || conn->ws != NULL)
		return false;
	if (conn->state == RESTAPI_CONN_READING && conn->read_len > 0)
		since = conn->header_len == 0 ? conn->request_start : conn->progress_at;
	else if (conn->state == RESTAPI_CONN_WRITING)
		since = conn->progress_at;
	else
		return false;
	deadline = TimestampTzPlusSeconds(since, restapi_request_timeout);
	if (now >= deadline)
		return true;
	ms = TimestampDifferenceMilliseconds(now, deadline);
	if (*timeout < 0 || ms + 1 < *timeout)
		*timeout = ms + 1;
	return false;
}

/* Waiting for a request with nothing of it received (may be closed when idle)? */
static bool
restapi_conn_idle(RestApiConn *conn)
{
	return conn->fd != PGINVALID_SOCKET && conn->h2 == NULL && conn->ws == NULL &&
		conn->state == RESTAPI_CONN_READING && conn->read_len == 0;
}

static void
restapi_conn_close(RestApiConn *conn)
{
	bool		drain = conn->error_status != 0;

	/* HTTP/2: the peer may still be sending when we close (GOAWAY) */
	if (conn->h2)
	{
		restapi_h2_free(conn);
		drain = true;
	}
	/* WebSocket (Realtime): leave its channels; unread frames may follow */
	if (conn->ws)
	{
		restapi_ws_free(conn);
		drain = true;
	}
	/* TLS: close_notify, then the socket is closed like a cleartext one */
	if (conn->tls)
		restapi_tls_close(conn);
	if (conn->fd != PGINVALID_SOCKET)
	{
		/*
		 * After an early error the client may still be sending; drain what
		 * has already arrived so close() does not reset the connection
		 * before the response is read.
		 */
		if (drain)
		{
			char		sink[8192];
			int			rounds = 0;

			shutdown(conn->fd, SHUT_WR);
			while (rounds++ < 1024 && recv(conn->fd, sink, sizeof(sink), 0) > 0)
				;
		}
		closesocket(conn->fd);
		conn->fd = PGINVALID_SOCKET;
	}
	conn->state = RESTAPI_CONN_DONE;
	if (conn->read_buf)
	{
		pfree(conn->read_buf);
		conn->read_buf = NULL;
	}
	if (conn->write_buf)
	{
		pfree(conn->write_buf);
		conn->write_buf = NULL;
	}
}

/*
 * Read data from a connection.  Returns true if we should continue,
 * false if the connection was closed or an error occurred.
 */
static bool
restapi_conn_read(RestApiConn *conn)
{
	ssize_t		n;

	/* Grow buffer if needed (always keep room for a terminating NUL) */
	if (conn->read_len >= conn->read_cap - 1)
	{
		int64		newcap = (int64) conn->read_cap * 2;
		int64		limit = (int64) RESTAPI_MAX_HEADER_SIZE + conn->body_limit +
			RESTAPI_CHUNK_OVERHEAD + 2;

		/* with a known Content-Length allocate exactly what is needed */
		if (conn->header_len > 0 && !conn->chunked)
			newcap = Max(newcap, (int64) conn->header_len + conn->content_length + 1);
		if (newcap > limit)
			newcap = limit;
		if (newcap <= conn->read_cap)
			return false;		/* request too large (checked earlier) */
		conn->read_buf = repalloc(conn->read_buf, newcap);
		conn->read_cap = (int) newcap;
	}

	n = restapi_conn_recv(conn, conn->read_buf + conn->read_len,
						  conn->read_cap - conn->read_len - 1);

	if (n > 0)
	{
		TimestampTz now = GetCurrentTimestamp();

		/* the first bytes of a request start its header deadline */
		if (conn->read_len == 0)
			conn->request_start = now;
		conn->progress_at = now;
		conn->read_len += n;
		conn->read_buf[conn->read_len] = '\0';
		return true;
	}
	else if (n == 0)
	{
		/* Connection closed by client */
		return false;
	}
	else
	{
		if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
			return true;	/* try again later */
		return false;		/* real error */
	}
}

/*
 * Write pending data to a connection.  Returns true if we should
 * continue (more data to write or EAGAIN), false if done or error.
 */
static bool
restapi_conn_write(RestApiConn *conn)
{
	ssize_t		n;
	int			remaining;

	remaining = conn->write_len - conn->write_pos;
	if (remaining <= 0)
	{
		conn->state = RESTAPI_CONN_DONE;
		return false;
	}

	n = restapi_conn_send(conn, conn->write_buf + conn->write_pos, remaining);

	if (n > 0)
	{
		conn->progress_at = GetCurrentTimestamp();
		conn->write_pos += n;
		if (conn->write_pos >= conn->write_len)
		{
			conn->state = RESTAPI_CONN_DONE;
			return false;	/* all written */
		}
		return true;		/* more to write */
	}
	else if (n == 0)
	{
		return true;		/* try again */
	}
	else
	{
		if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
			return true;
		conn->state = RESTAPI_CONN_DONE;
		return false;		/* real error */
	}
}

#endif							/* !RESTAPI_HTTP1_FUZZ */

/* Does the request line target a path starting with prefix? */
static bool
request_targets_prefix(const char *buf, int len, const char *prefix)
{
	const char *sp = memchr(buf, ' ', Min(len, 16));
	int			plen = strlen(prefix);

	if (!sp)
		return false;
	sp++;
	return (buf + len - sp) >= plen && strncmp(sp, prefix, plen) == 0;
}

/*
 * Check if we have received a complete HTTP request.  Once the headers are
 * in, parse the framing headers once (Content-Length / chunked / Expect),
 * enforce the size limits and answer "Expect: 100-continue".  An early
 * error (conn->error_status) counts as complete: the error is sent back
 * without reading the rest of the body.
 */
static bool
restapi_request_complete(RestApiConn *conn)
{
	int			max_body;

	if (conn->read_len <= 0)
		return false;

	max_body = conn->body_limit;
	if (conn->header_len == 0)
	{
		/* search only what was not searched before (minus a partial CRLFCRLF) */
		int			from = Max(conn->scan_pos - 3, 0);
		int			hlen = find_header_end(conn->read_buf + from, conn->read_len - from);
		HttpFraming f;
		bool		expect_continue;

		if (hlen >= 0)
			hlen += from;
		if (hlen < 0)
		{
			conn->scan_pos = conn->read_len;
			if (conn->read_len > RESTAPI_MAX_HEADER_SIZE)
			{
				conn->error_status = 431;
				return true;
			}
			return false;
		}
		if (hlen > RESTAPI_MAX_HEADER_SIZE)
		{
			conn->error_status = 431;
			return true;
		}
		conn->header_len = hlen;
		/* uploads to the Storage API have their own, usually larger, limit */
		if (request_targets_prefix(conn->read_buf, hlen, RESTAPI_STORAGE_PREFIX))
			conn->body_limit = Max(RESTAPI_MAX_BODY_BYTES(), restapi_storage_body_limit());
		max_body = conn->body_limit;
		conn->error_status = http_parse_framing(conn->read_buf, hlen, &f);
		if (conn->error_status != 0)
			return true;
		conn->chunked = f.chunked;
		conn->content_length = f.content_length;
		conn->keep_alive = f.keep_alive;
		expect_continue = f.expect_continue;

		if (!conn->chunked && conn->content_length > max_body)
		{
			conn->error_status = 413;
			return true;
		}

		if (expect_continue && conn->read_len < hlen + 1)
		{
			static const char cont[] = "HTTP/1.1 100 Continue\r\n\r\n";

			/*
			 * Tiny write on an idle socket; if it fails the client just
			 * falls back to its own expect timeout.
			 */
			restapi_conn_send_small(conn, cont, sizeof(cont) - 1);
		}
	}

	if (conn->chunked)
	{
		int			decoded = 0;
		int			r;

		/*
		 * Raw (still chunk-framed) bytes beyond the body limit plus framing
		 * allowance: reject before the read buffer hits its cap, so the
		 * client gets a 413 instead of a dropped connection.
		 */
		if (conn->read_len - conn->header_len > max_body + RESTAPI_CHUNK_OVERHEAD)
		{
			conn->error_status = 413;
			return true;
		}
		r = chunked_scan(conn->read_buf + conn->header_len,
						 conn->read_len - conn->header_len, NULL, &decoded,
						 &conn->chunk_pos, &conn->chunk_decoded);
		if (r < 0)
		{
			conn->error_status = 400;
			return true;
		}
		if (r > 0 && decoded > max_body)
		{
			conn->error_status = 413;
			return true;
		}
		if (r > 0)
			conn->request_len = conn->header_len + r;
		return r > 0;
	}

	if (conn->read_len < conn->header_len + conn->content_length)
		return false;
	conn->request_len = conn->header_len + conn->content_length;
	return true;
}

#ifndef RESTAPI_HTTP1_FUZZ

/*
 * Copy a response into cxt (the handler allocates it in SPI memory, which
 * goes away at SPI_finish()).
 */
static RestApiResponse *
copy_response(const RestApiResponse *src, MemoryContext cxt)
{
	RestApiResponse *dst = MemoryContextAllocZero(cxt, sizeof(RestApiResponse));

	dst->status_code = src->status_code;
	dst->content_type = src->content_type;	/* static string */
	if (src->headers)
		dst->headers = MemoryContextStrdup(cxt, src->headers);
	if (src->body && src->body_len > 0)
	{
		dst->body = MemoryContextAlloc(cxt, src->body_len + 1);
		memcpy(dst->body, src->body, src->body_len);
		dst->body[src->body_len] = '\0';
		dst->body_len = src->body_len;
	}
	return dst;
}


/* Run the table REST handler in its own transaction. */
static RestApiResponse *
restapi_run_table_request(RestApiRequest *req, MemoryContext work_cxt)
{
	RestApiResponse *volatile resp = NULL;

	/*
	 * The worker connects as a superuser, so every request switches to an
	 * unprivileged role chosen by restapi_authenticate() (API key, or
	 * X-PG-Role among pg_restapi.allowed_roles, or pg_restapi.default_role).
	 */
	PG_TRY();
	{
		RestApiResponse *r;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, "pg_restapi: handling request");

		r = restapi_authenticate(req, "table API");
		if (r == NULL)
			r = restapi_handle_request(req);
		resp = copy_response(r, work_cxt);

		PopActiveSnapshot();
		SPI_finish();
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(work_cxt);
		EmitErrorReport();
		FlushErrorState();
		AbortCurrentTransaction();
		resp = NULL;
	}
	PG_END_TRY();

	MemoryContextSwitchTo(work_cxt);
	pgstat_report_activity(STATE_IDLE, NULL);

	if (resp == NULL)
		return restapi_error_response(500, "internal server error");
	return resp;
}

/* Does the request line name the OTLP endpoint? (for early error bodies) */
static bool
request_targets_otlp(const char *buf, int len)
{
	const char *sp = memchr(buf, ' ', Min(len, 16));
	int			plen = strlen(RESTAPI_OTLP_TRACES_PATH);

	if (!sp)
		return false;
	sp++;
	return (buf + len - sp) >= plen &&
		strncmp(sp, RESTAPI_OTLP_TRACES_PATH, plen) == 0 &&
		(buf + len - sp == plen || sp[plen] == ' ' || sp[plen] == '?');
}

/* http_parse_request on the connection's buffer, noting the transport */
static bool
conn_parse_request(RestApiConn *conn, RestApiRequest *req)
{
	if (!http_parse_request(conn->read_buf,
							conn->request_len > 0 ? conn->request_len : conn->read_len, req))
		return false;
	req->tls = (conn->tls != NULL);
	return true;
}

/*
 * Process a complete request on a connection: parse it, dispatch it,
 * format the response.
 */
static void
restapi_process_conn(RestApiConn *conn)
{
	MemoryContext work_cxt;
	MemoryContext old_cxt;
	RestApiRequest req;
	RestApiResponse *resp = NULL;
	bool		head = false;

	conn->state = RESTAPI_CONN_PROCESSING;

	work_cxt = AllocSetContextCreate(TopMemoryContext,
									 "restapi request",
									 ALLOCSET_DEFAULT_SIZES);
	restapi_current_work_cxt = work_cxt;
	old_cxt = MemoryContextSwitchTo(work_cxt);

	if (conn->error_status != 0)
	{
		const char *msg;

		switch (conn->error_status)
		{
			case 413:
				msg = psprintf("request body exceeds pg_restapi.max_body_size (%d kB)",
							   restapi_max_body_size);
				break;
			case 431:
				msg = "request headers too large";
				break;
			case 501:
				msg = "unsupported Transfer-Encoding";
				break;
			default:
				msg = "malformed HTTP request";
				break;
		}
		/* answer in the error format of the endpoint being called */
		if (request_targets_otlp(conn->read_buf, conn->header_len > 0 ?
								 conn->header_len : conn->read_len))
		{
			int			grpc;

			switch (conn->error_status)
			{
				case 413:
					grpc = 8;	/* RESOURCE_EXHAUSTED */
					break;
				case 501:
					grpc = 12;	/* UNIMPLEMENTED */
					break;
				default:
					grpc = 3;	/* INVALID_ARGUMENT */
					break;
			}
			resp = restapi_otlp_error(conn->error_status, grpc, msg);
		}
		else if (request_targets_prefix(conn->read_buf, conn->header_len > 0 ?
										conn->header_len : conn->read_len,
										RESTAPI_STORAGE_PREFIX))
			resp = restapi_storage_error(conn->error_status,
										 conn->error_status == 413 ? "EntityTooLarge" : "InvalidRequest",
										 conn->error_status == 413 ?
										 "The object exceeded the maximum allowed size" : msg);
		else
			resp = restapi_error_response(conn->error_status, msg);
	}
	else if (!conn_parse_request(conn, &req))
	{
		conn->error_status = 400;
		resp = restapi_error_response(400, "malformed HTTP request");
	}
	else if (strcmp(req.method, "OPTIONS") == 0)
	{
		/* CORS preflight */
		resp = palloc0(sizeof(RestApiResponse));
		resp->status_code = 204;
	}
	else if (restapi_ws_is_upgrade_path(req.path) &&
			 (resp = restapi_ws_upgrade(conn, &req)) == NULL)
	{
		/* now a WebSocket connection (restapi_ws.c), 101 queued */
		MemoryContextSwitchTo(old_cxt);
		MemoryContextDelete(work_cxt);
		restapi_current_work_cxt = NULL;
		return;
	}
	else if (resp != NULL)
		;						/* WebSocket handshake refused */
	else if (strcmp(req.path, RESTAPI_OTLP_TRACES_PATH) == 0)
		resp = restapi_handle_otlp(&req, work_cxt);
	else if (strncmp(req.path, "/functions/v1/", 14) == 0)
		resp = restapi_handle_functions(&req, work_cxt);
	else if (strcmp(req.path, RESTAPI_REST_PATH) == 0 ||
			 strncmp(req.path, RESTAPI_REST_PATH "/", strlen(RESTAPI_REST_PATH) + 1) == 0)
		resp = restapi_handle_rest(&req, work_cxt);
	else if (strcmp(req.path, RESTAPI_RPC_PATH) == 0 ||
			 strncmp(req.path, RESTAPI_RPC_PATH "/", strlen(RESTAPI_RPC_PATH) + 1) == 0)
		resp = restapi_handle_rpc(&req, work_cxt);
	else if (strncmp(req.path, RESTAPI_STORAGE_PREFIX, strlen(RESTAPI_STORAGE_PREFIX)) == 0)
		resp = restapi_handle_storage(&req, work_cxt);
	else if (strncmp(req.path, "/auth/v1", 8) == 0)
		resp = restapi_handle_auth(&req, conn, work_cxt);
	else
		resp = restapi_run_table_request(&req, work_cxt);
	/* a HEAD response carries the headers of the GET response only */
	if (conn->error_status == 0 && strcmp(req.method, "HEAD") == 0)
		head = true;

	/*
	 * Format the HTTP response and queue it for writing.  It is built in
	 * TopMemoryContext so it survives deletion of the work context without
	 * another copy of a possibly large body.
	 */
	MemoryContextSwitchTo(TopMemoryContext);

	/*
	 * Keep the connection for another request?  Not after an error that
	 * left the request unread, nor past pg_restapi.keepalive_requests.
	 */
	if (conn->error_status != 0 || restapi_keepalive_timeout <= 0 ||
		conn->requests + 1 >= restapi_keepalive_requests ||
		conn->request_len <= 0 || conn->request_len > conn->read_len)
		conn->keep_alive = false;
	{
		char	   *formatted;
		int			formatted_len;

		formatted = http_format_response(resp, conn->keep_alive ? restapi_keepalive_timeout : 0,
										 &formatted_len);
		if (head && resp->body && resp->body_len > 0)
			formatted_len -= resp->body_len;

		conn->write_buf = formatted;
		conn->write_len = formatted_len;
		conn->write_pos = 0;
		conn->progress_at = GetCurrentTimestamp();
	}

	conn->state = RESTAPI_CONN_WRITING;

	/*
	 * The request is no longer needed: release a possibly large buffer,
	 * keeping the bytes of pipelined requests that followed it.
	 */
	if (conn->keep_alive)
	{
		int			left = conn->read_len - conn->request_len;
		int			cap = Max(RESTAPI_READ_BUF_SIZE, left + 1);
		char	   *buf = MemoryContextAlloc(TopMemoryContext, cap);

		memcpy(buf, conn->read_buf + conn->request_len, left);
		buf[left] = '\0';
		pfree(conn->read_buf);
		conn->read_buf = buf;
		conn->read_len = left;
		conn->read_cap = cap;
	}
	else if (conn->read_buf)
	{
		pfree(conn->read_buf);
		conn->read_buf = NULL;
		conn->read_len = conn->read_cap = 0;
	}

	MemoryContextSwitchTo(old_cxt);
	MemoryContextDelete(work_cxt);
	restapi_current_work_cxt = NULL;
}

/*
 * Create a non-blocking listening socket on pg_restapi.listen_address:port.
 * Errors are FATAL if required, otherwise a WARNING and PGINVALID_SOCKET.
 */
static pgsocket
restapi_listen_socket(int port, bool required)
{
	pgsocket	fd;
	struct sockaddr_in addr;
	int			opt_val = 1;
	int			elevel = required ? FATAL : WARNING;

	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd == PGINVALID_SOCKET)
	{
		ereport(elevel,
				(errmsg("pg_restapi: could not create socket: %m")));
		return PGINVALID_SOCKET;
	}

#ifndef WIN32

	/*
	 * SO_REUSEADDR lets a restarted worker rebind while old connections are
	 * in TIME_WAIT.  On Windows it would let another process steal the port
	 * (the postmaster skips it there too).
	 */
	if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR,
				   (char *) &opt_val, sizeof(opt_val)) < 0)
	{
		ereport(elevel,
				(errmsg("pg_restapi: setsockopt SO_REUSEADDR failed: %m")));
		closesocket(fd);
		return PGINVALID_SOCKET;
	}
#else
	(void) opt_val;
#endif

	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons((uint16) port);
	if (restapi_listen_address == NULL || restapi_listen_address[0] == '\0' ||
		strcmp(restapi_listen_address, "*") == 0)
		addr.sin_addr.s_addr = htonl(INADDR_ANY);
	else if (strcmp(restapi_listen_address, "localhost") == 0)
		addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	else if (inet_pton(AF_INET, restapi_listen_address, &addr.sin_addr) != 1)
		ereport(FATAL,
				(errmsg("pg_restapi: invalid pg_restapi.listen_address \"%s\"",
						restapi_listen_address),
				 errhint("Use an IPv4 address, \"localhost\" or \"*\".")));

	if (bind(fd, (struct sockaddr *) &addr, sizeof(addr)) < 0)
	{
		ereport(elevel,
				(errmsg("pg_restapi: could not bind to %s:%d: %m",
						restapi_listen_address ? restapi_listen_address : "*",
						port)));
		closesocket(fd);
		return PGINVALID_SOCKET;
	}

	if (listen(fd, RESTAPI_LISTEN_BACKLOG) < 0)
	{
		ereport(elevel,
				(errmsg("pg_restapi: listen() failed: %m")));
		closesocket(fd);
		return PGINVALID_SOCKET;
	}

	if (!pg_set_noblock(fd))
	{
		ereport(elevel,
				(errmsg("pg_restapi: could not set non-blocking: %m")));
		closesocket(fd);
		return PGINVALID_SOCKET;
	}
	return fd;
}

/*
 * Accept pending connections from listen_fd into free slots (up to 64 per
 * round, so a burst of clients is not taken one wait at a time).
 */
static void
restapi_accept(pgsocket listen_fd, RestApiConn *conns, int nconns, bool http2)
{
	for (int round = 0; round < 64; round++)
	{
		struct sockaddr_in client_addr;
		socklen_t	client_len = sizeof(client_addr);
		pgsocket	client_fd;
		int			slot;
		int			i;

		client_fd = accept(listen_fd, (struct sockaddr *) &client_addr,
						   &client_len);

		if (client_fd == PGINVALID_SOCKET)
		{
			if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
				elog(WARNING, "pg_restapi: accept() error: %m");
			return;
		}

		/* Find a free connection slot */
		slot = -1;
		for (i = 0; i < nconns; i++)
		{
			if (conns[i].fd == PGINVALID_SOCKET)
			{
				slot = i;
				break;
			}
		}

		/* all taken: close the connection idle the longest */
		if (slot < 0)
		{
			for (i = 0; i < nconns; i++)
			{
				if (restapi_conn_idle(&conns[i]) &&
					(slot < 0 || conns[i].idle_since < conns[slot].idle_since))
					slot = i;
			}
			if (slot >= 0)
				restapi_conn_close(&conns[slot]);
		}

		if (slot < 0)
		{
			elog(WARNING, "pg_restapi: max connections reached, rejecting");
			closesocket(client_fd);
		}
		else if (!pg_set_noblock(client_fd))
		{
			elog(WARNING, "pg_restapi: could not set client non-blocking: %m");
			closesocket(client_fd);
		}
		else
		{
			MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);

			restapi_conn_init(&conns[slot], client_fd);
			if (http2)
				restapi_h2_init(&conns[slot]);
			MemoryContextSwitchTo(old);
			/* TLS handshake first, if pg_restapi.ssl (restapi_tls.c) */
			if (!restapi_tls_attach(&conns[slot]))
				restapi_conn_close(&conns[slot]);
		}
	}
}

/*
 * Socket events the protocol layer of an open connection waits for
 * (WL_SOCKET_READABLE / WL_SOCKET_WRITEABLE); 0 means close it, -1 means
 * nothing to wait for.
 */
static int64
restapi_conn_wanted(RestApiConn *conn)
{
	if (conn->h2)
		return restapi_h2_wait_events(conn);	/* reads and writes interleave */
	if (conn->ws)
		return restapi_ws_wait_events(conn);	/* readable, writable while
												 * output is queued */
	if (conn->state == RESTAPI_CONN_READING)
		return WL_SOCKET_READABLE;
	if (conn->state == RESTAPI_CONN_WRITING)
		return WL_SOCKET_WRITEABLE;
	return -1;
}

/* Handle socket events (protocol view: readable / writeable) of a connection. */
static void
restapi_conn_dispatch(RestApiConn *conn, uint32 events)
{
	if (conn->h2)
	{
		bool		ok = true;

		if (events & WL_SOCKET_READABLE)
			ok = restapi_h2_read(conn);
		if (ok && (events & WL_SOCKET_WRITEABLE))
			ok = restapi_h2_write(conn);
		if (!ok)
			restapi_conn_close(conn);
		return;
	}

	if (conn->ws)
	{
		bool		ok = true;

		if (events & WL_SOCKET_READABLE)
			ok = restapi_ws_read(conn);
		if (ok && (events & WL_SOCKET_WRITEABLE))
			ok = restapi_ws_write(conn);
		if (!ok)
			restapi_conn_close(conn);
		return;
	}

	/* readable also covers EOF and errors: recv() reports those */
	if ((events & WL_SOCKET_READABLE) &&
		conn->state == RESTAPI_CONN_READING)
	{
		if (!restapi_conn_read(conn))
		{
			restapi_conn_close(conn);
			return;
		}

		if (restapi_request_complete(conn))
			restapi_process_conn(conn);
	}

	if ((events & WL_SOCKET_WRITEABLE) &&
		conn->state == RESTAPI_CONN_WRITING)
		(void) restapi_conn_write(conn);

	/* response sent on a persistent connection: wait for the next request */
	if (conn->state == RESTAPI_CONN_DONE && conn->keep_alive &&
		conn->fd != PGINVALID_SOCKET && conn->write_len > 0 &&
		conn->write_pos >= conn->write_len)
	{
		conn->requests++;
		restapi_conn_next_request(conn);
	}

	if (conn->state == RESTAPI_CONN_DONE)
		restapi_conn_close(conn);
}

/* ----------------------------------------------------------------
 * pg_restapi_worker_main
 *
 * Background worker entry point.  Creates a TCP listening socket
 * and runs an event loop (WaitEventSet: epoll/kqueue/poll, or
 * WSAEventSelect on Windows) to accept connections, read HTTP requests,
 * dispatch to the handler, and send responses.  The loop also wakes on
 * the process latch, so SIGTERM and SIGHUP are handled promptly.
 * ---------------------------------------------------------------- */
void
pg_restapi_worker_main(Datum main_arg)
{
	pgsocket			listen_fd = PGINVALID_SOCKET;
	pgsocket			grpc_fd = PGINVALID_SOCKET;
	RestApiConn		   *conns;
	WaitEvent		   *events;
	int					nconns;
	int					i;

	/* Establish signal handlers */
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

#ifdef WIN32
	/*
	 * Make the pgwin32 recv()/send() emulation return EWOULDBLOCK instead of
	 * waiting; this process only ever does non-blocking socket I/O.
	 */
	pgwin32_noblock = 1;
#endif

	/* Connect to the configured database */
	BackgroundWorkerInitializeConnection(
		restapi_database ? restapi_database : "postgres", NULL, 0);

	elog(LOG, "pg_restapi: background worker started, "
		 "port = %d, database = \"%s\", schema = \"%s\"",
		 restapi_port,
		 restapi_database ? restapi_database : "postgres",
		 restapi_schema ? restapi_schema : "public");

	/*
	 * Connection slots: pg_restapi.max_connections (Realtime clients keep
	 * theirs open); on Windows at most RESTAPI_MAX_CONNECTIONS, the handle
	 * limit of WaitForMultipleObjects().
	 */
	nconns = restapi_max_connections;
#ifdef WIN32
	nconns = Min(nconns, RESTAPI_MAX_CONNECTIONS);
#endif
	conns = MemoryContextAllocZero(TopMemoryContext, sizeof(RestApiConn) * nconns);
	events = MemoryContextAllocZero(TopMemoryContext, sizeof(WaitEvent) * (nconns + 4));
	for (i = 0; i < nconns; i++)
	{
		conns[i].fd = PGINVALID_SOCKET;
		conns[i].state = RESTAPI_CONN_DONE;
		conns[i].read_buf = NULL;
		conns[i].write_buf = NULL;
		conns[i].error_status = 0;
		conns[i].h2 = NULL;
		conns[i].ws = NULL;
	}

	/* TLS certificate and key (FATAL if pg_restapi.ssl is on and they fail) */
	restapi_tls_configure(true);

	listen_fd = restapi_listen_socket(restapi_port, true);
	elog(LOG, "pg_restapi: %s server listening on %s:%d",
		 restapi_tls_active() ? "HTTPS" : "HTTP",
		 restapi_listen_address ? restapi_listen_address : "*", restapi_port);

	/*
	 * OTLP/gRPC receiver.  A failure here only disables gRPC: the HTTP
	 * server keeps running.
	 */
	if (restapi_otlp_grpc_port > 0)
	{
		grpc_fd = restapi_listen_socket(restapi_otlp_grpc_port, false);
		if (grpc_fd != PGINVALID_SOCKET)
			elog(LOG, "pg_restapi: OTLP/gRPC receiver listening on %s:%d (%s)",
				 restapi_listen_address ? restapi_listen_address : "*",
				 restapi_otlp_grpc_port,
				 restapi_tls_active() ? "HTTP/2 over TLS" : "cleartext HTTP/2");
	}

	/*
	 * Error recovery.  The request handlers catch their own SQL errors, but
	 * an ERROR raised anywhere else while a connection is serviced (a
	 * parser, a conversion running out of memory, ...) would otherwise end
	 * the worker and drop every client.  Instead, abort any transaction,
	 * close that one connection and go on.  Errors outside a connection
	 * still end the worker (it is restarted).
	 */
	if (sigsetjmp(restapi_error_jmp, 1) != 0)
	{
		RestApiConn *conn = restapi_current_conn;

		error_context_stack = NULL;
		HOLD_INTERRUPTS();
		EmitErrorReport();
		AbortCurrentTransaction();
		MemoryContextSwitchTo(TopMemoryContext);
		FlushErrorState();
		restapi_current_conn = NULL;
		if (restapi_current_work_cxt)
		{
			MemoryContextDelete(restapi_current_work_cxt);
			restapi_current_work_cxt = NULL;
		}
		if (conn == NULL)
			proc_exit(1);
		if (conn->fd != PGINVALID_SOCKET)
		{
			conn->error_status = 500;	/* drain, do not reuse */
			restapi_conn_close(conn);
		}
		RESUME_INTERRUPTS();
	}
	PG_exception_stack = &restapi_error_jmp;

	/*
	 * Main event loop.  "round" numbers its iterations: a TLS connection
	 * serviced for a socket event is not serviced again in the same round
	 * for input buffered inside OpenSSL.
	 */
	for (;; restapi_round++)
	{
		uint64		round = restapi_round;

		WaitEventSet *wes;
		int			nevents;
		long		timeout;
		bool		accept_ready = false;
		bool		grpc_accept_ready = false;
		TimestampTz now;

		CHECK_FOR_INTERRUPTS();

		/* Reload configuration on SIGHUP */
		if (ConfigReloadPending)
		{
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
			/* certificates are re-read; open connections keep theirs */
			restapi_tls_configure(false);
			elog(LOG, "pg_restapi: configuration reloaded, "
				 "port = %d, schema = \"%s\"",
				 restapi_port,
				 restapi_schema ? restapi_schema : "public");
		}

		/* Realtime: server broadcasts, change polling, timeouts */
		timeout = restapi_realtime_tick();

		/*
		 * Build the wait set: latch, postmaster death, the listen socket(s),
		 * then each open connection (user_data points at its slot).  The
		 * set is rebuilt every round because the interest of each socket
		 * changes with its state.  On Windows that is at most 4 + 56
		 * sockets/handles plus the signal event, within the 64 handles of
		 * WaitForMultipleObjects().
		 */
		wes = CreateWaitEventSet(NULL, nconns + 4);
		AddWaitEventToSet(wes, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
		AddWaitEventToSet(wes, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
		AddWaitEventToSet(wes, WL_SOCKET_ACCEPT, listen_fd, NULL, NULL);
		if (grpc_fd != PGINVALID_SOCKET)
			AddWaitEventToSet(wes, WL_SOCKET_ACCEPT, grpc_fd, NULL, NULL);
		now = GetCurrentTimestamp();
		for (i = 0; i < nconns; i++)
		{
			int64		wanted;
			uint32		ev;

			if (conns[i].fd == PGINVALID_SOCKET)
				continue;
			/* idle connections are closed after pg_restapi.keepalive_timeout */
			if (restapi_keepalive_timeout > 0 && restapi_conn_idle(&conns[i]))
			{
				TimestampTz deadline = TimestampTzPlusSeconds(conns[i].idle_since,
															  restapi_keepalive_timeout);
				long		ms = TimestampDifferenceMilliseconds(now, deadline);

				if (now >= deadline)
				{
					restapi_conn_close(&conns[i]);
					continue;
				}
				if (timeout < 0 || ms + 1 < timeout)
					timeout = ms + 1;
			}
			/* requests that arrive, or responses that leave, too slowly */
			else if (restapi_request_timeout > 0 && restapi_conn_stalled(&conns[i], now, &timeout))
			{
				restapi_conn_close(&conns[i]);
				continue;
			}
			wanted = restapi_conn_wanted(&conns[i]);
			if (wanted < 0)
				continue;
			ev = (uint32) wanted;
			/* TLS: handshake, and the other direction OpenSSL may need */
			if (ev != 0 && conns[i].tls)
				ev = restapi_tls_wait_events(&conns[i], ev, &timeout);
			if (ev == 0)
			{
				restapi_conn_close(&conns[i]);
				continue;
			}
			AddWaitEventToSet(wes, ev, conns[i].fd, NULL, &conns[i]);
		}

		nevents = WaitEventSetWait(wes, timeout, events,
								   nconns + 4, PG_WAIT_EXTENSION);
		FreeWaitEventSet(wes);

		/*
		 * Process active connections first, so a connection accepted below
		 * is not mistaken for one that was waited on.
		 */
		for (i = 0; i < nevents; i++)
		{
			WaitEvent  *we = &events[i];
			RestApiConn *conn = (RestApiConn *) we->user_data;
			uint32		ev;

			if (we->events & WL_LATCH_SET)
			{
				ResetLatch(MyLatch);
				continue;
			}
			if (we->events & WL_SOCKET_ACCEPT && conn == NULL)
			{
				if (we->fd == grpc_fd)
					grpc_accept_ready = true;
				else
					accept_ready = true;
				continue;
			}
			if (conn == NULL || conn->fd == PGINVALID_SOCKET)
				continue;

			ev = we->events;
			if (conn->tls)
			{
				ev = restapi_tls_events(conn, ev, round);
				if (ev == RESTAPI_TLS_CLOSE)
				{
					restapi_conn_close(conn);
					continue;
				}
			}
			if (ev != 0)
			{
				restapi_current_conn = conn;
				restapi_conn_dispatch(conn, ev);
				restapi_current_conn = NULL;
			}
		}

		/*
		 * TLS: input already decrypted inside OpenSSL does not make the
		 * socket readable; hand it to connections still waiting to read.
		 */
		for (i = 0; i < nconns; i++)
		{
			RestApiConn *conn = &conns[i];

			if (conn->fd == PGINVALID_SOCKET || conn->tls == NULL ||
				!restapi_tls_pending(conn, round))
				continue;
			if (restapi_conn_wanted(conn) > 0 &&
				(restapi_conn_wanted(conn) & WL_SOCKET_READABLE))
			{
				restapi_current_conn = conn;
				restapi_conn_dispatch(conn, WL_SOCKET_READABLE);
				restapi_current_conn = NULL;
			}
		}

		/*
		 * Accept new connections.
		 */
		if (accept_ready)
			restapi_accept(listen_fd, conns, nconns, false);
		if (grpc_accept_ready)
			restapi_accept(grpc_fd, conns, nconns, true);
	}
}

#endif							/* !RESTAPI_HTTP1_FUZZ */
