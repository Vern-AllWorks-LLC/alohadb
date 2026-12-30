/*-------------------------------------------------------------------------
 *
 * restapi_auth.c
 *	  /auth/v1: authentication API, served by the
 *	  pg_auth extension.
 *
 *	  This file is only the HTTP glue.  It hands every /auth/v1 request
 *	  to the SQL function
 *
 *	    auth.http_request(method, path, query jsonb, headers jsonb,
 *	                      body text, client_ip text)
 *	      RETURNS (status int, headers jsonb, body jsonb)
 *
 *	  of pg_auth (path is relative to /auth/v1, query and headers are
 *	  decoded into JSON objects with lower-case header names), running as
 *	  the unprivileged auth_admin role that pg_auth creates, and turns the
 *	  result into the HTTP response.  Tokens, sessions, rate limits and
 *	  the response shapes are all handled in SQL; see contrib/pg_auth.
 *
 *	  The transaction is committed even for 4xx answers, so that failed
 *	  sign-in counters, refresh-token reuse revocations and audit entries
 *	  persist; pg_auth rolls back its own partial work on errors.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_auth.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <sys/socket.h>
#include <netinet/in.h>

#include "access/xact.h"
#include "catalog/pg_type.h"
#include "common/ip.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"

#include "pg_restapi.h"

#define AUTH_PREFIX		"/auth/v1"

static RestApiResponse *
auth_error(int status, const char *code, const char *msg)
{
	StringInfoData buf;
	RestApiResponse *resp = palloc0(sizeof(RestApiResponse));

	initStringInfo(&buf);
	appendStringInfo(&buf, "{\"code\": %d, \"error_code\": ", status);
	escape_json(&buf, code);
	appendStringInfoString(&buf, ", \"msg\": ");
	escape_json(&buf, msg);
	appendStringInfoChar(&buf, '}');
	resp->status_code = status;
	resp->body = buf.data;
	resp->body_len = buf.len;
	return resp;
}

static int
hexval(char c)
{
	if (c >= '0' && c <= '9')
		return c - '0';
	if (c >= 'a' && c <= 'f')
		return c - 'a' + 10;
	if (c >= 'A' && c <= 'F')
		return c - 'A' + 10;
	return -1;
}

/* Append the percent-decoded s[0..len) ('+' is a space) as a JSON string. */
static void
append_decoded_json(StringInfo buf, const char *s, int len)
{
	char	   *out = palloc(len + 1);
	int			n = 0;

	for (int i = 0; i < len; i++)
	{
		if (s[i] == '+')
			out[n++] = ' ';
		else if (s[i] == '%' && i + 2 < len &&
				 hexval(s[i + 1]) >= 0 && hexval(s[i + 2]) >= 0)
		{
			out[n++] = (char) (hexval(s[i + 1]) * 16 + hexval(s[i + 2]));
			i += 2;
		}
		else
			out[n++] = s[i];
	}
	out[n] = '\0';
	/* drop invalid UTF-8 and NULs rather than failing the whole request */
	if (strlen(out) != (size_t) n || !pg_verifymbstr(out, n, true))
		out[0] = '\0';
	escape_json(buf, out);
}

/* The query string of the request line as a JSON object. */
static char *
query_json(const char *raw, int raw_len)
{
	const char *eol = memchr(raw, '\r', raw_len);
	const char *sp = memchr(raw, ' ', eol ? eol - raw : raw_len);
	const char *q;
	const char *end;
	StringInfoData buf;
	bool		first = true;

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '{');
	if (eol && sp)
	{
		sp++;
		end = memchr(sp, ' ', eol - sp);
		if (end == NULL)
			end = eol;
		q = memchr(sp, '?', end - sp);
		while (q && q < end)
		{
			const char *k = q + 1;
			const char *amp = memchr(k, '&', end - k);
			const char *pend = amp ? amp : end;
			const char *eq = memchr(k, '=', pend - k);

			if (pend > k)
			{
				if (!first)
					appendStringInfoString(&buf, ", ");
				first = false;
				append_decoded_json(&buf, k, (eq ? eq : pend) - k);
				appendStringInfoString(&buf, ": ");
				if (eq)
					append_decoded_json(&buf, eq + 1, pend - eq - 1);
				else
					appendStringInfoString(&buf, "\"\"");
			}
			q = amp;
		}
	}
	appendStringInfoChar(&buf, '}');
	return buf.data;
}

/* All request headers as a JSON object with lower-case names. */
static char *
headers_json(const char *raw, int raw_len)
{
	const char *p = memchr(raw, '\n', raw_len);
	const char *end = raw + raw_len;
	StringInfoData buf;
	bool		first = true;

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '{');
	while (p && ++p < end)
	{
		const char *eol = memchr(p, '\n', end - p);
		const char *lend;
		const char *colon;
		const char *v;
		char	   *name;
		char	   *val;

		if (eol == NULL)
			break;
		lend = (eol > p && eol[-1] == '\r') ? eol - 1 : eol;
		if (lend == p)
			break;				/* blank line: end of headers */
		colon = memchr(p, ':', lend - p);
		if (colon && colon > p)
		{
			name = pnstrdup(p, colon - p);
			for (char *c = name; *c; c++)
				*c = pg_ascii_tolower((unsigned char) *c);
			v = colon + 1;
			while (v < lend && (*v == ' ' || *v == '\t'))
				v++;
			val = pnstrdup(v, lend - v);
			if (pg_verifymbstr(val, strlen(val), true) &&
				pg_verifymbstr(name, strlen(name), true))
			{
				if (!first)
					appendStringInfoString(&buf, ", ");
				first = false;
				escape_json(&buf, name);
				appendStringInfoString(&buf, ": ");
				escape_json(&buf, val);
			}
		}
		p = eol;
	}
	appendStringInfoChar(&buf, '}');
	return buf.data;
}

static char *
peer_address(RestApiConn *conn)
{
	struct sockaddr_storage addr;
	socklen_t	len = sizeof(addr);
	char		host[NI_MAXHOST];

	if (conn->fd == PGINVALID_SOCKET ||
		getpeername(conn->fd, (struct sockaddr *) &addr, &len) != 0)
		return NULL;
	if (pg_getnameinfo_all(&addr, len, host, sizeof(host), NULL, 0, NI_NUMERICHOST) != 0)
		return NULL;
	return pstrdup(host);
}

/* ----------------------------------------------------------------
 * restapi_handle_auth
 *
 * Handle /auth/v1/...  Runs outside any transaction and starts its own;
 * the response is allocated in resp_cxt.
 * ---------------------------------------------------------------- */
RestApiResponse *
restapi_handle_auth(RestApiRequest *req, RestApiConn *conn, MemoryContext resp_cxt)
{
	const char *sub = req->path + strlen(AUTH_PREFIX);
	char	   *query;
	char	   *headers;
	char	   *ip;
	RestApiResponse *volatile resp = NULL;
	ErrorData  *volatile edata = NULL;

	MemoryContextSwitchTo(resp_cxt);
	if (*sub != '\0' && *sub != '/')
		return auth_error(404, "not_found", "not found");
	if (*sub == '\0')
		sub = "/";
	query = query_json(conn->read_buf, conn->read_len);
	headers = headers_json(conn->read_buf, conn->read_len);
	ip = peer_address(conn);

	PG_TRY();
	{
		Oid			argtypes[6] = {TEXTOID, TEXTOID, TEXTOID, TEXTOID, TEXTOID, TEXTOID};
		Datum		values[6];
		char		nulls[6] = {' ', ' ', ' ', ' ', ' ', ' '};
		int			ret;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, "pg_restapi: auth");

		ret = SPI_execute("SELECT pg_catalog.to_regprocedure("
						  "'auth.http_request(text,text,jsonb,jsonb,text,text)') IS NOT NULL",
						  true, 1);
		if (ret != SPI_OK_SELECT || SPI_processed != 1 ||
			strcmp(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1), "t") != 0)
		{
			MemoryContextSwitchTo(resp_cxt);
			resp = auth_error(404, "not_found",
							  "authentication is not enabled: CREATE EXTENSION pg_auth in pg_restapi.database");
		}
		else
		{
			if (SPI_execute("SET LOCAL ROLE auth_admin", false, 0) != SPI_OK_UTILITY)
				elog(ERROR, "could not switch to role auth_admin");
			if (superuser())
				ereport(ERROR,
						(errmsg("refusing to serve /auth/v1 as a superuser role (auth_admin)")));

			values[0] = CStringGetTextDatum(req->method);
			values[1] = CStringGetTextDatum(sub);
			values[2] = CStringGetTextDatum(query);
			values[3] = CStringGetTextDatum(headers);
			values[4] = req->body ? CStringGetTextDatum(req->body) : (Datum) 0;
			nulls[4] = req->body ? ' ' : 'n';
			values[5] = ip ? CStringGetTextDatum(ip) : (Datum) 0;
			nulls[5] = ip ? ' ' : 'n';

			ret = SPI_execute_with_args(
										"SELECT r.status, "
										"  CASE WHEN r.body IS NULL OR pg_catalog.jsonb_typeof(r.body) = 'null' THEN NULL "
										"       WHEN pg_catalog.jsonb_typeof(r.body) = 'string' "
										"            AND COALESCE(r.headers ->> 'Content-Type', '') !~* 'json' "
										"       THEN r.body #>> '{}' ELSE r.body::text END, "
										"  r.headers ->> 'Content-Type', "
										"  (SELECT pg_catalog.string_agg(h.key || ': ' || h.value, E'\\r\\n') || E'\\r\\n' "
										"     FROM pg_catalog.jsonb_each_text(r.headers) h "
										"    WHERE h.key ~ '^[A-Za-z0-9-]+$' AND h.value !~ '[\\r\\n]' "
										"      AND pg_catalog.lower(h.key) NOT IN ('content-type', 'content-length', 'connection')) "
										"FROM auth.http_request($1, $2, $3::jsonb, $4::jsonb, $5, $6) r",
										6, argtypes, values, nulls, false, 1);
			if (ret != SPI_OK_SELECT || SPI_processed != 1)
				elog(ERROR, "auth.http_request returned no row");

			MemoryContextSwitchTo(resp_cxt);
			{
				HeapTuple	tup = SPI_tuptable->vals[0];
				TupleDesc	td = SPI_tuptable->tupdesc;
				bool		isnull;
				Datum		st = SPI_getbinval(tup, td, 1, &isnull);
				char	   *body = SPI_getvalue(tup, td, 2);
				char	   *ctype = SPI_getvalue(tup, td, 3);
				char	   *extra = SPI_getvalue(tup, td, 4);

				resp = palloc0(sizeof(RestApiResponse));
				resp->status_code = isnull ? 500 : DatumGetInt32(st);
				if (body)
				{
					resp->body = pstrdup(body);
					resp->body_len = strlen(body);
				}
				if (ctype && strpbrk(ctype, "\r\n") == NULL)
					resp->content_type = pstrdup(ctype);
				if (extra)
					resp->extra_headers = pstrdup(extra);
			}
		}

		PopActiveSnapshot();
		SPI_finish();
		CommitTransactionCommand();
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

	if (edata)
	{
		ereport(LOG,
				(errmsg("pg_restapi: %s %s failed: %s", req->method, req->path,
						edata->message ? edata->message : "error")));
		resp = auth_error(500, "unexpected_failure", "internal server error");
	}
	return resp;
}
