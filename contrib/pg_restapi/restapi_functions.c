/*-------------------------------------------------------------------------
 *
 * restapi_functions.c
 *	  HTTP-triggered functions: /functions/v1/<name> (the endpoint client
 *	  libraries call with functions.invoke()).
 *
 *	  A request calls <pg_restapi.functions_schema>.<name>(request jsonb)
 *	  (dashes in <name> become underscores) as the authenticated role, in
 *	  its own transaction.  Functions can be written in any server language
 *	  (SQL, PL/pgSQL, PL/Python via pg_python, ...).  The request argument:
 *
 *	    {"method": "POST", "path": "/rest/of/path", "query": {"k": "v"},
 *	     "headers": {"content-type": ..., "user-agent": ...},
 *	     "body": <JSON value if the body is JSON, else text, or null>,
 *	     "claims": <JWT claims or {}>, "role": "<current role>"}
 *
 *	  The response depends on the return type:
 *	    jsonb / json                 -> 200, application/json
 *	    text                         -> 200, text/plain; charset=utf-8
 *	    bytea                        -> 200, application/octet-stream
 *	    pg_restapi_http_response     -> (status, headers jsonb, body text)
 *	                                    full control
 *	    void                         -> 204
 *	  Errors use the RPC API's JSON error shape and status mapping.
 *
 *	  JavaScript edge functions (language js, contrib/pg_js) get a fuller
 *	  request: "headers" holds every request header except the credentials
 *	  pg_restapi consumed (Authorization, apikey, X-PG-Role,
 *	  Proxy-Authorization), plus "url" (the full request URL), "rawQuery"
 *	  and, for a body that is not UTF-8 text, "bodyBase64" (with "body"
 *	  null).  When such a function returns a Response object, pg_js hands
 *	  its status, headers and bytes over through pg_js_edge.h, and that is
 *	  the HTTP response (other headers pass through, except hop-by-hop,
 *	  Content-Length and CORS headers).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_functions.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_type.h"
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
#include "../pg_js/pg_js_edge.h"

#define FUNCTIONS_PREFIX "/functions/v1/"

/* the function name from the path: [A-Za-z0-9_-]+, '-' -> '_' */
static char *
function_name(const char *path, const char **rest)
{
	const char *p = path + strlen(FUNCTIONS_PREFIX);
	StringInfoData n;

	initStringInfo(&n);
	for (; *p && *p != '/' && *p != '?'; p++)
	{
		if (isalnum((unsigned char) *p) || *p == '_')
			appendStringInfoChar(&n, *p);
		else if (*p == '-')
			appendStringInfoChar(&n, '_');
		else
			return NULL;
	}
	*rest = p;
	if (n.len == 0 || n.len >= NAMEDATALEN)
		return NULL;
	return n.data;
}

/* request headers a JavaScript function does not see */
static const char *const js_hidden_headers[] = {
	"authorization", "apikey", "x-pg-role", "proxy-authorization", NULL
};

/* the request URL for a JavaScript function: scheme://host/target */
static char *
request_url(RestApiRequest *req)
{
	char	   *host = restapi_req_header(req, "Host");
	const char *target = req->target ? req->target : req->path;

	if (host == NULL || host[0] == '\0' || strlen(host) > 255 ||
		strspn(host, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-:[]_") != strlen(host))
		host = "localhost";
	return psprintf("%s://%s%s", req->tls ? "https" : "http", host, target[0] == '/' ? target : "/");
}

/*
 * Call <schema>.<fname>(request) and turn its result into a response.
 * Runs inside the request transaction, after authentication.
 */
static RestApiResponse *
call_function(RestApiRequest *req, const char *fname, const char *rest)
{
	const char *schema = restapi_functions_schema;
	Oid			argtypes[9] = {TEXTOID, TEXTOID, TEXTOID, TEXTOID, TEXTOID, TEXTOID,
	TEXTOID, TEXTOID, TEXTOID};
	Datum		values[9];
	char		nulls[9] = {' ', ' ', ' ', ' ', ' ', ' ', ' ', ' ', ' '};
	bool		is_js;
	PgJsEdgeResponse edge;
	void	  **edge_rv;
	char	   *subpath = pstrdup(rest);
	Oid			fnoid;
	Oid			rettype;
	char	   *rettypename;
	char	   *sql;
	int			ret;
	RestApiResponse *resp;
	bool		isnull;

	/* the function: one argument, (jsonb), executable by this role */
	values[0] = CStringGetTextDatum(schema);
	values[1] = CStringGetTextDatum(fname);
	ret = SPI_execute_with_args(
								"SELECT p.oid, p.prorettype, pg_catalog.format_type(p.prorettype, NULL), l.lanname "
								"FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace "
								"  JOIN pg_catalog.pg_language l ON l.oid = p.prolang "
								"WHERE n.nspname = $1 AND p.proname = $2 AND p.prokind = 'f' "
								"  AND p.proargtypes = '3802'::pg_catalog.oidvector AND NOT p.proretset "
								"  AND pg_catalog.has_function_privilege(p.oid, 'EXECUTE')",
								2, argtypes, values, NULL, true, 0);
	if (ret != SPI_OK_SELECT)
		return restapi_error_response(500, "function lookup failed");
	if (SPI_processed != 1)
		return restapi_error_response(404, psprintf("function \"%s\" not found, not executable, or not "
													"declared as %s.%s(request jsonb)", fname, schema, fname));
	fnoid = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
	rettype = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
	rettypename = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);
	is_js = strcmp(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 4),
				   PGJS_LANGUAGE_NAME) == 0;

	/* the request object */
	values[0] = CStringGetTextDatum(req->method);
	values[1] = CStringGetTextDatum(subpath[0] ? subpath : "/");
	if (req->query)
		values[2] = CStringGetTextDatum(req->query);
	else
		nulls[2] = 'n';
	values[3] = CStringGetTextDatum(req->content_type);
	if (req->body && req->body_len > 0)
		values[4] = PointerGetDatum(cstring_to_text_with_len(req->body, req->body_len));
	else
		nulls[4] = 'n';
	values[5] = CStringGetTextDatum(req->role);
	nulls[6] = nulls[7] = nulls[8] = 'n';
	if (is_js)
	{
		StringInfoData hj;

		initStringInfo(&hj);
		restapi_req_headers_json(req, &hj, js_hidden_headers);
		values[6] = CStringGetTextDatum(hj.data);
		nulls[6] = ' ';
		values[7] = CStringGetTextDatum(request_url(req));
		nulls[7] = ' ';
		/*
		 * A body that is not UTF-8 text travels as base64 (always outside
		 * UTF-8 databases, where the text form would not keep the bytes).
		 */
		if (req->body && req->body_len > 0 &&
			(GetDatabaseEncoding() != PG_UTF8 ||
			 memchr(req->body, '\0', req->body_len) != NULL ||
			 !pg_verify_mbstr(PG_UTF8, req->body, req->body_len, true)))
		{
			bytea	   *b = palloc(VARHDRSZ + req->body_len);

			SET_VARSIZE(b, VARHDRSZ + req->body_len);
			memcpy(VARDATA(b), req->body, req->body_len);
			values[8] = PointerGetDatum(b);
			nulls[8] = ' ';
			nulls[4] = 'n';
		}
		argtypes[8] = BYTEAOID;
	}

	sql = psprintf(
				   "WITH r AS (SELECT pg_catalog.jsonb_build_object("
				   "  'method', $1, 'path', $2,"
				   "  'query', COALESCE((SELECT pg_catalog.jsonb_object_agg(pg_catalog.split_part(kv, '=', 1),"
				   "                     pg_catalog.replace(pg_catalog.substr(kv, pg_catalog.strpos(kv, '=') + 1), '+', ' '))"
				   "                    FROM pg_catalog.regexp_split_to_table($3, '&') kv"
				   "                   WHERE kv <> '' AND pg_catalog.strpos(kv, '=') > 0), '{}'::jsonb),"
				   "  'headers', %s,"
				   "  'body', CASE WHEN $5 IS NULL THEN 'null'::jsonb"
				   "              WHEN pg_catalog.lower($4) LIKE 'application/json%%' AND pg_catalog.pg_input_is_valid($5, 'jsonb')"
				   "                   THEN $5::jsonb"
				   "              ELSE pg_catalog.to_jsonb($5) END,"
				   "  'claims', COALESCE(NULLIF(pg_catalog.current_setting('request.jwt.claims', true), '')::jsonb, '{}'::jsonb),"
				   "  'role', $6%s) AS req) "
				   "SELECT %s FROM r, LATERAL %s.%s(r.req) AS f",
				   is_js ? "$7::pg_catalog.jsonb" : "pg_catalog.jsonb_build_object('content-type', NULLIF($4, ''))",
				   is_js ? ", 'url', $8, 'rawQuery', $3, 'bodyBase64', "
				   "pg_catalog.translate(pg_catalog.encode($9, 'base64'), E'\\n', '')" : "",
				   rettype == JSONBOID || rettype == JSONOID ? "f::text, NULL::int, NULL::jsonb" :
				   rettype == BYTEAOID ? "NULL::text, NULL::int, NULL::jsonb, f" :
				   strcmp(rettypename, "pg_restapi_http_response") == 0 ? "f.body, f.status, f.headers" :
				   "f::text, NULL::int, NULL::jsonb",
				   quote_identifier(schema), quote_identifier(fname));

	/* a JavaScript function may hand back a Response (pg_js_edge.h) */
	memset(&edge, 0, sizeof(edge));
	edge.version = PGJS_EDGE_VERSION;
	edge.fn_oid = fnoid;
	edge.mcxt = CurrentMemoryContext;
	edge_rv = find_rendezvous_variable(PGJS_EDGE_RENDEZVOUS);
	if (is_js)
		*edge_rv = &edge;
	PG_TRY();
	{
		ret = SPI_execute_with_args(sql, is_js ? 9 : 6, argtypes, values, nulls, false, 1);
	}
	PG_FINALLY();
	{
		*edge_rv = NULL;
	}
	PG_END_TRY();
	if (ret != SPI_OK_SELECT || SPI_processed != 1)
		return restapi_error_response(500, "function call failed");
	if (edge.filled)
	{
		resp = palloc0(sizeof(RestApiResponse));
		resp->status_code = edge.status;
		resp->content_type = edge.content_type ? edge.content_type : "application/octet-stream";
		resp->headers = edge.headers;
		resp->body = edge.body;
		resp->body_len = edge.body_len;
		return resp;
	}

	resp = palloc0(sizeof(RestApiResponse));
	resp->status_code = 200;
	if (rettype == VOIDOID)
	{
		resp->status_code = 204;
		return resp;
	}
	if (rettype == BYTEAOID)
	{
		bytea	   *b;
		Datum		d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 4, &isnull);

		resp->content_type = "application/octet-stream";
		if (!isnull)
		{
			b = DatumGetByteaPP(d);
			/* binary: may contain NULs, so no pnstrdup() */
			resp->body_len = VARSIZE_ANY_EXHDR(b);
			resp->body = palloc(resp->body_len + 1);
			memcpy(resp->body, VARDATA_ANY(b), resp->body_len);
			resp->body[resp->body_len] = '\0';
		}
		return resp;
	}
	{
		char	   *body = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
		Datum		st = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
		bool		has_status = !isnull;
		char	   *hdrs = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);

		if (strcmp(rettypename, "pg_restapi_http_response") == 0)
		{
			int			status = has_status ? DatumGetInt32(st) : 200;

			if (status < 100 || status > 599)
				return restapi_error_response(500, "function returned an invalid HTTP status");
			resp->status_code = status;
			resp->content_type = "text/plain; charset=utf-8";
			if (hdrs)
			{
				/* content-type from the returned headers (other headers are
				 * not passed through; see README) */
				Oid			t1[1] = {TEXTOID};
				Datum		v1[1];

				v1[0] = CStringGetTextDatum(hdrs);
				if (SPI_execute_with_args("SELECT (SELECT value FROM pg_catalog.jsonb_each_text($1::jsonb) "
										  "WHERE pg_catalog.lower(key) = 'content-type' LIMIT 1)",
										  1, t1, v1, NULL, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
				{
					char	   *ct = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);

					if (ct && strlen(ct) < 128 && strpbrk(ct, "\r\n") == NULL)
						resp->content_type = pstrdup(ct);
				}
			}
		}
		else if (rettype == JSONBOID || rettype == JSONOID)
			resp->content_type = "application/json";
		else
			resp->content_type = "text/plain; charset=utf-8";
		if (body)
		{
			resp->body = body;
			resp->body_len = strlen(body);
		}
		else if (rettype == JSONBOID || rettype == JSONOID)
		{
			resp->body = pstrdup("null");
			resp->body_len = 4;
		}
	}
	return resp;
}

/* ----------------------------------------------------------------
 * restapi_handle_functions
 *
 * Handle /functions/v1/<name>[/...].  Runs outside any transaction and
 * starts its own; the response is allocated in resp_cxt.
 * ---------------------------------------------------------------- */
RestApiResponse *
restapi_handle_functions(RestApiRequest *req, MemoryContext resp_cxt)
{
	const char *rest = NULL;
	char	   *fname;
	RestApiResponse *volatile resp = NULL;
	ErrorData  *volatile edata = NULL;

	MemoryContextSwitchTo(resp_cxt);

	if (restapi_functions_schema == NULL || restapi_functions_schema[0] == '\0')
		return restapi_error_response(404, "functions API disabled: set pg_restapi.functions_schema");
	fname = function_name(req->path, &rest);
	if (fname == NULL)
		return restapi_error_response(400, "invalid function name: letters, digits, '_' and '-' only");

	PG_TRY();
	{
		RestApiResponse *r;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, "pg_restapi: function");

		r = restapi_authenticate(req, "functions API");
		if (r == NULL)
			r = call_function(req, fname, rest);

		MemoryContextSwitchTo(resp_cxt);
		resp = palloc0(sizeof(RestApiResponse));
		resp->status_code = r->status_code;
		resp->content_type = r->content_type ? pstrdup(r->content_type) : NULL;
		resp->body = r->body ? restapi_memdup(r->body, r->body_len) : NULL;
		resp->body_len = r->body ? r->body_len : 0;
		resp->headers = r->headers ? pstrdup(r->headers) : NULL;

		PopActiveSnapshot();
		SPI_finish();
		if (resp->status_code >= 400 && r->content_type == NULL)
			AbortCurrentTransaction();	/* our own error before/at the call */
		else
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
		resp = restapi_error_from_edata(edata);
		if (resp->status_code >= 500)
			ereport(LOG,
					(errmsg("pg_restapi: function %s failed: %s", fname,
							edata->message ? edata->message : "error")));
	}
	return resp;
}
