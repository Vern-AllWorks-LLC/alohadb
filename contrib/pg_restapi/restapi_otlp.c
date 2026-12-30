/*-------------------------------------------------------------------------
 *
 * restapi_otlp.c
 *	  OTLP/HTTP trace receiver for the pg_restapi extension.
 *
 *	  POST /v1/traces with an ExportTraceServiceRequest calls the SQL
 *	  function named by pg_restapi.otlp_traces_function (e.g.
 *	  agenttrace.agenttrace_ingest_otlp) with the request as OTLP/JSON
 *	  jsonb, in its own transaction, as pg_restapi.default_role.  The
 *	  X-PG-Role header is ignored here.  Both OTLP/HTTP encodings are
 *	  accepted: application/json as is, and application/x-protobuf, which
 *	  restapi_otlp_pb.c converts to the equivalent OTLP/JSON first.
 *	  gzip/deflate bodies are accepted when the server was built with zlib.
 *
 *	  restapi_otlp_ingest() is the part shared with the OTLP/gRPC receiver
 *	  (restapi_grpc.c): protobuf -> OTLP/JSON -> ingest function -> status.
 *
 *	  Responses use the request's encoding.  Errors are google.rpc.Status:
 *	  {"code": <grpc code>, "message": "..."} for JSON, or the binary
 *	  message for protobuf; success is an empty ExportTraceServiceResponse.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_otlp.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#ifdef HAVE_LIBZ
#include <zlib.h>
#endif

#include "access/xact.h"
#include "catalog/namespace.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/miscnodes.h"
#include "pgstat.h"
#include "utils/builtins.h"
#include "utils/formatting.h"
#include "utils/json.h"
#include "utils/memutils.h"
#include "utils/regproc.h"
#include "utils/snapmgr.h"

#include "pg_restapi.h"

#define PROTOBUF_CONTENT_TYPE	"application/x-protobuf"

/* google.rpc.Code values (GRPC_*) are in pg_restapi.h */

/* ----------------------------------------------------------------
 * restapi_otlp_error
 *
 * Build an error response {"code": grpc_code, "message": message}
 * in the current memory context.
 * ---------------------------------------------------------------- */
RestApiResponse *
restapi_otlp_error(int status_code, int grpc_code, const char *message)
{
	StringInfoData buf;
	RestApiResponse *resp = palloc0(sizeof(RestApiResponse));

	initStringInfo(&buf);
	appendStringInfo(&buf, "{\"code\": %d, \"message\": ", grpc_code);
	escape_json(&buf, message);
	appendStringInfoChar(&buf, '}');

	resp->status_code = status_code;
	resp->body = buf.data;
	resp->body_len = buf.len;
	return resp;
}

/*
 * restapi_bearer_ok
 *		Does an Authorization header carry "Bearer <token>"?
 *
 * Also accepts "Bearer%20<token>", which some OTLP exporters send when
 * OTEL_EXPORTER_OTLP_HEADERS is not URL-decoded.
 */
bool
restapi_bearer_ok(const char *authorization, const char *token)
{
	const char *auth = authorization;

	if (pg_strncasecmp(auth, "Bearer ", 7) == 0)
		auth += 7;
	else if (pg_strncasecmp(auth, "Bearer%20", 9) == 0)
		auth += 9;
	else
		return false;
	while (*auth == ' ')
		auth++;
	/* constant time for equal lengths; the length itself may leak */
	return strlen(auth) == strlen(token) &&
		timingsafe_bcmp(auth, token, strlen(token)) == 0;
}

/* Error response in the request's encoding. */
static RestApiResponse *
otlp_error(bool pb, int status_code, int grpc_code, const char *message)
{
	RestApiResponse *resp;

	if (!pb)
		return restapi_otlp_error(status_code, grpc_code, message);
	resp = palloc0(sizeof(RestApiResponse));
	resp->status_code = status_code;
	resp->body = otlp_pb_status(grpc_code, message, &resp->body_len);
	resp->content_type = PROTOBUF_CONTENT_TYPE;
	return resp;
}

/* Media type without parameters, lower-cased: "application/json". */
static char *
media_type(const char *content_type)
{
	char	   *mt = pstrdup(content_type);
	char	   *semi = strchr(mt, ';');
	int			len;

	if (semi)
		*semi = '\0';
	len = strlen(mt);
	while (len > 0 && (mt[len - 1] == ' ' || mt[len - 1] == '\t'))
		mt[--len] = '\0';
	return asc_tolower(mt, len);
}

/*
 * restapi_otlp_inflate
 *		Inflate a gzip or zlib body.
 *
 * Returns 0 on success, 413 if the output would exceed max_out, 400 if the
 * data is corrupt, 415 if the server was built without zlib.
 */
int
restapi_otlp_inflate(const char *in, int in_len, int max_out,
					 char **out, int *out_len)
{
#ifdef HAVE_LIBZ
	z_stream	zs;
	StringInfoData buf;
	int			rc;

	memset(&zs, 0, sizeof(zs));
	if (inflateInit2(&zs, 15 + 32) != Z_OK)	/* 32: auto-detect gzip/zlib */
		return 400;

	initStringInfo(&buf);
	zs.next_in = (Bytef *) in;
	zs.avail_in = in_len;

	/*
	 * There is always free output space, so anything but Z_OK ends the loop:
	 * Z_STREAM_END on success, Z_BUF_ERROR for truncated input, or an error.
	 */
	do
	{
		enlargeStringInfo(&buf, 65536);
		zs.next_out = (Bytef *) (buf.data + buf.len);
		zs.avail_out = buf.maxlen - buf.len - 1;
		rc = inflate(&zs, Z_NO_FLUSH);
		buf.len = buf.maxlen - 1 - zs.avail_out;
		if (buf.len > max_out)
		{
			inflateEnd(&zs);
			pfree(buf.data);
			return 413;
		}
	} while (rc == Z_OK);

	inflateEnd(&zs);
	if (rc != Z_STREAM_END)
	{
		pfree(buf.data);
		return 400;
	}

	buf.data[buf.len] = '\0';
	*out = buf.data;
	*out_len = buf.len;
	return 0;
#else
	return 415;
#endif
}

/* Map a SQL error to an HTTP status and gRPC code. */
static void
classify_error(int sqlerrcode, int *status, int *grpc)
{
	const char *state = unpack_sql_state(sqlerrcode);

	if (strncmp(state, "22", 2) == 0 ||	/* data exception: bad payload */
		strncmp(state, "23", 2) == 0)	/* integrity: NOT NULL, CHECK, no partition */
	{
		*status = 400;
		*grpc = GRPC_INVALID_ARGUMENT;
	}
	else if (strcmp(state, "42501") == 0)	/* insufficient privilege */
	{
		*status = 403;
		*grpc = GRPC_PERMISSION_DENIED;
	}
	else if (strncmp(state, "40", 2) == 0 ||	/* serialization/deadlock */
			 strncmp(state, "53", 2) == 0 ||	/* insufficient resources */
			 strncmp(state, "57", 2) == 0 ||	/* operator intervention */
			 strcmp(state, "55P03") == 0)		/* lock not available */
	{
		*status = 503;			/* OTLP clients retry 503 */
		*grpc = GRPC_UNAVAILABLE;
	}
	else
	{
		*status = 500;
		*grpc = GRPC_INTERNAL;
	}
}

/* Fill an OTLP result; message is copied into the current context. */
static void
set_result(RestApiOtlpResult *r, int status, int grpc_code, const char *message)
{
	r->status = status;
	r->grpc_code = grpc_code;
	r->message = message ? pstrdup(message) : NULL;
}

/*
 * restapi_otlp_check_enabled
 *		Is the receiver configured?  Shared by the HTTP and gRPC receivers.
 *
 * The worker is connected as a superuser; never run the ingest function
 * with those rights, so pg_restapi.default_role is required.
 */
bool
restapi_otlp_check_enabled(RestApiOtlpResult *r)
{
	if (restapi_otlp_traces_function == NULL ||
		restapi_otlp_traces_function[0] == '\0')
	{
		set_result(r, 404, GRPC_NOT_FOUND,
				   "OTLP receiver is disabled; set pg_restapi.otlp_traces_function");
		return false;
	}
	if (restapi_default_role == NULL || restapi_default_role[0] == '\0')
	{
		set_result(r, 403, GRPC_PERMISSION_DENIED,
				   "OTLP receiver disabled: set pg_restapi.default_role");
		return false;
	}
	return true;
}

/*
 * restapi_otlp_check_token
 *		Check the Authorization value against pg_restapi.otlp_token.
 */
bool
restapi_otlp_check_token(const char *authorization, RestApiOtlpResult *r)
{
	if (restapi_otlp_token && restapi_otlp_token[0] != '\0' &&
		!restapi_bearer_ok(authorization, restapi_otlp_token))
	{
		set_result(r, 401, GRPC_UNAUTHENTICATED,
				   "missing or invalid bearer token");
		return false;
	}
	return true;
}

/* ----------------------------------------------------------------
 * restapi_otlp_ingest
 *
 * The core of both receivers: convert an (uncompressed) protobuf
 * ExportTraceServiceRequest to OTLP/JSON if pb, validate it and call
 * pg_restapi.otlp_traces_function as pg_restapi.default_role in its own
 * transaction.  Runs outside any transaction.  The result (status 200 on
 * success, else the HTTP status, gRPC code and message) is allocated in
 * cxt, which is also the current memory context on return.
 * ---------------------------------------------------------------- */
void
restapi_otlp_ingest(const char *body, int body_len, bool pb,
					MemoryContext cxt, RestApiOtlpResult *r)
{
	const char *func = restapi_otlp_traces_function;
	char	   *sql;
	volatile int status = 200;
	volatile int grpc = 0;
	char	   *volatile errmsg_copy = NULL;

	MemoryContextSwitchTo(cxt);
	memset(r, 0, sizeof(*r));

	if (!restapi_otlp_check_enabled(r))
		return;

	if (pb)
	{
		const char *perr = NULL;
		char	   *json;
		int			json_len;
		size_t		max_json;

		/*
		 * An empty protobuf message is valid (no spans); JSON grows a few
		 * times over protobuf, so allow that much before giving up.
		 */
		max_json = Min((size_t) RESTAPI_MAX_BODY_BYTES() * 8,
					   (size_t) MaxAllocSize / 2);
		json = otlp_pb_traces_to_json(body, body_len, max_json, &json_len, &perr);
		if (json == NULL)
		{
			set_result(r, 400, GRPC_INVALID_ARGUMENT,
					   psprintf("invalid OTLP protobuf request: %s", perr));
			return;
		}
		body = json;
		body_len = json_len;
	}

	if (body == NULL || body_len == 0)
	{
		set_result(r, 400, GRPC_INVALID_ARGUMENT, "empty request body");
		return;
	}
	if (memchr(body, '\0', body_len) != NULL ||
		!pg_verifymbstr(body, body_len, true))
	{
		set_result(r, 400, GRPC_INVALID_ARGUMENT,
				   "request body is not valid text in the database encoding");
		return;
	}

	/* Quote the configured function name safely (it is admin-set anyway). */
	{
		ErrorSaveContext escontext = {T_ErrorSaveContext};
		List	   *names = stringToQualifiedNameList(func, (Node *) &escontext);

		if (names == NIL || escontext.error_occurred)
		{
			set_result(r, 500, GRPC_INTERNAL,
					   "invalid pg_restapi.otlp_traces_function");
			return;
		}
		sql = psprintf("SELECT %s($1::pg_catalog.jsonb)", NameListToQuotedString(names));
	}

	PG_TRY();
	{
		Oid			argtypes[1] = {TEXTOID};
		Datum		values[1];
		int			ret;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, "pg_restapi: OTLP traces export");

		{
			char	   *setrole = psprintf("SET LOCAL ROLE %s",
										   quote_identifier(restapi_default_role));

			if (SPI_execute(setrole, false, 0) != SPI_OK_UTILITY)
				elog(ERROR, "pg_restapi: could not set role \"%s\"",
					 restapi_default_role);
			if (superuser())
				ereport(ERROR,
						(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						 errmsg("pg_restapi.default_role must not be a superuser role")));
		}

		values[0] = PointerGetDatum(cstring_to_text_with_len(body, body_len));
		ret = SPI_execute_with_args(sql, 1, argtypes, values, NULL, false, 0);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "pg_restapi: OTLP function call failed: %s",
				 SPI_result_code_string(ret));

		PopActiveSnapshot();
		SPI_finish();
		CommitTransactionCommand();
	}
	PG_CATCH();
	{
		ErrorData  *edata;
		int			st;
		int			gc;

		MemoryContextSwitchTo(cxt);
		edata = CopyErrorData();
		FlushErrorState();
		AbortCurrentTransaction();
		MemoryContextSwitchTo(cxt);

		classify_error(edata->sqlerrcode, &st, &gc);
		status = st;
		grpc = gc;
		errmsg_copy = pstrdup(edata->message ? edata->message : "error");
		ereport(LOG,
				(errmsg("pg_restapi: OTLP export %s (HTTP %d): %s",
						st >= 500 ? "failed" : "rejected", st, errmsg_copy)));
		FreeErrorData(edata);
	}
	PG_END_TRY();

	MemoryContextSwitchTo(cxt);
	pgstat_report_activity(STATE_IDLE, NULL);

	r->status = status;
	r->grpc_code = grpc;
	r->message = errmsg_copy;
}

/* ----------------------------------------------------------------
 * restapi_handle_otlp
 *
 * Handle a request to /v1/traces.  Runs outside any transaction and
 * starts its own; the response is allocated in resp_cxt.
 * ---------------------------------------------------------------- */
RestApiResponse *
restapi_handle_otlp(RestApiRequest *req, MemoryContext resp_cxt)
{
	char	   *body = req->body;
	int			body_len = req->body_len;
	char	   *mt;
	bool		pb;
	RestApiOtlpResult r;

	MemoryContextSwitchTo(resp_cxt);

	mt = media_type(req->content_type);
	pb = (strcmp(mt, "application/x-protobuf") == 0 ||
		  strcmp(mt, "application/protobuf") == 0);

	if (!restapi_otlp_check_enabled(&r))
		return otlp_error(pb, r.status, r.grpc_code, r.message);

	if (strcmp(req->method, "POST") != 0)
		return otlp_error(pb, 405, GRPC_UNIMPLEMENTED, "use POST for /v1/traces");

	if (!restapi_otlp_check_token(req->authorization, &r))
		return otlp_error(pb, r.status, r.grpc_code, r.message);

	/* Content type: JSON or protobuf */
	if (!pb && mt[0] != '\0' && strcmp(mt, "application/json") != 0)
		return otlp_error(pb, 415, GRPC_UNIMPLEMENTED,
					  "unsupported Content-Type; send application/x-protobuf "
					  "or application/json");

	/* Content encoding */
	if (req->content_encoding[0] != '\0' &&
		pg_strcasecmp(req->content_encoding, "identity") != 0)
	{
		if (pg_strcasecmp(req->content_encoding, "gzip") == 0 ||
			pg_strcasecmp(req->content_encoding, "deflate") == 0)
		{
			char	   *plain;
			int			plain_len;
			int			rc;

			rc = restapi_otlp_inflate(body, body_len, RESTAPI_MAX_BODY_BYTES(),
									  &plain, &plain_len);
			if (rc == 413)
				return otlp_error(pb, 413, GRPC_RESOURCE_EXHAUSTED,
									  psprintf("decompressed body exceeds pg_restapi.max_body_size (%d kB)",
											   restapi_max_body_size));
			if (rc == 415)
				return otlp_error(pb, 415, GRPC_UNIMPLEMENTED,
								  "compressed bodies are not supported by this build (no zlib); "
								  "set OTEL_EXPORTER_OTLP_COMPRESSION=none");
			if (rc != 0)
				return otlp_error(pb, 400, GRPC_INVALID_ARGUMENT,
									  "corrupt compressed body");
			body = plain;
			body_len = plain_len;
		}
		else
			return otlp_error(pb, 415, GRPC_UNIMPLEMENTED,
								  "unsupported Content-Encoding (use gzip or none)");
	}

	restapi_otlp_ingest(body, body_len, pb, resp_cxt, &r);
	if (r.status != 200)
		return otlp_error(pb, r.status, r.grpc_code, r.message);

	{
		RestApiResponse *resp = palloc0(sizeof(RestApiResponse));

		resp->status_code = 200;
		if (pb)
		{
			/* empty ExportTraceServiceResponse */
			resp->body = NULL;
			resp->body_len = 0;
			resp->content_type = PROTOBUF_CONTENT_TYPE;
		}
		else
		{
			resp->body = pstrdup("{}");
			resp->body_len = 2;
		}
		return resp;
	}
}
