/*-------------------------------------------------------------------------
 *
 * pg_restapi.c
 *	  Main entry point for the pg_restapi extension.
 *
 *	  Implements an auto-generated REST API for PostgreSQL tables,
 *	  served by a background worker running a TCP HTTP server.
 *	  Maps HTTP methods to SQL operations:
 *	    GET    -> SELECT
 *	    POST   -> INSERT
 *	    PUT    -> UPDATE
 *	    DELETE -> DELETE
 *
 * Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/pg_restapi.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

/* Background worker essentials */
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"

/* SPI and transaction management */
#include "access/xact.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "pgstat.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"

#include "pg_restapi.h"
#include "utils/tuplestore.h"

PG_MODULE_MAGIC_EXT(
					.name = "pg_restapi",
					.version = "1.0"
);

/* SQL-callable function declarations */
PG_FUNCTION_INFO_V1(pg_restapi_handle);
PG_FUNCTION_INFO_V1(pg_restapi_status);
PG_FUNCTION_INFO_V1(pg_restapi_endpoints);

/* ----------------------------------------------------------------
 * GUC variables
 * ---------------------------------------------------------------- */

int			restapi_port = RESTAPI_DEFAULT_PORT;
char	   *restapi_database = NULL;
char	   *restapi_default_role = NULL;
char	   *restapi_schema = NULL;
char	   *restapi_listen_address = NULL;
int			restapi_max_body_size = RESTAPI_DEFAULT_MAX_BODY_KB;
char	   *restapi_otlp_traces_function = NULL;
char	   *restapi_otlp_token = NULL;
char	   *restapi_api_token = NULL;
char	   *restapi_allowed_roles = NULL;
char	   *restapi_rpc_schemas = NULL;
char	   *restapi_jwt_secret = NULL;
char	   *restapi_functions_schema = NULL;
char	   *restapi_jwt_aud = NULL;
char	   *restapi_jwt_roles = NULL;
int			restapi_jwt_leeway = 30;
int			restapi_keepalive_timeout = 15;
int			restapi_keepalive_requests = 1000;
int			restapi_request_timeout = 30;
int			restapi_otlp_grpc_port = 0;
int			restapi_max_connections = RESTAPI_DEFAULT_MAX_CONNECTIONS;
int			restapi_workers = 0;
int			restapi_nworkers = 1;

/* table REST API (/rest/v1) */
char	   *restapi_rest_schemas = NULL;
int			restapi_rest_max_rows = 1000;
bool		restapi_rest_aggregates = false;

/* ----------------------------------------------------------------
 * _PG_init
 *
 * Module load callback.  Registers GUC variables and, if loaded
 * via shared_preload_libraries, registers the background worker.
 * ---------------------------------------------------------------- */
void
_PG_init(void)
{
	BackgroundWorker worker;
	const char *why_one;

	DefineCustomIntVariable("pg_restapi.port",
							"TCP port for the REST API HTTP server.",
							NULL,
							&restapi_port,
							RESTAPI_DEFAULT_PORT,
							1024,
							65535,
							PGC_SIGHUP,
							0,
							NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.database",
							   "Database the REST API background worker connects to.",
							   NULL,
							   &restapi_database,
							   "postgres",
							   PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.default_role",
							   "Default PostgreSQL role for unauthenticated REST API requests.",
							   NULL,
							   &restapi_default_role,
							   "",
							   PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.schema",
							   "Schema to expose tables from via the REST API.",
							   NULL,
							   &restapi_schema,
							   "public",
							   PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.listen_address",
							   "IPv4 address the HTTP server binds to (\"*\" = all, \"localhost\").",
							   "Read when the background worker starts (server restart).",
							   &restapi_listen_address,
							   "*",
							   PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

	DefineCustomIntVariable("pg_restapi.max_body_size",
							"Largest accepted HTTP request body (after decompression).",
							NULL,
							&restapi_max_body_size,
							RESTAPI_DEFAULT_MAX_BODY_KB,
							64,
							RESTAPI_MAX_MAX_BODY_KB,
							PGC_SIGHUP,
							GUC_UNIT_KB,
							NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.otlp_traces_function",
							   "SQL function receiving OTLP/JSON trace exports posted to /v1/traces; empty disables the endpoint.",
							   "Called as func(body::jsonb), e.g. agenttrace.agenttrace_ingest_otlp.",
							   &restapi_otlp_traces_function,
							   "",
							   PGC_SIGHUP,
							   0,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.otlp_token",
							   "Bearer token required on /v1/traces; empty means no authentication.",
							   NULL,
							   &restapi_otlp_token,
							   "",
							   PGC_SIGHUP,
							   GUC_SUPERUSER_ONLY | GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.api_token",
							   "Bearer token required on the /api/ table endpoints; empty means no authentication.",
							   NULL,
							   &restapi_api_token,
							   "",
							   PGC_SIGHUP,
							   GUC_SUPERUSER_ONLY | GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.allowed_roles",
							   "Roles a client may select with the X-PG-Role header (comma-separated).",
							   "Empty means the header is rejected and every request runs as "
							   "pg_restapi.default_role.  Superuser roles are always refused.",
							   &restapi_allowed_roles,
							   "",
							   PGC_SIGHUP,
							   GUC_LIST_INPUT,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.rpc_schemas",
							   "Schemas whose functions are callable through POST /rpc/<function> (comma-separated).",
							   "Empty disables the RPC API.  Calls run as the request's role and need EXECUTE.",
							   &restapi_rpc_schemas,
							   "",
							   PGC_SUSET,	/* superusers may also SET it (pg_restapi_rpc tests) */
							   GUC_LIST_INPUT,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.functions_schema",
							   "Schema of the functions served at /functions/v1/<name>; empty disables them.",
							   "Each function takes (request jsonb); see the README.",
							   &restapi_functions_schema,
							   "",
							   PGC_SUSET,
							   0,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pg_restapi.jwt_secret",
							   "HS256 secret for JSON Web Tokens (at least 32 characters); empty disables JWT authentication.",
							   NULL,
							   &restapi_jwt_secret,
							   "",
							   PGC_SUSET,
							   GUC_SUPERUSER_ONLY | GUC_NO_SHOW_ALL | GUC_NOT_IN_SAMPLE,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.jwt_aud",
							   "Required JWT audience (\"aud\" claim); empty accepts any.",
							   NULL,
							   &restapi_jwt_aud,
							   "",
							   PGC_SUSET,
							   0,
							   NULL, NULL, NULL);
	DefineCustomStringVariable("pg_restapi.jwt_roles",
							   "Roles a JWT may act as through its \"role\" claim (comma-separated).",
							   "Superuser roles are always refused.",
							   &restapi_jwt_roles,
							   "anon,authenticated,service_role",
							   PGC_SUSET,
							   GUC_LIST_INPUT,
							   NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.jwt_leeway",
							"Clock skew allowed when checking JWT exp/nbf.",
							NULL,
							&restapi_jwt_leeway,
							30, 0, 3600,
							PGC_SUSET,
							GUC_UNIT_S,
							NULL, NULL, NULL);

	/* RS256 / ES256 public keys (restapi_jwks.c) */
	restapi_jwks_define_gucs();

	DefineCustomIntVariable("pg_restapi.otlp_grpc_port",
							"TCP port for the OTLP/gRPC trace receiver (HTTP/2, over TLS when pg_restapi.ssl is on); 0 disables it.",
							"Read when the background worker starts (server restart).  Listens "
							"on pg_restapi.listen_address and uses the same ingest function, "
							"role and token as /v1/traces.",
							&restapi_otlp_grpc_port,
							0,
							0,
							65535,
							/*
							 * Like pg_restapi.port: PGC_POSTMASTER variables
							 * cannot be defined when the library is loaded
							 * later by CREATE EXTENSION.
							 */
							PGC_SIGHUP,
							0,
							NULL, NULL, NULL);

	/* Storage API settings (pg_restapi.storage_*, restapi_storage.c) */
	restapi_storage_define_gucs();
	/* table REST API (/rest/v1, restapi_postgrest.c) */
	DefineCustomStringVariable("pg_restapi.rest_schemas",
							   "Schemas exposed by the table REST API at /rest/v1 (comma-separated).",
							   "The first is the default; Accept-Profile / Content-Profile select another.  "
							   "Empty disables /rest/v1.",
							   &restapi_rest_schemas,
							   "public",
							   PGC_SIGHUP,
							   GUC_LIST_INPUT,
							   NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.rest_max_rows",
							"Maximum rows returned by one /rest/v1 read; 0 means no limit.",
							NULL,
							&restapi_rest_max_rows,
							1000, 0, INT_MAX,
							PGC_SIGHUP,
							0,
							NULL, NULL, NULL);
	DefineCustomBoolVariable("pg_restapi.rest_aggregates",
							 "Allow aggregate functions (count(), col.sum(), ...) in /rest/v1 select=.",
							 NULL,
							 &restapi_rest_aggregates,
							 false,
							 PGC_SIGHUP,
							 0,
							 NULL, NULL, NULL);
	/* ---- Realtime (WebSocket) and connection limit ---- */
	DefineCustomIntVariable("pg_restapi.max_connections",
							"Maximum simultaneous client connections of the pg_restapi worker.",
							"Read when the background worker starts (server restart).  "
							"Realtime WebSocket clients keep their connection open.  "
							"Always at most 56 on Windows.",
							&restapi_max_connections,
							RESTAPI_DEFAULT_MAX_CONNECTIONS,
							8,
							100000,
							PGC_SIGHUP,	/* see pg_restapi.otlp_grpc_port */
							0,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.keepalive_timeout",
							"How long an idle HTTP connection is kept open for its next request; 0 closes each connection after one response.",
							NULL,
							&restapi_keepalive_timeout,
							15, 0, 3600,
							PGC_SIGHUP,
							GUC_UNIT_S,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.keepalive_requests",
							"Maximum requests served on one HTTP connection before it is closed.",
							NULL,
							&restapi_keepalive_requests,
							1000, 1, 1000000,
							PGC_SIGHUP,
							0,
							NULL, NULL, NULL);
	DefineCustomIntVariable("pg_restapi.request_timeout",
							"Time allowed for receiving a request's headers, and for a request body or response that makes no progress, before the HTTP connection is closed.",
							"Protects the connection slots and memory from clients that send or read very slowly; 0 disables it.",
							&restapi_request_timeout,
							30, 0, 3600,
							PGC_SIGHUP,
							GUC_UNIT_S,
							NULL, NULL, NULL);
	/*
	 * PGC_POSTMASTER variables can only be defined while the library is
	 * preloaded; without preloading there are no workers and the setting
	 * means nothing, so it is defined as PGC_SIGHUP then (see
	 * pg_restapi.otlp_grpc_port).
	 */
	DefineCustomIntVariable("pg_restapi.workers",
							"Number of HTTP worker processes; 0 chooses automatically.",
							"Automatic: the number of CPUs, at most 4 and at most a quarter "
							"of max_worker_processes.  Each worker is a background worker "
							"(counted in max_worker_processes).  Linux and FreeBSD only; "
							"elsewhere one worker runs.",
							&restapi_workers,
							0, 0, RESTAPI_MAX_WORKERS,
							process_shared_preload_libraries_in_progress ? PGC_POSTMASTER : PGC_SIGHUP,
							0,
							NULL, NULL, NULL);
	restapi_realtime_define_gucs();
	/* TLS (pg_restapi.ssl*, restapi_tls.c) */
	restapi_tls_define_gucs();

	if (!process_shared_preload_libraries_in_progress)
		return;

	MarkGUCPrefixReserved("pg_restapi");

	/*
	 * Register the HTTP workers: bgw_main_arg is the worker's index.  Worker
	 * 0 is registered first, so it exists even when max_worker_processes
	 * leaves no room for the others.
	 */
	restapi_nworkers = restapi_workers_to_start(restapi_workers, max_worker_processes,
												&why_one);
	if (why_one != NULL)
		ereport(LOG,
				(errmsg("pg_restapi: starting one HTTP worker: %s", why_one)));
	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS |
		BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = BGW_DEFAULT_RESTART_INTERVAL;
	snprintf(worker.bgw_library_name, MAXPGPATH, "pg_restapi");
	snprintf(worker.bgw_function_name, BGW_MAXLEN,
			 "pg_restapi_worker_main");
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_restapi");
	worker.bgw_notify_pid = 0;

	if (IsBinaryUpgrade)		/* no background work during pg_upgrade */
		return;
	for (int i = 0; i < restapi_nworkers; i++)
	{
		if (restapi_nworkers == 1)
			snprintf(worker.bgw_name, BGW_MAXLEN, "pg_restapi worker");
		else
			snprintf(worker.bgw_name, BGW_MAXLEN, "pg_restapi worker %d", i);
		worker.bgw_main_arg = Int32GetDatum(i);
		RegisterBackgroundWorker(&worker);
	}
}

/* ----------------------------------------------------------------
 * pg_restapi_handle
 *
 * SQL-callable function to invoke the REST API handler directly.
 * Useful for testing and for calling the API without going through
 * the HTTP layer.
 *
 * pg_restapi_handle(method text, path text, body json DEFAULT NULL,
 *                        headers json DEFAULT NULL,
 *                        query_params json DEFAULT NULL) RETURNS json
 * ---------------------------------------------------------------- */
Datum
pg_restapi_handle(PG_FUNCTION_ARGS)
{
	text	   *method_text;
	text	   *path_text;
	RestApiRequest req;
	RestApiResponse *resp;
	StringInfoData result;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("method and path must not be NULL")));

	method_text = PG_GETARG_TEXT_PP(0);
	path_text = PG_GETARG_TEXT_PP(1);

	/* Build the request struct */
	memset(&req, 0, sizeof(req));
	strlcpy(req.method, text_to_cstring(method_text), sizeof(req.method));
	strlcpy(req.path, text_to_cstring(path_text), sizeof(req.path));

	/* Body (arg 2) */
	if (!PG_ARGISNULL(2))
	{
		text   *body_text = PG_GETARG_TEXT_PP(2);

		req.body = text_to_cstring(body_text);
		req.body_len = strlen(req.body);
	}

	/* Role from default_role GUC */
	if (restapi_default_role && restapi_default_role[0])
		strlcpy(req.role, restapi_default_role, NAMEDATALEN);

	/*
	 * The handler uses SPI internally.  Connect SPI, call the handler,
	 * then disconnect.  We are already inside a transaction since this
	 * is a SQL-callable function.
	 */
	{
		MemoryContext oldcxt;
		int			status_code;
		char	   *body_copy = NULL;
		int			body_len = 0;

		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());

		resp = restapi_handle_request(&req);

		/* Save response fields before leaving SPI context */
		status_code = resp->status_code;
		if (resp->body && resp->body_len > 0)
		{
			body_len = resp->body_len;
			/* Switch to caller's memory context to allocate the copy */
			oldcxt = MemoryContextSwitchTo(fcinfo->flinfo->fn_mcxt);
			body_copy = palloc(body_len + 1);
			memcpy(body_copy, resp->body, body_len);
			body_copy[body_len] = '\0';
			MemoryContextSwitchTo(oldcxt);
		}

		PopActiveSnapshot();
		SPI_finish();

		/* Build result in caller's context */
		initStringInfo(&result);
		if (body_copy)
			appendBinaryStringInfo(&result, body_copy, body_len);
		else
			appendStringInfo(&result, "{\"status\": %d}", status_code);
	}

	PG_RETURN_TEXT_P(cstring_to_text(result.data));
}

/* ----------------------------------------------------------------
 * pg_restapi_status
 *
 * Returns current GUC configuration as (setting text, value text) rows.
 * ---------------------------------------------------------------- */
Datum
pg_restapi_status(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	char		port_str[16];

	InitMaterializedSRF(fcinfo, 0);

	/* port */
	snprintf(port_str, sizeof(port_str), "%d", restapi_port);
	{
		Datum	values[2];
		bool	nulls[2] = {false, false};

		values[0] = CStringGetTextDatum("port");
		values[1] = CStringGetTextDatum(port_str);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
							 values, nulls);
	}

	/* database */
	{
		Datum	values[2];
		bool	nulls[2] = {false, false};

		values[0] = CStringGetTextDatum("database");
		values[1] = CStringGetTextDatum(restapi_database ? restapi_database : "postgres");
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
							 values, nulls);
	}

	/* schema */
	{
		Datum	values[2];
		bool	nulls[2] = {false, false};

		values[0] = CStringGetTextDatum("schema");
		values[1] = CStringGetTextDatum(restapi_schema ? restapi_schema : "public");
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
							 values, nulls);
	}

	/* default_role */
	{
		Datum	values[2];
		bool	nulls[2] = {false, false};

		values[0] = CStringGetTextDatum("default_role");
		values[1] = CStringGetTextDatum(restapi_default_role ? restapi_default_role : "");
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
							 values, nulls);
	}

	/* listen_address, max_body_size, OTLP receiver (token value hidden) */
	{
		const char *names[6] = {"listen_address", "max_body_size",
			"otlp_traces_function", "otlp_token", "api_token", "allowed_roles"};
		const char *vals[6];
		int			k;

		vals[0] = restapi_listen_address ? restapi_listen_address : "*";
		vals[1] = psprintf("%dkB", restapi_max_body_size);
		vals[2] = restapi_otlp_traces_function ? restapi_otlp_traces_function : "";
		vals[3] = (restapi_otlp_token && restapi_otlp_token[0]) ? "(set)" : "";
		vals[4] = (restapi_api_token && restapi_api_token[0]) ? "(set)" : "";
		vals[5] = restapi_allowed_roles ? restapi_allowed_roles : "";

		for (k = 0; k < 6; k++)
		{
			Datum		values[2];
			bool		nulls[2] = {false, false};

			values[0] = CStringGetTextDatum(names[k]);
			values[1] = CStringGetTextDatum(vals[k]);
			tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
								 values, nulls);
		}
	}

	/* RPC API */
	{
		Datum		values[2];
		bool		nulls[2] = {false, false};

		values[0] = CStringGetTextDatum("rpc_schemas");
		values[1] = CStringGetTextDatum(restapi_rpc_schemas ? restapi_rpc_schemas : "");
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
							 values, nulls);
	}

	/* OTLP/gRPC receiver */
	{
		Datum		values[2];
		bool		nulls[2] = {false, false};

		values[0] = CStringGetTextDatum("otlp_grpc_port");
		values[1] = CStringGetTextDatum(psprintf("%d", restapi_otlp_grpc_port));
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
							 values, nulls);
	}

	return (Datum) 0;
}

/* ----------------------------------------------------------------
 * pg_restapi_endpoints
 *
 * Queries pg_catalog.pg_tables for tables in the configured schema
 * and returns the auto-generated endpoint list.
 * ---------------------------------------------------------------- */
Datum
pg_restapi_endpoints(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	StringInfoData query;
	int			ret;
	uint64		i;
	const char *schema;

	InitMaterializedSRF(fcinfo, 0);

	schema = (restapi_schema && restapi_schema[0]) ? restapi_schema : "public";

	/* Query pg_tables for tables in the configured schema */
	initStringInfo(&query);
	appendStringInfo(&query,
					 "SELECT tablename FROM pg_catalog.pg_tables "
					 "WHERE schemaname = %s ORDER BY tablename",
					 quote_literal_cstr(schema));

	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());

	ret = SPI_execute(query.data, true, 0);

	if (ret != SPI_OK_SELECT)
	{
		PopActiveSnapshot();
		SPI_finish();
		pfree(query.data);
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("pg_restapi: failed to query pg_tables")));
	}

	for (i = 0; i < SPI_processed; i++)
	{
		char	   *tablename;
		char		path_buf[512];
		static const char *methods[] = {"GET", "POST", "PUT", "DELETE"};
		static const char *descs[] = {
			"List rows or get by ID",
			"Insert a new row",
			"Update a row by ID",
			"Delete a row by ID"
		};
		int			m;

		tablename = SPI_getvalue(SPI_tuptable->vals[i],
								SPI_tuptable->tupdesc, 1);
		if (!tablename)
			continue;

		for (m = 0; m < 4; m++)
		{
			Datum	values[3];
			bool	nulls[3] = {false, false, false};

			snprintf(path_buf, sizeof(path_buf), "/api/%s", tablename);

			values[0] = CStringGetTextDatum(methods[m]);
			values[1] = CStringGetTextDatum(path_buf);
			values[2] = CStringGetTextDatum(descs[m]);

			tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc,
								 values, nulls);
		}
	}

	PopActiveSnapshot();
	SPI_finish();
	pfree(query.data);

	return (Datum) 0;
}
