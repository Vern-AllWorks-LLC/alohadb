/*-------------------------------------------------------------------------
 *
 * restapi_rpc.c
 *	  Function-call ("RPC") API and authentication for pg_restapi.
 *
 *	  POST /rpc/<function> calls a SQL function with the JSON request body
 *	  as named arguments:
 *
 *	    POST /rpc/graph_cypher  {"graph": "g", "query": "MATCH (n) RETURN n.name AS name"}
 *	    ->  SELECT ... FROM graph_cypher(graph => 'g', query => 'MATCH ...')
 *
 *	  Only functions in the schemas listed in pg_restapi.rpc_schemas are
 *	  reachable (empty, the default, disables the API), and only those the
 *	  request's role may EXECUTE.  An overloaded name is resolved by the
 *	  argument names: the body's keys must all be input argument names of
 *	  exactly one overload, which must get every argument without a default.
 *	  JSON values are converted to the argument types with jsonb_to_record()
 *	  (JSON arrays become SQL arrays, objects stay jsonb, strings go through
 *	  the type's input function).  Set-returning functions answer with a JSON
 *	  array (rows as objects), others with the JSON value; void with null.
 *	  GET /rpc lists the callable functions with their arguments.
 *
 *	  Authentication (shared by all endpoints), first match (the "apikey"
 *	  header is used when there is no Authorization bearer token):
 *	    1. "Authorization: Bearer ak_..." naming a live key in
 *	       pg_restapi_api_keys -> that key's role (X-PG-Role is ignored);
 *	       an unknown, expired or revoked ak_ key -> 401;
 *	    2. a JWT (header.payload.signature) when pg_restapi.jwt_secret is
 *	       set -> verified (HS256, exp/nbf/aud), role from its "role" claim
 *	       (must be in pg_restapi.jwt_roles), claims exposed as
 *	       request.jwt.claims; invalid -> 401;
 *	    3. pg_restapi.api_token set -> the bearer token must equal it (401);
 *	       otherwise any other token that is not a JWT -> 401;
 *	    4. X-PG-Role (must be in pg_restapi.allowed_roles) or
 *	       pg_restapi.default_role; with neither -> 403.
 *	  Requests never run as a superuser role.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_rpc.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/varlena.h"

#include "pg_restapi.h"

#define API_KEY_PREFIX "ak_"

/* ----------------------------------------------------------------
 * Error responses with SQL error details
 * ---------------------------------------------------------------- */

static int
http_status_for_sqlstate(int sqlerrcode)
{
	const char *state = unpack_sql_state(sqlerrcode);

	if (strcmp(state, "42501") == 0)	/* insufficient privilege */
		return 403;
	if (strcmp(state, "42883") == 0 ||	/* undefined function */
		strcmp(state, "P0002") == 0)	/* no data found */
		return 404;
	if (strncmp(state, "22", 2) == 0 ||	/* data exception */
		strncmp(state, "23", 2) == 0 ||	/* integrity violation */
		strncmp(state, "42", 2) == 0 ||	/* syntax error or access rule (e.g. a
										 * Cypher query the caller wrote) */
		strncmp(state, "2B", 2) == 0 ||	/* dependent objects still exist */
		strcmp(state, "0A000") == 0 ||	/* feature not supported */
		strcmp(state, "P0001") == 0)	/* RAISE EXCEPTION in a function */
		return 400;
	if (strncmp(state, "40", 2) == 0 || strncmp(state, "53", 2) == 0 ||
		strncmp(state, "57", 2) == 0 || strcmp(state, "55P03") == 0)
		return 503;
	return 500;
}

RestApiResponse *
restapi_error_from_edata(ErrorData *edata)
{
	StringInfoData buf;
	RestApiResponse *resp = palloc0(sizeof(RestApiResponse));
	int			status = http_status_for_sqlstate(edata->sqlerrcode);

	initStringInfo(&buf);
	appendStringInfoString(&buf, "{\"error\": ");
	escape_json(&buf, status == 500 ? "internal error" : (edata->message ? edata->message : "error"));
	appendStringInfoString(&buf, ", \"sqlstate\": ");
	escape_json(&buf, unpack_sql_state(edata->sqlerrcode));
	if (status != 500 && edata->detail)
	{
		appendStringInfoString(&buf, ", \"detail\": ");
		escape_json(&buf, edata->detail);
	}
	if (status != 500 && edata->hint)
	{
		appendStringInfoString(&buf, ", \"hint\": ");
		escape_json(&buf, edata->hint);
	}
	appendStringInfoChar(&buf, '}');
	resp->status_code = status;
	resp->body = buf.data;
	resp->body_len = buf.len;
	return resp;
}

/* ----------------------------------------------------------------
 * Authentication
 * ---------------------------------------------------------------- */

/* The bearer token of an Authorization header, or NULL. */
static const char *
bearer_token(const char *authorization)
{
	const char *t = authorization;

	if (pg_strncasecmp(t, "Bearer ", 7) != 0)
		return NULL;
	t += 7;
	while (*t == ' ')
		t++;
	return *t ? t : NULL;
}

/* header.payload.signature with base64url parts */
static bool
looks_like_jwt(const char *t)
{
	int			dots = 0;

	for (; *t; t++)
	{
		if (*t == '.')
			dots++;
		else if (!(isalnum((unsigned char) *t) || *t == '-' || *t == '_'))
			return false;
	}
	return dots == 2;
}

/* Is name listed in pg_restapi.allowed_roles? (default_role always is) */
static bool
role_is_allowed(const char *name)
{
	char	   *raw;
	List	   *names;
	ListCell   *lc;
	bool		found = false;

	if (restapi_default_role && strcmp(name, restapi_default_role) == 0)
		return true;
	if (restapi_allowed_roles == NULL || restapi_allowed_roles[0] == '\0')
		return false;

	raw = pstrdup(restapi_allowed_roles);
	if (!SplitGUCList(raw, ',', &names))
		return false;
	foreach(lc, names)
	{
		if (strcmp((char *) lfirst(lc), name) == 0)
		{
			found = true;
			break;
		}
	}
	list_free(names);
	pfree(raw);
	return found;
}

/*
 * Look up an ak_ key; returns its role (palloc'd) or NULL.  Keys live in
 * pg_restapi_api_keys of the pg_restapi extension in this database (1.1+).
 *
 * last_used_at is refreshed at most once a minute per key, and never waits
 * for another request doing it (SKIP LOCKED): updating it on every request
 * held the key's row lock until commit, so all requests with one key ran
 * one at a time across the HTTP workers, and every read paid for a WAL
 * flush.
 */
static char *
api_key_role(const char *key)
{
	Oid			argtypes[1] = {TEXTOID};
	Datum		values[1];
	char	   *sql;
	char	   *nsp = NULL;
	char	   *role = NULL;
	bool		stale;
	bool		isnull;
	int			ret;

	ret = SPI_execute("SELECT n.nspname FROM pg_catalog.pg_extension e "
					  "JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace "
					  "WHERE e.extname = 'pg_restapi' "
					  "AND pg_catalog.to_regclass(pg_catalog.quote_ident(n.nspname) || '.pg_restapi_api_keys') IS NOT NULL",
					  true, 1);
	if (ret != SPI_OK_SELECT || SPI_processed == 0)
		return NULL;
	nsp = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);

	sql = psprintf("SELECT k.role, k.last_used_at IS NULL OR "
				   "k.last_used_at < pg_catalog.now() - interval '1 minute' "
				   "FROM %s.pg_restapi_api_keys k "
				   "WHERE k.key_hash = pg_catalog.sha256(pg_catalog.convert_to($1, 'UTF8')) "
				   "AND k.revoked_at IS NULL "
				   "AND (k.expires_at IS NULL OR k.expires_at > pg_catalog.now())",
				   quote_identifier(nsp));
	values[0] = CStringGetTextDatum(key);
	ret = SPI_execute_with_args(sql, 1, argtypes, values, NULL, false, 1);
	if (ret != SPI_OK_SELECT || SPI_processed != 1)
		return NULL;
	role = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	stale = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
	if (stale && !isnull)
	{
		sql = psprintf("UPDATE %s.pg_restapi_api_keys k SET last_used_at = pg_catalog.now() "
					   "WHERE k.id = (SELECT id FROM %s.pg_restapi_api_keys "
					   "WHERE key_hash = pg_catalog.sha256(pg_catalog.convert_to($1, 'UTF8')) "
					   "FOR UPDATE SKIP LOCKED)",
					   quote_identifier(nsp), quote_identifier(nsp));
		(void) SPI_execute_with_args(sql, 1, argtypes, values, NULL, false, 0);
	}
	return role;
}

/*
 * restapi_authenticate
 *		Pick the role for a request (see the file header) and switch to it
 *		with SET LOCAL ROLE.  Needs SPI and a transaction.  Returns NULL on
 *		success, else the error response.
 */
RestApiResponse *
restapi_authenticate(RestApiRequest *req, const char *what)
{
	const char *token = bearer_token(req->authorization);
	char	   *role = NULL;
	char	   *claims = NULL;
	char	   *cmd;

	/* Client libraries send the anon/service key as "apikey" and the user
	 * session as "Authorization: Bearer"; the latter wins when present. */
	if (token == NULL && req->apikey[0] != '\0')
		token = req->apikey;

	if (token && strncmp(token, API_KEY_PREFIX, strlen(API_KEY_PREFIX)) == 0)
	{
		role = api_key_role(token);
		if (role == NULL)
			return restapi_error_response(401, "invalid, expired or revoked API key");
	}
	else if (token && looks_like_jwt(token) && restapi_jwt_configured())
	{
		const char *err;

		if (!restapi_jwt_verify(token, &role, &claims, &err))
			return restapi_error_response(401, err);
	}
	else
	{
		if (restapi_api_token && restapi_api_token[0] != '\0')
		{
			if (!restapi_bearer_ok(req->authorization, restapi_api_token))
				return restapi_error_response(401, "missing or invalid bearer token");
		}
		else if (token && !looks_like_jwt(token))
		{
			/*
			 * A token that is neither an API key, a JWT nor the configured
			 * api_token cannot be checked: refuse it rather than silently
			 * serving the request as the default role.
			 */
			return restapi_error_response(401, "invalid bearer token");
		}

		if (req->role[0] != '\0')
		{
			if (!role_is_allowed(req->role))
				return restapi_error_response(403, "role not allowed (see pg_restapi.allowed_roles)");
			role = req->role;
		}
		else if (restapi_default_role && restapi_default_role[0] != '\0')
			role = restapi_default_role;
		else
			return restapi_error_response(403,
										  psprintf("%s disabled: set pg_restapi.default_role or use an API key", what));
	}

	cmd = psprintf("SET LOCAL ROLE %s", quote_identifier(role));
	if (SPI_execute(cmd, false, 0) != SPI_OK_UTILITY)
		return restapi_error_response(500, "failed to set role");
	if (superuser())
		return restapi_error_response(403, "refusing to serve requests as a superuser role");
	strlcpy(req->role, role, NAMEDATALEN);
	restapi_set_request_claims(claims);
	return NULL;
}

/*
 * Make the JWT claims visible to SQL for the rest of the transaction,
 * as request.jwt.claims (JSON) and request.jwt.claim.sub /
 * .role / .email.  Without a JWT they are set to empty values, so a policy
 * can never see claims left over from another request.
 */
void
restapi_set_request_claims(const char *claims)
{
	Oid			argtypes[1] = {TEXTOID};
	Datum		values[1];

	values[0] = CStringGetTextDatum(claims ? claims : "{}");
	if (SPI_execute_with_args(
							  "SELECT pg_catalog.set_config('request.jwt.claims', $1, true), "
							  "pg_catalog.set_config('request.jwt.claim.sub', COALESCE($1::jsonb ->> 'sub', ''), true), "
							  "pg_catalog.set_config('request.jwt.claim.role', COALESCE($1::jsonb ->> 'role', ''), true), "
							  "pg_catalog.set_config('request.jwt.claim.email', COALESCE($1::jsonb ->> 'email', ''), true)",
							  1, argtypes, values, NULL, false, 1) != SPI_OK_SELECT)
		elog(ERROR, "could not set request.jwt.claims");
}

/* ----------------------------------------------------------------
 * RPC
 * ---------------------------------------------------------------- */

static bool
valid_ident(const char *s)
{
	if (*s == '\0' || strlen(s) >= NAMEDATALEN)
		return false;
	for (; *s; s++)
		if (!(isalnum((unsigned char) *s) || *s == '_'))
			return false;
	return true;
}

/* pg_restapi.rpc_schemas as a SQL text[] literal, or NULL if empty */
static char *
rpc_schema_array(void)
{
	char	   *raw;
	List	   *names;
	ListCell   *lc;
	StringInfoData buf;

	if (restapi_rpc_schemas == NULL || restapi_rpc_schemas[0] == '\0')
		return NULL;
	raw = pstrdup(restapi_rpc_schemas);
	if (!SplitIdentifierString(raw, ',', &names) || names == NIL)
		return NULL;
	initStringInfo(&buf);
	appendStringInfoChar(&buf, '{');
	foreach(lc, names)
	{
		const char *n = (const char *) lfirst(lc);

		if (lc != list_head(names))
			appendStringInfoChar(&buf, ',');
		appendStringInfoChar(&buf, '"');
		for (; *n; n++)
		{
			if (*n == '"' || *n == '\\')
				appendStringInfoChar(&buf, '\\');
			appendStringInfoChar(&buf, *n);
		}
		appendStringInfoChar(&buf, '"');
	}
	appendStringInfoChar(&buf, '}');
	return buf.data;
}

/*
 * Candidate functions: name, schema, oid, retset, rettype, input argument
 * names and types (as formatted type names), number of defaults.
 */
#define RPC_CANDIDATES_SQL \
	"SELECT p.oid, n.nspname, p.proretset, p.prorettype, p.pronargdefaults, " \
	"  ARRAY(SELECT COALESCE(a.name, '') FROM ROWS FROM (" \
	"        pg_catalog.unnest(COALESCE(p.proallargtypes, p.proargtypes::oid[])), " \
	"        pg_catalog.unnest(COALESCE(p.proargmodes, pg_catalog.array_fill('i'::\"char\", ARRAY[p.pronargs]))), " \
	"        pg_catalog.unnest(COALESCE(p.proargnames, pg_catalog.array_fill(''::text, ARRAY[COALESCE(pg_catalog.cardinality(p.proallargtypes), p.pronargs)])))) " \
	"        WITH ORDINALITY AS a(typ, mode, name, ord) WHERE a.mode IN ('i', 'b', 'v') ORDER BY a.ord) AS names, " \
	"  ARRAY(SELECT pg_catalog.format_type(a.typ, NULL) FROM ROWS FROM (" \
	"        pg_catalog.unnest(COALESCE(p.proallargtypes, p.proargtypes::oid[])), " \
	"        pg_catalog.unnest(COALESCE(p.proargmodes, pg_catalog.array_fill('i'::\"char\", ARRAY[p.pronargs])))) " \
	"        WITH ORDINALITY AS a(typ, mode, ord) WHERE a.mode IN ('i', 'b', 'v') ORDER BY a.ord) AS types " \
	"FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace " \
	"WHERE p.prokind = 'f' AND n.nspname = ANY ($1::text[]) " \
	"  AND pg_catalog.has_function_privilege(p.oid, 'EXECUTE') " \
	"  AND p.proname !~ '^_' AND p.proname !~ '__' "

static RestApiResponse *
json_ok(const char *json)
{
	RestApiResponse *resp = palloc0(sizeof(RestApiResponse));

	resp->status_code = 200;
	resp->body = pstrdup(json ? json : "null");
	resp->body_len = strlen(resp->body);
	return resp;
}

/* GET /rpc: [{schema, name, args: [{name, type, required}], returns, set, description}] */
static RestApiResponse *
rpc_list(const char *schemas)
{
	Oid			argtypes[1] = {TEXTOID};
	Datum		values[1];
	char	   *sql;
	int			ret;

	sql = psprintf("SELECT COALESCE(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object("
				   "'schema', c.nspname, 'name', p.proname, "
				   "'args', (SELECT COALESCE(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object("
				   "    'name', x.name, 'type', x.type, "
				   "    'required', x.ord <= pg_catalog.cardinality(c.names) - c.pronargdefaults) ORDER BY x.ord), '[]') "
				   "  FROM ROWS FROM (pg_catalog.unnest(c.names), pg_catalog.unnest(c.types)) WITH ORDINALITY AS x(name, type, ord)), "
				   "'returns', pg_catalog.format_type(c.prorettype, NULL), 'set', c.proretset, "
				   "'description', pg_catalog.obj_description(c.oid, 'pg_proc')) "
				   "ORDER BY c.nspname, p.proname, c.oid), '[]')::text "
				   "FROM (" RPC_CANDIDATES_SQL ") c JOIN pg_catalog.pg_proc p ON p.oid = c.oid");
	values[0] = CStringGetTextDatum(schemas);
	ret = SPI_execute_with_args(sql, 1, argtypes, values, NULL, true, 1);
	if (ret != SPI_OK_SELECT || SPI_processed != 1)
		return restapi_error_response(500, "could not list functions");
	return json_ok(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1));
}

/* Parse a text[] value into a List of C strings. */
static List *
text_array_to_list(Datum d)
{
	ArrayType  *arr = DatumGetArrayTypeP(d);
	Datum	   *elems;
	bool	   *nulls;
	int			n;
	List	   *result = NIL;

	deconstruct_array_builtin(arr, TEXTOID, &elems, &nulls, &n);
	for (int i = 0; i < n; i++)
		result = lappend(result, nulls[i] ? pstrdup("") : TextDatumGetCString(elems[i]));
	return result;
}

static bool
list_has_str(List *l, const char *s)
{
	ListCell   *lc;

	foreach(lc, l)
		if (strcmp((char *) lfirst(lc), s) == 0)
			return true;
	return false;
}

typedef struct RpcFunc
{
	char	   *schema;
	bool		retset;
	Oid			rettype;
	List	   *names;
	List	   *types;
} RpcFunc;

static RestApiResponse *
rpc_call(const char *schemas, const char *fname, const char *body)
{
	Oid			argtypes[2] = {TEXTOID, TEXTOID};
	Datum		values[2];
	List	   *keys = NIL;
	char	   *sql;
	int			ret;
	int			nmatch = 0;
	RpcFunc		f = {0};
	StringInfoData q;
	StringInfoData cols;
	StringInfoData callargs;
	ListCell   *ln,
			   *lt;
	const char *jbody = (body && body[0]) ? body : "{}";

	/* request body: a JSON object; its keys are the argument names */
	values[0] = CStringGetTextDatum(jbody);
	ret = SPI_execute_with_args("SELECT pg_catalog.jsonb_typeof($1::jsonb) = 'object', "
								"ARRAY(SELECT pg_catalog.jsonb_object_keys(CASE WHEN pg_catalog.jsonb_typeof($1::jsonb) = 'object' THEN $1::jsonb ELSE '{}' END))",
								1, argtypes, values, NULL, true, 1);
	if (ret != SPI_OK_SELECT || SPI_processed != 1)
		return restapi_error_response(400, "request body must be a JSON object");
	{
		bool		isnull;
		Datum		isobj = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);

		if (isnull || !DatumGetBool(isobj))
			return restapi_error_response(400, "request body must be a JSON object of named arguments");
		keys = text_array_to_list(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
	}

	/* overload resolution by argument names */
	sql = psprintf(RPC_CANDIDATES_SQL " AND p.proname = $2");
	values[0] = CStringGetTextDatum(schemas);
	values[1] = CStringGetTextDatum(fname);
	ret = SPI_execute_with_args(sql, 2, argtypes, values, NULL, true, 0);
	if (ret != SPI_OK_SELECT)
		return restapi_error_response(500, "function lookup failed");
	if (SPI_processed == 0)
		return restapi_error_response(404, psprintf("function \"%s\" not found or not executable "
													"(see pg_restapi.rpc_schemas)", fname));
	for (uint64 i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	td = SPI_tuptable->tupdesc;
		bool		isnull;
		List	   *names = text_array_to_list(SPI_getbinval(tup, td, 6, &isnull));
		List	   *types = text_array_to_list(SPI_getbinval(tup, td, 7, &isnull));
		int			ndefaults = DatumGetInt16(SPI_getbinval(tup, td, 5, &isnull));
		int			nrequired = list_length(names) - ndefaults;
		bool		ok = true;
		ListCell   *lc;
		int			pos = 0;

		foreach(lc, keys)
			if (!list_has_str(names, (char *) lfirst(lc)))
				ok = false;
		foreach(lc, names)
		{
			char	   *n = (char *) lfirst(lc);

			if (n[0] == '\0')
				ok = false;		/* unnamed input argument: not callable by name */
			else if (pos < nrequired && !list_has_str(keys, n))
				ok = false;
			pos++;
		}
		if (!ok)
			continue;
		nmatch++;
		f.schema = SPI_getvalue(tup, td, 2);
		f.retset = DatumGetBool(SPI_getbinval(tup, td, 3, &isnull));
		f.rettype = DatumGetObjectId(SPI_getbinval(tup, td, 4, &isnull));
		f.names = names;
		f.types = types;
	}
	if (nmatch == 0)
		return restapi_error_response(400, psprintf("no version of \"%s\" takes these arguments "
													"(unknown or missing argument names; see GET /rpc)", fname));
	if (nmatch > 1)
		return restapi_error_response(400, psprintf("call to \"%s\" is ambiguous; pass more arguments", fname));

	/* SELECT ... FROM jsonb_to_record($1) AS a(k type, ...), LATERAL fn(k => a.k, ...) r */
	initStringInfo(&cols);
	initStringInfo(&callargs);
	forboth(ln, f.names, lt, f.types)
	{
		char	   *n = (char *) lfirst(ln);

		if (!list_has_str(keys, n))
			continue;
		if (cols.len > 0)
		{
			appendStringInfoString(&cols, ", ");
			appendStringInfoString(&callargs, ", ");
		}
		appendStringInfo(&cols, "%s %s", quote_identifier(n), (char *) lfirst(lt));
		appendStringInfo(&callargs, "%s => a.%s", quote_identifier(n), quote_identifier(n));
	}

	initStringInfo(&q);
	if (f.retset)
		appendStringInfoString(&q, "SELECT COALESCE(pg_catalog.jsonb_agg(pg_catalog.to_jsonb(r)), '[]')::text FROM ");
	else if (f.rettype == VOIDOID)
		appendStringInfoString(&q, "SELECT 'null'::text FROM ");
	else
		appendStringInfoString(&q, "SELECT pg_catalog.to_jsonb(r)::text FROM ");
	if (cols.len > 0)
		appendStringInfo(&q, "pg_catalog.jsonb_to_record($1::jsonb) AS a(%s), ", cols.data);
	appendStringInfo(&q, "LATERAL %s.%s(%s) AS r",
					 quote_identifier(f.schema), quote_identifier(fname), callargs.data);

	values[0] = CStringGetTextDatum(jbody);
	ret = SPI_execute_with_args(q.data, cols.len > 0 ? 1 : 0, argtypes, values, NULL, false, 0);
	if (ret != SPI_OK_SELECT)
		return restapi_error_response(500, "function call failed");
	if (SPI_processed == 0)
		return json_ok(f.retset ? "[]" : "null");
	return json_ok(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1));
}

/* ----------------------------------------------------------------
 * restapi_handle_rpc
 *
 * Handle /rpc and /rpc/<function>.  Runs outside any transaction and
 * starts its own; the response is allocated in resp_cxt.
 * ---------------------------------------------------------------- */
RestApiResponse *
restapi_handle_rpc(RestApiRequest *req, MemoryContext resp_cxt)
{
	char	   *schemas;
	const char *fname = NULL;
	RestApiResponse *volatile resp = NULL;
	ErrorData  *volatile edata = NULL;

	MemoryContextSwitchTo(resp_cxt);

	schemas = rpc_schema_array();
	if (schemas == NULL)
		return restapi_error_response(404, "RPC API disabled: set pg_restapi.rpc_schemas");

	if (strcmp(req->path, "/rpc") == 0 || strcmp(req->path, "/rpc/") == 0)
	{
		if (strcmp(req->method, "GET") != 0)
			return restapi_error_response(405, "use GET /rpc to list functions");
	}
	else
	{
		fname = req->path + strlen("/rpc/");
		if (!valid_ident(fname))
			return restapi_error_response(400, "invalid function name: letters, digits and underscore only");
		if (strcmp(req->method, "POST") != 0)
			return restapi_error_response(405, "use POST to call a function");
	}

	PG_TRY();
	{
		RestApiResponse *r;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, "pg_restapi: RPC");

		r = restapi_authenticate(req, "RPC API");
		if (r == NULL)
			r = fname ? rpc_call(schemas, fname, req->body) : rpc_list(schemas);

		MemoryContextSwitchTo(resp_cxt);
		resp = palloc0(sizeof(RestApiResponse));
		resp->status_code = r->status_code;
		resp->content_type = r->content_type;
		resp->body = r->body ? restapi_memdup(r->body, r->body_len) : NULL;
		resp->body_len = r->body_len;

		PopActiveSnapshot();
		SPI_finish();
		if (resp->status_code >= 400)
			AbortCurrentTransaction();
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
					(errmsg("pg_restapi: RPC %s failed: %s", fname ? fname : "list",
							edata->message ? edata->message : "error")));
	}
	return resp;
}

/* ----------------------------------------------------------------
 * pg_restapi_rpc(function_name text, args jsonb) RETURNS jsonb
 *
 * The RPC API from SQL, as the current role.
 * ---------------------------------------------------------------- */
PG_FUNCTION_INFO_V1(pg_restapi_rpc);

Datum
pg_restapi_rpc(PG_FUNCTION_ARGS)
{
	char	   *fname = text_to_cstring(PG_GETARG_TEXT_PP(0));
	char	   *args = PG_ARGISNULL(1) ? pstrdup("{}") : DatumGetCString(DirectFunctionCall1(jsonb_out, PG_GETARG_DATUM(1)));
	char	   *schemas = rpc_schema_array();
	RestApiResponse *r;
	char	   *result;

	if (schemas == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("RPC API disabled: set pg_restapi.rpc_schemas")));
	if (!valid_ident(fname))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid function name: letters, digits and underscore only")));

	SPI_connect();
	r = rpc_call(schemas, fname, args);
	if (r->status_code >= 400)
	{
		/* the response body is {"error": "..."}: report the message itself */
		Jsonb	   *jb = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(r->body)));
		JsonbValue	k;
		JsonbValue *v;
		char	   *msg = r->body;

		k.type = jbvString;
		k.val.string.val = "error";
		k.val.string.len = 5;
		v = findJsonbValueFromContainer(&jb->root, JB_FOBJECT, &k);
		if (v && v->type == jbvString)
			msg = pnstrdup(v->val.string.val, v->val.string.len);
		ereport(ERROR,
				(errcode(r->status_code == 404 ? ERRCODE_UNDEFINED_FUNCTION : ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("%s", msg)));
	}
	result = SPI_palloc(r->body_len + 1);
	memcpy(result, r->body, r->body_len);
	result[r->body_len] = '\0';
	SPI_finish();
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result)));
}
