/*-------------------------------------------------------------------------
 *
 * restapi_postgrest.c
 *	  PostgREST-compatible REST API at /rest/v1 (for supabase-js /
 *	  postgrest-js and supabase-py).
 *
 *	  Implemented from PostgREST's public documentation and the requests
 *	  the official clients send; no PostgREST or postgrest-js code was
 *	  used.  The URL syntax, headers, status codes and JSON shapes match
 *	  PostgREST v12 so unmodified clients work.
 *
 *	    GET/HEAD  /rest/v1/                OpenAPI (Swagger 2.0) description
 *	    GET/HEAD  /rest/v1/<table|view>    read (select=, filters, order=, ...)
 *	    POST      /rest/v1/<table|view>    insert / upsert
 *	    PATCH     /rest/v1/<table|view>    update rows matching the filters
 *	    PUT       /rest/v1/<table|view>    single-row upsert by primary key
 *	    DELETE    /rest/v1/<table|view>    delete rows matching the filters
 *	    POST      /rest/v1/rpc/<function>  call (JSON object of named args)
 *	    GET/HEAD  /rest/v1/rpc/<function>  call in a read-only transaction
 *
 *	  Each request is one transaction, run as the role chosen by
 *	  restapi_authenticate() (API key, JWT, X-PG-Role or default role), so
 *	  privileges and row-level security apply.  Only relations and
 *	  functions of the schemas in pg_restapi.rest_schemas are reachable;
 *	  Accept-Profile (reads) / Content-Profile (writes) pick one.
 *
 *	  The URL is parsed into trees (restapi_pgrst_parse.c); this file
 *	  turns them into a single SQL statement per request where possible,
 *	  with every identifier double-quoted and every value passed as a
 *	  query parameter whose type PostgreSQL infers from its context (like
 *	  an untyped libpq parameter), and json_agg() building the response in
 *	  the database.
 *
 * Copyright (c) 2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_postgrest.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/miscnodes.h"
#include "nodes/params.h"
#include "parser/parse_param.h"
#include "pgstat.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/snapmgr.h"
#include "utils/varlena.h"

#include "pg_restapi.h"
#include "restapi_pgrst.h"

/* ----------------------------------------------------------------
 * Request context
 * ---------------------------------------------------------------- */

typedef struct RelLink RelLink;

/* one select level: the root relation or an embedded resource */
typedef struct QNode
{
	char	   *key;			/* output key */
	char	   *name;			/* name as written in select= */
	PgrstItem  *item;			/* select item (NULL for the root) */
	Oid			relid;			/* relation (InvalidOid: not embeddable) */
	char	   *relname;
	int			nitems;
	PgrstItem  *items;
	int			nchildren;
	struct QNode **children;	/* one per EMBED / SPREAD item, in order */
	List	   *conds;			/* PgrstCond *, AND'ed */
	PgrstOrder *orders;
	int			norders;
	long		limit;			/* -1 if none */
	long		offset;			/* -1 if none */
	/* relationship to the parent (children only) */
	RelLink    *link;
	bool		to_one;
	bool		inner;
	bool		spread;
	int			nullfilter;		/* parent filter: 0 none, 1 is.null, 2 not.is.null */
} QNode;

struct RelLink
{
	char		kind;			/* 'm' many-to-one, 'o' one-to-many, 'n' many-to-many,
								 * 'c' computed (function) */
	char	   *conname;
	Oid			target;
	char	   *tname;
	int			ncols;
	char	  **cols;			/* columns of the current relation */
	char	  **tcols;			/* matching columns of the target */
	bool		uniq;			/* o2m with unique FK columns: one-to-one */
	Oid			jrel;			/* m2m: junction table */
	char	   *jname;
	char	  **jcols1;			/* junction columns -> current */
	char	  **jcols2;			/* junction columns -> target */
	char	   *conname2;
	char	   *fname;			/* computed: function */
	bool		retset;
	bool		by_column;		/* matched by FK column name */
};

typedef struct Ctx
{
	RestApiRequest *req;
	const char *method;
	bool		is_read;		/* GET / HEAD */
	bool		is_head;
	char	   *schema;
	List	   *schemas;
	PgrstPrefer prefer;
	StringInfoData applied;		/* Preference-Applied */
	PgrstParam *params;
	int			nparams;
	bool		singular;		/* Accept: application/vnd.pgrst.object+json */
	bool		csv;			/* Accept: text/csv */
	bool		strip_nulls;	/* Accept: ...;nulls=stripped */
	/* SQL parameters */
	char	  **pvals;
	int			npvals;
	int			pcap;
	int			nalias;
	char	   *ra;				/* alias of the root relation (quoted) */
	StringInfoData hdrs;		/* extra response headers */
	RestApiResponse *err;		/* first error */
	bool		rollback;
} Ctx;

/* alias of the root relation: its name (as in PostgREST's error messages) */
#define ALIAS_ROOT (c->ra)

/* let browser clients read the PostgREST response headers */
#define EXPOSE_HEADERS \
	"Access-Control-Expose-Headers: Content-Range, Content-Profile, Location, " \
	"Preference-Applied, Range-Unit\r\n"

/* ----------------------------------------------------------------
 * Responses
 * ---------------------------------------------------------------- */

static void
append_json_or_null(StringInfo b, const char *s)
{
	if (s)
		escape_json(b, s);
	else
		appendStringInfoString(b, "null");
}

static RestApiResponse *
pgrst_error(int status, const char *code, const char *message,
			const char *details, const char *hint)
{
	StringInfoData b;
	RestApiResponse *r = palloc0(sizeof(RestApiResponse));

	initStringInfo(&b);
	appendStringInfoString(&b, "{\"code\":");
	append_json_or_null(&b, code);
	appendStringInfoString(&b, ",\"details\":");
	append_json_or_null(&b, details);
	appendStringInfoString(&b, ",\"hint\":");
	append_json_or_null(&b, hint);
	appendStringInfoString(&b, ",\"message\":");
	append_json_or_null(&b, message);
	appendStringInfoChar(&b, '}');
	r->status_code = status;
	r->body = b.data;
	r->body_len = b.len;
	return r;
}

static bool
fail(Ctx *c, int status, const char *code, const char *message,
	 const char *details, const char *hint)
{
	if (c->err == NULL)
		c->err = pgrst_error(status, code, message, details, hint);
	return false;
}

static bool
fail_parse(Ctx *c, const char *what, const char *input, const char *details)
{
	return fail(c, 400, "PGRST100",
				psprintf("\"failed to parse %s (%s)\"", what, input), details, NULL);
}

/* HTTP status for a SQLSTATE, as PostgREST documents it */
static int
status_for_sqlstate(const char *s, bool anon)
{
	if (strcmp(s, "42501") == 0)
		return anon ? 401 : 403;
	if (strcmp(s, "23503") == 0 || strcmp(s, "23505") == 0)
		return 409;
	if (strcmp(s, "25006") == 0)
		return 405;
	if (strcmp(s, "42883") == 0 || strcmp(s, "42P01") == 0)
		return 404;
	if (strcmp(s, "42P17") == 0 || strcmp(s, "P0001") == 0)
		return strcmp(s, "P0001") == 0 ? 400 : 500;
	if (strncmp(s, "08", 2) == 0 || strncmp(s, "53", 2) == 0)
		return 503;
	if (strncmp(s, "0L", 2) == 0 || strncmp(s, "0P", 2) == 0 ||
		strncmp(s, "28", 2) == 0)
		return 403;
	if (strncmp(s, "54", 2) == 0)
		return 413;
	if (strncmp(s, "09", 2) == 0 || strncmp(s, "25", 2) == 0 ||
		strncmp(s, "2D", 2) == 0 || strncmp(s, "38", 2) == 0 ||
		strncmp(s, "39", 2) == 0 || strncmp(s, "3B", 2) == 0 ||
		strncmp(s, "40", 2) == 0 || strncmp(s, "55", 2) == 0 ||
		strncmp(s, "57", 2) == 0 || strncmp(s, "58", 2) == 0 ||
		strncmp(s, "F0", 2) == 0 || strncmp(s, "HV", 2) == 0 ||
		strncmp(s, "P0", 2) == 0 || strncmp(s, "XX", 2) == 0)
		return 500;
	return 400;
}

/* a string member of a JSON object (jsonb text), or NULL */
static char *
json_member(const char *json, const char *key)
{
	Datum		d;
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Jsonb	   *jb;
	JsonbValue *v;

	if (json == NULL ||
		!DirectInputFunctionCallSafe(jsonb_in, (char *) json, InvalidOid, -1,
									 (Node *) &escontext, &d))
		return NULL;
	jb = DatumGetJsonbP(d);
	if (!JB_ROOT_IS_OBJECT(jb))
		return NULL;
	v = getKeyJsonValueFromContainer(&jb->root, key, strlen(key), NULL);
	if (v == NULL)
		return NULL;
	if (v->type == jbvString)
		return pnstrdup(v->val.string.val, v->val.string.len);
	if (v->type == jbvNumeric)
		return DatumGetCString(DirectFunctionCall1(numeric_out, NumericGetDatum(v->val.numeric)));
	if (v->type == jbvBool)
		return pstrdup(v->val.boolean ? "true" : "false");
	if (v->type == jbvNull)
		return NULL;
	{
		/* containers as JSON text */
		Jsonb	   *sub = JsonbValueToJsonb(v);

		return JsonbToCString(NULL, &sub->root, VARSIZE(sub));
	}
}

static bool
header_safe(const char *s)
{
	for (; *s; s++)
		if (*s == '\r' || *s == '\n' || ((unsigned char) *s < 0x20 && *s != '\t'))
			return false;
	return true;
}

/*
 * The response for an error raised while executing SQL.  RAISE ... USING
 * ERRCODE = 'PGRST' carries a JSON message {code, message, details, hint}
 * and a JSON detail {status, headers}.
 */
static RestApiResponse *
error_from_edata(ErrorData *edata, bool anon, StringInfo hdrs)
{
	const char *state = unpack_sql_state(edata->sqlerrcode);

	if (strcmp(state, "PGRST") == 0 && edata->message)
	{
		char	   *st = json_member(edata->detail, "status");
		char	   *hj = json_member(edata->detail, "headers");
		int			status = st ? atoi(st) : 400;
		RestApiResponse *r;

		if (status < 100 || status > 599)
			status = 400;
		r = pgrst_error(status, json_member(edata->message, "code"),
						json_member(edata->message, "message"),
						json_member(edata->message, "details"),
						json_member(edata->message, "hint"));
		if (hj)
		{
			Datum		d;
			ErrorSaveContext escontext = {T_ErrorSaveContext};

			if (DirectInputFunctionCallSafe(jsonb_in, hj, InvalidOid, -1,
											(Node *) &escontext, &d) &&
				JB_ROOT_IS_OBJECT(DatumGetJsonbP(d)))
			{
				Jsonb	   *jb = DatumGetJsonbP(d);
				JsonbIterator *it = JsonbIteratorInit(&jb->root);
				JsonbValue	k,
							v;
				JsonbIteratorToken tok;
				char	   *name = NULL;

				while ((tok = JsonbIteratorNext(&it, &k, true)) != WJB_DONE)
				{
					if (tok == WJB_KEY)
						name = pnstrdup(k.val.string.val, k.val.string.len);
					else if (tok == WJB_VALUE && name && k.type == jbvString)
					{
						char	   *val = pnstrdup(k.val.string.val, k.val.string.len);

						if (header_safe(name) && header_safe(val) && strchr(name, ':') == NULL)
							appendStringInfo(hdrs, "%s: %s\r\n", name, val);
					}
				}
				(void) v;
			}
		}
		return r;
	}
	{
		int			status = status_for_sqlstate(state, anon);
		bool		hide = strncmp(state, "XX", 2) == 0 || strncmp(state, "58", 2) == 0;

		return pgrst_error(status, state,
						   hide ? "internal error" : (edata->message ? edata->message : "error"),
						   hide ? NULL : edata->detail, hide ? NULL : edata->hint);
	}
}

/* ----------------------------------------------------------------
 * SQL building helpers
 * ---------------------------------------------------------------- */

static void
append_qi(StringInfo b, const char *s)
{
	appendStringInfoChar(b, '"');
	for (; *s; s++)
	{
		if (*s == '"')
			appendStringInfoChar(b, '"');
		appendStringInfoChar(b, *s);
	}
	appendStringInfoChar(b, '"');
}

static char *
qi(const char *s)
{
	StringInfoData b;

	initStringInfo(&b);
	append_qi(&b, s);
	return b.data;
}

static char *
qual(const char *schema, const char *name)
{
	return psprintf("%s.%s", qi(schema), qi(name));
}

/* append "$n" for a new parameter with the given value */
static void
add_param(Ctx *c, StringInfo b, const char *val)
{
	if (c->npvals >= c->pcap)
	{
		c->pcap = c->pcap ? c->pcap * 2 : 16;
		c->pvals = c->pvals ? repalloc(c->pvals, c->pcap * sizeof(char *))
			: palloc(c->pcap * sizeof(char *));
	}
	c->pvals[c->npvals++] = pstrdup(val);
	appendStringInfo(b, "$%d", c->npvals);
}

static char *
new_alias(Ctx *c)
{
	return psprintf("\"_pgrst_%d\"", ++c->nalias);
}

/* ----------------------------------------------------------------
 * Running SQL: parameters typed by their context
 * ---------------------------------------------------------------- */

typedef struct VarParams
{
	Oid		   *types;
	int			n;
} VarParams;

static void
pgrst_parser_setup(struct ParseState *pstate, void *arg)
{
	VarParams  *vp = (VarParams *) arg;

	setup_parse_variable_parameters(pstate, &vp->types, &vp->n);
}

/*
 * Run sql with the context's parameters.  Each parameter's type is
 * inferred from where it is used, as for an untyped libpq parameter;
 * the value then goes through that type's input function.  Returns the
 * SPI result code; errors are thrown.
 */
static int
run_sql(Ctx *c, const char *sql, long tcount)
{
	VarParams	vp;
	SPIPrepareOptions popts;
	SPIExecuteOptions eopts;
	SPIPlanPtr	plan;
	ParamListInfo pl = NULL;

	vp.n = c->npvals;
	vp.types = palloc(Max(vp.n, 1) * sizeof(Oid));
	for (int i = 0; i < vp.n; i++)
		vp.types[i] = UNKNOWNOID;

	memset(&popts, 0, sizeof(popts));
	popts.parserSetup = pgrst_parser_setup;
	popts.parserSetupArg = &vp;
	popts.parseMode = RAW_PARSE_DEFAULT;
	plan = SPI_prepare_extended(sql, &popts);
	if (plan == NULL)
		elog(ERROR, "pg_restapi: could not prepare query: %s",
			 SPI_result_code_string(SPI_result));

	if (c->npvals > 0)
	{
		pl = makeParamList(c->npvals);
		for (int i = 0; i < c->npvals; i++)
		{
			Oid			typ = (i < vp.n && OidIsValid(vp.types[i])) ? vp.types[i] : UNKNOWNOID;
			Oid			infunc;
			Oid			ioparam;

			getTypeInputInfo(typ, &infunc, &ioparam);
			pl->params[i].value = OidInputFunctionCall(infunc, c->pvals[i], ioparam, -1);
			pl->params[i].isnull = false;
			pl->params[i].pflags = PARAM_FLAG_CONST;
			pl->params[i].ptype = typ;
		}
	}
	memset(&eopts, 0, sizeof(eopts));
	eopts.params = pl;
	eopts.read_only = false;
	eopts.tcount = tcount;
	return SPI_execute_plan_extended(plan, &eopts);
}

static char *
result_text(int row, int col)
{
	if (SPI_tuptable == NULL || (uint64) row >= SPI_processed)
		return NULL;
	return SPI_getvalue(SPI_tuptable->vals[row], SPI_tuptable->tupdesc, col);
}

static int64
result_int(int row, int col, int64 dflt)
{
	char	   *s = result_text(row, col);

	return s ? strtoll(s, NULL, 10) : dflt;
}

/*
 * Run a catalog query with text parameters.  sql must be a string constant:
 * its plan is prepared once per worker and kept (planning the relationship
 * query costs more than running it).  The queries are fully qualified, so
 * the plans do not depend on the request's search_path.
 */
#define MAX_CACHED_PLANS 8
#define COLUMN_EXISTS_SQL \
	"SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid = $1::pg_catalog.oid " \
	"AND attname = $2 AND attnum > 0 AND NOT attisdropped"
static struct
{
	const char *sql;
	SPIPlanPtr	plan;
}			plan_cache[MAX_CACHED_PLANS];

static int
catalog_query(const char *sql, int nargs, const char **args)
{
	Oid			types[8];
	Datum		vals[8];
	SPIPlanPtr	plan = NULL;
	int			i;

	Assert(nargs <= 8);
	for (i = 0; i < nargs; i++)
	{
		types[i] = TEXTOID;
		vals[i] = CStringGetTextDatum(args[i]);
	}
	for (i = 0; i < MAX_CACHED_PLANS && plan_cache[i].sql; i++)
		if (plan_cache[i].sql == sql)
		{
			plan = plan_cache[i].plan;
			break;
		}
	if (plan == NULL)
	{
		plan = SPI_prepare(sql, nargs, types);
		if (plan == NULL)
			elog(ERROR, "pg_restapi: could not prepare catalog query: %s",
				 SPI_result_code_string(SPI_result));
		if (i < MAX_CACHED_PLANS && SPI_keepplan(plan) == 0)
		{
			plan_cache[i].sql = sql;
			plan_cache[i].plan = plan;
		}
	}
	return SPI_execute_plan(plan, vals, NULL, true, 0);
}

static char **
text_array(HeapTuple tup, TupleDesc td, int col, int *n)
{
	bool		isnull;
	Datum		d = SPI_getbinval(tup, td, col, &isnull);
	Datum	   *elems;
	bool	   *nulls;
	int			cnt;
	char	  **r;

	if (isnull)
	{
		*n = 0;
		return NULL;
	}
	deconstruct_array_builtin(DatumGetArrayTypeP(d), TEXTOID, &elems, &nulls, &cnt);
	r = palloc((cnt + 1) * sizeof(char *));
	for (int i = 0; i < cnt; i++)
		r[i] = nulls[i] ? pstrdup("") : TextDatumGetCString(elems[i]);
	r[cnt] = NULL;
	*n = cnt;
	return r;
}

static bool
str_in(char **arr, int n, const char *s)
{
	for (int i = 0; i < n; i++)
		if (strcmp(arr[i], s) == 0)
			return true;
	return false;
}

/* ----------------------------------------------------------------
 * Catalog lookups
 * ---------------------------------------------------------------- */

typedef struct RelInfo
{
	Oid			oid;
	char		relkind;
	int			ncols;
	char	  **cols;			/* column names in attnum order */
	char	  **types;
	char	  **defaults;		/* default expression or NULL */
	int			npk;
	char	  **pk;
} RelInfo;

static bool
lookup_relation(Ctx *c, const char *name, RelInfo *ri)
{
	const char *args[2] = {c->schema, name};
	HeapTuple	tup;
	TupleDesc	td;
	bool		isnull;

	memset(ri, 0, sizeof(*ri));
	if (catalog_query("SELECT c.oid, c.relkind::text, "
					  "  ARRAY(SELECT a.attname::text FROM pg_catalog.pg_attribute a WHERE a.attrelid = c.oid "
					  "        AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum), "
					  "  ARRAY(SELECT pg_catalog.format_type(a.atttypid, a.atttypmod) FROM pg_catalog.pg_attribute a "
					  "        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum), "
					  "  ARRAY(SELECT COALESCE(CASE WHEN a.attidentity <> '' THEN "
					  "               'pg_catalog.nextval(' || pg_catalog.quote_literal(pg_catalog.pg_get_serial_sequence("
					  "               pg_catalog.quote_ident(n.nspname) || '.' || pg_catalog.quote_ident(c.relname), a.attname)) || '::pg_catalog.regclass)' "
					  "             WHEN a.attgenerated = '' THEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) END, '') "
					  "        FROM pg_catalog.pg_attribute a LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum "
					  "        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum), "
					  "  ARRAY(SELECT a.attname::text FROM pg_catalog.pg_constraint k "
					  "        CROSS JOIN LATERAL pg_catalog.unnest(k.conkey) WITH ORDINALITY AS u(attnum, ord) "
					  "        JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = u.attnum "
					  "        WHERE k.conrelid = c.oid AND k.contype = 'p' ORDER BY u.ord) "
					  "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
					  "WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'v', 'm', 'f', 'p')",
					  2, args) != SPI_OK_SELECT)
		elog(ERROR, "relation lookup failed");
	if (SPI_processed == 0)
		return fail(c, 404, "PGRST205",
					psprintf("Could not find the table '%s.%s' in the schema cache", c->schema, name),
					NULL, NULL);
	tup = SPI_tuptable->vals[0];
	td = SPI_tuptable->tupdesc;
	ri->oid = DatumGetObjectId(SPI_getbinval(tup, td, 1, &isnull));
	ri->relkind = SPI_getvalue(tup, td, 2)[0];
	ri->cols = text_array(tup, td, 3, &ri->ncols);
	{
		int			n;

		ri->types = text_array(tup, td, 4, &n);
		ri->defaults = text_array(tup, td, 5, &n);
		for (int i = 0; i < n; i++)
			if (ri->defaults[i][0] == '\0')
				ri->defaults[i] = NULL;
	}
	ri->pk = text_array(tup, td, 6, &ri->npk);
	return true;
}

/* columns as "a(x, y)" for messages */
static char *
cols_text(const char *rel, char **cols, int n)
{
	StringInfoData b;

	initStringInfo(&b);
	appendStringInfo(&b, "%s(", rel);
	for (int i = 0; i < n; i++)
		appendStringInfo(&b, "%s%s", i ? ", " : "", cols[i]);
	appendStringInfoChar(&b, ')');
	return b.data;
}

static const char *
link_cardinality(RelLink *l)
{
	switch (l->kind)
	{
		case 'm':
			return "many-to-one";
		case 'o':
			return l->uniq ? "one-to-one" : "one-to-many";
		case 'n':
			return "many-to-many";
		default:
			return l->retset ? "one-to-many" : "many-to-one";
	}
}

/*
 * Relationships from relation $1 (in schema $2) to embed name $3, found from
 * foreign keys, and computed relationships (functions taking $1's row
 * type).  A view of the schema takes part in the foreign keys of the table
 * it selects from when it exposes the key columns under their own names
 * (columns matched through the view's dependencies; one level of views).
 *
 * rc: (relation of the schema, base table, column it exposes)
 */
#define EXPOSES(rel, base, arr) \
	"((SELECT pg_catalog.count(*) FROM rc WHERE rc.relid = " rel " AND rc.base = " base \
	"  AND rc.col = ANY (" arr ")) = pg_catalog.cardinality(" arr "))"

#define LINKS_SQL \
	"WITH rc AS (" \
	"  SELECT c.oid AS relid, c.relname::text AS relname, c.oid AS base, a.attname::text AS col " \
	"  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace " \
	"  JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped " \
	"  WHERE n.nspname = $2 AND c.relkind IN ('r', 'p', 'f') " \
	"  UNION " \
	"  SELECT v.oid, v.relname::text, d.refobjid, ba.attname::text " \
	"  FROM pg_catalog.pg_class v JOIN pg_catalog.pg_namespace n ON n.oid = v.relnamespace " \
	"  JOIN pg_catalog.pg_rewrite rw ON rw.ev_class = v.oid " \
	"  JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_rewrite'::pg_catalog.regclass AND d.objid = rw.oid " \
	"       AND d.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass AND d.refobjsubid > 0 AND d.refobjid <> v.oid " \
	"  JOIN pg_catalog.pg_attribute ba ON ba.attrelid = d.refobjid AND ba.attnum = d.refobjsubid " \
	"  JOIN pg_catalog.pg_attribute va ON va.attrelid = v.oid AND va.attname = ba.attname AND NOT va.attisdropped " \
	"  WHERE n.nspname = $2 AND v.relkind IN ('v', 'm')), " \
	"rel AS (SELECT DISTINCT relid, relname, base FROM rc), " \
	"cur AS (SELECT DISTINCT base FROM rc WHERE relid = $1::oid), " \
	"fk AS (SELECT c.oid, c.conname::text AS conname, c.conrelid, c.confrelid, " \
	"    ARRAY(SELECT a.attname::text FROM pg_catalog.unnest(c.conkey) WITH ORDINALITY u(n, o) " \
	"          JOIN pg_catalog.pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = u.n ORDER BY u.o) AS cols, " \
	"    ARRAY(SELECT a.attname::text FROM pg_catalog.unnest(c.confkey) WITH ORDINALITY u(n, o) " \
	"          JOIN pg_catalog.pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = u.n ORDER BY u.o) AS refcols, " \
	"    c.conkey " \
	"  FROM pg_catalog.pg_constraint c WHERE c.contype = 'f' " \
	"    AND (c.conrelid IN (SELECT base FROM cur) OR c.confrelid IN (SELECT base FROM cur) OR c.conrelid IN " \
	"         (SELECT j.conrelid FROM pg_catalog.pg_constraint j WHERE j.contype = 'f' " \
	"          AND j.confrelid IN (SELECT base FROM cur)))) " \
	"SELECT 'm', f.conname, t.relid, t.relname, f.cols, f.refcols, false, 0::oid, '', NULL::text[], NULL::text[], '', '', false " \
	"  FROM fk f JOIN rel t ON t.base = f.confrelid " \
	"  WHERE f.conrelid IN (SELECT base FROM cur) " \
	"    AND " EXPOSES("$1::oid", "f.conrelid", "f.cols") " AND " EXPOSES("t.relid", "f.confrelid", "f.refcols") " " \
	"UNION ALL " \
	"SELECT 'o', f.conname, t.relid, t.relname, f.refcols, f.cols, " \
	"  EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid = f.conrelid AND i.indisunique " \
	"          AND i.indpred IS NULL AND i.indnkeyatts = pg_catalog.cardinality(f.conkey) " \
	"          AND (i.indkey::int2[])[0:i.indnkeyatts - 1] @> f.conkey), " \
	"  0::oid, '', NULL, NULL, '', '', false " \
	"  FROM fk f JOIN rel t ON t.base = f.conrelid " \
	"  WHERE f.confrelid IN (SELECT base FROM cur) " \
	"    AND " EXPOSES("$1::oid", "f.confrelid", "f.refcols") " AND " EXPOSES("t.relid", "f.conrelid", "f.cols") " " \
	"UNION ALL " \
	"SELECT 'n', f2.conname, t.relid, t.relname, f1.refcols, f2.refcols, false, " \
	"  j.relid, j.relname, f1.cols, f2.cols, f1.conname, '', false " \
	"  FROM fk f1 JOIN fk f2 ON f2.conrelid = f1.conrelid AND f2.oid <> f1.oid " \
	"  JOIN rel j ON j.relid = f1.conrelid AND j.base = j.relid JOIN rel t ON t.base = f2.confrelid " \
	"  JOIN pg_catalog.pg_constraint pk ON pk.conrelid = j.relid AND pk.contype = 'p' " \
	"  WHERE f1.confrelid IN (SELECT base FROM cur) AND pk.conkey @> f1.conkey AND pk.conkey @> f2.conkey " \
	"    AND " EXPOSES("$1::oid", "f1.confrelid", "f1.refcols") " AND " EXPOSES("t.relid", "f2.confrelid", "f2.refcols") " " \
	"UNION ALL " \
	"SELECT 'c', '', r.oid, r.relname::text, NULL, NULL, false, 0::oid, '', NULL, NULL, '', p.proname::text, p.proretset " \
	"  FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace " \
	"  JOIN pg_catalog.pg_type t ON t.oid = p.prorettype JOIN pg_catalog.pg_class r ON r.oid = t.typrelid " \
	"  WHERE pn.nspname = $2 AND r.relnamespace = pn.oid AND p.proname = $3 AND p.pronargs = 1 " \
	"  AND p.proargtypes[0] = (SELECT reltype FROM pg_catalog.pg_class WHERE oid = $1::oid)"

static bool
resolve_link(Ctx *c, QNode *parent, QNode *child)
{
	const char *args[3];
	List	   *cands = NIL;
	const char *name = child->item->rel;
	const char *hint = child->item->hint;
	ListCell   *lc;

	if (!OidIsValid(parent->relid))
		return fail(c, 400, "PGRST200",
					psprintf("Could not find a relationship between '%s' and '%s' in the schema cache",
							 parent->relname ? parent->relname : "result", name),
					NULL, NULL);
	args[0] = psprintf("%u", parent->relid);
	args[1] = c->schema;
	args[2] = name;
	if (catalog_query(LINKS_SQL, 3, args) != SPI_OK_SELECT)
		elog(ERROR, "relationship lookup failed");

	for (uint64 i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	td = SPI_tuptable->tupdesc;
		RelLink    *l = palloc0(sizeof(RelLink));
		bool		isnull;
		bool		match = false;
		int			n2;

		l->kind = SPI_getvalue(tup, td, 1)[0];
		l->conname = SPI_getvalue(tup, td, 2);
		l->target = DatumGetObjectId(SPI_getbinval(tup, td, 3, &isnull));
		l->tname = SPI_getvalue(tup, td, 4);
		l->cols = text_array(tup, td, 5, &l->ncols);
		l->tcols = text_array(tup, td, 6, &n2);
		l->uniq = DatumGetBool(SPI_getbinval(tup, td, 7, &isnull));
		l->jrel = DatumGetObjectId(SPI_getbinval(tup, td, 8, &isnull));
		l->jname = SPI_getvalue(tup, td, 9);
		l->jcols1 = text_array(tup, td, 10, &n2);
		l->jcols2 = text_array(tup, td, 11, &n2);
		l->conname2 = SPI_getvalue(tup, td, 12);
		l->fname = SPI_getvalue(tup, td, 13);
		l->retset = DatumGetBool(SPI_getbinval(tup, td, 14, &isnull));

		switch (l->kind)
		{
			case 'm':
				match = strcmp(name, l->tname) == 0 || strcmp(name, l->conname) == 0;
				if (!match && l->ncols == 1 && strcmp(name, l->cols[0]) == 0)
					match = l->by_column = true;
				break;
			case 'o':
				match = strcmp(name, l->tname) == 0 || strcmp(name, l->conname) == 0;
				break;
			case 'n':
				match = strcmp(name, l->tname) == 0;
				break;
			case 'c':
				match = true;	/* selected by function name */
				break;
		}
		if (match && hint)
		{
			switch (l->kind)
			{
				case 'm':
				case 'o':
					match = strcmp(hint, l->conname) == 0 ||
						str_in(l->cols, l->ncols, hint) || str_in(l->tcols, l->ncols, hint);
					break;
				case 'n':
					match = strcmp(hint, l->jname) == 0 || strcmp(hint, l->conname) == 0 ||
						strcmp(hint, l->conname2) == 0;
					break;
				case 'c':
					match = strcmp(hint, l->fname) == 0;
					break;
			}
		}
		if (match)
			cands = lappend(cands, l);
	}

	/* a self-referencing FK named by table: the one-to-many side */
	if (list_length(cands) > 1)
	{
		List	   *keep = NIL;
		bool		have_o = false;

		foreach(lc, cands)
			if (((RelLink *) lfirst(lc))->kind == 'o')
				have_o = true;
		foreach(lc, cands)
		{
			RelLink    *l = lfirst(lc);
			bool		dup = false;

			if (have_o && l->kind == 'm' && !l->by_column && l->target == parent->relid)
			{
				ListCell   *lc2;

				foreach(lc2, cands)
				{
					RelLink    *o = lfirst(lc2);

					if (o->kind == 'o' && strcmp(o->conname, l->conname) == 0)
						dup = true;
				}
			}
			if (!dup)
				keep = lappend(keep, l);
		}
		cands = keep;
	}

	if (cands == NIL)
		return fail(c, 400, "PGRST200",
					psprintf("Could not find a relationship between '%s' and '%s' in the schema cache",
							 parent->relname, name),
					hint ? psprintf("Searched for a foreign key relationship between '%s' and '%s' "
									"using the hint '%s' in the schema '%s', but no matches were found.",
									parent->relname, name, hint, c->schema)
					: psprintf("Searched for a foreign key relationship between '%s' and '%s' "
							   "in the schema '%s', but no matches were found.",
							   parent->relname, name, c->schema),
					NULL);
	if (list_length(cands) > 1)
	{
		StringInfoData d;
		StringInfoData h;

		initStringInfo(&d);
		initStringInfo(&h);
		appendStringInfoChar(&d, '[');
		foreach(lc, cands)
		{
			RelLink    *l = lfirst(lc);
			char	   *rel;
			const char *hname;

			if (l->kind == 'n')
			{
				rel = psprintf("%s using %s and %s", l->jname,
							   l->conname, l->conname2);
				hname = l->jname;
			}
			else if (l->kind == 'c')
			{
				rel = psprintf("%s(%s)", l->fname, parent->relname);
				hname = l->fname;
			}
			else
			{
				rel = psprintf("%s using %s and %s", l->conname,
							   cols_text(parent->relname, l->cols, l->ncols),
							   cols_text(l->tname, l->tcols, l->ncols));
				hname = l->conname;
			}
			if (d.len > 1)
			{
				appendStringInfoChar(&d, ',');
				appendStringInfoString(&h, ", ");
			}
			appendStringInfoString(&d, "{\"cardinality\":");
			escape_json(&d, link_cardinality(l));
			appendStringInfoString(&d, ",\"embedding\":");
			escape_json(&d, psprintf("%s with %s", parent->relname, l->tname));
			appendStringInfoString(&d, ",\"relationship\":");
			escape_json(&d, rel);
			appendStringInfoChar(&d, '}');
			appendStringInfo(&h, "'%s!%s'", name, hname);
		}
		appendStringInfoChar(&d, ']');
		/* details is a JSON array: build the error by hand */
		if (c->err == NULL)
		{
			StringInfoData b;
			RestApiResponse *r = palloc0(sizeof(RestApiResponse));

			initStringInfo(&b);
			appendStringInfo(&b, "{\"code\":\"PGRST201\",\"details\":%s,\"hint\":", d.data);
			escape_json(&b, psprintf("Try changing '%s' to one of the following: %s. "
									 "Find the desired relationship in the 'details' key.",
									 name, h.data));
			appendStringInfoString(&b, ",\"message\":");
			escape_json(&b, psprintf("Could not embed because more than one relationship "
									 "was found for '%s' and '%s'", parent->relname, name));
			appendStringInfoChar(&b, '}');
			r->status_code = 300;
			r->body = b.data;
			r->body_len = b.len;
			c->err = r;
		}
		return false;
	}

	child->link = linitial(cands);
	child->relid = child->link->target;
	child->relname = child->link->tname;
	switch (child->link->kind)
	{
		case 'm':
			child->to_one = true;
			break;
		case 'o':
			child->to_one = child->link->uniq;
			break;
		case 'n':
			child->to_one = false;
			break;
		case 'c':
			child->to_one = !child->link->retset;
			break;
	}
	if (child->spread && !child->to_one)
		return fail(c, 400, "PGRST119",
					psprintf("A spread operation on '%s' is not possible", name),
					psprintf("'%s' does not have a many-to-one or one-to-one relationship with '%s'",
							 name, parent->relname), NULL);
	return true;
}

/*
 * "rel(count)" (a bare "count" in an embed whose relation has no such
 * column) counts the embedded rows, as count() does; it is allowed without
 * pg_restapi.rest_aggregates, like in PostgREST.
 */
static void
mark_implicit_counts(QNode *n)
{
	for (int i = 0; i < n->nitems; i++)
	{
		PgrstItem  *it = &n->items[i];
		const char *args[2];

		if (it->kind != PGRST_ITEM_COLUMN || strcmp(it->field.name, "count") != 0 ||
			it->field.njson > 0 || it->cast || it->agg)
			continue;
		args[0] = psprintf("%u", n->relid);
		args[1] = "count";
		if (catalog_query(COLUMN_EXISTS_SQL, 2, args) != SPI_OK_SELECT)
			elog(ERROR, "column lookup failed");
		if (SPI_processed > 0)
			continue;
		it->kind = PGRST_ITEM_COUNT;
		it->agg = "count";
		it->implicit_count = true;
	}
}

/* build the QNode tree for a select list, resolving relationships */
static bool
build_tree(Ctx *c, QNode *n)
{
	int			k = 0;

	for (int i = 0; i < n->nitems; i++)
		if (n->items[i].kind == PGRST_ITEM_EMBED || n->items[i].kind == PGRST_ITEM_SPREAD)
			k++;
	n->nchildren = k;
	n->children = k ? palloc0(k * sizeof(QNode *)) : NULL;
	k = 0;
	for (int i = 0; i < n->nitems; i++)
	{
		PgrstItem  *it = &n->items[i];
		QNode	   *ch;

		if (it->kind != PGRST_ITEM_EMBED && it->kind != PGRST_ITEM_SPREAD)
			continue;
		ch = palloc0(sizeof(QNode));
		ch->item = it;
		ch->name = it->rel;
		ch->key = it->alias ? it->alias : it->rel;
		ch->items = it->items;
		ch->nitems = it->nitems;
		ch->limit = ch->offset = -1;
		ch->inner = it->join == PGRST_JOIN_INNER;
		ch->spread = it->kind == PGRST_ITEM_SPREAD;
		n->children[k++] = ch;
		if (!resolve_link(c, n, ch))
			return false;
		mark_implicit_counts(ch);
		if (!build_tree(c, ch))
			return false;
	}
	return true;
}

/* find the node for an embed path (aliases first, then names) */
static QNode *
find_node(QNode *root, char **path, int npath)
{
	QNode	   *n = root;

	for (int i = 0; i < npath; i++)
	{
		QNode	   *next = NULL;

		for (int j = 0; j < n->nchildren && !next; j++)
			if (strcmp(n->children[j]->key, path[i]) == 0)
				next = n->children[j];
		for (int j = 0; j < n->nchildren && !next; j++)
			if (strcmp(n->children[j]->name, path[i]) == 0)
				next = n->children[j];
		if (!next)
			return NULL;
		n = next;
	}
	return n;
}

/* ----------------------------------------------------------------
 * Query parameters -> tree
 * ---------------------------------------------------------------- */

static bool
is_reserved_key(const char *k)
{
	return strcmp(k, "select") == 0 || strcmp(k, "columns") == 0 ||
		strcmp(k, "on_conflict") == 0;
}

/*
 * Attach order/limit/offset/and/or/filters to the tree.  Parameters already
 * marked used (RPC arguments, select, ...) are skipped.
 */
static bool
apply_params(Ctx *c, QNode *root)
{
	for (int i = 0; i < c->nparams; i++)
	{
		PgrstParam *p = &c->params[i];
		PgrstKey	key;
		char	   *err = NULL;
		QNode	   *n;
		const char *last;
		bool		negate = false;
		int			npath;

		if (p->used || is_reserved_key(p->key))
			continue;
		p->used = true;
		if (!pgrst_parse_key(p->key, &key, &err))
			return fail_parse(c, "filter", p->key, err);
		last = key.last;
		npath = key.npath;
		if ((strcmp(last, "or") == 0 || strcmp(last, "and") == 0) &&
			npath > 0 && strcmp(key.path[npath - 1], "not") == 0)
		{
			negate = true;
			npath--;
		}
		n = find_node(root, key.path, npath);
		if (n == NULL)
		{
			StringInfoData path;

			initStringInfo(&path);
			for (int j = 0; j < npath; j++)
				appendStringInfo(&path, "%s%s", j ? "." : "", key.path[j]);
			return fail(c, 400, "PGRST108",
						psprintf("'%s' is not an embedded resource in this request", path.data),
						NULL,
						psprintf("Verify that '%s' is included in the 'select' query parameter.", path.data));
		}

		if (strcmp(last, "order") == 0)
		{
			if (!pgrst_parse_order(p->value, &n->orders, &n->norders, &err))
				return fail_parse(c, "order", p->value, err);
		}
		else if (strcmp(last, "limit") == 0 || strcmp(last, "offset") == 0)
		{
			long		v;

			if (!pgrst_parse_int(p->value, &v))
				return fail_parse(c, last, p->value, "unexpected input expecting a non-negative integer");
			if (last[0] == 'l')
				n->limit = v;
			else
				n->offset = v;
		}
		else if (strcmp(last, "or") == 0 || strcmp(last, "and") == 0)
		{
			PgrstCond  *cond = palloc0(sizeof(PgrstCond));

			if (!pgrst_parse_logic(p->value, last[0] == 'a', negate, cond, &err))
				return fail_parse(c, "logic tree", p->value, err);
			n->conds = lappend(n->conds, cond);
		}
		else
		{
			PgrstCond  *cond = palloc0(sizeof(PgrstCond));
			QNode	   *emb = NULL;

			cond->kind = PGRST_COND_FILTER;
			if (!pgrst_parse_field(last, &cond->filter.field, &err))
				return fail_parse(c, "filter", p->key, err);
			if (!pgrst_parse_filter(p->value, &cond->filter, &err))
				return fail_parse(c, "filter", p->value, err);
			/* "embed=is.null" / "embed=not.is.null" filters the parent */
			if (cond->filter.field.njson == 0)
				for (int j = 0; j < n->nchildren; j++)
					if (strcmp(n->children[j]->key, last) == 0 ||
						strcmp(n->children[j]->name, last) == 0)
						emb = n->children[j];
			if (emb)
			{
				if (cond->filter.op != PGRST_OP_IS || cond->filter.isval != PGRST_IS_NULL)
					return fail(c, 400, "PGRST120",
								"Only is null or not is null filters are allowed on embedded resources",
								NULL, NULL);
				emb->nullfilter = cond->filter.negate ? 2 : 1;
			}
			else
				n->conds = lappend(n->conds, cond);
		}
	}
	return true;
}

/* ----------------------------------------------------------------
 * SQL generation
 * ---------------------------------------------------------------- */

static void
append_field(Ctx *c, StringInfo b, const char *alias, PgrstField *f)
{
	if (f->njson > 0)
		appendStringInfoChar(b, '(');
	appendStringInfo(b, "%s.", alias);
	append_qi(b, f->name);
	for (int i = 0; i < f->njson; i++)
	{
		PgrstJsonOp *op = &f->json[i];

		appendStringInfoString(b, op->as_text ? "->>" : "->");
		if (op->is_index)
			appendStringInfo(b, "(%s)", op->key);	/* digits only */
		else
		{
			appendStringInfoChar(b, '(');
			add_param(c, b, op->key);
			appendStringInfoString(b, "::pg_catalog.text)");
		}
	}
	if (f->njson > 0)
		appendStringInfoChar(b, ')');
}

static const char *
cmp_sql(PgrstOp op)
{
	switch (op)
	{
		case PGRST_OP_EQ:
			return " = ";
		case PGRST_OP_NEQ:
			return " <> ";
		case PGRST_OP_GT:
			return " > ";
		case PGRST_OP_GTE:
			return " >= ";
		case PGRST_OP_LT:
			return " < ";
		case PGRST_OP_LTE:
			return " <= ";
		case PGRST_OP_LIKE:
			return " LIKE ";
		case PGRST_OP_ILIKE:
			return " ILIKE ";
		case PGRST_OP_MATCH:
			return " ~ ";
		case PGRST_OP_IMATCH:
			return " ~* ";
		case PGRST_OP_CS:
			return " @> ";
		case PGRST_OP_CD:
			return " <@ ";
		case PGRST_OP_OV:
			return " && ";
		case PGRST_OP_SL:
			return " << ";
		case PGRST_OP_SR:
			return " >> ";
		case PGRST_OP_NXR:
			return " &< ";
		case PGRST_OP_NXL:
			return " &> ";
		case PGRST_OP_ADJ:
			return " -|- ";
		case PGRST_OP_ISDISTINCT:
			return " IS DISTINCT FROM ";
		default:
			return NULL;
	}
}

static void
append_filter(Ctx *c, StringInfo b, const char *alias, PgrstFilter *f)
{
	if (f->negate)
		appendStringInfoString(b, "NOT (");
	append_field(c, b, alias, &f->field);
	switch (f->op)
	{
		case PGRST_OP_IN:
			appendStringInfoString(b, " = ANY (");
			add_param(c, b, f->value);
			appendStringInfoChar(b, ')');
			break;
		case PGRST_OP_IS:
			switch (f->isval)
			{
				case PGRST_IS_NULL:
					appendStringInfoString(b, " IS NULL");
					break;
				case PGRST_IS_NOT_NULL:
					appendStringInfoString(b, " IS NOT NULL");
					break;
				case PGRST_IS_TRUE:
					appendStringInfoString(b, " IS TRUE");
					break;
				case PGRST_IS_FALSE:
					appendStringInfoString(b, " IS FALSE");
					break;
				case PGRST_IS_UNKNOWN:
					appendStringInfoString(b, " IS UNKNOWN");
					break;
			}
			break;
		case PGRST_OP_FTS:
		case PGRST_OP_PLFTS:
		case PGRST_OP_PHFTS:
		case PGRST_OP_WFTS:
			appendStringInfo(b, " @@ pg_catalog.%s(",
							 f->op == PGRST_OP_FTS ? "to_tsquery" :
							 f->op == PGRST_OP_PLFTS ? "plainto_tsquery" :
							 f->op == PGRST_OP_PHFTS ? "phraseto_tsquery" : "websearch_to_tsquery");
			if (f->config)
			{
				add_param(c, b, f->config);
				appendStringInfoString(b, "::pg_catalog.regconfig, ");
			}
			add_param(c, b, f->value);
			appendStringInfoString(b, "::pg_catalog.text)");
			break;
		default:
			appendStringInfoString(b, cmp_sql(f->op));
			if (f->quant != PGRST_QUANT_NONE)
			{
				appendStringInfoString(b, f->quant == PGRST_QUANT_ANY ? "ANY (" : "ALL (");
				add_param(c, b, f->value);
				appendStringInfoChar(b, ')');
			}
			else
				add_param(c, b, f->value);
			break;
	}
	if (f->negate)
		appendStringInfoChar(b, ')');
}

static void
append_cond(Ctx *c, StringInfo b, const char *alias, PgrstCond *cond)
{
	if (cond->kind == PGRST_COND_FILTER)
	{
		append_filter(c, b, alias, &cond->filter);
		return;
	}
	if (cond->negate)
		appendStringInfoString(b, "NOT ");
	appendStringInfoChar(b, '(');
	for (int i = 0; i < cond->nchildren; i++)
	{
		if (i > 0)
			appendStringInfoString(b, cond->kind == PGRST_COND_AND ? " AND " : " OR ");
		append_cond(c, b, alias, &cond->children[i]);
	}
	appendStringInfoChar(b, ')');
}

/* " AND "-joined conditions of a node (empty if none) */
static void
append_where(Ctx *c, StringInfo b, QNode *n, const char *alias)
{
	ListCell   *lc;

	foreach(lc, n->conds)
	{
		if (b->len > 0)
			appendStringInfoString(b, " AND ");
		append_cond(c, b, alias, lfirst(lc));
	}
}

static void
append_order(Ctx *c, StringInfo b, QNode *n, const char *alias)
{
	for (int i = 0; i < n->norders; i++)
	{
		PgrstOrder *o = &n->orders[i];

		appendStringInfoString(b, i == 0 ? " ORDER BY " : ", ");
		append_field(c, b, alias, &o->field);
		appendStringInfoString(b, o->desc ? " DESC" : " ASC");
		if (o->nulls == 1)
			appendStringInfoString(b, " NULLS FIRST");
		else if (o->nulls == 2)
			appendStringInfoString(b, " NULLS LAST");
	}
}

static const char *
item_key(PgrstItem *it)
{
	if (it->alias)
		return it->alias;
	if (it->agg)
		return it->agg;
	if (it->field.njson > 0 && !it->field.json[it->field.njson - 1].is_index)
		return it->field.json[it->field.njson - 1].key;
	return it->field.name;
}

typedef struct SelParts
{
	StringInfoData sel;			/* select list */
	StringInfoData lat;			/* all lateral joins */
	StringInfoData latw;		/* laterals needed by the WHERE clause */
	StringInfoData where;		/* conditions from embeds (inner, null filters) */
	StringInfoData group;		/* GROUP BY positions */
	bool		has_agg;
} SelParts;

static bool build_node_select(Ctx *c, QNode *n, const char *alias, SelParts *sp);

/*
 * FROM item and join condition for an embedded child at alias e under
 * parent alias p.
 */
static void
child_from(Ctx *c, QNode *ch, const char *p, const char *e,
		   StringInfo from, StringInfo cond)
{
	RelLink    *l = ch->link;

	switch (l->kind)
	{
		case 'm':
		case 'o':
			appendStringInfo(from, "%s AS %s", qual(c->schema, l->tname), e);
			for (int i = 0; i < l->ncols; i++)
			{
				if (cond->len > 0)
					appendStringInfoString(cond, " AND ");
				appendStringInfo(cond, "%s.%s = %s.%s", e, qi(l->tcols[i]), p, qi(l->cols[i]));
			}
			break;
		case 'n':
			{
				char	   *j = new_alias(c);

				appendStringInfo(from, "%s AS %s JOIN %s AS %s ON ",
								 qual(c->schema, l->tname), e, qual(c->schema, l->jname), j);
				for (int i = 0; i < l->ncols; i++)
				{
					if (i > 0)
						appendStringInfoString(from, " AND ");
					appendStringInfo(from, "%s.%s = %s.%s", j, qi(l->jcols2[i]), e, qi(l->tcols[i]));
				}
				for (int i = 0; i < l->ncols; i++)
				{
					if (cond->len > 0)
						appendStringInfoString(cond, " AND ");
					appendStringInfo(cond, "%s.%s = %s.%s", j, qi(l->jcols1[i]), p, qi(l->cols[i]));
				}
				break;
			}
		case 'c':
			appendStringInfo(from, "%s(%s) AS %s", qual(c->schema, l->fname), p, e);
			break;
	}
}

/*
 * The complete SELECT for an embedded child (correlated to parent alias p).
 * select_one: "SELECT 1" (for EXISTS) instead of the child's select list.
 */
static bool
child_query(Ctx *c, QNode *ch, const char *p, bool select_one, StringInfo out)
{
	char	   *e = new_alias(c);
	StringInfoData from;
	StringInfoData where;
	SelParts	sp;

	initStringInfo(&from);
	initStringInfo(&where);
	child_from(c, ch, p, e, &from, &where);
	if (!build_node_select(c, ch, e, &sp))
		return false;
	append_where(c, &where, ch, e);
	if (sp.where.len > 0)
	{
		if (where.len > 0)
			appendStringInfoString(&where, " AND ");
		appendBinaryStringInfo(&where, sp.where.data, sp.where.len);
	}
	appendStringInfo(out, "SELECT %s FROM %s%s",
					 select_one ? "1" : (sp.sel.len > 0 ? sp.sel.data : "1 AS \"_pgrst_none\""),
					 from.data, select_one ? sp.latw.data : sp.lat.data);
	if (where.len > 0)
		appendStringInfo(out, " WHERE %s", where.data);
	if (!select_one)
	{
		if (sp.group.len > 0)
			appendStringInfo(out, " GROUP BY %s", sp.group.data);
		append_order(c, out, ch, e);
		if (ch->limit >= 0)
			appendStringInfo(out, " LIMIT %ld", ch->limit);
		if (ch->offset >= 0)
			appendStringInfo(out, " OFFSET %ld", ch->offset);
	}
	return true;
}

static void
sel_sep(StringInfo b)
{
	if (b->len > 0)
		appendStringInfoString(b, ", ");
}

/*
 * Select list, laterals and embed conditions of node n at alias.
 */
static bool
build_node_select(Ctx *c, QNode *n, const char *alias, SelParts *sp)
{
	int			k = 0;
	int			pos = 0;
	bool		has_star_or_embed = false;
	bool		explicit_agg = false;

	initStringInfo(&sp->sel);
	initStringInfo(&sp->lat);
	initStringInfo(&sp->latw);
	initStringInfo(&sp->where);
	initStringInfo(&sp->group);
	sp->has_agg = false;

	for (int i = 0; i < n->nitems; i++)
	{
		PgrstItem  *it = &n->items[i];

		switch (it->kind)
		{
			case PGRST_ITEM_STAR:
				sel_sep(&sp->sel);
				appendStringInfo(&sp->sel, "%s.*", alias);
				has_star_or_embed = true;
				break;
			case PGRST_ITEM_COUNT:
				sp->has_agg = true;
				if (!it->implicit_count)
					explicit_agg = true;
				sel_sep(&sp->sel);
				appendStringInfoString(&sp->sel, "pg_catalog.count(*)");
				if (it->agg_cast)
					appendStringInfo(&sp->sel, "::%s", it->agg_cast);
				appendStringInfo(&sp->sel, " AS %s", qi(item_key(it)));
				pos++;
				break;
			case PGRST_ITEM_COLUMN:
				sel_sep(&sp->sel);
				if (it->agg)
				{
					sp->has_agg = explicit_agg = true;
					appendStringInfo(&sp->sel, "pg_catalog.%s(", it->agg);
				}
				else
					appendStringInfoChar(&sp->sel, '(');
				append_field(c, &sp->sel, alias, &it->field);
				if (it->cast)
					appendStringInfo(&sp->sel, ")::%s", it->cast);
				else
					appendStringInfoChar(&sp->sel, ')');
				if (it->agg && it->agg_cast)
					appendStringInfo(&sp->sel, "::%s", it->agg_cast);
				appendStringInfo(&sp->sel, " AS %s", qi(item_key(it)));
				pos++;
				if (!it->agg)
				{
					if (sp->group.len > 0)
						appendStringInfoString(&sp->group, ", ");
					appendStringInfo(&sp->group, "%d", pos);
				}
				break;
			case PGRST_ITEM_EMBED:
			case PGRST_ITEM_SPREAD:
				{
					QNode	   *ch = n->children[k++];
					char	   *l = new_alias(c);
					StringInfoData q;
					bool		need_where = ch->inner || ch->nullfilter != 0;
					bool		output = ch->nitems > 0;
					StringInfoData lat;

					has_star_or_embed = true;
					if (!output && !need_where)
						break;
					initStringInfo(&q);
					initStringInfo(&lat);
					if (ch->spread)
					{
						if (output)
						{
							if (!child_query(c, ch, alias, false, &q))
								return false;
							appendStringInfo(&sp->lat, " LEFT JOIN LATERAL (%s) AS %s ON TRUE", q.data, l);
							sel_sep(&sp->sel);
							appendStringInfo(&sp->sel, "%s.*", l);
						}
						if (need_where)
						{
							resetStringInfo(&q);
							if (!child_query(c, ch, alias, true, &q))
								return false;
							if (sp->where.len > 0)
								appendStringInfoString(&sp->where, " AND ");
							appendStringInfo(&sp->where, "%sEXISTS (%s)",
											 ch->nullfilter == 1 ? "NOT " : "", q.data);
						}
						break;
					}
					if (!child_query(c, ch, alias, false, &q))
						return false;
					appendStringInfo(&lat, " LEFT JOIN LATERAL (SELECT %s(%s) AS \"b\" FROM (%s) AS %s) AS %s ON TRUE",
									 ch->to_one ? "pg_catalog.row_to_json" : "pg_catalog.json_agg",
									 l, q.data, l, l);
					appendStringInfoString(&sp->lat, lat.data);
					if (need_where)
					{
						appendStringInfoString(&sp->latw, lat.data);
						if (sp->where.len > 0)
							appendStringInfoString(&sp->where, " AND ");
						appendStringInfo(&sp->where, "%s.\"b\" IS %s", l,
										 ch->nullfilter == 1 ? "NULL" : "NOT NULL");
					}
					if (output)
					{
						sel_sep(&sp->sel);
						if (ch->to_one)
							appendStringInfo(&sp->sel, "%s.\"b\" AS %s", l, qi(ch->key));
						else
							appendStringInfo(&sp->sel, "COALESCE(%s.\"b\", '[]'::pg_catalog.json) AS %s",
											 l, qi(ch->key));
					}
					break;
				}
		}
	}
	if (sp->has_agg)
	{
		if (explicit_agg && !restapi_rest_aggregates)
			return fail(c, 400, "PGRST123", "Use of aggregate functions is not allowed", NULL, NULL);
		if (has_star_or_embed)
			return fail(c, 400, "PGRST100",
						"aggregate functions cannot be combined with \"*\" or embedded resources "
						"in the same select level", NULL, NULL);
	}
	else
		resetStringInfo(&sp->group);
	return true;
}

/* ----------------------------------------------------------------
 * Request helpers
 * ---------------------------------------------------------------- */

static void
add_header(Ctx *c, const char *name, const char *value)
{
	appendStringInfo(&c->hdrs, "%s: %s\r\n", name, value);
}

static void
applied(Ctx *c, const char *pref)
{
	if (c->applied.len > 0)
		appendStringInfoString(&c->applied, ", ");
	appendStringInfoString(&c->applied, pref);
}

static PgrstParam *
get_param(Ctx *c, const char *key)
{
	for (int i = 0; i < c->nparams; i++)
		if (strcmp(c->params[i].key, key) == 0)
		{
			c->params[i].used = true;
			return &c->params[i];
		}
	return NULL;
}

static bool
parse_select_param(Ctx *c, QNode *root)
{
	PgrstParam *p = get_param(c, "select");
	char	   *err = NULL;

	if (!pgrst_parse_select(p ? p->value : "*", &root->items, &root->nitems, &err))
		return fail_parse(c, "select parameter", p->value, err);
	return true;
}

static void
range_header(Ctx *c, int64 offset, int64 nrows, int64 total)
{
	char	   *range;
	char	   *tot = total >= 0 ? psprintf(INT64_FORMAT, total) : pstrdup("*");

	if (nrows <= 0)
		range = psprintf("*/%s", tot);
	else
		range = psprintf(INT64_FORMAT "-" INT64_FORMAT "/%s", offset, offset + nrows - 1, tot);
	add_header(c, "Content-Range", range);
}

static RestApiResponse *
ok_response(int status, char *body)
{
	RestApiResponse *r = palloc0(sizeof(RestApiResponse));

	r->status_code = status;
	r->body = body;
	r->body_len = body ? strlen(body) : 0;
	return r;
}

/* planned row count of "SELECT 1 FROM <from> WHERE <where>" */
static int64
planned_count(Ctx *c, const char *from_where)
{
	char	   *plan;
	char	   *p;

	if (run_sql(c, psprintf("EXPLAIN (FORMAT JSON) SELECT 1 FROM %s", from_where), 0) != SPI_OK_UTILITY ||
		SPI_processed == 0)
		return -1;
	plan = result_text(0, 1);
	p = plan ? strstr(plan, "\"Plan Rows\":") : NULL;
	if (!p)
		return -1;
	return (int64) strtod(p + strlen("\"Plan Rows\":"), NULL);
}

/*
 * Turn the JSON array produced by a query into the response body
 * (CSV, single object, or as is).
 */
static char *
convert_body(Ctx *c, char *json_array)
{
	if (c->csv)
	{
		Oid			types[1] = {TEXTOID};
		Datum		vals[1];

		vals[0] = CStringGetTextDatum(json_array);
		/* header from the first row's keys; values as their text form */
		if (SPI_execute_with_args(
								  "WITH r AS (SELECT e, o FROM pg_catalog.json_array_elements($1::pg_catalog.json) WITH ORDINALITY AS x(e, o)), "
								  "k AS (SELECT k, o FROM pg_catalog.json_object_keys((SELECT e FROM r WHERE o = 1)) WITH ORDINALITY AS y(k, o)) "
								  "SELECT COALESCE((SELECT pg_catalog.string_agg(CASE WHEN k ~ '[\",\\n\\r]' THEN '\"' || pg_catalog.replace(k, '\"', '\"\"') || '\"' ELSE k END, ',' ORDER BY o) FROM k), '') "
								  "|| COALESCE((SELECT pg_catalog.string_agg(E'\\n' || (SELECT pg_catalog.string_agg("
								  "   CASE WHEN v IS NULL THEN '' WHEN v ~ '[\",\\n\\r]' THEN '\"' || pg_catalog.replace(v, '\"', '\"\"') || '\"' ELSE v END, ',' ORDER BY k.o) "
								  "   FROM k LEFT JOIN LATERAL (SELECT CASE WHEN pg_catalog.json_typeof(r.e -> k.k) IN ('object', 'array') THEN (r.e -> k.k)::text ELSE r.e ->> k.k END AS v) v ON true), '' ORDER BY r.o) FROM r), '')",
								  1, types, vals, NULL, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
			return result_text(0, 1);
		return pstrdup("");
	}
	return json_array;
}

/* the root alias is the relation's name unless it could clash with ours */
static void
set_root_alias(Ctx *c, const char *name)
{
	if (strncmp(name, "_pgrst_", 7) != 0)
		c->ra = qi(name);
}

/* ----------------------------------------------------------------
 * GET / HEAD on a relation (and the shared read path for RPC results)
 * ---------------------------------------------------------------- */

/*
 * Read rows from from_item (which must define alias "_pgrst_0") and
 * answer the request.  scalar_col: for a set-returning function of a
 * base type, output that column's values instead of objects.
 * single_result: a function returning one row (object, not array).
 */
static RestApiResponse *
read_rows(Ctx *c, QNode *root, const char *from_item, const char *scalar_col,
		  bool single_result)
{
	SelParts	sp;
	StringInfoData where;
	StringInfoData q;
	StringInfoData fw;			/* FROM ... WHERE ... for counting */
	long		limit = root->limit;
	long		offset = root->offset >= 0 ? root->offset : 0;
	int64		nrows;
	int64		total = -1;
	char	   *body;
	int			status = 200;
	char	   *rh;

	/* Range header (reads only); limit/offset parameters win */
	if ((rh = restapi_req_header(c->req, "Range")) != NULL && c->is_read)
	{
		long		ro,
					rl;

		if (pgrst_parse_range(rh, &ro, &rl))
		{
			if (root->offset < 0)
				offset = ro;
			if (root->limit < 0 && rl >= 0)
				limit = rl;
		}
	}
	if (restapi_rest_max_rows > 0 && (limit < 0 || limit > restapi_rest_max_rows))
		limit = restapi_rest_max_rows;

	if (scalar_col)
	{
		initStringInfo(&sp.sel);
		initStringInfo(&sp.lat);
		initStringInfo(&sp.latw);
		initStringInfo(&sp.where);
		initStringInfo(&sp.group);
		appendStringInfo(&sp.sel, "%s.%s", ALIAS_ROOT, qi(scalar_col));
	}
	else if (!build_node_select(c, root, ALIAS_ROOT, &sp))
		return NULL;
	initStringInfo(&where);
	append_where(c, &where, root, ALIAS_ROOT);
	if (sp.where.len > 0)
	{
		if (where.len > 0)
			appendStringInfoString(&where, " AND ");
		appendBinaryStringInfo(&where, sp.where.data, sp.where.len);
	}

	initStringInfo(&fw);
	appendStringInfo(&fw, "%s%s", from_item, sp.latw.data);
	if (where.len > 0)
		appendStringInfo(&fw, " WHERE %s", where.data);

	initStringInfo(&q);
	appendStringInfo(&q, "SELECT COALESCE(pg_catalog.json_agg(%s), '[]')::text, pg_catalog.count(*)",
					 scalar_col ? psprintf("\"_pgrst_s\".%s", qi(scalar_col)) : "\"_pgrst_s\"");
	if (c->prefer.count == 1 || c->prefer.count == 3)
	{
		if (sp.group.len > 0)
			appendStringInfo(&q, ", (SELECT pg_catalog.count(*) FROM (SELECT %s FROM %s GROUP BY %s) AS \"_pgrst_c\")",
							 sp.sel.data, fw.data, sp.group.data);
		else if (c->prefer.count == 3 && restapi_rest_max_rows > 0)
			appendStringInfo(&q, ", (SELECT pg_catalog.count(*) FROM (SELECT 1 FROM %s LIMIT %d) AS \"_pgrst_c\")",
							 fw.data, restapi_rest_max_rows + 1);
		else
			appendStringInfo(&q, ", (SELECT pg_catalog.count(*) FROM %s)", fw.data);
	}
	appendStringInfo(&q, " FROM (SELECT %s FROM %s%s", sp.sel.len > 0 ? sp.sel.data : "", from_item, sp.lat.data);
	if (where.len > 0)
		appendStringInfo(&q, " WHERE %s", where.data);
	if (sp.group.len > 0)
		appendStringInfo(&q, " GROUP BY %s", sp.group.data);
	append_order(c, &q, root, ALIAS_ROOT);
	if (limit >= 0)
		appendStringInfo(&q, " LIMIT %ld", limit);
	if (offset > 0)
		appendStringInfo(&q, " OFFSET %ld", offset);
	appendStringInfoString(&q, ") AS \"_pgrst_s\"");

	if (run_sql(c, q.data, 0) != SPI_OK_SELECT || SPI_processed != 1)
		elog(ERROR, "pg_restapi: read query failed");
	body = result_text(0, 1);
	nrows = result_int(0, 2, 0);
	if (c->prefer.count == 1 || c->prefer.count == 3)
		total = result_int(0, 3, -1);
	if (c->prefer.count == 2 ||
		(c->prefer.count == 3 && restapi_rest_max_rows > 0 && total > restapi_rest_max_rows))
		total = planned_count(c, fw.data);
	if (c->prefer.count)
		applied(c, c->prefer.count == 1 ? "count=exact" :
				c->prefer.count == 2 ? "count=planned" : "count=estimated");

	if (single_result)
	{
		/* a function returning one row: the object itself (or null) */
		Oid			types[1] = {TEXTOID};
		Datum		vals[1];

		vals[0] = CStringGetTextDatum(body);
		if (SPI_execute_with_args("SELECT COALESCE(($1::pg_catalog.json -> 0)::text, 'null')",
								  1, types, vals, NULL, true, 1) != SPI_OK_SELECT)
			elog(ERROR, "pg_restapi: result conversion failed");
		return ok_response(200, c->is_head ? NULL : result_text(0, 1));
	}

	if (total >= 0 && offset > 0 && offset >= total && nrows == 0)
		return pgrst_error(416, "PGRST103", "Requested range not satisfiable",
						   psprintf("An offset of %ld was requested, but there are only " INT64_FORMAT " rows.",
									offset, total), NULL);
	range_header(c, offset, nrows, total);
	if (total >= 0 && nrows < total)
		status = 206;

	if (c->singular)
	{
		Oid			types[1] = {TEXTOID};
		Datum		vals[1];

		if (nrows != 1)
			return pgrst_error(406, "PGRST116", "Cannot coerce the result to a single JSON object",
							   psprintf("The result contains " INT64_FORMAT " rows", nrows), NULL);
		vals[0] = CStringGetTextDatum(body);
		if (SPI_execute_with_args("SELECT ($1::pg_catalog.json -> 0)::text", 1, types, vals, NULL, true, 1) != SPI_OK_SELECT)
			elog(ERROR, "pg_restapi: result conversion failed");
		body = result_text(0, 1);
		status = 200;
	}
	else
		body = convert_body(c, body);
	return ok_response(status, c->is_head ? NULL : body);
}

static RestApiResponse *
handle_read(Ctx *c, const char *relname)
{
	RelInfo		ri;
	QNode	   *root = palloc0(sizeof(QNode));

	set_root_alias(c, relname);
	if (!lookup_relation(c, relname, &ri))
		return NULL;
	root->relid = ri.oid;
	root->relname = pstrdup(relname);
	root->name = root->key = root->relname;
	root->limit = root->offset = -1;
	if (!parse_select_param(c, root) || !build_tree(c, root) || !apply_params(c, root))
		return NULL;
	return read_rows(c, root, psprintf("%s AS %s", qual(c->schema, relname), ALIAS_ROOT), NULL, false);
}

/* ----------------------------------------------------------------
 * Mutations
 * ---------------------------------------------------------------- */

typedef struct Body
{
	char	   *json;			/* always a JSON array of objects */
	int			nrows;
	int			nkeys;
	char	  **keys;			/* keys of the first object */
} Body;

/*
 * Validate a request body: an object or (if allow_array) an array of
 * objects with the same keys (unless any_keys).
 */
static bool
parse_body(Ctx *c, bool allow_array, bool any_keys, Body *b)
{
	Datum		d;
	ErrorSaveContext escontext = {T_ErrorSaveContext};
	Jsonb	   *jb;
	JsonbIterator *it;
	JsonbValue	v;
	JsonbIteratorToken tok;
	JsonbContainer *first = NULL;
	const char *src = c->req->body;
	const char *ct = c->req->content_type;

	memset(b, 0, sizeof(*b));
	if (ct[0] && pg_strncasecmp(ct, "application/json", 16) != 0 &&
		pg_strncasecmp(ct, "application/vnd.pgrst.object", 28) != 0)
		return fail(c, 415, "PGRST107",
					psprintf("Content-Type not acceptable: %s", ct), NULL, NULL);
	if (src == NULL || c->req->body_len == 0 ||
		(int) strlen(src) != c->req->body_len ||
		!DirectInputFunctionCallSafe(jsonb_in, (char *) src, InvalidOid, -1,
									 (Node *) &escontext, &d))
		return fail(c, 400, "PGRST102", "Empty or invalid json", NULL, NULL);
	jb = DatumGetJsonbP(d);
	if (JB_ROOT_IS_SCALAR(jb) || (JB_ROOT_IS_ARRAY(jb) && !allow_array))
		return fail(c, 400, "PGRST102",
					allow_array ? "Empty or invalid json" : "Request body must be a single JSON object",
					NULL, NULL);
	if (JB_ROOT_IS_OBJECT(jb))
	{
		first = &jb->root;
		b->nrows = 1;
		b->json = psprintf("[%s]", src);
	}
	else
	{
		it = JsonbIteratorInit(&jb->root);
		while ((tok = JsonbIteratorNext(&it, &v, true)) != WJB_DONE)
		{
			if (tok != WJB_ELEM)
				continue;
			if (v.type != jbvBinary || !JsonContainerIsObject(v.val.binary.data))
				return fail(c, 400, "PGRST102", "All array elements must be JSON objects", NULL, NULL);
			if (first == NULL)
				first = v.val.binary.data;
			else if (!any_keys)
			{
				/* same key set as the first object */
				JsonbIterator *it2;
				JsonbValue	k;
				JsonbIteratorToken t2;
				bool		same = JsonContainerSize(v.val.binary.data) == JsonContainerSize(first);

				it2 = JsonbIteratorInit(first);
				while (same && (t2 = JsonbIteratorNext(&it2, &k, true)) != WJB_DONE)
					if (t2 == WJB_KEY &&
						getKeyJsonValueFromContainer(v.val.binary.data, k.val.string.val,
													 k.val.string.len, NULL) == NULL)
						same = false;
				if (!same)
					return fail(c, 400, "PGRST102", "All object keys must match", NULL, NULL);
			}
			b->nrows++;
		}
		b->json = pstrdup(src);
	}
	if (first)
	{
		JsonbIterator *it2 = JsonbIteratorInit(first);
		JsonbValue	k;
		JsonbIteratorToken t2;
		int			cap = Max(JsonContainerSize(first), 1);

		b->keys = palloc(cap * sizeof(char *));
		while ((t2 = JsonbIteratorNext(&it2, &k, true)) != WJB_DONE)
			if (t2 == WJB_KEY && b->nkeys < cap)
				b->keys[b->nkeys++] = pnstrdup(k.val.string.val, k.val.string.len);
	}
	return true;
}

/* all keys of all objects (for columns= absent with any_keys) */
static bool
check_columns(Ctx *c, RelInfo *ri, const char *relname, char **cols, int n)
{
	for (int i = 0; i < n; i++)
		if (!str_in(ri->cols, ri->ncols, cols[i]))
			return fail(c, 400, "PGRST204",
						psprintf("Could not find the '%s' column of '%s' in the schema cache",
								 cols[i], relname), NULL, NULL);
	return true;
}

static int
col_index(RelInfo *ri, const char *name)
{
	for (int i = 0; i < ri->ncols; i++)
		if (strcmp(ri->cols[i], name) == 0)
			return i;
	return -1;
}

/*
 * Finish a mutation.  dml is the INSERT/UPDATE/DELETE without RETURNING.
 * Runs it, honouring Prefer: return / count / max-affected, and builds
 * the response (status_ok for representation, 201 or 204 otherwise).
 */
static RestApiResponse *
finish_mutation(Ctx *c, QNode *root, RelInfo *ri, const char *relname,
				const char *dml, int status_repr, int status_min, int64 *affected_out)
{
	int64		affected;
	char	   *body = NULL;
	int			status;
	int			ret = c->prefer.ret;

	if (ret == 3)
	{
		SelParts	sp;
		StringInfoData q;
		StringInfoData where;

		if (!build_node_select(c, root, ALIAS_ROOT, &sp))
			return NULL;
		if (sp.has_agg)
			return pgrst_error(400, "PGRST100", "aggregate functions are not allowed in a mutation's select",
							   NULL, NULL);
		initStringInfo(&where);
		if (sp.where.len > 0)
			appendStringInfo(&where, " WHERE %s", sp.where.data);
		initStringInfo(&q);
		appendStringInfo(&q, "WITH \"_pgrst_mut\" AS (%s RETURNING %s.*) "
						 "SELECT COALESCE(pg_catalog.json_agg(\"_pgrst_s\"), '[]')::text, "
						 "(SELECT pg_catalog.count(*) FROM \"_pgrst_mut\") "
						 "FROM (SELECT %s FROM \"_pgrst_mut\" AS %s%s%s) AS \"_pgrst_s\"",
						 dml, ALIAS_ROOT, sp.sel.len ? sp.sel.data : "", ALIAS_ROOT, sp.lat.data, where.data);
		if (run_sql(c, q.data, 0) != SPI_OK_SELECT || SPI_processed != 1)
			elog(ERROR, "pg_restapi: mutation failed");
		body = result_text(0, 1);
		affected = result_int(0, 2, 0);
		applied(c, "return=representation");
	}
	else if (ret == 2 && ri->npk > 0)
	{
		StringInfoData q;

		initStringInfo(&q);
		appendStringInfo(&q, "WITH \"_pgrst_mut\" AS (%s RETURNING %s.*) "
						 "SELECT (SELECT pg_catalog.row_to_json(\"_pgrst_s\")::text FROM (SELECT ", dml, ALIAS_ROOT);
		for (int i = 0; i < ri->npk; i++)
			appendStringInfo(&q, "%s%s", i ? ", " : "", qi(ri->pk[i]));
		appendStringInfoString(&q, " FROM \"_pgrst_mut\" LIMIT 1) AS \"_pgrst_s\"), "
							   "(SELECT pg_catalog.count(*) FROM \"_pgrst_mut\")");
		if (run_sql(c, q.data, 0) != SPI_OK_SELECT || SPI_processed != 1)
			elog(ERROR, "pg_restapi: mutation failed");
		{
			char	   *pkrow = result_text(0, 1);

			affected = result_int(0, 2, 0);
			if (pkrow)
			{
				StringInfoData loc;

				initStringInfo(&loc);
				appendStringInfo(&loc, "/%s", relname);
				for (int i = 0; i < ri->npk; i++)
				{
					char	   *v = json_member(pkrow, ri->pk[i]);

					appendStringInfo(&loc, "%c", i ? '&' : '?');
					for (const char *p = ri->pk[i]; *p; p++)
						appendStringInfo(&loc, isalnum((unsigned char) *p) || *p == '_' ? "%c" : "%%%02X",
										 (unsigned char) *p);
					appendStringInfoString(&loc, "=eq.");
					for (const char *p = v ? v : "null"; *p; p++)
						appendStringInfo(&loc, isalnum((unsigned char) *p) || strchr("-_.~", *p) ? "%c" : "%%%02X",
										 (unsigned char) *p);
				}
				add_header(c, "Location", loc.data);
			}
		}
		applied(c, "return=headers-only");
	}
	else
	{
		int			rc = run_sql(c, dml, 0);

		if (rc < 0)
			elog(ERROR, "pg_restapi: mutation failed");
		affected = SPI_processed;
		if (ret == 1)
			applied(c, "return=minimal");
	}

	if (affected_out)
		*affected_out = affected;
	if (c->prefer.max_affected >= 0 && c->prefer.strict && affected > c->prefer.max_affected)
		return pgrst_error(400, "PGRST124", "Query result exceeds max-affected preference constraint",
						   psprintf("The query affects " INT64_FORMAT " rows", affected), NULL);
	if (c->prefer.max_affected >= 0 && c->prefer.strict)
		applied(c, psprintf("max-affected=%ld", c->prefer.max_affected));

	add_header(c, "Content-Range", c->prefer.count == 1 ?
			   psprintf("*/" INT64_FORMAT, affected) : "*/*");
	if (c->prefer.count == 1)
		applied(c, "count=exact");

	if (ret == 3)
	{
		if (c->singular)
		{
			Oid			types[1] = {TEXTOID};
			Datum		vals[1];

			if (affected != 1)
				return pgrst_error(406, "PGRST116", "Cannot coerce the result to a single JSON object",
								   psprintf("The result contains " INT64_FORMAT " rows", affected), NULL);
			vals[0] = CStringGetTextDatum(body);
			if (SPI_execute_with_args("SELECT ($1::pg_catalog.json -> 0)::text", 1, types, vals, NULL, true, 1) != SPI_OK_SELECT)
				elog(ERROR, "pg_restapi: result conversion failed");
			body = result_text(0, 1);
		}
		else
			body = convert_body(c, body);
		status = status_repr;
	}
	else
	{
		status = status_min;
		body = NULL;
	}
	return ok_response(status, body);
}

/* columns= or the body's keys */
static bool
insert_columns(Ctx *c, RelInfo *ri, const char *relname, Body *b,
			   char ***cols, int *ncols)
{
	PgrstParam *p = get_param(c, "columns");
	char	   *err = NULL;

	if (p)
	{
		if (!pgrst_parse_columns(p->value, cols, ncols, &err))
			return fail_parse(c, "columns", p->value, err);
	}
	else
	{
		*cols = b->keys;
		*ncols = b->nkeys;
	}
	return check_columns(c, ri, relname, *cols, *ncols);
}

/* INSERT ... SELECT cols FROM jsonb_populate_recordset(body) */
static void
append_insert(Ctx *c, StringInfo q, RelInfo *ri, const char *relname,
			  Body *b, char **cols, int ncols)
{
	char	   *rel = qual(c->schema, relname);

	appendStringInfo(q, "INSERT INTO %s AS %s", rel, ALIAS_ROOT);
	if (ncols == 0)
	{
		appendStringInfoString(q, " SELECT FROM pg_catalog.jsonb_array_elements(");
		add_param(c, q, b->json);
		appendStringInfoString(q, "::pg_catalog.jsonb) WHERE TRUE");
		return;
	}
	appendStringInfoString(q, " (");
	for (int i = 0; i < ncols; i++)
		appendStringInfo(q, "%s%s", i ? ", " : "", qi(cols[i]));
	appendStringInfoString(q, ") SELECT ");
	if (c->prefer.missing_default)
	{
		/* a key missing from an object takes the column default */
		for (int i = 0; i < ncols; i++)
		{
			int			ci = col_index(ri, cols[i]);
			const char *dflt = ci >= 0 && ri->defaults[ci] ? ri->defaults[ci] : "NULL";

			appendStringInfo(q, "%sCASE WHEN \"_pgrst_e\".\"j\" ? ", i ? ", " : "");
			add_param(c, q, cols[i]);
			appendStringInfo(q, "::pg_catalog.text THEN \"_pgrst_r\".%s ELSE %s END",
							 qi(cols[i]), dflt);
		}
		appendStringInfoString(q, " FROM pg_catalog.jsonb_array_elements(");
		add_param(c, q, b->json);
		appendStringInfo(q, "::pg_catalog.jsonb) AS \"_pgrst_e\"(\"j\") "
						 "CROSS JOIN LATERAL pg_catalog.jsonb_populate_record(NULL::%s, \"_pgrst_e\".\"j\") AS \"_pgrst_r\"",
						 rel);
		applied(c, "missing=default");
	}
	else
	{
		for (int i = 0; i < ncols; i++)
			appendStringInfo(q, "%s\"_pgrst_r\".%s", i ? ", " : "", qi(cols[i]));
		appendStringInfo(q, " FROM pg_catalog.jsonb_populate_recordset(NULL::%s, ", rel);
		add_param(c, q, b->json);
		appendStringInfoString(q, "::pg_catalog.jsonb) AS \"_pgrst_r\"");
	}
	appendStringInfoString(q, " WHERE TRUE");
}

static RestApiResponse *
handle_insert(Ctx *c, const char *relname)
{
	RelInfo		ri;
	QNode	   *root = palloc0(sizeof(QNode));
	Body		b;
	char	  **cols;
	int			ncols;
	StringInfoData q;
	PgrstParam *oc;

	set_root_alias(c, relname);
	if (!lookup_relation(c, relname, &ri))
		return NULL;
	root->relid = ri.oid;
	root->relname = pstrdup(relname);
	root->name = root->key = root->relname;
	root->limit = root->offset = -1;
	if (!parse_select_param(c, root) || !build_tree(c, root))
		return NULL;
	if (!parse_body(c, true, get_param(c, "columns") != NULL, &b))
		return NULL;
	if (!insert_columns(c, &ri, relname, &b, &cols, &ncols))
		return NULL;
	if (!apply_params(c, root))
		return NULL;

	initStringInfo(&q);
	append_insert(c, &q, &ri, relname, &b, cols, ncols);

	oc = get_param(c, "on_conflict");
	if (c->prefer.resolution != 0)
	{
		char	  **target;
		int			ntarget;
		char	   *err = NULL;

		if (oc)
		{
			if (!pgrst_parse_columns(oc->value, &target, &ntarget, &err))
			{
				fail_parse(c, "on_conflict", oc->value, err);
				return NULL;
			}
		}
		else
		{
			target = ri.pk;
			ntarget = ri.npk;
		}
		if (ntarget == 0 && c->prefer.resolution == 1)
		{
			fail(c, 400, "PGRST100", "an upsert needs a primary key or on_conflict", NULL, NULL);
			return NULL;
		}
		appendStringInfoString(&q, " ON CONFLICT");
		if (ntarget > 0)
		{
			appendStringInfoString(&q, " (");
			for (int i = 0; i < ntarget; i++)
				appendStringInfo(&q, "%s%s", i ? ", " : "", qi(target[i]));
			appendStringInfoChar(&q, ')');
		}
		if (c->prefer.resolution == 2 || ncols == 0)
			appendStringInfoString(&q, " DO NOTHING");
		else
		{
			appendStringInfoString(&q, " DO UPDATE SET ");
			for (int i = 0; i < ncols; i++)
				appendStringInfo(&q, "%s%s = EXCLUDED.%s", i ? ", " : "", qi(cols[i]), qi(cols[i]));
		}
		applied(c, c->prefer.resolution == 1 ? "resolution=merge-duplicates" : "resolution=ignore-duplicates");
	}
	else if (oc)
	{
		/* on_conflict without a resolution: a plain insert (conflicts fail) */
	}
	return finish_mutation(c, root, &ri, relname, q.data, 201, 201, NULL);
}

/* (tableoid, ctid) IN (SELECT ... ORDER BY ... LIMIT ...) for PATCH/DELETE */
static bool
append_limited(Ctx *c, StringInfo where, QNode *root, RelInfo *ri, const char *relname)
{
	StringInfoData w;

	if (root->limit < 0 && root->offset < 0)
		return true;
	if (ri->relkind != 'r' && ri->relkind != 'p')
		return fail(c, 400, "PGRST100", "limit/offset on PATCH or DELETE is only supported for tables",
					NULL, NULL);
	initStringInfo(&w);
	append_where(c, &w, root, "\"_pgrst_l\"");
	if (where->len > 0)
		appendStringInfoString(where, " AND ");
	appendStringInfo(where, "(%s.tableoid, %s.ctid) IN "
					 "(SELECT \"_pgrst_l\".tableoid, \"_pgrst_l\".ctid FROM %s AS \"_pgrst_l\"%s%s",
					 ALIAS_ROOT, ALIAS_ROOT, qual(c->schema, relname), w.len ? " WHERE " : "", w.data);
	append_order(c, where, root, "\"_pgrst_l\"");
	if (root->limit >= 0)
		appendStringInfo(where, " LIMIT %ld", root->limit);
	if (root->offset >= 0)
		appendStringInfo(where, " OFFSET %ld", root->offset);
	appendStringInfoChar(where, ')');
	return true;
}

static RestApiResponse *
handle_update_delete(Ctx *c, const char *relname, bool is_delete)
{
	RelInfo		ri;
	QNode	   *root = palloc0(sizeof(QNode));
	Body		b;
	StringInfoData q;
	StringInfoData where;

	set_root_alias(c, relname);
	if (!lookup_relation(c, relname, &ri))
		return NULL;
	root->relid = ri.oid;
	root->relname = pstrdup(relname);
	root->name = root->key = root->relname;
	root->limit = root->offset = -1;
	if (!parse_select_param(c, root) || !build_tree(c, root))
		return NULL;
	if (!is_delete)
	{
		if (!parse_body(c, false, false, &b))
			return NULL;
		if (!check_columns(c, &ri, relname, b.keys, b.nkeys))
			return NULL;
	}
	if (!apply_params(c, root))
		return NULL;

	initStringInfo(&where);
	append_where(c, &where, root, ALIAS_ROOT);
	if (!append_limited(c, &where, root, &ri, relname))
		return NULL;

	initStringInfo(&q);
	if (is_delete)
		appendStringInfo(&q, "DELETE FROM %s AS %s", qual(c->schema, relname), ALIAS_ROOT);
	else
	{
		if (b.nkeys == 0)
		{
			/* nothing to set: an empty result */
			add_header(c, "Content-Range", "*/*");
			return ok_response(c->prefer.ret == 3 ? 200 : 204, c->prefer.ret == 3 ? pstrdup("[]") : NULL);
		}
		appendStringInfo(&q, "UPDATE %s AS %s SET ", qual(c->schema, relname), ALIAS_ROOT);
		for (int i = 0; i < b.nkeys; i++)
			appendStringInfo(&q, "%s%s = \"_pgrst_r\".%s", i ? ", " : "", qi(b.keys[i]), qi(b.keys[i]));
		appendStringInfo(&q, " FROM pg_catalog.jsonb_populate_record(NULL::%s, ", qual(c->schema, relname));
		/* the body object itself (parse_body wrapped it in an array) */
		add_param(c, &q, c->req->body);
		appendStringInfoString(&q, "::pg_catalog.jsonb) AS \"_pgrst_r\"");
	}
	if (where.len > 0)
		appendStringInfo(&q, " WHERE %s", where.data);
	return finish_mutation(c, root, &ri, relname, q.data, 200, 204, NULL);
}

/* PUT: single-row upsert; the filters must be pk=eq.value for the whole PK */
static RestApiResponse *
handle_put(Ctx *c, const char *relname)
{
	RelInfo		ri;
	QNode	   *root = palloc0(sizeof(QNode));
	Body		b;
	StringInfoData q;
	ListCell   *lc;
	char	  **pkvals;
	int			matched = 0;
	RestApiResponse *r;

	set_root_alias(c, relname);
	if (!lookup_relation(c, relname, &ri))
		return NULL;
	root->relid = ri.oid;
	root->relname = pstrdup(relname);
	root->name = root->key = root->relname;
	root->limit = root->offset = -1;
	if (!parse_select_param(c, root) || !build_tree(c, root) || !apply_params(c, root))
		return NULL;
	if (root->limit >= 0 || root->offset >= 0)
	{
		fail(c, 400, "PGRST114", "limit/offset querystring parameters are not allowed for PUT", NULL, NULL);
		return NULL;
	}
	pkvals = palloc0((ri.npk + 1) * sizeof(char *));
	foreach(lc, root->conds)
	{
		PgrstCond  *cond = lfirst(lc);
		int			idx = -1;

		if (cond->kind == PGRST_COND_FILTER && cond->filter.op == PGRST_OP_EQ &&
			!cond->filter.negate && cond->filter.quant == PGRST_QUANT_NONE &&
			cond->filter.field.njson == 0)
			for (int i = 0; i < ri.npk; i++)
				if (strcmp(ri.pk[i], cond->filter.field.name) == 0 && pkvals[i] == NULL)
					idx = i;
		if (idx < 0)
		{
			matched = -1;
			break;
		}
		pkvals[idx] = cond->filter.value;
		matched++;
	}
	if (ri.npk == 0 || matched != ri.npk)
	{
		fail(c, 405, "PGRST105", "Filters must include all and only primary key columns with 'eq' operators",
			 NULL, NULL);
		return NULL;
	}
	if (!parse_body(c, true, false, &b))
		return NULL;
	if (b.nrows != 1)
	{
		fail(c, 400, "PGRST102", "Payload must contain exactly one object", NULL, NULL);
		return NULL;
	}
	if (!check_columns(c, &ri, relname, b.keys, b.nkeys))
		return NULL;

	initStringInfo(&q);
	c->prefer.missing_default = false;
	append_insert(c, &q, &ri, relname, &b, b.keys, b.nkeys);
	for (int i = 0; i < ri.npk; i++)
	{
		appendStringInfo(&q, " AND \"_pgrst_r\".%s = ", qi(ri.pk[i]));
		add_param(c, &q, pkvals[i]);
	}
	appendStringInfoString(&q, " ON CONFLICT (");
	for (int i = 0; i < ri.npk; i++)
		appendStringInfo(&q, "%s%s", i ? ", " : "", qi(ri.pk[i]));
	appendStringInfoString(&q, ") DO UPDATE SET ");
	for (int i = 0; i < b.nkeys; i++)
		appendStringInfo(&q, "%s%s = EXCLUDED.%s", i ? ", " : "", qi(b.keys[i]), qi(b.keys[i]));
	if (b.nkeys == 0)
		appendStringInfo(&q, "%s = EXCLUDED.%s", qi(ri.pk[0]), qi(ri.pk[0]));

	{
		int64		affected = 0;

		r = finish_mutation(c, root, &ri, relname, q.data, 200, 204, &affected);
		/* the payload's key differs from the URL's: nothing was written */
		if (r && r->status_code < 300 && affected == 0)
			return pgrst_error(400, "PGRST115", "Payload values do not match URL in primary key column(s)",
							   NULL, NULL);
	}
	return r;
}

/* ----------------------------------------------------------------
 * RPC
 * ---------------------------------------------------------------- */

typedef struct Func
{
	Oid			oid;
	bool		retset;
	Oid			rettype;
	char		volatility;
	int			ndefaults;
	char		typtype;
	Oid			typrelid;
	char	   *retrelname;		/* row type of a relation in the schema, or "" */
	bool		has_out;
	int			nargs;
	char	  **names;
	char	  **types;
	Oid		   *typoids;
	bool		variadic;
} Func;

#define FUNC_SQL \
	"SELECT p.oid, p.proretset, p.prorettype, p.provolatile::text, p.pronargdefaults, " \
	"  rt.typtype::text, rt.typrelid, COALESCE((SELECT c.relname::text FROM pg_catalog.pg_class c " \
	"     JOIN pg_catalog.pg_namespace cn ON cn.oid = c.relnamespace WHERE c.oid = rt.typrelid AND cn.nspname = $1), ''), " \
	"  COALESCE('o' = ANY (p.proargmodes::text[]) OR 't' = ANY (p.proargmodes::text[]) OR 'b' = ANY (p.proargmodes::text[]), false), " \
	"  ARRAY(SELECT COALESCE(a.name, '') FROM ROWS FROM (" \
	"        pg_catalog.unnest(COALESCE(p.proallargtypes, p.proargtypes::oid[])), " \
	"        pg_catalog.unnest(COALESCE(p.proargmodes, pg_catalog.array_fill('i'::\"char\", ARRAY[p.pronargs]))), " \
	"        pg_catalog.unnest(COALESCE(p.proargnames, pg_catalog.array_fill(''::text, ARRAY[COALESCE(pg_catalog.cardinality(p.proallargtypes), p.pronargs)])))) " \
	"        WITH ORDINALITY AS a(typ, mode, name, ord) WHERE a.mode IN ('i', 'b', 'v') ORDER BY a.ord), " \
	"  ARRAY(SELECT pg_catalog.format_type(a.typ, NULL) FROM ROWS FROM (" \
	"        pg_catalog.unnest(COALESCE(p.proallargtypes, p.proargtypes::oid[])), " \
	"        pg_catalog.unnest(COALESCE(p.proargmodes, pg_catalog.array_fill('i'::\"char\", ARRAY[p.pronargs])))) " \
	"        WITH ORDINALITY AS a(typ, mode, ord) WHERE a.mode IN ('i', 'b', 'v') ORDER BY a.ord), " \
	"  ARRAY(SELECT a.typ::text FROM ROWS FROM (" \
	"        pg_catalog.unnest(COALESCE(p.proallargtypes, p.proargtypes::oid[])), " \
	"        pg_catalog.unnest(COALESCE(p.proargmodes, pg_catalog.array_fill('i'::\"char\", ARRAY[p.pronargs])))) " \
	"        WITH ORDINALITY AS a(typ, mode, ord) WHERE a.mode IN ('i', 'b', 'v') ORDER BY a.ord), " \
	"  p.provariadic <> 0 " \
	"FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace " \
	"JOIN pg_catalog.pg_type rt ON rt.oid = p.prorettype " \
	"WHERE n.nspname = $1 AND p.proname = $2 AND p.prokind = 'f' ORDER BY p.oid"

static List *
load_funcs(Ctx *c, const char *fname)
{
	const char *args[2] = {c->schema, fname};
	List	   *r = NIL;

	if (catalog_query(FUNC_SQL, 2, args) != SPI_OK_SELECT)
		elog(ERROR, "function lookup failed");
	for (uint64 i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	td = SPI_tuptable->tupdesc;
		Func	   *f = palloc0(sizeof(Func));
		bool		isnull;
		char	  **oids;
		int			n;

		f->oid = DatumGetObjectId(SPI_getbinval(tup, td, 1, &isnull));
		f->retset = DatumGetBool(SPI_getbinval(tup, td, 2, &isnull));
		f->rettype = DatumGetObjectId(SPI_getbinval(tup, td, 3, &isnull));
		f->volatility = SPI_getvalue(tup, td, 4)[0];
		f->ndefaults = DatumGetInt16(SPI_getbinval(tup, td, 5, &isnull));
		f->typtype = SPI_getvalue(tup, td, 6)[0];
		f->typrelid = DatumGetObjectId(SPI_getbinval(tup, td, 7, &isnull));
		f->retrelname = SPI_getvalue(tup, td, 8);
		f->has_out = DatumGetBool(SPI_getbinval(tup, td, 9, &isnull));
		f->names = text_array(tup, td, 10, &f->nargs);
		f->types = text_array(tup, td, 11, &n);
		oids = text_array(tup, td, 12, &n);
		f->typoids = palloc((n + 1) * sizeof(Oid));
		for (int j = 0; j < n; j++)
			f->typoids[j] = (Oid) strtoul(oids[j], NULL, 10);
		f->variadic = DatumGetBool(SPI_getbinval(tup, td, 13, &isnull));
		r = lappend(r, f);
	}
	return r;
}

static bool
is_json_type(Oid t)
{
	return t == JSONOID || t == JSONBOID;
}

/* does f accept exactly these argument names? */
static bool
func_matches(Func *f, char **keys, int nkeys)
{
	int			nrequired = f->nargs - f->ndefaults;

	for (int i = 0; i < nkeys; i++)
		if (!str_in(f->names, f->nargs, keys[i]))
			return false;
	for (int i = 0; i < f->nargs; i++)
	{
		if (f->names[i][0] == '\0')
			return false;
		if (i < nrequired && !str_in(keys, nkeys, f->names[i]))
			return false;
	}
	return true;
}

static char *
func_signature(Ctx *c, const char *fname, char **keys, int nkeys)
{
	StringInfoData b;

	initStringInfo(&b);
	appendStringInfo(&b, "%s.%s", c->schema, fname);
	if (nkeys == 0)
		appendStringInfoString(&b, " without parameters");
	else
	{
		appendStringInfoChar(&b, '(');
		for (int i = 0; i < nkeys; i++)
			appendStringInfo(&b, "%s%s", i ? ", " : "", keys[i]);
		appendStringInfoChar(&b, ')');
	}
	return b.data;
}

static int
cmp_str(const void *a, const void *b)
{
	return strcmp(*(char *const *) a, *(char *const *) b);
}

static RestApiResponse *
handle_rpc(Ctx *c, const char *fname)
{
	List	   *funcs = load_funcs(c, fname);
	ListCell   *lc;
	Func	   *f = NULL;
	int			nmatch = 0;
	char	  **keys = NULL;
	int			nkeys = 0;
	bool		single_json = false;
	StringInfoData from;
	StringInfoData call;
	Body		b = {0};
	QNode	   *root;
	bool		composite;

	set_root_alias(c, fname);
	if (!c->is_read && strcmp(c->method, "POST") != 0)
	{
		fail(c, 405, "PGRST101", "Only GET and POST verbs are allowed for functions", NULL, NULL);
		return NULL;
	}

	if (c->is_read)
	{
		/* arguments: the query parameters named like an argument */
		keys = palloc((c->nparams + 1) * sizeof(char *));
		for (int i = 0; i < c->nparams; i++)
		{
			PgrstParam *p = &c->params[i];
			bool		isarg = false;

			if (strchr(p->key, '.') || is_reserved_key(p->key) ||
				strcmp(p->key, "order") == 0 || strcmp(p->key, "limit") == 0 ||
				strcmp(p->key, "offset") == 0 || strcmp(p->key, "or") == 0 ||
				strcmp(p->key, "and") == 0)
				continue;
			foreach(lc, funcs)
				if (str_in(((Func *) lfirst(lc))->names, ((Func *) lfirst(lc))->nargs, p->key))
					isarg = true;
			if (isarg && !str_in(keys, nkeys, p->key))
				keys[nkeys++] = p->key;
		}
	}
	else
	{
		const char *body = c->req->body;
		Datum		d;
		ErrorSaveContext escontext = {T_ErrorSaveContext};
		bool		isobj = false;

		if (body == NULL || c->req->body_len == 0)
			body = "{}";
		if ((c->req->body_len > 0 && (int) strlen(body) != c->req->body_len) ||
			!DirectInputFunctionCallSafe(jsonb_in, (char *) body, InvalidOid, -1,
										 (Node *) &escontext, &d))
		{
			fail(c, 400, "PGRST102", "Empty or invalid json", NULL, NULL);
			return NULL;
		}
		isobj = JB_ROOT_IS_OBJECT(DatumGetJsonbP(d));
		b.json = (char *) body;
		if (isobj)
		{
			Jsonb	   *jb = DatumGetJsonbP(d);
			JsonbIterator *it = JsonbIteratorInit(&jb->root);
			JsonbValue	k;
			JsonbIteratorToken t;

			keys = palloc((JsonContainerSize(&jb->root) + 1) * sizeof(char *));
			while ((t = JsonbIteratorNext(&it, &k, true)) != WJB_DONE)
				if (t == WJB_KEY)
					keys[nkeys++] = pnstrdup(k.val.string.val, k.val.string.len);
		}
		/* single json/jsonb parameter: the whole body */
		foreach(lc, funcs)
		{
			Func	   *g = lfirst(lc);

			if (g->nargs == 1 && is_json_type(g->typoids[0]) &&
				(g->names[0][0] == '\0' || c->prefer.params_single))
			{
				f = g;
				nmatch++;
				single_json = true;
			}
		}
		if (single_json && c->prefer.params_single)
			applied(c, "params=single-object");
		if (!single_json && !isobj)
		{
			fail(c, 400, "PGRST102", "Request body must be a JSON object of named arguments", NULL, NULL);
			return NULL;
		}
	}
	if (nkeys > 1)
		qsort(keys, nkeys, sizeof(char *), cmp_str);

	if (!single_json)
	{
		foreach(lc, funcs)
		{
			Func	   *g = lfirst(lc);

			if (func_matches(g, keys, nkeys))
			{
				f = g;
				nmatch++;
			}
		}
	}
	if (nmatch == 0)
	{
		fail(c, 404, "PGRST202",
			 psprintf("Could not find the function %s in the schema cache",
					  func_signature(c, fname, keys, nkeys)),
			 c->is_read ? psprintf("Searched for the function %s with parameters %s or with a single "
								   "unnamed json/jsonb parameter, but no matches were found in the schema cache.",
								   psprintf("%s.%s", c->schema, fname), nkeys ? func_signature(c, "", keys, nkeys) : "()")
			 : NULL,
			 NULL);
		return NULL;
	}
	if (nmatch > 1)
	{
		StringInfoData cands;

		initStringInfo(&cands);
		foreach(lc, funcs)
		{
			Func	   *g = lfirst(lc);

			if (!single_json && !func_matches(g, keys, nkeys))
				continue;
			if (cands.len > 0)
				appendStringInfoString(&cands, ", ");
			appendStringInfo(&cands, "%s.%s(", c->schema, fname);
			for (int i = 0; i < g->nargs; i++)
				appendStringInfo(&cands, "%s%s => %s", i ? ", " : "", g->names[i], g->types[i]);
			appendStringInfoChar(&cands, ')');
		}
		fail(c, 300, "PGRST203",
			 psprintf("Could not choose the best candidate function between: %s", cands.data),
			 NULL, "Try renaming the parameters or the function itself in the database so function overloading can be resolved");
		return NULL;
	}

	/* the call: FROM [args] CROSS JOIN LATERAL fn(...) */
	initStringInfo(&from);
	initStringInfo(&call);
	appendStringInfo(&call, "%s(", qual(c->schema, fname));
	if (single_json)
	{
		add_param(c, &call, b.json);
		appendStringInfo(&call, "::%s", f->typoids[0] == JSONOID ? "pg_catalog.json" : "pg_catalog.jsonb");
	}
	else if (c->is_read)
	{
		int			na = 0;

		for (int i = 0; i < f->nargs; i++)
		{
			StringInfoData val;
			int			nv = 0;

			if (!str_in(keys, nkeys, f->names[i]))
				continue;
			/* repeated parameters: an array */
			initStringInfo(&val);
			for (int j = 0; j < c->nparams; j++)
				if (strcmp(c->params[j].key, f->names[i]) == 0)
					nv++;
			if (nv > 1)
			{
				appendStringInfoChar(&val, '{');
				for (int j = 0, m = 0; j < c->nparams; j++)
				{
					if (strcmp(c->params[j].key, f->names[i]) != 0)
						continue;
					if (m++)
						appendStringInfoChar(&val, ',');
					appendStringInfoChar(&val, '"');
					for (const char *p = c->params[j].value; *p; p++)
					{
						if (*p == '"' || *p == '\\')
							appendStringInfoChar(&val, '\\');
						appendStringInfoChar(&val, *p);
					}
					appendStringInfoChar(&val, '"');
				}
				appendStringInfoChar(&val, '}');
			}
			for (int j = 0; j < c->nparams; j++)
				if (strcmp(c->params[j].key, f->names[i]) == 0)
				{
					c->params[j].used = true;
					if (nv <= 1)
						appendStringInfoString(&val, c->params[j].value);
				}
			appendStringInfo(&call, "%s%s%s => ", na++ ? ", " : "",
							 (f->variadic && i == f->nargs - 1) ? "VARIADIC " : "", qi(f->names[i]));
			add_param(c, &call, val.data);
			appendStringInfo(&call, "::%s", f->types[i]);
		}
	}
	else if (nkeys > 0)
	{
		int			na = 0;

		appendStringInfoString(&from, "pg_catalog.jsonb_to_record(");
		add_param(c, &from, b.json);
		appendStringInfoString(&from, "::pg_catalog.jsonb) AS \"_pgrst_args\"(");
		for (int i = 0; i < f->nargs; i++)
		{
			if (!str_in(keys, nkeys, f->names[i]))
				continue;
			appendStringInfo(&from, "%s%s %s", na ? ", " : "", qi(f->names[i]), f->types[i]);
			appendStringInfo(&call, "%s%s%s => \"_pgrst_args\".%s", na ? ", " : "",
							 (f->variadic && i == f->nargs - 1) ? "VARIADIC " : "",
							 qi(f->names[i]), qi(f->names[i]));
			na++;
		}
		appendStringInfoString(&from, ")");
	}
	appendStringInfoChar(&call, ')');

	composite = f->has_out || f->typtype == 'c';
	if (f->rettype == RECORDOID && !f->has_out)
	{
		fail(c, 400, "PGRST100", "functions returning an undescribed record cannot be called", NULL, NULL);
		return NULL;
	}

	if (!composite && !f->retset)
	{
		/* scalar (or void) result */
		StringInfoData q;

		initStringInfo(&q);
		if (f->rettype == VOIDOID)
			appendStringInfo(&q, "SELECT %s::text", call.data);
		else
			appendStringInfo(&q, "SELECT pg_catalog.to_json(%s)::text", call.data);
		if (from.len > 0)
			appendStringInfo(&q, " FROM %s", from.data);
		if (run_sql(c, q.data, 0) != SPI_OK_SELECT)
			elog(ERROR, "pg_restapi: function call failed");
		if (f->rettype == VOIDOID)
			return ok_response(204, NULL);
		{
			char	   *v = result_text(0, 1);

			return ok_response(200, c->is_head ? NULL : (v ? v : pstrdup("null")));
		}
	}

	/* rows: filter / order / embed like a relation */
	root = palloc0(sizeof(QNode));
	root->limit = root->offset = -1;
	root->relname = pstrdup(fname);
	root->name = root->key = root->relname;
	if (composite && f->typtype == 'c' && f->retrelname[0])
	{
		root->relid = f->typrelid;
		root->relname = f->retrelname;
	}
	{
		char	   *src;

		if (from.len > 0)
			src = psprintf("%s CROSS JOIN LATERAL %s AS %s%s", from.data, call.data, ALIAS_ROOT,
						   composite ? "" : psprintf("(%s)", qi(fname)));
		else
			src = psprintf("%s AS %s%s", call.data, ALIAS_ROOT,
						   composite ? "" : psprintf("(%s)", qi(fname)));
		if (composite)
		{
			if (!parse_select_param(c, root) || !build_tree(c, root))
				return NULL;
		}
		else
			get_param(c, "select");
		if (!apply_params(c, root))
			return NULL;
		return read_rows(c, root, src, composite ? NULL : fname, !f->retset);
	}
}

/* ----------------------------------------------------------------
 * OpenAPI (Swagger 2.0) description of the schema
 * ---------------------------------------------------------------- */

#define OPENAPI_SQL \
	"WITH rels AS (" \
	"  SELECT c.oid, c.relname::text AS name, c.relkind, pg_catalog.obj_description(c.oid, 'pg_class') AS descr, " \
	"    pg_catalog.has_table_privilege(c.oid, 'SELECT') AS can_select, " \
	"    pg_catalog.has_table_privilege(c.oid, 'INSERT') AS can_insert, " \
	"    pg_catalog.has_table_privilege(c.oid, 'UPDATE') AS can_update, " \
	"    pg_catalog.has_table_privilege(c.oid, 'DELETE') AS can_delete " \
	"  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace " \
	"  WHERE n.nspname = $1 AND c.relkind IN ('r', 'v', 'm', 'f', 'p') " \
	"    AND pg_catalog.has_any_column_privilege(c.oid, 'SELECT, INSERT, UPDATE')), " \
	"cols AS (" \
	"  SELECT r.oid, a.attnum, a.attname::text AS name, pg_catalog.format_type(a.atttypid, a.atttypmod) AS fmt, " \
	"    a.attnotnull AND a.atthasdef IS FALSE AND a.attidentity = '' AS required, " \
	"    pg_catalog.col_description(r.oid, a.attnum) AS descr, " \
	"    EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k WHERE k.conrelid = r.oid AND k.contype = 'p' AND a.attnum = ANY (k.conkey)) AS pk, " \
	"    (SELECT pg_catalog.format(E'Note:\\nThis is a Foreign Key to `%s.%s`.<fk table=''%s'' column=''%s''/>', " \
	"            fr.relname, fa.attname, fr.relname, fa.attname) " \
	"       FROM pg_catalog.pg_constraint k JOIN pg_catalog.pg_class fr ON fr.oid = k.confrelid " \
	"       JOIN pg_catalog.pg_attribute fa ON fa.attrelid = k.confrelid AND fa.attnum = k.confkey[1] " \
	"       WHERE k.conrelid = r.oid AND k.contype = 'f' AND k.conkey = ARRAY[a.attnum] LIMIT 1) AS fk, " \
	"    CASE WHEN t.typcategory = 'A' THEN 'array' WHEN a.atttypid IN (20, 21, 23) THEN 'integer' " \
	"         WHEN a.atttypid IN (700, 701, 1700) THEN 'number' WHEN a.atttypid = 16 THEN 'boolean' " \
	"         WHEN a.atttypid IN (114, 3802) THEN NULL ELSE 'string' END AS jtype, " \
	"    ARRAY(SELECT e.enumlabel::text FROM pg_catalog.pg_enum e WHERE e.enumtypid = a.atttypid ORDER BY e.enumsortorder) AS enums, " \
	"    CASE WHEN a.attgenerated = '' THEN pg_catalog.pg_get_expr(d.adbin, d.adrelid) END AS dflt " \
	"  FROM rels r JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid AND a.attnum > 0 AND NOT a.attisdropped " \
	"  JOIN pg_catalog.pg_type t ON t.oid = a.atttypid " \
	"  LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum), " \
	"funcs AS (" \
	"  SELECT p.oid, p.proname::text AS name, p.provolatile, pg_catalog.obj_description(p.oid, 'pg_proc') AS descr, " \
	"    p.proretset, p.prorettype, " \
	"    ARRAY(SELECT COALESCE(a.name, '') FROM ROWS FROM (" \
	"        pg_catalog.unnest(COALESCE(p.proallargtypes, p.proargtypes::oid[])), " \
	"        pg_catalog.unnest(COALESCE(p.proargmodes, pg_catalog.array_fill('i'::\"char\", ARRAY[p.pronargs]))), " \
	"        pg_catalog.unnest(COALESCE(p.proargnames, pg_catalog.array_fill(''::text, ARRAY[COALESCE(pg_catalog.cardinality(p.proallargtypes), p.pronargs)])))) " \
	"        WITH ORDINALITY AS a(typ, mode, name, ord) WHERE a.mode IN ('i', 'b', 'v') ORDER BY a.ord) AS argnames, " \
	"    ARRAY(SELECT pg_catalog.format_type(a.typ, NULL) FROM ROWS FROM (" \
	"        pg_catalog.unnest(COALESCE(p.proallargtypes, p.proargtypes::oid[])), " \
	"        pg_catalog.unnest(COALESCE(p.proargmodes, pg_catalog.array_fill('i'::\"char\", ARRAY[p.pronargs])))) " \
	"        WITH ORDINALITY AS a(typ, mode, ord) WHERE a.mode IN ('i', 'b', 'v') ORDER BY a.ord) AS argtypes, " \
	"    p.pronargs - p.pronargdefaults AS nrequired " \
	"  FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace " \
	"  WHERE n.nspname = $1 AND p.prokind = 'f' AND pg_catalog.has_function_privilege(p.oid, 'EXECUTE')), " \
	"defs AS (" \
	"  SELECT r.name, pg_catalog.jsonb_strip_nulls(pg_catalog.jsonb_build_object('type', 'object', 'description', r.descr, " \
	"    'required', (SELECT pg_catalog.jsonb_agg(c.name ORDER BY c.attnum) FROM cols c WHERE c.oid = r.oid AND c.required), " \
	"    'properties', (SELECT pg_catalog.jsonb_object_agg(c.name, pg_catalog.jsonb_strip_nulls(pg_catalog.jsonb_build_object(" \
	"        'type', c.jtype, 'format', c.fmt, 'default', c.dflt, " \
	"        'enum', CASE WHEN pg_catalog.cardinality(c.enums) > 0 THEN pg_catalog.to_jsonb(c.enums) END, " \
	"        'items', CASE WHEN c.jtype = 'array' THEN pg_catalog.jsonb_build_object('type', 'string') END, " \
	"        'description', NULLIF(pg_catalog.concat_ws(E'\\n\\n', c.descr, " \
	"            CASE WHEN c.pk THEN E'Note:\\nThis is a Primary Key.<pk/>' END, c.fk), '')))) " \
	"      FROM cols c WHERE c.oid = r.oid))) AS def " \
	"  FROM rels r), " \
	"rowfilters AS (" \
	"  SELECT pg_catalog.jsonb_object_agg('rowFilter.' || r.name || '.' || c.name, pg_catalog.jsonb_build_object(" \
	"    'name', c.name, 'in', 'query', 'required', false, 'type', 'string', 'format', c.fmt)) AS p " \
	"  FROM rels r JOIN cols c ON c.oid = r.oid) " \
	"SELECT pg_catalog.jsonb_build_object(" \
	"  'swagger', '2.0', " \
	"  'info', pg_catalog.jsonb_build_object('title', 'AlohaDB REST API (pg_restapi)', " \
	"     'description', COALESCE(pg_catalog.obj_description((SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = $1), 'pg_namespace'), ''), " \
	"     'version', '12.0.0 (PostgREST-compatible)'), " \
	"  'host', $2, 'basePath', $3, 'schemes', pg_catalog.jsonb_build_array('http', 'https'), " \
	"  'consumes', pg_catalog.jsonb_build_array('application/json', 'application/vnd.pgrst.object+json'), " \
	"  'produces', pg_catalog.jsonb_build_array('application/json', 'application/vnd.pgrst.object+json', 'text/csv'), " \
	"  'paths', pg_catalog.jsonb_build_object('/', pg_catalog.jsonb_build_object('get', pg_catalog.jsonb_build_object(" \
	"        'produces', pg_catalog.jsonb_build_array('application/openapi+json', 'application/json'), " \
	"        'responses', pg_catalog.jsonb_build_object('200', pg_catalog.jsonb_build_object('description', 'OK')), " \
	"        'summary', 'OpenAPI description (this document)', 'tags', pg_catalog.jsonb_build_array('Introspection')))) " \
	"    || COALESCE((SELECT pg_catalog.jsonb_object_agg('/' || r.name, pg_catalog.jsonb_strip_nulls(pg_catalog.jsonb_build_object(" \
	"        'get', CASE WHEN r.can_select THEN pg_catalog.jsonb_build_object('tags', pg_catalog.jsonb_build_array(r.name), 'summary', r.descr, " \
	"            'parameters', (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('$ref', '#/parameters/rowFilter.' || r.name || '.' || c.name) ORDER BY c.attnum) FROM cols c WHERE c.oid = r.oid) " \
	"               || '[{\"$ref\": \"#/parameters/select\"}, {\"$ref\": \"#/parameters/order\"}, {\"$ref\": \"#/parameters/range\"}, " \
	"                    {\"$ref\": \"#/parameters/rangeUnit\"}, {\"$ref\": \"#/parameters/offset\"}, {\"$ref\": \"#/parameters/limit\"}, " \
	"                    {\"$ref\": \"#/parameters/preferCount\"}]'::jsonb, " \
	"            'responses', pg_catalog.jsonb_build_object('200', pg_catalog.jsonb_build_object('description', 'OK', " \
	"               'schema', pg_catalog.jsonb_build_object('type', 'array', 'items', pg_catalog.jsonb_build_object('$ref', '#/definitions/' || r.name))), " \
	"               '206', pg_catalog.jsonb_build_object('description', 'Partial Content'))) END, " \
	"        'post', CASE WHEN r.can_insert THEN pg_catalog.jsonb_build_object('tags', pg_catalog.jsonb_build_array(r.name), 'summary', r.descr, " \
	"            'parameters', pg_catalog.jsonb_build_array(pg_catalog.jsonb_build_object('$ref', '#/parameters/body.' || r.name), " \
	"               '{\"$ref\": \"#/parameters/select\"}'::jsonb, '{\"$ref\": \"#/parameters/preferPost\"}'::jsonb), " \
	"            'responses', '{\"201\": {\"description\": \"Created\"}}'::jsonb) END, " \
	"        'patch', CASE WHEN r.can_update THEN pg_catalog.jsonb_build_object('tags', pg_catalog.jsonb_build_array(r.name), 'summary', r.descr, " \
	"            'parameters', (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('$ref', '#/parameters/rowFilter.' || r.name || '.' || c.name) ORDER BY c.attnum) FROM cols c WHERE c.oid = r.oid) " \
	"               || pg_catalog.jsonb_build_array(pg_catalog.jsonb_build_object('$ref', '#/parameters/body.' || r.name), '{\"$ref\": \"#/parameters/preferReturn\"}'::jsonb), " \
	"            'responses', '{\"204\": {\"description\": \"No Content\"}}'::jsonb) END, " \
	"        'delete', CASE WHEN r.can_delete THEN pg_catalog.jsonb_build_object('tags', pg_catalog.jsonb_build_array(r.name), 'summary', r.descr, " \
	"            'parameters', (SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('$ref', '#/parameters/rowFilter.' || r.name || '.' || c.name) ORDER BY c.attnum) FROM cols c WHERE c.oid = r.oid) " \
	"               || '[{\"$ref\": \"#/parameters/preferReturn\"}]'::jsonb, " \
	"            'responses', '{\"204\": {\"description\": \"No Content\"}}'::jsonb) END))) FROM rels r), '{}') " \
	"    || COALESCE((SELECT pg_catalog.jsonb_object_agg('/rpc/' || f.name, pg_catalog.jsonb_strip_nulls(pg_catalog.jsonb_build_object(" \
	"        'post', pg_catalog.jsonb_build_object('tags', pg_catalog.jsonb_build_array('(rpc) ' || f.name), 'summary', f.descr, " \
	"            'parameters', pg_catalog.jsonb_build_array(pg_catalog.jsonb_build_object('name', 'args', 'in', 'body', 'required', true, " \
	"               'schema', pg_catalog.jsonb_build_object('type', 'object', " \
	"                  'required', (SELECT COALESCE(pg_catalog.jsonb_agg(x.n ORDER BY x.o), '[]') FROM pg_catalog.unnest(f.argnames) WITH ORDINALITY x(n, o) WHERE x.o <= f.nrequired AND x.n <> ''), " \
	"                  'properties', (SELECT COALESCE(pg_catalog.jsonb_object_agg(x.n, pg_catalog.jsonb_build_object('format', x.t, 'type', CASE WHEN x.t IN ('integer', 'bigint', 'smallint') THEN 'integer' " \
	"                       WHEN x.t IN ('numeric', 'real', 'double precision') THEN 'number' WHEN x.t = 'boolean' THEN 'boolean' WHEN x.t LIKE '%[]' THEN 'array' " \
	"                       WHEN x.t IN ('json', 'jsonb') THEN 'object' ELSE 'string' END)), '{}') " \
	"                     FROM ROWS FROM (pg_catalog.unnest(f.argnames), pg_catalog.unnest(f.argtypes)) x(n, t) WHERE x.n <> ''))), " \
	"               '{\"$ref\": \"#/parameters/preferParams\"}'::jsonb), " \
	"            'responses', '{\"200\": {\"description\": \"OK\"}}'::jsonb), " \
	"        'get', CASE WHEN f.provolatile <> 'v' THEN pg_catalog.jsonb_build_object('tags', pg_catalog.jsonb_build_array('(rpc) ' || f.name), 'summary', f.descr, " \
	"            'parameters', (SELECT COALESCE(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', x.n, 'in', 'query', 'required', x.o <= f.nrequired, 'type', 'string', 'format', x.t) ORDER BY x.o), '[]') " \
	"                FROM ROWS FROM (pg_catalog.unnest(f.argnames), pg_catalog.unnest(f.argtypes)) WITH ORDINALITY x(n, t, o) WHERE x.n <> ''), " \
	"            'responses', '{\"200\": {\"description\": \"OK\"}}'::jsonb) END))) FROM funcs f), '{}'), " \
	"  'definitions', COALESCE((SELECT pg_catalog.jsonb_object_agg(d.name, d.def) FROM defs d), '{}'), " \
	"  'parameters', COALESCE((SELECT p FROM rowfilters), '{}') " \
	"    || COALESCE((SELECT pg_catalog.jsonb_object_agg('body.' || r.name, pg_catalog.jsonb_build_object('name', r.name, 'in', 'body', 'required', false, " \
	"         'description', r.name, 'schema', pg_catalog.jsonb_build_object('$ref', '#/definitions/' || r.name))) FROM rels r), '{}') " \
	"    || '{\"select\": {\"name\": \"select\", \"in\": \"query\", \"required\": false, \"type\": \"string\", \"description\": \"Filtering Columns\"}, " \
	"        \"order\": {\"name\": \"order\", \"in\": \"query\", \"required\": false, \"type\": \"string\", \"description\": \"Ordering\"}, " \
	"        \"range\": {\"name\": \"Range\", \"in\": \"header\", \"required\": false, \"type\": \"string\", \"description\": \"Limiting and Pagination\"}, " \
	"        \"rangeUnit\": {\"name\": \"Range-Unit\", \"in\": \"header\", \"required\": false, \"type\": \"string\", \"default\": \"items\", \"description\": \"Limiting and Pagination\"}, " \
	"        \"offset\": {\"name\": \"offset\", \"in\": \"query\", \"required\": false, \"type\": \"string\", \"description\": \"Limiting and Pagination\"}, " \
	"        \"limit\": {\"name\": \"limit\", \"in\": \"query\", \"required\": false, \"type\": \"string\", \"description\": \"Limiting and Pagination\"}, " \
	"        \"preferCount\": {\"name\": \"Prefer\", \"in\": \"header\", \"required\": false, \"type\": \"string\", \"enum\": [\"count=none\", \"count=exact\", \"count=planned\", \"count=estimated\"], \"description\": \"Preference\"}, " \
	"        \"preferReturn\": {\"name\": \"Prefer\", \"in\": \"header\", \"required\": false, \"type\": \"string\", \"enum\": [\"return=representation\", \"return=minimal\", \"return=none\"], \"description\": \"Preference\"}, " \
	"        \"preferPost\": {\"name\": \"Prefer\", \"in\": \"header\", \"required\": false, \"type\": \"string\", \"enum\": [\"return=representation\", \"return=minimal\", \"return=none\", \"resolution=ignore-duplicates\", \"resolution=merge-duplicates\"], \"description\": \"Preference\"}, " \
	"        \"preferParams\": {\"name\": \"Prefer\", \"in\": \"header\", \"required\": false, \"type\": \"string\", \"enum\": [\"params=single-object\"], \"description\": \"Preference\"}}'::jsonb" \
	")::text"

static RestApiResponse *
handle_openapi(Ctx *c)
{
	Oid			types[3] = {TEXTOID, TEXTOID, TEXTOID};
	Datum		vals[3];
	char	   *host = restapi_req_header(c->req, "Host");
	RestApiResponse *r;

	vals[0] = CStringGetTextDatum(c->schema);
	vals[1] = CStringGetTextDatum(host ? host : "localhost");
	vals[2] = CStringGetTextDatum(RESTAPI_REST_PATH "/");
	if (SPI_execute_with_args(OPENAPI_SQL, 3, types, vals, NULL, true, 1) != SPI_OK_SELECT ||
		SPI_processed != 1)
		elog(ERROR, "pg_restapi: OpenAPI generation failed");
	r = ok_response(200, c->is_head ? NULL : result_text(0, 1));
	r->content_type = "application/openapi+json; charset=utf-8";
	return r;
}

/* ----------------------------------------------------------------
 * Entry point
 * ---------------------------------------------------------------- */

/* percent-decode a path segment */
static char *
path_segment(const char *s)
{
	char	   *out;

	if (!pgrst_url_decode(s, strlen(s), false, &out))
		return NULL;
	return out;
}

/* request.headers as JSON (lower-case names) */
static char *
headers_json(RestApiRequest *req)
{
	StringInfoData b;
	const char *p = req->hdr_start;
	const char *end = req->hdr_end;
	bool		first = true;

	initStringInfo(&b);
	appendStringInfoChar(&b, '{');
	while (p && end && p < end)
	{
		const char *nl = memchr(p, '\r', end + 1 - p);
		const char *colon;

		if (!nl || nl > end)
			break;
		colon = memchr(p, ':', nl - p);
		if (colon && colon > p)
		{
			const char *v = colon + 1;
			int			vlen;
			char	   *name = pnstrdup(p, colon - p);

			while (v < nl && (*v == ' ' || *v == '\t'))
				v++;
			vlen = nl - v;
			for (char *q = name; *q; q++)
				*q = pg_tolower((unsigned char) *q);
			if (!first)
				appendStringInfoChar(&b, ',');
			first = false;
			escape_json(&b, name);
			appendStringInfoChar(&b, ':');
			escape_json_with_len(&b, v, vlen);
		}
		p = nl + 2;
	}
	appendStringInfoChar(&b, '}');
	return b.data;
}

/* response.status / response.headers set by SQL code (PostgREST-style) */
static void
apply_response_gucs(Ctx *c, RestApiResponse *r)
{
	char	   *st;
	char	   *hj;

	if (SPI_execute("SELECT pg_catalog.current_setting('response.status', true), "
					"pg_catalog.current_setting('response.headers', true)", true, 1) != SPI_OK_SELECT ||
		SPI_processed != 1)
		return;
	st = result_text(0, 1);
	hj = result_text(0, 2);
	if (st && st[0])
	{
		int			s = atoi(st);

		if (s >= 100 && s <= 599)
			r->status_code = s;
	}
	if (hj && hj[0])
	{
		Datum		d;
		ErrorSaveContext escontext = {T_ErrorSaveContext};

		/* [{"Name": "value"}, ...] */
		if (DirectInputFunctionCallSafe(jsonb_in, hj, InvalidOid, -1, (Node *) &escontext, &d) &&
			JB_ROOT_IS_ARRAY(DatumGetJsonbP(d)))
		{
			Jsonb	   *jb = DatumGetJsonbP(d);
			JsonbIterator *it = JsonbIteratorInit(&jb->root);
			JsonbValue	v;
			JsonbIteratorToken tok;
			char	   *name = NULL;

			while ((tok = JsonbIteratorNext(&it, &v, false)) != WJB_DONE)
			{
				if (tok == WJB_KEY)
					name = pnstrdup(v.val.string.val, v.val.string.len);
				else if (tok == WJB_VALUE && name && v.type == jbvString)
				{
					char	   *val = pnstrdup(v.val.string.val, v.val.string.len);

					if (header_safe(name) && header_safe(val) && name[0] && strchr(name, ':') == NULL)
						add_header(c, name, val);
				}
			}
		}
	}
}

static bool
setup_profile(Ctx *c)
{
	char	   *raw = pstrdup(restapi_rest_schemas ? restapi_rest_schemas : "");
	char	   *prof;
	ListCell   *lc;

	if (!SplitIdentifierString(raw, ',', &c->schemas) || c->schemas == NIL)
		return fail(c, 404, "PGRST002", "/rest/v1 is disabled: set pg_restapi.rest_schemas", NULL, NULL);
	c->schema = linitial(c->schemas);
	prof = restapi_req_header(c->req, c->is_read ? "Accept-Profile" : "Content-Profile");
	if (prof && prof[0])
	{
		bool		found = false;

		foreach(lc, c->schemas)
			if (strcmp(lfirst(lc), prof) == 0)
			{
				c->schema = lfirst(lc);
				found = true;
			}
		if (!found)
		{
			StringInfoData l;

			initStringInfo(&l);
			foreach(lc, c->schemas)
				appendStringInfo(&l, "%s%s", l.len ? ", " : "", (char *) lfirst(lc));
			return fail(c, 406, "PGRST106", psprintf("Invalid schema: %s", prof),
						NULL, psprintf("Only the following schemas are exposed: %s", l.data));
		}
	}
	if (list_length(c->schemas) > 1)
		add_header(c, "Content-Profile", c->schema);
	return true;
}

static bool
setup_accept(Ctx *c)
{
	char	   *accept = restapi_req_header(c->req, "Accept");
	char	   *tok;
	char	   *save;

	if (accept == NULL || accept[0] == '\0')
		return true;
	/* first acceptable media type wins */
	for (tok = strtok_r(accept, ",", &save); tok; tok = strtok_r(NULL, ",", &save))
	{
		char	   *semi;
		bool		strip;

		while (*tok == ' ')
			tok++;
		semi = strchr(tok, ';');
		strip = semi && strstr(semi, "nulls=stripped") != NULL;
		if (semi)
			*semi = '\0';
		for (int n = strlen(tok); n > 0 && tok[n - 1] == ' '; n--)
			tok[n - 1] = '\0';
		if (strcmp(tok, "application/json") == 0 || strcmp(tok, "*/*") == 0 ||
			strcmp(tok, "application/*") == 0 || strcmp(tok, "application/openapi+json") == 0)
			return true;
		if (strcmp(tok, "application/vnd.pgrst.array+json") == 0 ||
			strcmp(tok, "application/vnd.pgrst.array") == 0)
		{
			c->strip_nulls = strip;
			return true;
		}
		if (strcmp(tok, "application/vnd.pgrst.object+json") == 0 ||
			strcmp(tok, "application/vnd.pgrst.object") == 0)
		{
			c->singular = true;
			c->strip_nulls = strip;
			return true;
		}
		if (strcmp(tok, "text/csv") == 0)
		{
			c->csv = true;
			return true;
		}
	}
	return fail(c, 406, "PGRST107",
				psprintf("None of these media types are available: %s",
						 restapi_req_header(c->req, "Accept")), NULL, NULL);
}

static RestApiResponse *
dispatch(Ctx *c, const char *rest)
{
	if (rest[0] == '\0' || strcmp(rest, "/") == 0)
	{
		if (!c->is_read)
		{
			fail(c, 405, "PGRST117", psprintf("Unsupported HTTP method: %s", c->method), NULL, NULL);
			return NULL;
		}
		return handle_openapi(c);
	}
	if (strncmp(rest, "/rpc/", 5) == 0)
	{
		char	   *fname = path_segment(rest + 5);

		if (fname == NULL || fname[0] == '\0' || strchr(fname, '/'))
		{
			fail(c, 404, "PGRST202", "Could not find the function in the schema cache", NULL, NULL);
			return NULL;
		}
		return handle_rpc(c, fname);
	}
	{
		char	   *relname = path_segment(rest + 1);

		if (relname == NULL || relname[0] == '\0' || strchr(rest + 1, '/'))
		{
			fail(c, 404, "PGRST125", psprintf("Invalid path specified in request URL"), NULL, NULL);
			return NULL;
		}
		if (c->is_read)
			return handle_read(c, relname);
		if (strcmp(c->method, "POST") == 0)
			return handle_insert(c, relname);
		if (strcmp(c->method, "PATCH") == 0)
			return handle_update_delete(c, relname, false);
		if (strcmp(c->method, "DELETE") == 0)
			return handle_update_delete(c, relname, true);
		if (strcmp(c->method, "PUT") == 0)
			return handle_put(c, relname);
		fail(c, 405, "PGRST117", psprintf("Unsupported HTTP method: %s", c->method), NULL, NULL);
		return NULL;
	}
}

/* turn an authentication failure ({"error": ...}) into the PostgREST shape */
static RestApiResponse *
auth_error(RestApiRequest *req, RestApiResponse *r)
{
	char	   *msg = json_member(r->body, "error");

	if (r->status_code == 401)
		return pgrst_error(401, "PGRST301", msg ? msg : "JWT invalid", NULL, NULL);
	/* no credentials and no anonymous role */
	if (r->status_code == 403 && req->authorization[0] == '\0' && req->apikey[0] == '\0' &&
		(restapi_default_role == NULL || restapi_default_role[0] == '\0'))
		return pgrst_error(401, "PGRST302", "Anonymous access is disabled", msg, NULL);
	if (r->status_code == 403)
		return pgrst_error(r->status_code, "PGRST302", msg ? msg : "Anonymous access is disabled", NULL, NULL);
	return pgrst_error(r->status_code, "PGRST000", msg ? msg : "authentication failed", NULL, NULL);
}

RestApiResponse *
restapi_handle_postgrest(RestApiRequest *req, MemoryContext resp_cxt)
{
	RestApiResponse *volatile resp = NULL;
	ErrorData  *volatile edata = NULL;
	volatile bool anon = true;
	StringInfoData *volatile hdrs_out = NULL;
	const char *rest = req->path + strlen(RESTAPI_REST_PATH);

	MemoryContextSwitchTo(resp_cxt);

	if (strcmp(req->method, "GET") != 0 && strcmp(req->method, "HEAD") != 0 &&
		strcmp(req->method, "POST") != 0 && strcmp(req->method, "PATCH") != 0 &&
		strcmp(req->method, "PUT") != 0 && strcmp(req->method, "DELETE") != 0)
		return pgrst_error(405, "PGRST117", psprintf("Unsupported HTTP method: %s", req->method), NULL, NULL);

	hdrs_out = palloc0(sizeof(StringInfoData));
	initStringInfo(hdrs_out);

	PG_TRY();
	{
		RestApiResponse *r;
		Ctx			c;
		char	   *err = NULL;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());
		pgstat_report_activity(STATE_RUNNING, "pg_restapi: /rest/v1");

		memset(&c, 0, sizeof(c));
		c.req = req;
		c.method = req->method;
		c.is_head = strcmp(req->method, "HEAD") == 0;
		c.is_read = c.is_head || strcmp(req->method, "GET") == 0;
		initStringInfo(&c.hdrs);
		initStringInfo(&c.applied);
		c.ra = "\"_pgrst_0\"";
		pgrst_parse_prefer(restapi_req_header(req, "Prefer"), &c.prefer);

		r = restapi_authenticate(req, "REST API");
		if (r != NULL)
			r = auth_error(req, r);
		else
		{
			anon = (restapi_default_role && strcmp(req->role, restapi_default_role) == 0) ||
				strcmp(req->role, "anon") == 0;
			if (c.is_read)
				SPI_execute("SET LOCAL transaction_read_only = on", false, 0);

			if (c.prefer.strict && c.prefer.invalid)
				fail(&c, 400, "PGRST122", "Invalid preferences given with handling=strict",
					 psprintf("Invalid preferences: %s", c.prefer.invalid), NULL);
			else if (setup_profile(&c) && setup_accept(&c) &&
					 pgrst_parse_query_string(req->query, &c.params, &c.nparams, &err))
			{
				Oid			types[4] = {TEXTOID, TEXTOID, TEXTOID, TEXTOID};
				Datum		vals[4];
				char	   *sp = strcmp(c.schema, "public") == 0 ? qi("public") :
					psprintf("%s, %s", qi(c.schema), qi("public"));

				vals[0] = CStringGetTextDatum(sp);
				vals[1] = CStringGetTextDatum(req->method);
				vals[2] = CStringGetTextDatum(req->path);
				vals[3] = CStringGetTextDatum(headers_json(req));
				if (SPI_execute_with_args("SELECT pg_catalog.set_config('search_path', $1, true), "
										  "pg_catalog.set_config('request.method', $2, true), "
										  "pg_catalog.set_config('request.path', $3, true), "
										  "pg_catalog.set_config('request.headers', $4, true)",
										  4, types, vals, NULL, false, 1) != SPI_OK_SELECT)
					elog(ERROR, "could not set request settings");
				if (c.prefer.timezone)
				{
					/* an unknown zone is an error (22023) */
					vals[0] = CStringGetTextDatum(c.prefer.timezone);
					if (SPI_execute_with_args("SELECT pg_catalog.set_config('timezone', $1, true)",
											  1, types, vals, NULL, false, 1) != SPI_OK_SELECT)
						elog(ERROR, "could not set the time zone");
					applied(&c, psprintf("timezone=%s", c.prefer.timezone));
				}

				if (c.prefer.tx == 2)
				{
					c.rollback = true;
					applied(&c, "tx=rollback");
				}
				r = dispatch(&c, rest);
			}
			else if (err)
				fail(&c, 400, "PGRST100", err, NULL, NULL);
			if (r == NULL)
			{
				r = c.err ? c.err : pgrst_error(500, "PGRST000", "internal error", NULL, NULL);
				c.rollback = true;
			}
			else if (r->status_code < 400)
			{
				apply_response_gucs(&c, r);
				if (c.strip_nulls && r->body && r->body_len > 0)
				{
					Oid			types[1] = {TEXTOID};
					Datum		vals[1];

					vals[0] = CStringGetTextDatum(r->body);
					if (SPI_execute_with_args("SELECT pg_catalog.json_strip_nulls($1::pg_catalog.json)::text",
											  1, types, vals, NULL, true, 1) != SPI_OK_SELECT)
						elog(ERROR, "could not strip nulls");
					r->body = result_text(0, 1);
					r->body_len = strlen(r->body);
				}
			}
			if (c.applied.len > 0)
				add_header(&c, "Preference-Applied", c.applied.data);
		}

		MemoryContextSwitchTo(resp_cxt);
		resp = palloc0(sizeof(RestApiResponse));
		resp->status_code = r->status_code;
		resp->content_type = r->content_type ? r->content_type :
			(c.csv && r->status_code < 300 ? "text/csv; charset=utf-8" :
			 (c.singular && r->status_code < 300 ? "application/vnd.pgrst.object+json; charset=utf-8" :
			  "application/json; charset=utf-8"));
		resp->body = r->body ? pnstrdup(r->body, r->body_len) : NULL;
		resp->body_len = r->body ? r->body_len : 0;
		appendStringInfoString(&c.hdrs, EXPOSE_HEADERS);
		resp->headers = pstrdup(c.hdrs.data);

		PopActiveSnapshot();
		SPI_finish();
		if (resp->status_code >= 400 || c.rollback)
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
		resetStringInfo(hdrs_out);
		resp = error_from_edata(edata, anon, hdrs_out);
		appendStringInfoString(hdrs_out, EXPOSE_HEADERS);
		resp->headers = hdrs_out->data;
		resp->content_type = "application/json; charset=utf-8";
		if (resp->status_code >= 500)
			ereport(LOG,
					(errmsg("pg_restapi: /rest/v1 %s %s failed: %s", req->method, req->path,
							edata->message ? edata->message : "error")));
	}
	return resp;
}
