/*-------------------------------------------------------------------------
 *
 * restapi_realtime_cdc.c
 *	  postgres_changes for the Realtime endpoint of pg_restapi: row changes
 *	  of the tables in the publication pg_restapi.realtime_publication
 *	  (default "supabase_realtime"), delivered to subscribed channels after
 *	  an authorization check as each subscriber.
 *
 *	  Change capture: logical decoding.  While there are postgres_changes
 *	  subscribers the worker holds a TEMPORARY logical replication slot
 *	  with the built-in pgoutput plugin and polls it from its event loop
 *	  (pg_logical_slot_get_binary_changes(), every
 *	  pg_restapi.realtime_poll_interval, and only when the WAL flush
 *	  position has moved).  Why this and not triggers into a queue table:
 *	    - opting a table in is just
 *	      "ALTER PUBLICATION supabase_realtime ADD TABLE t": no triggers to
 *	      install or keep in sync, no write amplification or queue bloat on
 *	      the application's tables; publication row filters and column
 *	      lists apply too;
 *	    - changes arrive in commit order, whole transactions at a time, with
 *	      the commit timestamp; a queue table filled by triggers is ordered
 *	      by insertion (sequence) order, which is not commit order, so a
 *	      reader would have to deal with gaps from in-flight transactions;
 *	    - REPLICA IDENTITY decides what old values are available, as for
 *	      any logical replication consumer (FULL gives complete old rows);
 *	    - the slot is temporary, so it disappears when the worker exits or
 *	      crashes and never retains WAL for a dead consumer; it is created
 *	      when the first subscriber arrives (lock_timeout bounded, retried)
 *	      and dropped after pg_restapi.realtime_slot_idle_timeout without
 *	      subscribers.  Changes made while nobody is subscribed are not
 *	      delivered later.
 *	  It needs wal_level = logical; without it postgres_changes report an
 *	  error to the channel while broadcast and presence keep working.
 *
 *	  Authorization: for every change, the subscribers it may concern
 *	  (event, schema, table) are grouped by identity (role + JWT claims),
 *	  and one query per identity runs as that role with its claims
 *	  (SET LOCAL ROLE, request.jwt.claims) in a subtransaction that is
 *	  always rolled back.  The query evaluates, over the changed row
 *	  rebuilt from the decoded values (not the current table contents):
 *	    - the table's RLS policies that apply to that role for SELECT
 *	      (permissive ones OR'ed, restrictive ones AND'ed, as the executor
 *	      combines them), unless RLS is off, the role has BYPASSRLS or owns
 *	      the table without FORCE ROW LEVEL SECURITY;
 *	    - each subscription's filter;
 *	  and returns the record without the columns the role has no SELECT
 *	  privilege on.  A role without SELECT on the table gets nothing.
 *	  For UPDATE the new row decides; for DELETE the old row, if the table
 *	  has REPLICA IDENTITY FULL; otherwise (only the key is known) the
 *	  delete is sent with only the key columns.  With RLS
 *	  in force, old_record only carries the replica identity (key) columns.
 *	  TRUNCATE (pgoutput 'T' messages) goes to TRUNCATE/"*" subscriptions
 *	  of roles with SELECT on the table, without row data (no RLS, filters
 *	  ignored): see deliver_truncate().
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_realtime_cdc.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_type.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "pgtime.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/datetime.h"
#include "utils/hsearch.h"
#include "utils/json.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"

#include "pg_restapi.h"
#include "restapi_realtime.h"

typedef enum
{
	CDC_NOSLOT,
	CDC_READY
} CdcState;

static dlist_head rt_subs = DLIST_STATIC_INIT(rt_subs);
static int	rt_nsubs = 0;
static uint32 rt_next_sub_id = 0;
static CdcState cdc_state = CDC_NOSLOT;
static char cdc_slot[NAMEDATALEN];
static TimestampTz cdc_retry_at = 0;
static TimestampTz cdc_last_poll = 0;
static TimestampTz cdc_idle_since = 0;
static XLogRecPtr cdc_last_flush = InvalidXLogRecPtr;
static bool cdc_warned = false;
static int	cdc_backoff_s = 0;
static MemoryContext CdcContext = NULL;
static HTAB *rt_rels = NULL;

/* relation as described by pgoutput 'R' messages */
typedef struct RtRel
{
	Oid			relid;			/* hash key */
	char	   *nspname;
	char	   *relname;
	char		replident;
	int			natts;
	char	  **attnames;
	bool	   *attkey;
} RtRel;

typedef struct RtTuple
{
	int			ncols;
	char	   *kind;			/* 'n', 'u', 't' (or 'b') per column */
	char	  **vals;
} RtTuple;

/* per poll caches */
typedef struct RtCatInfo
{
	Oid			relid;
	int			natts;
	char	  **names;
	char	  **typnames;
	bool	   *pk;				/* primary key column */
	bool		has_pk;
} RtCatInfo;

typedef struct RtAuthInfo
{
	Oid			relid;
	char	   *role;
	bool		can_select;
	bool		bypass;			/* RLS does not restrict this role */
	char	   *policy;			/* SQL condition */
	List	   *hidden;			/* columns without SELECT privilege */
} RtAuthInfo;

static MemoryContext poll_cxt = NULL;
static List *poll_catinfo = NIL;
static List *poll_auth = NIL;
static char poll_commit_ts[64];

/* ----------------------------------------------------------------
 * Subscriptions
 * ---------------------------------------------------------------- */

bool
rt_cdc_available(const char **why)
{
	if (wal_level < WAL_LEVEL_LOGICAL)
	{
		*why = "postgres_changes need wal_level = logical";
		return false;
	}
	return true;
}

static bool
ident_ok(const char *s)
{
	return s && s[0] && strlen(s) < NAMEDATALEN;
}

/* split a filter at commas outside parentheses and double quotes */
static List *
split_filter(const char *f)
{
	List	   *out = NIL;
	int			depth = 0;
	bool		inq = false;
	const char *start = f;

	for (const char *p = f;; p++)
	{
		if (*p == '\0' || (*p == ',' && depth == 0 && !inq))
		{
			out = lappend(out, pnstrdup(start, p - start));
			if (*p == '\0')
				break;
			start = p + 1;
			continue;
		}
		if (*p == '\\' && inq && p[1])
			p++;
		else if (*p == '"')
			inq = !inq;
		else if (!inq && *p == '(')
			depth++;
		else if (!inq && *p == ')')
			depth--;
	}
	return out;
}

/* a value, double-quoted or not */
static char *
filter_value(const char *v, int len)
{
	StringInfoData b;

	initStringInfo(&b);
	if (len >= 2 && v[0] == '"' && v[len - 1] == '"')
	{
		for (int i = 1; i < len - 1; i++)
		{
			if (v[i] == '\\' && i + 1 < len - 1)
				i++;
			appendStringInfoChar(&b, v[i]);
		}
	}
	else
		appendBinaryStringInfo(&b, v, len);
	return b.data;
}

/* SQL literal of type typ */
static void
typed_literal(StringInfo sql, const char *val, const char *typ)
{
	appendStringInfo(sql, "%s::%s", quote_literal_cstr(val), typ);
}

/*
 * Compile one "column=op.value" condition; returns an error message or
 * NULL.  Column type and privilege are checked here.
 */
static char *
compile_condition(StringInfo sql, const char *cond, Oid relid, const char *alias,
				  const char *role, List **cols)
{
	const char *eq = strchr(cond, '=');
	char	   *col;
	const char *op;
	const char *dot;
	char	   *opname;
	const char *val;
	bool		negate = false;
	char	   *typ;
	char	   *qcol;
	Oid			types[3] = {OIDOID, TEXTOID, TEXTOID};
	Datum		vals[3];

	if (eq == NULL || eq == cond)
		return psprintf("invalid filter \"%s\" (expected column=operator.value)", cond);
	col = pnstrdup(cond, eq - cond);
	op = eq + 1;
	if (strncmp(op, "not.", 4) == 0)
	{
		negate = true;
		op += 4;
	}
	dot = strchr(op, '.');
	if (dot == NULL)
		return psprintf("invalid filter \"%s\" (expected column=operator.value)", cond);
	opname = pnstrdup(op, dot - op);
	val = dot + 1;

	vals[0] = ObjectIdGetDatum(relid);
	vals[1] = CStringGetTextDatum(col);
	vals[2] = CStringGetTextDatum(role);
	if (SPI_execute_with_args("SELECT pg_catalog.format_type(a.atttypid, a.atttypmod), "
							  "pg_catalog.has_column_privilege($3::name, a.attrelid, a.attnum, 'SELECT') "
							  "FROM pg_catalog.pg_attribute a "
							  "WHERE a.attrelid = $1 AND a.attname = $2 AND a.attnum > 0 AND NOT a.attisdropped",
							  3, types, vals, NULL, true, 1) != SPI_OK_SELECT)
		elog(ERROR, "catalog lookup failed");
	if (SPI_processed != 1)
		return psprintf("column \"%s\" does not exist", col);
	if (strcmp(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2), "t") != 0)
		return psprintf("permission denied for column \"%s\"", col);
	typ = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
	qcol = psprintf("%s.%s", alias, quote_identifier(col));
	*cols = lappend(*cols, col);

	appendStringInfoString(sql, negate ? "(NOT (" : "((");
	if (strcmp(opname, "eq") == 0 || strcmp(opname, "neq") == 0 ||
		strcmp(opname, "lt") == 0 || strcmp(opname, "lte") == 0 ||
		strcmp(opname, "gt") == 0 || strcmp(opname, "gte") == 0 ||
		strcmp(opname, "isdistinct") == 0)
	{
		const char *sqlop =
			strcmp(opname, "eq") == 0 ? "=" :
			strcmp(opname, "neq") == 0 ? "<>" :
			strcmp(opname, "lt") == 0 ? "<" :
			strcmp(opname, "lte") == 0 ? "<=" :
			strcmp(opname, "gt") == 0 ? ">" :
			strcmp(opname, "gte") == 0 ? ">=" : "IS DISTINCT FROM";

		appendStringInfo(sql, "%s %s ", qcol, sqlop);
		typed_literal(sql, filter_value(val, strlen(val)), typ);
	}
	else if (strcmp(opname, "in") == 0)
	{
		size_t		vlen = strlen(val);
		List	   *items;
		ListCell   *lc;
		char	   *inner;

		if (vlen < 2 || val[0] != '(' || val[vlen - 1] != ')')
			return psprintf("invalid filter \"%s\" (in needs a list: in.(a,b))", cond);
		inner = pnstrdup(val + 1, vlen - 2);
		items = split_filter(inner);
		if (list_length(items) > 100)
			return pstrdup("in filter has more than 100 values");
		appendStringInfo(sql, "%s IN (", qcol);
		foreach(lc, items)
		{
			char	   *it = lfirst(lc);

			if (lc != list_head(items))
				appendStringInfoString(sql, ", ");
			typed_literal(sql, filter_value(it, strlen(it)), typ);
		}
		appendStringInfoChar(sql, ')');
	}
	else if (strcmp(opname, "like") == 0 || strcmp(opname, "ilike") == 0 ||
			 strcmp(opname, "match") == 0 || strcmp(opname, "imatch") == 0)
	{
		char	   *pat = filter_value(val, strlen(val));
		const char *sqlop = strcmp(opname, "like") == 0 ? "LIKE" :
			strcmp(opname, "ilike") == 0 ? "ILIKE" :
			strcmp(opname, "match") == 0 ? "~" : "~*";

		if (opname[1] == 'l' || opname[0] == 'l')
		{
			/* as in /rest/v1 filters: * is the wildcard */
			for (char *p = pat; *p; p++)
				if (*p == '*')
					*p = '%';
		}
		appendStringInfo(sql, "%s::text %s %s", qcol, sqlop, quote_literal_cstr(pat));
	}
	else if (strcmp(opname, "is") == 0)
	{
		if (pg_strcasecmp(val, "null") == 0)
			appendStringInfo(sql, "%s IS NULL", qcol);
		else if (pg_strcasecmp(val, "true") == 0)
			appendStringInfo(sql, "%s IS TRUE", qcol);
		else if (pg_strcasecmp(val, "false") == 0)
			appendStringInfo(sql, "%s IS FALSE", qcol);
		else if (pg_strcasecmp(val, "unknown") == 0)
			appendStringInfo(sql, "%s IS UNKNOWN", qcol);
		else
			return psprintf("invalid filter \"%s\" (is takes null, true, false or unknown)", cond);
	}
	else
		return psprintf("unsupported filter operator \"%s\"", opname);
	appendStringInfoString(sql, "))");
	return NULL;
}

typedef struct FilterProbe
{
	const char *role;
	const char *claims;
	const char *sql;
} FilterProbe;

static void
filter_probe(void *arg)
{
	FilterProbe *p = arg;

	rt_set_identity(p->role, p->claims);
	if (SPI_execute(p->sql, true, 0) != SPI_OK_SELECT)
		elog(ERROR, "filter check failed");
}

static int
parse_events(const char *event)
{
	if (event == NULL)
		return 0;
	if (strcmp(event, "*") == 0)
		return RT_EV_INSERT | RT_EV_UPDATE | RT_EV_DELETE | RT_EV_TRUNCATE;
	if (pg_strcasecmp(event, "INSERT") == 0)
		return RT_EV_INSERT;
	if (pg_strcasecmp(event, "UPDATE") == 0)
		return RT_EV_UPDATE;
	if (pg_strcasecmp(event, "DELETE") == 0)
		return RT_EV_DELETE;
	if (pg_strcasecmp(event, "TRUNCATE") == 0)
		return RT_EV_TRUNCATE;
	return 0;
}

static char *prepare_sub(RtChannel *ch, RtPgSub *sub, const char *event,
						 const char *schema, const char *table, const char *filter,
						 List *select_cols);

static List *
copy_str_list(MemoryContext cxt, List *l)
{
	List	   *out = NIL;
	ListCell   *lc;
	MemoryContext old = MemoryContextSwitchTo(cxt);

	foreach(lc, l)
		out = lappend(out, pstrdup((char *) lfirst(lc)));
	MemoryContextSwitchTo(old);
	return out;
}

static char *
str_copy(MemoryContext cxt, const char *s)
{
	return s ? MemoryContextStrdup(cxt, s) : NULL;
}

/*
 * Validate and compile a postgres_changes request for ch (as its role).
 * Runs inside the join transaction (SPI); the result is copied into ch->cxt
 * (SPI calls leave CurrentMemoryContext in SPI's procedure context).
 */
char *
rt_cdc_prepare_sub(RtChannel *ch, RtPgSub *sub, const char *event,
				   const char *schema, const char *table, const char *filter,
				   List *select_cols)
{
	char	   *err = prepare_sub(ch, sub, event, schema, table, filter, select_cols);

	if (err)
		return err;
	sub->schema = str_copy(ch->cxt, sub->schema);
	sub->table = str_copy(ch->cxt, sub->table);
	sub->filter_sql = str_copy(ch->cxt, sub->filter_sql);
	sub->filter_cols = copy_str_list(ch->cxt, sub->filter_cols);
	sub->select_cols = copy_str_list(ch->cxt, sub->select_cols);
	return NULL;
}

static char *
prepare_sub(RtChannel *ch, RtPgSub *sub, const char *event,
			const char *schema, const char *table, const char *filter,
			List *select_cols)
{
	Oid			relid = InvalidOid;
	char	   *alias = NULL;
	bool		isnull;
	Oid			types[3] = {TEXTOID, TEXTOID, TEXTOID};
	Datum		vals[3];

	sub->ch = ch;
	sub->events = parse_events(event);
	if (sub->events == 0)
		return psprintf("invalid event \"%s\" (INSERT, UPDATE, DELETE, TRUNCATE or *)",
						event ? event : "");
	if (schema == NULL || schema[0] == '\0')
		return pstrdup("schema is required");
	sub->schema = strcmp(schema, "*") == 0 ? NULL : pstrdup(schema);
	sub->table = (table == NULL || strcmp(table, "*") == 0) ? NULL : pstrdup(table);
	if ((sub->schema && !ident_ok(sub->schema)) || (sub->table && !ident_ok(sub->table)))
		return pstrdup("invalid schema or table name");
	if (sub->schema == NULL && sub->table != NULL)
		return pstrdup("a table needs a schema");
	if ((filter && filter[0]) && sub->table == NULL)
		return pstrdup("filters need a specific table");
	if (select_cols != NIL && sub->table == NULL)
		return pstrdup("select needs a specific table");

	if (sub->schema && sub->table)
	{
		vals[0] = CStringGetTextDatum(sub->schema);
		vals[1] = CStringGetTextDatum(sub->table);
		vals[2] = CStringGetTextDatum(ch->role);
		if (SPI_execute_with_args("SELECT c.oid, "
								  "pg_catalog.has_table_privilege($3::name, c.oid, 'SELECT') "
								  "OR pg_catalog.has_any_column_privilege($3::name, c.oid, 'SELECT') "
								  "FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
								  "WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')",
								  3, types, vals, NULL, true, 1) != SPI_OK_SELECT)
			elog(ERROR, "catalog lookup failed");
		if (SPI_processed != 1)
			return psprintf("table %s.%s does not exist", sub->schema, sub->table);
		if (strcmp(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2), "t") != 0)
			return psprintf("permission denied for table %s.%s", sub->schema, sub->table);
		relid = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1,
											   &isnull));
		alias = pstrdup(quote_identifier(sub->table));
	}
	else if (sub->schema)
	{
		vals[0] = CStringGetTextDatum(sub->schema);
		if (SPI_execute_with_args("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1",
								  1, types, vals, NULL, true, 1) != SPI_OK_SELECT)
			elog(ERROR, "catalog lookup failed");
		if (SPI_processed != 1)
			return psprintf("schema %s does not exist", sub->schema);
	}

	if (filter && filter[0])
	{
		StringInfoData sql;
		List	   *conds = split_filter(filter);
		ListCell   *lc;
		FilterProbe fp;
		char	   *err = NULL;

		initStringInfo(&sql);
		foreach(lc, conds)
		{
			if (lc != list_head(conds))
				appendStringInfoString(&sql, " AND ");
			err = compile_condition(&sql, lfirst(lc), relid, alias, ch->role,
									&sub->filter_cols);
			if (err)
				return err;
		}
		sub->filter_sql = sql.data;

		/* values must convert to the column types (checked as the role) */
		fp.role = ch->role;
		fp.claims = ch->claims;
		fp.sql = psprintf("SELECT 1 FROM (SELECT (NULL::%s.%s).*) AS %s WHERE %s LIMIT 0",
						  quote_identifier(sub->schema), alias, alias, sub->filter_sql);
		if (!rt_subxact_probe(filter_probe, &fp, &err))
			return psprintf("invalid filter: %s", err);
	}

	if (select_cols != NIL)
	{
		ListCell   *lc;

		foreach(lc, select_cols)
		{
			vals[0] = ObjectIdGetDatum(relid);
			vals[1] = CStringGetTextDatum((char *) lfirst(lc));
			vals[2] = CStringGetTextDatum(ch->role);
			types[0] = OIDOID;
			if (SPI_execute_with_args("SELECT pg_catalog.has_column_privilege($3::name, a.attrelid, a.attnum, 'SELECT') "
									  "FROM pg_catalog.pg_attribute a "
									  "WHERE a.attrelid = $1 AND a.attname = $2 AND a.attnum > 0 AND NOT a.attisdropped",
									  3, types, vals, NULL, true, 1) != SPI_OK_SELECT)
				elog(ERROR, "catalog lookup failed");
			types[0] = TEXTOID;
			if (SPI_processed != 1)
				return psprintf("column \"%s\" does not exist", (char *) lfirst(lc));
			if (strcmp(SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1), "t") != 0)
				return psprintf("permission denied for column \"%s\"", (char *) lfirst(lc));
			sub->select_cols = lappend(sub->select_cols, pstrdup(lfirst(lc)));
		}
	}

	sub->id = ++rt_next_sub_id;
	if (sub->id == 0)
		sub->id = ++rt_next_sub_id;
	return NULL;
}

void
rt_cdc_add_sub(RtPgSub *sub)
{
	dlist_push_tail(&rt_subs, &sub->node);
	rt_nsubs++;
}

void
rt_cdc_remove_sub(RtPgSub *sub)
{
	dlist_delete(&sub->node);
	if (--rt_nsubs == 0)
		cdc_idle_since = GetCurrentTimestamp();
}

void
rt_cdc_channel_joined(RtChannel *ch)
{
	const char *why;

	if (!rt_cdc_available(&why))
	{
		rt_channel_system(ch, "postgres_changes", "error", why);
		return;
	}
	if (cdc_state == CDC_READY)
	{
		rt_channel_system(ch, "postgres_changes", "ok", "Subscribed to PostgreSQL");
		ch->pg_ready_sent = true;
	}
	else
		cdc_retry_at = 0;		/* try to create the slot right away */
}

/* ----------------------------------------------------------------
 * Slot management
 * ---------------------------------------------------------------- */

typedef struct SlotCtx
{
	bool		create;
	bool		missing_pub;
	bool		exists;
} SlotCtx;

static void
slot_exists_xact(void *arg)
{
	SlotCtx    *s = arg;
	Oid			types[1] = {TEXTOID};
	Datum		vals[1] = {CStringGetTextDatum(cdc_slot)};

	if (SPI_execute_with_args("SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1::name",
							  1, types, vals, NULL, true, 1) != SPI_OK_SELECT)
		elog(ERROR, "catalog lookup failed");
	s->exists = SPI_processed == 1;
}

/* after a failed poll: is our slot still there? (if unsure, say yes) */
static bool
cdc_slot_exists(void)
{
	SlotCtx		s = {false, false, true};

	(void) rt_run_in_xact(slot_exists_xact, &s, "pg_restapi: realtime slot");
	return s.exists;
}

static void
slot_xact(void *arg)
{
	SlotCtx    *s = arg;
	Oid			types[1] = {TEXTOID};
	Datum		vals[1];

	vals[0] = CStringGetTextDatum(cdc_slot);
	if (s->create)
	{
		Datum		pv[1] = {CStringGetTextDatum(rt_publication ? rt_publication : "")};

		if (SPI_execute_with_args("SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1",
								  1, types, pv, NULL, true, 1) != SPI_OK_SELECT)
			elog(ERROR, "catalog lookup failed");
		if (SPI_processed == 0)
		{
			s->missing_pub = true;
			return;
		}
		/* waits for running transactions: bounded, retried later */
		SPI_execute("SET LOCAL lock_timeout = '500ms'", false, 0);
		SPI_execute("SET LOCAL log_min_messages = fatal", false, 0);
		if (SPI_execute_with_args("SELECT pg_catalog.pg_create_logical_replication_slot($1::name, 'pgoutput', true)",
								  1, types, vals, NULL, false, 1) != SPI_OK_SELECT)
			elog(ERROR, "could not create replication slot");
	}
	else
		SPI_execute_with_args("SELECT pg_catalog.pg_drop_replication_slot($1::name) "
							  "WHERE EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1::name)",
							  1, types, vals, NULL, false, 0);
}

static void
cdc_create_slot(void)
{
	SlotCtx		s = {true, false, false};
	dlist_iter	it;

	snprintf(cdc_slot, sizeof(cdc_slot), "%s_%d",
			 rt_slot_prefix && rt_slot_prefix[0] ? rt_slot_prefix : "pg_restapi_realtime",
			 MyProcPid);
	for (char *p = cdc_slot; *p; p++)
	{
		*p = pg_tolower((unsigned char) *p);
		if (!((*p >= 'a' && *p <= 'z') || (*p >= '0' && *p <= '9') || *p == '_'))
			*p = '_';
	}
	if (!rt_run_in_xact(slot_xact, &s, "pg_restapi: realtime slot") || s.missing_pub)
	{
		if (s.missing_pub && !cdc_warned)
			ereport(WARNING,
					(errmsg("pg_restapi: publication \"%s\" does not exist; postgres_changes are not delivered",
							rt_publication),
					 errhint("CREATE PUBLICATION %s; ALTER PUBLICATION %s ADD TABLE ...",
							 rt_publication, rt_publication)));
		cdc_warned = true;
		/* back off: 2 s, doubling up to 60 s (e.g. max_replication_slots) */
		cdc_backoff_s = Min(Max(cdc_backoff_s * 2, 2), 60);
		cdc_retry_at = GetCurrentTimestamp() + (int64) cdc_backoff_s * USECS_PER_SEC;
		return;
	}
	cdc_warned = false;
	cdc_backoff_s = 0;
	cdc_state = CDC_READY;
	cdc_last_flush = InvalidXLogRecPtr;
	elog(LOG, "pg_restapi: realtime replication slot \"%s\" created", cdc_slot);

	dlist_foreach(it, &rt_subs)
	{
		RtPgSub    *sub = dlist_container(RtPgSub, node, it.cur);

		if (!sub->ch->pg_ready_sent)
		{
			rt_channel_system(sub->ch, "postgres_changes", "ok", "Subscribed to PostgreSQL");
			sub->ch->pg_ready_sent = true;
		}
	}
}

static void
cdc_drop_slot(void)
{
	SlotCtx		s = {false, false, false};

	(void) rt_run_in_xact(slot_xact, &s, "pg_restapi: realtime slot");
	cdc_state = CDC_NOSLOT;
	if (rt_rels)
	{
		hash_destroy(rt_rels);
		rt_rels = NULL;
	}
	elog(LOG, "pg_restapi: realtime replication slot \"%s\" dropped (no subscribers)", cdc_slot);
}

/* ----------------------------------------------------------------
 * pgoutput protocol (version 1) reader
 * ---------------------------------------------------------------- */

typedef struct PgoReader
{
	const uint8 *p;
	const uint8 *end;
	bool		bad;
} PgoReader;

static uint8
rd_u8(PgoReader *r)
{
	if (r->p + 1 > r->end)
	{
		r->bad = true;
		return 0;
	}
	return *r->p++;
}

static uint32
rd_u32(PgoReader *r)
{
	uint32		v;

	if (r->p + 4 > r->end)
	{
		r->bad = true;
		return 0;
	}
	v = ((uint32) r->p[0] << 24) | ((uint32) r->p[1] << 16) |
		((uint32) r->p[2] << 8) | r->p[3];
	r->p += 4;
	return v;
}

static uint16
rd_u16(PgoReader *r)
{
	uint16		v;

	if (r->p + 2 > r->end)
	{
		r->bad = true;
		return 0;
	}
	v = (uint16) ((r->p[0] << 8) | r->p[1]);
	r->p += 2;
	return v;
}

static int64
rd_i64(PgoReader *r)
{
	uint64		hi = rd_u32(r);
	uint64		lo = rd_u32(r);

	return (int64) ((hi << 32) | lo);
}

static char *
rd_str(PgoReader *r)
{
	const uint8 *nul = r->p < r->end ? memchr(r->p, 0, r->end - r->p) : NULL;
	char	   *s;

	if (nul == NULL)
	{
		r->bad = true;
		return pstrdup("");
	}
	s = pstrdup((const char *) r->p);
	r->p = nul + 1;
	return s;
}

static RtTuple *
rd_tuple(PgoReader *r)
{
	RtTuple    *t = palloc0(sizeof(RtTuple));

	t->ncols = rd_u16(r);
	t->kind = palloc0(t->ncols + 1);
	t->vals = palloc0(sizeof(char *) * (t->ncols + 1));
	for (int i = 0; i < t->ncols && !r->bad; i++)
	{
		t->kind[i] = (char) rd_u8(r);
		if (t->kind[i] == 't' || t->kind[i] == 'b')
		{
			uint32		len = rd_u32(r);

			if (r->bad || len > (uint32) (r->end - r->p))
			{
				r->bad = true;
				break;
			}
			t->vals[i] = pnstrdup((const char *) r->p, len);
			r->p += len;
		}
	}
	return t;
}

static void
format_commit_ts(int64 ts)
{
	struct pg_tm tm;
	fsec_t		fsec;

	if (timestamp2tm((Timestamp) ts, NULL, &tm, &fsec, NULL, NULL) != 0)
	{
		strlcpy(poll_commit_ts, "", sizeof(poll_commit_ts));
		return;
	}
	snprintf(poll_commit_ts, sizeof(poll_commit_ts),
			 "%04d-%02d-%02dT%02d:%02d:%02d.%03dZ",
			 tm.tm_year, tm.tm_mon, tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec,
			 (int) (fsec / 1000));
}

/* ----------------------------------------------------------------
 * Per poll catalog and authorization caches
 * ---------------------------------------------------------------- */

static RtCatInfo *
get_catinfo(Oid relid)
{
	ListCell   *lc;
	RtCatInfo  *ci;
	Oid			types[1] = {OIDOID};
	Datum		vals[1] = {ObjectIdGetDatum(relid)};
	MemoryContext old;

	foreach(lc, poll_catinfo)
	{
		ci = lfirst(lc);
		if (ci->relid == relid)
			return ci;
	}
	if (SPI_execute_with_args("SELECT a.attname, t.typname, "
							  "  EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid = a.attrelid "
							  "          AND i.indisprimary AND a.attnum = ANY (i.indkey)) "
							  "FROM pg_catalog.pg_attribute a "
							  "JOIN pg_catalog.pg_type t ON t.oid = a.atttypid "
							  "WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped "
							  "ORDER BY a.attnum",
							  1, types, vals, NULL, true, 0) != SPI_OK_SELECT)
		elog(ERROR, "catalog lookup failed");
	old = MemoryContextSwitchTo(poll_cxt);
	ci = palloc0(sizeof(RtCatInfo));
	ci->relid = relid;
	ci->natts = (int) SPI_processed;
	ci->names = palloc0(sizeof(char *) * (ci->natts + 1));
	ci->typnames = palloc0(sizeof(char *) * (ci->natts + 1));
	ci->pk = palloc0(sizeof(bool) * (ci->natts + 1));
	for (int i = 0; i < ci->natts; i++)
	{
		ci->names[i] = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
		ci->typnames[i] = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);
		ci->pk[i] = strcmp(SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 3), "t") == 0;
		if (ci->pk[i])
			ci->has_pk = true;
	}
	poll_catinfo = lappend(poll_catinfo, ci);
	MemoryContextSwitchTo(old);
	return ci;
}

static RtAuthInfo *
get_auth(Oid relid, const char *role)
{
	ListCell   *lc;
	RtAuthInfo *ai;
	Oid			types[2] = {OIDOID, TEXTOID};
	Datum		vals[2];
	MemoryContext old;
	char	   *perm;
	char	   *restr;
	bool		isnull;
	HeapTuple	tup;
	TupleDesc	td;

	foreach(lc, poll_auth)
	{
		ai = lfirst(lc);
		if (ai->relid == relid && strcmp(ai->role, role) == 0)
			return ai;
	}
	vals[0] = ObjectIdGetDatum(relid);
	vals[1] = CStringGetTextDatum(role);
	if (SPI_execute_with_args(
							  "SELECT pg_catalog.has_table_privilege($2::name, c.oid, 'SELECT') "
							  "    OR pg_catalog.has_any_column_privilege($2::name, c.oid, 'SELECT'), "
							  "  NOT c.relrowsecurity OR r.rolbypassrls "
							  "    OR (NOT c.relforcerowsecurity AND pg_catalog.pg_has_role($2::name, c.relowner, 'USAGE')), "
							  "  ARRAY(SELECT a.attname::text FROM pg_catalog.pg_attribute a "
							  "        WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped "
							  "          AND NOT pg_catalog.has_column_privilege($2::name, c.oid, a.attnum, 'SELECT')), "
							  "  (SELECT pg_catalog.string_agg('(' || pg_catalog.pg_get_expr(p.polqual, p.polrelid) || ')', ' OR ') "
							  "     FROM pg_catalog.pg_policy p WHERE p.polrelid = c.oid AND p.polcmd IN ('r', '*') "
							  "      AND p.polpermissive AND p.polqual IS NOT NULL "
							  "      AND (0::oid = ANY (p.polroles) OR EXISTS (SELECT 1 FROM pg_catalog.unnest(p.polroles) ro "
							  "                                     WHERE pg_catalog.pg_has_role($2::name, ro, 'MEMBER')))), "
							  "  (SELECT pg_catalog.string_agg('(' || pg_catalog.pg_get_expr(p.polqual, p.polrelid) || ')', ' AND ') "
							  "     FROM pg_catalog.pg_policy p WHERE p.polrelid = c.oid AND p.polcmd IN ('r', '*') "
							  "      AND NOT p.polpermissive AND p.polqual IS NOT NULL "
							  "      AND (0::oid = ANY (p.polroles) OR EXISTS (SELECT 1 FROM pg_catalog.unnest(p.polroles) ro "
							  "                                     WHERE pg_catalog.pg_has_role($2::name, ro, 'MEMBER')))) "
							  "FROM pg_catalog.pg_class c, pg_catalog.pg_roles r "
							  "WHERE c.oid = $1 AND r.rolname = $2::name",
							  2, types, vals, NULL, true, 1) != SPI_OK_SELECT)
		elog(ERROR, "catalog lookup failed");

	old = MemoryContextSwitchTo(poll_cxt);
	ai = palloc0(sizeof(RtAuthInfo));
	ai->relid = relid;
	ai->role = pstrdup(role);
	if (SPI_processed != 1)
	{
		ai->can_select = false;
		poll_auth = lappend(poll_auth, ai);
		MemoryContextSwitchTo(old);
		return ai;
	}
	tup = SPI_tuptable->vals[0];
	td = SPI_tuptable->tupdesc;
	ai->can_select = DatumGetBool(SPI_getbinval(tup, td, 1, &isnull)) && !isnull;
	ai->bypass = DatumGetBool(SPI_getbinval(tup, td, 2, &isnull)) && !isnull;
	{
		Datum		arr = SPI_getbinval(tup, td, 3, &isnull);

		if (!isnull)
		{
			Datum	   *elems;
			int			n;

			deconstruct_array_builtin(DatumGetArrayTypeP(arr), TEXTOID, &elems, NULL, &n);
			for (int i = 0; i < n; i++)
				ai->hidden = lappend(ai->hidden, TextDatumGetCString(elems[i]));
		}
	}
	perm = SPI_getvalue(tup, td, 4);
	restr = SPI_getvalue(tup, td, 5);
	if (ai->bypass)
		ai->policy = pstrdup("true");
	else if (perm == NULL)
		ai->policy = pstrdup("false");	/* RLS on, no permissive policy */
	else if (restr == NULL)
		ai->policy = psprintf("(%s)", perm);
	else
		ai->policy = psprintf("(%s) AND %s", perm, restr);
	poll_auth = lappend(poll_auth, ai);
	MemoryContextSwitchTo(old);
	return ai;
}

/* ----------------------------------------------------------------
 * Change delivery
 * ---------------------------------------------------------------- */

/* column index in the pgoutput tuple by name, -1 if not sent */
static int
rel_col(RtRel *rel, const char *name)
{
	for (int i = 0; i < rel->natts; i++)
		if (strcmp(rel->attnames[i], name) == 0)
			return i;
	return -1;
}

/*
 * Record literal "(v1,v2,...)" in catalog column order.  present[i] tells
 * whether the value of column i is known.  'u' (unchanged TOAST) values
 * are taken from fallback (the old row) when it has them.
 */
static char *
build_literal(RtRel *rel, RtCatInfo *ci, RtTuple *t, RtTuple *fallback, bool *present)
{
	StringInfoData b;

	initStringInfo(&b);
	appendStringInfoChar(&b, '(');
	for (int i = 0; i < ci->natts; i++)
	{
		int			j = rel_col(rel, ci->names[i]);
		char		kind = (j >= 0 && j < t->ncols) ? t->kind[j] : 0;
		const char *v = NULL;

		if (i > 0)
			appendStringInfoChar(&b, ',');
		present[i] = false;
		if (kind == 't')
		{
			v = t->vals[j];
			present[i] = true;
		}
		else if (kind == 'n')
			present[i] = true;
		else if (kind == 'u' && fallback && j < fallback->ncols && fallback->kind[j] == 't')
		{
			v = fallback->vals[j];
			present[i] = true;
		}
		if (v)
		{
			appendStringInfoChar(&b, '"');
			for (const char *p = v; *p; p++)
			{
				if (*p == '"' || *p == '\\')
					appendStringInfoChar(&b, '\\');
				appendStringInfoChar(&b, *p);
			}
			appendStringInfoChar(&b, '"');
		}
	}
	appendStringInfoChar(&b, ')');
	return b.data;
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

/* '{a,b}' text[] literal */
static char *
text_array_literal(List *items)
{
	StringInfoData b;
	ListCell   *lc;

	initStringInfo(&b);
	appendStringInfoChar(&b, '{');
	foreach(lc, items)
	{
		const char *s = lfirst(lc);

		if (lc != list_head(items))
			appendStringInfoChar(&b, ',');
		appendStringInfoChar(&b, '"');
		for (; *s; s++)
		{
			if (*s == '"' || *s == '\\')
				appendStringInfoChar(&b, '\\');
			appendStringInfoChar(&b, *s);
		}
		appendStringInfoChar(&b, '"');
	}
	appendStringInfoChar(&b, '}');
	return b.data;
}

typedef struct GroupQuery
{
	const char *role;
	const char *claims;
	const char *sql;
	int			nargs;
	Datum		args[4];
	/* results, in the caller's context */
	bool		visible;
	char	   *matches;		/* "{t,f,...}" */
	char	   *record;
	char	   *old_record;
} GroupQuery;

static void
group_probe(void *arg)
{
	GroupQuery *g = arg;
	Oid			types[4] = {TEXTOID, TEXTOID, TEXTOID, TEXTOID};
	MemoryContext cxt = CurrentMemoryContext;

	rt_set_identity(g->role, g->claims);
	if (SPI_execute_with_args(g->sql, g->nargs, types, g->args, NULL, true, 1) != SPI_OK_SELECT)
		elog(ERROR, "visibility check failed");
	if (SPI_processed == 1)
	{
		char	   *v;

		g->visible = true;
		v = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
		g->matches = v ? MemoryContextStrdup(cxt, v) : NULL;
		v = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2);
		g->record = v ? MemoryContextStrdup(cxt, v) : NULL;
		v = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);
		g->old_record = v ? MemoryContextStrdup(cxt, v) : NULL;
	}
}

typedef struct SubRef
{
	RtPgSub    *sub;
	char	   *key;			/* ident + select signature */
} SubRef;

static int
subref_cmp(const void *a, const void *b)
{
	const SubRef *x = a;
	const SubRef *y = b;
	int			c = strcmp(x->key, y->key);

	if (c != 0)
		return c;
	if (x->sub->ch != y->sub->ch)
		return x->sub->ch < y->sub->ch ? -1 : 1;
	return 0;
}

static void
deliver_change(MemoryContext change_cxt, char op, RtRel *rel, RtTuple *newt,
			   RtTuple *oldt, char oldkind)
{
	int			evbit = op == 'I' ? RT_EV_INSERT : op == 'U' ? RT_EV_UPDATE : RT_EV_DELETE;
	const char *optext = op == 'I' ? "INSERT" : op == 'U' ? "UPDATE" : "DELETE";
	SubRef	   *refs;
	int			nrefs = 0;
	dlist_iter	it;
	RtCatInfo  *ci;
	bool	   *new_present = NULL;
	bool	   *old_present = NULL;
	char	   *new_lit = NULL;
	char	   *old_lit = NULL;
	char	   *alias;
	char	   *relsql;
	int			g0;

	/* who might want it? (cheap, before any SQL) */
	refs = palloc(sizeof(SubRef) * Max(rt_nsubs, 1));
	dlist_foreach(it, &rt_subs)
	{
		RtPgSub    *s = dlist_container(RtPgSub, node, it.cur);

		if (!(s->events & evbit))
			continue;
		if (s->schema && strcmp(s->schema, rel->nspname) != 0)
			continue;
		if (s->table && strcmp(s->table, rel->relname) != 0)
			continue;
		if (!rt_channel_alive(s->ch))
			continue;
		refs[nrefs].sub = s;
		refs[nrefs].key = s->select_cols ?
			psprintf("%s\001%s", s->ch->ident, text_array_literal(s->select_cols)) :
			s->ch->ident;
		nrefs++;
	}
	if (nrefs == 0)
		return;
	qsort(refs, nrefs, sizeof(SubRef), subref_cmp);

	ci = get_catinfo(rel->relid);
	MemoryContextSwitchTo(change_cxt);
	if (ci->natts == 0)
		return;					/* dropped since */
	if (newt)
	{
		new_present = palloc0(sizeof(bool) * ci->natts);
		new_lit = build_literal(rel, ci, newt, oldt, new_present);
	}
	if (oldt)
	{
		old_present = palloc0(sizeof(bool) * ci->natts);
		old_lit = build_literal(rel, ci, oldt, NULL, old_present);
	}
	alias = pstrdup(quote_identifier(rel->relname));
	relsql = psprintf("%s.%s", quote_identifier(rel->nspname), alias);

	for (g0 = 0; g0 < nrefs;)
	{
		int			g1 = g0;
		RtChannel  *ch0 = refs[g0].sub->ch;
		RtAuthInfo *ai;
		GroupQuery	gq;
		StringInfoData sql;
		List	   *rec_remove = NIL;
		List	   *old_remove = NIL;
		List	   *sel = refs[g0].sub->select_cols;
		bool		eval_old = (op == 'D');
		bool	   *eval_present = eval_old ? old_present : new_present;
		const char *policy;
		char	   *err = NULL;
		bool		ok;
		int			mi;
		const char *mp;

		while (g1 < nrefs && strcmp(refs[g1].key, refs[g0].key) == 0)
			g1++;

		ai = get_auth(rel->relid, ch0->role);
		MemoryContextSwitchTo(change_cxt);
		if (!ai->can_select || eval_present == NULL)
		{
			g0 = g1;
			continue;
		}
		policy = ai->policy;
		if (op == 'D' && !ai->bypass && oldkind != 'O')
			policy = "true";	/* only the key is known: send the key */

		for (int i = 0; i < ci->natts; i++)
		{
			bool		hidden = list_has_str(ai->hidden, ci->names[i]);
			bool		unselected = sel != NIL && !list_has_str(sel, ci->names[i]);

			if (new_present && (hidden || unselected || !new_present[i]))
				rec_remove = lappend(rec_remove, ci->names[i]);
			if (old_present)
			{
				int			j = rel_col(rel, ci->names[i]);
				bool		ident = j >= 0 && rel->attkey[j];
				bool		pk = ci->has_pk ? ci->pk[i] : ident;

				/* with RLS in force only the primary key */
				if (hidden || unselected || !old_present[i] ||
					(oldkind == 'K' && !ident) ||
					(!ai->bypass && !pk))
					old_remove = lappend(old_remove, ci->names[i]);
			}
		}

		/* SELECT matches, record, old_record FROM <row> WHERE <policy> */
		initStringInfo(&sql);
		appendStringInfoString(&sql, "SELECT ARRAY[");
		for (int k = g0; k < g1; k++)
		{
			RtPgSub    *s = refs[k].sub;
			bool		usable = s->filter_sql != NULL;
			bool		blocked = false;

			if (usable)
			{
				ListCell   *lc;

				/* a filter on a column the change does not carry passes */
				foreach(lc, s->filter_cols)
				{
					int			ci_idx = -1;

					for (int i = 0; i < ci->natts; i++)
						if (strcmp(ci->names[i], (char *) lfirst(lc)) == 0)
							ci_idx = i;
					if (ci_idx < 0 || !eval_present[ci_idx])
						usable = false;

					/*
					 * ... but one on a column the role may no longer read
					 * (privilege revoked, or a token for another role since
					 * the join) never matches: it would tell its value.
					 */
					if (list_has_str(ai->hidden, (char *) lfirst(lc)))
						blocked = true;
				}
			}
			if (k > g0)
				appendStringInfoChar(&sql, ',');
			if (blocked)
				appendStringInfoString(&sql, "false");
			else if (usable)
				appendStringInfo(&sql, "COALESCE((%s), false)", s->filter_sql);
			else
				appendStringInfoString(&sql, "true");
		}
		appendStringInfoString(&sql, "]::bool[], ");
		if (op == 'D')
			appendStringInfoString(&sql, "NULL::text, ");
		else
			appendStringInfo(&sql, "(pg_catalog.to_jsonb(%s) OPERATOR(pg_catalog.-) $2::text[])::text, ", alias);
		if (op == 'D')
			appendStringInfo(&sql, "(pg_catalog.to_jsonb(%s) OPERATOR(pg_catalog.-) $2::text[])::text ", alias);
		else if (old_lit)
			appendStringInfo(&sql, "(SELECT (pg_catalog.to_jsonb(o) OPERATOR(pg_catalog.-) $4::text[])::text "
							 "FROM (SELECT (r).* FROM (SELECT $3::text::%s AS r OFFSET 0) s) o) ", relsql);
		else
			appendStringInfoString(&sql, "NULL::text ");
		appendStringInfo(&sql, "FROM (SELECT (r).* FROM (SELECT $1::text::%s AS r OFFSET 0) s) AS %s WHERE %s",
						 relsql, alias, policy);

		memset(&gq, 0, sizeof(gq));
		gq.role = ch0->role;
		gq.claims = ch0->claims;
		gq.sql = sql.data;
		if (op == 'D')
		{
			gq.nargs = 2;
			gq.args[0] = CStringGetTextDatum(old_lit);
			gq.args[1] = CStringGetTextDatum(text_array_literal(old_remove));
		}
		else
		{
			gq.args[0] = CStringGetTextDatum(new_lit);
			gq.args[1] = CStringGetTextDatum(text_array_literal(rec_remove));
			gq.nargs = 2;
			if (old_lit)
			{
				gq.args[2] = CStringGetTextDatum(old_lit);
				gq.args[3] = CStringGetTextDatum(text_array_literal(old_remove));
				gq.nargs = 4;
			}
		}
		ok = rt_subxact_probe(group_probe, &gq, &err);
		MemoryContextSwitchTo(change_cxt);
		if (!ok)
		{
			elog(WARNING, "pg_restapi: realtime: change on %s.%s not delivered to role \"%s\": %s",
				 rel->nspname, rel->relname, ch0->role, err ? err : "error");
			g0 = g1;
			continue;
		}
		if (!gq.visible || gq.matches == NULL)
		{
			g0 = g1;
			continue;
		}

		/* data for this identity */
		{
			StringInfoData data;
			bool		first = true;
			const char *record = gq.record ? gq.record : "{}";
			const char *errors = NULL;

			if (op != 'D' && strlen(record) > (size_t) rt_max_record_kb * 1024)
			{
				record = "{}";
				errors = "Error 413: Payload Too Large";
			}
			initStringInfo(&data);
			appendStringInfoString(&data, "{\"schema\":");
			escape_json(&data, rel->nspname);
			appendStringInfoString(&data, ",\"table\":");
			escape_json(&data, rel->relname);
			appendStringInfoString(&data, ",\"commit_timestamp\":");
			escape_json(&data, poll_commit_ts);
			appendStringInfo(&data, ",\"type\":\"%s\",\"columns\":[", optext);
			for (int i = 0; i < ci->natts; i++)
			{
				if (list_has_str(ai->hidden, ci->names[i]) ||
					(sel != NIL && !list_has_str(sel, ci->names[i])))
					continue;
				if (!first)
					appendStringInfoChar(&data, ',');
				first = false;
				appendStringInfoString(&data, "{\"name\":");
				escape_json(&data, ci->names[i]);
				appendStringInfoString(&data, ",\"type\":");
				escape_json(&data, ci->typnames[i]);
				appendStringInfoChar(&data, '}');
			}
			appendStringInfoChar(&data, ']');
			if (op != 'D')
				appendStringInfo(&data, ",\"record\":%s", record);
			if (op != 'I')
				appendStringInfo(&data, ",\"old_record\":%s",
								 gq.old_record ? gq.old_record : "{}");
			appendStringInfoString(&data, ",\"errors\":");
			if (errors)
				escape_json(&data, errors);
			else
				appendStringInfoString(&data, "null");
			appendStringInfoChar(&data, '}');

			/* one message per channel with the ids that matched */
			mp = gq.matches + 1;	/* skip '{' */
			mi = g0;
			while (mi < g1)
			{
				RtChannel  *ch = refs[mi].sub->ch;
				StringInfoData msg;
				bool		any = false;

				initStringInfo(&msg);
				appendStringInfoString(&msg, "{\"ids\":[");
				for (; mi < g1 && refs[mi].sub->ch == ch; mi++)
				{
					bool		m = (*mp == 't');

					while (*mp && *mp != ',' && *mp != '}')
						mp++;
					if (*mp == ',')
						mp++;
					if (!m)
						continue;
					if (any)
						appendStringInfoChar(&msg, ',');
					appendStringInfo(&msg, "%u", refs[mi].sub->id);
					any = true;
				}
				appendStringInfo(&msg, "],\"data\":%s}", data.data);
				if (any)
					rt_channel_push(ch, "postgres_changes", msg.data);
				pfree(msg.data);
			}
			pfree(data.data);
		}
		g0 = g1;
	}
}

/*
 * TRUNCATE of a published table: sent to the subscriptions for TRUNCATE
 * (event "TRUNCATE" or "*") on that table whose role may SELECT it (table
 * or any column privilege).  No row data is involved, so RLS policies do
 * not apply and filters do not either: a filtered subscription receives it
 * too, since the rows it was watching are gone.  Payload: schema, table,
 * commit_timestamp, type "TRUNCATE", the columns the role may see, errors.
 */
typedef struct TruncTarget
{
	RtChannel  *ch;
	StringInfoData ids;
	List	   *sel;			/* select columns of the first subscription */
	bool		all_cols;		/* some subscription has no select list */
} TruncTarget;

static void
deliver_truncate(MemoryContext change_cxt, RtRel *rel)
{
	List	   *targets = NIL;
	dlist_iter	it;
	RtCatInfo  *ci = NULL;
	ListCell   *lc;

	dlist_foreach(it, &rt_subs)
	{
		RtPgSub    *s = dlist_container(RtPgSub, node, it.cur);
		TruncTarget *t = NULL;

		if (!(s->events & RT_EV_TRUNCATE))
			continue;
		if (s->schema && strcmp(s->schema, rel->nspname) != 0)
			continue;
		if (s->table && strcmp(s->table, rel->relname) != 0)
			continue;
		if (!rt_channel_alive(s->ch))
			continue;
		foreach(lc, targets)
		{
			if (((TruncTarget *) lfirst(lc))->ch == s->ch)
				t = lfirst(lc);
		}
		if (t == NULL)
		{
			t = palloc0(sizeof(TruncTarget));
			t->ch = s->ch;
			initStringInfo(&t->ids);
			targets = lappend(targets, t);
		}
		else
			appendStringInfoChar(&t->ids, ',');
		appendStringInfo(&t->ids, "%u", s->id);
		if (s->select_cols == NIL)
			t->all_cols = true;
		else if (t->sel == NIL)
			t->sel = s->select_cols;
	}
	if (targets == NIL)
		return;

	foreach(lc, targets)
	{
		TruncTarget *t = lfirst(lc);
		RtAuthInfo *ai;
		StringInfoData msg;
		bool		first = true;

		if (ci == NULL)
		{
			ci = get_catinfo(rel->relid);
			MemoryContextSwitchTo(change_cxt);
		}
		ai = get_auth(rel->relid, t->ch->role);
		MemoryContextSwitchTo(change_cxt);
		if (!ai->can_select)
			continue;
		initStringInfo(&msg);
		appendStringInfo(&msg, "{\"ids\":[%s],\"data\":{\"schema\":", t->ids.data);
		escape_json(&msg, rel->nspname);
		appendStringInfoString(&msg, ",\"table\":");
		escape_json(&msg, rel->relname);
		appendStringInfoString(&msg, ",\"commit_timestamp\":");
		escape_json(&msg, poll_commit_ts);
		appendStringInfoString(&msg, ",\"type\":\"TRUNCATE\",\"columns\":[");
		for (int i = 0; i < ci->natts; i++)
		{
			if (list_has_str(ai->hidden, ci->names[i]) ||
				(!t->all_cols && t->sel != NIL && !list_has_str(t->sel, ci->names[i])))
				continue;
			if (!first)
				appendStringInfoChar(&msg, ',');
			first = false;
			appendStringInfoString(&msg, "{\"name\":");
			escape_json(&msg, ci->names[i]);
			appendStringInfoString(&msg, ",\"type\":");
			escape_json(&msg, ci->typnames[i]);
			appendStringInfoChar(&msg, '}');
		}
		appendStringInfoString(&msg, "],\"errors\":null}}");
		rt_channel_push(t->ch, "postgres_changes", msg.data);
		pfree(msg.data);
	}
}

/* ----------------------------------------------------------------
 * Polling
 * ---------------------------------------------------------------- */

static void
handle_message(MemoryContext change_cxt, const uint8 *data, size_t len)
{
	PgoReader	r = {data, data + len, false};
	uint8		type = rd_u8(&r);

	switch (type)
	{
		case 'B':
			(void) rd_i64(&r);	/* final LSN */
			if (!r.bad)
				format_commit_ts(rd_i64(&r));
			break;
		case 'R':
			{
				Oid			relid = rd_u32(&r);
				RtRel	   *rel;
				bool		found;
				MemoryContext old = MemoryContextSwitchTo(CdcContext);
				char	   *nsp = rd_str(&r);
				char	   *name = rd_str(&r);
				char		ident = (char) rd_u8(&r);
				int			natts = rd_u16(&r);
				char	  **names = palloc0(sizeof(char *) * (natts + 1));
				bool	   *keys = palloc0(sizeof(bool) * (natts + 1));

				for (int i = 0; i < natts && !r.bad; i++)
				{
					keys[i] = (rd_u8(&r) & 1) != 0;
					names[i] = rd_str(&r);
					(void) rd_u32(&r);	/* type oid */
					(void) rd_u32(&r);	/* typmod */
				}
				MemoryContextSwitchTo(old);
				if (r.bad)
					break;
				rel = hash_search(rt_rels, &relid, HASH_ENTER, &found);
				if (found)
				{
					for (int i = 0; i < rel->natts; i++)
						pfree(rel->attnames[i]);
					pfree(rel->attnames);
					pfree(rel->attkey);
					pfree(rel->nspname);
					pfree(rel->relname);
				}
				rel->nspname = nsp;
				rel->relname = name;
				rel->replident = ident;
				rel->natts = natts;
				rel->attnames = names;
				rel->attkey = keys;
			}
			break;
		case 'I':
		case 'U':
		case 'D':
			{
				Oid			relid = rd_u32(&r);
				RtRel	   *rel = hash_search(rt_rels, &relid, HASH_FIND, NULL);
				RtTuple    *newt = NULL;
				RtTuple    *oldt = NULL;
				char		oldkind = 0;
				uint8		k;
				MemoryContext old;

				if (rel == NULL || r.bad)
					break;
				old = MemoryContextSwitchTo(change_cxt);
				k = rd_u8(&r);
				if (type != 'I' && (k == 'K' || k == 'O'))
				{
					oldkind = (char) k;
					oldt = rd_tuple(&r);
					if (type == 'U')
						k = rd_u8(&r);
				}
				if (type != 'D')
				{
					if (k == 'N')
						newt = rd_tuple(&r);
					else
						r.bad = true;
				}
				if (!r.bad && (newt || oldt))
					deliver_change(change_cxt, (char) type, rel, newt, oldt, oldkind);
				MemoryContextSwitchTo(old);
				MemoryContextReset(change_cxt);
			}
			break;
		case 'T':
			{
				uint32		nrels = rd_u32(&r);
				MemoryContext old = MemoryContextSwitchTo(change_cxt);

				(void) rd_u8(&r);	/* options: CASCADE, RESTART IDENTITY */
				/* each relation id takes 4 bytes: bounded by the message */
				for (uint32 i = 0; i < nrels && !r.bad; i++)
				{
					Oid			relid = rd_u32(&r);
					RtRel	   *rel;

					if (r.bad)
						break;
					rel = hash_search(rt_rels, &relid, HASH_FIND, NULL);
					if (rel)
						deliver_truncate(change_cxt, rel);
				}
				MemoryContextSwitchTo(old);
				MemoryContextReset(change_cxt);
			}
			break;
		default:
			/* C(ommit), O(rigin), Y(type), M(essage): nothing */
			break;
	}
}

typedef struct PollCtx
{
	int			nchanges;
} PollCtx;

static void
poll_xact(void *arg)
{
	PollCtx    *pc = arg;
	Portal		portal;
	Oid			types[2] = {TEXTOID, INT4OID};
	Datum		vals[2];
	char	   *sql;
	MemoryContext batch_cxt;
	MemoryContext change_cxt;
	MemoryContext caller = CurrentMemoryContext;

	poll_cxt = AllocSetContextCreate(CurTransactionContext, "restapi realtime poll",
									 ALLOCSET_DEFAULT_SIZES);
	batch_cxt = AllocSetContextCreate(poll_cxt, "restapi realtime batch",
									  ALLOCSET_DEFAULT_SIZES);
	change_cxt = AllocSetContextCreate(poll_cxt, "restapi realtime change",
									   ALLOCSET_DEFAULT_SIZES);
	poll_catinfo = NIL;
	poll_auth = NIL;
	poll_commit_ts[0] = '\0';

	sql = psprintf("SELECT data FROM pg_catalog.pg_logical_slot_get_binary_changes($1::name, NULL, $2, "
				   "'proto_version', '1', 'publication_names', %s)",
				   quote_literal_cstr(rt_publication ? rt_publication : ""));
	vals[0] = CStringGetTextDatum(cdc_slot);
	vals[1] = Int32GetDatum(rt_max_changes_per_poll);
	/*
	 * Logical decoding LOGs two lines per call (for the server log LOG ranks
	 * above ERROR, so only "fatal" hides them).  The changes are decoded at
	 * the first fetch; errors are still raised and reported.
	 */
	SPI_execute("SET LOCAL log_min_messages = fatal", false, 0);
	portal = SPI_cursor_open_with_args(NULL, sql, 2, types, vals, NULL, false, 0);
	for (bool first = true;; first = false)
	{
		List	   *rows = NIL;
		ListCell   *lc;
		MemoryContext old;

		SPI_cursor_fetch(portal, true, 256);
		if (SPI_processed == 0)
		{
			if (first)
				SPI_execute("RESET log_min_messages", false, 0);
			break;
		}
		old = MemoryContextSwitchTo(batch_cxt);
		for (uint64 i = 0; i < SPI_processed; i++)
		{
			bool		isnull;
			Datum		d = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &isnull);

			if (!isnull)
				rows = lappend(rows, DatumGetByteaPCopy(d));
		}
		MemoryContextSwitchTo(old);
		SPI_freetuptable(SPI_tuptable);
		/* decoded: log normally again (this clobbers SPI_tuptable) */
		if (first)
			SPI_execute("RESET log_min_messages", false, 0);
		foreach(lc, rows)
		{
			bytea	   *b = lfirst(lc);

			handle_message(change_cxt, (const uint8 *) VARDATA_ANY(b), VARSIZE_ANY_EXHDR(b));
			pc->nchanges++;
		}
		MemoryContextReset(batch_cxt);
	}
	SPI_cursor_close(portal);
	MemoryContextSwitchTo(caller);
	poll_cxt = NULL;			/* freed with the transaction */
	poll_catinfo = NIL;
	poll_auth = NIL;
}

long
rt_cdc_tick(void)
{
	TimestampTz now = GetCurrentTimestamp();
	const char *why;
	long		wait;

	if (CdcContext == NULL)
		CdcContext = AllocSetContextCreate(TopMemoryContext, "restapi realtime cdc",
										   ALLOCSET_DEFAULT_SIZES);
	if (rt_nsubs == 0)
	{
		if (cdc_state == CDC_READY &&
			now - cdc_idle_since >= (int64) rt_slot_idle_s * USECS_PER_SEC)
			cdc_drop_slot();
		return RESTAPI_POLL_TIMEOUT_MS;
	}
	if (!rt_cdc_available(&why))
		return RESTAPI_POLL_TIMEOUT_MS;

	if (cdc_state == CDC_NOSLOT)
	{
		if (now < cdc_retry_at)
			return Max(1, (long) ((cdc_retry_at - now) / 1000));
		cdc_create_slot();
		if (cdc_state != CDC_READY)
			return 2000;
	}
	if (rt_rels == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(RtRel);
		ctl.hcxt = CdcContext;
		rt_rels = hash_create("restapi realtime relations", 64, &ctl,
							  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}

	wait = rt_poll_interval_ms - (long) ((now - cdc_last_poll) / 1000);
	if (wait > 0)
		return wait;
	cdc_last_poll = now;
	{
		XLogRecPtr	flush = GetFlushRecPtr(NULL);

		if (flush != cdc_last_flush)
		{
			PollCtx		pc = {0};
			dlist_iter	it;

			cdc_last_flush = flush;
			if (!rt_run_in_xact(poll_xact, &pc, "pg_restapi: realtime changes") &&
				!cdc_slot_exists())
			{
				/* the slot was dropped behind our back: recreate it */
				cdc_state = CDC_NOSLOT;
				cdc_retry_at = now + 2 * USECS_PER_SEC;
				dlist_foreach(it, &rt_subs)
					dlist_container(RtPgSub, node, it.cur)->ch->pg_ready_sent = false;
			}
			/* more may be pending (poll limit): come back soon */
			else if (pc.nchanges >= rt_max_changes_per_poll)
				cdc_last_flush = InvalidXLogRecPtr;
		}
	}
	return rt_poll_interval_ms;
}
