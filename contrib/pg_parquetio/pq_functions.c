/*-------------------------------------------------------------------------
 *
 * pq_functions.c
 *	  SQL functions of the typed Parquet reader:
 *
 *	  read_parquet_typed(location text, options jsonb DEFAULT '{}')
 *	      RETURNS SETOF record
 *	    Rows of one or more Parquet files with real column types, read only
 *	    for the columns named in the column definition list:
 *	      SELECT * FROM read_parquet_typed('/data/t.parquet')
 *	               AS t(id bigint, name text);
 *
 *	  parquet_schema(location text, options jsonb DEFAULT '{}')
 *	      RETURNS TABLE (column_name text, data_type text,
 *	                     parquet_type text, nullable boolean)
 *	    The columns of the (first) file and the PostgreSQL types they read
 *	    as, plus hive partition keys.
 *
 *	  Options: hive_partitioning (true/false/auto), server (a parquetio
 *	  foreign server whose options and user mapping supply remote access
 *	  settings), credential, region, url_style, endpoint (superuser only).
 *
 * Copyright (c) 2026, AlohaDB
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_functions.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_authid.h"
#include "catalog/pg_foreign_server.h"
#include "foreign/foreign.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/tuplestore.h"

#include "pg_parquetio.h"
#include "pq_internal.h"

PG_FUNCTION_INFO_V1(read_parquet_typed);
PG_FUNCTION_INFO_V1(parquet_schema);

/* options jsonb -> settings */
static void
parse_options(Jsonb *opts, const char *spec, int *hive, PqRemoteOpts **ro)
{
	JsonbIterator *it;
	JsonbValue	v;
	JsonbIteratorToken tok;
	char	   *key = NULL;
	List	   *defs = NIL;
	char	   *server = NULL;
	PqRemoteOpts *r = palloc0(sizeof(PqRemoteOpts));

	*hive = -1;
	if (opts && !JB_ROOT_IS_SCALAR(opts) && JB_ROOT_IS_OBJECT(opts))
	{
		it = JsonbIteratorInit(&opts->root);
		while ((tok = JsonbIteratorNext(&it, &v, true)) != WJB_DONE)
		{
			char	   *val = NULL;

			if (tok == WJB_KEY)
			{
				key = pnstrdup(v.val.string.val, v.val.string.len);
				continue;
			}
			if (tok != WJB_VALUE || key == NULL)
				continue;
			if (v.type == jbvString)
				val = pnstrdup(v.val.string.val, v.val.string.len);
			else if (v.type == jbvBool)
				val = v.val.boolean ? "true" : "false";
			else if (v.type == jbvNumeric)
				val = DatumGetCString(DirectFunctionCall1(numeric_out,
														  NumericGetDatum(v.val.numeric)));
			else if (v.type == jbvNull)
				continue;
			else
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("option \"%s\" must be a scalar", key)));

			if (strcmp(key, "hive_partitioning") == 0)
			{
				bool		b;

				if (pg_strcasecmp(val, "auto") == 0)
					*hive = -1;
				else if (parse_bool(val, &b))
					*hive = b ? 1 : 0;
				else
					ereport(ERROR,
							(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							 errmsg("hive_partitioning must be true, false or \"auto\"")));
			}
			else if (strcmp(key, "server") == 0)
				server = val;
			else if (strcmp(key, "endpoint") == 0)
			{
				if (!superuser())
					ereport(ERROR,
							(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
							 errmsg("only superuser may set the endpoint option"),
							 errhint("Use a foreign server with an endpoint option instead.")));
				defs = lappend(defs, makeDefElem(key, (Node *) makeString(val), -1));
			}
			else if (strcmp(key, "region") == 0 || strcmp(key, "url_style") == 0 ||
					 strcmp(key, "credential") == 0)
				defs = lappend(defs, makeDefElem(key, (Node *) makeString(val), -1));
			else
				ereport(ERROR,
						(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						 errmsg("unknown option \"%s\"", key),
						 errhint("Valid options are hive_partitioning, server, credential, region, url_style and endpoint.")));
		}
	}

	if (!pq_is_url(spec))
	{
		*ro = r;
		return;
	}

	/* remote: like COPY FROM PROGRAM / file_fdw, a privileged operation */
	if (!superuser() && !has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("permission denied to read remote Parquet files"),
				 errdetail("Only roles with privileges of the \"pg_read_server_files\" role may read remote files with this function."),
				 errhint("Grant SELECT on a parquetio foreign table instead.")));

	pq_remote_opts_from_list(defs, r);
	if (server)
	{
		ForeignServer *srv = GetForeignServerByName(server, false);
		AclResult	aclres = object_aclcheck(ForeignServerRelationId, srv->serverid,
											 GetUserId(), ACL_USAGE);
		UserMapping *um = NULL;

		if (aclres != ACLCHECK_OK)
			aclcheck_error(aclres, OBJECT_FOREIGN_SERVER, srv->servername);
		PG_TRY();
		{
			um = GetUserMapping(GetUserId(), srv->serverid);
		}
		PG_CATCH();
		{
			FlushErrorState();
			um = NULL;
		}
		PG_END_TRY();
		if (um)
			pq_remote_opts_from_list(um->options, r);
		pq_remote_opts_from_list(srv->options, r);
	}
	*ro = r;
}

Datum
read_parquet_typed(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	char	   *spec = text_to_cstring(PG_GETARG_TEXT_PP(0));
	Jsonb	   *opts = PG_ARGISNULL(1) ? NULL : PG_GETARG_JSONB_P(1);
	int			hive;
	PqRemoteOpts *ro;
	TupleDesc	tupdesc;
	List	   *attnos = NIL;
	List	   *names = NIL;
	List	   *locs;
	PqScan	   *scan;
	Datum	   *values;
	bool	   *nulls;
	int			i;

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) || rsinfo->expectedDesc == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("read_parquet_typed() needs a column definition list"),
				 errhint("Example: SELECT * FROM read_parquet_typed('/path/f.parquet') AS t(id bigint, name text)")));

	parse_options(opts, spec, &hive, &ro);
	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);
	tupdesc = rsinfo->setDesc;
	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (att->attisdropped)
			continue;
		attnos = lappend_int(attnos, att->attnum);
		names = lappend(names, pstrdup(NameStr(att->attname)));
	}
	locs = pq_expand(spec, ro, hive);
	scan = pq_scan_begin(tupdesc, attnos, names, locs, ro, NULL, 0, NULL);
	values = palloc(sizeof(Datum) * Max(tupdesc->natts, 1));
	nulls = palloc(sizeof(bool) * Max(tupdesc->natts, 1));
	while (pq_scan_next(scan, values, nulls))
		tuplestore_putvalues(rsinfo->setResult, tupdesc, values, nulls);
	pq_scan_end(scan);
	return (Datum) 0;
}

Datum
parquet_schema(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	char	   *spec = text_to_cstring(PG_GETARG_TEXT_PP(0));
	Jsonb	   *opts = PG_ARGISNULL(1) ? NULL : PG_GETARG_JSONB_P(1);
	int			hive;
	PqRemoteOpts *ro;
	List	   *locs;
	PqLocation *first;
	PqSource   *src;
	PqFileMeta *fm;
	int			i;

	parse_options(opts, spec, &hive, &ro);
	InitMaterializedSRF(fcinfo, 0);
	locs = pq_expand(spec, ro, hive);
	first = (PqLocation *) linitial(locs);
	src = pq_source_open(first, ro, NULL);
	fm = pq_meta_get(src, NULL);
	for (i = 0; i < fm->nfields; i++)
	{
		PqField    *f = &fm->fields[i];
		PqElem	   *e = &fm->elems[f->elem];
		Datum		values[4];
		bool		nulls[4] = {false, false, false, false};

		values[0] = CStringGetTextDatum(f->name);
		values[1] = CStringGetTextDatum(pq_type_sql(f->typid, f->typmod));
		values[2] = CStringGetTextDatum(f->ptype_desc);
		values[3] = BoolGetDatum(e->repetition != PQ_REP_REQUIRED);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	for (i = 0; i < first->npart; i++)
	{
		Datum		values[4];
		bool		nulls[4] = {false, false, false, false};

		values[0] = CStringGetTextDatum(first->part_keys[i]);
		values[1] = CStringGetTextDatum(pq_partition_type(locs, first->part_keys[i]));
		values[2] = CStringGetTextDatum("partition key");
		values[3] = BoolGetDatum(true);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}
	pq_meta_release(fm);
	pq_source_close(src);
	return (Datum) 0;
}
