/*-------------------------------------------------------------------------
 *
 * pq_fdw.c
 *	  The "parquetio" foreign data wrapper: typed foreign tables over one
 *	  Parquet file, a directory, a glob pattern, an S3 prefix or an HTTP(S)
 *	  URL, with
 *	    - projection: only the column chunks of referenced columns are read
 *	      (none at all for row counts),
 *	    - condition pushdown: =, <, <=, >, >=, BETWEEN, IN, IS [NOT] NULL
 *	      and boolean columns, compared against row group statistics, page
 *	      indexes and hive partition values to skip data (every condition
 *	      is still checked on the returned rows),
 *	    - row-count and size estimates from the file metadata, ANALYZE
 *	      support, parallel scans over row groups, IMPORT FOREIGN SCHEMA,
 *	      and EXPLAIN output with files / row groups / pages scanned and
 *	      skipped.
 *
 *	  Built from the PostgreSQL foreign data wrapper API documentation.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_fdw.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>
#include <sys/stat.h>

#include "access/htup_details.h"
#include "access/nbtree.h"
#include "access/parallel.h"
#include "access/reloptions.h"
#include "access/stratnum.h"
#include "access/table.h"
#include "catalog/pg_am.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_foreign_server.h"
#include "catalog/pg_foreign_table.h"
#include "catalog/pg_opfamily.h"
#include "catalog/pg_type.h"
#include "catalog/pg_user_mapping.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#include "commands/vacuum.h"
#include "common/pg_prng.h"
#include "executor/executor.h"
#include "foreign/fdwapi.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"
#include "rewrite/rewriteManip.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/pg_locale.h"
#include "utils/rel.h"
#include "utils/ruleutils.h"
#include "utils/sampling.h"
#include "utils/syscache.h"
#include "utils/typcache.h"

#include "pg_parquetio.h"
#include "pq_internal.h"
#include "storage/fd.h"

PG_FUNCTION_INFO_V1(parquetio_fdw_handler);
PG_FUNCTION_INFO_V1(parquetio_fdw_validator);

/* ================================================================
 * Options
 * ================================================================ */

typedef struct PqOption
{
	const char *name;
	Oid			context;
} PqOption;

static const PqOption valid_options[] = {
	{"filename", ForeignTableRelationId},
	{"hive_partitioning", ForeignTableRelationId},
	{"region", ForeignTableRelationId},
	{"url_style", ForeignTableRelationId},
	{"column_name", AttributeRelationId},
	{"region", ForeignServerRelationId},
	{"endpoint", ForeignServerRelationId},
	{"url_style", ForeignServerRelationId},
	{"credential", ForeignServerRelationId},
	{"access_key_id", UserMappingRelationId},
	{"secret_access_key", UserMappingRelationId},
	{"session_token", UserMappingRelationId},
	{"credential", UserMappingRelationId},
	{NULL, InvalidOid}
};

static int
parse_hive(const char *v)
{
	if (pg_strcasecmp(v, "auto") == 0)
		return -1;
	if (pg_strcasecmp(v, "true") == 0 || pg_strcasecmp(v, "on") == 0 ||
		strcmp(v, "1") == 0)
		return 1;
	if (pg_strcasecmp(v, "false") == 0 || pg_strcasecmp(v, "off") == 0 ||
		strcmp(v, "0") == 0)
		return 0;
	ereport(ERROR,
			(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
			 errmsg("hive_partitioning must be true, false or auto")));
	return -1;
}

static bool
may_read_server_files(void)
{
	return superuser() || has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES);
}

Datum
parquetio_fdw_validator(PG_FUNCTION_ARGS)
{
	List	   *options = untransformRelOptions(PG_GETARG_DATUM(0));
	Oid			catalog = PG_GETARG_OID(1);
	ListCell   *lc;
	bool		have_filename = false;

	foreach(lc, options)
	{
		DefElem    *d = (DefElem *) lfirst(lc);
		const PqOption *o;
		bool		ok = false;

		for (o = valid_options; o->name; o++)
			if (o->context == catalog && strcmp(o->name, d->defname) == 0)
				ok = true;
		if (!ok)
		{
			StringInfoData buf;

			initStringInfo(&buf);
			for (o = valid_options; o->name; o++)
				if (o->context == catalog)
					appendStringInfo(&buf, "%s%s", buf.len ? ", " : "", o->name);
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
					 errmsg("invalid option \"%s\"", d->defname),
					 buf.len ? errhint("Valid options in this context are: %s", buf.data)
					 : errhint("There are no valid options in this context.")));
		}
		if (strcmp(d->defname, "filename") == 0)
		{
			/* like file_fdw: who may name files decides what gets read */
			if (!may_read_server_files())
				ereport(ERROR,
						(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						 errmsg("only superuser or a role with privileges of the pg_read_server_files role may specify the filename option of a parquetio foreign table")));
			have_filename = true;
		}
		else if (strcmp(d->defname, "endpoint") == 0)
		{
			if (!superuser())
				ereport(ERROR,
						(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						 errmsg("only superuser may set the endpoint option")));
		}
		else if (strcmp(d->defname, "hive_partitioning") == 0)
			(void) parse_hive(defGetString(d));
		else if (strcmp(d->defname, "url_style") == 0)
			(void) pq_remote_opts_from_list(list_make1(d), NULL);
	}
	if (catalog == ForeignTableRelationId && !have_filename)
		ereport(ERROR,
				(errcode(ERRCODE_FDW_DYNAMIC_PARAMETER_VALUE_NEEDED),
				 errmsg("filename is required for parquetio foreign tables")));
	PG_RETURN_VOID();
}

/* Options of a foreign table: location, partitioning, remote access */
static void
get_table_options(Oid relid, char **spec, int *hive, PqRemoteOpts **ro)
{
	ForeignTable *ft = GetForeignTable(relid);
	ForeignServer *srv = GetForeignServer(ft->serverid);
	UserMapping *um = NULL;
	ListCell   *lc;
	PqRemoteOpts *r = palloc0(sizeof(PqRemoteOpts));

	*spec = NULL;
	*hive = -1;
	foreach(lc, ft->options)
	{
		DefElem    *d = (DefElem *) lfirst(lc);

		if (strcmp(d->defname, "filename") == 0)
			*spec = defGetString(d);
		else if (strcmp(d->defname, "hive_partitioning") == 0)
			*hive = parse_hive(defGetString(d));
	}
	if (*spec != NULL && pq_is_url(*spec))
	{
		/* user mapping first, then server, then table options */
		um = pq_user_mapping(ft->serverid);
		if (um)
			pq_remote_opts_from_list(um->options, r);
		pq_remote_opts_from_list(srv->options, r);
		pq_remote_opts_from_list(ft->options, r);
	}
	*ro = r;
	if (*spec == NULL)
		elog(ERROR, "parquetio foreign table %u has no filename", relid);
}

/* column_name option of an attribute, or its name */
static char *
column_source_name(Oid relid, Form_pg_attribute att)
{
	List	   *opts = GetForeignColumnOptions(relid, att->attnum);
	ListCell   *lc;

	foreach(lc, opts)
	{
		DefElem    *d = (DefElem *) lfirst(lc);

		if (strcmp(d->defname, "column_name") == 0)
			return defGetString(d);
	}
	return pstrdup(NameStr(att->attname));
}

/* ================================================================
 * Pushdown: classification of conditions
 * ================================================================ */

typedef struct PqPushed
{
	Expr	   *clause;
	AttrNumber	attno;
	PqQualKind	kind;
	int			strategy;
	Oid			cmp_proc;
	Oid			collation;
	bool		is_float;
	Oid			valtype;
	Expr	   *valexpr;
} PqPushed;

static Var *
strip_var(Node *n, RelOptInfo *rel)
{
	while (n && IsA(n, RelabelType))
		n = (Node *) ((RelabelType *) n)->arg;
	if (n && IsA(n, Var))
	{
		Var		   *v = (Var *) n;

		if (v->varno == rel->relid && v->varlevelsup == 0 && v->varattno > 0)
			return v;
	}
	return NULL;
}

static bool
is_value_expr(Node *n, RelOptInfo *rel)
{
	Relids		r = pull_varnos(NULL, n);

	return !bms_is_member(rel->relid, r) && bms_is_empty(r) &&
		!contain_volatile_functions(n) && !contain_subplans(n) &&
		!contain_agg_clause(n) && !contain_window_function(n);
}

/* comparison support for "column <opno> value"; false if unusable */
static bool
setup_cmp(Oid coltype, Oid opno, Oid inputcollid, PqPushed *pp)
{
	Oid			opclass = GetDefaultOpClass(coltype, BTREE_AM_OID);
	Oid			opfamily;
	int			strategy;
	Oid			lefttype,
				righttype;

	if (!OidIsValid(opclass))
		return false;
	opfamily = get_opclass_family(opclass);
	if (!op_in_opfamily(opno, opfamily))
		return false;
	get_op_opfamily_properties(opno, opfamily, false, &strategy, &lefttype, &righttype);
	pp->cmp_proc = get_opfamily_proc(opfamily, lefttype, righttype, BTORDER_PROC);
	if (!OidIsValid(pp->cmp_proc))
		return false;
	pp->strategy = strategy;
	pp->valtype = righttype;
	pp->is_float = (coltype == FLOAT4OID || coltype == FLOAT8OID);
	pp->collation = inputcollid;
	if (type_is_collatable(coltype))
	{
		/* Parquet orders strings by bytes: compare with the C collation */
		if (!OidIsValid(inputcollid))
			return false;
		if (strategy == BTEqualStrategyNumber)
		{
			if (!get_collation_isdeterministic(inputcollid))
				return false;
		}
		else if (!pg_newlocale_from_collation(inputcollid)->collate_is_c)
			return false;
		pp->collation = C_COLLATION_OID;
	}
	return true;
}

static bool
classify(RelOptInfo *rel, Expr *clause, PqPushed *pp)
{
	memset(pp, 0, sizeof(*pp));
	pp->clause = clause;

	if (IsA(clause, OpExpr) && list_length(((OpExpr *) clause)->args) == 2)
	{
		OpExpr	   *op = (OpExpr *) clause;
		Node	   *l = linitial(op->args);
		Node	   *r = lsecond(op->args);
		Var		   *v;
		Oid			opno = op->opno;
		Node	   *val;

		if ((v = strip_var(l, rel)) != NULL && is_value_expr(r, rel))
			val = r;
		else if ((v = strip_var(r, rel)) != NULL && is_value_expr(l, rel))
		{
			val = l;
			opno = get_commutator(opno);
			if (!OidIsValid(opno))
				return false;
		}
		else
			return false;
		if (!setup_cmp(v->vartype, opno, op->inputcollid, pp))
			return false;
		pp->attno = v->varattno;
		pp->kind = PQQ_CMP;
		pp->valexpr = (Expr *) val;
		return true;
	}
	if (IsA(clause, ScalarArrayOpExpr))
	{
		ScalarArrayOpExpr *sa = (ScalarArrayOpExpr *) clause;
		Var		   *v;

		if (!sa->useOr || list_length(sa->args) != 2)
			return false;
		v = strip_var(linitial(sa->args), rel);
		if (v == NULL || !is_value_expr(lsecond(sa->args), rel))
			return false;
		if (!setup_cmp(v->vartype, sa->opno, sa->inputcollid, pp) ||
			pp->strategy != BTEqualStrategyNumber)
			return false;
		pp->attno = v->varattno;
		pp->kind = PQQ_IN;
		pp->valexpr = (Expr *) lsecond(sa->args);
		return true;
	}
	if (IsA(clause, NullTest))
	{
		NullTest   *nt = (NullTest *) clause;
		Var		   *v = strip_var((Node *) nt->arg, rel);

		if (v == NULL || nt->argisrow)
			return false;
		pp->attno = v->varattno;
		pp->kind = (nt->nulltesttype == IS_NULL) ? PQQ_ISNULL : PQQ_NOTNULL;
		return true;
	}
	/* boolean column: "col" and "NOT col" */
	{
		Node	   *n = (Node *) clause;
		bool		value = true;
		Var		   *v;

		if (is_notclause(n))
		{
			n = (Node *) get_notclausearg((Expr *) n);
			value = false;
		}
		v = strip_var(n, rel);
		if (v && v->vartype == BOOLOID)
		{
			pp->attno = v->varattno;
			pp->kind = PQQ_CMP;
			pp->strategy = BTEqualStrategyNumber;
			pp->cmp_proc = F_BTBOOLCMP;
			pp->valtype = BOOLOID;
			pp->valexpr = (Expr *) makeBoolConst(value, false);
			return true;
		}
	}
	return false;
}

/* ================================================================
 * Planning
 * ================================================================ */

typedef struct PqPlanState
{
	char	   *spec;
	int			hive;
	PqRemoteOpts *ro;
	List	   *attnos;			/* referenced columns */
	List	   *colnames;
	List	   *pushed;			/* PqPushed */
	double		total_rows;
	double		scan_rows;		/* in row groups that survive pruning */
	double		bytes;			/* compressed bytes of referenced columns */
	int			nfiles;
	int			nfiles_pruned;
	int			nrgs;
	int			nrgs_skipped;
	bool		remote;
} PqPlanState;

/* Plan-time quals with constant values, for estimates */
static PqQual *
plan_quals(PlannerInfo *root, List *pushed, int *nq)
{
	PqQual	   *qs = palloc0(sizeof(PqQual) * Max(list_length(pushed), 1));
	ListCell   *lc;
	int			n = 0;

	foreach(lc, pushed)
	{
		PqPushed   *pp = (PqPushed *) lfirst(lc);
		PqQual	   *q = &qs[n];

		q->attno = pp->attno;
		q->kind = pp->kind;
		q->strategy = pp->strategy;
		q->collation = pp->collation;
		q->is_float = pp->is_float;
		q->valtype = pp->valtype;
		if (pp->kind == PQQ_ISNULL || pp->kind == PQQ_NOTNULL)
			q->ready = true;
		else
		{
			Node	   *v = estimate_expression_value(root, (Node *) pp->valexpr);

			if (!IsA(v, Const))
				continue;
			fmgr_info(pp->cmp_proc, &q->cmpfn);
			if (pp->kind == PQQ_CMP)
			{
				q->value_null = ((Const *) v)->constisnull;
				q->value = ((Const *) v)->constvalue;
				q->ready = true;
			}
			else if (!((Const *) v)->constisnull)
			{
				ArrayType  *arr = DatumGetArrayTypeP(((Const *) v)->constvalue);
				int16		typlen;
				bool		byval;
				char		align;
				Datum	   *el;
				bool	   *nulls;
				int			ne,
							j,
							k = 0;

				if (ARR_ELEMTYPE(arr) != pp->valtype)
					continue;
				get_typlenbyvalalign(pp->valtype, &typlen, &byval, &align);
				deconstruct_array(arr, pp->valtype, typlen, byval, align, &el, &nulls, &ne);
				q->vals = palloc(sizeof(Datum) * Max(ne, 1));
				for (j = 0; j < ne; j++)
					if (!nulls[j])
						q->vals[k++] = el[j];
				q->nvals = k;
				q->ready = true;
			}
			else
				continue;
		}
		if (pp->kind == PQQ_CMP || pp->kind == PQQ_IN)
			fmgr_info(pp->cmp_proc, &q->cmpfn);
		n++;
	}
	*nq = n;
	return qs;
}

static void
parquetGetForeignRelSize(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid)
{
	PqPlanState *ps = palloc0(sizeof(PqPlanState));
	Relation	rel;
	TupleDesc	tupdesc;
	Bitmapset  *attrs = NULL;
	ListCell   *lc;
	List	   *locs;
	int			i;
	bool		whole_row;
	PqQual	   *quals;
	int			nq;
	double		sel;

	baserel->fdw_private = ps;
	get_table_options(foreigntableid, &ps->spec, &ps->hive, &ps->ro);
	ps->remote = pq_is_url(ps->spec);

	/* referenced columns: target list and conditions */
	pull_varattnos((Node *) baserel->reltarget->exprs, baserel->relid, &attrs);
	foreach(lc, baserel->baserestrictinfo)
	{
		RestrictInfo *ri = (RestrictInfo *) lfirst(lc);
		PqPushed	pp;

		pull_varattnos((Node *) ri->clause, baserel->relid, &attrs);
		if (pq_enable_pushdown && classify(baserel, ri->clause, &pp))
			{
			PqPushed   *copy = palloc(sizeof(PqPushed));

			memcpy(copy, &pp, sizeof(PqPushed));
			ps->pushed = lappend(ps->pushed, copy);
		}
	}
	whole_row = bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, attrs);

	rel = table_open(foreigntableid, AccessShareLock);
	tupdesc = RelationGetDescr(rel);
	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (att->attisdropped)
			continue;
		if (whole_row ||
			bms_is_member(att->attnum - FirstLowInvalidHeapAttributeNumber, attrs))
		{
			ps->attnos = lappend_int(ps->attnos, att->attnum);
			ps->colnames = lappend(ps->colnames, column_source_name(foreigntableid, att));
		}
	}

	/* metadata-based estimates */
	locs = pq_expand(ps->spec, ps->ro, ps->hive);
	quals = plan_quals(root, ps->pushed, &nq);
	{
		PqScan	   *scan = pq_scan_begin(tupdesc, ps->attnos, ps->colnames, locs,
										 ps->ro, quals, nq, NULL);
		PqScanEstimate est;

		scan->quals_ready = true;	/* plan_quals() set them up */
		pq_scan_estimate(scan, &est);
		ps->total_rows = est.total_rows;
		ps->scan_rows = est.scan_rows;
		ps->bytes = est.bytes;
		ps->nfiles = list_length(locs);
		ps->nfiles_pruned = est.files_pruned;
		ps->nrgs = est.row_groups;
		ps->nrgs_skipped = est.rg_skipped;
		pq_scan_end(scan);
	}
	table_close(rel, AccessShareLock);

	baserel->tuples = ps->total_rows;
	sel = clauselist_selectivity(root, baserel->baserestrictinfo, 0, JOIN_INNER, NULL);
	baserel->rows = clamp_row_est(Min(ps->total_rows * sel, Max(ps->scan_rows, 1.0)));
}

static void
plan_costs(PlannerInfo *root, RelOptInfo *baserel, PqPlanState *ps, int workers,
		   Cost *startup, Cost *total)
{
	double		pages = ps->bytes / BLCKSZ;
	double		ncols = list_length(ps->attnos);
	Cost		io,
				cpu;
	double		divisor = 1.0;

	*startup = baserel->baserestrictcost.startup + 10.0 * (ps->nfiles - ps->nfiles_pruned);
	io = pages * seq_page_cost * (ps->remote ? 4.0 : 1.0);
	cpu = ps->scan_rows * (cpu_tuple_cost + ncols * cpu_operator_cost * 0.5 +
						   baserel->baserestrictcost.per_tuple);
	if (ps->remote)
		*startup += 100.0 * (ps->nfiles - ps->nfiles_pruned);
	if (workers > 0)
	{
		divisor = workers;
		if (parallel_leader_participation)
		{
			double		leader = 1.0 - 0.3 * workers;

			if (leader > 0)
				divisor += leader;
		}
		/* each worker reads its own row groups: I/O is shared too */
		io /= divisor;
	}
	*total = *startup + io + cpu / divisor;
}

static void
parquetGetForeignPaths(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid)
{
	PqPlanState *ps = (PqPlanState *) baserel->fdw_private;
	Cost		startup,
				total;
	int			units = ps->nrgs - ps->nrgs_skipped;

	plan_costs(root, baserel, ps, 0, &startup, &total);
	add_path(baserel, (Path *)
			 create_foreignscan_path(root, baserel, NULL, baserel->rows, 0,
									 startup, total, NIL, NULL, NULL, NIL, NIL));

	if (baserel->consider_parallel && units >= 2 && max_parallel_workers_per_gather > 0)
	{
		int			workers = compute_parallel_worker(baserel, ps->bytes / BLCKSZ, -1,
													  max_parallel_workers_per_gather);
		ForeignPath *path;

		workers = Min(workers, units - 1);
		if (workers > 0)
		{
			double		divisor = workers;

			if (parallel_leader_participation && 1.0 - 0.3 * workers > 0)
				divisor += 1.0 - 0.3 * workers;
			plan_costs(root, baserel, ps, workers, &startup, &total);
			path = create_foreignscan_path(root, baserel, NULL,
										   clamp_row_est(baserel->rows / divisor), 0,
										   startup, total, NIL, NULL, NULL, NIL, NIL);
			path->path.parallel_aware = true;
			path->path.parallel_safe = true;
			path->path.parallel_workers = workers;
			add_partial_path(baserel, (Path *) path);
		}
	}
}

/*
 * fdw_private of the plan:
 *   0: attnos (IntList)
 *   1: colnames (list of String)
 *   2: pushed conditions, each an IntList
 *      (attno, kind, strategy, cmp_proc, collation, is_float, valtype, expr#)
 *   3: deparsed pushed conditions (list of String), for EXPLAIN
 *   4: plan estimates (IntList: files, files pruned, row groups, skipped)
 */
static ForeignScan *
parquetGetForeignPlan(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid,
					  ForeignPath *best_path, List *tlist, List *scan_clauses,
					  Plan *outer_plan)
{
	PqPlanState *ps = (PqPlanState *) baserel->fdw_private;
	List	   *pushed = NIL;
	List	   *texts = NIL;
	List	   *exprs = NIL;
	List	   *colnames = NIL;
	List	   *dpcontext;
	ListCell   *lc;
	char	   *relname = get_rel_name(foreigntableid);

	scan_clauses = extract_actual_clauses(scan_clauses, false);
	dpcontext = deparse_context_for(relname, foreigntableid);

	foreach(lc, ps->pushed)
	{
		PqPushed   *pp = (PqPushed *) lfirst(lc);
		int			ei = -1;
		Node	   *c;

		if (pp->valexpr)
		{
			ei = list_length(exprs);
			exprs = lappend(exprs, pp->valexpr);
		}
		{
			List	   *l = list_make5_int(pp->attno, pp->kind, pp->strategy,
										   (int) pp->cmp_proc, (int) pp->collation);

			l = lappend_int(l, pp->is_float);
			l = lappend_int(l, (int) pp->valtype);
			l = lappend_int(l, ei);
			pushed = lappend(pushed, l);
		}
		c = copyObject((Node *) pp->clause);
		ChangeVarNodes(c, baserel->relid, 1, 0);
		texts = lappend(texts, makeString(deparse_expression(c, dpcontext, false, false)));
	}
	foreach(lc, ps->colnames)
		colnames = lappend(colnames, makeString((char *) lfirst(lc)));

	return make_foreignscan(tlist, scan_clauses, baserel->relid, exprs,
							list_make5(ps->attnos, colnames, pushed, texts,
									   list_make4_int(ps->nfiles, ps->nfiles_pruned,
													  ps->nrgs, ps->nrgs_skipped)),
							NIL, NIL, outer_plan);
}

/* ================================================================
 * Execution
 * ================================================================ */

typedef struct PqExecState
{
	PqScan	   *scan;
	ExprState  *qual;			/* the scan's filter, evaluated early */
	List	   *texts;
	List	   *estimates;
	char	   *spec;
	List	   *colnames;
	bool		explain_only;
	PqScanCounters final;		/* counters, kept past the end of the scan */
	bool		have_final;
} PqExecState;

/* filter callback of the scan: the executor's qual on the columns read */
static bool
parquet_filter(void *arg, Datum *values, bool *nulls)
{
	ForeignScanState *node = (ForeignScanState *) arg;
	PqExecState *es = (PqExecState *) node->fdw_state;
	ExprContext *econtext = node->ss.ps.ps_ExprContext;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;

	/* values/nulls are the slot's own arrays */
	if (TTS_EMPTY(slot))
		ExecStoreVirtualTuple(slot);
	econtext->ecxt_scantuple = slot;
	ResetExprContext(econtext);
	if (ExecQual(es->qual, econtext))
		return true;
	InstrCountFiltered1(node, 1);
	ExecClearTuple(slot);
	return false;
}

static void
parquetBeginForeignScan(ForeignScanState *node, int eflags)
{
	ForeignScan *plan = (ForeignScan *) node->ss.ps.plan;
	PqExecState *es = palloc0(sizeof(PqExecState));
	Oid			relid = RelationGetRelid(node->ss.ss_currentRelation);
	List	   *attnos = (List *) list_nth(plan->fdw_private, 0);
	List	   *names = (List *) list_nth(plan->fdw_private, 1);
	List	   *pushed = (List *) list_nth(plan->fdw_private, 2);
	List	   *colnames = NIL;
	List	   *exprstates;
	PqQual	   *quals;
	int			nq = 0;
	int			hive;
	PqRemoteOpts *ro;
	List	   *locs = NIL;
	ListCell   *lc;

	node->fdw_state = es;
	es->texts = (List *) list_nth(plan->fdw_private, 3);
	es->estimates = (List *) list_nth(plan->fdw_private, 4);
	get_table_options(relid, &es->spec, &hive, &ro);
	foreach(lc, names)
		colnames = lappend(colnames, strVal(lfirst(lc)));
	es->colnames = colnames;
	if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
	{
		es->explain_only = true;
		return;
	}

	exprstates = ExecInitExprList(plan->fdw_exprs, (PlanState *) node);
	quals = palloc0(sizeof(PqQual) * Max(list_length(pushed), 1));
	foreach(lc, pushed)
	{
		List	   *l = (List *) lfirst(lc);
		PqQual	   *q = &quals[nq++];
		int			ei = list_nth_int(l, 7);

		q->attno = (AttrNumber) list_nth_int(l, 0);
		q->kind = (PqQualKind) list_nth_int(l, 1);
		q->strategy = list_nth_int(l, 2);
		q->cmp_proc = (Oid) list_nth_int(l, 3);
		q->collation = (Oid) list_nth_int(l, 4);
		q->is_float = list_nth_int(l, 5) != 0;
		q->valtype = (Oid) list_nth_int(l, 6);
		if (ei >= 0)
			q->valexpr = (ExprState *) list_nth(exprstates, ei);
		if (OidIsValid(q->cmp_proc))
			fmgr_info(q->cmp_proc, &q->cmpfn);
	}

	/* a parallel worker gets the file list from the leader */
	if (!(plan->scan.plan.parallel_aware && IsParallelWorker()))
		locs = pq_expand(es->spec, ro, hive);

	es->scan = pq_scan_begin(RelationGetDescr(node->ss.ss_currentRelation),
							 attnos, colnames, locs, ro, quals, nq,
							 node->ss.ps.ps_ExprContext);

	/*
	 * Late materialization: the scan evaluates the filter itself as soon as
	 * the columns it references are read, and decodes the other columns
	 * only for rows that pass.  The executor then has nothing left to check.
	 */
	if (node->ss.ps.qual != NULL)
	{
		Bitmapset  *fattrs = NULL;
		bool		whole_row;
		int			i;

		pull_varattnos((Node *) plan->scan.plan.qual, plan->scan.scanrelid, &fattrs);
		whole_row = bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, fattrs);
		for (i = 0; i < es->scan->ncols; i++)
		{
			PqScanCol  *c = &es->scan->cols[i];

			c->filter_col = whole_row ||
				bms_is_member(c->attno - FirstLowInvalidHeapAttributeNumber, fattrs);
		}
		es->qual = node->ss.ps.qual;
		node->ss.ps.qual = NULL;
		es->scan->filter = parquet_filter;
		es->scan->filter_arg = node;
	}
}

static TupleTableSlot *
parquetIterateForeignScan(ForeignScanState *node)
{
	PqExecState *es = (PqExecState *) node->fdw_state;
	TupleTableSlot *slot = node->ss.ss_ScanTupleSlot;

	ExecClearTuple(slot);
	if (pq_scan_next(es->scan, slot->tts_values, slot->tts_isnull))
	{
		if (TTS_EMPTY(slot))
			ExecStoreVirtualTuple(slot);
	}
	else
		ExecClearTuple(slot);
	return slot;
}

static void
parquetReScanForeignScan(ForeignScanState *node)
{
	PqExecState *es = (PqExecState *) node->fdw_state;

	pq_scan_rescan(es->scan);
}

static void
save_counters(PqExecState *es)
{
	if (es->scan && !es->have_final)
	{
		es->final = es->scan->cnt;
		if (es->scan->pstate && !IsParallelWorker())
			pq_parallel_collect(es->scan->pstate, &es->final);
		es->have_final = true;
	}
}

static void
parquetEndForeignScan(ForeignScanState *node)
{
	PqExecState *es = (PqExecState *) node->fdw_state;

	if (es == NULL || es->scan == NULL)
		return;
	pq_scan_end(es->scan);
	es->scan = NULL;
}

static void
parquetShutdownForeignScan(ForeignScanState *node)
{
	PqExecState *es = (PqExecState *) node->fdw_state;

	if (es && es->scan)
		save_counters(es);
}

static void
parquetExplainForeignScan(ForeignScanState *node, ExplainState *es)
{
	PqExecState *st = (PqExecState *) node->fdw_state;
	StringInfoData buf;
	ListCell   *lc;

	ExplainPropertyText("Parquet Location", pq_redact(st->spec), es);

	initStringInfo(&buf);
	foreach(lc, st->colnames)
		appendStringInfo(&buf, "%s%s", buf.len ? ", " : "", (char *) lfirst(lc));
	if (st->colnames == NIL)
		appendStringInfoString(&buf, "(none, row count only)");
	ExplainPropertyText("Parquet Columns", buf.data, es);

	if (st->texts)
	{
		resetStringInfo(&buf);
		foreach(lc, st->texts)
			appendStringInfo(&buf, "%s%s", buf.len ? ", " : "", strVal(lfirst(lc)));
		ExplainPropertyText("Parquet Filter", buf.data, es);
	}

	if (es->analyze && st->scan)
	{
		PqScanCounters *c;

		save_counters(st);
		c = &st->final;
		if (es->format == EXPLAIN_FORMAT_TEXT)
		{
			resetStringInfo(&buf);
			appendStringInfo(&buf, INT64_FORMAT " read, " INT64_FORMAT " pruned",
							 c->files, c->files_pruned);
			ExplainPropertyText("Parquet Files", buf.data, es);
			resetStringInfo(&buf);
			appendStringInfo(&buf, INT64_FORMAT " read, " INT64_FORMAT
							 " skipped by statistics, " INT64_FORMAT " by page index",
							 c->row_groups - c->rg_skipped_stats - c->rg_skipped_pages,
							 c->rg_skipped_stats, c->rg_skipped_pages);
			ExplainPropertyText("Parquet Row Groups", buf.data, es);
			if (c->pages_skipped > 0)
				ExplainPropertyInteger("Parquet Pages Skipped", NULL, c->pages_skipped, es);
			if (es->verbose)
			{
				ExplainPropertyInteger("Parquet Bytes Read", NULL, c->bytes_read, es);
				ExplainPropertyInteger("Parquet Read Requests", NULL, c->requests, es);
			}
		}
		else
		{
			ExplainPropertyInteger("Parquet Files Read", NULL, c->files, es);
			ExplainPropertyInteger("Parquet Files Pruned", NULL, c->files_pruned, es);
			ExplainPropertyInteger("Parquet Row Groups Read", NULL,
								   c->row_groups - c->rg_skipped_stats - c->rg_skipped_pages, es);
			ExplainPropertyInteger("Parquet Row Groups Skipped By Statistics", NULL,
								   c->rg_skipped_stats, es);
			ExplainPropertyInteger("Parquet Row Groups Skipped By Page Index", NULL,
								   c->rg_skipped_pages, es);
			ExplainPropertyInteger("Parquet Pages Skipped", NULL, c->pages_skipped, es);
			ExplainPropertyInteger("Parquet Bytes Read", NULL, c->bytes_read, es);
			ExplainPropertyInteger("Parquet Read Requests", NULL, c->requests, es);
		}
	}
	else if (st->estimates && list_length(st->estimates) == 4)
	{
		int			nf = list_nth_int(st->estimates, 0);
		int			nfp = list_nth_int(st->estimates, 1);
		int			nrg = list_nth_int(st->estimates, 2);
		int			nrs = list_nth_int(st->estimates, 3);

		if (es->format == EXPLAIN_FORMAT_TEXT)
		{
			resetStringInfo(&buf);
			appendStringInfo(&buf, "%d (%d pruned at planning)", nf, nfp);
			ExplainPropertyText("Parquet Files", buf.data, es);
			resetStringInfo(&buf);
			appendStringInfo(&buf, "%d (%d skippable by statistics at planning)", nrg, nrs);
			ExplainPropertyText("Parquet Row Groups", buf.data, es);
		}
		else
		{
			ExplainPropertyInteger("Parquet Files", NULL, nf, es);
			ExplainPropertyInteger("Parquet Files Pruned At Planning", NULL, nfp, es);
			ExplainPropertyInteger("Parquet Row Groups", NULL, nrg, es);
			ExplainPropertyInteger("Parquet Row Groups Skippable At Planning", NULL, nrs, es);
		}
	}
}

/* ---- parallel scan ---- */

static bool
parquetIsForeignScanParallelSafe(PlannerInfo *root, RelOptInfo *rel, RangeTblEntry *rte)
{
	return true;
}

static Size
parquetEstimateDSMForeignScan(ForeignScanState *node, ParallelContext *pcxt)
{
	PqExecState *es = (PqExecState *) node->fdw_state;

	return pq_parallel_size(es->scan);
}

static void
parquetInitializeDSMForeignScan(ForeignScanState *node, ParallelContext *pcxt,
								void *coordinate)
{
	PqExecState *es = (PqExecState *) node->fdw_state;

	pq_parallel_init(es->scan, (PqParallelState *) coordinate);
}

static void
parquetReInitializeDSMForeignScan(ForeignScanState *node, ParallelContext *pcxt,
								  void *coordinate)
{
	pq_parallel_reset((PqParallelState *) coordinate);
}

static void
parquetInitializeWorkerForeignScan(ForeignScanState *node, shm_toc *toc,
								   void *coordinate)
{
	PqExecState *es = (PqExecState *) node->fdw_state;
	PqParallelState *ps = (PqParallelState *) coordinate;
	MemoryContext old = MemoryContextSwitchTo(es->scan->cxt);

	es->scan->locs = pq_parallel_locations(ps);
	es->scan->nlocs = list_length(es->scan->locs);
	MemoryContextSwitchTo(old);
	pq_parallel_attach(es->scan, ps);
}

/* ================================================================
 * ANALYZE
 * ================================================================ */

static int
parquet_acquire_sample_rows(Relation onerel, int elevel, HeapTuple *rows,
							int targrows, double *totalrows, double *totaldeadrows)
{
	TupleDesc	tupdesc = RelationGetDescr(onerel);
	Oid			relid = RelationGetRelid(onerel);
	char	   *spec;
	int			hive;
	PqRemoteOpts *ro;
	List	   *attnos = NIL;
	List	   *names = NIL;
	List	   *locs;
	PqScan	   *scan;
	PqScanEstimate est;
	Datum	   *values = palloc(sizeof(Datum) * tupdesc->natts);
	bool	   *nulls = palloc(sizeof(bool) * tupdesc->natts);
	ReservoirStateData rstate;
	double		rowstoskip = -1;
	double		seen = 0;
	int			numrows = 0;
	int			i;

	get_table_options(relid, &spec, &hive, &ro);
	for (i = 0; i < tupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i);

		if (att->attisdropped)
			continue;
		attnos = lappend_int(attnos, att->attnum);
		names = lappend(names, column_source_name(relid, att));
	}
	locs = pq_expand(spec, ro, hive);
	scan = pq_scan_begin(tupdesc, attnos, names, locs, ro, NULL, 0, NULL);
	pq_scan_estimate(scan, &est);
	pq_scan_rescan(scan);
	/* large tables: read a random subset of row groups */
	if (est.total_rows > (double) targrows * 50)
		scan->sample_prob = (double) targrows * 50 / est.total_rows;

	reservoir_init_selection_state(&rstate, targrows);
	while (pq_scan_next(scan, values, nulls))
	{
		vacuum_delay_point(true);
		if (numrows < targrows)
			rows[numrows++] = heap_form_tuple(tupdesc, values, nulls);
		else
		{
			if (rowstoskip < 0)
				rowstoskip = reservoir_get_next_S(&rstate, seen, targrows);
			if (rowstoskip <= 0)
			{
				int			k = (int) (targrows * sampler_random_fract(&rstate.randstate));

				heap_freetuple(rows[k]);
				rows[k] = heap_form_tuple(tupdesc, values, nulls);
			}
			rowstoskip -= 1;
		}
		seen += 1;
	}
	pq_scan_end(scan);

	*totalrows = est.total_rows;
	*totaldeadrows = 0;
	ereport(elevel,
			(errmsg("\"%s\": sampled %.0f of %.0f rows from %d Parquet files",
					RelationGetRelationName(onerel), seen, est.total_rows,
					list_length(locs))));
	return numrows;
}

static bool
parquetAnalyzeForeignTable(Relation relation, AcquireSampleRowsFunc *func,
						   BlockNumber *totalpages)
{
	char	   *spec;
	int			hive;
	PqRemoteOpts *ro;
	List	   *locs;
	PqScan	   *scan;
	PqScanEstimate est;

	get_table_options(RelationGetRelid(relation), &spec, &hive, &ro);
	locs = pq_expand(spec, ro, hive);
	scan = pq_scan_begin(RelationGetDescr(relation), NIL, NIL, locs, ro, NULL, 0, NULL);
	pq_scan_estimate(scan, &est);
	pq_scan_end(scan);
	*totalpages = (BlockNumber) Min(est.file_bytes / BLCKSZ + 1, (double) MaxBlockNumber);
	*func = parquet_acquire_sample_rows;
	return true;
}

/* ================================================================
 * IMPORT FOREIGN SCHEMA
 * ================================================================ */

/* SQL type for a hive partition key: bigint, date or text */
char *
pq_partition_type(List *locs, const char *key)
{
	ListCell   *lc;
	bool		all_int = true,
				all_date = true,
				any = false;

	foreach(lc, locs)
	{
		PqLocation *l = (PqLocation *) lfirst(lc);
		int			i;

		for (i = 0; i < l->npart; i++)
		{
			const char *v = l->part_vals[i];
			const char *p;

			if (strcmp(l->part_keys[i], key) != 0 || v == NULL)
				continue;
			any = true;
			p = v;
			if (*p == '-')
				p++;
			if (*p == '\0' || strspn(p, "0123456789") != strlen(p) || strlen(p) > 18)
				all_int = false;
			if (strlen(v) != 10 || v[4] != '-' || v[7] != '-' ||
				strspn(v, "0123456789-") != 10)
				all_date = false;
		}
	}
	if (any && all_int)
		return "bigint";
	if (any && all_date)
		return "date";
	return "text";
}

static char *
table_name_for(const char *spec)
{
	const char *s = spec;
	const char *slash;
	char	   *name;
	char	   *dot;
	int			len;

	/* last literal path component */
	len = strlen(s);
	while (len > 1 && s[len - 1] == '/')
		len--;
	name = pnstrdup(s, len);
	while ((slash = strrchr(name, '/')) != NULL &&
		   (strpbrk(slash + 1, "*?[") != NULL || slash[1] == '\0'))
		*(char *) slash = '\0';
	slash = strrchr(name, '/');
	name = pstrdup(slash ? slash + 1 : name);
	dot = strrchr(name, '.');
	if (dot && pg_strcasecmp(dot, ".parquet") == 0)
		*dot = '\0';
	if (name[0] == '\0')
		name = pstrdup("parquet_table");
	return name;
}

static char *
create_table_sql(ImportForeignSchemaStmt *stmt, const char *table, const char *spec,
				 int hive, PqRemoteOpts *ro)
{
	List	   *locs = pq_expand(spec, ro, hive);
	PqLocation *first = (PqLocation *) linitial(locs);
	PqSource   *src = pq_source_open(first, ro, NULL);
	PqFileMeta *fm = pq_meta_get(src, NULL);
	StringInfoData sql;
	int			i;
	bool		any = false;

	initStringInfo(&sql);
	appendStringInfo(&sql, "CREATE FOREIGN TABLE %s.%s (",
					 quote_identifier(stmt->local_schema), quote_identifier(table));
	for (i = 0; i < fm->nfields; i++)
	{
		PqField    *f = &fm->fields[i];
		int			j;
		bool		shadowed = false;

		for (j = 0; j < first->npart; j++)
			if (pg_strcasecmp(first->part_keys[j], f->name) == 0)
				shadowed = true;
		if (shadowed)
			continue;
		appendStringInfo(&sql, "%s%s %s", any ? ", " : "",
						 quote_identifier(f->name), pq_type_sql(f->typid, f->typmod));
		if (strlen(f->name) >= NAMEDATALEN)
			appendStringInfo(&sql, " OPTIONS (column_name %s)", quote_literal_cstr(f->name));
		any = true;
	}
	for (i = 0; i < first->npart; i++)
	{
		appendStringInfo(&sql, "%s%s %s", any ? ", " : "",
						 quote_identifier(first->part_keys[i]),
						 pq_partition_type(locs, first->part_keys[i]));
		any = true;
	}
	appendStringInfo(&sql, ") SERVER %s OPTIONS (filename %s",
					 quote_identifier(stmt->server_name), quote_literal_cstr(spec));
	if (hive >= 0)
		appendStringInfo(&sql, ", hive_partitioning %s", hive ? "'true'" : "'false'");
	appendStringInfoChar(&sql, ')');
	pq_meta_release(fm);
	pq_source_close(src);
	return sql.data;
}

static int
cmp_str_cell(const ListCell *a, const ListCell *b)
{
	return strcmp((char *) lfirst(a), (char *) lfirst(b));
}

static List *
parquetImportForeignSchema(ImportForeignSchemaStmt *stmt, Oid serverOid)
{
	ForeignServer *srv = GetForeignServer(serverOid);
	char	   *spec = stmt->remote_schema;
	char	   *table = NULL;
	int			hive = -1;
	ListCell   *lc;
	List	   *cmds = NIL;
	PqRemoteOpts *ro = palloc0(sizeof(PqRemoteOpts));
	UserMapping *um = NULL;
	struct stat st;

	foreach(lc, stmt->options)
	{
		DefElem    *d = (DefElem *) lfirst(lc);

		if (strcmp(d->defname, "filename") == 0)
			spec = defGetString(d);
		else if (strcmp(d->defname, "table_name") == 0)
			table = defGetString(d);
		else if (strcmp(d->defname, "hive_partitioning") == 0)
			hive = parse_hive(defGetString(d));
		else
			ereport(ERROR,
					(errcode(ERRCODE_FDW_INVALID_OPTION_NAME),
					 errmsg("invalid option \"%s\"", d->defname),
					 errhint("Valid options are filename, table_name and hive_partitioning.")));
	}
	if (!may_read_server_files())
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("only superuser or a role with privileges of the pg_read_server_files role may import parquetio foreign tables")));
	if (pq_is_url(spec))
	{
		um = pq_user_mapping(serverOid);
		if (um)
			pq_remote_opts_from_list(um->options, ro);
		pq_remote_opts_from_list(srv->options, ro);
	}

	/* a local directory without table_name: one table per file / subdirectory */
	if (table == NULL && !pq_is_url(spec) && is_absolute_path(spec) &&
		strpbrk(spec, "*?[") == NULL && stat(spec, &st) == 0 && S_ISDIR(st.st_mode))
	{
		DIR		   *d;
		struct dirent *de;
		List	   *entries = NIL;

		pq_check_local_allowed(spec);
		d = AllocateDir(spec);
		while ((de = ReadDir(d, spec)) != NULL)
		{
			char	   *path;
			struct stat est;

			if (de->d_name[0] == '.' || de->d_name[0] == '_')
				continue;
			path = psprintf("%s%s%s", spec, spec[strlen(spec) - 1] == '/' ? "" : "/", de->d_name);
			if (stat(path, &est) != 0)
				continue;
			if (S_ISDIR(est.st_mode) ||
				(S_ISREG(est.st_mode) && strlen(de->d_name) > 8 &&
				 pg_strcasecmp(de->d_name + strlen(de->d_name) - 8, ".parquet") == 0))
				entries = lappend(entries, path);
		}
		FreeDir(d);
		list_sort(entries, cmp_str_cell);
		foreach(lc, entries)
		{
			char	   *path = (char *) lfirst(lc);
			char	   *name = table_name_for(path);

			/* a subdirectory without Parquet files is not a table */
			if (pq_has_parquet_files(path))
				cmds = lappend(cmds, create_table_sql(stmt, name, path, hive, ro));
		}
		return cmds;
	}
	return list_make1(create_table_sql(stmt, table ? table : table_name_for(spec),
									   spec, hive, ro));
}

/* ================================================================
 * Handler
 * ================================================================ */

Datum
parquetio_fdw_handler(PG_FUNCTION_ARGS)
{
	FdwRoutine *r = makeNode(FdwRoutine);

	r->GetForeignRelSize = parquetGetForeignRelSize;
	r->GetForeignPaths = parquetGetForeignPaths;
	r->GetForeignPlan = parquetGetForeignPlan;
	r->BeginForeignScan = parquetBeginForeignScan;
	r->IterateForeignScan = parquetIterateForeignScan;
	r->ReScanForeignScan = parquetReScanForeignScan;
	r->EndForeignScan = parquetEndForeignScan;
	r->ExplainForeignScan = parquetExplainForeignScan;
	r->AnalyzeForeignTable = parquetAnalyzeForeignTable;
	r->ImportForeignSchema = parquetImportForeignSchema;
	r->IsForeignScanParallelSafe = parquetIsForeignScanParallelSafe;
	r->EstimateDSMForeignScan = parquetEstimateDSMForeignScan;
	r->InitializeDSMForeignScan = parquetInitializeDSMForeignScan;
	r->ReInitializeDSMForeignScan = parquetReInitializeDSMForeignScan;
	r->InitializeWorkerForeignScan = parquetInitializeWorkerForeignScan;
	r->ShutdownForeignScan = parquetShutdownForeignScan;
	PG_RETURN_POINTER(r);
}
