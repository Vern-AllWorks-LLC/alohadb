/*-------------------------------------------------------------------------
 *
 * columnar_customscan.c
 *	  ColumnarScan: a custom scan node that replaces sequential scans of
 *	  columnar tables.
 *
 * The table AM interface does not tell a scan which columns are needed or
 * which quals apply.  The custom scan computes both at plan time: it only
 * decodes the columns referenced by the target list and quals, and it
 * pushes simple "column <op> pseudo-constant" quals (op from the column
 * type's default btree operator family) down to the reader, which skips
 * chunk groups whose min/max values cannot satisfy them.  The quals are
 * still evaluated for every returned row, so skipping is purely an
 * optimization.
 *
 * The node is parallel aware: participants claim whole stripes.
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_columnar/columnar_customscan.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/nbtree.h"
#include "access/parallel.h"
#include "access/relation.h"
#include "access/table.h"
#include "catalog/pg_am.h"
#include "catalog/pg_class.h"
#include "commands/defrem.h"
#include "commands/explain_format.h"
#include "commands/explain_state.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/extensible.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/cost.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "optimizer/restrictinfo.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/ruleutils.h"
#include "utils/spccache.h"

#include "pg_columnar.h"

typedef struct ColumnarScanState
{
	CustomScanState css;
	TableScanDesc scan;
	bool	   *needed;
	int			natts;
	List	   *quals;			/* pushed-down OpExprs */
	ColumnarSkipKey *keys;		/* compiled */
	ExprState **value_states;
	int		   *key_qual;		/* index into quals of each key */
	int			nkeys;
	uint64		removed_total;	/* parallel: copied from shared memory */
	bool		have_shared_total;
	pg_atomic_uint64 *shared_removed;
	ParallelTableScanDesc pscan;
} ColumnarScanState;

typedef struct ColumnarSharedState
{
	pg_atomic_uint64 removed;
	/* ParallelTableScanDesc follows at MAXALIGN offset */
} ColumnarSharedState;

#define SHARED_PSCAN(s) \
	((ParallelTableScanDesc) ((char *) (s) + MAXALIGN(sizeof(ColumnarSharedState))))

static set_rel_pathlist_hook_type prev_set_rel_pathlist_hook = NULL;

static Plan *columnar_plan_path(PlannerInfo *root, RelOptInfo *rel,
								CustomPath *best_path, List *tlist,
								List *clauses, List *custom_plans);
static Node *columnar_create_state(CustomScan *cscan);
static void columnar_begin(CustomScanState *node, EState *estate, int eflags);
static TupleTableSlot *columnar_exec(CustomScanState *node);
static void columnar_end(CustomScanState *node);
static void columnar_rescan(CustomScanState *node);
static Size columnar_estimate_dsm(CustomScanState *node, ParallelContext *pcxt);
static void columnar_init_dsm(CustomScanState *node, ParallelContext *pcxt,
							  void *coordinate);
static void columnar_reinit_dsm(CustomScanState *node, ParallelContext *pcxt,
								void *coordinate);
static void columnar_init_worker(CustomScanState *node, shm_toc *toc,
								 void *coordinate);
static void columnar_shutdown(CustomScanState *node);
static void columnar_explain(CustomScanState *node, List *ancestors,
							 ExplainState *es);

static const CustomPathMethods columnar_path_methods = {
	.CustomName = "ColumnarScan",
	.PlanCustomPath = columnar_plan_path,
};

static const CustomScanMethods columnar_scan_methods = {
	.CustomName = "ColumnarScan",
	.CreateCustomScanState = columnar_create_state,
};

static const CustomExecMethods columnar_exec_methods = {
	.CustomName = "ColumnarScan",
	.BeginCustomScan = columnar_begin,
	.ExecCustomScan = columnar_exec,
	.EndCustomScan = columnar_end,
	.ReScanCustomScan = columnar_rescan,
	.EstimateDSMCustomScan = columnar_estimate_dsm,
	.InitializeDSMCustomScan = columnar_init_dsm,
	.ReInitializeDSMCustomScan = columnar_reinit_dsm,
	.InitializeWorkerCustomScan = columnar_init_worker,
	.ShutdownCustomScan = columnar_shutdown,
	.ExplainCustomScan = columnar_explain,
};

/* ----------------------------------------------------------------
 * Qual analysis
 * ----------------------------------------------------------------
 */

/*
 * If clause is "Var op expr" or "expr op Var" with Var a plain column of
 * relation varno, expr free of Vars and volatile functions, and op a
 * btree comparison in the default operator family of the column's type,
 * return true and fill the outputs (op normalized to "Var op expr").
 */
static bool
analyze_qual(Expr *clause, Index varno, AttrNumber *attno, Oid *opno,
			 Expr **value, Oid *opfamily, int *strategy, Oid *coltype)
{
	OpExpr	   *op;
	Node	   *left;
	Node	   *right;
	Var		   *var;
	Oid			opclass;
	Oid			lefttype;
	Oid			righttype;
	Oid			oper;
	Oid			collation;
	int			strat;

	if (!IsA(clause, OpExpr))
		return false;
	op = (OpExpr *) clause;
	if (list_length(op->args) != 2)
		return false;
	left = linitial(op->args);
	right = lsecond(op->args);
	oper = op->opno;

	while (IsA(left, RelabelType))
		left = (Node *) ((RelabelType *) left)->arg;
	while (IsA(right, RelabelType))
		right = (Node *) ((RelabelType *) right)->arg;

	if (IsA(left, Var) && ((Var *) left)->varno == varno &&
		((Var *) left)->varlevelsup == 0)
	{
		var = (Var *) left;
		*value = (Expr *) lsecond(op->args);
	}
	else if (IsA(right, Var) && ((Var *) right)->varno == varno &&
			 ((Var *) right)->varlevelsup == 0)
	{
		var = (Var *) right;
		*value = (Expr *) linitial(op->args);
		oper = get_commutator(oper);
		if (!OidIsValid(oper))
			return false;
	}
	else
		return false;

	if (var->varattno <= 0)
		return false;
	if (contain_var_clause((Node *) *value) ||
		contain_volatile_functions((Node *) *value) ||
		contain_subplans((Node *) *value))
		return false;

	opclass = GetDefaultOpClass(var->vartype, BTREE_AM_OID);
	if (!OidIsValid(opclass))
		return false;
	*opfamily = get_opclass_family(opclass);
	strat = get_op_opfamily_strategy(oper, *opfamily);
	if (strat == 0)
		return false;
	get_op_opfamily_properties(oper, *opfamily, false, &strat, &lefttype,
							   &righttype);
	if (lefttype != var->vartype)
		return false;

	/* min/max were computed with the column's collation */
	collation = op->inputcollid;
	if (OidIsValid(var->varcollid) && collation != var->varcollid)
		return false;

	/* need <= and >= for equality */
	if (strat == BTEqualStrategyNumber &&
		(!OidIsValid(get_opfamily_member(*opfamily, lefttype, righttype,
										 BTLessEqualStrategyNumber)) ||
		 !OidIsValid(get_opfamily_member(*opfamily, lefttype, righttype,
										 BTGreaterEqualStrategyNumber))))
		return false;

	*attno = var->varattno;
	*opno = oper;
	*strategy = strat;
	*coltype = lefttype;
	return true;
}

/* ----------------------------------------------------------------
 * Planning
 * ----------------------------------------------------------------
 */
static double
parallel_divisor(int workers)
{
	double		divisor = workers;

	if (parallel_leader_participation)
	{
		double		leader = 1.0 - (0.3 * workers);

		if (leader > 0)
			divisor += leader;
	}
	return divisor;
}

static CustomPath *
create_columnar_path(PlannerInfo *root, RelOptInfo *rel, int workers)
{
	CustomPath *cpath = makeNode(CustomPath);
	Relids		required_outer = rel->lateral_relids;
	ParamPathInfo *param_info = get_baserel_parampathinfo(root, rel,
														  required_outer);
	QualCost	qpqual_cost;
	Cost		startup_cost;
	Cost		cpu_run_cost;
	Cost		disk_run_cost;
	double		spc_seq_page_cost;
	Bitmapset  *attrs = NULL;
	ListCell   *lc;
	double		fraction;
	int			natts = rel->max_attr;
	int			nneeded = 0;
	double		rows;

	cpath->path.pathtype = T_CustomScan;
	cpath->path.parent = rel;
	cpath->path.pathtarget = rel->reltarget;
	cpath->path.param_info = param_info;
	cpath->path.parallel_aware = workers > 0;
	cpath->path.parallel_safe = rel->consider_parallel;
	cpath->path.parallel_workers = workers;
	cpath->path.pathkeys = NIL;
	cpath->flags = 0;
	cpath->methods = &columnar_path_methods;

	/* fraction of columns that must be read */
	pull_varattnos((Node *) rel->reltarget->exprs, rel->relid, &attrs);
	foreach(lc, rel->baserestrictinfo)
		pull_varattnos((Node *) ((RestrictInfo *) lfirst(lc))->clause,
					   rel->relid, &attrs);
	if (bms_is_member(0 - FirstLowInvalidHeapAttributeNumber, attrs))
		nneeded = natts;
	else
	{
		int			x = -1;

		while ((x = bms_next_member(attrs, x)) >= 0)
			if (x + FirstLowInvalidHeapAttributeNumber > 0)
				nneeded++;
	}
	fraction = natts > 0 ? Max((double) nneeded, 1.0) / natts : 1.0;

	if (param_info)
	{
		cost_qual_eval(&qpqual_cost, param_info->ppi_clauses, root);
		qpqual_cost.startup += rel->baserestrictcost.startup;
		qpqual_cost.per_tuple += rel->baserestrictcost.per_tuple;
		rows = param_info->ppi_rows;
	}
	else
	{
		qpqual_cost = rel->baserestrictcost;
		rows = rel->rows;
	}

	get_tablespace_page_costs(rel->reltablespace, NULL, &spc_seq_page_cost);
	disk_run_cost = spc_seq_page_cost * rel->pages * fraction;
	startup_cost = qpqual_cost.startup;
	cpu_run_cost = (cpu_tuple_cost + qpqual_cost.per_tuple) * rel->tuples;
	if (workers > 0)
	{
		double		divisor = parallel_divisor(workers);

		cpu_run_cost /= divisor;
		rows = clamp_row_est(rows / divisor);
	}
	startup_cost += rel->reltarget->cost.startup;
	cpu_run_cost += rel->reltarget->cost.per_tuple * rows;

	cpath->path.rows = rows;
	cpath->path.startup_cost = startup_cost;
	cpath->path.total_cost = startup_cost + cpu_run_cost + disk_run_cost;
	return cpath;
}

/* extra cost per row fetched by TID */
#define COLUMNAR_INDEX_FETCH_COST	0.25
#define COLUMNAR_BITMAP_FETCH_COST	0.02

static void
penalize_tid_fetches(Path *p)
{
	double		per_row = 0;

	if (IsA(p, IndexPath))
		per_row = COLUMNAR_INDEX_FETCH_COST;
	else if (IsA(p, BitmapHeapPath))
		per_row = COLUMNAR_BITMAP_FETCH_COST;
	p->total_cost += per_row * p->rows;
}

static void
columnar_set_rel_pathlist(PlannerInfo *root, RelOptInfo *rel, Index rti,
						  RangeTblEntry *rte)
{
	Relation	relation;
	bool		is_columnar;
	ListCell   *lc;

	if (prev_set_rel_pathlist_hook)
		prev_set_rel_pathlist_hook(root, rel, rti, rte);

	if (!columnar_enable_custom_scan)
		return;
	if (rte->rtekind != RTE_RELATION || rte->tablesample != NULL ||
		(rte->relkind != RELKIND_RELATION && rte->relkind != RELKIND_MATVIEW))
		return;
	if (rel->reloptkind != RELOPT_BASEREL &&
		rel->reloptkind != RELOPT_OTHER_MEMBER_REL)
		return;
	if (rte->inh)
		return;					/* inheritance parent: handled per child */

	relation = relation_open(rte->relid, NoLock);
	is_columnar = columnar_is_columnar_rel(relation);
	relation_close(relation, NoLock);
	if (!is_columnar)
		return;

	/*
	 * Our scan replaces plain sequential scans.  Fetching rows by TID has to
	 * decode a whole chunk group, which is far more expensive than reading
	 * a heap page when the TIDs are not clustered, so index paths that fetch
	 * many rows are made more expensive.
	 */
	{
		List	   *old = rel->pathlist;

		rel->pathlist = NIL;
		foreach(lc, old)
		{
			Path	   *p = (Path *) lfirst(lc);

			if (p->pathtype == T_SeqScan)
				continue;
			penalize_tid_fetches(p);
			add_path(rel, p);
		}
		old = rel->partial_pathlist;
		rel->partial_pathlist = NIL;
		foreach(lc, old)
		{
			Path	   *p = (Path *) lfirst(lc);

			if (p->pathtype == T_SeqScan)
				continue;
			penalize_tid_fetches(p);
			add_partial_path(rel, p);
		}
	}

	add_path(rel, (Path *) create_columnar_path(root, rel, 0));

	if (columnar_enable_parallel_scan && rel->consider_parallel &&
		rel->lateral_relids == NULL && max_parallel_workers_per_gather > 0)
	{
		int			workers = compute_parallel_worker(rel, rel->pages, -1,
													  max_parallel_workers_per_gather);

		if (workers > 0)
			add_partial_path(rel, (Path *) create_columnar_path(root, rel, workers));
	}
}

static Plan *
columnar_plan_path(PlannerInfo *root, RelOptInfo *rel, CustomPath *best_path,
				   List *tlist, List *clauses, List *custom_plans)
{
	CustomScan *cscan = makeNode(CustomScan);
	Bitmapset  *attrs = NULL;
	List	   *attnos = NIL;
	List	   *pushed = NIL;
	ListCell   *lc;
	int			x = -1;

	clauses = extract_actual_clauses(clauses, false);

	cscan->scan.plan.targetlist = tlist;
	cscan->scan.plan.qual = clauses;
	cscan->scan.scanrelid = rel->relid;
	cscan->flags = best_path->flags;
	cscan->methods = &columnar_scan_methods;

	pull_varattnos((Node *) tlist, rel->relid, &attrs);
	pull_varattnos((Node *) rel->reltarget->exprs, rel->relid, &attrs);
	pull_varattnos((Node *) clauses, rel->relid, &attrs);
	while ((x = bms_next_member(attrs, x)) >= 0)
	{
		AttrNumber	a = x + FirstLowInvalidHeapAttributeNumber;

		if (a == 0)
		{
			/* whole-row reference: everything */
			attnos = list_make1_int(0);
			break;
		}
		if (a > 0)
			attnos = lappend_int(attnos, a);
	}

	foreach(lc, clauses)
	{
		Expr	   *clause = (Expr *) lfirst(lc);
		AttrNumber	attno;
		Oid			opno;
		Expr	   *value;
		Oid			opfamily;
		int			strategy;
		Oid			coltype;

		if (analyze_qual(clause, rel->relid, &attno, &opno, &value, &opfamily,
						 &strategy, &coltype))
			pushed = lappend(pushed, copyObject(clause));
	}

	cscan->custom_exprs = pushed;
	cscan->custom_private = list_make1(attnos);
	return &cscan->scan.plan;
}

/* ----------------------------------------------------------------
 * Execution
 * ----------------------------------------------------------------
 */
static Node *
columnar_create_state(CustomScan *cscan)
{
	ColumnarScanState *state = (ColumnarScanState *) newNode(sizeof(ColumnarScanState),
															 T_CustomScanState);

	state->css.methods = &columnar_exec_methods;
	/* must match columnar_slot_callbacks(): EvalPlanQual uses table slots */
	state->css.slotOps = &TTSOpsHeapTuple;
	return (Node *) state;
}

static void
columnar_begin(CustomScanState *node, EState *estate, int eflags)
{
	ColumnarScanState *state = (ColumnarScanState *) node;
	CustomScan *cscan = (CustomScan *) node->ss.ps.plan;
	Relation	rel = node->ss.ss_currentRelation;
	List	   *attnos = (List *) linitial(cscan->custom_private);
	ListCell   *lc;
	int			i = 0;

	state->natts = RelationGetDescr(rel)->natts;
	state->needed = palloc0(sizeof(bool) * Max(state->natts, 1));
	foreach(lc, attnos)
	{
		int			a = lfirst_int(lc);

		if (a == 0)
		{
			for (int j = 0; j < state->natts; j++)
				state->needed[j] = true;
			break;
		}
		if (a <= state->natts)
			state->needed[a - 1] = true;
	}

	state->quals = cscan->custom_exprs;
	state->nkeys = 0;
	state->keys = palloc0(sizeof(ColumnarSkipKey) * Max(list_length(state->quals), 1));
	state->value_states = palloc0(sizeof(ExprState *) * Max(list_length(state->quals), 1));
	state->key_qual = palloc0(sizeof(int) * Max(list_length(state->quals), 1));
	foreach(lc, state->quals)
	{
		Expr	   *clause = (Expr *) lfirst(lc);
		AttrNumber	attno;
		Oid			opno;
		Expr	   *value;
		Oid			opfamily;
		int			strategy;
		Oid			coltype;
		ColumnarSkipKey *key;
		Oid			righttype;

		if (!analyze_qual(clause, cscan->scan.scanrelid, &attno, &opno, &value,
						  &opfamily, &strategy, &coltype))
		{
			i++;
			continue;
		}
		key = &state->keys[state->nkeys];
		key->attno = attno;
		key->strategy = strategy;
		key->collation = ((OpExpr *) clause)->inputcollid;
		righttype = exprType((Node *) value);
		switch (strategy)
		{
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				fmgr_info(get_opcode(opno), &key->le_fn);
				key->have_le = true;
				break;
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				fmgr_info(get_opcode(opno), &key->ge_fn);
				key->have_ge = true;
				break;
			case BTEqualStrategyNumber:
				{
					Oid			le = get_opfamily_member(opfamily, coltype, righttype,
														 BTLessEqualStrategyNumber);
					Oid			ge = get_opfamily_member(opfamily, coltype, righttype,
														 BTGreaterEqualStrategyNumber);

					if (!OidIsValid(le) || !OidIsValid(ge))
					{
						i++;
						continue;
					}
					fmgr_info(get_opcode(le), &key->le_fn);
					fmgr_info(get_opcode(ge), &key->ge_fn);
					key->have_le = key->have_ge = true;
				}
				break;
			default:
				i++;
				continue;
		}
		state->value_states[state->nkeys] = ExecInitExpr(value, &node->ss.ps);
		state->key_qual[state->nkeys] = i;
		state->nkeys++;
		i++;
	}
}

/*
 * Evaluate the comparison values and hand projection and skip keys to the
 * reader.  Called whenever a scan (re)starts.
 */
static void
setup_read(ColumnarScanState *state)
{
	ColumnarScanDesc cscan = (ColumnarScanDesc) state->scan;
	ColumnarReadState *rs = cscan->rs;
	ExprContext *econtext = state->css.ss.ps.ps_ExprContext;
	ColumnarSkipKey *keys;
	int			n = 0;
	MemoryContext old;

	for (int a = 0; a < rs->natts && a < state->natts; a++)
		rs->needed[a] = state->needed[a];

	old = MemoryContextSwitchTo(cscan->scan_cxt);
	keys = palloc0(sizeof(ColumnarSkipKey) * Max(state->nkeys, 1));
	MemoryContextSwitchTo(old);
	for (int k = 0; k < state->nkeys; k++)
	{
		bool		isnull;
		Datum		v;
		Form_pg_attribute attr;

		v = ExecEvalExprSwitchContext(state->value_states[k], econtext, &isnull);
		if (isnull)
			continue;
		keys[n] = state->keys[k];
		attr = TupleDescAttr(RelationGetDescr(rs->rel), keys[n].attno - 1);
		(void) attr;
		old = MemoryContextSwitchTo(cscan->scan_cxt);
		{
			int16		typlen;
			bool		typbyval;
			Oid			type = exprType((Node *) state->value_states[k]->expr);

			get_typlenbyval(type, &typlen, &typbyval);
			keys[n].value = datumCopy(v, typbyval, typlen);
		}
		MemoryContextSwitchTo(old);
		n++;
	}
	columnar_set_skip_keys(rs, keys, n);
	rs->shared_removed = state->shared_removed;
}

static TupleTableSlot *
columnar_next(ScanState *ss)
{
	ColumnarScanState *state = (ColumnarScanState *) ss;
	TupleTableSlot *slot = ss->ss_ScanTupleSlot;

	if (state->scan == NULL)
	{
		EState	   *estate = ss->ps.state;

		state->scan = table_beginscan(ss->ss_currentRelation,
									  estate->es_snapshot, 0, NULL, SO_NONE);
		setup_read(state);
	}
	if (columnar_read_next_row(((ColumnarScanDesc) state->scan)->rs, slot))
		return slot;
	ExecClearTuple(slot);
	return NULL;
}

static bool
columnar_recheck(ScanState *ss, TupleTableSlot *slot)
{
	return true;
}

static TupleTableSlot *
columnar_exec(CustomScanState *node)
{
	return ExecScan(&node->ss, (ExecScanAccessMtd) columnar_next,
					(ExecScanRecheckMtd) columnar_recheck);
}

static void
columnar_end(CustomScanState *node)
{
	ColumnarScanState *state = (ColumnarScanState *) node;

	if (state->scan)
	{
		if (!state->have_shared_total)
			state->removed_total = ((ColumnarScanDesc) state->scan)->rs->chunk_groups_removed;
		table_endscan(state->scan);
		state->scan = NULL;
	}
}

static void
columnar_rescan(CustomScanState *node)
{
	ColumnarScanState *state = (ColumnarScanState *) node;

	if (state->scan)
	{
		table_rescan(state->scan, NULL);
		setup_read(state);
	}
	ExecScanReScan(&node->ss);
}

static Size
columnar_estimate_dsm(CustomScanState *node, ParallelContext *pcxt)
{
	EState	   *estate = node->ss.ps.state;

	return MAXALIGN(sizeof(ColumnarSharedState)) +
		table_parallelscan_estimate(node->ss.ss_currentRelation,
									estate->es_snapshot);
}

static void
columnar_init_dsm(CustomScanState *node, ParallelContext *pcxt,
				  void *coordinate)
{
	ColumnarScanState *state = (ColumnarScanState *) node;
	ColumnarSharedState *shared = (ColumnarSharedState *) coordinate;
	EState	   *estate = node->ss.ps.state;

	pg_atomic_init_u64(&shared->removed, 0);
	table_parallelscan_initialize(node->ss.ss_currentRelation,
								  SHARED_PSCAN(shared), estate->es_snapshot);
	state->shared_removed = &shared->removed;
	state->pscan = SHARED_PSCAN(shared);
	state->scan = table_beginscan_parallel(node->ss.ss_currentRelation,
										   state->pscan, SO_NONE);
	setup_read(state);
}

static void
columnar_reinit_dsm(CustomScanState *node, ParallelContext *pcxt,
					void *coordinate)
{
	ColumnarSharedState *shared = (ColumnarSharedState *) coordinate;

	table_parallelscan_reinitialize(node->ss.ss_currentRelation,
									SHARED_PSCAN(shared));
}

static void
columnar_init_worker(CustomScanState *node, shm_toc *toc, void *coordinate)
{
	ColumnarScanState *state = (ColumnarScanState *) node;
	ColumnarSharedState *shared = (ColumnarSharedState *) coordinate;

	state->shared_removed = &shared->removed;
	state->pscan = SHARED_PSCAN(shared);
	state->scan = table_beginscan_parallel(node->ss.ss_currentRelation,
										   state->pscan, SO_NONE);
	setup_read(state);
}

static void
columnar_shutdown(CustomScanState *node)
{
	ColumnarScanState *state = (ColumnarScanState *) node;

	if (state->shared_removed && !IsParallelWorker())
	{
		state->removed_total = pg_atomic_read_u64(state->shared_removed);
		state->have_shared_total = true;
		state->shared_removed = NULL;
		if (state->scan)
			((ColumnarScanDesc) state->scan)->rs->shared_removed = NULL;
	}
}

static void
columnar_explain(CustomScanState *node, List *ancestors, ExplainState *es)
{
	ColumnarScanState *state = (ColumnarScanState *) node;

	if (state->quals != NIL)
	{
		List	   *context;
		bool		useprefix = list_length(es->rtable) > 1 || es->verbose;
		Node	   *expr;
		char	   *str;

		context = set_deparse_context_plan(es->deparse_cxt,
										   node->ss.ps.plan, ancestors);
		if (list_length(state->quals) == 1)
			expr = (Node *) linitial(state->quals);
		else
			expr = (Node *) make_ands_explicit(state->quals);
		str = deparse_expression(expr, context, useprefix, false);
		ExplainPropertyText("Columnar Chunk Group Filters", str, es);
	}
	if (es->verbose)
	{
		StringInfoData buf;
		TupleDesc	desc = RelationGetDescr(node->ss.ss_currentRelation);
		bool		first = true;

		initStringInfo(&buf);
		for (int a = 0; a < state->natts; a++)
		{
			if (!state->needed[a] || TupleDescAttr(desc, a)->attisdropped)
				continue;
			if (!first)
				appendStringInfoString(&buf, ", ");
			appendStringInfoString(&buf,
								   quote_identifier(NameStr(TupleDescAttr(desc, a)->attname)));
			first = false;
		}
		if (first)
			appendStringInfoString(&buf, "<none>");
		ExplainPropertyText("Columnar Projected Columns", buf.data, es);
	}
	if (es->analyze && state->quals != NIL)
	{
		uint64		removed = state->removed_total;

		if (state->scan && !state->have_shared_total)
			removed = ((ColumnarScanDesc) state->scan)->rs->chunk_groups_removed;
		ExplainPropertyInteger("Columnar Chunk Groups Removed by Filter", NULL,
							   (int64) removed, es);
	}
}

void
columnar_customscan_init(void)
{
	RegisterCustomScanMethods(&columnar_scan_methods);
	prev_set_rel_pathlist_hook = set_rel_pathlist_hook;
	set_rel_pathlist_hook = columnar_set_rel_pathlist;
}
