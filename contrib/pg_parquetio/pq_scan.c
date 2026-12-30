/*-------------------------------------------------------------------------
 *
 * pq_scan.c
 *	  Scan engine of the typed Parquet reader, shared by the foreign data
 *	  wrapper, ANALYZE and read_parquet_typed():
 *
 *	  - iterates over files and row groups (or over row groups claimed from
 *	    shared memory in a parallel scan),
 *	  - prunes files by hive partition values and row groups by column
 *	    chunk statistics, then narrows the rows of a row group with the
 *	    page index (ColumnIndex / OffsetIndex) when the file has one,
 *	  - fetches only the column chunks (or, with a page index, only the
 *	    pages) of the referenced columns, coalescing nearby byte ranges,
 *	  - decodes rows into datums of the declared column types.
 *
 *	  Skipping is conservative: a row group or page is skipped only when its
 *	  statistics prove that no row can satisfy the pushed-down condition;
 *	  all conditions are still checked on every returned row.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_scan.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <math.h>

#include "access/parallel.h"
#include "access/stratnum.h"
#include "catalog/pg_type.h"
#include "common/pg_prng.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "optimizer/optimizer.h"
#include "parser/parse_coerce.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"

#include "pq_internal.h"

#define PQ_LOCAL_MERGE_GAP		(64 * 1024)
#define PQ_REMOTE_MERGE_GAP		(1024 * 1024)

/* ================================================================
 * Statistics evaluation
 * ================================================================ */

static int
qcmp(PqQual *q, Datum coldatum, Datum value)
{
	return DatumGetInt32(FunctionCall2Coll(&q->cmpfn, q->collation, coldatum, value));
}

/* can a value range [min,max] contain a row satisfying "col <strategy> v"? */
static bool
cmp_may_match(PqQual *q, Datum min, Datum max, Datum v)
{
	switch (q->strategy)
	{
		case BTLessStrategyNumber:
			return qcmp(q, min, v) < 0;
		case BTLessEqualStrategyNumber:
			return qcmp(q, min, v) <= 0;
		case BTEqualStrategyNumber:
			return qcmp(q, min, v) <= 0 && qcmp(q, max, v) >= 0;
		case BTGreaterEqualStrategyNumber:
			/* NaN sorts above everything and is not in the statistics */
			return q->is_float || qcmp(q, max, v) >= 0;
		case BTGreaterStrategyNumber:
			return q->is_float || qcmp(q, max, v) > 0;
	}
	return true;
}

static bool
float_is_nan(PqQual *q, Datum v)
{
	if (!q->is_float)
		return false;
	if (q->valtype == FLOAT4OID)
		return isnan(DatumGetFloat4(v));
	if (q->valtype == FLOAT8OID)
		return isnan(DatumGetFloat8(v));
	return false;
}

/*
 * False only when no row described by these statistics can satisfy the
 * qual.  nvalues is the number of rows covered; null_count counts NULLs.
 */
bool
pq_qual_may_match(PqQual *q, bool have_minmax, Datum min, Datum max,
				  bool have_nulls, int64 null_count, int64 nvalues)
{
	int			i;

	if (!q->ready)
		return true;
	switch (q->kind)
	{
		case PQQ_ISNULL:
			return !(have_nulls && null_count == 0);
		case PQQ_NOTNULL:
			return !(have_nulls && null_count >= nvalues);
		case PQQ_CMP:
			if (q->value_null)
				return false;	/* comparison with NULL is never true */
			if (have_nulls && null_count >= nvalues)
				return false;	/* only NULLs */
			if (!have_minmax || float_is_nan(q, q->value))
				return true;
			return cmp_may_match(q, min, max, q->value);
		case PQQ_IN:
			if (have_nulls && null_count >= nvalues)
				return false;
			if (!have_minmax)
				return true;
			for (i = 0; i < q->nvals; i++)
			{
				if (float_is_nan(q, q->vals[i]) ||
					cmp_may_match(q, min, max, q->vals[i]))
					return true;
			}
			return false;
	}
	return true;
}

/* Evaluate the comparison values of the quals (once per (re)scan) */
static void
prepare_quals(PqScan *scan)
{
	int			i;
	MemoryContext old;

	scan->quals_ready = true;
	for (i = 0; i < scan->nquals; i++)
	{
		PqQual	   *q = &scan->quals[i];
		Datum		v;
		bool		isnull;
		int16		typlen;
		bool		typbyval;

		q->ready = false;
		if (q->kind == PQQ_ISNULL || q->kind == PQQ_NOTNULL)
		{
			q->ready = true;
			continue;
		}
		if (q->valexpr == NULL || scan->econtext == NULL)
			continue;
		v = ExecEvalExprSwitchContext(q->valexpr, scan->econtext, &isnull);
		old = MemoryContextSwitchTo(scan->cxt);
		if (q->kind == PQQ_CMP)
		{
			q->value_null = isnull;
			if (!isnull)
			{
				get_typlenbyval(q->valtype, &typlen, &typbyval);
				q->value = datumCopy(v, typbyval, typlen);
			}
			q->ready = true;
		}
		else if (!isnull)
		{
			ArrayType  *arr = DatumGetArrayTypePCopy(v);
			char		align;
			bool	   *nulls;
			Datum	   *elems;
			int			n,
						j,
						k = 0;

			if (ARR_ELEMTYPE(arr) != q->valtype)
			{
				MemoryContextSwitchTo(old);
				continue;
			}
			get_typlenbyvalalign(q->valtype, &typlen, &typbyval, &align);
			deconstruct_array(arr, q->valtype, typlen, typbyval, align, &elems, &nulls, &n);
			q->vals = palloc(sizeof(Datum) * Max(n, 1));
			for (j = 0; j < n; j++)
				if (!nulls[j])
					q->vals[k++] = elems[j];
			q->nvals = k;
			q->ready = true;
		}
		MemoryContextSwitchTo(old);
		ResetExprContext(scan->econtext);
	}
}

/* ================================================================
 * Binding columns to a file
 * ================================================================ */

static int
part_index(PqLocation *loc, const char *name)
{
	int			i;

	for (i = 0; i < loc->npart; i++)
		if (pg_strcasecmp(loc->part_keys[i], name) == 0)
			return i;
	return -1;
}

static ExprState *
build_coercion(PqScan *scan, PqScanCol *c, Oid srctype, int32 srctypmod)
{
	MemoryContext old = MemoryContextSwitchTo(scan->cxt);
	CaseTestExpr *ct = makeNode(CaseTestExpr);
	Node	   *e;
	ExprState  *st;

	ct->typeId = srctype;
	ct->typeMod = srctypmod;
	ct->collation = get_typcollation(srctype);
	e = coerce_to_target_type(NULL, (Node *) ct, srctype, c->typid, c->typmod,
							  COERCION_EXPLICIT, COERCE_EXPLICIT_CAST, -1);
	if (e == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("Parquet column \"%s\" of type %s cannot be read as %s",
						c->name, format_type_with_typemod(srctype, srctypmod),
						format_type_with_typemod(c->typid, c->typmod))));
	e = (Node *) expression_planner((Expr *) e);
	st = ExecInitExpr((Expr *) e, NULL);
	MemoryContextSwitchTo(old);
	return st;
}

static void
bind_file(PqScan *scan, PqLocation *loc)
{
	int			i;
	PqFileMeta *fm = scan->fm;

	for (i = 0; i < scan->ncols; i++)
	{
		PqScanCol  *c = &scan->cols[i];
		int			p = part_index(loc, c->name);

		c->part = p;
		c->field = -1;
		if (p >= 0)
		{
			c->part_null = (loc->part_vals[p] == NULL);
			if (!c->part_null)
			{
				MemoryContext old = MemoryContextSwitchTo(scan->file_cxt);

				c->part_value = InputFunctionCall(&c->inproc, loc->part_vals[p],
												  c->typioparam, c->typmod);
				MemoryContextSwitchTo(old);
			}
			continue;
		}
		c->field = pq_find_field(fm, c->name);
		if (c->field < 0)
			ereport(ERROR,
					(errcode(ERRCODE_UNDEFINED_COLUMN),
					 errmsg("column \"%s\" does not exist in Parquet file \"%s\"",
							c->name, pq_redact(loc->name)),
					 errhint("All files of a table must have the same columns; "
							 "use the column_name option to map a column to another name.")));
		{
			PqField    *f = &fm->fields[c->field];

			if (f->typid != c->typid ||
				(c->typmod >= 0 && f->typmod != c->typmod))
			{
				if (c->coerce == NULL || c->src_typid != f->typid)
				{
					c->coerce = build_coercion(scan, c, f->typid, f->typmod);
					c->src_typid = f->typid;
				}
			}
			else
			{
				c->coerce = NULL;
				c->src_typid = f->typid;
			}
		}
	}
}

/* leaf usable for statistics of a qual's column in the current file, or -1 */
static int
qual_leaf(PqScan *scan, PqQual *q, PqScanCol **colp)
{
	int			i;

	for (i = 0; i < scan->ncols; i++)
	{
		PqScanCol  *c = &scan->cols[i];

		if (c->attno != q->attno)
			continue;
		*colp = c;
		if (c->part >= 0 || c->field < 0 || c->coerce != NULL)
			return -1;
		if (scan->fm->fields[c->field].kind != PQF_SCALAR)
			return -1;
		return scan->fm->fields[c->field].leaf;
	}
	*colp = NULL;
	return -1;
}

/* partition pruning: false if no row of this file can match */
static bool
file_may_match(PqScan *scan, PqLocation *loc)
{
	int			i;

	if (loc->npart == 0)
		return true;
	for (i = 0; i < scan->nquals; i++)
	{
		PqQual	   *q = &scan->quals[i];
		int			j;

		for (j = 0; j < scan->ncols; j++)
		{
			PqScanCol  *c = &scan->cols[j];
			int			p;
			Datum		v;

			if (c->attno != q->attno)
				continue;
			p = part_index(loc, c->name);
			if (p < 0)
				break;
			if (loc->part_vals[p] == NULL)
			{
				if (!pq_qual_may_match(q, false, 0, 0, true, 1, 1))
					return false;
				break;
			}
			v = InputFunctionCall(&c->inproc, loc->part_vals[p], c->typioparam, c->typmod);
			if (!pq_qual_may_match(q, true, v, v, true, 0, 1))
				return false;
			break;
		}
	}
	return true;
}

/* ================================================================
 * Files and units
 * ================================================================ */

static void
close_file(PqScan *scan)
{
	if (scan->fm)
		pq_meta_release(scan->fm);
	scan->fm = NULL;
	if (scan->src)
		pq_source_close(scan->src);
	scan->src = NULL;
	scan->pageidx_buf = NULL;
	MemoryContextReset(scan->file_cxt);
}

static void
open_file(PqScan *scan, int li)
{
	PqLocation *loc = (PqLocation *) list_nth(scan->locs, li);
	MemoryContext old;

	close_file(scan);
	old = MemoryContextSwitchTo(scan->file_cxt);
	scan->cur_loc = li;
	scan->src = pq_source_open(loc, scan->ro, &scan->cnt);
	scan->fm = pq_meta_get(scan->src, &scan->cnt);
	bind_file(scan, loc);
	MemoryContextSwitchTo(old);
	scan->cnt.files++;
}

/* advance to the next (file, row group); false when done */
static bool
next_unit(PqScan *scan)
{
	if (scan->pstate)
	{
		uint64		u = pg_atomic_fetch_add_u64(&scan->pstate->next_unit, 1);
		int			lo = 0,
					hi = scan->pstate->nlocs - 1;

		if (u >= (uint64) scan->pstate->nunits)
			return false;
		/* last location whose first unit is <= u */
		while (lo < hi)
		{
			int			mid = (lo + hi + 1) / 2;

			if ((uint64) scan->unit_start[mid] <= u)
				lo = mid;
			else
				hi = mid - 1;
		}
		if (scan->fm == NULL || scan->cur_loc != lo)
			open_file(scan, lo);
		scan->cur_rg = (int) (u - scan->unit_start[lo]);
		if (scan->cur_rg >= scan->fm->nrgs)
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("Parquet file \"%s\" changed during a parallel scan",
							pq_redact(((PqLocation *) list_nth(scan->locs, lo))->name))));
		return true;
	}

	for (;;)
	{
		if (scan->fm != NULL && scan->cur_rg + 1 < scan->fm->nrgs)
		{
			scan->cur_rg++;
			return true;
		}
		if (scan->cur_loc + 1 >= scan->nlocs)
		{
			close_file(scan);
			return false;
		}
		if (!file_may_match(scan, (PqLocation *) list_nth(scan->locs, scan->cur_loc + 1)))
		{
			scan->cur_loc++;
			scan->cnt.files_pruned++;
			close_file(scan);
			continue;
		}
		open_file(scan, scan->cur_loc + 1);
		scan->cur_rg = -1;
	}
}

/* ================================================================
 * Row group setup
 * ================================================================ */

typedef struct PqRange
{
	int64		off;
	int64		len;
	uint8	   *ptr;
} PqRange;

static int
cmp_range(const void *a, const void *b)
{
	const PqRange *x = (const PqRange *) a,
			   *y = (const PqRange *) b;

	return (x->off > y->off) - (x->off < y->off);
}

/* intersect selection ranges a (n pairs) with b (m pairs) */
static int
intersect_ranges(int64 *a, int n, int64 *b, int m, int64 *out)
{
	int			i = 0,
				j = 0,
				k = 0;

	while (i < n && j < m)
	{
		int64		s = Max(a[2 * i], b[2 * j]);
		int64		e = Min(a[2 * i + 1], b[2 * j + 1]);

		if (s < e)
		{
			out[2 * k] = s;
			out[2 * k + 1] = e;
			k++;
		}
		if (a[2 * i + 1] < b[2 * j + 1])
			i++;
		else
			j++;
	}
	return k;
}

static uint8 *pageidx_buf_of(PqScan *scan);

/* page index of one leaf in the current row group, or NULL */
static PqPageIndex *
load_page_index(PqScan *scan, PqChunkMeta *cm, int leaf, bool want_ci)
{
	PqFileMeta *fm = scan->fm;
	uint8	   *buf;
	const uint8 *ci = NULL;

	if (cm->offset_index_offset < 0)
		return NULL;
	if (want_ci && cm->column_index_offset < 0)
		return NULL;
	buf = pageidx_buf_of(scan);
	if (buf == NULL)
		return NULL;
	if (want_ci)
		ci = buf + (cm->column_index_offset - fm->pageidx_start);
	return pq_parse_page_index(fm, leaf,
							   buf + (cm->offset_index_offset - fm->pageidx_start),
							   cm->offset_index_length,
							   ci, want_ci ? cm->column_index_length : 0);
}

/* all page indexes of the file, read with one request (kept per file) */
static uint8 *
pageidx_buf_of(PqScan *scan)
{
	PqFileMeta *fm = scan->fm;
	int64		len;
	MemoryContext old;

	if (fm->pageidx_start < 0)
		return NULL;
	if (scan->pageidx_buf)
		return scan->pageidx_buf;
	len = fm->pageidx_end - fm->pageidx_start;
	if (len <= 0 || len > 256 * 1024 * 1024)
		return NULL;
	old = MemoryContextSwitchTo(scan->file_cxt);
	scan->pageidx_buf = palloc(len);
	MemoryContextSwitchTo(old);
	pq_source_read(scan->src, fm->pageidx_start, len, scan->pageidx_buf, &scan->cnt);
	return scan->pageidx_buf;
}

/* row ranges of a row group's pages that may satisfy a qual */
static int
qual_page_ranges(PqScan *scan, PqQual *q, PqLeaf *leaf, PqPageIndex *pi,
				 int64 rg_rows, int64 *out)
{
	int			i,
				k = 0;

	for (i = 0; i < pi->npages; i++)
	{
		int64		s = pi->first_row[i];
		int64		e = (i + 1 < pi->npages) ? pi->first_row[i + 1] : rg_rows;
		Datum		mn = 0,
					mx = 0;
		bool		have_minmax = false;
		bool		have_nulls;
		int64		nulls;

		if (e > rg_rows)
			e = rg_rows;
		if (s >= e)
			continue;
		if (!pi->null_page[i] && leaf->order_known)
			have_minmax = pq_decode_stat(&leaf->ti, pi->min[i], pi->min_len[i], &mn) &&
				pq_decode_stat(&leaf->ti, pi->max[i], pi->max_len[i], &mx);
		if (pi->have_null_counts)
		{
			have_nulls = true;
			nulls = pi->null_count[i];
		}
		else
		{
			have_nulls = pi->null_page[i];
			nulls = pi->null_page[i] ? (e - s) : 0;
		}
		if (pi->null_page[i])
		{
			have_nulls = true;
			nulls = e - s;
		}
		if (!pq_qual_may_match(q, have_minmax, mn, mx, have_nulls, nulls, e - s))
			continue;
		if (k > 0 && out[2 * k - 1] == s)
			out[2 * k - 1] = e;
		else
		{
			out[2 * k] = s;
			out[2 * k + 1] = e;
			k++;
		}
	}
	return k;
}

/* row group statistics check: false to skip */
static bool
rg_may_match(PqScan *scan, PqRowGroupMeta *rg)
{
	int			i;

	for (i = 0; i < scan->nquals; i++)
	{
		PqQual	   *q = &scan->quals[i];
		PqScanCol  *c;
		int			leaf = qual_leaf(scan, q, &c);
		PqChunkMeta *cm;
		PqLeaf	   *lf;
		PqStatsRaw *st;
		Datum		mn = 0,
					mx = 0;
		bool		have_minmax = false;

		if (leaf < 0)
			continue;
		cm = &rg->chunks[leaf];
		lf = &scan->fm->leaves[leaf];
		st = &cm->stats;
		if (st->has_min && st->has_max && lf->order_known &&
			(st->legacy ? lf->ti.legacy_stats_usable : lf->ti.stats_usable))
			have_minmax = pq_decode_stat(&lf->ti, st->min, st->min_len, &mn) &&
				pq_decode_stat(&lf->ti, st->max, st->max_len, &mx);
		if (!pq_qual_may_match(q, have_minmax, mn, mx, st->has_null_count,
							   st->null_count, rg->num_rows))
			return false;
	}
	return true;
}

static bool
setup_row_group(PqScan *scan)
{
	PqFileMeta *fm = scan->fm;
	PqRowGroupMeta *rg = &fm->rgs[scan->cur_rg];
	MemoryContext old;
	int			i;
	int			nr;
	PqPageIndex **pis;
	PqRange    *ranges;
	int			nranges = 0;
	bool		remote = (scan->src->loc->kind != PQS_LOCAL);

	MemoryContextReset(scan->rg_cxt);
	scan->cnt.row_groups++;
	if (rg->num_rows <= 0)
		return false;

	old = MemoryContextSwitchTo(scan->rg_cxt);

	if (!rg_may_match(scan, rg))
	{
		scan->cnt.rg_skipped_stats++;
		MemoryContextSwitchTo(old);
		return false;
	}
	if (scan->sample_prob < 1.0 &&
		pg_prng_double(&pg_global_prng_state) > scan->sample_prob)
	{
		MemoryContextSwitchTo(old);
		return false;
	}

	/* row selection: the whole row group, narrowed by the page index */
	scan->nreaders = 0;
	scan->sel = palloc(sizeof(int64) * 2);
	scan->sel[0] = 0;
	scan->sel[1] = rg->num_rows;
	scan->nsel = 1;
	if (pq_enable_page_index && fm->pageidx_start >= 0)
	{
		for (i = 0; i < scan->nquals; i++)
		{
			PqQual	   *q = &scan->quals[i];
			PqScanCol  *c;
			int			leaf = qual_leaf(scan, q, &c);
			PqPageIndex *pi;
			int64	   *pr,
					   *isect;
			int			n;

			if (leaf < 0 || !q->ready)
				continue;
			pi = load_page_index(scan, &rg->chunks[leaf], leaf, true);
			if (pi == NULL || !pi->have_ci)
				continue;
			pr = palloc(sizeof(int64) * 2 * pi->npages);
			n = qual_page_ranges(scan, q, &fm->leaves[leaf], pi, rg->num_rows, pr);
			isect = palloc(sizeof(int64) * 2 * (scan->nsel + n));
			scan->nsel = intersect_ranges(scan->sel, scan->nsel, pr, n, isect);
			scan->sel = isect;
			if (scan->nsel == 0)
				break;
		}
		if (scan->nsel == 0)
		{
			scan->cnt.rg_skipped_pages++;
			MemoryContextSwitchTo(old);
			return false;
		}
	}

	/* readers for the leaves of the referenced columns */
	nr = 0;
	for (i = 0; i < scan->ncols; i++)
		if (scan->cols[i].field >= 0)
			nr += fm->fields[scan->cols[i].field].nleaves;
	scan->nreaders = nr;
	scan->readers = palloc0(sizeof(PqLeafReader) * Max(nr, 1));
	scan->rowbufs = palloc0(sizeof(PqRowBuf) * Max(nr, 1));
	pis = palloc0(sizeof(PqPageIndex *) * Max(nr, 1));
	ranges = palloc(sizeof(PqRange) * Max(nr, 1) * 2);
	{
		bool		partial = !(scan->nsel == 1 && scan->sel[0] == 0 &&
								scan->sel[1] == rg->num_rows);
		int			r = 0;
		int			cap = Max(nr, 1) * 2;

		for (i = 0; i < scan->ncols; i++)
		{
			PqScanCol  *c = &scan->cols[i];
			PqField    *f;
			int			l;

			scan->col_reader[i] = -1;
			if (c->field < 0)
				continue;
			f = &fm->fields[c->field];
			scan->col_reader[i] = r;
			for (l = f->first_leaf; l < f->first_leaf + f->nleaves; l++, r++)
			{
				PqChunkMeta *cm = &rg->chunks[l];
				PqPageIndex *pi = NULL;

				if (partial)
					pi = load_page_index(scan, cm, l, false);
				pis[r] = pi;
				if (pi == NULL)
				{
					if (nranges >= cap)
					{
						cap *= 2;
						ranges = repalloc(ranges, sizeof(PqRange) * cap);
					}
					ranges[nranges].off = cm->start;
					ranges[nranges].len = cm->total_compressed;
					nranges++;
				}
				else
				{
					int			p,
								s = 0;

					if (pi->offset[0] > cm->start)
					{
						if (nranges >= cap)
						{
							cap *= 2;
							ranges = repalloc(ranges, sizeof(PqRange) * cap);
						}
						ranges[nranges].off = cm->start;
						ranges[nranges].len = pi->offset[0] - cm->start;
						nranges++;
					}
					for (p = 0; p < pi->npages; p++)
					{
						int64		ps = pi->first_row[p];
						int64		pe = (p + 1 < pi->npages) ? pi->first_row[p + 1] : rg->num_rows;

						while (s < scan->nsel && scan->sel[2 * s + 1] <= ps)
							s++;
						if (s >= scan->nsel || scan->sel[2 * s] >= pe)
							continue;	/* page not needed */
						if (nranges >= cap)
						{
							cap *= 2;
							ranges = repalloc(ranges, sizeof(PqRange) * cap);
						}
						ranges[nranges].off = pi->offset[p];
						ranges[nranges].len = pi->size[p];
						nranges++;
					}
				}
			}
		}
	}

	/* fetch, coalescing ranges that are close together */
	if (nranges > 0)
	{
		PqRange    *sorted = palloc(sizeof(PqRange) * nranges);
		int64		gap = remote ? PQ_REMOTE_MERGE_GAP : PQ_LOCAL_MERGE_GAP;
		int			a = 0;

		memcpy(sorted, ranges, sizeof(PqRange) * nranges);
		qsort(sorted, nranges, sizeof(PqRange), cmp_range);
		while (a < nranges)
		{
			int			b = a;
			int64		s = sorted[a].off;
			int64		e = sorted[a].off + sorted[a].len;
			uint8	   *buf;
			int			k;

			while (b + 1 < nranges && sorted[b + 1].off <= e + gap)
			{
				b++;
				e = Max(e, sorted[b].off + sorted[b].len);
			}
			if (e - s > (int64) MaxAllocHugeSize)
				pq_corrupt("column chunk too large");
			buf = palloc_extended(e - s + 1, MCXT_ALLOC_HUGE);
			pq_source_read(scan->src, s, e - s, buf, &scan->cnt);
			/* point every original range into the buffer */
			for (k = 0; k < nranges; k++)
				if (ranges[k].off >= s && ranges[k].off + ranges[k].len <= e)
					ranges[k].ptr = buf + (ranges[k].off - s);
			a = b + 1;
			CHECK_FOR_INTERRUPTS();
		}
	}

	/* segments per reader, in the order the ranges were added */
	{
		int			r = 0,
					k = 0;

		for (i = 0; i < scan->ncols; i++)
		{
			PqScanCol  *c = &scan->cols[i];
			PqField    *f;
			int			l;

			if (c->field < 0)
				continue;
			f = &fm->fields[c->field];
			for (l = f->first_leaf; l < f->first_leaf + f->nleaves; l++, r++)
			{
				PqChunkMeta *cm = &rg->chunks[l];
				PqPageIndex *pi = pis[r];
				PqSegment  *segs;
				int			ns = 0;

				if (pi == NULL)
				{
					segs = palloc(sizeof(PqSegment));
					segs[0].p = ranges[k].ptr;
					segs[0].len = ranges[k].len;
					segs[0].first_row = 0;
					ns = 1;
					k++;
					pq_reader_init(&scan->readers[r], fm, l, cm, rg->num_rows, segs, ns, false);
				}
				else
				{
					int			p,
								s = 0;

					segs = palloc(sizeof(PqSegment) * (pi->npages + 1));
					if (pi->offset[0] > cm->start)
					{
						segs[ns].p = ranges[k].ptr;
						segs[ns].len = ranges[k].len;
						segs[ns].first_row = -1;
						ns++;
						k++;
					}
					for (p = 0; p < pi->npages; p++)
					{
						int64		ps = pi->first_row[p];
						int64		pe = (p + 1 < pi->npages) ? pi->first_row[p + 1] : rg->num_rows;

						while (s < scan->nsel && scan->sel[2 * s + 1] <= ps)
							s++;
						if (s >= scan->nsel || scan->sel[2 * s] >= pe)
						{
							scan->readers[r].pages_skipped++;
							continue;
						}
						segs[ns].p = ranges[k].ptr;
						segs[ns].len = ranges[k].len;
						segs[ns].first_row = ps;
						ns++;
						k++;
					}
					{
						int64		unread = scan->readers[r].pages_skipped;

						pq_reader_init(&scan->readers[r], fm, l, cm, rg->num_rows, segs, ns, true);
						scan->readers[r].pages_skipped = unread;
					}
				}
			}
		}
	}

	MemoryContextSwitchTo(old);
	scan->rg_rows = rg->num_rows;
	scan->sel_i = 0;
	scan->row = scan->sel[0];
	scan->range_end = scan->sel[1];
	for (i = 0; i < scan->nreaders; i++)
		if (scan->row > 0)
			pq_reader_skip_to(&scan->readers[i], scan->row);
	return true;
}

/* ================================================================
 * Public API
 * ================================================================ */

PqScan *
pq_scan_begin(TupleDesc tupdesc, List *attnos, List *colnames, List *locs,
			  PqRemoteOpts *ro, PqQual *quals, int nquals, ExprContext *econtext)
{
	PqScan	   *scan;
	MemoryContext cxt;
	MemoryContext old;
	ListCell   *lc,
			   *lc2;
	int			i = 0;

	cxt = AllocSetContextCreate(CurrentMemoryContext, "parquet scan",
								ALLOCSET_DEFAULT_SIZES);
	old = MemoryContextSwitchTo(cxt);
	scan = palloc0(sizeof(PqScan));
	scan->cxt = cxt;
	scan->file_cxt = AllocSetContextCreate(cxt, "parquet file", ALLOCSET_DEFAULT_SIZES);
	scan->rg_cxt = AllocSetContextCreate(cxt, "parquet row group", ALLOCSET_DEFAULT_SIZES);
	scan->row_cxt = AllocSetContextCreate(cxt, "parquet row", ALLOCSET_DEFAULT_SIZES);
	scan->tupdesc = tupdesc;
	scan->locs = locs;
	scan->nlocs = list_length(locs);
	scan->ro = ro;
	scan->quals = quals;
	scan->nquals = nquals;
	scan->econtext = econtext;
	scan->ncols = list_length(attnos);
	scan->cols = palloc0(sizeof(PqScanCol) * Max(scan->ncols, 1));
	scan->col_reader = palloc0(sizeof(int) * Max(scan->ncols, 1));
	forboth(lc, attnos, lc2, colnames)
	{
		PqScanCol  *c = &scan->cols[i++];
		Form_pg_attribute att;
		Oid			infn;

		c->attno = (AttrNumber) lfirst_int(lc);
		att = TupleDescAttr(tupdesc, c->attno - 1);
		c->name = pstrdup((char *) lfirst(lc2));
		c->typid = att->atttypid;
		c->typmod = att->atttypmod;
		c->field = -1;
		c->part = -1;
		getTypeInputInfo(c->typid, &infn, &c->typioparam);
		fmgr_info(infn, &c->inproc);
	}
	{
		ExprContext *ec = CreateStandaloneExprContext();

		scan->coerce_econtext = ec;
	}
	scan->cur_loc = -1;
	scan->cur_rg = -1;
	scan->sample_prob = 1.0;
	MemoryContextSwitchTo(old);
	return scan;
}

/*
 * Planning / ANALYZE: row counts and sizes from the metadata of all files,
 * applying partition pruning and row group statistics with the quals whose
 * values are known (scan->quals must be ready).
 */
void
pq_scan_estimate(PqScan *scan, PqScanEstimate *est)
{
	int			li;

	memset(est, 0, sizeof(*est));
	for (li = 0; li < scan->nlocs; li++)
	{
		PqLocation *loc = (PqLocation *) list_nth(scan->locs, li);
		bool		pruned = !file_may_match(scan, loc);
		int			r;

		open_file(scan, li);
		if (pruned)
			est->files_pruned++;
		for (r = 0; r < scan->fm->nrgs; r++)
		{
			PqRowGroupMeta *rg = &scan->fm->rgs[r];
			int			l,
						i;

			est->total_rows += rg->num_rows;
			for (l = 0; l < scan->fm->nleaves; l++)
				est->file_bytes += rg->chunks[l].total_compressed;
			if (pruned)
				continue;
			est->row_groups++;
			if (!rg_may_match(scan, rg))
			{
				est->rg_skipped++;
				continue;
			}
			est->scan_rows += rg->num_rows;
			for (i = 0; i < scan->ncols; i++)
			{
				PqScanCol  *c = &scan->cols[i];
				PqField    *f;

				if (c->field < 0)
					continue;
				f = &scan->fm->fields[c->field];
				for (l = f->first_leaf; l < f->first_leaf + f->nleaves; l++)
					est->bytes += rg->chunks[l].total_compressed;
			}
		}
		close_file(scan);
		CHECK_FOR_INTERRUPTS();
	}
	scan->cnt.files = 0;
}

/* read the columns with filter_col == filter of the current row */
static void
read_columns(PqScan *scan, Datum *values, bool *nulls, bool filter)
{
	int			i;

	for (i = 0; i < scan->ncols; i++)
	{
		PqScanCol  *c = &scan->cols[i];
		Datum		v = (Datum) 0;
		bool		isnull = true;

		if (c->filter_col != filter)
			continue;
		if (c->part >= 0)
		{
			v = c->part_value;
			isnull = c->part_null;
		}
		else if (c->field >= 0)
		{
			PqField    *f = &scan->fm->fields[c->field];
			int			r = scan->col_reader[i];
			int			k;

			for (k = 0; k < f->nleaves; k++)
				if (scan->readers[r + k].next_row < scan->row)
					pq_reader_skip_to(&scan->readers[r + k], scan->row);
			switch (f->kind)
			{
				case PQF_SCALAR:
					pq_reader_scalar(&scan->readers[r], &v, &isnull);
					break;
				case PQF_ARRAY:
					pq_reader_row(&scan->readers[r], &scan->rowbufs[r]);
					v = pq_build_array(scan->fm, f, &scan->rowbufs[r], &isnull);
					break;
				case PQF_JSON:
					for (k = 0; k < f->nleaves; k++)
						pq_reader_row(&scan->readers[r + k], &scan->rowbufs[r + k]);
					v = pq_build_json(scan->fm, f, &scan->rowbufs[r], &isnull);
					break;
			}
			if (c->coerce)
			{
				ExprContext *ec = scan->coerce_econtext;

				ec->caseValue_datum = v;
				ec->caseValue_isNull = isnull;
				v = ExecEvalExpr(c->coerce, ec, &isnull);
			}
		}
		values[c->attno - 1] = v;
		nulls[c->attno - 1] = isnull;
	}
}

static void
end_row_group(PqScan *scan)
{
	int			r;

	if (scan->rg_active)
		for (r = 0; r < scan->nreaders; r++)
			scan->cnt.pages_skipped += scan->readers[r].pages_skipped;
	scan->rg_active = false;
	scan->nreaders = 0;
	MemoryContextReset(scan->rg_cxt);
}

bool
pq_scan_next(PqScan *scan, Datum *values, bool *nulls)
{
	int			i;

	if (!scan->quals_ready)
		prepare_quals(scan);

again:
	for (;;)
	{
		if (scan->rg_active)
		{
			if (scan->row < scan->range_end)
				break;
			if (++scan->sel_i < scan->nsel)
			{
				int			r;

				scan->row = scan->sel[2 * scan->sel_i];
				scan->range_end = scan->sel[2 * scan->sel_i + 1];
				for (r = 0; r < scan->nreaders; r++)
					pq_reader_skip_to(&scan->readers[r], scan->row);
				continue;
			}
			end_row_group(scan);
		}
		if (!next_unit(scan))
		{
			if (scan->pstate)
				pq_parallel_publish(scan);
			return false;
		}
		CHECK_FOR_INTERRUPTS();
		scan->rg_active = setup_row_group(scan);
	}

	/* produce one row */
	MemoryContextReset(scan->row_cxt);
	{
		MemoryContext old = MemoryContextSwitchTo(scan->row_cxt);

		/* columns that are not read stay NULL (set once per output array) */
		if (values != scan->init_values)
		{
			for (i = 0; i < scan->tupdesc->natts; i++)
			{
				values[i] = (Datum) 0;
				nulls[i] = true;
			}
			scan->init_values = values;
		}
		if (scan->filter)
		{
			/*
			 * Late materialization: read the columns of the filter, test it,
			 * and decode the other columns only for rows that pass (their
			 * readers catch up with pq_reader_skip_to, which skips whole
			 * pages without decoding them).
			 */
			read_columns(scan, values, nulls, true);
			if (!scan->filter(scan->filter_arg, values, nulls))
			{
				MemoryContextSwitchTo(old);
				scan->row++;
				goto again;
			}
			read_columns(scan, values, nulls, false);
		}
		else
		{
			read_columns(scan, values, nulls, true);
			read_columns(scan, values, nulls, false);
		}
		MemoryContextSwitchTo(old);
	}
	scan->row++;
	scan->cnt.rows++;
	return true;
}

void
pq_scan_rescan(PqScan *scan)
{
	end_row_group(scan);
	close_file(scan);
	scan->cur_loc = -1;
	scan->cur_rg = -1;
	scan->quals_ready = false;
}

void
pq_scan_end(PqScan *scan)
{
	end_row_group(scan);
	close_file(scan);
	if (scan->pstate)
		pq_parallel_publish(scan);
	if (scan->coerce_econtext)
		FreeExprContext(scan->coerce_econtext, true);
	MemoryContextDelete(scan->cxt);
}

/* ================================================================
 * Parallel scans: units are (file, row group) pairs claimed in order
 * ================================================================ */

static void
ser_str(StringInfo s, const char *v)
{
	int32		len = v ? (int32) strlen(v) : -1;

	appendBinaryStringInfo(s, (char *) &len, sizeof(len));
	if (v)
		appendBinaryStringInfo(s, v, len);
}

static char *
de_str(const char **p)
{
	int32		len;
	char	   *v;

	memcpy(&len, *p, sizeof(len));
	*p += sizeof(len);
	if (len < 0)
		return NULL;
	v = pnstrdup(*p, len);
	*p += len;
	return v;
}

static StringInfo
serialize_locs(List *locs)
{
	StringInfo	s = makeStringInfo();
	ListCell   *lc;

	foreach(lc, locs)
	{
		PqLocation *l = (PqLocation *) lfirst(lc);
		int32		hdr[2] = {(int32) l->kind, (int32) l->npart};
		int			i;

		appendBinaryStringInfo(s, (char *) hdr, sizeof(hdr));
		ser_str(s, l->name);
		ser_str(s, l->bucket);
		ser_str(s, l->key);
		for (i = 0; i < l->npart; i++)
		{
			ser_str(s, l->part_keys[i]);
			ser_str(s, l->part_vals[i]);
		}
	}
	return s;
}

Size
pq_parallel_size(PqScan *scan)
{
	StringInfo	s = serialize_locs(scan->locs);

	return MAXALIGN(offsetof(PqParallelState, data)) +
		sizeof(int64) * (scan->nlocs + 1) + s->len + 16;
}

/*
 * Leader: count the row groups of every (unpruned) file and lay out the
 * shared state.  Files pruned by partition get no units.
 */
void
pq_parallel_init(PqScan *scan, PqParallelState *ps)
{
	int64	   *starts = (int64 *) ps->data;
	StringInfo	s;
	int			i = 0;
	int64		total = 0;
	ListCell   *lc;

	if (!scan->quals_ready)
		prepare_quals(scan);
	foreach(lc, scan->locs)
	{
		PqLocation *l = (PqLocation *) lfirst(lc);

		starts[i] = total;
		if (file_may_match(scan, l))
		{
			PqSource   *src = pq_source_open(l, scan->ro, &scan->cnt);
			PqFileMeta *fm = pq_meta_get(src, &scan->cnt);

			total += fm->nrgs;
			pq_meta_release(fm);
			pq_source_close(src);
		}
		else
			scan->cnt.files_pruned++;
		i++;
	}
	starts[i] = total;
	s = serialize_locs(scan->locs);
	memcpy((char *) (starts + scan->nlocs + 1), s->data, s->len);
	ps->nlocs = scan->nlocs;
	ps->nunits = total;
	pg_atomic_init_u64(&ps->next_unit, 0);
	pg_atomic_init_u64(&ps->c_files, 0);
	pg_atomic_init_u64(&ps->c_row_groups, 0);
	pg_atomic_init_u64(&ps->c_rg_stats, 0);
	pg_atomic_init_u64(&ps->c_rg_pages, 0);
	pg_atomic_init_u64(&ps->c_pages, 0);
	pg_atomic_init_u64(&ps->c_rows, 0);
	pg_atomic_init_u64(&ps->c_bytes, 0);
	pg_atomic_init_u64(&ps->c_requests, 0);
	pq_parallel_attach(scan, ps);
}

void
pq_parallel_reset(PqParallelState *ps)
{
	pg_atomic_write_u64(&ps->next_unit, 0);
}

/* add this backend's counters to the shared ones (once) */
void
pq_parallel_publish(PqScan *scan)
{
	PqParallelState *ps = scan->pstate;

	if (ps == NULL || scan->published)
		return;
	scan->published = true;
	if (!IsParallelWorker())
		return;					/* the leader keeps its own */
	pg_atomic_fetch_add_u64(&ps->c_files, scan->cnt.files);
	pg_atomic_fetch_add_u64(&ps->c_row_groups, scan->cnt.row_groups);
	pg_atomic_fetch_add_u64(&ps->c_rg_stats, scan->cnt.rg_skipped_stats);
	pg_atomic_fetch_add_u64(&ps->c_rg_pages, scan->cnt.rg_skipped_pages);
	pg_atomic_fetch_add_u64(&ps->c_pages, scan->cnt.pages_skipped);
	pg_atomic_fetch_add_u64(&ps->c_rows, scan->cnt.rows);
	pg_atomic_fetch_add_u64(&ps->c_bytes, scan->cnt.bytes_read);
	pg_atomic_fetch_add_u64(&ps->c_requests, scan->cnt.requests);
}

/* leader: add the workers' counters */
void
pq_parallel_collect(PqParallelState *ps, PqScanCounters *cnt)
{
	cnt->files += pg_atomic_read_u64(&ps->c_files);
	cnt->row_groups += pg_atomic_read_u64(&ps->c_row_groups);
	cnt->rg_skipped_stats += pg_atomic_read_u64(&ps->c_rg_stats);
	cnt->rg_skipped_pages += pg_atomic_read_u64(&ps->c_rg_pages);
	cnt->pages_skipped += pg_atomic_read_u64(&ps->c_pages);
	cnt->rows += pg_atomic_read_u64(&ps->c_rows);
	cnt->bytes_read += pg_atomic_read_u64(&ps->c_bytes);
	cnt->requests += pg_atomic_read_u64(&ps->c_requests);
}

List *
pq_parallel_locations(PqParallelState *ps)
{
	const char *p = (const char *) ((int64 *) ps->data + ps->nlocs + 1);
	List	   *locs = NIL;
	int			i;

	for (i = 0; i < ps->nlocs; i++)
	{
		PqLocation *l = palloc0(sizeof(PqLocation));
		int32		hdr[2];
		int			j;

		memcpy(hdr, p, sizeof(hdr));
		p += sizeof(hdr);
		l->kind = (PqSourceKind) hdr[0];
		l->npart = hdr[1];
		l->name = de_str(&p);
		l->bucket = de_str(&p);
		l->key = de_str(&p);
		l->part_keys = palloc(sizeof(char *) * Max(l->npart, 1));
		l->part_vals = palloc(sizeof(char *) * Max(l->npart, 1));
		for (j = 0; j < l->npart; j++)
		{
			l->part_keys[j] = de_str(&p);
			l->part_vals[j] = de_str(&p);
		}
		locs = lappend(locs, l);
	}
	return locs;
}

void
pq_parallel_attach(PqScan *scan, PqParallelState *ps)
{
	scan->pstate = ps;
	scan->unit_start = (int64 *) ps->data;
}
