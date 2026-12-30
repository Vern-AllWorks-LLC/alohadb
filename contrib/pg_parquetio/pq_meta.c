/*-------------------------------------------------------------------------
 *
 * pq_meta.c
 *	  Parquet file metadata for the typed reader: FileMetaData footer
 *	  (schema, row groups, column chunks, statistics, column orders, page
 *	  index locations), the mapping of Parquet types to PostgreSQL types,
 *	  and the page index (ColumnIndex / OffsetIndex) structures.
 *
 *	  Works from the Apache Parquet format specification (parquet.thrift,
 *	  Apache License 2.0); the Thrift compact protocol decoder is in
 *	  pq_common.c.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_meta.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_type.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"

#include "pq_internal.h"

void
pq_corrupt(const char *what)
{
	ereport(ERROR,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("corrupt Parquet file: %s", what)));
}

/* ================================================================
 * Schema elements
 * ================================================================ */

static void
parse_time_unit(ThriftReader *r, PqElem *e)
{
	int			last = 0,
				fid,
				ft;

	while (tr_field(r, &last, &fid, &ft))
	{
		if (ft == TC_STRUCT && fid >= 1 && fid <= 3)
			e->unit = fid;
		tr_skip(r, ft, 0);
	}
}

static void
parse_logical_type(ThriftReader *r, PqElem *e)
{
	int			last = 0,
				fid,
				ft;

	while (tr_field(r, &last, &fid, &ft))
	{
		int			l2 = 0,
					f2,
					t2;

		if (ft != TC_STRUCT)
		{
			tr_skip(r, ft, 0);
			continue;
		}
		e->logical = fid;
		while (tr_field(r, &l2, &f2, &t2))
		{
			switch (fid)
			{
				case PQ_LT_DECIMAL:
					if (f2 == 1)
						e->lt_scale = (int) tr_zigzag(r);
					else if (f2 == 2)
						e->lt_precision = (int) tr_zigzag(r);
					else
						tr_skip(r, t2, 0);
					break;
				case PQ_LT_TIME:
				case PQ_LT_TIMESTAMP:
					if (f2 == 1)
						e->utc = tr_bool(r, t2);
					else if (f2 == 2 && t2 == TC_STRUCT)
						parse_time_unit(r, e);
					else
						tr_skip(r, t2, 0);
					break;
				case PQ_LT_INTEGER:
					if (f2 == 1 && t2 == TC_BYTE)
					{
						if (r->pos >= r->len)
							pq_corrupt("truncated integer type");
						e->int_bits = (int8) r->data[r->pos++];
					}
					else if (f2 == 2)
						e->int_signed = tr_bool(r, t2);
					else
						tr_skip(r, t2, 0);
					break;
				default:
					tr_skip(r, t2, 0);
					break;
			}
		}
	}
}

static void
parse_schema_element(ThriftReader *r, PqElem *e)
{
	int			last = 0,
				fid,
				ft;

	memset(e, 0, sizeof(*e));
	e->ptype = -1;
	e->converted = -1;
	e->int_signed = true;
	e->first_child = -1;
	e->leaf = -1;

	while (tr_field(r, &last, &fid, &ft))
	{
		switch (fid)
		{
			case 1:
				e->ptype = (int) tr_zigzag(r);
				break;
			case 2:
				e->type_length = (int) tr_zigzag(r);
				break;
			case 3:
				e->repetition = (int) tr_zigzag(r);
				break;
			case 4:
				e->name = tr_binary(r, NULL);
				break;
			case 5:
				e->num_children = (int) tr_zigzag(r);
				break;
			case 6:
				e->converted = (int) tr_zigzag(r);
				break;
			case 7:
				e->scale = (int) tr_zigzag(r);
				break;
			case 8:
				e->precision = (int) tr_zigzag(r);
				break;
			case 10:
				if (ft == TC_STRUCT)
					parse_logical_type(r, e);
				else
					tr_skip(r, ft, 0);
				break;
			default:
				tr_skip(r, ft, 0);
				break;
		}
	}
	if (e->name == NULL)
		e->name = pstrdup("");
	if (e->repetition < 0 || e->repetition > PQ_REP_REPEATED)
		pq_corrupt("bad repetition type");
	if (e->num_children < 0)
		pq_corrupt("negative child count");
}

/* ================================================================
 * Type mapping
 * ================================================================ */

static int32
numeric_typmod(int precision, int scale)
{
	if (precision < 1 || precision > 1000 || scale < 0 || scale > precision)
		return -1;
	return ((precision << 16) | scale) + VARHDRSZ;
}

static void
derive_type(PqElem *e, PqTypeInfo *ti)
{
	bool		is_decimal = (e->logical == PQ_LT_DECIMAL || e->converted == PQ_CT_DECIMAL);
	int			lt = e->logical;
	int			ct = e->converted;

	memset(ti, 0, sizeof(*ti));
	ti->ptype = e->ptype;
	ti->type_length = e->type_length;
	ti->typmod = -1;
	ti->unit = PQ_UNIT_MICROS;
	ti->stats_usable = true;
	ti->legacy_stats_usable = false;

	if (is_decimal)
	{
		ti->scale = (lt == PQ_LT_DECIMAL) ? e->lt_scale : e->scale;
		ti->precision = (lt == PQ_LT_DECIMAL) ? e->lt_precision : e->precision;
		if (ti->scale < 0 || ti->scale > 1000)
			pq_corrupt("bad DECIMAL scale");
	}

	switch (e->ptype)
	{
		case PQ_TYPE_BOOLEAN:
			ti->conv = PQC_BOOL;
			ti->typid = BOOLOID;
			ti->legacy_stats_usable = true;
			break;
		case PQ_TYPE_INT32:
			ti->legacy_stats_usable = true;
			if (is_decimal)
			{
				ti->conv = PQC_DEC32;
				ti->typid = NUMERICOID;
				ti->typmod = numeric_typmod(ti->precision, ti->scale);
			}
			else if (lt == PQ_LT_DATE || ct == PQ_CT_DATE)
			{
				ti->conv = PQC_DATE;
				ti->typid = DATEOID;
			}
			else if ((lt == PQ_LT_TIME && e->unit == PQ_UNIT_MILLIS) ||
					 ct == PQ_CT_TIME_MILLIS)
			{
				ti->conv = PQC_TIME32;
				ti->typid = TIMEOID;
				ti->unit = PQ_UNIT_MILLIS;
			}
			else
			{
				int			bits = 32;
				bool		sign = true;

				if (lt == PQ_LT_INTEGER)
				{
					bits = e->int_bits;
					sign = e->int_signed;
				}
				else if (ct >= PQ_CT_UINT_8 && ct <= PQ_CT_UINT_32)
				{
					bits = (ct == PQ_CT_UINT_8) ? 8 : (ct == PQ_CT_UINT_16) ? 16 : 32;
					sign = false;
				}
				else if (ct == PQ_CT_INT_8 || ct == PQ_CT_INT_16)
					bits = (ct == PQ_CT_INT_8) ? 8 : 16;
				ti->conv = PQC_INT32;
				ti->is_unsigned = !sign;
				if (!sign)
					ti->legacy_stats_usable = false;
				if (bits <= 8 || (bits <= 16 && sign))
					ti->typid = INT2OID;
				else if (bits <= 16 || (bits <= 32 && sign))
					ti->typid = INT4OID;
				else
					ti->typid = INT8OID;
			}
			break;
		case PQ_TYPE_INT64:
			ti->legacy_stats_usable = true;
			if (is_decimal)
			{
				ti->conv = PQC_DEC64;
				ti->typid = NUMERICOID;
				ti->typmod = numeric_typmod(ti->precision, ti->scale);
			}
			else if (lt == PQ_LT_TIMESTAMP || ct == PQ_CT_TIMESTAMP_MILLIS ||
					 ct == PQ_CT_TIMESTAMP_MICROS)
			{
				ti->conv = PQC_TS64;
				if (lt == PQ_LT_TIMESTAMP)
				{
					ti->unit = e->unit ? e->unit : PQ_UNIT_MICROS;
					ti->utc = e->utc;
				}
				else
				{
					ti->unit = (ct == PQ_CT_TIMESTAMP_MILLIS) ? PQ_UNIT_MILLIS : PQ_UNIT_MICROS;
					ti->utc = true;
				}
				ti->typid = ti->utc ? TIMESTAMPTZOID : TIMESTAMPOID;
			}
			else if (lt == PQ_LT_TIME || ct == PQ_CT_TIME_MICROS)
			{
				ti->conv = PQC_TIME64;
				ti->typid = TIMEOID;
				ti->unit = (lt == PQ_LT_TIME && e->unit) ? e->unit : PQ_UNIT_MICROS;
			}
			else if ((lt == PQ_LT_INTEGER && !e->int_signed) || ct == PQ_CT_UINT_64)
			{
				ti->conv = PQC_UINT64;
				ti->typid = NUMERICOID;
				ti->typmod = numeric_typmod(20, 0);
				ti->is_unsigned = true;
				ti->legacy_stats_usable = false;
			}
			else
			{
				ti->conv = PQC_INT64;
				ti->typid = INT8OID;
			}
			break;
		case PQ_TYPE_INT96:
			ti->conv = PQC_TS96;
			ti->typid = TIMESTAMPOID;
			ti->stats_usable = false;
			break;
		case PQ_TYPE_FLOAT:
			ti->conv = PQC_FLOAT;
			ti->typid = FLOAT4OID;
			ti->legacy_stats_usable = true;
			break;
		case PQ_TYPE_DOUBLE:
			ti->conv = PQC_DOUBLE;
			ti->typid = FLOAT8OID;
			ti->legacy_stats_usable = true;
			break;
		case PQ_TYPE_BYTE_ARRAY:
		case PQ_TYPE_FIXED_LEN_BYTE_ARRAY:
			if (e->ptype == PQ_TYPE_FIXED_LEN_BYTE_ARRAY && e->type_length <= 0)
				pq_corrupt("FIXED_LEN_BYTE_ARRAY without a length");
			if (is_decimal)
			{
				ti->conv = PQC_DECBIN;
				ti->typid = NUMERICOID;
				ti->typmod = numeric_typmod(ti->precision, ti->scale);
			}
			else if (e->ptype == PQ_TYPE_FIXED_LEN_BYTE_ARRAY &&
					 lt == PQ_LT_UUID && e->type_length == 16)
			{
				ti->conv = PQC_UUID;
				ti->typid = UUIDOID;
			}
			else if (e->ptype == PQ_TYPE_FIXED_LEN_BYTE_ARRAY &&
					 lt == PQ_LT_FLOAT16 && e->type_length == 2)
			{
				ti->conv = PQC_FLOAT16;
				ti->typid = FLOAT4OID;
			}
			else if (e->ptype == PQ_TYPE_FIXED_LEN_BYTE_ARRAY &&
					 ct == PQ_CT_INTERVAL && e->type_length == 12)
			{
				ti->conv = PQC_INTERVAL;
				ti->typid = INTERVALOID;
				ti->stats_usable = false;
			}
			else if (e->ptype == PQ_TYPE_BYTE_ARRAY &&
					 (lt == PQ_LT_STRING || lt == PQ_LT_ENUM ||
					  ct == PQ_CT_UTF8 || ct == PQ_CT_ENUM))
			{
				ti->conv = PQC_TEXT;
				ti->typid = TEXTOID;
			}
			else if (e->ptype == PQ_TYPE_BYTE_ARRAY &&
					 (lt == PQ_LT_JSON || ct == PQ_CT_JSON))
			{
				ti->conv = PQC_JSONB;
				ti->typid = JSONBOID;
				ti->stats_usable = false;
			}
			else
			{
				ti->conv = PQC_BYTEA;
				ti->typid = BYTEAOID;
				if (lt == PQ_LT_BSON || ct == PQ_CT_BSON)
					ti->stats_usable = false;
			}
			break;
		default:
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("unsupported Parquet physical type %d in column \"%s\"",
							e->ptype, e->name)));
	}
	get_typlenbyval(ti->typid, &ti->typlen, &ti->typbyval);
}

static const char *
ptype_name(int t)
{
	static const char *const names[] = {
		"BOOLEAN", "INT32", "INT64", "INT96", "FLOAT", "DOUBLE",
		"BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"
	};

	if (t >= 0 && t < (int) lengthof(names))
		return names[t];
	return "group";
}

static char *
describe_elem(PqElem *e)
{
	StringInfoData s;
	static const char *const units[] = {"?", "MILLIS", "MICROS", "NANOS"};

	initStringInfo(&s);
	if (e->repetition == PQ_REP_REPEATED)
		appendStringInfoString(&s, "repeated ");
	appendStringInfoString(&s, ptype_name(e->ptype));
	if (e->ptype == PQ_TYPE_FIXED_LEN_BYTE_ARRAY)
		appendStringInfo(&s, "(%d)", e->type_length);
	switch (e->logical)
	{
		case PQ_LT_STRING:
			appendStringInfoString(&s, " STRING");
			break;
		case PQ_LT_MAP:
			appendStringInfoString(&s, " MAP");
			break;
		case PQ_LT_LIST:
			appendStringInfoString(&s, " LIST");
			break;
		case PQ_LT_ENUM:
			appendStringInfoString(&s, " ENUM");
			break;
		case PQ_LT_DECIMAL:
			appendStringInfo(&s, " DECIMAL(%d,%d)", e->lt_precision, e->lt_scale);
			break;
		case PQ_LT_DATE:
			appendStringInfoString(&s, " DATE");
			break;
		case PQ_LT_TIME:
		case PQ_LT_TIMESTAMP:
			appendStringInfo(&s, " %s(%s,%s)",
							 e->logical == PQ_LT_TIME ? "TIME" : "TIMESTAMP",
							 units[(e->unit >= 1 && e->unit <= 3) ? e->unit : 0],
							 e->utc ? "UTC" : "local");
			break;
		case PQ_LT_INTEGER:
			appendStringInfo(&s, " INT(%d,%s)", e->int_bits,
							 e->int_signed ? "signed" : "unsigned");
			break;
		case PQ_LT_JSON:
			appendStringInfoString(&s, " JSON");
			break;
		case PQ_LT_BSON:
			appendStringInfoString(&s, " BSON");
			break;
		case PQ_LT_UUID:
			appendStringInfoString(&s, " UUID");
			break;
		case PQ_LT_FLOAT16:
			appendStringInfoString(&s, " FLOAT16");
			break;
		default:
			if (e->converted == PQ_CT_UTF8)
				appendStringInfoString(&s, " UTF8");
			else if (e->converted == PQ_CT_DECIMAL)
				appendStringInfo(&s, " DECIMAL(%d,%d)", e->precision, e->scale);
			else if (e->converted == PQ_CT_LIST)
				appendStringInfoString(&s, " LIST");
			else if (e->converted == PQ_CT_MAP)
				appendStringInfoString(&s, " MAP");
			else if (e->converted == PQ_CT_INTERVAL)
				appendStringInfoString(&s, " INTERVAL");
			else if (e->converted >= 0)
				appendStringInfo(&s, " converted(%d)", e->converted);
			break;
	}
	return s.data;
}

/* ================================================================
 * Schema tree
 * ================================================================ */

#define PQ_MAX_SCHEMA_DEPTH 64

static void
walk_schema(PqFileMeta *fm, int *idx, int parent, int def, int rep,
			int field, const char *path, int depth)
{
	PqElem	   *e;
	int			me;
	int			i;
	char	   *mypath;

	check_stack_depth();
	if (depth > PQ_MAX_SCHEMA_DEPTH)
		pq_corrupt("schema nesting too deep");
	if (*idx >= fm->nelems)
		pq_corrupt("schema tree is truncated");
	me = (*idx)++;
	e = &fm->elems[me];
	e->parent = parent;
	if (e->repetition == PQ_REP_OPTIONAL)
		def++;
	else if (e->repetition == PQ_REP_REPEATED)
	{
		def++;
		rep++;
	}
	e->def_level = def;
	e->rep_level = rep;
	e->first_leaf = fm->nleaves;
	mypath = path ? psprintf("%s.%s", path, e->name) : pstrdup(e->name);

	if (e->num_children == 0)
	{
		PqLeaf	   *l;

		if (e->ptype < 0)
			pq_corrupt("schema leaf without a type");
		if (fm->nleaves >= fm->nelems)
			pq_corrupt("too many leaves");
		e->leaf = fm->nleaves;
		l = &fm->leaves[fm->nleaves++];
		l->elem = me;
		l->field = field;
		l->max_def = def;
		l->max_rep = rep;
		l->path = mypath;
		l->order_known = true;
		derive_type(e, &l->ti);
	}
	else
	{
		e->first_child = *idx;
		for (i = 0; i < e->num_children; i++)
			walk_schema(fm, idx, me, def, rep, field, mypath, depth + 1);
	}
	e->nleaves = fm->nleaves - e->first_leaf;
	e->subtree_end = *idx;
}

static bool
is_list_annotated(PqElem *e)
{
	return e->logical == PQ_LT_LIST || e->converted == PQ_CT_LIST;
}

static void
derive_field(PqFileMeta *fm, PqField *f)
{
	PqElem	   *e = &fm->elems[f->elem];
	int			elemleaf = -1;
	int			repnode = -1;

	f->name = e->name;
	f->first_leaf = e->first_leaf;
	f->nleaves = e->nleaves;
	f->leaf = -1;
	f->typmod = -1;
	f->ptype_desc = describe_elem(e);

	if (e->num_children == 0)
	{
		if (e->repetition != PQ_REP_REPEATED)
		{
			f->kind = PQF_SCALAR;
			f->leaf = e->leaf;
			f->typid = fm->leaves[e->leaf].ti.typid;
			f->typmod = fm->leaves[e->leaf].ti.typmod;
			return;
		}
		/* legacy repeated primitive: an array */
		elemleaf = e->leaf;
		repnode = f->elem;
	}
	else if (is_list_annotated(e) && e->num_children == 1 &&
			 e->repetition != PQ_REP_REPEATED)
	{
		PqElem	   *r = &fm->elems[e->first_child];

		if (r->repetition == PQ_REP_REPEATED)
		{
			if (r->num_children == 0)
			{
				elemleaf = r->leaf;
				repnode = e->first_child;
			}
			else if (r->num_children == 1)
			{
				PqElem	   *el = &fm->elems[r->first_child];

				if (el->num_children == 0 && el->repetition != PQ_REP_REPEATED)
				{
					elemleaf = el->leaf;
					repnode = e->first_child;
				}
			}
		}
	}

	if (elemleaf >= 0 && fm->leaves[elemleaf].max_rep == 1)
	{
		Oid			arr = get_array_type(fm->leaves[elemleaf].ti.typid);

		if (OidIsValid(arr))
		{
			f->kind = PQF_ARRAY;
			f->leaf = elemleaf;
			f->typid = arr;
			f->typmod = fm->leaves[elemleaf].ti.typmod;
			f->list_def = fm->elems[repnode].def_level;
			f->ptype_desc = psprintf("LIST<%s>",
									 describe_elem(&fm->elems[fm->leaves[elemleaf].elem]));
			return;
		}
	}
	f->kind = PQF_JSON;
	f->typid = JSONBOID;
}

/* ================================================================
 * Column chunks
 * ================================================================ */

static void
parse_statistics(ThriftReader *r, PqStatsRaw *st)
{
	int			last = 0,
				fid,
				ft;
	char	   *lmin = NULL,
			   *lmax = NULL;
	int			lmin_len = 0,
				lmax_len = 0;

	memset(st, 0, sizeof(*st));
	while (tr_field(r, &last, &fid, &ft))
	{
		switch (fid)
		{
			case 1:
				lmax = tr_binary(r, &lmax_len);
				break;
			case 2:
				lmin = tr_binary(r, &lmin_len);
				break;
			case 3:
				st->null_count = tr_zigzag(r);
				st->has_null_count = (st->null_count >= 0);
				break;
			case 5:
				st->max = tr_binary(r, &st->max_len);
				st->has_max = true;
				break;
			case 6:
				st->min = tr_binary(r, &st->min_len);
				st->has_min = true;
				break;
			default:
				tr_skip(r, ft, 0);
				break;
		}
	}
	if (!st->has_min && !st->has_max && lmin && lmax)
	{
		st->min = lmin;
		st->min_len = lmin_len;
		st->max = lmax;
		st->max_len = lmax_len;
		st->has_min = st->has_max = true;
		st->legacy = true;
	}
}

static void
parse_column_meta(ThriftReader *r, PqChunkMeta *c)
{
	int			last = 0,
				fid,
				ft;

	while (tr_field(r, &last, &fid, &ft))
	{
		switch (fid)
		{
			case 1:
				c->ptype = (int) tr_zigzag(r);
				break;
			case 4:
				c->codec = (int) tr_zigzag(r);
				break;
			case 5:
				c->num_values = tr_zigzag(r);
				break;
			case 6:
				c->total_uncompressed = tr_zigzag(r);
				break;
			case 7:
				c->total_compressed = tr_zigzag(r);
				break;
			case 9:
				c->data_page_offset = tr_zigzag(r);
				break;
			case 11:
				c->dict_page_offset = tr_zigzag(r);
				break;
			case 12:
				if (ft == TC_STRUCT)
					parse_statistics(r, &c->stats);
				else
					tr_skip(r, ft, 0);
				break;
			default:
				tr_skip(r, ft, 0);
				break;
		}
	}
}

static void
parse_column_chunk(ThriftReader *r, PqChunkMeta *c)
{
	int			last = 0,
				fid,
				ft;
	bool		have_meta = false;

	memset(c, 0, sizeof(*c));
	c->ptype = -1;
	c->data_page_offset = -1;
	c->dict_page_offset = -1;
	c->offset_index_offset = -1;
	c->column_index_offset = -1;

	while (tr_field(r, &last, &fid, &ft))
	{
		switch (fid)
		{
			case 1:
				(void) tr_binary(r, NULL);
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("Parquet files with column chunks in external files are not supported")));
				break;
			case 3:
				if (ft != TC_STRUCT)
					pq_corrupt("bad column metadata");
				parse_column_meta(r, c);
				have_meta = true;
				break;
			case 4:
				c->offset_index_offset = tr_zigzag(r);
				break;
			case 5:
				c->offset_index_length = (int32) tr_zigzag(r);
				break;
			case 6:
				c->column_index_offset = tr_zigzag(r);
				break;
			case 7:
				c->column_index_length = (int32) tr_zigzag(r);
				break;
			case 8:
			case 9:
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("encrypted Parquet columns are not supported")));
				break;
			default:
				tr_skip(r, ft, 0);
				break;
		}
	}
	if (!have_meta || c->data_page_offset < 0)
		pq_corrupt("column chunk without metadata");
	if (c->total_compressed < 0 || c->num_values < 0)
		pq_corrupt("negative column chunk size");
	c->start = (c->dict_page_offset > 0 && c->dict_page_offset < c->data_page_offset)
		? c->dict_page_offset : c->data_page_offset;
	if (c->offset_index_length <= 0)
		c->offset_index_offset = -1;
	if (c->column_index_length <= 0)
		c->column_index_offset = -1;
}

/* ================================================================
 * FileMetaData
 * ================================================================ */

PqFileMeta *
pq_parse_footer(const uint8 *data, size_t len, int64 file_size)
{
	ThriftReader r;
	PqFileMeta *fm = palloc0(sizeof(PqFileMeta));
	int			last = 0,
				fid,
				ft;
	bool		have_schema = false;
	PqChunkMeta **rgchunks = NULL;
	int		   *rgncols = NULL;
	int		   *orders = NULL;
	int			norders = -1;
	int			i;

	r.data = data;
	r.pos = 0;
	r.len = len;
	fm->file_size = file_size;
	fm->pageidx_start = -1;
	fm->pageidx_end = -1;

	while (tr_field(&r, &last, &fid, &ft))
	{
		if (fid == 2 && ft == TC_LIST)
		{
			int			et,
						n;

			tr_list_header(&r, &et, &n);
			if (et != TC_STRUCT || n < 1)
				pq_corrupt("bad schema list");
			fm->elems = palloc0(sizeof(PqElem) * n);
			fm->nelems = n;
			for (i = 0; i < n; i++)
				parse_schema_element(&r, &fm->elems[i]);
			have_schema = true;
		}
		else if (fid == 3)
			fm->num_rows = tr_zigzag(&r);
		else if (fid == 4 && ft == TC_LIST)
		{
			int			et,
						n;

			tr_list_header(&r, &et, &n);
			if (et != TC_STRUCT)
				pq_corrupt("bad row group list");
			fm->rgs = palloc0(sizeof(PqRowGroupMeta) * Max(n, 1));
			rgchunks = palloc0(sizeof(PqChunkMeta *) * Max(n, 1));
			rgncols = palloc0(sizeof(int) * Max(n, 1));
			fm->nrgs = n;
			for (i = 0; i < n; i++)
			{
				PqRowGroupMeta *rg = &fm->rgs[i];
				int			l2 = 0,
							f2,
							t2;

				while (tr_field(&r, &l2, &f2, &t2))
				{
					if (f2 == 1 && t2 == TC_LIST)
					{
						int			e3,
									n3,
									j;

						tr_list_header(&r, &e3, &n3);
						if (e3 != TC_STRUCT)
							pq_corrupt("bad column chunk list");
						rgchunks[i] = palloc0(sizeof(PqChunkMeta) * Max(n3, 1));
						rgncols[i] = n3;
						for (j = 0; j < n3; j++)
							parse_column_chunk(&r, &rgchunks[i][j]);
					}
					else if (f2 == 2)
						rg->total_byte_size = tr_zigzag(&r);
					else if (f2 == 3)
						rg->num_rows = tr_zigzag(&r);
					else
						tr_skip(&r, t2, 0);
				}
				if (rg->num_rows < 0)
					pq_corrupt("negative row count");
				rg->chunks = rgchunks[i];
			}
		}
		else if (fid == 6 && ft == TC_BINARY)
			fm->created_by = tr_binary(&r, NULL);
		else if (fid == 7 && ft == TC_LIST)
		{
			int			et,
						n;

			tr_list_header(&r, &et, &n);
			if (et != TC_STRUCT)
				pq_corrupt("bad column order list");
			orders = palloc0(sizeof(int) * Max(n, 1));
			norders = n;
			for (i = 0; i < n; i++)
			{
				int			l2 = 0,
							f2,
							t2;

				while (tr_field(&r, &l2, &f2, &t2))
				{
					orders[i] = f2;
					tr_skip(&r, t2, 0);
				}
			}
		}
		else if (fid == 8)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("encrypted Parquet files are not supported")));
		else
			tr_skip(&r, ft, 0);
	}

	if (!have_schema)
		pq_corrupt("missing schema");

	/* schema tree, leaves and top-level fields */
	{
		PqElem	   *root = &fm->elems[0];
		int			idx = 1;

		root->parent = -1;
		root->first_child = 1;
		root->leaf = -1;
		fm->leaves = palloc0(sizeof(PqLeaf) * fm->nelems);
		fm->fields = palloc0(sizeof(PqField) * Max(root->num_children, 1));
		for (i = 0; i < root->num_children; i++)
		{
			PqField    *f = &fm->fields[fm->nfields];

			f->elem = idx;
			walk_schema(fm, &idx, 0, 0, 0, fm->nfields, NULL, 1);
			fm->nfields++;
		}
		root->subtree_end = idx;
		root->first_leaf = 0;
		root->nleaves = fm->nleaves;
		if (idx != fm->nelems)
			pq_corrupt("schema has extra elements");
		for (i = 0; i < fm->nfields; i++)
			derive_field(fm, &fm->fields[i]);
	}

	if (norders >= 0)
	{
		fm->have_column_orders = true;
		for (i = 0; i < fm->nleaves; i++)
			fm->leaves[i].order_known = (i < norders && orders[i] == 1);
	}

	for (i = 0; i < fm->nrgs; i++)
	{
		int			j;

		if (rgncols[i] != fm->nleaves)
			pq_corrupt("row group column count does not match schema");
		for (j = 0; j < fm->nleaves; j++)
		{
			PqChunkMeta *c = &fm->rgs[i].chunks[j];

			if (c->ptype != fm->leaves[j].ti.ptype)
				pq_corrupt("column chunk type does not match schema");
			if (c->start < 4 || c->total_compressed > file_size ||
				c->start > file_size - c->total_compressed)
				pq_corrupt("column chunk outside the file");
			if (c->offset_index_offset >= 0)
			{
				int64		s = c->offset_index_offset,
							e = s + c->offset_index_length;

				if (fm->pageidx_start < 0 || s < fm->pageidx_start)
					fm->pageidx_start = s;
				if (e > fm->pageidx_end)
					fm->pageidx_end = e;
			}
			if (c->column_index_offset >= 0)
			{
				int64		s = c->column_index_offset,
							e = s + c->column_index_length;

				if (fm->pageidx_start < 0 || s < fm->pageidx_start)
					fm->pageidx_start = s;
				if (e > fm->pageidx_end)
					fm->pageidx_end = e;
			}
		}
	}
	if (fm->pageidx_start >= 0 &&
		(fm->pageidx_start < 4 || fm->pageidx_end > file_size))
	{
		/* bogus page index locations: ignore the page index */
		fm->pageidx_start = fm->pageidx_end = -1;
		for (i = 0; i < fm->nrgs; i++)
		{
			int			j;

			for (j = 0; j < fm->nleaves; j++)
				fm->rgs[i].chunks[j].offset_index_offset =
					fm->rgs[i].chunks[j].column_index_offset = -1;
		}
	}
	return fm;
}

/* ================================================================
 * Page index
 * ================================================================ */

PqPageIndex *
pq_parse_page_index(PqFileMeta *fm, int leaf, const uint8 *oi, size_t oi_len,
					const uint8 *ci, size_t ci_len)
{
	PqPageIndex *pi = palloc0(sizeof(PqPageIndex));
	ThriftReader r;
	int			last = 0,
				fid,
				ft;
	int			i;

	r.data = oi;
	r.pos = 0;
	r.len = oi_len;
	pi->npages = -1;
	while (tr_field(&r, &last, &fid, &ft))
	{
		if (fid == 1 && ft == TC_LIST)
		{
			int			et,
						n;

			tr_list_header(&r, &et, &n);
			if (et != TC_STRUCT)
				pq_corrupt("bad offset index");
			pi->npages = n;
			pi->offset = palloc0(sizeof(int64) * Max(n, 1));
			pi->size = palloc0(sizeof(int32) * Max(n, 1));
			pi->first_row = palloc0(sizeof(int64) * Max(n, 1));
			for (i = 0; i < n; i++)
			{
				int			l2 = 0,
							f2,
							t2;

				while (tr_field(&r, &l2, &f2, &t2))
				{
					if (f2 == 1)
						pi->offset[i] = tr_zigzag(&r);
					else if (f2 == 2)
						pi->size[i] = (int32) tr_zigzag(&r);
					else if (f2 == 3)
						pi->first_row[i] = tr_zigzag(&r);
					else
						tr_skip(&r, t2, 0);
				}
				if (pi->offset[i] < 4 || pi->size[i] <= 0 ||
					pi->offset[i] > fm->file_size - pi->size[i] ||
					pi->first_row[i] < 0 ||
					(i > 0 && pi->first_row[i] < pi->first_row[i - 1]) ||
					(i == 0 && pi->first_row[i] != 0))
					pq_corrupt("bad page location in offset index");
			}
		}
		else
			tr_skip(&r, ft, 0);
	}
	if (pi->npages < 1)
		pq_corrupt("empty offset index");

	if (ci == NULL)
		return pi;

	r.data = ci;
	r.pos = 0;
	r.len = ci_len;
	last = 0;
	while (tr_field(&r, &last, &fid, &ft))
	{
		int			et,
					n;

		if (ft != TC_LIST || fid < 1 || fid > 5 || fid == 4)
		{
			tr_skip(&r, ft, 0);
			continue;
		}
		tr_list_header(&r, &et, &n);
		if (n != pi->npages)
			pq_corrupt("column index does not match offset index");
		if (fid == 1)
		{
			pi->null_page = palloc0(sizeof(bool) * n);
			for (i = 0; i < n; i++)
			{
				if (r.pos >= r.len)
					pq_corrupt("truncated column index");
				pi->null_page[i] = (r.data[r.pos++] == 1);
			}
		}
		else if (fid == 2 || fid == 3)
		{
			char	  **v = palloc0(sizeof(char *) * n);
			int		   *l = palloc0(sizeof(int) * n);

			if (et != TC_BINARY)
				pq_corrupt("bad column index");
			for (i = 0; i < n; i++)
				v[i] = tr_binary(&r, &l[i]);
			if (fid == 2)
			{
				pi->min = v;
				pi->min_len = l;
			}
			else
			{
				pi->max = v;
				pi->max_len = l;
			}
		}
		else if (fid == 5)
		{
			pi->null_count = palloc0(sizeof(int64) * n);
			for (i = 0; i < n; i++)
				pi->null_count[i] = tr_zigzag(&r);
			pi->have_null_counts = true;
		}
	}
	pi->have_ci = (pi->null_page && pi->min && pi->max);
	return pi;
}

/* Field by name: exact match first, then a unique case-insensitive match */
int
pq_find_field(PqFileMeta *fm, const char *name)
{
	int			i,
				found = -1;

	for (i = 0; i < fm->nfields; i++)
		if (strcmp(fm->fields[i].name, name) == 0)
			return i;
	for (i = 0; i < fm->nfields; i++)
		if (pg_strcasecmp(fm->fields[i].name, name) == 0)
		{
			if (found >= 0)
				return -1;
			found = i;
		}
	return found;
}

char *
pq_type_sql(Oid typid, int32 typmod)
{
	return format_type_with_typemod(typid, typmod);
}
