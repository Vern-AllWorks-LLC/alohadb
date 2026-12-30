/*-------------------------------------------------------------------------
 *
 * pq_internal.h
 *	  Internal interfaces of the typed Parquet reader in pg_parquetio:
 *	  file metadata (pq_meta.c), file sources and remote access (pq_io.c,
 *	  pq_remote.c), page decoding (pq_decode.c), the scan engine with
 *	  statistics-based skipping (pq_scan.c), and the foreign data wrapper
 *	  and SQL functions built on top (pq_fdw.c, pq_functions.c).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_parquetio/pq_internal.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PQ_INTERNAL_H
#define PQ_INTERNAL_H

#include "access/tupdesc.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "nodes/execnodes.h"
#include "nodes/pg_list.h"
#include "port/atomics.h"

#include "pq_common.h"

/* More LogicalType union members */
#define PQ_LT_MAP				2
#define PQ_LT_ENUM				4
#define PQ_LT_DECIMAL			5
#define PQ_LT_TIME				7
#define PQ_LT_UNKNOWN			11
#define PQ_LT_BSON				13
#define PQ_LT_FLOAT16			15

/* More ConvertedType values */
#define PQ_CT_MAP				1
#define PQ_CT_MAP_KEY_VALUE		2
#define PQ_CT_ENUM				4
#define PQ_CT_DECIMAL			5
#define PQ_CT_TIME_MILLIS		7
#define PQ_CT_TIME_MICROS		8
#define PQ_CT_UINT_8			11
#define PQ_CT_UINT_16			12
#define PQ_CT_UINT_32			13
#define PQ_CT_UINT_64			14
#define PQ_CT_INT_8				15
#define PQ_CT_BSON				20
#define PQ_CT_INTERVAL			21

/* Time units */
#define PQ_UNIT_MILLIS			1
#define PQ_UNIT_MICROS			2
#define PQ_UNIT_NANOS			3

/* ----------------------------------------------------------------
 * Value conversions: Parquet leaf -> PostgreSQL datum
 * ----------------------------------------------------------------
 */
typedef enum PqConv
{
	PQC_BOOL,
	PQC_INT32,					/* INT32 -> int2/int4/int8 (signed or not) */
	PQC_INT64,					/* INT64 -> int8 */
	PQC_UINT64,					/* INT64 unsigned -> numeric */
	PQC_DATE,
	PQC_TIME32,					/* INT32 TIME(MILLIS) */
	PQC_TIME64,					/* INT64 TIME(MICROS|NANOS) */
	PQC_TS64,					/* INT64 TIMESTAMP(unit) */
	PQC_TS96,					/* legacy INT96 timestamp */
	PQC_DEC32,					/* INT32 DECIMAL */
	PQC_DEC64,					/* INT64 DECIMAL */
	PQC_DECBIN,					/* (FIXED_LEN_)BYTE_ARRAY DECIMAL */
	PQC_FLOAT,
	PQC_DOUBLE,
	PQC_FLOAT16,
	PQC_TEXT,
	PQC_JSONB,
	PQC_BYTEA,
	PQC_UUID,
	PQC_INTERVAL
} PqConv;

typedef struct PqTypeInfo
{
	PqConv		conv;
	Oid			typid;			/* natural PostgreSQL type */
	int32		typmod;
	int16		typlen;
	bool		typbyval;
	int			ptype;			/* Parquet physical type */
	int			type_length;	/* FIXED_LEN_BYTE_ARRAY width */
	int			scale;
	int			precision;
	int			unit;			/* PQ_UNIT_* for TIME/TIMESTAMP */
	bool		utc;
	bool		is_unsigned;
	bool		stats_usable;	/* min_value/max_value comparable in PG order */
	bool		legacy_stats_usable;	/* deprecated min/max fields too */
} PqTypeInfo;

/* ----------------------------------------------------------------
 * File metadata
 * ----------------------------------------------------------------
 */
typedef struct PqElem
{
	char	   *name;
	int			ptype;			/* physical type, -1 for groups */
	int			type_length;
	int			repetition;
	int			num_children;
	int			converted;		/* ConvertedType or -1 */
	int			scale;
	int			precision;
	int			logical;		/* LogicalType member id or 0 */
	bool		utc;			/* TIME/TIMESTAMP isAdjustedToUTC */
	int			unit;
	int			int_bits;
	bool		int_signed;
	int			lt_scale;		/* DECIMAL from the LogicalType */
	int			lt_precision;
	/* derived */
	int			parent;
	int			def_level;		/* definition level when present */
	int			rep_level;
	int			first_child;	/* element index, -1 for leaves */
	int			subtree_end;	/* index after this element's subtree */
	int			leaf;			/* leaf index for primitives, else -1 */
	int			first_leaf;
	int			nleaves;
} PqElem;

typedef struct PqLeaf
{
	int			elem;
	int			field;			/* top-level field */
	int			max_def;
	int			max_rep;
	char	   *path;			/* dotted path */
	bool		order_known;	/* column order is the type-defined order */
	PqTypeInfo	ti;
} PqLeaf;

typedef enum PqFieldKind
{
	PQF_SCALAR,					/* one leaf, not repeated */
	PQF_ARRAY,					/* one repeated leaf of scalars -> array */
	PQF_JSON					/* anything else -> jsonb */
} PqFieldKind;

typedef struct PqField
{
	char	   *name;
	int			elem;
	PqFieldKind kind;
	Oid			typid;			/* PostgreSQL column type */
	int32		typmod;
	int			leaf;			/* scalar/array: the leaf */
	int			first_leaf;
	int			nleaves;
	int			list_def;		/* array: definition level of the repeated node */
	char	   *ptype_desc;		/* Parquet type, for parquet_schema() */
} PqField;

typedef struct PqStatsRaw
{
	bool		has_min;
	bool		has_max;
	char	   *min;
	int			min_len;
	char	   *max;
	int			max_len;
	bool		legacy;			/* from the deprecated min/max fields */
	bool		has_null_count;
	int64		null_count;
} PqStatsRaw;

typedef struct PqChunkMeta
{
	int			ptype;
	int			codec;
	int64		num_values;
	int64		total_compressed;
	int64		total_uncompressed;
	int64		data_page_offset;
	int64		dict_page_offset;	/* -1 if none */
	int64		start;			/* first byte of the chunk */
	PqStatsRaw	stats;
	int64		offset_index_offset;	/* -1 if none */
	int32		offset_index_length;
	int64		column_index_offset;	/* -1 if none */
	int32		column_index_length;
} PqChunkMeta;

typedef struct PqRowGroupMeta
{
	int64		num_rows;
	int64		total_byte_size;
	PqChunkMeta *chunks;		/* nleaves */
} PqRowGroupMeta;

typedef struct PqFileMeta
{
	PqElem	   *elems;
	int			nelems;
	PqLeaf	   *leaves;
	int			nleaves;
	PqField    *fields;
	int			nfields;
	PqRowGroupMeta *rgs;
	int			nrgs;
	int64		num_rows;
	int64		file_size;
	char	   *created_by;
	bool		have_column_orders;
	int64		pageidx_start;	/* span of all page indexes, -1 if none */
	int64		pageidx_end;
} PqFileMeta;

/* Page index of one column chunk */
typedef struct PqPageIndex
{
	int			npages;
	int64	   *offset;			/* absolute file offset of each page */
	int32	   *size;			/* compressed size including header */
	int64	   *first_row;
	/* column index (may be absent) */
	bool		have_ci;
	bool	   *null_page;
	char	  **min;
	int		   *min_len;
	char	  **max;
	int		   *max_len;
	bool		have_null_counts;
	int64	   *null_count;
} PqPageIndex;

/* pq_meta.c */
extern PqFileMeta *pq_parse_footer(const uint8 *data, size_t len, int64 file_size);
extern PqPageIndex *pq_parse_page_index(PqFileMeta *fm, int leaf,
										const uint8 *oi, size_t oi_len,
										const uint8 *ci, size_t ci_len);
extern int	pq_find_field(PqFileMeta *fm, const char *name);
extern char *pq_type_sql(Oid typid, int32 typmod);
pg_noreturn extern void pq_corrupt(const char *what);

/* ----------------------------------------------------------------
 * Sources: local files, HTTP(S) and S3 objects
 * ----------------------------------------------------------------
 */
typedef enum PqSourceKind
{
	PQS_LOCAL,
	PQS_HTTP,
	PQS_S3
} PqSourceKind;

typedef struct PqRemoteOpts
{
	char	   *region;
	char	   *endpoint;		/* scheme://host[:port], S3-compatible */
	bool		path_style;
	bool		path_style_set;
	char	   *access_key;
	char	   *secret_key;
	char	   *session_token;
} PqRemoteOpts;

typedef struct PqLocation
{
	PqSourceKind kind;
	char	   *name;			/* path or URL as given/expanded */
	char	   *bucket;			/* S3 */
	char	   *key;			/* S3 */
	int			npart;			/* hive partition key=value pairs */
	char	  **part_keys;
	char	  **part_vals;		/* NULL entry = SQL NULL */
} PqLocation;

typedef struct PqSource
{
	PqLocation *loc;
	PqRemoteOpts *ro;
	int			fd;				/* VFD (File) for local files, else -1 */
	int64		size;
	char	   *etag;
	char	   *mtime;			/* Last-Modified, or local mtime */
} PqSource;

/* scan counters, also shown by EXPLAIN */
typedef struct PqScanCounters
{
	int64		files;
	int64		files_pruned;
	int64		row_groups;
	int64		rg_skipped_stats;
	int64		rg_skipped_pages;
	int64		pages_skipped;
	int64		rows;
	int64		bytes_read;
	int64		requests;
} PqScanCounters;

/* pq_io.c */
extern char *pq_allowed_urls;
extern int	pq_remote_timeout;
extern int	pq_remote_max_mb;
extern int	pq_max_footer_mb;
extern void pq_io_init_gucs(void);
extern bool pq_is_url(const char *spec);
extern void pq_check_remote_allowed(const char *url);
extern void pq_check_local_allowed(const char *path);
extern List *pq_expand(const char *spec, PqRemoteOpts *ro, int hive);
extern bool pq_has_parquet_files(const char *path);
extern PqSource *pq_source_open(PqLocation *loc, PqRemoteOpts *ro,
								PqScanCounters *cnt);
extern void pq_source_read(PqSource *src, int64 off, int64 len, uint8 *dst,
						   PqScanCounters *cnt);
extern void pq_source_close(PqSource *src);
extern PqFileMeta *pq_meta_get(PqSource *src, PqScanCounters *cnt);
extern void pq_meta_release(PqFileMeta *fm);
extern char *pq_redact(const char *name);
extern PqRemoteOpts *pq_remote_opts_from_list(List *options, PqRemoteOpts *base);
struct UserMapping;
extern struct UserMapping *pq_user_mapping(Oid serverid);

/* pq_remote.c (libcurl; stubs when built without it) */
typedef struct PqHttpResult
{
	long		status;
	int64		total_size;		/* from Content-Range/Content-Length, -1 */
	char	   *etag;
	char	   *last_modified;
	int64		nbytes;
} PqHttpResult;

extern bool pq_remote_available(void);
extern void pq_remote_get(PqLocation *loc, PqRemoteOpts *ro, const char *method,
						  const char *query, int64 off, int64 len, bool suffix,
						  StringInfo body, uint8 *dst, int64 dst_cap,
						  PqHttpResult *res);
extern List *pq_s3_list(PqRemoteOpts *ro, const char *bucket, const char *prefix);

/* ----------------------------------------------------------------
 * Decoding (pq_decode.c)
 * ----------------------------------------------------------------
 */
typedef struct PqSegment
{
	const uint8 *p;
	size_t		len;
	int64		first_row;		/* first row of the page, -1 if unknown */
} PqSegment;

typedef struct PqLeafReader
{
	PqFileMeta *fm;
	PqLeaf	   *leaf;
	PqTypeInfo *ti;
	int			codec;
	int64		rg_rows;
	bool		indexed;		/* segments are single pages from the page index */
	PqSegment  *segs;
	int			nsegs;
	int			seg;
	size_t		pos;
	MemoryContext cxt;			/* row group lifetime */
	MemoryContext page_cxt;
	Datum	   *dict;
	int			ndict;
	/* current page */
	int32	   *def;
	int32	   *rep;
	int			nlev;
	int			lev_i;
	Datum	   *vals;
	int			nvals;
	int			val_i;
	int			cap_lev;
	int			cap_val;
	uint32	   *idx;
	int			cap_idx;
	uint8	   *ubuf;
	size_t		ubuf_cap;
	int64		next_row;
	int64		pages_skipped;
} PqLeafReader;

/* the entries of one row of a repeated leaf */
typedef struct PqRowBuf
{
	int			n;
	int			cap;
	int32	   *def;
	int32	   *rep;
	Datum	   *val;
} PqRowBuf;

extern void pq_reader_init(PqLeafReader *lr, PqFileMeta *fm, int leaf,
						   PqChunkMeta *cm, int64 rg_rows,
						   PqSegment *segs, int nsegs, bool indexed);
extern void pq_reader_skip_to(PqLeafReader *lr, int64 row);
extern void pq_reader_scalar(PqLeafReader *lr, Datum *val, bool *isnull);
extern void pq_reader_row(PqLeafReader *lr, PqRowBuf *rb);
extern Datum pq_build_array(PqFileMeta *fm, PqField *f, PqRowBuf *rb, bool *isnull);
extern Datum pq_build_json(PqFileMeta *fm, PqField *f, PqRowBuf *rbs, bool *isnull);
extern bool pq_decode_stat(PqTypeInfo *ti, const char *p, int len, Datum *out);
extern void pq_datum_to_json(StringInfo out, Oid typid, Datum d);

/* ----------------------------------------------------------------
 * Scan engine (pq_scan.c)
 * ----------------------------------------------------------------
 */
typedef enum PqQualKind
{
	PQQ_CMP,
	PQQ_IN,
	PQQ_ISNULL,
	PQQ_NOTNULL
} PqQualKind;

typedef struct PqQual
{
	AttrNumber	attno;
	PqQualKind	kind;
	int			strategy;		/* btree strategy for PQQ_CMP */
	Oid			cmp_proc;		/* btree comparison (column type, value type) */
	Oid			collation;
	bool		is_float;
	Oid			valtype;
	ExprState  *valexpr;		/* PQQ_CMP / PQQ_IN */
	/* run time */
	bool		ready;
	bool		value_null;
	Datum		value;
	int			nvals;
	Datum	   *vals;
	FmgrInfo	cmpfn;
} PqQual;

typedef struct PqScanCol
{
	AttrNumber	attno;
	char	   *name;
	Oid			typid;
	int32		typmod;
	/* bound per file */
	int			field;			/* -1: partition value or missing */
	int			part;			/* partition key index, -1 */
	Datum		part_value;
	bool		part_null;
	Oid			src_typid;		/* type of the decoded value */
	ExprState  *coerce;			/* NULL: no conversion needed */
	bool		filter_col;		/* referenced by the scan's filter */
	FmgrInfo	inproc;			/* for partition values */
	Oid			typioparam;
} PqScanCol;

/* shared state of a parallel scan */
typedef struct PqParallelState
{
	pg_atomic_uint64 next_unit;
	/* counters of the workers, for EXPLAIN ANALYZE */
	pg_atomic_uint64 c_files;
	pg_atomic_uint64 c_row_groups;
	pg_atomic_uint64 c_rg_stats;
	pg_atomic_uint64 c_rg_pages;
	pg_atomic_uint64 c_pages;
	pg_atomic_uint64 c_rows;
	pg_atomic_uint64 c_bytes;
	pg_atomic_uint64 c_requests;
	int			nlocs;
	int64		nunits;
	/* followed by int64 unit_start[nlocs + 1], then the serialized locations */
	char		data[FLEXIBLE_ARRAY_MEMBER];
} PqParallelState;

typedef struct PqScan
{
	MemoryContext cxt;			/* lives as long as the scan */
	MemoryContext file_cxt;		/* reset per file */
	MemoryContext rg_cxt;		/* reset per row group */
	MemoryContext row_cxt;		/* reset per row */
	TupleDesc	tupdesc;
	int			ncols;
	PqScanCol  *cols;			/* needed columns */
	List	   *locs;			/* PqLocation */
	int			nlocs;
	PqRemoteOpts *ro;
	PqQual	   *quals;
	int			nquals;
	ExprContext *econtext;		/* for qual values (caller's) */
	ExprContext *coerce_econtext;	/* for type conversions */
	bool		quals_ready;
	uint8	   *pageidx_buf;	/* page indexes of the current file */

	/* iteration */
	int			cur_loc;
	PqSource   *src;
	PqFileMeta *fm;
	int			cur_rg;
	bool		rg_active;
	int64		rg_rows;
	int			nreaders;
	PqLeafReader *readers;
	int		   *col_reader;		/* per col: first reader index or -1 */
	PqRowBuf   *rowbufs;		/* per reader */
	int64	   *sel;			/* selected row ranges (start,end) pairs */
	int			nsel;
	int			sel_i;
	int64		row;			/* next row within the row group */
	int64		range_end;

	/* parallel */
	PqParallelState *pstate;
	bool		published;
	int64	   *unit_start;
	int64		cur_unit_end;

	double		sample_prob;	/* ANALYZE: fraction of row groups read */

	/* late materialization: filter on the filter columns first */
	bool		(*filter) (void *arg, Datum *values, bool *nulls);
	Datum	   *init_values;	/* output array whose unread columns are NULL */
	void	   *filter_arg;

	PqScanCounters cnt;
} PqScan;

typedef struct PqScanEstimate
{
	double		total_rows;
	double		scan_rows;		/* rows in row groups not skipped */
	double		bytes;			/* compressed bytes of referenced columns */
	double		file_bytes;		/* compressed bytes of all columns */
	int			files_pruned;
	int			row_groups;
	int			rg_skipped;
} PqScanEstimate;

extern void pq_scan_estimate(PqScan *scan, PqScanEstimate *est);
extern char *pq_partition_type(List *locs, const char *key);
extern PqScan *pq_scan_begin(TupleDesc tupdesc, List *attnos, List *colnames,
							 List *locs, PqRemoteOpts *ro,
							 PqQual *quals, int nquals, ExprContext *econtext);
extern bool pq_scan_next(PqScan *scan, Datum *values, bool *nulls);
extern void pq_scan_rescan(PqScan *scan);
extern void pq_scan_end(PqScan *scan);
extern bool pq_qual_may_match(PqQual *q, bool have_minmax, Datum min, Datum max,
							  bool have_nulls, int64 null_count, int64 nvalues);
extern Size pq_parallel_size(PqScan *scan);
extern void pq_parallel_init(PqScan *scan, PqParallelState *ps);
extern List *pq_parallel_locations(PqParallelState *ps);
extern void pq_parallel_attach(PqScan *scan, PqParallelState *ps);
extern void pq_parallel_reset(PqParallelState *ps);
extern void pq_parallel_publish(PqScan *scan);
extern void pq_parallel_collect(PqParallelState *ps, PqScanCounters *cnt);
extern bool pq_enable_page_index;
extern bool pq_enable_pushdown;

#endif							/* PQ_INTERNAL_H */
