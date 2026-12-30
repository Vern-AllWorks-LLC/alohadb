/*-------------------------------------------------------------------------
 *
 * restapi_pgrst.h
 *	  Parse trees for the table REST API (/rest/v1).
 *
 *	  restapi_pgrst_parse.c turns the URL syntax (select=, filters, or=/and=
 *	  trees, order=, Prefer, Range) into these structures; it only uses
 *	  palloc and StringInfo so it can also be built standalone for fuzzing
 *	  (fuzz/pgrst_fuzz.c).  restapi_postgrest.c turns them into SQL.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/restapi_pgrst.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_PGRST_H
#define RESTAPI_PGRST_H

/* one "->key" / "->>key" step of a JSON path */
typedef struct PgrstJsonOp
{
	char	   *key;			/* key, or an integer index when is_index */
	bool		as_text;		/* ->> */
	bool		is_index;		/* key is an (optionally negative) integer */
} PgrstJsonOp;

/* a column, optionally followed by a JSON path */
typedef struct PgrstField
{
	char	   *name;
	int			njson;
	PgrstJsonOp *json;
} PgrstField;

typedef enum PgrstItemKind
{
	PGRST_ITEM_STAR,			/* * */
	PGRST_ITEM_COLUMN,			/* [alias:]col[->path][::cast][.agg()][::cast] */
	PGRST_ITEM_COUNT,			/* [alias:]count()[::cast] */
	PGRST_ITEM_EMBED,			/* [alias:]rel[!hint][!inner|!left](items) */
	PGRST_ITEM_SPREAD			/* ...rel[!hint](items) */
} PgrstItemKind;

typedef enum PgrstJoin
{
	PGRST_JOIN_DEFAULT,
	PGRST_JOIN_INNER,
	PGRST_JOIN_LEFT
} PgrstJoin;

typedef struct PgrstItem
{
	PgrstItemKind kind;
	char	   *alias;			/* NULL if none */
	/* COLUMN */
	PgrstField	field;
	char	   *cast;			/* type name or NULL */
	char	   *agg;			/* sum, avg, min, max, count or NULL */
	char	   *agg_cast;		/* cast of the aggregate's result */
	bool		implicit_count; /* "rel(count)": count() without the parentheses */
	/* EMBED / SPREAD */
	char	   *rel;
	char	   *hint;			/* !hint (not inner/left), or NULL */
	PgrstJoin	join;
	int			nitems;
	struct PgrstItem *items;
} PgrstItem;

typedef enum PgrstOp
{
	PGRST_OP_EQ,
	PGRST_OP_NEQ,
	PGRST_OP_GT,
	PGRST_OP_GTE,
	PGRST_OP_LT,
	PGRST_OP_LTE,
	PGRST_OP_LIKE,
	PGRST_OP_ILIKE,
	PGRST_OP_MATCH,
	PGRST_OP_IMATCH,
	PGRST_OP_IN,
	PGRST_OP_IS,
	PGRST_OP_ISDISTINCT,
	PGRST_OP_FTS,
	PGRST_OP_PLFTS,
	PGRST_OP_PHFTS,
	PGRST_OP_WFTS,
	PGRST_OP_CS,
	PGRST_OP_CD,
	PGRST_OP_OV,
	PGRST_OP_SL,
	PGRST_OP_SR,
	PGRST_OP_NXR,
	PGRST_OP_NXL,
	PGRST_OP_ADJ
} PgrstOp;

typedef enum PgrstQuant
{
	PGRST_QUANT_NONE,
	PGRST_QUANT_ANY,
	PGRST_QUANT_ALL
} PgrstQuant;

typedef enum PgrstIsValue
{
	PGRST_IS_NULL,
	PGRST_IS_NOT_NULL,			/* only produced internally */
	PGRST_IS_TRUE,
	PGRST_IS_FALSE,
	PGRST_IS_UNKNOWN
} PgrstIsValue;

/* "[not.]op[(modifier)].value" applied to a field */
typedef struct PgrstFilter
{
	PgrstField	field;
	bool		negate;
	PgrstOp		op;
	PgrstQuant	quant;			/* eq(any).{...} */
	char	   *config;			/* fts(config) */
	char	   *value;			/* operand; for IN a PostgreSQL array
								 * literal; NULL for IS */
	PgrstIsValue isval;			/* for IS */
} PgrstFilter;

typedef enum PgrstCondKind
{
	PGRST_COND_FILTER,
	PGRST_COND_AND,
	PGRST_COND_OR
} PgrstCondKind;

typedef struct PgrstCond
{
	PgrstCondKind kind;
	bool		negate;			/* for AND / OR (filters carry their own) */
	PgrstFilter filter;
	int			nchildren;
	struct PgrstCond *children;
} PgrstCond;

typedef struct PgrstOrder
{
	PgrstField	field;
	bool		desc;
	int			nulls;			/* 0 default, 1 first, 2 last */
} PgrstOrder;

/* query string parameter, decoded */
typedef struct PgrstParam
{
	char	   *key;
	char	   *value;
	bool		used;
} PgrstParam;

/* a key split into embed path and the final segment */
typedef struct PgrstKey
{
	int			npath;
	char	  **path;			/* embed names / aliases */
	char	   *last;			/* final segment, raw (field text or keyword) */
} PgrstKey;

typedef struct PgrstPrefer
{
	int			ret;			/* 0 none, 1 minimal, 2 headers-only, 3 representation */
	int			count;			/* 0 none, 1 exact, 2 planned, 3 estimated */
	int			resolution;		/* 0 none, 1 merge-duplicates, 2 ignore-duplicates */
	bool		missing_default;
	bool		params_single;
	int			tx;				/* 0 none, 1 commit, 2 rollback */
	bool		strict;			/* handling=strict */
	long		max_affected;	/* -1 none */
	char	   *timezone;		/* timezone=..., or NULL */
	char	   *invalid;		/* first unknown preference (for strict) */
} PgrstPrefer;

/* parsers: return false and set *err (palloc'd message) on syntax errors */
extern bool pgrst_parse_query_string(const char *qs, PgrstParam **params, int *nparams,
									 char **err);
extern bool pgrst_url_decode(const char *in, int len, bool plus_space, char **out);
extern bool pgrst_parse_select(const char *s, PgrstItem **items, int *nitems, char **err);
extern bool pgrst_parse_field(const char *s, PgrstField *field, char **err);
extern bool pgrst_parse_filter(const char *s, PgrstFilter *f, char **err);
extern bool pgrst_parse_logic(const char *s, bool is_and, bool negate, PgrstCond *cond,
							  char **err);
extern bool pgrst_parse_order(const char *s, PgrstOrder **orders, int *norders, char **err);
extern bool pgrst_parse_key(const char *s, PgrstKey *key, char **err);
extern bool pgrst_parse_columns(const char *s, char ***cols, int *ncols, char **err);
extern bool pgrst_parse_int(const char *s, long *val);
extern void pgrst_parse_prefer(const char *s, PgrstPrefer *p);
extern bool pgrst_parse_range(const char *s, long *offset, long *limit);
extern bool pgrst_valid_cast(const char *s);
extern const char *pgrst_op_name(PgrstOp op);

#endif							/* RESTAPI_PGRST_H */
