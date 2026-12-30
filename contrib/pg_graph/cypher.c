/*-------------------------------------------------------------------------
 *
 * cypher.c
 *	  OpenCypher subset for pg_graph.
 *
 *	  graph_cypher(graph, query, params, as_of) parses a Cypher query with a
 *	  hand-written recursive-descent parser and translates it into one SQL
 *	  statement over the vertex and edge tables registered for the graph in
 *	  the pg_graph catalog.  The statement is executed through SPI as the
 *	  calling user (table privileges and RLS apply) and every result row is
 *	  returned as a jsonb object keyed by the RETURN aliases.
 *	  graph_cypher_sql() returns the generated SQL instead.  Both are
 *	  read-only; graph_cypher_exec() also runs write clauses (see "Write
 *	  execution" below).  Named paths are jsonb objects
 *	  {"nodes": [...], "relationships": [...]}; shortestPath() and
 *	  allShortestPaths() call the C helper _graph_cypher_shortest().
 *	  CALL proc(args) YIELD ... maps a fixed set of procedures onto the
 *	  pg_graph algorithm functions and the graph catalog (see "CALL
 *	  procedures"); FOREACH runs write clauses per list element in
 *	  graph_cypher_exec().
 *
 *	  Value model: every Cypher value is a jsonb value in the generated SQL,
 *	  Cypher null is SQL NULL.  Nodes are rows (id bigint, label text,
 *	  props jsonb) of a UNION ALL over the vertex label tables; relationships
 *	  are rows (eid text, type text, s, d, sid, did bigint, props jsonb) of a
 *	  UNION ALL over the edge label tables, where (s, d) is the traversal
 *	  orientation and (sid, did) the stored one.  Undirected edge labels are
 *	  emitted in both orientations.  Variable-length relationships use a
 *	  recursive CTE inside a LATERAL subquery, seeded with the left node,
 *	  bounded by the hop limit and never repeating a relationship (Cypher's
 *	  relationship-isomorphism semantics), so it terminates on cyclic graphs.
 *
 *	  Safety: query parameters are only ever referenced as $1->'name' (the
 *	  params jsonb is the single bound parameter $1, as_of is $2); literals
 *	  are emitted as quoted jsonb constants; table and column names come from
 *	  the catalog (regclass output / quote_identifier) and labels are
 *	  validated against the catalog before being quoted as literals.  User
 *	  variable names never appear in the SQL (aliases are generated).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_graph/cypher.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_type.h"
#include "commands/extension.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "nodes/pg_list.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/formatting.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/timestamp.h"
#include "utils/tuplestore.h"

#include "pg_graph.h"

PG_FUNCTION_INFO_V1(graph_cypher);
PG_FUNCTION_INFO_V1(graph_cypher_sql);
PG_FUNCTION_INFO_V1(graph_cypher_exec);
PG_FUNCTION_INFO_V1(graph_cypher_shortest);

/* ----------------------------------------------------------------
 * Data structures
 * ----------------------------------------------------------------
 */
typedef enum TokType
{
	TK_EOF,
	TK_IDENT,
	TK_INT,
	TK_FLOAT,
	TK_STRING,
	TK_PARAM,
	TK_OP
} TokType;

typedef struct Tok
{
	TokType		type;
	char	   *s;				/* identifier / string value / operator */
	int			pos;			/* byte offset of first character */
	int			end;			/* byte offset after last character */
	bool		quoted;			/* backtick-quoted identifier */
} Tok;

/* column of a label table (loaded on demand, for write clauses) */
typedef struct ColInfo
{
	char	   *name;
	bool		hasdef;			/* default, identity or generated */
	bool		noassign;		/* generated or GENERATED ALWAYS identity */
} ColInfo;

typedef struct VLabel
{
	char	   *label;
	char	   *tbl;			/* regclass output, already quoted */
	char	   *key;
	List	   *cols;			/* ColInfo*, see label_cols() */
	bool		cols_loaded;
} VLabel;

typedef struct ELabel
{
	char	   *label;
	char	   *tbl;
	char	   *src;
	char	   *dst;
	char	   *src_label;		/* vertex label of src / dst */
	char	   *dst_label;
	char	   *vf;				/* NULL if none */
	char	   *vt;
	bool		directed;
	bool		enforced;
	bool		cascade;		/* FKs are ON DELETE CASCADE */
	List	   *cols;
	bool		cols_loaded;
} ELabel;

typedef enum ExprKind
{
	EK_LIT,						/* str = SQL jsonb expression */
	EK_NULL,
	EK_PARAM,					/* str = name */
	EK_VAR,						/* str = name */
	EK_PROP,					/* a.str */
	EK_INDEX,					/* a[b] */
	EK_HASLABEL,				/* a:labels (args = list of char*) */
	EK_LIST,
	EK_MAP,
	EK_BIN,						/* str = operator */
	EK_UN,						/* str = operator ("-", "NOT") */
	EK_ISNULL,					/* flag = IS NOT NULL */
	EK_FUNC,					/* str = lower-cased name, flag = DISTINCT */
	EK_COUNTSTAR,
	EK_CASE,					/* a = operand, args = whens, keys = thens, b = else */
	EK_LISTCOMP					/* [str IN a WHERE b | linitial(args)] */
} ExprKind;

typedef struct CyExpr
{
	ExprKind	kind;
	int			pos;
	char	   *str;
	List	   *args;
	List	   *keys;
	struct CyExpr *a;
	struct CyExpr *b;
	bool		flag;
} CyExpr;

typedef struct NodePat
{
	char	   *var;
	List	   *labels;			/* char* */
	List	   *pkeys;			/* char* */
	List	   *pvals;			/* CyExpr* */
	int			pos;
} NodePat;

#define DIR_OUT 0
#define DIR_IN 1
#define DIR_BOTH 2

typedef struct RelPat
{
	char	   *var;
	List	   *types;
	List	   *pkeys;
	List	   *pvals;
	int			dir;
	bool		varlen;
	int			minh;
	int			maxh;
	int			pos;
} RelPat;

#define SP_NONE 0
#define SP_SHORTEST 1
#define SP_ALL 2

typedef struct PathPat
{
	List	   *nodes;
	List	   *rels;
	char	   *pvar;			/* named path variable, or NULL */
	int			shortest;		/* SP_* */
	int			pos;
} PathPat;

typedef struct ProjItem
{
	CyExpr	   *e;
	char	   *alias;
	int			pos;
} ProjItem;

typedef struct SortItem
{
	CyExpr	   *e;
	bool		desc;
} SortItem;

typedef struct Projection
{
	bool		distinct;
	bool		star;
	List	   *items;
	List	   *order;
	CyExpr	   *skip;
	CyExpr	   *limit;
	int			pos;
} Projection;

typedef enum ClauseKind
{
	CK_MATCH,
	CK_WITH,
	CK_UNWIND,
	CK_RETURN,
	CK_CREATE,
	CK_MERGE,
	CK_SET,
	CK_REMOVE,
	CK_DELETE,
	CK_FOREACH,
	CK_CALL
} ClauseKind;

typedef enum SetKind
{
	SI_PROP,					/* var.prop = e */
	SI_MERGE,					/* var += e */
	SI_REPLACE,					/* var = e */
	SI_REMOVE					/* REMOVE var.prop */
} SetKind;

typedef struct SetItem
{
	SetKind		kind;
	char	   *var;
	char	   *prop;
	CyExpr	   *e;
	int			pos;
} SetItem;

/* CALL ... YIELD name [AS alias] */
typedef struct YieldItem
{
	char	   *name;
	char	   *alias;
	int			pos;
} YieldItem;

typedef struct Clause
{
	ClauseKind	kind;
	bool		optional;
	List	   *patterns;
	CyExpr	   *where;
	Projection *proj;
	CyExpr	   *expr;
	char	   *var;
	List	   *items;			/* SetItem*: SET, REMOVE */
	List	   *on_create;		/* SetItem*: MERGE ... ON CREATE SET */
	List	   *on_match;		/* SetItem*: MERGE ... ON MATCH SET */
	List	   *exprs;			/* CyExpr*: DELETE; CALL arguments */
	bool		detach;
	List	   *body;			/* Clause*: FOREACH (var IN expr | body) */
	char	   *proc;			/* CALL: procedure name */
	List	   *yields;			/* YieldItem*: CALL ... YIELD (NIL = all) */
	int			pos;
} Clause;

typedef enum VarKind
{
	VK_NODE,
	VK_REL,
	VK_VALUE
} VarKind;

typedef struct CVar
{
	char	   *name;
	VarKind		kind;
	/* node: id, label, props; rel: id(=eid), label(=type), props, start, end */
	char	   *id;
	char	   *label;
	char	   *props;
	char	   *start;
	char	   *end;
	/* value */
	char	   *expr;
	char	   *eids;			/* text[] of a variable-length relationship */
	bool		ispath;			/* value is a path {"nodes", "relationships"} */
} CVar;

typedef struct Stage
{
	List	   *from;			/* char* FROM items (comma separated) */
	List	   *where;			/* char* conditions (ANDed) */
	List	   *vars;			/* CVar* */
} Stage;

typedef struct CExp
{
	char	   *sql;
	bool		isbool;
} CExp;

/* how write clauses are treated by the parser */
#define CY_READONLY 0			/* graph_cypher(): rejected */
#define CY_EXEC 1				/* graph_cypher_exec(): allowed */
#define CY_EXEC_UNION 2			/* graph_cypher_exec() UNION part: rejected */

typedef struct CyCounters
{
	int64		nodes_created;
	int64		nodes_deleted;
	int64		rels_created;
	int64		rels_deleted;
	int64		props_set;
} CyCounters;

typedef struct CyCtx
{
	const char *query;
	const char *graph;
	const char *schema;
	Jsonb	   *params;
	Tok		   *toks;
	int			ntoks;
	int			cur;
	List	   *vlabels;
	List	   *elabels;
	int			seq;
	bool		in_agg;
	bool		allow_agg;
	List	   *ret_aliases;	/* of the last RETURN (for UNION checks) */
	int			mode;			/* CY_* */
	bool		sp_checked;		/* shortestPath helper presence verified */
	bool		v13_checked;	/* pg_graph 1.3 helpers presence verified */
	/* write execution state (graph_cypher_exec) */
	CyCounters	counters;
	HTAB	   *entmap;			/* EntKey -> latest entity JSON */
	List	   *plans;			/* PlanEnt* cache */
} CyCtx;

/* ----------------------------------------------------------------
 * Errors
 * ----------------------------------------------------------------
 */
static int
char_pos(CyCtx *cx, int bytepos)
{
	if (bytepos < 0)
		bytepos = 0;
	return pg_mbstrlen_with_len(cx->query, bytepos) + 1;
}

pg_noreturn static void
cy_error(CyCtx *cx, int code, int pos, const char *fmt,...) pg_attribute_printf(4, 5);

pg_noreturn static void
cy_error(CyCtx *cx, int code, int pos, const char *fmt,...)
{
	StringInfoData buf;

	initStringInfo(&buf);
	for (;;)
	{
		va_list		args;
		int			needed;

		va_start(args, fmt);
		needed = appendStringInfoVA(&buf, fmt, args);
		va_end(args);
		if (needed == 0)
			break;
		enlargeStringInfo(&buf, needed);
	}
	ereport(ERROR,
			(errcode(code),
			 errmsg("Cypher error at position %d: %s", char_pos(cx, pos), buf.data)));
	pg_unreachable();
}

/* ----------------------------------------------------------------
 * Lexer
 * ----------------------------------------------------------------
 */
static bool
ident_start(unsigned char c)
{
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c >= 0x80;
}

static bool
ident_char(unsigned char c)
{
	return ident_start(c) || (c >= '0' && c <= '9');
}

static void
lex(CyCtx *cx)
{
	const char *q = cx->query;
	int			len = strlen(q);
	int			i = 0;
	int			alloc = 64;
	int			n = 0;
	Tok		   *toks = palloc(sizeof(Tok) * alloc);

	for (;;)
	{
		Tok			t;
		unsigned char c;

		/* skip whitespace and comments */
		while (i < len)
		{
			if (isspace((unsigned char) q[i]))
				i++;
			else if (q[i] == '/' && i + 1 < len && q[i + 1] == '/')
			{
				while (i < len && q[i] != '\n')
					i++;
			}
			else if (q[i] == '/' && i + 1 < len && q[i + 1] == '*')
			{
				int			start = i;

				i += 2;
				while (i + 1 < len && !(q[i] == '*' && q[i + 1] == '/'))
					i++;
				if (i + 1 >= len)
					cy_error(cx, ERRCODE_SYNTAX_ERROR, start, "unterminated comment");
				i += 2;
			}
			else
				break;
		}
		if (n + 1 >= alloc)
		{
			alloc *= 2;
			toks = repalloc(toks, sizeof(Tok) * alloc);
		}
		memset(&t, 0, sizeof(t));
		t.pos = i;
		if (i >= len)
		{
			t.type = TK_EOF;
			t.s = "end of query";
			t.end = i;
			toks[n++] = t;
			break;
		}
		c = (unsigned char) q[i];
		if (ident_start(c))
		{
			int			s = i;

			while (i < len && ident_char((unsigned char) q[i]))
				i++;
			t.type = TK_IDENT;
			t.s = pnstrdup(q + s, i - s);
		}
		else if (c == '`')
		{
			StringInfoData b;

			initStringInfo(&b);
			i++;
			for (;;)
			{
				if (i >= len)
					cy_error(cx, ERRCODE_SYNTAX_ERROR, t.pos, "unterminated quoted identifier");
				if (q[i] == '`')
				{
					if (i + 1 < len && q[i + 1] == '`')
					{
						appendStringInfoChar(&b, '`');
						i += 2;
						continue;
					}
					i++;
					break;
				}
				appendStringInfoChar(&b, q[i++]);
			}
			if (b.len == 0)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, t.pos, "empty quoted identifier");
			t.type = TK_IDENT;
			t.quoted = true;
			t.s = b.data;
		}
		else if (c >= '0' && c <= '9')
		{
			int			s = i;
			bool		isfloat = false;

			while (i < len && isdigit((unsigned char) q[i]))
				i++;
			if (q[s] == '0' && i - s > 1)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, s, "invalid number \"%s\"",
						 pnstrdup(q + s, i - s));
			if (i + 1 < len && q[i] == '.' && isdigit((unsigned char) q[i + 1]))
			{
				isfloat = true;
				i++;
				while (i < len && isdigit((unsigned char) q[i]))
					i++;
			}
			if (i < len && (q[i] == 'e' || q[i] == 'E'))
			{
				int			j = i + 1;

				if (j < len && (q[j] == '+' || q[j] == '-'))
					j++;
				if (j < len && isdigit((unsigned char) q[j]))
				{
					isfloat = true;
					i = j;
					while (i < len && isdigit((unsigned char) q[i]))
						i++;
				}
			}
			if (i < len && ident_start((unsigned char) q[i]))
				cy_error(cx, ERRCODE_SYNTAX_ERROR, s, "invalid number");
			t.type = isfloat ? TK_FLOAT : TK_INT;
			t.s = pnstrdup(q + s, i - s);
		}
		else if (c == '\'' || c == '"')
		{
			StringInfoData b;
			char		quote = c;

			initStringInfo(&b);
			i++;
			for (;;)
			{
				if (i >= len)
					cy_error(cx, ERRCODE_SYNTAX_ERROR, t.pos, "unterminated string literal");
				if (q[i] == quote)
				{
					i++;
					break;
				}
				if (q[i] == '\\')
				{
					char		e;

					if (i + 1 >= len)
						cy_error(cx, ERRCODE_SYNTAX_ERROR, i, "unterminated string literal");
					e = q[i + 1];
					i += 2;
					switch (e)
					{
						case 'n':
							appendStringInfoChar(&b, '\n');
							break;
						case 't':
							appendStringInfoChar(&b, '\t');
							break;
						case 'r':
							appendStringInfoChar(&b, '\r');
							break;
						case 'b':
							appendStringInfoChar(&b, '\b');
							break;
						case 'f':
							appendStringInfoChar(&b, '\f');
							break;
						case '\\':
						case '\'':
						case '"':
						case '/':
							appendStringInfoChar(&b, e);
							break;
						case 'u':
							{
								pg_wchar	cp = 0;
								int			k;
								unsigned char buf[MAX_UNICODE_EQUIVALENT_STRING + 1];

								for (k = 0; k < 4; k++)
								{
									char		h = (i < len) ? q[i] : '\0';

									if (!isxdigit((unsigned char) h))
										cy_error(cx, ERRCODE_SYNTAX_ERROR, i,
												 "invalid \\u escape in string literal");
									cp = cp * 16 + (isdigit((unsigned char) h) ? h - '0' :
													(pg_tolower((unsigned char) h) - 'a' + 10));
									i++;
								}
								if (cp == 0)
									cy_error(cx, ERRCODE_SYNTAX_ERROR, i,
											 "\\u0000 is not allowed in string literals");
								memset(buf, 0, sizeof(buf));
								pg_unicode_to_server(cp, buf);
								appendStringInfoString(&b, (char *) buf);
								break;
							}
						default:
							cy_error(cx, ERRCODE_SYNTAX_ERROR, i - 2,
									 "invalid escape sequence \"\\%c\"", e);
					}
					continue;
				}
				appendStringInfoChar(&b, q[i++]);
			}
			t.type = TK_STRING;
			t.s = b.data;
		}
		else if (c == '$')
		{
			i++;
			if (i < len && q[i] == '`')
			{
				int			s = ++i;

				while (i < len && q[i] != '`')
					i++;
				if (i >= len || i == s)
					cy_error(cx, ERRCODE_SYNTAX_ERROR, t.pos, "invalid parameter name");
				t.s = pnstrdup(q + s, i - s);
				i++;
			}
			else
			{
				int			s = i;

				while (i < len && ident_char((unsigned char) q[i]))
					i++;
				if (i == s)
					cy_error(cx, ERRCODE_SYNTAX_ERROR, t.pos, "invalid parameter name");
				t.s = pnstrdup(q + s, i - s);
			}
			t.type = TK_PARAM;
		}
		else
		{
			static const char *const ops2[] = {"<=", ">=", "<>", "!=", "=~", "..", NULL};
			const char *const *o;

			t.type = TK_OP;
			for (o = ops2; *o; o++)
			{
				if (i + 1 < len && q[i] == (*o)[0] && q[i + 1] == (*o)[1])
				{
					t.s = pstrdup(*o);
					i += 2;
					break;
				}
			}
			if (*o == NULL)
			{
				if (strchr("()[]{},.:|-+*/%^<>=;", c) == NULL)
					cy_error(cx, ERRCODE_SYNTAX_ERROR, i, "unexpected character \"%c\"", c);
				t.s = pnstrdup(q + i, 1);
				i++;
			}
		}
		t.end = i;
		toks[n++] = t;
	}
	cx->toks = toks;
	cx->ntoks = n;
	cx->cur = 0;
}

/* ----------------------------------------------------------------
 * Parser helpers
 * ----------------------------------------------------------------
 */
static Tok *
peek(CyCtx *cx)
{
	return &cx->toks[cx->cur];
}

static Tok *
peekn(CyCtx *cx, int k)
{
	int			i = cx->cur + k;

	if (i >= cx->ntoks)
		i = cx->ntoks - 1;
	return &cx->toks[i];
}

static Tok *
advance(CyCtx *cx)
{
	Tok		   *t = &cx->toks[cx->cur];

	if (t->type != TK_EOF)
		cx->cur++;
	return t;
}

static bool
tok_is_op(Tok *t, const char *op)
{
	return t->type == TK_OP && strcmp(t->s, op) == 0;
}

static bool
tok_is_kw(Tok *t, const char *kw)
{
	return t->type == TK_IDENT && !t->quoted && pg_strcasecmp(t->s, kw) == 0;
}

static bool
accept_op(CyCtx *cx, const char *op)
{
	if (tok_is_op(peek(cx), op))
	{
		advance(cx);
		return true;
	}
	return false;
}

static bool
accept_kw(CyCtx *cx, const char *kw)
{
	if (tok_is_kw(peek(cx), kw))
	{
		advance(cx);
		return true;
	}
	return false;
}

static const char *
tok_desc(Tok *t)
{
	if (t->type == TK_EOF)
		return "end of query";
	if (t->type == TK_STRING)
		return psprintf("'%s'", t->s);
	if (t->type == TK_PARAM)
		return psprintf("$%s", t->s);
	return psprintf("\"%s\"", t->s);
}

pg_noreturn static void
syntax_error(CyCtx *cx, const char *expected)
{
	Tok		   *t = peek(cx);

	cy_error(cx, ERRCODE_SYNTAX_ERROR, t->pos, "syntax error: expected %s, found %s",
			 expected, tok_desc(t));
}

static void
expect_op(CyCtx *cx, const char *op)
{
	if (!accept_op(cx, op))
		syntax_error(cx, psprintf("\"%s\"", op));
}

static void
expect_kw(CyCtx *cx, const char *kw)
{
	if (!accept_kw(cx, kw))
		syntax_error(cx, kw);
}

/* any identifier, keywords included (labels, property keys) */
static char *
expect_name(CyCtx *cx, const char *what)
{
	Tok		   *t = peek(cx);

	if (t->type != TK_IDENT)
		syntax_error(cx, what);
	advance(cx);
	return t->s;
}

static const char *const reserved_words[] = {
	"MATCH", "OPTIONAL", "WHERE", "RETURN", "WITH", "AS", "DISTINCT", "ORDER",
	"BY", "SKIP", "LIMIT", "AND", "OR", "XOR", "NOT", "IS", "NULL", "TRUE",
	"FALSE", "IN", "STARTS", "ENDS", "CONTAINS", "UNWIND", "CASE", "WHEN",
	"THEN", "ELSE", "END", "UNION", "ALL", "CREATE", "MERGE", "SET", "DELETE",
	"DETACH", "REMOVE", "CALL", "FOREACH", "LOAD", "YIELD", "ASC", "DESC",
	"ASCENDING", "DESCENDING", NULL
};

static bool
is_reserved(Tok *t)
{
	const char *const *w;

	if (t->type != TK_IDENT || t->quoted)
		return false;
	for (w = reserved_words; *w; w++)
		if (pg_strcasecmp(t->s, *w) == 0)
			return true;
	return false;
}

/* variable name: identifier that is not a reserved word */
static char *
expect_var(CyCtx *cx)
{
	Tok		   *t = peek(cx);

	if (t->type != TK_IDENT || is_reserved(t))
		syntax_error(cx, "variable name");
	advance(cx);
	return t->s;
}

static CyExpr *
mkexpr(ExprKind k, int pos)
{
	CyExpr	   *e = palloc0(sizeof(CyExpr));

	e->kind = k;
	e->pos = pos;
	return e;
}

static char *
json_string_literal(const char *s)
{
	StringInfoData b;

	initStringInfo(&b);
	escape_json(&b, s);
	return psprintf("%s::pg_catalog.jsonb", quote_literal_cstr(b.data));
}

/* ----------------------------------------------------------------
 * Expression parser
 * ----------------------------------------------------------------
 */
static CyExpr *parse_expr(CyCtx *cx);

static bool
write_clause_kw(Tok *t)
{
	return tok_is_kw(t, "CREATE") || tok_is_kw(t, "MERGE") || tok_is_kw(t, "SET") ||
		tok_is_kw(t, "DELETE") || tok_is_kw(t, "DETACH") || tok_is_kw(t, "REMOVE") ||
		tok_is_kw(t, "FOREACH") || tok_is_kw(t, "LOAD");
}

static void
parse_map_entries(CyCtx *cx, List **keys, List **vals)
{
	expect_op(cx, "{");
	if (accept_op(cx, "}"))
		return;
	for (;;)
	{
		Tok		   *t = peek(cx);
		char	   *k;
		ListCell   *lc;

		if (t->type == TK_STRING)
		{
			advance(cx);
			k = t->s;
		}
		else
			k = expect_name(cx, "property key");
		foreach(lc, *keys)
			if (strcmp((char *) lfirst(lc), k) == 0)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, t->pos, "duplicate map key \"%s\"", k);
		expect_op(cx, ":");
		*keys = lappend(*keys, k);
		*vals = lappend(*vals, parse_expr(cx));
		if (accept_op(cx, "}"))
			break;
		expect_op(cx, ",");
	}
}

static CyExpr *
parse_atom(CyCtx *cx)
{
	Tok		   *t = peek(cx);
	CyExpr	   *e;

	switch (t->type)
	{
		case TK_INT:
		case TK_FLOAT:
			advance(cx);
			e = mkexpr(EK_LIT, t->pos);
			e->str = psprintf("'%s'::pg_catalog.jsonb", t->s);
			return e;
		case TK_STRING:
			advance(cx);
			e = mkexpr(EK_LIT, t->pos);
			e->str = json_string_literal(t->s);
			return e;
		case TK_PARAM:
			advance(cx);
			e = mkexpr(EK_PARAM, t->pos);
			e->str = t->s;
			return e;
		case TK_EOF:
			syntax_error(cx, "expression");
		case TK_OP:
			if (tok_is_op(t, "("))
			{
				advance(cx);
				e = parse_expr(cx);
				expect_op(cx, ")");
				if ((tok_is_op(peek(cx), "-") &&
					 (tok_is_op(peekn(cx, 1), "-") || tok_is_op(peekn(cx, 1), "["))) ||
					(tok_is_op(peek(cx), "<") && tok_is_op(peekn(cx, 1), "-")))
					cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos,
							 "pattern expressions are not supported in expressions");
				return e;
			}
			if (tok_is_op(t, "["))
			{
				advance(cx);
				if (peek(cx)->type == TK_IDENT && !is_reserved(peek(cx)) &&
					tok_is_kw(peekn(cx, 1), "IN"))
				{
					/* list comprehension */
					e = mkexpr(EK_LISTCOMP, t->pos);
					e->str = expect_var(cx);
					expect_kw(cx, "IN");
					e->a = parse_expr(cx);
					if (accept_kw(cx, "WHERE"))
						e->b = parse_expr(cx);
					if (accept_op(cx, "|"))
						e->args = list_make1(parse_expr(cx));
					expect_op(cx, "]");
					return e;
				}
				e = mkexpr(EK_LIST, t->pos);
				if (accept_op(cx, "]"))
					return e;
				for (;;)
				{
					e->args = lappend(e->args, parse_expr(cx));
					if (accept_op(cx, "]"))
						break;
					expect_op(cx, ",");
				}
				return e;
			}
			if (tok_is_op(t, "{"))
			{
				e = mkexpr(EK_MAP, t->pos);
				parse_map_entries(cx, &e->keys, &e->args);
				return e;
			}
			syntax_error(cx, "expression");
		case TK_IDENT:
			break;
	}

	/* identifiers: literals, CASE, function calls, variables */
	if (!t->quoted)
	{
		if (tok_is_kw(t, "NULL"))
		{
			advance(cx);
			return mkexpr(EK_NULL, t->pos);
		}
		if (tok_is_kw(t, "TRUE") || tok_is_kw(t, "FALSE"))
		{
			advance(cx);
			e = mkexpr(EK_LIT, t->pos);
			e->str = tok_is_kw(t, "TRUE") ? "'true'::pg_catalog.jsonb" : "'false'::pg_catalog.jsonb";
			return e;
		}
		if (tok_is_kw(t, "CASE"))
		{
			advance(cx);
			e = mkexpr(EK_CASE, t->pos);
			if (!tok_is_kw(peek(cx), "WHEN"))
				e->a = parse_expr(cx);
			while (accept_kw(cx, "WHEN"))
			{
				e->args = lappend(e->args, parse_expr(cx));
				expect_kw(cx, "THEN");
				e->keys = lappend(e->keys, parse_expr(cx));
			}
			if (e->args == NIL)
				syntax_error(cx, "WHEN");
			if (accept_kw(cx, "ELSE"))
				e->b = parse_expr(cx);
			expect_kw(cx, "END");
			return e;
		}
		if ((tok_is_kw(t, "EXISTS") || tok_is_kw(t, "COUNT")) && tok_is_op(peekn(cx, 1), "{"))
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos,
					 "subquery expressions (%s { ... }) are not supported", t->s);
	}
	if (tok_is_op(peekn(cx, 1), "("))
	{
		advance(cx);
		advance(cx);
		if (!t->quoted && pg_strcasecmp(t->s, "count") == 0 && tok_is_op(peek(cx), "*"))
		{
			advance(cx);
			expect_op(cx, ")");
			return mkexpr(EK_COUNTSTAR, t->pos);
		}
		e = mkexpr(EK_FUNC, t->pos);
		e->str = asc_tolower(t->s, strlen(t->s));
		if (accept_kw(cx, "DISTINCT"))
			e->flag = true;
		if (!accept_op(cx, ")"))
		{
			for (;;)
			{
				e->args = lappend(e->args, parse_expr(cx));
				if (accept_op(cx, ")"))
					break;
				expect_op(cx, ",");
			}
		}
		return e;
	}
	if (is_reserved(t))
		syntax_error(cx, "expression");
	advance(cx);
	e = mkexpr(EK_VAR, t->pos);
	e->str = t->s;
	return e;
}

static CyExpr *
parse_postfix(CyCtx *cx)
{
	CyExpr	   *e = parse_atom(cx);

	for (;;)
	{
		Tok		   *t = peek(cx);

		if (tok_is_op(t, "."))
		{
			CyExpr	   *p;

			advance(cx);
			p = mkexpr(EK_PROP, t->pos);
			p->a = e;
			p->str = expect_name(cx, "property name");
			e = p;
		}
		else if (tok_is_op(t, "["))
		{
			CyExpr	   *p;

			advance(cx);
			if (tok_is_op(peek(cx), ".."))
				cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos, "list slices are not supported");
			p = mkexpr(EK_INDEX, t->pos);
			p->a = e;
			p->b = parse_expr(cx);
			if (tok_is_op(peek(cx), ".."))
				cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos, "list slices are not supported");
			expect_op(cx, "]");
			e = p;
		}
		else if (tok_is_op(t, ":") && e->kind == EK_VAR)
		{
			CyExpr	   *p = mkexpr(EK_HASLABEL, t->pos);

			p->a = e;
			while (accept_op(cx, ":"))
				p->args = lappend(p->args, expect_name(cx, "label"));
			e = p;
		}
		else
			return e;
	}
}

static CyExpr *
parse_unary(CyCtx *cx)
{
	Tok		   *t = peek(cx);

	if (tok_is_op(t, "-"))
	{
		CyExpr	   *e;

		advance(cx);
		e = mkexpr(EK_UN, t->pos);
		e->str = "-";
		e->a = parse_unary(cx);
		return e;
	}
	if (tok_is_op(t, "+"))
	{
		advance(cx);
		return parse_unary(cx);
	}
	return parse_postfix(cx);
}

static CyExpr *
mkbin(const char *op, CyExpr *a, CyExpr *b, int pos)
{
	CyExpr	   *e = mkexpr(EK_BIN, pos);

	e->str = (char *) op;
	e->a = a;
	e->b = b;
	return e;
}

static CyExpr *
parse_power(CyCtx *cx)
{
	CyExpr	   *e = parse_unary(cx);

	while (tok_is_op(peek(cx), "^"))
	{
		Tok		   *t = advance(cx);

		e = mkbin("^", e, parse_unary(cx), t->pos);
	}
	return e;
}

static CyExpr *
parse_mul(CyCtx *cx)
{
	CyExpr	   *e = parse_power(cx);

	for (;;)
	{
		Tok		   *t = peek(cx);

		if (tok_is_op(t, "*") || tok_is_op(t, "/") || tok_is_op(t, "%"))
		{
			advance(cx);
			e = mkbin(t->s, e, parse_power(cx), t->pos);
		}
		else
			return e;
	}
}

static CyExpr *
parse_add(CyCtx *cx)
{
	CyExpr	   *e = parse_mul(cx);

	for (;;)
	{
		Tok		   *t = peek(cx);

		if (tok_is_op(t, "+") || tok_is_op(t, "-"))
		{
			advance(cx);
			e = mkbin(t->s, e, parse_mul(cx), t->pos);
		}
		else
			return e;
	}
}

/*
 * String, list and null predicates (openCypher
 * StringListNullPredicateExpression): IN, STARTS WITH, ENDS WITH,
 * CONTAINS, =~ and IS [NOT] NULL bind tighter than the comparison
 * operators and apply left to right to the result so far, each taking an
 * additive expression as its right operand:
 *   a IN l IS NULL       = (a IN l) IS NULL
 *   a + b STARTS WITH c  = (a + b) STARTS WITH c
 */
static CyExpr *
parse_predicate(CyCtx *cx)
{
	CyExpr	   *e = parse_add(cx);

	for (;;)
	{
		Tok		   *t = peek(cx);

		if (tok_is_kw(t, "IS"))
		{
			CyExpr	   *c;

			advance(cx);
			c = mkexpr(EK_ISNULL, t->pos);
			c->flag = accept_kw(cx, "NOT");
			expect_kw(cx, "NULL");
			c->a = e;
			e = c;
		}
		else if (tok_is_kw(t, "IN"))
		{
			advance(cx);
			e = mkbin("IN", e, parse_add(cx), t->pos);
		}
		else if (tok_is_kw(t, "STARTS") || tok_is_kw(t, "ENDS"))
		{
			const char *op = tok_is_kw(t, "STARTS") ? "STARTS" : "ENDS";

			advance(cx);
			expect_kw(cx, "WITH");
			e = mkbin(op, e, parse_add(cx), t->pos);
		}
		else if (tok_is_kw(t, "CONTAINS"))
		{
			advance(cx);
			e = mkbin("CONTAINS", e, parse_add(cx), t->pos);
		}
		else if (tok_is_op(t, "=~"))
		{
			advance(cx);
			e = mkbin("=~", e, parse_add(cx), t->pos);
		}
		else
			return e;
	}
}

/*
 * Comparisons (=, <>, <, >, <=, >=) over predicate expressions.  A chain
 * a op1 b op2 c means (a op1 b) AND (b op2 c), as in openCypher.
 */
static CyExpr *
parse_comparison(CyCtx *cx)
{
	CyExpr	   *left = parse_predicate(cx);
	CyExpr	   *result = NULL;	/* chained comparisons, ANDed */

	for (;;)
	{
		Tok		   *t = peek(cx);
		CyExpr	   *right;
		CyExpr	   *c;

		if (!(tok_is_op(t, "=") || tok_is_op(t, "<>") || tok_is_op(t, "!=") ||
			  tok_is_op(t, "<") || tok_is_op(t, ">") || tok_is_op(t, "<=") ||
			  tok_is_op(t, ">=")))
			return result ? result : left;
		advance(cx);
		right = parse_predicate(cx);
		c = mkbin(strcmp(t->s, "!=") == 0 ? "<>" : t->s, left, right, t->pos);
		result = result ? mkbin("AND", result, c, t->pos) : c;
		left = right;
	}
}

static CyExpr *
parse_not(CyCtx *cx)
{
	Tok		   *t = peek(cx);

	if (tok_is_kw(t, "NOT"))
	{
		CyExpr	   *e;

		advance(cx);
		e = mkexpr(EK_UN, t->pos);
		e->str = "NOT";
		e->a = parse_not(cx);
		return e;
	}
	return parse_comparison(cx);
}

static CyExpr *
parse_and(CyCtx *cx)
{
	CyExpr	   *e = parse_not(cx);

	while (tok_is_kw(peek(cx), "AND"))
	{
		Tok		   *t = advance(cx);

		e = mkbin("AND", e, parse_not(cx), t->pos);
	}
	return e;
}

static CyExpr *
parse_xor(CyCtx *cx)
{
	CyExpr	   *e = parse_and(cx);

	while (tok_is_kw(peek(cx), "XOR"))
	{
		Tok		   *t = advance(cx);

		e = mkbin("XOR", e, parse_and(cx), t->pos);
	}
	return e;
}

static CyExpr *
parse_expr(CyCtx *cx)
{
	CyExpr	   *e;

	check_stack_depth();
	e = parse_xor(cx);
	while (tok_is_kw(peek(cx), "OR"))
	{
		Tok		   *t = advance(cx);

		e = mkbin("OR", e, parse_xor(cx), t->pos);
	}
	return e;
}

/* ----------------------------------------------------------------
 * Pattern parser
 * ----------------------------------------------------------------
 */
static NodePat *
parse_node(CyCtx *cx)
{
	NodePat    *n = palloc0(sizeof(NodePat));
	Tok		   *t = peek(cx);

	n->pos = t->pos;
	expect_op(cx, "(");
	if (peek(cx)->type == TK_IDENT)
		n->var = expect_var(cx);
	while (accept_op(cx, ":"))
		n->labels = lappend(n->labels, expect_name(cx, "label"));
	if (tok_is_op(peek(cx), "{"))
		parse_map_entries(cx, &n->pkeys, &n->pvals);
	else if (peek(cx)->type == TK_PARAM)
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, peek(cx)->pos,
				 "parameter maps in patterns are not supported; use {key: $param}");
	expect_op(cx, ")");
	return n;
}

static int
parse_hops(CyCtx *cx)
{
	Tok		   *t = peek(cx);
	int64		v;

	if (t->type != TK_INT)
		syntax_error(cx, "hop count");
	advance(cx);
	v = strtoi64(t->s, NULL, 10);
	if (v < 0 || v > 10000)
		cy_error(cx, ERRCODE_INVALID_PARAMETER_VALUE, t->pos, "hop count %s out of range", t->s);
	return (int) v;
}

static RelPat *
parse_rel(CyCtx *cx)
{
	RelPat	   *r = palloc0(sizeof(RelPat));
	bool		left = false,
				right = false;

	r->pos = peek(cx)->pos;
	r->minh = r->maxh = 1;
	if (accept_op(cx, "<"))
		left = true;
	expect_op(cx, "-");
	if (accept_op(cx, "["))
	{
		if (peek(cx)->type == TK_IDENT)
			r->var = expect_var(cx);
		if (accept_op(cx, ":"))
		{
			r->types = lappend(r->types, expect_name(cx, "relationship type"));
			while (accept_op(cx, "|"))
			{
				accept_op(cx, ":");
				r->types = lappend(r->types, expect_name(cx, "relationship type"));
			}
		}
		if (tok_is_op(peek(cx), "*"))
		{
			Tok		   *st = advance(cx);

			r->varlen = true;
			r->minh = 1;
			r->maxh = -1;		/* unbounded: capped by pg_graph.cypher_max_hops */
			if (peek(cx)->type == TK_INT)
			{
				r->minh = parse_hops(cx);
				if (accept_op(cx, ".."))
				{
					if (peek(cx)->type == TK_INT)
						r->maxh = parse_hops(cx);
				}
				else
					r->maxh = r->minh;
			}
			else if (accept_op(cx, ".."))
			{
				if (peek(cx)->type == TK_INT)
					r->maxh = parse_hops(cx);
			}
			if (r->maxh >= 0 && r->maxh < r->minh)
				cy_error(cx, ERRCODE_INVALID_PARAMETER_VALUE, st->pos,
						 "upper hop bound %d is smaller than lower bound %d", r->maxh, r->minh);
		}
		if (tok_is_op(peek(cx), "{"))
			parse_map_entries(cx, &r->pkeys, &r->pvals);
		expect_op(cx, "]");
	}
	expect_op(cx, "-");
	if (accept_op(cx, ">"))
		right = true;
	if (left && right)
		r->dir = DIR_BOTH;
	else if (left)
		r->dir = DIR_IN;
	else if (right)
		r->dir = DIR_OUT;
	else
		r->dir = DIR_BOTH;
	return r;
}

/*
 * Parse a path pattern.  In MATCH (in_match) a path may be named
 * (p = ...) and may be a shortestPath() / allShortestPaths() call.
 */
static PathPat *
parse_path(CyCtx *cx, bool in_match)
{
	PathPat    *p = palloc0(sizeof(PathPat));
	Tok		   *t;

	p->pos = peek(cx)->pos;
	if (peek(cx)->type == TK_IDENT && tok_is_op(peekn(cx, 1), "="))
	{
		if (!in_match)
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, p->pos,
					 "named paths are only supported in MATCH");
		p->pvar = expect_var(cx);
		expect_op(cx, "=");
	}
	t = peek(cx);
	if (t->type == TK_IDENT && !t->quoted &&
		(pg_strcasecmp(t->s, "shortestPath") == 0 ||
		 pg_strcasecmp(t->s, "allShortestPaths") == 0))
	{
		if (!in_match)
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos,
					 "%s() is only supported in MATCH", t->s);
		p->shortest = pg_strcasecmp(t->s, "shortestPath") == 0 ? SP_SHORTEST : SP_ALL;
		advance(cx);
		expect_op(cx, "(");
	}
	p->nodes = lappend(p->nodes, parse_node(cx));
	while (tok_is_op(peek(cx), "-") || tok_is_op(peek(cx), "<"))
	{
		p->rels = lappend(p->rels, parse_rel(cx));
		p->nodes = lappend(p->nodes, parse_node(cx));
	}
	if (p->shortest != SP_NONE)
	{
		expect_op(cx, ")");
		if (list_length(p->rels) != 1)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, t->pos,
					 "%s() requires a pattern with exactly one relationship", t->s);
	}
	return p;
}

/* SET items (also ON CREATE SET / ON MATCH SET) */
static List *
parse_set_items(CyCtx *cx, List *items)
{
	for (;;)
	{
		SetItem    *si = palloc0(sizeof(SetItem));

		si->pos = peek(cx)->pos;
		si->var = expect_var(cx);
		if (accept_op(cx, "."))
		{
			si->kind = SI_PROP;
			si->prop = expect_name(cx, "property name");
			expect_op(cx, "=");
		}
		else if (tok_is_op(peek(cx), "+") && tok_is_op(peekn(cx, 1), "="))
		{
			si->kind = SI_MERGE;
			advance(cx);
			advance(cx);
		}
		else if (accept_op(cx, "="))
			si->kind = SI_REPLACE;
		else if (tok_is_op(peek(cx), ":"))
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, peek(cx)->pos,
					 "setting labels is not supported (a label is a table)");
		else
			syntax_error(cx, "\".\", \"=\" or \"+=\"");
		si->e = parse_expr(cx);
		items = lappend(items, si);
		if (!accept_op(cx, ","))
			return items;
	}
}

static List *
parse_remove_items(CyCtx *cx)
{
	List	   *items = NIL;

	for (;;)
	{
		SetItem    *si = palloc0(sizeof(SetItem));

		si->pos = peek(cx)->pos;
		si->kind = SI_REMOVE;
		si->var = expect_var(cx);
		if (tok_is_op(peek(cx), ":"))
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, peek(cx)->pos,
					 "removing labels is not supported (a label is a table)");
		expect_op(cx, ".");
		si->prop = expect_name(cx, "property name");
		items = lappend(items, si);
		if (!accept_op(cx, ","))
			return items;
	}
}

static bool
is_write_clause(Clause *c)
{
	return c->kind == CK_CREATE || c->kind == CK_MERGE || c->kind == CK_SET ||
		c->kind == CK_REMOVE || c->kind == CK_DELETE || c->kind == CK_FOREACH;
}

static bool
has_write_clause(List *clauses)
{
	ListCell   *lc;

	foreach(lc, clauses)
		if (is_write_clause(lfirst(lc)))
			return true;
	return false;
}

pg_noreturn static void
write_not_allowed(CyCtx *cx, Tok *t)
{
	const char *kw = asc_toupper(t->s, strlen(t->s));

	if (cx->mode == CY_READONLY)
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos,
				 "%s is not supported: graph_cypher is read-only", kw);
	if (cx->mode == CY_EXEC_UNION)
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos,
				 "%s cannot be used in a query with UNION", kw);
	cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos, "%s is not supported", kw);
}

/* ----------------------------------------------------------------
 * Clause parser
 * ----------------------------------------------------------------
 */
static Projection *
parse_projection(CyCtx *cx, bool is_with)
{
	Projection *pr = palloc0(sizeof(Projection));

	pr->pos = peek(cx)->pos;
	if (accept_kw(cx, "DISTINCT"))
		pr->distinct = true;
	if (accept_op(cx, "*"))
	{
		pr->star = true;
		if (!accept_op(cx, ","))
			goto items_done;
	}
	for (;;)
	{
		ProjItem   *it = palloc0(sizeof(ProjItem));
		int			start = peek(cx)->pos;

		it->pos = start;
		it->e = parse_expr(cx);
		if (accept_kw(cx, "AS"))
			it->alias = expect_var(cx);
		else if (it->e->kind == EK_VAR)
			it->alias = it->e->str;
		else if (is_with)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, start,
					 "expression in WITH must be aliased (use AS)");
		else
		{
			int			end = cx->toks[cx->cur - 1].end;

			it->alias = pnstrdup(cx->query + start, end - start);
		}
		pr->items = lappend(pr->items, it);
		if (!accept_op(cx, ","))
			break;
	}
items_done:
	if (accept_kw(cx, "ORDER"))
	{
		expect_kw(cx, "BY");
		for (;;)
		{
			SortItem   *s = palloc0(sizeof(SortItem));

			s->e = parse_expr(cx);
			if (accept_kw(cx, "DESC") || accept_kw(cx, "DESCENDING"))
				s->desc = true;
			else if (accept_kw(cx, "ASC") || accept_kw(cx, "ASCENDING"))
				s->desc = false;
			pr->order = lappend(pr->order, s);
			if (!accept_op(cx, ","))
				break;
		}
	}
	if (accept_kw(cx, "SKIP"))
		pr->skip = parse_expr(cx);
	if (accept_kw(cx, "LIMIT"))
		pr->limit = parse_expr(cx);
	return pr;
}

/* ----------------------------------------------------------------
 * CALL procedures
 *
 * A fixed namespace of read-only procedures that map onto the pg_graph
 * algorithm functions (algo.*) and onto the graph catalog (pg_graph.*,
 * with db.* aliases).  Algorithm calls become LATERAL calls of the SQL
 * function, run as the calling user; vertex keys in their output are
 * joined back to the vertex tables so that node columns are ordinary
 * node values (they can be matched further, and vertices the caller
 * cannot read are dropped).
 * ----------------------------------------------------------------
 */
#define PA_VID 0				/* node or integer vertex key -> int8 */
#define PA_INT 1
#define PA_FLOAT 2
#define PA_TEXT 3
#define PA_TYPES 4				/* relationship type(s) -> text[] */
#define PA_TIME 5				/* timestamp string -> timestamptz */

#define PROC_MAXARGS 5
#define PROC_MAXCOLS 6

typedef struct ProcArg
{
	const char *name;			/* documented argument name */
	const char *param;			/* parameter name of the SQL function */
	int			type;			/* PA_* */
} ProcArg;

typedef struct ProcCol
{
	const char *yield;			/* YIELD name */
	const char *sql;			/* output column of the SQL source */
	bool		isnode;			/* vertex key, returned as a node */
} ProcCol;

typedef struct ProcDef
{
	const char *name;
	const char *func;			/* SQL function; NULL: catalog procedure */
	int			nreq;			/* required arguments */
	bool		as_of;			/* pass as_of => $2 */
	ProcArg		args[PROC_MAXARGS];
	ProcCol		cols[PROC_MAXCOLS];
} ProcDef;

static const ProcDef procs[] = {
	{"algo.bfs", "graph_bfs", 1, true,
		{{"start", "start", PA_VID}, {"maxDepth", "max_depth", PA_INT},
		{"relationshipTypes", "edge_labels", PA_TYPES}, {"direction", "direction", PA_TEXT}},
	{{"node", "vertex", true}, {"depth", "depth", false}, {"nodeIds", "path", false}}},
	{"algo.connectedComponents", "graph_connected_components", 0, true,
		{{"relationshipTypes", "edge_labels", PA_TYPES}},
	{{"node", "vertex", true}, {"componentId", "component", false}}},
	{"algo.degree", "graph_degree", 0, true,
		{{"relationshipTypes", "edge_labels", PA_TYPES}},
		{{"node", "vertex", true}, {"inDegree", "in_degree", false},
	{"outDegree", "out_degree", false}, {"degree", "degree", false}}},
	{"algo.neighbors", "graph_neighbors", 1, true,
		{{"node", "vertex", PA_VID}, {"relationshipTypes", "edge_labels", PA_TYPES},
		{"direction", "direction", PA_TEXT}},
		{{"neighbor", "neighbor", true}, {"relationshipType", "edge_label", false},
			{"direction", "edge_direction", false}, {"weight", "weight", false},
	{"validFrom", "valid_from", false}, {"validTo", "valid_to", false}}},
	{"algo.pageRank", "graph_pagerank", 0, true,
		{{"dampingFactor", "damping", PA_FLOAT}, {"iterations", "iterations", PA_INT},
		{"relationshipTypes", "edge_labels", PA_TYPES}},
	{{"node", "vertex", true}, {"score", "rank", false}}},
	{"algo.shortestPath", "graph_shortest_path", 2, true,
		{{"start", "src", PA_VID}, {"end", "dst", PA_VID},
		{"relationshipTypes", "edge_labels", PA_TYPES}, {"direction", "direction", PA_TEXT}},
	{{"step", "step", false}, {"node", "vertex", true}, {"cost", "cost", false}}},
	{"algo.temporalPaths", "graph_temporal_paths", 2, false,
		{{"start", "start", PA_VID}, {"startTime", "start_time", PA_TIME},
			{"maxHops", "max_hops", PA_INT}, {"relationshipTypes", "edge_labels", PA_TYPES},
		{"direction", "direction", PA_TEXT}},
		{{"node", "vertex", true}, {"arrival", "arrival", false}, {"hops", "hops", false},
	{"nodeIds", "path", false}}},
	{"db.labels", NULL, 0, false, {{NULL}}, {{"label", "c0", false}}},
	{"db.propertyKeys", NULL, 0, false, {{NULL}}, {{"propertyKey", "c0", false}}},
	{"db.relationshipTypes", NULL, 0, false, {{NULL}},
		{{"relationshipType", "c0", false}, {"startLabel", "c1", false},
	{"endLabel", "c2", false}, {"directed", "c3", false}}},
	{"pg_graph.labels", NULL, 0, false, {{NULL}}, {{"label", "c0", false}}},
	{"pg_graph.procedures", NULL, 0, false, {{NULL}},
	{{"name", "c0", false}, {"signature", "c1", false}, {"yields", "c2", false}}},
	{"pg_graph.propertyKeys", NULL, 0, false, {{NULL}}, {{"propertyKey", "c0", false}}},
	{"pg_graph.relationshipTypes", NULL, 0, false, {{NULL}},
		{{"relationshipType", "c0", false}, {"startLabel", "c1", false},
	{"endLabel", "c2", false}, {"directed", "c3", false}}},
	{NULL}
};

static int
proc_nargs(const ProcDef *pd)
{
	int			n = 0;

	while (n < PROC_MAXARGS && pd->args[n].name)
		n++;
	return n;
}

static int
proc_ncols(const ProcDef *pd)
{
	int			n = 0;

	while (n < PROC_MAXCOLS && pd->cols[n].yield)
		n++;
	return n;
}

/* "algo.bfs(start [, maxDepth [, relationshipTypes [, direction]]])" */
static char *
proc_signature(const ProcDef *pd)
{
	StringInfoData b;
	int			n = proc_nargs(pd);
	int			i;

	initStringInfo(&b);
	appendStringInfo(&b, "%s(", pd->name);
	for (i = 0; i < n; i++)
	{
		if (i >= pd->nreq)
			appendStringInfoString(&b, i > 0 ? " [, " : "[");
		else if (i > 0)
			appendStringInfoString(&b, ", ");
		appendStringInfoString(&b, pd->args[i].name);
	}
	for (i = pd->nreq; i < n; i++)
		appendStringInfoChar(&b, ']');
	appendStringInfoChar(&b, ')');
	return b.data;
}

static char *
proc_yields(const ProcDef *pd)
{
	StringInfoData b;
	int			i;

	initStringInfo(&b);
	for (i = 0; i < proc_ncols(pd); i++)
		appendStringInfo(&b, "%s%s", i > 0 ? ", " : "", pd->cols[i].yield);
	return b.data;
}

/* procedure by (case-insensitive) name; unknown names are an error */
static const ProcDef *
find_proc(CyCtx *cx, const char *name, int pos)
{
	const ProcDef *pd;
	StringInfoData b;

	for (pd = procs; pd->name; pd++)
		if (pg_strcasecmp(pd->name, name) == 0)
			return pd;
	initStringInfo(&b);
	for (pd = procs; pd->name; pd++)
		appendStringInfo(&b, "%s%s", pd == procs ? "" : ", ", pd->name);
	cy_error(cx, ERRCODE_UNDEFINED_FUNCTION, pos,
			 "unknown procedure %s(); available procedures: %s", name, b.data);
}

/* RETURN clause for a query that ends with CALL: the yielded columns */
static Clause *
call_return(CyCtx *cx, Clause *call)
{
	const ProcDef *pd = find_proc(cx, call->proc, call->pos);
	Clause	   *c = palloc0(sizeof(Clause));
	Projection *pr = palloc0(sizeof(Projection));
	ListCell   *lc;
	int			i;

	c->kind = CK_RETURN;
	c->pos = call->pos;
	c->proj = pr;
	pr->pos = call->pos;
	if (call->yields != NIL)
	{
		foreach(lc, call->yields)
		{
			YieldItem  *y = lfirst(lc);
			ProjItem   *it = palloc0(sizeof(ProjItem));

			it->e = mkexpr(EK_VAR, y->pos);
			it->e->str = y->alias;
			it->alias = y->alias;
			it->pos = y->pos;
			pr->items = lappend(pr->items, it);
		}
	}
	else
	{
		for (i = 0; i < proc_ncols(pd); i++)
		{
			ProjItem   *it = palloc0(sizeof(ProjItem));

			it->e = mkexpr(EK_VAR, call->pos);
			it->e->str = (char *) pd->cols[i].yield;
			it->alias = (char *) pd->cols[i].yield;
			it->pos = call->pos;
			pr->items = lappend(pr->items, it);
		}
	}
	return c;
}

/*
 * Write clause (CREATE, MERGE, SET, REMOVE, [DETACH] DELETE, FOREACH) at
 * the current token into c; false if the token starts no write clause.
 */
static bool
parse_write_clause(CyCtx *cx, Clause *c)
{
	Tok		   *t = peek(cx);

	if (tok_is_kw(t, "CREATE"))
	{
		advance(cx);
		c->kind = CK_CREATE;
		for (;;)
		{
			c->patterns = lappend(c->patterns, parse_path(cx, false));
			if (!accept_op(cx, ","))
				break;
		}
	}
	else if (tok_is_kw(t, "MERGE"))
	{
		advance(cx);
		c->kind = CK_MERGE;
		c->patterns = list_make1(parse_path(cx, false));
		while (accept_kw(cx, "ON"))
		{
			if (accept_kw(cx, "CREATE"))
			{
				expect_kw(cx, "SET");
				c->on_create = parse_set_items(cx, c->on_create);
			}
			else if (accept_kw(cx, "MATCH"))
			{
				expect_kw(cx, "SET");
				c->on_match = parse_set_items(cx, c->on_match);
			}
			else
				syntax_error(cx, "CREATE or MATCH after ON");
		}
	}
	else if (tok_is_kw(t, "SET"))
	{
		advance(cx);
		c->kind = CK_SET;
		c->items = parse_set_items(cx, NIL);
	}
	else if (tok_is_kw(t, "REMOVE"))
	{
		advance(cx);
		c->kind = CK_REMOVE;
		c->items = parse_remove_items(cx);
	}
	else if (tok_is_kw(t, "DETACH") || tok_is_kw(t, "DELETE"))
	{
		c->kind = CK_DELETE;
		c->detach = accept_kw(cx, "DETACH");
		expect_kw(cx, "DELETE");
		for (;;)
		{
			c->exprs = lappend(c->exprs, parse_expr(cx));
			if (!accept_op(cx, ","))
				break;
		}
	}
	else if (tok_is_kw(t, "FOREACH"))
	{
		/* FOREACH (var IN list | write clauses) */
		check_stack_depth();
		advance(cx);
		c->kind = CK_FOREACH;
		expect_op(cx, "(");
		c->var = expect_var(cx);
		expect_kw(cx, "IN");
		c->expr = parse_expr(cx);
		expect_op(cx, "|");
		do
		{
			Clause	   *bc = palloc0(sizeof(Clause));

			bc->pos = peek(cx)->pos;
			if (!parse_write_clause(cx, bc))
				syntax_error(cx, "CREATE, MERGE, SET, REMOVE, DELETE or FOREACH inside FOREACH");
			c->body = lappend(c->body, bc);
		} while (!accept_op(cx, ")"));
	}
	else
		return false;
	return true;
}

/* CALL proc(args) [YIELD * | YIELD name [AS alias], ... [WHERE expr]] */
static void
parse_call(CyCtx *cx, Clause *c)
{
	StringInfoData nm;

	expect_kw(cx, "CALL");
	c->kind = CK_CALL;
	if (tok_is_op(peek(cx), "{"))
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, peek(cx)->pos,
				 "CALL subqueries (CALL { ... }) are not supported");
	initStringInfo(&nm);
	appendStringInfoString(&nm, expect_name(cx, "procedure name"));
	while (accept_op(cx, "."))
		appendStringInfo(&nm, ".%s", expect_name(cx, "procedure name"));
	c->proc = nm.data;
	if (accept_op(cx, "(") && !accept_op(cx, ")"))
	{
		for (;;)
		{
			c->exprs = lappend(c->exprs, parse_expr(cx));
			if (accept_op(cx, ")"))
				break;
			expect_op(cx, ",");
		}
	}
	if (accept_kw(cx, "YIELD"))
	{
		if (!accept_op(cx, "*"))
		{
			for (;;)
			{
				YieldItem  *y = palloc0(sizeof(YieldItem));

				y->pos = peek(cx)->pos;
				y->name = expect_name(cx, "procedure output column");
				y->alias = accept_kw(cx, "AS") ? expect_var(cx) : y->name;
				c->yields = lappend(c->yields, y);
				if (!accept_op(cx, ","))
					break;
			}
		}
		if (accept_kw(cx, "WHERE"))
			c->where = parse_expr(cx);
	}
	else if (tok_is_kw(peek(cx), "WHERE"))
		cy_error(cx, ERRCODE_SYNTAX_ERROR, peek(cx)->pos, "WHERE after CALL requires YIELD");
}

/* Parse one single query (up to UNION or end); returns list of Clause. */
static List *
parse_single_query(CyCtx *cx)
{
	List	   *clauses = NIL;

	for (;;)
	{
		Tok		   *t = peek(cx);
		Clause	   *c = palloc0(sizeof(Clause));

		c->pos = t->pos;
		if (tok_is_kw(t, "OPTIONAL") || tok_is_kw(t, "MATCH"))
		{
			if (accept_kw(cx, "OPTIONAL"))
				c->optional = true;
			expect_kw(cx, "MATCH");
			c->kind = CK_MATCH;
			for (;;)
			{
				c->patterns = lappend(c->patterns, parse_path(cx, true));
				if (!accept_op(cx, ","))
					break;
			}
			if (accept_kw(cx, "WHERE"))
				c->where = parse_expr(cx);
		}
		else if (tok_is_kw(t, "WITH"))
		{
			advance(cx);
			c->kind = CK_WITH;
			c->proj = parse_projection(cx, true);
			if (accept_kw(cx, "WHERE"))
				c->where = parse_expr(cx);
		}
		else if (tok_is_kw(t, "UNWIND"))
		{
			advance(cx);
			c->kind = CK_UNWIND;
			c->expr = parse_expr(cx);
			expect_kw(cx, "AS");
			c->var = expect_var(cx);
		}
		else if (tok_is_kw(t, "RETURN"))
		{
			advance(cx);
			c->kind = CK_RETURN;
			c->proj = parse_projection(cx, false);
			clauses = lappend(clauses, c);
			t = peek(cx);
			if (t->type != TK_EOF && !tok_is_kw(t, "UNION") && !tok_is_op(t, ";"))
			{
				if (write_clause_kw(t) && cx->mode != CY_EXEC)
					write_not_allowed(cx, t);
				syntax_error(cx, "end of query or UNION after RETURN");
			}
			return clauses;
		}
		else if (write_clause_kw(t) && (cx->mode != CY_EXEC || tok_is_kw(t, "LOAD")))
			write_not_allowed(cx, t);
		else if (tok_is_kw(t, "CALL"))
			parse_call(cx, c);
		else if (parse_write_clause(cx, c))
		{
			/* parsed */
		}
		else if (t->type == TK_EOF || tok_is_kw(t, "UNION") || tok_is_op(t, ";"))
		{
			/* a write query may end with a write clause */
			if (clauses != NIL && is_write_clause(llast(clauses)))
				return clauses;
			/* a query may end with CALL: return the yielded columns */
			if (clauses != NIL && ((Clause *) llast(clauses))->kind == CK_CALL)
				return lappend(clauses, call_return(cx, llast(clauses)));
			cy_error(cx, ERRCODE_SYNTAX_ERROR, t->pos, "query must end with a RETURN clause");
		}
		else
			syntax_error(cx, cx->mode == CY_EXEC ?
						 "MATCH, OPTIONAL MATCH, WITH, UNWIND, CALL, CREATE, MERGE, SET, REMOVE, DELETE, FOREACH or RETURN" :
						 "MATCH, OPTIONAL MATCH, WITH, UNWIND, CALL or RETURN");
		clauses = lappend(clauses, c);
	}
}

/* ----------------------------------------------------------------
 * Translation helpers
 * ----------------------------------------------------------------
 */
static char *
next_alias(CyCtx *cx, const char *prefix)
{
	return psprintf("%s%d", prefix, ++cx->seq);
}

static VLabel *
find_vlabel(CyCtx *cx, const char *label)
{
	ListCell   *lc;

	foreach(lc, cx->vlabels)
	{
		VLabel	   *v = lfirst(lc);

		if (strcmp(v->label, label) == 0)
			return v;
	}
	return NULL;
}

static ELabel *
find_elabel(CyCtx *cx, const char *label)
{
	ListCell   *lc;

	foreach(lc, cx->elabels)
	{
		ELabel	   *e = lfirst(lc);

		if (strcmp(e->label, label) == 0)
			return e;
	}
	return NULL;
}

static CVar *
find_var(List *vars, const char *name)
{
	ListCell   *lc;

	foreach(lc, vars)
	{
		CVar	   *v = lfirst(lc);

		if (v->name && strcmp(v->name, name) == 0)
			return v;
	}
	return NULL;
}

static const char *
kind_name(VarKind k)
{
	return k == VK_NODE ? "node" : (k == VK_REL ? "relationship" : "value");
}

/* (id, label, props) relation over the given vertex labels (NIL = all) */
static char *
vertex_rel(CyCtx *cx, List *labels)
{
	StringInfoData b;
	ListCell   *lc;
	bool		first = true;

	initStringInfo(&b);
	appendStringInfoChar(&b, '(');
	foreach(lc, cx->vlabels)
	{
		VLabel	   *v = lfirst(lc);

		if (labels != NIL && !list_member(labels, makeString(v->label)))
			continue;
		if (!first)
			appendStringInfoString(&b, " UNION ALL ");
		first = false;
		appendStringInfo(&b,
						 "SELECT t.%s::pg_catalog.int8 AS id, %s::pg_catalog.text AS label, "
						 "pg_catalog.jsonb_strip_nulls(pg_catalog.to_jsonb(t)) AS props FROM %s t",
						 quote_identifier(v->key), quote_literal_cstr(v->label), v->tbl);
	}
	if (first)
		appendStringInfoString(&b, "SELECT NULL::pg_catalog.int8 AS id, NULL::pg_catalog.text AS label, "
							   "NULL::pg_catalog.jsonb AS props WHERE false");
	appendStringInfoChar(&b, ')');
	return b.data;
}

static void
edge_part(CyCtx *cx, StringInfo b, ELabel *e, bool reverse, bool labels)
{
	const char *s = quote_identifier(e->src);
	const char *d = quote_identifier(e->dst);

	appendStringInfo(b,
					 "SELECT %s || ':' || t.tableoid::pg_catalog.oid::pg_catalog.text || t.ctid::pg_catalog.text AS eid, "
					 "%s::pg_catalog.text AS type, "
					 "t.%s::pg_catalog.int8 AS s, t.%s::pg_catalog.int8 AS d, "
					 "t.%s::pg_catalog.int8 AS sid, t.%s::pg_catalog.int8 AS did, "
					 "pg_catalog.jsonb_strip_nulls(pg_catalog.to_jsonb(t)) AS props",
					 quote_literal_cstr(e->label), quote_literal_cstr(e->label),
					 reverse ? d : s, reverse ? s : d, s, d);
	if (labels)
		appendStringInfo(b, ", %s::pg_catalog.text AS sl, %s::pg_catalog.text AS dl",
						 quote_literal_cstr(reverse ? e->dst_label : e->src_label),
						 quote_literal_cstr(reverse ? e->src_label : e->dst_label));
	appendStringInfo(b, " FROM %s t WHERE t.%s IS NOT NULL AND t.%s IS NOT NULL",
					 e->tbl, s, d);
	if (e->vf || e->vt)
	{
		appendStringInfoString(b, " AND ($2 IS NULL OR (");
		if (e->vf)
			appendStringInfo(b, "(t.%s IS NULL OR t.%s::pg_catalog.timestamptz <= $2)",
							 quote_identifier(e->vf), quote_identifier(e->vf));
		if (e->vf && e->vt)
			appendStringInfoString(b, " AND ");
		if (e->vt)
			appendStringInfo(b, "(t.%s IS NULL OR t.%s::pg_catalog.timestamptz > $2)",
							 quote_identifier(e->vt), quote_identifier(e->vt));
		appendStringInfoString(b, "))");
	}
}

/*
 * (eid, type, s, d, sid, did, props [, sl, dl]) relation over the given edge
 * labels (NIL = all).  both: every edge in both orientations; otherwise only
 * undirected labels are doubled.  labels: add the vertex labels of s and d.
 */
static char *
edge_rel_ext(CyCtx *cx, List *types, bool both, bool labels)
{
	StringInfoData b;
	ListCell   *lc;
	bool		first = true;

	initStringInfo(&b);
	appendStringInfoChar(&b, '(');
	foreach(lc, cx->elabels)
	{
		ELabel	   *e = lfirst(lc);

		if (types != NIL && !list_member(types, makeString(e->label)))
			continue;
		if (!first)
			appendStringInfoString(&b, " UNION ALL ");
		first = false;
		edge_part(cx, &b, e, false, labels);
		if (both || !e->directed)
		{
			appendStringInfoString(&b, " UNION ALL ");
			edge_part(cx, &b, e, true, labels);
		}
	}
	if (first)
		appendStringInfo(&b,
						 "SELECT NULL::pg_catalog.text AS eid, NULL::pg_catalog.text AS type, "
						 "NULL::pg_catalog.int8 AS s, NULL::pg_catalog.int8 AS d, "
						 "NULL::pg_catalog.int8 AS sid, NULL::pg_catalog.int8 AS did, "
						 "NULL::pg_catalog.jsonb AS props%s WHERE false",
						 labels ? ", NULL::pg_catalog.text AS sl, NULL::pg_catalog.text AS dl" : "");
	appendStringInfoChar(&b, ')');
	return b.data;
}

static char *
edge_rel(CyCtx *cx, List *types, bool both)
{
	return edge_rel_ext(cx, types, both, false);
}

static char *
fn(CyCtx *cx, const char *name)
{
	return psprintf("%s._graph_cypher_%s", cx->schema, name);
}

/* helper added in pg_graph 1.3; complain clearly if the SQL objects are older */
static char *
fn13(CyCtx *cx, const char *name, int pos)
{
	if (!cx->v13_checked)
	{
		char	   *q = psprintf("SELECT pg_catalog.to_regproc(%s)",
								 quote_literal_cstr(fn(cx, "range")));
		bool		isnull;

		if (SPI_execute(q, true, 1) != SPI_OK_SELECT)
			elog(ERROR, "SPI_execute failed");
		(void) SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
		if (isnull)
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, pos,
					 "this feature requires pg_graph 1.3; run ALTER EXTENSION pg_graph UPDATE");
		cx->v13_checked = true;
	}
	return fn(cx, name);
}

static char *
as_json(CExp c)
{
	return c.isbool ? psprintf("pg_catalog.to_jsonb(%s)", c.sql) : c.sql;
}

static char *
as_bool(CExp c)
{
	return c.isbool ? c.sql : psprintf("(%s)::pg_catalog.bool", c.sql);
}

static CExp
mkcexp(char *sql, bool isbool)
{
	CExp		c;

	c.sql = sql;
	c.isbool = isbool;
	return c;
}

static char *
node_json(CVar *v)
{
	return psprintf("CASE WHEN %s IS NULL THEN NULL ELSE pg_catalog.jsonb_build_object("
					"'id', %s, 'label', %s, 'properties', %s) END",
					v->id, v->id, v->label, v->props);
}

static char *
rel_json(CVar *v)
{
	return psprintf("CASE WHEN %s IS NULL THEN NULL ELSE pg_catalog.jsonb_build_object("
					"'id', %s, 'type', %s, 'start', %s, 'end', %s, 'properties', %s) END",
					v->id, v->id, v->label, v->start, v->end, v->props);
}

static bool
is_agg_name(const char *name)
{
	return strcmp(name, "count") == 0 || strcmp(name, "collect") == 0 ||
		strcmp(name, "sum") == 0 || strcmp(name, "avg") == 0 ||
		strcmp(name, "min") == 0 || strcmp(name, "max") == 0;
}

static bool
has_agg(CyExpr *e)
{
	ListCell   *lc;

	if (e == NULL)
		return false;
	if (e->kind == EK_COUNTSTAR)
		return true;
	if (e->kind == EK_FUNC && is_agg_name(e->str))
		return true;
	if (has_agg(e->a) || has_agg(e->b))
		return true;
	if (e->kind != EK_HASLABEL)
	{
		foreach(lc, e->args)
			if (has_agg((CyExpr *) lfirst(lc)))
				return true;
	}
	if (e->kind == EK_CASE)
	{
		foreach(lc, e->keys)
			if (has_agg((CyExpr *) lfirst(lc)))
				return true;
	}
	return false;
}

/* ----------------------------------------------------------------
 * Expression compiler
 * ----------------------------------------------------------------
 */
static CExp comp(CyCtx *cx, List *vars, CyExpr *e);

static char *
compj(CyCtx *cx, List *vars, CyExpr *e)
{
	return as_json(comp(cx, vars, e));
}

static char *
compb(CyCtx *cx, List *vars, CyExpr *e)
{
	return as_bool(comp(cx, vars, e));
}

static void
check_nargs(CyCtx *cx, CyExpr *e, int n)
{
	if (list_length(e->args) != n)
		cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "function %s() takes %d argument%s",
				 e->str, n, n == 1 ? "" : "s");
	if (e->flag)
		cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "DISTINCT is only allowed in aggregate functions");
}

/* variable referenced directly as the (only) argument, or NULL */
static CVar *
arg_var(List *vars, CyExpr *e)
{
	CyExpr	   *a = linitial(e->args);

	if (a->kind == EK_VAR)
		return find_var(vars, a->str);
	return NULL;
}


/* check the argument count of a function taking minn..maxn arguments */
static void
check_nargs_range(CyCtx *cx, CyExpr *e, int minn, int maxn)
{
	int			n = list_length(e->args);

	if (minn == maxn)
		check_nargs(cx, e, minn);
	if (n < minn || n > maxn)
		cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "function %s() takes %d to %d arguments",
				 e->str, minn, maxn);
	if (e->flag)
		cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "DISTINCT is only allowed in aggregate functions");
}

/* the n-th argument compiled to jsonb, or dflt when it is not given */
static char *
argj(CyCtx *cx, List *vars, CyExpr *e, int n, const char *dflt)
{
	if (n < list_length(e->args))
		return compj(cx, vars, list_nth(e->args, n));
	return (char *) dflt;
}

/*
 * Functions added in pg_graph 1.3 (the ones that call SQL helpers need
 * the 1.3 SQL objects).
 */
static CExp
comp_func13(CyCtx *cx, List *vars, CyExpr *e)
{
	const char *f = e->str;
	static const struct
	{
		const char *name;
		int			minn;
		int			maxn;
	}			helpers[] = {
		{"range", 2, 3}, {"reverse", 1, 1}, {"tail", 1, 1}, {"split", 2, 2},
		{"substring", 2, 3}, {"left", 2, 2}, {"right", 2, 2}, {"ltrim", 1, 1},
		{"rtrim", 1, 1}, {"replace", 3, 3}, {"round", 1, 2}, {"isempty", 1, 1},
		{NULL, 0, 0}
	};
	static const char *const math1[] = {
		"ceil", "floor", "sqrt", "sign", "exp", "log", "log10", "sin", "cos",
		"tan", "cot", "asin", "acos", "atan", "degrees", "radians", NULL
	};
	int			i;

	for (i = 0; helpers[i].name; i++)
	{
		if (strcmp(f, helpers[i].name) == 0)
		{
			StringInfoData b;
			int			k;

			check_nargs_range(cx, e, helpers[i].minn, helpers[i].maxn);
			initStringInfo(&b);
			appendStringInfo(&b, "%s(", fn13(cx, f, e->pos));
			for (k = 0; k < helpers[i].maxn; k++)
				appendStringInfo(&b, "%s%s", k ? ", " : "",
								 argj(cx, vars, e, k,
									  strcmp(f, "range") == 0 ? "'1'::pg_catalog.jsonb" : "NULL::pg_catalog.jsonb"));
			appendStringInfoChar(&b, ')');
			return mkcexp(b.data, false);
		}
	}
	for (i = 0; math1[i]; i++)
	{
		if (strcmp(f, math1[i]) == 0)
		{
			check_nargs(cx, e, 1);
			return mkcexp(psprintf("%s(%s, %s)", fn13(cx, "math", e->pos),
								   compj(cx, vars, linitial(e->args)), quote_literal_cstr(f)), false);
		}
	}
	if (strcmp(f, "atan2") == 0)
	{
		check_nargs(cx, e, 2);
		return mkcexp(psprintf("pg_catalog.to_jsonb(pg_catalog.atan2(%s(%s, 'atan2')::pg_catalog.float8, %s(%s, 'atan2')::pg_catalog.float8))",
							   fn(cx, "num"), compj(cx, vars, linitial(e->args)),
							   fn(cx, "num"), compj(cx, vars, lsecond(e->args))), false);
	}
	if (strcmp(f, "pi") == 0)
	{
		check_nargs(cx, e, 0);
		return mkcexp("pg_catalog.to_jsonb(pg_catalog.pi())", false);
	}
	if (strcmp(f, "e") == 0)
	{
		check_nargs(cx, e, 0);
		return mkcexp("pg_catalog.to_jsonb(pg_catalog.exp(1::pg_catalog.float8))", false);
	}
	if (strcmp(f, "rand") == 0)
	{
		check_nargs(cx, e, 0);
		return mkcexp("pg_catalog.to_jsonb(pg_catalog.random())", false);
	}
	if (strcmp(f, "randomuuid") == 0)
	{
		check_nargs(cx, e, 0);
		return mkcexp("pg_catalog.to_jsonb(pg_catalog.gen_random_uuid()::pg_catalog.text)", false);
	}
	if (strcmp(f, "timestamp") == 0)
	{
		/* milliseconds since the epoch, constant within the statement */
		check_nargs(cx, e, 0);
		return mkcexp("pg_catalog.to_jsonb(pg_catalog.floor(EXTRACT(EPOCH FROM pg_catalog.now()) * 1000)::pg_catalog.int8)", false);
	}
	if (strcmp(f, "date") == 0 || strcmp(f, "datetime") == 0)
	{
		/* ISO 8601 strings: date() 'YYYY-MM-DD', datetime() with time zone offset */
		const char *t = (strcmp(f, "date") == 0) ? "date" : "timestamptz";
		char	   *x;

		check_nargs_range(cx, e, 0, 1);
		if (e->args == NIL)
			return mkcexp(psprintf("pg_catalog.to_jsonb(pg_catalog.now()::pg_catalog.%s)", t), false);
		x = compj(cx, vars, linitial(e->args));
		return mkcexp(psprintf("CASE WHEN pg_catalog.jsonb_typeof(%s) = 'string' THEN "
							   "pg_catalog.to_jsonb(((%s) #>> '{}')::pg_catalog.%s) END", x, x, t), false);
	}
	if (strcmp(f, "startnode") == 0 || strcmp(f, "endnode") == 0)
	{
		bool		isstart = (f[0] == 's');
		CVar	   *v;
		char	   *idx;
		char	   *typex;
		StringInfoData cs;
		ListCell   *lc;

		check_nargs(cx, e, 1);
		v = arg_var(vars, e);
		if (v && v->kind == VK_NODE)
			cy_error(cx, ERRCODE_DATATYPE_MISMATCH, e->pos, "%s() expects a relationship, got a node",
					 isstart ? "startNode" : "endNode");
		if (v && v->kind == VK_REL)
		{
			idx = isstart ? v->start : v->end;
			typex = v->label;
		}
		else
		{
			char	   *x = compj(cx, vars, linitial(e->args));

			idx = psprintf("((%s) ->> '%s')::pg_catalog.int8", x, isstart ? "start" : "end");
			typex = psprintf("((%s) ->> 'type')", x);
		}
		if (cx->elabels == NIL)
			return mkcexp("NULL::pg_catalog.jsonb", false);
		/* the end node's label follows from the relationship type */
		initStringInfo(&cs);
		appendStringInfo(&cs, "CASE %s", typex);
		foreach(lc, cx->elabels)
		{
			ELabel	   *el = lfirst(lc);
			const char *l = isstart ? el->src_label : el->dst_label;

			appendStringInfo(&cs, " WHEN %s THEN %s::pg_catalog.text", quote_literal_cstr(el->label),
							 l ? quote_literal_cstr(l) : "NULL");
		}
		appendStringInfoString(&cs, " END");
		return mkcexp(psprintf("(SELECT pg_catalog.jsonb_build_object('id', x.id, 'label', x.label, 'properties', x.props) "
							   "FROM %s x WHERE x.id = %s AND x.label = COALESCE(%s, x.label) LIMIT 1)",
							   vertex_rel(cx, NIL), idx, cs.data), false);
	}
	if (strcmp(f, "elementid") == 0)
	{
		CVar	   *v;
		char	   *x;

		check_nargs(cx, e, 1);
		v = arg_var(vars, e);
		if (v && v->kind == VK_NODE)
			return mkcexp(psprintf("pg_catalog.to_jsonb(%s || ':' || %s)", v->label, v->id), false);
		if (v && v->kind == VK_REL)
			return mkcexp(psprintf("pg_catalog.to_jsonb(%s)", v->id), false);
		x = compj(cx, vars, linitial(e->args));
		return mkcexp(psprintf("CASE WHEN (%s) ? 'label' THEN pg_catalog.to_jsonb(((%s) ->> 'label') || ':' || ((%s) ->> 'id')) "
							   "WHEN (%s) ? 'type' THEN (%s) -> 'id' END", x, x, x, x, x), false);
	}
	cy_error(cx, ERRCODE_UNDEFINED_FUNCTION, e->pos, "unknown function %s()", f);
}

static CExp
comp_func(CyCtx *cx, List *vars, CyExpr *e)
{
	const char *f = e->str;
	StringInfoData b;
	ListCell   *lc;

	if (is_agg_name(f))
	{
		char	   *x;
		const char *d = e->flag ? "DISTINCT " : "";

		if (list_length(e->args) != 1)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "aggregate %s() takes 1 argument", f);
		if (!cx->allow_agg)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos,
					 "aggregate %s() is only allowed in WITH and RETURN", f);
		if (cx->in_agg)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "aggregate functions cannot be nested");
		cx->in_agg = true;
		x = compj(cx, vars, linitial(e->args));
		cx->in_agg = false;
		if (strcmp(f, "count") == 0)
			return mkcexp(psprintf("pg_catalog.to_jsonb(pg_catalog.count(%s%s))", d, x), false);
		if (strcmp(f, "collect") == 0)
			return mkcexp(psprintf("COALESCE(pg_catalog.jsonb_agg(%s%s) FILTER (WHERE (%s) IS NOT NULL), '[]'::pg_catalog.jsonb)",
								   d, x, x), false);
		if (strcmp(f, "sum") == 0)
			return mkcexp(psprintf("pg_catalog.to_jsonb(COALESCE(pg_catalog.sum(%s(%s)::pg_catalog.numeric), 0))",
								   d, x), false);
		if (strcmp(f, "avg") == 0)
			return mkcexp(psprintf("pg_catalog.to_jsonb(pg_catalog.avg(%s(%s)::pg_catalog.float8))", d, x), false);
		/*
		 * min / max via array_agg ordered by the Cypher sort key (jsonb has
		 * no min/max aggregate, and its native order is not Cypher's)
		 */
		return mkcexp(psprintf("(pg_catalog.array_agg(%s ORDER BY %s(%s)%s) FILTER (WHERE (%s) IS NOT NULL))[1]",
							   x, fn(cx, "sortkey"), x, strcmp(f, "max") == 0 ? " DESC" : "", x), false);
	}

	if (strcmp(f, "id") == 0 || strcmp(f, "labels") == 0 || strcmp(f, "type") == 0 ||
		strcmp(f, "properties") == 0 || strcmp(f, "keys") == 0)
	{
		CVar	   *v;
		char	   *x;

		check_nargs(cx, e, 1);
		v = arg_var(vars, e);
		if (v && v->kind == VK_NODE)
		{
			if (strcmp(f, "id") == 0)
				return mkcexp(psprintf("pg_catalog.to_jsonb(%s)", v->id), false);
			if (strcmp(f, "labels") == 0)
				return mkcexp(psprintf("CASE WHEN %s IS NULL THEN NULL ELSE pg_catalog.jsonb_build_array(%s) END",
									   v->id, v->label), false);
			if (strcmp(f, "type") == 0)
				cy_error(cx, ERRCODE_DATATYPE_MISMATCH, e->pos, "type() expects a relationship, got a node");
			if (strcmp(f, "properties") == 0)
				return mkcexp(v->props, false);
			return mkcexp(psprintf("%s(%s)", fn(cx, "keys"), v->props), false);
		}
		if (v && v->kind == VK_REL)
		{
			if (strcmp(f, "id") == 0)
				return mkcexp(psprintf("pg_catalog.to_jsonb(%s)", v->id), false);
			if (strcmp(f, "type") == 0)
				return mkcexp(psprintf("pg_catalog.to_jsonb(%s)", v->label), false);
			if (strcmp(f, "labels") == 0)
				cy_error(cx, ERRCODE_DATATYPE_MISMATCH, e->pos, "labels() expects a node, got a relationship");
			if (strcmp(f, "properties") == 0)
				return mkcexp(v->props, false);
			return mkcexp(psprintf("%s(%s)", fn(cx, "keys"), v->props), false);
		}
		/* value holding an entity JSON object */
		x = compj(cx, vars, linitial(e->args));
		if (strcmp(f, "id") == 0)
			return mkcexp(psprintf("NULLIF((%s) -> 'id', 'null'::pg_catalog.jsonb)", x), false);
		if (strcmp(f, "type") == 0)
			return mkcexp(psprintf("NULLIF((%s) -> 'type', 'null'::pg_catalog.jsonb)", x), false);
		if (strcmp(f, "labels") == 0)
			return mkcexp(psprintf("CASE WHEN (%s) ? 'label' THEN pg_catalog.jsonb_build_array((%s) -> 'label') END", x, x), false);
		if (strcmp(f, "properties") == 0)
			return mkcexp(psprintf("%s(%s)", fn(cx, "props"), x), false);
		return mkcexp(psprintf("%s(%s(%s))", fn(cx, "keys"), fn(cx, "props"), x), false);
	}
	if (strcmp(f, "nodes") == 0 || strcmp(f, "relationships") == 0 ||
		strcmp(f, "rels") == 0 ||
		(strcmp(f, "length") == 0 && list_length(e->args) == 1 &&
		 arg_var(vars, e) && arg_var(vars, e)->ispath))
	{
		char	   *x;

		check_nargs(cx, e, 1);
		x = compj(cx, vars, linitial(e->args));
		if (strcmp(f, "nodes") == 0)
			return mkcexp(psprintf("CASE WHEN pg_catalog.jsonb_typeof(%s) = 'object' THEN (%s) -> 'nodes' END",
								   x, x), false);
		if (strcmp(f, "length") == 0)
			return mkcexp(psprintf("pg_catalog.to_jsonb(pg_catalog.jsonb_array_length((%s) -> 'relationships'))",
								   x), false);
		return mkcexp(psprintf("CASE WHEN pg_catalog.jsonb_typeof(%s) = 'object' THEN (%s) -> 'relationships' END",
							   x, x), false);
	}
	if (strcmp(f, "coalesce") == 0)
	{
		if (e->args == NIL || e->flag)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "coalesce() needs at least one argument");
		initStringInfo(&b);
		appendStringInfoString(&b, "COALESCE(");
		foreach(lc, e->args)
		{
			if (lc != list_head(e->args))
				appendStringInfoString(&b, ", ");
			appendStringInfoString(&b, compj(cx, vars, lfirst(lc)));
		}
		appendStringInfoChar(&b, ')');
		return mkcexp(b.data, false);
	}
	if (strcmp(f, "exists") == 0)
	{
		check_nargs(cx, e, 1);
		return mkcexp(psprintf("((%s) IS NOT NULL)", compj(cx, vars, linitial(e->args))), true);
	}
	{
		static const char *const unary_helpers[] = {
			"size", "length", "tolower", "toupper", "tostring", "tointeger",
			"tofloat", "toboolean", "abs", "trim", "head", "last",
			"tostringornull", "tointegerornull", "tofloatornull", "tobooleanornull", NULL
		};
		const char *const *h;

		for (h = unary_helpers; *h; h++)
		{
			if (strcmp(f, *h) == 0)
			{
				char	   *hn = (strcmp(f, "length") == 0) ? pstrdup("size") : pstrdup(f);
				char	   *orn = strstr(hn, "ornull");

				/* the conversion helpers already return null when they cannot convert */
				if (orn)
					*orn = '\0';
				check_nargs(cx, e, 1);
				return mkcexp(psprintf("%s(%s)", fn(cx, hn), compj(cx, vars, linitial(e->args))), false);
			}
		}
	}
	return comp_func13(cx, vars, e);
}

static CExp
comp(CyCtx *cx, List *vars, CyExpr *e)
{
	StringInfoData b;
	ListCell   *lc,
			   *lc2;

	check_stack_depth();
	switch (e->kind)
	{
		case EK_LIT:
			return mkcexp(e->str, false);
		case EK_NULL:
			return mkcexp("NULL::pg_catalog.jsonb", false);
		case EK_PARAM:
			if (getKeyJsonValueFromContainer(&cx->params->root, e->str, strlen(e->str), NULL) == NULL)
				cy_error(cx, ERRCODE_UNDEFINED_PARAMETER, e->pos,
						 "parameter $%s is not supplied in params", e->str);
			return mkcexp(psprintf("NULLIF($1 -> %s, 'null'::pg_catalog.jsonb)",
								   quote_literal_cstr(e->str)), false);
		case EK_VAR:
			{
				CVar	   *v = find_var(vars, e->str);

				if (v == NULL)
					cy_error(cx, ERRCODE_UNDEFINED_COLUMN, e->pos, "variable `%s` is not defined", e->str);
				if (v->kind == VK_NODE)
					return mkcexp(node_json(v), false);
				if (v->kind == VK_REL)
					return mkcexp(rel_json(v), false);
				return mkcexp(v->expr, false);
			}
		case EK_PROP:
			{
				if (e->a->kind == EK_VAR)
				{
					CVar	   *v = find_var(vars, e->a->str);

					if (v && v->kind != VK_VALUE)
						return mkcexp(psprintf("(%s -> %s)", v->props, quote_literal_cstr(e->str)), false);
				}
				return mkcexp(psprintf("%s(%s, %s)", fn(cx, "prop"), compj(cx, vars, e->a),
									   quote_literal_cstr(e->str)), false);
			}
		case EK_INDEX:
			return mkcexp(psprintf("%s(%s, %s)", fn(cx, "index"), compj(cx, vars, e->a),
								   compj(cx, vars, e->b)), false);
		case EK_HASLABEL:
			{
				CVar	   *v = find_var(vars, e->a->str);

				if (v == NULL)
					cy_error(cx, ERRCODE_UNDEFINED_COLUMN, e->a->pos, "variable `%s` is not defined", e->a->str);
				initStringInfo(&b);
				appendStringInfoChar(&b, '(');
				foreach(lc, e->args)
				{
					char	   *l = lfirst(lc);

					if (lc != list_head(e->args))
						appendStringInfoString(&b, " AND ");
					if (v->kind == VK_REL)
					{
						if (!find_elabel(cx, l))
							cy_error(cx, ERRCODE_UNDEFINED_OBJECT, e->pos,
									 "relationship type \"%s\" does not exist in graph \"%s\"", l, cx->graph);
						appendStringInfo(&b, "%s = %s", v->label, quote_literal_cstr(l));
					}
					else
					{
						if (!find_vlabel(cx, l))
							cy_error(cx, ERRCODE_UNDEFINED_OBJECT, e->pos,
									 "vertex label \"%s\" does not exist in graph \"%s\"", l, cx->graph);
						if (v->kind == VK_NODE)
							appendStringInfo(&b, "%s = %s", v->label, quote_literal_cstr(l));
						else
							appendStringInfo(&b, "(%s ->> 'label') = %s", v->expr, quote_literal_cstr(l));
					}
				}
				appendStringInfoChar(&b, ')');
				return mkcexp(b.data, true);
			}
		case EK_LIST:
			if (e->args == NIL)
				return mkcexp("'[]'::pg_catalog.jsonb", false);
			initStringInfo(&b);
			appendStringInfoString(&b, "pg_catalog.jsonb_build_array(");
			foreach(lc, e->args)
			{
				if (lc != list_head(e->args))
					appendStringInfoString(&b, ", ");
				appendStringInfoString(&b, compj(cx, vars, lfirst(lc)));
			}
			appendStringInfoChar(&b, ')');
			return mkcexp(b.data, false);
		case EK_MAP:
			if (e->args == NIL)
				return mkcexp("'{}'::pg_catalog.jsonb", false);
			initStringInfo(&b);
			appendStringInfoString(&b, "pg_catalog.jsonb_build_object(");
			forboth(lc, e->keys, lc2, e->args)
			{
				if (lc != list_head(e->keys))
					appendStringInfoString(&b, ", ");
				appendStringInfo(&b, "%s::pg_catalog.text, %s", quote_literal_cstr(lfirst(lc)),
								 compj(cx, vars, lfirst(lc2)));
			}
			appendStringInfoChar(&b, ')');
			return mkcexp(b.data, false);
		case EK_UN:
			if (strcmp(e->str, "NOT") == 0)
				return mkcexp(psprintf("(NOT %s)", compb(cx, vars, e->a)), true);
			return mkcexp(psprintf("%s(%s)", fn(cx, "neg"), compj(cx, vars, e->a)), false);
		case EK_ISNULL:
			return mkcexp(psprintf("((%s) IS %sNULL)", compj(cx, vars, e->a), e->flag ? "NOT " : ""), true);
		case EK_COUNTSTAR:
			if (!cx->allow_agg)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "count(*) is only allowed in WITH and RETURN");
			if (cx->in_agg)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, e->pos, "aggregate functions cannot be nested");
			return mkcexp("pg_catalog.to_jsonb(pg_catalog.count(*))", false);
		case EK_FUNC:
			return comp_func(cx, vars, e);
		case EK_LISTCOMP:
			{
				char	   *al = next_alias(cx, "lc");
				char	   *list = compj(cx, vars, e->a);
				CVar	   *v = palloc0(sizeof(CVar));
				List	   *scope;

				v->name = e->str;
				v->kind = VK_VALUE;
				v->expr = psprintf("%s.x", al);
				scope = list_concat(list_make1(v), vars);
				return mkcexp(psprintf("CASE WHEN (%s) IS NOT NULL THEN (SELECT COALESCE(pg_catalog.jsonb_agg(%s ORDER BY %s.o), "
									   "'[]'::pg_catalog.jsonb) FROM %s(%s) WITH ORDINALITY %s(x, o)%s%s) END",
									   list, e->args ? compj(cx, scope, linitial(e->args)) : v->expr,
									   al, fn(cx, "unwind"), list, al,
									   e->b ? " WHERE " : "", e->b ? compb(cx, scope, e->b) : ""),
							  false);
			}
		case EK_CASE:
			initStringInfo(&b);
			appendStringInfoString(&b, "CASE");
			if (e->a)
				appendStringInfo(&b, " %s", compj(cx, vars, e->a));
			forboth(lc, e->args, lc2, e->keys)
			{
				if (e->a)
					appendStringInfo(&b, " WHEN %s", compj(cx, vars, lfirst(lc)));
				else
					appendStringInfo(&b, " WHEN %s", compb(cx, vars, lfirst(lc)));
				appendStringInfo(&b, " THEN %s", compj(cx, vars, lfirst(lc2)));
			}
			if (e->b)
				appendStringInfo(&b, " ELSE %s", compj(cx, vars, e->b));
			appendStringInfoString(&b, " END");
			return mkcexp(b.data, false);
		case EK_BIN:
			{
				const char *op = e->str;

				if (strcmp(op, "AND") == 0 || strcmp(op, "OR") == 0)
					return mkcexp(psprintf("(%s %s %s)", compb(cx, vars, e->a), op,
										   compb(cx, vars, e->b)), true);
				if (strcmp(op, "XOR") == 0)
					return mkcexp(psprintf("(%s <> %s)", compb(cx, vars, e->a),
										   compb(cx, vars, e->b)), true);
				if (strcmp(op, "=") == 0 || strcmp(op, "<>") == 0)
				{
					CExp		l = comp(cx, vars, e->a);
					CExp		r = comp(cx, vars, e->b);

					if (l.isbool && r.isbool)
						return mkcexp(psprintf("(%s %s %s)", l.sql, op, r.sql), true);
					return mkcexp(psprintf("(%s %s %s)", as_json(l), op, as_json(r)), true);
				}
				if (strcmp(op, "<") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "lt"), compj(cx, vars, e->a), compj(cx, vars, e->b)), true);
				if (strcmp(op, "<=") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "le"), compj(cx, vars, e->a), compj(cx, vars, e->b)), true);
				if (strcmp(op, ">") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "lt"), compj(cx, vars, e->b), compj(cx, vars, e->a)), true);
				if (strcmp(op, ">=") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "le"), compj(cx, vars, e->b), compj(cx, vars, e->a)), true);
				if (strcmp(op, "=~") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "regex"), compj(cx, vars, e->a), compj(cx, vars, e->b)), true);
				if (strcmp(op, "IN") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "in"), compj(cx, vars, e->a), compj(cx, vars, e->b)), true);
				if (strcmp(op, "STARTS") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "starts_with"), compj(cx, vars, e->a), compj(cx, vars, e->b)), true);
				if (strcmp(op, "ENDS") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "ends_with"), compj(cx, vars, e->a), compj(cx, vars, e->b)), true);
				if (strcmp(op, "CONTAINS") == 0)
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, "contains"), compj(cx, vars, e->a), compj(cx, vars, e->b)), true);
				{
					const char *h = NULL;

					if (strcmp(op, "+") == 0)
						h = "add";
					else if (strcmp(op, "-") == 0)
						h = "sub";
					else if (strcmp(op, "*") == 0)
						h = "mul";
					else if (strcmp(op, "/") == 0)
						h = "div";
					else if (strcmp(op, "%") == 0)
						h = "mod";
					else if (strcmp(op, "^") == 0)
						h = "pow";
					if (h == NULL)
						elog(ERROR, "unexpected Cypher operator \"%s\"", op);
					return mkcexp(psprintf("%s(%s, %s)", fn(cx, h), compj(cx, vars, e->a),
										   compj(cx, vars, e->b)), false);
				}
			}
	}
	elog(ERROR, "unexpected Cypher expression kind %d", (int) e->kind);
	return mkcexp(NULL, false);	/* keep compiler quiet */
}

/* ----------------------------------------------------------------
 * Pattern translation
 * ----------------------------------------------------------------
 */
typedef struct RelUse
{
	bool		varlen;
	char	   *expr;			/* eid (fixed) or eids text[] (varlen) */
} RelUse;

static List *
validate_types(CyCtx *cx, RelPat *r)
{
	List	   *res = NIL;
	ListCell   *lc;

	foreach(lc, r->types)
	{
		char	   *t = lfirst(lc);

		if (!find_elabel(cx, t))
			cy_error(cx, ERRCODE_UNDEFINED_OBJECT, r->pos,
					 "relationship type \"%s\" does not exist in graph \"%s\"", t, cx->graph);
		res = lappend(res, makeString(t));
	}
	return res;
}

static bool
types_enforced(CyCtx *cx, RelPat *r)
{
	ListCell   *lc;

	foreach(lc, cx->elabels)
	{
		ELabel	   *e = lfirst(lc);

		if (r->types != NIL && !list_member(validate_types(cx, r), makeString(e->label)))
			continue;
		if (!e->enforced)
			return false;
	}
	return true;
}

/*
 * Add a label name to *labels unless it is already there.
 */
static List *
add_label_once(List *labels, char *label)
{
	if (!list_member(labels, makeString(label)))
		labels = lappend(labels, makeString(label));
	return labels;
}

/*
 * Vertex labels that the near (or far) end of a fixed-length relationship
 * pattern can bind to, from the src/dst labels of its edge labels.
 */
static List *
endpoint_labels(CyCtx *cx, RelPat *r, bool far_end)
{
	List	   *types = validate_types(cx, r);
	List	   *res = NIL;
	ListCell   *lc;

	foreach(lc, cx->elabels)
	{
		ELabel	   *e = lfirst(lc);

		if (types != NIL && !list_member(types, makeString(e->label)))
			continue;
		if (r->dir == DIR_BOTH || !e->directed)
		{
			res = add_label_once(res, e->src_label);
			res = add_label_once(res, e->dst_label);
		}
		else if ((r->dir == DIR_OUT) == far_end)
			res = add_label_once(res, e->dst_label);
		else
			res = add_label_once(res, e->src_label);
	}
	return res;
}

/*
 * Existence check for an anonymous node whose id comes from an edge column
 * covered by a foreign key: the FK proves that the vertex row exists, but
 * FKs bypass privileges and row-level security, so the vertex table must
 * still be read as the calling user.  An EXISTS probe on the key (one per
 * possible label) does that without multiplying rows.
 */
static char *
vertex_exists(CyCtx *cx, List *labels, const char *idexpr)
{
	StringInfoData b;
	ListCell   *lc;
	bool		first = true;

	initStringInfo(&b);
	foreach(lc, labels)
	{
		VLabel	   *v = find_vlabel(cx, strVal(lfirst(lc)));

		if (v == NULL)
			continue;
		appendStringInfo(&b, "%sEXISTS (SELECT 1 FROM %s t WHERE t.%s = %s)",
						 first ? "" : " OR ", v->tbl, quote_identifier(v->key), idexpr);
		first = false;
	}
	if (first)
		appendStringInfoString(&b, "false");
	return b.data;
}

static void
add_prop_conds(CyCtx *cx, Stage *st, List *outer_vars, const char *props, List *keys, List *vals)
{
	ListCell   *lc,
			   *lc2;

	forboth(lc, keys, lc2, vals)
		st->where = lappend(st->where,
							psprintf("(%s -> %s) = %s", props, quote_literal_cstr(lfirst(lc)),
									 compj(cx, outer_vars, lfirst(lc2))));
}

/*
 * shortestPath((a)-[:T*min..max]-(b)) / allShortestPaths(...): a LATERAL
 * call of the C helper _graph_cypher_shortest() per (a, b) pair.  It runs
 * an unweighted breadth-first search through the edge relation used for
 * variable-length relationships (so privileges, RLS, as_of and undirected
 * labels behave the same) and returns each path as jsonb.
 */
static void
translate_shortest(CyCtx *cx, Stage *st, PathPat *p, CVar **nvars)
{
	RelPat	   *r = linitial(p->rels);
	List	   *types = validate_types(cx, r);
	int			maxh = r->varlen ? (r->maxh < 0 ? graph_cypher_max_hops : r->maxh) : 1;
	char	   *al = next_alias(cx, "sp");
	StringInfoData tb;
	ListCell   *lc;

	if (r->pkeys != NIL)
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, r->pos,
				 "property maps on the relationship of %s() are not supported",
				 p->shortest == SP_ALL ? "allShortestPaths" : "shortestPath");
	if (r->minh > 1)
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, r->pos,
				 "%s() supports a minimum length of 0 or 1",
				 p->shortest == SP_ALL ? "allShortestPaths" : "shortestPath");
	if (r->var && find_var(st->vars, r->var))
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, r->pos,
				 "variable `%s` is already declared; re-binding relationship variables is not supported",
				 r->var);
	if (!cx->sp_checked)
	{
		char	   *q = psprintf("SELECT pg_catalog.to_regproc(%s)",
								 quote_literal_cstr(fn(cx, "shortest")));
		bool		isnull;

		if (SPI_execute(q, true, 1) != SPI_OK_SELECT)
			elog(ERROR, "SPI_execute failed");
		(void) SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
		if (isnull)
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, p->pos,
					 "shortestPath() requires pg_graph 1.2; run ALTER EXTENSION pg_graph UPDATE");
		cx->sp_checked = true;
	}

	initStringInfo(&tb);
	if (types == NIL)
		appendStringInfoString(&tb, "NULL::pg_catalog.text[]");
	else
	{
		appendStringInfoString(&tb, "ARRAY[");
		foreach(lc, types)
			appendStringInfo(&tb, "%s%s", lc == list_head(types) ? "" : ", ",
							 quote_literal_cstr(strVal(lfirst(lc))));
		appendStringInfoString(&tb, "]::pg_catalog.text[]");
	}
	st->from = lappend(st->from,
					   psprintf("LATERAL %s(%s::pg_catalog.text, %s, %s, %s, %s, %s, %d, %d, %d, %s, $2) %s(path)",
								fn(cx, "shortest"), quote_literal_cstr(cx->graph),
								nvars[0]->id, nvars[0]->label, nvars[1]->id, nvars[1]->label,
								tb.data, r->dir, r->minh, maxh,
								p->shortest == SP_ALL ? "true" : "false", al));
	if (r->var)
	{
		CVar	   *v = palloc0(sizeof(CVar));

		v->name = r->var;
		v->kind = VK_VALUE;
		v->expr = psprintf("(%s.path -> 'relationships')", al);
		st->vars = lappend(st->vars, v);
	}
	if (p->pvar)
	{
		CVar	   *v = palloc0(sizeof(CVar));

		v->name = p->pvar;
		v->kind = VK_VALUE;
		v->ispath = true;
		v->expr = psprintf("%s.path", al);
		st->vars = lappend(st->vars, v);
	}
}

/* Translate the patterns of one MATCH clause into stage st. */
static void
translate_patterns(CyCtx *cx, Stage *st, List *patterns)
{
	ListCell   *plc;
	List	   *reluses = NIL;
	ListCell   *a,
			   *b;

	foreach(plc, patterns)
	{
		PathPat    *p = lfirst(plc);
		int			nn = list_length(p->nodes);
		char	  **ids = palloc0(sizeof(char *) * nn);
		List	  **probe = palloc0(sizeof(List *) * nn);
		CVar	  **nvars = palloc0(sizeof(CVar *) * nn);
		char	  **rparts = palloc0(sizeof(char *) * nn);	/* path pieces */
		char	  **inner = palloc0(sizeof(char *) * nn);
		bool		whole = (p->pvar != NULL || p->shortest != SP_NONE);
		int			i;

		if (p->pvar && find_var(st->vars, p->pvar))
			cy_error(cx, ERRCODE_DUPLICATE_ALIAS, p->pos,
					 "variable `%s` is already declared", p->pvar);

		/* nodes */
		for (i = 0; i < nn; i++)
		{
			NodePat    *n = list_nth(p->nodes, i);
			CVar	   *v = n->var ? find_var(st->vars, n->var) : NULL;
			ListCell   *lc;

			foreach(lc, n->labels)
				if (!find_vlabel(cx, lfirst(lc)))
					cy_error(cx, ERRCODE_UNDEFINED_OBJECT, n->pos,
							 "vertex label \"%s\" does not exist in graph \"%s\"",
							 (char *) lfirst(lc), cx->graph);
			if (v)
			{
				if (v->kind != VK_NODE)
					cy_error(cx, ERRCODE_DATATYPE_MISMATCH, n->pos,
							 "variable `%s` is already declared as a %s", n->var, kind_name(v->kind));
			}
			else
			{
				bool		elide = false;

				/*
				 * An anonymous, unconstrained node between fixed-length,
				 * FK-enforced relationships needs no vertex join: its id is
				 * taken from the edge, and an EXISTS probe on the possible
				 * vertex tables (added below) applies privileges and RLS.
				 */
				if (n->var == NULL && n->labels == NIL && n->pkeys == NIL && nn > 1 && !whole)
				{
					RelPat	   *rl = i > 0 ? list_nth(p->rels, i - 1) : NULL;
					RelPat	   *rr = i < nn - 1 ? list_nth(p->rels, i) : NULL;

					elide = (!rl || (!rl->varlen && types_enforced(cx, rl))) &&
						(!rr || (!rr->varlen && types_enforced(cx, rr)));
					if (elide)
						probe[i] = rl ? endpoint_labels(cx, rl, true)
							: endpoint_labels(cx, rr, false);
				}
				if (elide)
				{
					ids[i] = NULL;
					continue;
				}
				else
				{
					char	   *al = next_alias(cx, "n");
					List	   *lbl = NIL;

					if (n->labels != NIL)
						lbl = list_make1(makeString(linitial(n->labels)));
					st->from = lappend(st->from, psprintf("%s %s", vertex_rel(cx, lbl), al));
					v = palloc0(sizeof(CVar));
					v->name = n->var;
					v->kind = VK_NODE;
					v->id = psprintf("%s.id", al);
					v->label = psprintf("%s.label", al);
					v->props = psprintf("%s.props", al);
					st->vars = lappend(st->vars, v);
					if (list_length(n->labels) > 1)
						n->labels = list_delete_first(list_copy(n->labels));
					else
						n->labels = NIL;
				}
			}
			foreach(lc, n->labels)
				st->where = lappend(st->where, psprintf("%s = %s", v->label,
														quote_literal_cstr(lfirst(lc))));
			add_prop_conds(cx, st, st->vars, v->props, n->pkeys, n->pvals);
			ids[i] = v->id;
			nvars[i] = v;
		}

		if (p->shortest != SP_NONE)
		{
			translate_shortest(cx, st, p, nvars);
			continue;
		}

		/* relationships */
		for (i = 0; i < nn - 1; i++)
		{
			RelPat	   *r = list_nth(p->rels, i);
			List	   *types = validate_types(cx, r);
			char	   *al = next_alias(cx, r->varlen ? "vl" : "e");
			CVar	   *v;

			if (r->var && find_var(st->vars, r->var))
				cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, r->pos,
						 "variable `%s` is already declared; re-binding relationship variables is not supported",
						 r->var);
			if (!r->varlen)
			{
				const char *near_col = (r->dir == DIR_IN) ? "d" : "s";
				const char *far_col = (r->dir == DIR_IN) ? "s" : "d";
				char	   *nearx = psprintf("%s.%s", al, near_col);
				char	   *farx = psprintf("%s.%s", al, far_col);
				RelUse	   *u = palloc0(sizeof(RelUse));

				st->from = lappend(st->from, psprintf("%s %s", edge_rel(cx, types, r->dir == DIR_BOTH), al));
				if (ids[i])
					st->where = lappend(st->where, psprintf("%s = %s", nearx, ids[i]));
				else
					ids[i] = nearx;
				if (ids[i + 1])
					st->where = lappend(st->where, psprintf("%s = %s", farx, ids[i + 1]));
				else
					ids[i + 1] = farx;
				add_prop_conds(cx, st, st->vars, psprintf("%s.props", al), r->pkeys, r->pvals);
				v = palloc0(sizeof(CVar));
				v->name = r->var;
				v->kind = VK_REL;
				v->id = psprintf("%s.eid", al);
				v->label = psprintf("%s.type", al);
				v->props = psprintf("%s.props", al);
				v->start = psprintf("%s.sid", al);
				v->end = psprintf("%s.did", al);
				u->varlen = false;
				u->expr = v->id;
				reluses = lappend(reluses, u);
				rparts[i] = psprintf("pg_catalog.jsonb_build_array(%s)", rel_json(v));
			}
			else
			{
				int			maxh = r->maxh < 0 ? graph_cypher_max_hops : r->maxh;
				const char *cur = (r->dir == DIR_IN) ? "d" : "s";
				const char *nxt = (r->dir == DIR_IN) ? "s" : "d";
				StringInfoData q;
				Stage		tmp;
				ListCell   *lc;
				RelUse	   *u = palloc0(sizeof(RelUse));
				char	   *cte = next_alias(cx, "r");

				if (r->minh > maxh)
					cy_error(cx, ERRCODE_INVALID_PARAMETER_VALUE, r->pos,
							 "lower hop bound %d exceeds pg_graph.cypher_max_hops (%d)",
							 r->minh, graph_cypher_max_hops);
				Assert(ids[i] && ids[i + 1]);
				memset(&tmp, 0, sizeof(tmp));
				add_prop_conds(cx, &tmp, st->vars, "e.props", r->pkeys, r->pvals);
				initStringInfo(&q);
				/*
				 * For a named path the intermediate nodes are collected too,
				 * as [id, label] pairs (label of the far end of each step).
				 */
				appendStringInfo(&q,
								 "LATERAL (WITH RECURSIVE %s(endid, depth, eids, rels%s) AS ("
								 "SELECT %s, 0, ARRAY[]::pg_catalog.text[], '[]'::pg_catalog.jsonb%s "
								 "UNION ALL "
								 "SELECT e.%s, p.depth + 1, p.eids || e.eid, "
								 "p.rels || pg_catalog.jsonb_build_array(pg_catalog.jsonb_build_object("
								 "'id', e.eid, 'type', e.type, 'start', e.sid, 'end', e.did, 'properties', e.props))",
								 cte, whole ? ", nodes" : "", ids[i],
								 whole ? ", '[]'::pg_catalog.jsonb" : "", nxt);
				if (whole)
					appendStringInfo(&q,
									 ", p.nodes || pg_catalog.jsonb_build_array(pg_catalog.jsonb_build_array(e.%s, e.%sl))",
									 nxt, nxt);
				appendStringInfo(&q,
								 " FROM %s p JOIN %s e ON e.%s = p.endid "
								 "WHERE p.depth < %d AND NOT (e.eid = ANY (p.eids))",
								 cte, edge_rel_ext(cx, types, r->dir == DIR_BOTH, whole),
								 cur, maxh);
				foreach(lc, tmp.where)
					appendStringInfo(&q, " AND %s", (char *) lfirst(lc));
				appendStringInfo(&q, ") SELECT endid, eids, rels%s FROM %s WHERE depth >= %d) %s",
								 whole ? ", nodes" : "", cte, r->minh, al);
				rparts[i] = psprintf("%s.rels", al);
				if (whole)
					inner[i] = psprintf("(SELECT COALESCE(pg_catalog.jsonb_agg("
										"(SELECT pg_catalog.jsonb_build_object('id', v.id, 'label', v.label, 'properties', v.props) "
										"FROM %s v WHERE v.id = (x.n ->> 0)::pg_catalog.int8 AND v.label = (x.n ->> 1)) "
										"ORDER BY x.o), '[]'::pg_catalog.jsonb) "
										"FROM pg_catalog.jsonb_array_elements(%s.nodes) WITH ORDINALITY x(n, o) "
										"WHERE x.o < pg_catalog.jsonb_array_length(%s.nodes))",
										vertex_rel(cx, NIL), al, al);
				st->from = lappend(st->from, q.data);
				st->where = lappend(st->where, psprintf("%s.endid = %s", al, ids[i + 1]));
				v = palloc0(sizeof(CVar));
				v->name = r->var;
				v->kind = VK_VALUE;
				v->expr = psprintf("%s.rels", al);
				v->eids = psprintf("%s.eids", al);
				u->varlen = true;
				u->expr = v->eids;
				reluses = lappend(reluses, u);
			}
			if (r->var)
				st->vars = lappend(st->vars, v);
		}

		/* named path: {"nodes": [...], "relationships": [...]} */
		if (p->pvar)
		{
			StringInfoData nb;
			StringInfoData rb;
			CVar	   *pv = palloc0(sizeof(CVar));

			initStringInfo(&nb);
			initStringInfo(&rb);
			appendStringInfo(&nb, "pg_catalog.jsonb_build_array(%s)", node_json(nvars[0]));
			for (i = 0; i < nn - 1; i++)
			{
				if (inner[i])
					appendStringInfo(&nb, " || %s", inner[i]);
				appendStringInfo(&nb, " || pg_catalog.jsonb_build_array(%s)", node_json(nvars[i + 1]));
				appendStringInfo(&rb, "%s%s", i > 0 ? " || " : "", rparts[i]);
			}
			if (nn == 1)
				appendStringInfoString(&rb, "'[]'::pg_catalog.jsonb");
			pv->name = p->pvar;
			pv->kind = VK_VALUE;
			pv->ispath = true;
			pv->expr = psprintf("pg_catalog.jsonb_build_object('nodes', %s, 'relationships', %s)",
								nb.data, rb.data);
			st->vars = lappend(st->vars, pv);
		}

		/* privilege / RLS probes for vertex joins elided above */
		for (i = 0; i < nn; i++)
		{
			if (probe[i] != NIL)
			{
				Assert(ids[i] != NULL);
				st->where = lappend(st->where, vertex_exists(cx, probe[i], ids[i]));
			}
		}
	}

	/* relationship uniqueness within the clause */
	foreach(a, reluses)
	{
		RelUse	   *ua = lfirst(a);

		for_each_cell(b, reluses, lnext(reluses, a))
		{
			RelUse	   *ub = lfirst(b);

			if (!ua->varlen && !ub->varlen)
				st->where = lappend(st->where, psprintf("%s <> %s", ua->expr, ub->expr));
			else if (ua->varlen && ub->varlen)
				st->where = lappend(st->where, psprintf("NOT (%s && %s)", ua->expr, ub->expr));
			else if (ua->varlen)
				st->where = lappend(st->where, psprintf("NOT (%s = ANY (%s))", ub->expr, ua->expr));
			else
				st->where = lappend(st->where, psprintf("NOT (%s = ANY (%s))", ua->expr, ub->expr));
		}
	}
}

static void
append_from_where(StringInfo b, Stage *st)
{
	ListCell   *lc;

	if (st->from != NIL)
	{
		appendStringInfoString(b, " FROM ");
		foreach(lc, st->from)
		{
			if (lc != list_head(st->from))
				appendStringInfoString(b, ", ");
			appendStringInfoString(b, (char *) lfirst(lc));
		}
	}
	if (st->where != NIL)
	{
		appendStringInfoString(b, " WHERE ");
		foreach(lc, st->where)
		{
			if (lc != list_head(st->where))
				appendStringInfoString(b, " AND ");
			appendStringInfo(b, "(%s)", (char *) lfirst(lc));
		}
	}
}

/*
 * Export a variable as columns named <prefix>_*, appending to select list b;
 * returns the CVar that refers to them through relation alias 'rel'.
 */
static CVar *
export_var(StringInfo b, CVar *v, const char *name, const char *prefix, const char *rel)
{
	CVar	   *o = palloc0(sizeof(CVar));

	o->name = (char *) name;
	o->kind = v->kind;
	if (b->len > 0)
		appendStringInfoString(b, ", ");
	if (v->kind == VK_NODE || v->kind == VK_REL)
	{
		appendStringInfo(b, "%s AS %s_id, %s AS %s_label, %s AS %s_props",
						 v->id, prefix, v->label, prefix, v->props, prefix);
		o->id = psprintf("%s.%s_id", rel, prefix);
		o->label = psprintf("%s.%s_label", rel, prefix);
		o->props = psprintf("%s.%s_props", rel, prefix);
		if (v->kind == VK_REL)
		{
			appendStringInfo(b, ", %s AS %s_start, %s AS %s_end", v->start, prefix, v->end, prefix);
			o->start = psprintf("%s.%s_start", rel, prefix);
			o->end = psprintf("%s.%s_end", rel, prefix);
		}
	}
	else
	{
		appendStringInfo(b, "%s AS %s", v->expr, prefix);
		o->expr = psprintf("%s.%s", rel, prefix);
		o->ispath = v->ispath;
		if (v->eids)
		{
			appendStringInfo(b, ", %s AS %s_eids", v->eids, prefix);
			o->eids = psprintf("%s.%s_eids", rel, prefix);
		}
	}
	return o;
}

static void
translate_match(CyCtx *cx, Stage *st, Clause *c)
{
	if (!c->optional)
	{
		translate_patterns(cx, st, c->patterns);
		if (c->where)
		{
			cx->allow_agg = false;
			st->where = lappend(st->where, compb(cx, st->vars, c->where));
		}
		return;
	}
	else
	{
		Stage		sub;
		StringInfoData sel;
		StringInfoData q;
		char	   *oal = next_alias(cx, "o");
		List	   *newvars = NIL;
		ListCell   *lc;
		int			nold = list_length(st->vars);

		memset(&sub, 0, sizeof(sub));
		sub.vars = list_copy(st->vars);
		translate_patterns(cx, &sub, c->patterns);
		if (c->where)
		{
			cx->allow_agg = false;
			sub.where = lappend(sub.where, compb(cx, sub.vars, c->where));
		}
		initStringInfo(&sel);
		for_each_from(lc, sub.vars, nold)
		{
			CVar	   *v = lfirst(lc);

			newvars = lappend(newvars, export_var(&sel, v, v->name, next_alias(cx, "c"), oal));
		}
		if (sel.len == 0)
			appendStringInfoString(&sel, "true AS matched");
		initStringInfo(&q);
		appendStringInfo(&q, "LATERAL (SELECT q.* FROM (SELECT 1) u LEFT JOIN LATERAL (SELECT %s", sel.data);
		append_from_where(&q, &sub);
		appendStringInfo(&q, ") q ON true) %s", oal);
		st->from = lappend(st->from, q.data);
		st->vars = list_concat(st->vars, newvars);
	}
}


/* ---------------- CALL ---------------- */

/* SQL value for procedure argument e of type PA_* */
static char *
proc_arg_sql(CyCtx *cx, List *vars, CyExpr *e, int type)
{
	char	   *x;

	if (type == PA_VID && e->kind == EK_VAR)
	{
		CVar	   *v = find_var(vars, e->str);

		if (v && v->kind == VK_NODE)
			return v->id;
		if (v && v->kind == VK_REL)
			cy_error(cx, ERRCODE_DATATYPE_MISMATCH, e->pos,
					 "expected a node or an integer vertex key, got a relationship");
	}
	x = compj(cx, vars, e);
	switch (type)
	{
		case PA_VID:
			return psprintf("%s(%s)", fn13(cx, "vid", e->pos), x);
		case PA_INT:
			return psprintf("(%s)::pg_catalog.int4", x);
		case PA_FLOAT:
			return psprintf("(%s)::pg_catalog.float8", x);
		case PA_TEXT:
			return psprintf("((%s) #>> '{}')", x);
		case PA_TYPES:
			return psprintf("%s(%s)", fn13(cx, "textarr", e->pos), x);
		case PA_TIME:
			return psprintf("((%s) #>> '{}')::pg_catalog.timestamptz", x);
	}
	elog(ERROR, "unexpected procedure argument type %d", type);
	return NULL;
}

/* FROM item (alias al, columns c0, c1, ...) of a catalog procedure */
static char *
catalog_proc_sql(CyCtx *cx, const ProcDef *pd, const char *al)
{
	const char *base = strchr(pd->name, '.') + 1;
	StringInfoData b;
	ListCell   *lc;
	int			n = 0;

	initStringInfo(&b);
	if (strcmp(base, "labels") == 0)
	{
		foreach(lc, cx->vlabels)
			appendStringInfo(&b, "%s(%s)", n++ ? ", " : "(VALUES ",
							 json_string_literal(((VLabel *) lfirst(lc))->label));
		if (n == 0)
			appendStringInfoString(&b, "(SELECT NULL::pg_catalog.jsonb WHERE false");
		appendStringInfo(&b, ") %s(c0)", al);
	}
	else if (strcmp(base, "relationshipTypes") == 0)
	{
		foreach(lc, cx->elabels)
		{
			ELabel	   *e = lfirst(lc);

			appendStringInfo(&b, "%s(%s, %s, %s, '%s'::pg_catalog.jsonb)", n++ ? ", " : "(VALUES ",
							 json_string_literal(e->label),
							 e->src_label ? json_string_literal(e->src_label) : "NULL::pg_catalog.jsonb",
							 e->dst_label ? json_string_literal(e->dst_label) : "NULL::pg_catalog.jsonb",
							 e->directed ? "true" : "false");
		}
		if (n == 0)
			appendStringInfoString(&b, "(SELECT NULL::pg_catalog.jsonb, NULL::pg_catalog.jsonb, "
								   "NULL::pg_catalog.jsonb, NULL::pg_catalog.jsonb WHERE false");
		appendStringInfo(&b, ") %s(c0, c1, c2, c3)", al);
	}
	else if (strcmp(base, "propertyKeys") == 0)
	{
		/* properties are the columns of the label tables */
		appendStringInfoString(&b, "(SELECT DISTINCT pg_catalog.to_jsonb(a.attname::pg_catalog.text) "
							   "FROM pg_catalog.pg_attribute a WHERE a.attnum > 0 AND NOT a.attisdropped "
							   "AND a.attrelid IN (");
		foreach(lc, cx->vlabels)
			appendStringInfo(&b, "%s%s::pg_catalog.regclass", n++ ? ", " : "",
							 quote_literal_cstr(((VLabel *) lfirst(lc))->tbl));
		foreach(lc, cx->elabels)
			appendStringInfo(&b, "%s%s::pg_catalog.regclass", n++ ? ", " : "",
							 quote_literal_cstr(((ELabel *) lfirst(lc))->tbl));
		if (n == 0)
			appendStringInfoString(&b, "NULL");
		appendStringInfo(&b, ")) %s(c0)", al);
	}
	else if (strcmp(base, "procedures") == 0)
	{
		const ProcDef *p;

		for (p = procs; p->name; p++)
		{
			StringInfoData y;
			int			i;

			initStringInfo(&y);
			appendStringInfoString(&y, "pg_catalog.jsonb_build_array(");
			for (i = 0; i < proc_ncols(p); i++)
				appendStringInfo(&y, "%s%s::pg_catalog.text", i ? ", " : "",
								 quote_literal_cstr(p->cols[i].yield));
			appendStringInfoChar(&y, ')');
			appendStringInfo(&b, "%s(%s, %s, %s)", n++ ? ", " : "(VALUES ",
							 json_string_literal(p->name), json_string_literal(proc_signature(p)), y.data);
		}
		appendStringInfo(&b, ") %s(c0, c1, c2)", al);
	}
	else
		elog(ERROR, "unexpected catalog procedure %s", pd->name);
	return b.data;
}

static void
translate_call(CyCtx *cx, Stage *st, Clause *c)
{
	const ProcDef *pd = find_proc(cx, c->proc, c->pos);
	int			nargs = list_length(c->exprs);
	int			maxargs = proc_nargs(pd);
	int			ncols = proc_ncols(pd);
	char	   *al = next_alias(cx, "pc");
	char	   *nal = NULL;
	List	   *items = c->yields;
	List	   *newvars = NIL;
	ListCell   *lc;
	int			i;

	if (nargs < pd->nreq || nargs > maxargs)
	{
		if (pd->nreq == maxargs)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, c->pos, "procedure %s() takes %d argument%s: %s",
					 pd->name, maxargs, maxargs == 1 ? "" : "s", proc_signature(pd));
		cy_error(cx, ERRCODE_SYNTAX_ERROR, c->pos, "procedure %s() takes %d to %d arguments: %s",
				 pd->name, pd->nreq, maxargs, proc_signature(pd));
	}
	cx->allow_agg = false;

	if (pd->func)
	{
		StringInfoData b;

		initStringInfo(&b);
		appendStringInfo(&b, "LATERAL %s.%s(graph => %s::pg_catalog.text", cx->schema, pd->func,
						 quote_literal_cstr(cx->graph));
		i = 0;
		foreach(lc, c->exprs)
		{
			appendStringInfo(&b, ", %s => %s", pd->args[i].param,
							 proc_arg_sql(cx, st->vars, lfirst(lc), pd->args[i].type));
			i++;
		}
		if (pd->as_of)
			appendStringInfoString(&b, ", as_of => $2");
		appendStringInfo(&b, ") %s", al);
		st->from = lappend(st->from, b.data);

		/* vertex keys -> nodes, read as the caller */
		for (i = 0; i < ncols; i++)
		{
			if (!pd->cols[i].isnode)
				continue;
			nal = next_alias(cx, "pn");
			st->from = lappend(st->from, psprintf("%s %s", vertex_rel(cx, NIL), nal));
			st->where = lappend(st->where, psprintf("%s.id = %s.%s", nal, al, pd->cols[i].sql));
		}
	}
	else
		st->from = lappend(st->from, catalog_proc_sql(cx, pd, al));

	/* YIELD (no YIELD / YIELD *: every column under its own name) */
	if (items == NIL)
	{
		for (i = 0; i < ncols; i++)
		{
			YieldItem  *y = palloc0(sizeof(YieldItem));

			y->name = y->alias = (char *) pd->cols[i].yield;
			y->pos = c->pos;
			items = lappend(items, y);
		}
	}
	foreach(lc, items)
	{
		YieldItem  *y = lfirst(lc);
		CVar	   *v;

		for (i = 0; i < ncols; i++)
			if (strcmp(pd->cols[i].yield, y->name) == 0)
				break;
		if (i == ncols)
			cy_error(cx, ERRCODE_UNDEFINED_COLUMN, y->pos,
					 "procedure %s() has no output column `%s`; it yields %s",
					 pd->name, y->name, proc_yields(pd));
		if (find_var(st->vars, y->alias) || find_var(newvars, y->alias))
			cy_error(cx, ERRCODE_DUPLICATE_ALIAS, y->pos, "variable `%s` is already declared", y->alias);
		v = palloc0(sizeof(CVar));
		v->name = y->alias;
		if (pd->cols[i].isnode)
		{
			v->kind = VK_NODE;
			v->id = psprintf("%s.id", nal);
			v->label = psprintf("%s.label", nal);
			v->props = psprintf("%s.props", nal);
		}
		else
		{
			v->kind = VK_VALUE;
			v->expr = pd->func ? psprintf("pg_catalog.to_jsonb(%s.%s)", al, pd->cols[i].sql)
				: psprintf("%s.%s", al, pd->cols[i].sql);
		}
		newvars = lappend(newvars, v);
	}
	st->vars = list_concat(st->vars, newvars);
	if (c->where)
		st->where = lappend(st->where, compb(cx, st->vars, c->where));
}

/*
 * WITH / RETURN.  Builds
 *   inner: SELECT [DISTINCT] cols FROM ... WHERE ... [GROUP BY ...]
 * and returns either the new stage (WITH) or the final SQL (RETURN).
 */
static char *
translate_projection(CyCtx *cx, Stage *st, Projection *pr, bool is_return, Stage *newst)
{
	List	   *items = NIL;
	ListCell   *lc;
	StringInfoData sel;
	StringInfoData grp;
	StringInfoData inner;
	StringInfoData ord;
	List	   *item_sql = NIL; /* compiled jsonb text per item (value items) */
	List	   *item_col = NIL; /* p.<col> reference per item */
	List	   *overlay = NIL;
	List	   *outvars = NIL;
	bool		agg = false;
	char	   *wal = next_alias(cx, is_return ? "p" : "w");

	/* expand * */
	if (pr->star)
	{
		foreach(lc, st->vars)
		{
			CVar	   *v = lfirst(lc);
			ProjItem   *it;

			if (v->name == NULL || find_var(overlay, v->name))
				continue;
			it = palloc0(sizeof(ProjItem));
			it->e = mkexpr(EK_VAR, pr->pos);
			it->e->str = v->name;
			it->alias = v->name;
			it->pos = pr->pos;
			items = lappend(items, it);
			overlay = lappend(overlay, v);	/* only for duplicate detection */
		}
		overlay = NIL;
		if (items == NIL && pr->items == NIL)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, pr->pos, "%s * has no variables in scope",
					 is_return ? "RETURN" : "WITH");
	}
	items = list_concat(items, pr->items);

	/* duplicate aliases */
	foreach(lc, items)
	{
		ProjItem   *it = lfirst(lc);
		ListCell   *lc2;

		for_each_cell(lc2, items, lnext(items, lc))
			if (strcmp(((ProjItem *) lfirst(lc2))->alias, it->alias) == 0)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, ((ProjItem *) lfirst(lc2))->pos,
						 "duplicate column name \"%s\"", it->alias);
		if (has_agg(it->e))
			agg = true;
	}

	initStringInfo(&sel);
	initStringInfo(&grp);
	foreach(lc, items)
	{
		ProjItem   *it = lfirst(lc);
		char	   *col = next_alias(cx, "c");
		CVar	   *src = (it->e->kind == EK_VAR) ? find_var(st->vars, it->e->str) : NULL;
		bool		itagg = has_agg(it->e);

		if (it->e->kind == EK_VAR && src == NULL)
			cy_error(cx, ERRCODE_UNDEFINED_COLUMN, it->e->pos, "variable `%s` is not defined", it->e->str);
		if (!is_return && src && src->kind != VK_VALUE)
		{
			/* structured export keeps node/relationship semantics */
			CVar	   *o;
			CVar	   *ov = palloc(sizeof(CVar));

			o = export_var(&sel, src, it->alias, col, wal);
			outvars = lappend(outvars, o);
			*ov = *src;
			ov->name = it->alias;
			overlay = lappend(overlay, ov);
			item_sql = lappend(item_sql, NULL);
			item_col = lappend(item_col, psprintf("%s.%s_id", "p", col));
			if (agg)
			{
				if (grp.len > 0)
					appendStringInfoString(&grp, ", ");
				appendStringInfo(&grp, "%s, %s, %s", src->id, src->label, src->props);
				if (src->kind == VK_REL)
					appendStringInfo(&grp, ", %s, %s", src->start, src->end);
			}
		}
		else
		{
			char	   *x;
			CVar	   *ov = palloc0(sizeof(CVar));

			cx->allow_agg = true;
			x = compj(cx, st->vars, it->e);
			cx->allow_agg = false;
			if (sel.len > 0)
				appendStringInfoString(&sel, ", ");
			appendStringInfo(&sel, "%s AS %s", x, col);
			if (!is_return)
			{
				CVar	   *o = palloc0(sizeof(CVar));

				o->name = it->alias;
				o->kind = VK_VALUE;
				o->expr = psprintf("%s.%s", wal, col);
				o->ispath = (src && src->ispath);
				if (src && src->eids)
				{
					appendStringInfo(&sel, ", %s AS %s_eids", src->eids, col);
					o->eids = psprintf("%s.%s_eids", wal, col);
				}
				outvars = lappend(outvars, o);
			}
			ov->name = it->alias;
			ov->kind = VK_VALUE;
			ov->expr = x;
			ov->ispath = (src && src->ispath);
			overlay = lappend(overlay, ov);
			item_sql = lappend(item_sql, x);
			item_col = lappend(item_col, psprintf("p.%s", col));
			if (agg && !itagg)
			{
				if (grp.len > 0)
					appendStringInfoString(&grp, ", ");
				appendStringInfoString(&grp, x);
			}
		}
	}

	/* ORDER BY */
	initStringInfo(&ord);
	foreach(lc, pr->order)
	{
		SortItem   *s = lfirst(lc);
		char	   *ref = NULL;
		bool		idref = false;	/* ref is the int8 id of an exported node/rel */
		ListCell   *ilc,
				   *slc,
				   *clc;

		if (s->e->kind == EK_VAR)
		{
			forthree(ilc, items, slc, item_sql, clc, item_col)
			{
				if (strcmp(((ProjItem *) lfirst(ilc))->alias, s->e->str) == 0)
				{
					ref = lfirst(clc);
					idref = (lfirst(slc) == NULL);
					break;
				}
			}
		}
		if (ref == NULL)
		{
			char	   *x;
			List	   *scope = list_concat(list_copy(overlay), st->vars);

			cx->allow_agg = agg;
			x = compj(cx, scope, s->e);
			cx->allow_agg = false;
			forboth(slc, item_sql, clc, item_col)
			{
				if (lfirst(slc) && strcmp((char *) lfirst(slc), x) == 0)
				{
					ref = lfirst(clc);
					break;
				}
			}
			if (ref == NULL)
			{
				char	   *ocol;

				if (pr->distinct)
					cy_error(cx, ERRCODE_SYNTAX_ERROR, pr->pos,
							 "ORDER BY after DISTINCT may only refer to projected expressions");
				ocol = next_alias(cx, "o");
				appendStringInfo(&sel, "%s%s AS %s", sel.len > 0 ? ", " : "", x, ocol);
				ref = psprintf("p.%s", ocol);
			}
		}
		/* sort values by the Cypher sort key, not by jsonb's native order */
		if (idref)
			appendStringInfo(&ord, "%s%s%s", ord.len > 0 ? ", " : "", ref, s->desc ? " DESC" : "");
		else
			appendStringInfo(&ord, "%s%s(%s)%s", ord.len > 0 ? ", " : "", fn(cx, "sortkey"), ref,
							 s->desc ? " DESC" : "");
	}

	initStringInfo(&inner);
	appendStringInfo(&inner, "SELECT %s%s", pr->distinct ? "DISTINCT " : "",
					 sel.len > 0 ? sel.data : "1 AS dummy");
	append_from_where(&inner, st);
	if (agg && grp.len > 0)
		appendStringInfo(&inner, " GROUP BY %s", grp.data);

	{
		StringInfoData outer;
		StringInfoData tail;

		initStringInfo(&tail);
		if (ord.len > 0)
			appendStringInfo(&tail, " ORDER BY %s", ord.data);
		if (pr->skip)
			appendStringInfo(&tail, " OFFSET (%s)::pg_catalog.int8", compj(cx, NIL, pr->skip));
		if (pr->limit)
			appendStringInfo(&tail, " LIMIT (%s)::pg_catalog.int8", compj(cx, NIL, pr->limit));

		initStringInfo(&outer);
		if (is_return)
		{
			ListCell   *ilc,
					   *clc;

			appendStringInfoString(&outer, "SELECT pg_catalog.jsonb_build_object(");
			cx->ret_aliases = NIL;
			forboth(ilc, items, clc, item_col)
			{
				ProjItem   *it = lfirst(ilc);

				if (ilc != list_head(items))
					appendStringInfoString(&outer, ", ");
				appendStringInfo(&outer, "%s::pg_catalog.text, %s", quote_literal_cstr(it->alias),
								 (char *) lfirst(clc));
				cx->ret_aliases = lappend(cx->ret_aliases, it->alias);
			}
			if (list_length(items) > 50)
				cy_error(cx, ERRCODE_PROGRAM_LIMIT_EXCEEDED, pr->pos, "RETURN supports at most 50 columns");
			appendStringInfo(&outer, ") AS result FROM (%s) p%s", inner.data, tail.data);
			return outer.data;
		}
		appendStringInfo(&outer, "(SELECT * FROM (%s) p%s) %s", inner.data, tail.data, wal);
		memset(newst, 0, sizeof(Stage));
		newst->from = list_make1(outer.data);
		newst->vars = outvars;
		return NULL;
	}
}

/*
 * Translate read clauses into *st.  Returns the final SQL if the list ends
 * with RETURN, otherwise NULL (st then describes the bindings in scope).
 */
static char *
translate_clauses(CyCtx *cx, Stage *stp, List *clauses)
{
	Stage		st = *stp;
	ListCell   *lc;

	foreach(lc, clauses)
	{
		Clause	   *c = lfirst(lc);

		switch (c->kind)
		{
			case CK_MATCH:
				translate_match(cx, &st, c);
				break;
			case CK_UNWIND:
				{
					char	   *al = next_alias(cx, "u");
					CVar	   *v;

					if (find_var(st.vars, c->var))
						cy_error(cx, ERRCODE_DUPLICATE_ALIAS, c->pos, "variable `%s` is already declared", c->var);
					cx->allow_agg = false;
					st.from = lappend(st.from, psprintf("LATERAL %s(%s) %s(v)",
														fn(cx, "unwind"), compj(cx, st.vars, c->expr), al));
					v = palloc0(sizeof(CVar));
					v->name = c->var;
					v->kind = VK_VALUE;
					v->expr = psprintf("%s.v", al);
					st.vars = lappend(st.vars, v);
					break;
				}
			case CK_WITH:
				{
					Stage		ns;

					translate_projection(cx, &st, c->proj, false, &ns);
					st = ns;
					if (c->where)
					{
						cx->allow_agg = false;
						st.where = lappend(st.where, compb(cx, st.vars, c->where));
					}
					break;
				}
			case CK_CALL:
				translate_call(cx, &st, c);
				break;
			case CK_RETURN:
				*stp = st;
				return translate_projection(cx, &st, c->proj, true, NULL);
			default:
				elog(ERROR, "unexpected Cypher write clause in read translation");
		}
	}
	*stp = st;
	return NULL;
}

static char *
translate_single(CyCtx *cx, List *clauses)
{
	Stage		st;
	char	   *sql;

	memset(&st, 0, sizeof(st));
	sql = translate_clauses(cx, &st, clauses);
	if (sql == NULL)
		elog(ERROR, "Cypher query without RETURN");
	return sql;
}

static char *
translate_query(CyCtx *cx)
{
	StringInfoData out;
	List	   *first_aliases = NIL;
	bool		first = true;

	lex(cx);
	initStringInfo(&out);
	for (;;)
	{
		List	   *clauses;
		char	   *sql;
		Tok		   *t;
		int			upos = peek(cx)->pos;

		clauses = parse_single_query(cx);
		sql = translate_single(cx, clauses);
		if (first)
		{
			first_aliases = cx->ret_aliases;
			appendStringInfoString(&out, sql);
		}
		else
		{
			ListCell   *a,
					   *b;
			bool		same = list_length(first_aliases) == list_length(cx->ret_aliases);

			if (same)
				forboth(a, first_aliases, b, cx->ret_aliases)
					if (strcmp(lfirst(a), lfirst(b)) != 0)
						same = false;
			if (!same)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, upos,
						 "all sub queries in a UNION must have the same column names");
			appendStringInfo(&out, "(%s)", sql);
		}
		t = peek(cx);
		if (tok_is_kw(t, "UNION"))
		{
			advance(cx);
			if (first)
			{
				char	   *s = pstrdup(out.data);

				resetStringInfo(&out);
				appendStringInfo(&out, "(%s)", s);
			}
			appendStringInfoString(&out, accept_kw(cx, "ALL") ? " UNION ALL " : " UNION ");
			first = false;
			continue;
		}
		accept_op(cx, ";");
		if (peek(cx)->type != TK_EOF)
			syntax_error(cx, "end of query");
		break;
	}
	return out.data;
}

/* ----------------------------------------------------------------
 * Catalog
 * ----------------------------------------------------------------
 */
static void
load_catalog(CyCtx *cx)
{
	Oid			extoid = get_extension_oid("pg_graph", false);
	char	   *nsp = get_namespace_name(get_extension_schema(extoid));
	Oid			types[1] = {TEXTOID};
	Datum		vals[1];
	StringInfoData q;
	int			ret;
	uint64		i;

	if (nsp == NULL)
		elog(ERROR, "could not find schema of extension pg_graph");
	cx->schema = pstrdup(quote_identifier(nsp));
	vals[0] = CStringGetTextDatum(cx->graph);

	initStringInfo(&q);
	appendStringInfo(&q, "SELECT 1 FROM %s.pg_graph_graphs WHERE graph_name = $1", cx->schema);
	ret = SPI_execute_with_args(q.data, 1, types, vals, NULL, true, 1);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute_with_args failed: %s", SPI_result_code_string(ret));
	if (SPI_processed == 0)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("graph \"%s\" does not exist", cx->graph)));

	resetStringInfo(&q);
	appendStringInfo(&q, "SELECT label, table_name::pg_catalog.text, key_column::pg_catalog.text "
					 "FROM %s.pg_graph_vertex_labels WHERE graph_name = $1 ORDER BY label",
					 cx->schema);
	ret = SPI_execute_with_args(q.data, 1, types, vals, NULL, true, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute_with_args failed: %s", SPI_result_code_string(ret));
	for (i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	desc = SPI_tuptable->tupdesc;
		VLabel	   *v = palloc0(sizeof(VLabel));

		v->label = SPI_getvalue(tup, desc, 1);
		v->tbl = SPI_getvalue(tup, desc, 2);
		v->key = SPI_getvalue(tup, desc, 3);
		cx->vlabels = lappend(cx->vlabels, v);
	}

	resetStringInfo(&q);
	appendStringInfo(&q, "SELECT label, table_name::pg_catalog.text, src_column::pg_catalog.text, "
					 "dst_column::pg_catalog.text, valid_from_column::pg_catalog.text, "
					 "valid_to_column::pg_catalog.text, directed::pg_catalog.text, enforced::pg_catalog.text, "
					 "src_label, dst_label, on_delete_cascade::pg_catalog.text "
					 "FROM %s.pg_graph_edge_labels WHERE graph_name = $1 ORDER BY label",
					 cx->schema);
	ret = SPI_execute_with_args(q.data, 1, types, vals, NULL, true, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute_with_args failed: %s", SPI_result_code_string(ret));
	for (i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	desc = SPI_tuptable->tupdesc;
		ELabel	   *e = palloc0(sizeof(ELabel));

		e->label = SPI_getvalue(tup, desc, 1);
		e->tbl = SPI_getvalue(tup, desc, 2);
		e->src = SPI_getvalue(tup, desc, 3);
		e->dst = SPI_getvalue(tup, desc, 4);
		e->vf = SPI_getvalue(tup, desc, 5);
		e->vt = SPI_getvalue(tup, desc, 6);
		e->directed = strcmp(SPI_getvalue(tup, desc, 7), "true") == 0;
		e->enforced = strcmp(SPI_getvalue(tup, desc, 8), "true") == 0;
		e->src_label = SPI_getvalue(tup, desc, 9);
		e->dst_label = SPI_getvalue(tup, desc, 10);
		e->cascade = strcmp(SPI_getvalue(tup, desc, 11), "true") == 0;
		cx->elabels = lappend(cx->elabels, e);
	}
}

/* Set up the context from (graph, query, params) arguments. */
static void
init_ctx(CyCtx *cx, FunctionCallInfo fcinfo)
{
	memset(cx, 0, sizeof(*cx));
	if (PG_ARGISNULL(0))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("graph must not be NULL")));
	if (PG_ARGISNULL(1))
		ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("query must not be NULL")));
	cx->graph = text_to_cstring(PG_GETARG_TEXT_PP(0));
	cx->query = text_to_cstring(PG_GETARG_TEXT_PP(1));
	if (PG_NARGS() > 2 && !PG_ARGISNULL(2))
		cx->params = PG_GETARG_JSONB_P(2);
	else
		cx->params = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum("{}")));
	if (!JB_ROOT_IS_OBJECT(cx->params) || JB_ROOT_IS_SCALAR(cx->params))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("params must be a jsonb object")));
}

/* ----------------------------------------------------------------
 * Write execution (graph_cypher_exec)
 *
 * A query with write clauses runs as a pipeline over a binding table
 * held in memory: each row is an array of jsonb values, one per variable
 * in scope (nodes and relationships in the same JSON shape that RETURN
 * produces).  Maximal runs of read clauses are translated to one SQL
 * statement each, seeded from the current bindings (passed as jsonb[]
 * parameters and unnested); write clauses are executed row by row, in
 * order, as ordinary INSERT / UPDATE / DELETE statements on the label
 * tables, run through SPI as the calling user so that privileges, RLS,
 * constraints (pg_graph's NOT NULL + FOREIGN KEY edge enforcement and
 * property rules) and triggers all apply.  Each statement sees the
 * effects of the previous ones.
 *
 * Entities are identified by (label, key) for nodes and by the
 * relationship id "TYPE:tableoid(ctid)" for relationships; entmap records
 * the latest JSON of every entity changed by this query so that all
 * bindings of the same entity see SET / DELETE results.
 * ----------------------------------------------------------------
 */

/* parameters of per-row write statements */
#define WP_A 3					/* int8: node key / src key */
#define WP_B 4					/* int8: dst key */
#define WP_MAP 5				/* jsonb: map value */
#define WP_OID 6				/* text: relationship tableoid */
#define WP_TID 7				/* text: relationship ctid */
#define WP_NFIXED 7				/* binding variables follow as jsonb */

typedef struct BVar
{
	char	   *name;
	VarKind		kind;
	bool		ispath;
} BVar;

typedef struct Bindings
{
	List	   *schema;			/* BVar* */
	List	   *rows;			/* Jsonb ** (one per schema entry) */
} Bindings;

typedef struct EntKey
{
	int64		id;
	uint32		relid;
	uint32		blk;
	int32		lbl;
	uint16		off;
	bool		isrel;
} EntKey;

typedef struct EntEntry
{
	EntKey		key;
	Jsonb	   *json;
	bool		deleted;
} EntEntry;

typedef struct PlanEnt
{
	const void *owner;
	int			lbl;
	int			variant;
	SPIPlanPtr	plan;
} PlanEnt;

typedef struct WArgs
{
	int64		a;
	int64		b;
	bool		has_a;
	bool		has_b;
	Jsonb	   *map;
	char	   *oid;
	char	   *tid;
} WArgs;

#define ENT_NONE 0
#define ENT_NODE 1
#define ENT_REL 2
#define ENT_PATH 3

static JsonbValue *
jb_get(Jsonb *j, const char *k)
{
	if (j == NULL || !JB_ROOT_IS_OBJECT(j))
		return NULL;
	return getKeyJsonValueFromContainer(&j->root, k, strlen(k), NULL);
}

static char *
jb_str(Jsonb *j, const char *k)
{
	JsonbValue *v = jb_get(j, k);

	if (v == NULL || v->type != jbvString)
		return NULL;
	return pnstrdup(v->val.string.val, v->val.string.len);
}

static bool
jb_int8(Jsonb *j, const char *k, int64 *out)
{
	JsonbValue *v = jb_get(j, k);

	if (v == NULL || v->type != jbvNumeric)
		return false;
	*out = DatumGetInt64(DirectFunctionCall1(numeric_int8, NumericGetDatum(v->val.numeric)));
	return true;
}

static int
ent_kind(Jsonb *j)
{
	if (j == NULL || !JB_ROOT_IS_OBJECT(j))
		return ENT_NONE;
	if (jb_get(j, "nodes") && jb_get(j, "relationships"))
		return ENT_PATH;
	if (jb_get(j, "id") && jb_get(j, "properties"))
	{
		if (jb_get(j, "label"))
			return ENT_NODE;
		if (jb_get(j, "type"))
			return ENT_REL;
	}
	return ENT_NONE;
}

static int
vlabel_index(CyCtx *cx, const char *label)
{
	ListCell   *lc;

	if (label == NULL)
		return -1;
	foreach(lc, cx->vlabels)
		if (strcmp(((VLabel *) lfirst(lc))->label, label) == 0)
			return foreach_current_index(lc);
	return -1;
}

static int
elabel_index(CyCtx *cx, const char *label)
{
	ListCell   *lc;

	if (label == NULL)
		return -1;
	foreach(lc, cx->elabels)
		if (strcmp(((ELabel *) lfirst(lc))->label, label) == 0)
			return foreach_current_index(lc);
	return -1;
}

/* split a relationship id "TYPE:tableoid(blk,off)" */
static bool
parse_eid(const char *eid, char **oidstr, char **tidstr)
{
	const char *c;
	const char *paren;

	if (eid == NULL || (c = strrchr(eid, ':')) == NULL ||
		(paren = strchr(c, '(')) == NULL || paren == c + 1)
		return false;
	*oidstr = pnstrdup(c + 1, paren - c - 1);
	*tidstr = pstrdup(paren);
	return true;
}

static bool
ent_key(CyCtx *cx, Jsonb *j, EntKey *k)
{
	int			kind = ent_kind(j);

	memset(k, 0, sizeof(*k));
	if (kind == ENT_NODE)
	{
		k->lbl = vlabel_index(cx, jb_str(j, "label"));
		return k->lbl >= 0 && jb_int8(j, "id", &k->id);
	}
	if (kind == ENT_REL)
	{
		char	   *o,
				   *t;
		unsigned int blk,
					off;

		if (!parse_eid(jb_str(j, "id"), &o, &t) ||
			sscanf(t, "(%u,%u)", &blk, &off) != 2)
			return false;
		k->isrel = true;
		k->lbl = elabel_index(cx, jb_str(j, "type"));
		k->relid = (uint32) strtoul(o, NULL, 10);
		k->blk = blk;
		k->off = (uint16) off;
		return k->lbl >= 0;
	}
	return false;
}

/* latest JSON of an entity (follows relationship re-identification) */
static Jsonb *
ent_resolve(CyCtx *cx, Jsonb *j)
{
	int			guard;

	if (j == NULL || hash_get_num_entries(cx->entmap) == 0)
		return j;
	for (guard = 0; j != NULL && guard < 1000000; guard++)
	{
		EntKey		k;
		EntEntry   *e;

		if (!ent_key(cx, j, &k))
			return j;
		e = hash_search(cx->entmap, &k, HASH_FIND, NULL);
		if (e == NULL || e->json == j)
			return j;
		if (!k.isrel)
			return e->json;
		j = e->json;
	}
	return j;
}

static void
ent_set(CyCtx *cx, Jsonb *oldj, Jsonb *newj, bool deleted)
{
	EntKey		k;
	EntEntry   *e;
	bool		found;

	if (!ent_key(cx, oldj, &k))
		return;
	e = hash_search(cx->entmap, &k, HASH_ENTER, &found);
	if (!found)
	{
		e->json = oldj;
		e->deleted = false;
	}
	if (newj)
		e->json = newj;
	if (deleted)
		e->deleted = true;
}

static bool
ent_deleted(CyCtx *cx, Jsonb *j)
{
	EntKey		k;
	EntEntry   *e;

	if (!ent_key(cx, j, &k))
		return false;
	e = hash_search(cx->entmap, &k, HASH_FIND, NULL);
	return e != NULL && e->deleted;
}

/* ---------------- label table columns ---------------- */

static List *
load_cols(const char *tbl)
{
	Oid			types[1] = {TEXTOID};
	Datum		vals[1];
	List	   *res = NIL;
	int			ret;
	uint64		i;

	vals[0] = CStringGetTextDatum(tbl);
	ret = SPI_execute_with_args("SELECT a.attname::pg_catalog.text, "
								"(a.atthasdef OR a.attidentity <> '' OR a.attgenerated <> '')::pg_catalog.text, "
								"(a.attgenerated <> '' OR a.attidentity = 'a')::pg_catalog.text "
								"FROM pg_catalog.pg_attribute a "
								"WHERE a.attrelid = $1::pg_catalog.regclass AND a.attnum > 0 "
								"AND NOT a.attisdropped ORDER BY a.attnum",
								1, types, vals, NULL, true, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute_with_args failed: %s", SPI_result_code_string(ret));
	for (i = 0; i < SPI_processed; i++)
	{
		ColInfo    *c = palloc0(sizeof(ColInfo));
		HeapTuple	tup = SPI_tuptable->vals[i];
		TupleDesc	desc = SPI_tuptable->tupdesc;

		c->name = SPI_getvalue(tup, desc, 1);
		c->hasdef = strcmp(SPI_getvalue(tup, desc, 2), "true") == 0;
		c->noassign = strcmp(SPI_getvalue(tup, desc, 3), "true") == 0;
		res = lappend(res, c);
	}
	SPI_freetuptable(SPI_tuptable);
	return res;
}

static List *
vcols(VLabel *v)
{
	if (!v->cols_loaded)
	{
		v->cols = load_cols(v->tbl);
		v->cols_loaded = true;
	}
	return v->cols;
}

static List *
ecols(ELabel *e)
{
	if (!e->cols_loaded)
	{
		e->cols = load_cols(e->tbl);
		e->cols_loaded = true;
	}
	return e->cols;
}

static ColInfo *
find_col(List *cols, const char *name)
{
	ListCell   *lc;

	foreach(lc, cols)
		if (strcmp(((ColInfo *) lfirst(lc))->name, name) == 0)
			return lfirst(lc);
	return NULL;
}

static void
check_prop(CyCtx *cx, int pos, List *cols, bool isrel, const char *label, const char *prop)
{
	if (find_col(cols, prop) == NULL)
		cy_error(cx, ERRCODE_UNDEFINED_COLUMN, pos, "%s \"%s\" has no property \"%s\"",
				 isrel ? "relationship type" : "label", label, prop);
}

/* ---------------- SQL fragments ---------------- */

static char *
node_ret(VLabel *v)
{
	return psprintf("pg_catalog.jsonb_build_object('id', t.%s::pg_catalog.int8, 'label', %s::pg_catalog.text, "
					"'properties', pg_catalog.jsonb_strip_nulls(pg_catalog.to_jsonb(t)))",
					quote_identifier(v->key), quote_literal_cstr(v->label));
}

static char *
rel_ret(ELabel *e)
{
	return psprintf("pg_catalog.jsonb_build_object('id', %s || ':' || t.tableoid::pg_catalog.oid::pg_catalog.text || t.ctid::pg_catalog.text, "
					"'type', %s::pg_catalog.text, 'start', t.%s::pg_catalog.int8, 'end', t.%s::pg_catalog.int8, "
					"'properties', pg_catalog.jsonb_strip_nulls(pg_catalog.to_jsonb(t)))",
					quote_literal_cstr(e->label), quote_literal_cstr(e->label),
					quote_identifier(e->src), quote_identifier(e->dst));
}

/* a Cypher (jsonb) value converted to the type of column col of tbl */
static char *
coerce_col(const char *tbl, const char *col, const char *jexpr)
{
	return psprintf("(pg_catalog.jsonb_populate_record(NULL::%s, pg_catalog.jsonb_build_object(%s::pg_catalog.text, %s))).%s",
					tbl, quote_literal_cstr(col), jexpr, quote_identifier(col));
}

#define REL_IDENT "t.tableoid = $6::pg_catalog.oid AND t.ctid = $7::pg_catalog.tid"

/* ---------------- binding variables as SQL ---------------- */

static CVar *
bvar_cvar(BVar *bv, const char *base)
{
	CVar	   *v = palloc0(sizeof(CVar));

	v->name = bv->name;
	v->kind = bv->kind;
	v->ispath = bv->ispath;
	if (bv->kind == VK_NODE)
	{
		v->id = psprintf("(%s ->> 'id')::pg_catalog.int8", base);
		v->label = psprintf("(%s ->> 'label')", base);
		v->props = psprintf("(%s -> 'properties')", base);
	}
	else if (bv->kind == VK_REL)
	{
		v->id = psprintf("(%s ->> 'id')", base);
		v->label = psprintf("(%s ->> 'type')", base);
		v->start = psprintf("(%s ->> 'start')::pg_catalog.int8", base);
		v->end = psprintf("(%s ->> 'end')::pg_catalog.int8", base);
		v->props = psprintf("(%s -> 'properties')", base);
	}
	else
		v->expr = pstrdup(base);
	return v;
}

/* variables of the current row, as parameters $8, $9, ... */
static List *
row_cvars(List *schema)
{
	List	   *res = NIL;
	ListCell   *lc;

	foreach(lc, schema)
		res = lappend(res, bvar_cvar(lfirst(lc),
									 psprintf("$%d", WP_NFIXED + 1 + foreach_current_index(lc))));
	return res;
}

static int
schema_index(List *schema, const char *name)
{
	ListCell   *lc;

	if (name == NULL)
		return -1;
	foreach(lc, schema)
		if (strcmp(((BVar *) lfirst(lc))->name, name) == 0)
			return foreach_current_index(lc);
	return -1;
}

static BVar *
mkbvar(char *name, VarKind kind)
{
	BVar	   *b = palloc0(sizeof(BVar));

	b->name = name;
	b->kind = kind;
	return b;
}

/* copy of a row, widened to n entries */
static Jsonb **
row_widen(Jsonb **row, int oldn, int n)
{
	Jsonb	  **r = palloc0(sizeof(Jsonb *) * Max(n, 1));

	if (oldn > 0)
		memcpy(r, row, sizeof(Jsonb *) * oldn);
	return r;
}

/* ---------------- statements ---------------- */

static Oid *
wtypes(int nvars)
{
	Oid		   *t = palloc(sizeof(Oid) * (WP_NFIXED + nvars));
	int			i;

	t[0] = JSONBOID;
	t[1] = TIMESTAMPTZOID;
	t[WP_A - 1] = INT8OID;
	t[WP_B - 1] = INT8OID;
	t[WP_MAP - 1] = JSONBOID;
	t[WP_OID - 1] = TEXTOID;
	t[WP_TID - 1] = TEXTOID;
	for (i = 0; i < nvars; i++)
		t[WP_NFIXED + i] = JSONBOID;
	return t;
}

static SPIPlanPtr
plan_get(CyCtx *cx, const void *owner, int lbl, int variant)
{
	ListCell   *lc;

	foreach(lc, cx->plans)
	{
		PlanEnt    *p = lfirst(lc);

		if (p->owner == owner && p->lbl == lbl && p->variant == variant)
			return p->plan;
	}
	return NULL;
}

static SPIPlanPtr
plan_put(CyCtx *cx, const void *owner, int lbl, int variant, const char *sql, int nvars)
{
	PlanEnt    *p = palloc0(sizeof(PlanEnt));

	p->owner = owner;
	p->lbl = lbl;
	p->variant = variant;
	p->plan = SPI_prepare(sql, WP_NFIXED + nvars, wtypes(nvars));
	if (p->plan == NULL)
		elog(ERROR, "SPI_prepare failed: %s", SPI_result_code_string(SPI_result));
	cx->plans = lappend(cx->plans, p);
	return p->plan;
}

/*
 * Execute a per-row statement (prepared plan, or sql when plan is NULL)
 * with the fixed parameters from wa and the row's variables.
 */
static void
wrun(CyCtx *cx, SPIPlanPtr plan, const char *sql, int nvars, Jsonb **row, WArgs *wa)
{
	int			n = WP_NFIXED + nvars;
	Datum	   *vals = palloc0(sizeof(Datum) * n);
	char	   *nulls = palloc(n);
	int			i;
	int			ret;

	memset(nulls, 'n', n);
	vals[0] = JsonbPGetDatum(cx->params);
	nulls[0] = ' ';
	if (wa)
	{
		if (wa->has_a)
		{
			vals[WP_A - 1] = Int64GetDatum(wa->a);
			nulls[WP_A - 1] = ' ';
		}
		if (wa->has_b)
		{
			vals[WP_B - 1] = Int64GetDatum(wa->b);
			nulls[WP_B - 1] = ' ';
		}
		if (wa->map)
		{
			vals[WP_MAP - 1] = JsonbPGetDatum(wa->map);
			nulls[WP_MAP - 1] = ' ';
		}
		if (wa->oid)
		{
			vals[WP_OID - 1] = CStringGetTextDatum(wa->oid);
			nulls[WP_OID - 1] = ' ';
		}
		if (wa->tid)
		{
			vals[WP_TID - 1] = CStringGetTextDatum(wa->tid);
			nulls[WP_TID - 1] = ' ';
		}
	}
	for (i = 0; i < nvars; i++)
	{
		Jsonb	   *j = row ? ent_resolve(cx, row[i]) : NULL;

		if (j)
		{
			vals[WP_NFIXED + i] = JsonbPGetDatum(j);
			nulls[WP_NFIXED + i] = ' ';
		}
	}
	if (plan)
		ret = SPI_execute_plan(plan, vals, nulls, false, 0);
	else
		ret = SPI_execute_with_args(sql, n, wtypes(nvars), vals, nulls, false, 0);
	if (ret < 0)
		elog(ERROR, "SPI execution failed: %s", SPI_result_code_string(ret));
}

static Jsonb *
spi_jsonb(uint64 row, int col)
{
	bool		isnull;
	Datum		d = SPI_getbinval(SPI_tuptable->vals[row], SPI_tuptable->tupdesc, col, &isnull);

	return isnull ? NULL : DatumGetJsonbPCopy(d);
}

/* first column of each result row (copied), then the result is freed */
static List *
spi_jsonb_list(void)
{
	List	   *res = NIL;
	uint64		i;

	for (i = 0; i < SPI_processed; i++)
		res = lappend(res, spi_jsonb(i, 1));
	SPI_freetuptable(SPI_tuptable);
	return res;
}

/* node key / relationship identity of entity j into wa */
static void
ident_args(CyCtx *cx, Jsonb *j, bool isrel, WArgs *wa, int pos)
{
	memset(wa, 0, sizeof(*wa));
	if (!isrel)
	{
		if (!jb_int8(j, "id", &wa->a))
			cy_error(cx, ERRCODE_DATA_EXCEPTION, pos, "malformed node value");
		wa->has_a = true;
	}
	else if (!parse_eid(jb_str(j, "id"), &wa->oid, &wa->tid))
		cy_error(cx, ERRCODE_DATA_EXCEPTION, pos, "malformed relationship value");
}

static VLabel *
node_label(CyCtx *cx, Jsonb *j, int *idx, int pos)
{
	char	   *l = jb_str(j, "label");
	int			i = vlabel_index(cx, l);

	if (i < 0)
		cy_error(cx, ERRCODE_UNDEFINED_OBJECT, pos, "vertex label \"%s\" does not exist in graph \"%s\"",
				 l ? l : "?", cx->graph);
	if (idx)
		*idx = i;
	return list_nth(cx->vlabels, i);
}

static ELabel *
rel_label(CyCtx *cx, Jsonb *j, int *idx, int pos)
{
	char	   *l = jb_str(j, "type");
	int			i = elabel_index(cx, l);

	if (i < 0)
		cy_error(cx, ERRCODE_UNDEFINED_OBJECT, pos, "relationship type \"%s\" does not exist in graph \"%s\"",
				 l ? l : "?", cx->graph);
	if (idx)
		*idx = i;
	return list_nth(cx->elabels, i);
}

/*
 * INSERT of a node (e == NULL) or relationship ($3 -> $4) with the given
 * property map, returning the new entity's JSON.
 */
static char *
insert_sql(CyCtx *cx, List *scope, VLabel *v, ELabel *e, List *pkeys, List *pvals)
{
	const char *tbl = v ? v->tbl : e->tbl;
	StringInfoData cols;
	StringInfoData sel;
	StringInfoData obj;
	ListCell   *lc,
			   *lc2;

	initStringInfo(&cols);
	initStringInfo(&sel);
	initStringInfo(&obj);
	if (e)
	{
		appendStringInfo(&cols, "%s, %s", quote_identifier(e->src), quote_identifier(e->dst));
		appendStringInfoString(&sel, "$3, $4");
	}
	forboth(lc, pkeys, lc2, pvals)
	{
		const char *k = lfirst(lc);

		appendStringInfo(&cols, "%s%s", cols.len ? ", " : "", quote_identifier(k));
		appendStringInfo(&sel, "%sr.%s", sel.len ? ", " : "", quote_identifier(k));
		appendStringInfo(&obj, "%s%s::pg_catalog.text, %s", obj.len ? ", " : "",
						 quote_literal_cstr(k), compj(cx, scope, lfirst(lc2)));
	}
	if (cols.len == 0)
		return psprintf("INSERT INTO %s AS t DEFAULT VALUES RETURNING %s", tbl, node_ret(v));
	return psprintf("INSERT INTO %s AS t (%s) SELECT %s FROM pg_catalog.jsonb_populate_record(NULL::%s, "
					"pg_catalog.jsonb_build_object(%s)) r RETURNING %s",
					tbl, cols.data, sel.data, tbl, obj.data, v ? node_ret(v) : rel_ret(e));
}

/* validate the property map of a node / relationship to be created */
static void
check_create_props(CyCtx *cx, int pos, VLabel *v, ELabel *e, List *pkeys)
{
	List	   *cols = v ? vcols(v) : ecols(e);
	ListCell   *lc;

	foreach(lc, pkeys)
	{
		const char *k = lfirst(lc);

		check_prop(cx, pos, cols, e != NULL, v ? v->label : e->label, k);
		if (e && (strcmp(k, e->src) == 0 || strcmp(k, e->dst) == 0))
			cy_error(cx, ERRCODE_INVALID_PARAMETER_VALUE, pos,
					 "property \"%s\" of relationship type \"%s\" is an endpoint column and is set from the pattern",
					 k, e->label);
	}
	if (v)
	{
		ColInfo    *kc = find_col(cols, v->key);

		foreach(lc, pkeys)
			if (strcmp(lfirst(lc), v->key) == 0)
				return;
		if (kc == NULL || !kc->hasdef)
			ereport(ERROR,
					(errcode(ERRCODE_NOT_NULL_VIOLATION),
					 errmsg("Cypher error at position %d: cannot create a node with label \"%s\": key column \"%s\" of table %s has no default",
							char_pos(cx, pos), v->label, v->key, v->tbl),
					 errhint("Supply the key as property \"%s\", or give the column a default or identity.",
							 v->key)));
	}
}

/* endpoint labels of a relationship to be created; may swap for undirected labels */
static void
check_endpoints(CyCtx *cx, int pos, ELabel *e, Jsonb **a, Jsonb **b)
{
	char	   *la,
			   *lb;

	if (*a == NULL || *b == NULL)
		cy_error(cx, ERRCODE_NULL_VALUE_NOT_ALLOWED, pos,
				 "cannot create relationship of type \"%s\": an end node is null", e->label);
	if (ent_deleted(cx, *a) || ent_deleted(cx, *b))
		cy_error(cx, ERRCODE_INVALID_PARAMETER_VALUE, pos,
				 "cannot create relationship of type \"%s\": an end node has been deleted", e->label);
	la = jb_str(*a, "label");
	lb = jb_str(*b, "label");
	if (la && lb && strcmp(la, e->src_label) == 0 && strcmp(lb, e->dst_label) == 0)
		return;
	if (!e->directed && la && lb && strcmp(lb, e->src_label) == 0 && strcmp(la, e->dst_label) == 0)
	{
		Jsonb	   *t = *a;

		*a = *b;
		*b = t;
		return;
	}
	cy_error(cx, ERRCODE_INVALID_PARAMETER_VALUE, pos,
			 "relationship type \"%s\" connects \"%s\" to \"%s\", not \"%s\" to \"%s\"",
			 e->label, e->src_label, e->dst_label, la ? la : "?", lb ? lb : "?");
}

/* ---------------- SET / REMOVE ---------------- */

static void
check_set_item(CyCtx *cx, List *schema, List *scope, SetItem *si)
{
	int			idx = schema_index(schema, si->var);

	if (idx < 0)
		cy_error(cx, ERRCODE_UNDEFINED_COLUMN, si->pos, "variable `%s` is not defined", si->var);
	if (((BVar *) list_nth(schema, idx))->kind == VK_VALUE)
		cy_error(cx, ERRCODE_DATATYPE_MISMATCH, si->pos,
				 "%s requires a node or relationship variable, `%s` is a value",
				 si->kind == SI_REMOVE ? "REMOVE" : "SET", si->var);
	if (si->e)
	{
		cx->allow_agg = false;
		(void) compj(cx, scope, si->e); /* report compile errors early */
	}
}

static void
apply_set(CyCtx *cx, List *schema, List *scope, Jsonb **row, SetItem *si)
{
	int			idx = schema_index(schema, si->var);
	int			nv = list_length(schema);
	bool		isrel = ((BVar *) list_nth(schema, idx))->kind == VK_REL;
	Jsonb	   *j = ent_resolve(cx, row[idx]);
	VLabel	   *v = NULL;
	ELabel	   *e = NULL;
	int			li;
	List	   *cols;
	const char *tbl;
	const char *label;
	WArgs		wa;
	int64		nset = 1;

#define SET_IDENT() (isrel ? REL_IDENT : psprintf("t.%s = $3", quote_identifier(v->key)))
#define SET_RET() (isrel ? rel_ret(e) : node_ret(v))

	if (j == NULL || ent_deleted(cx, j))
		return;					/* SET on null is a no-op */
	if (isrel)
	{
		e = rel_label(cx, j, &li, si->pos);
		cols = ecols(e);
		tbl = e->tbl;
		label = e->label;
	}
	else
	{
		v = node_label(cx, j, &li, si->pos);
		cols = vcols(v);
		tbl = v->tbl;
		label = v->label;
	}
	ident_args(cx, j, isrel, &wa, si->pos);

	if (si->kind == SI_PROP || si->kind == SI_REMOVE)
	{
		SPIPlanPtr	plan;

		check_prop(cx, si->pos, cols, isrel, label, si->prop);
		plan = plan_get(cx, si, li, 0);
		if (plan == NULL)
		{
			char	   *val;

			cx->allow_agg = false;
			val = si->kind == SI_REMOVE ? "NULL" :
				coerce_col(tbl, si->prop, compj(cx, scope, si->e));
			plan = plan_put(cx, si, li, 0,
							psprintf("UPDATE %s AS t SET %s = %s WHERE %s RETURNING %s",
									 tbl, quote_identifier(si->prop), val, SET_IDENT(), SET_RET()),
							nv);
		}
		wrun(cx, plan, NULL, nv, row, &wa);
	}
	else
	{
		/* SET n += map / SET n = map: keys known only at run time */
		SPIPlanPtr	plan = plan_get(cx, si, -1, 1);
		Jsonb	   *m;
		bool		from_entity = false;
		List	   *keys = NIL;
		StringInfoData sets;
		ListCell   *lc;

		if (plan == NULL)
		{
			cx->allow_agg = false;
			plan = plan_put(cx, si, -1, 1, psprintf("SELECT %s", compj(cx, scope, si->e)), nv);
		}
		wrun(cx, plan, NULL, nv, row, NULL);
		m = SPI_processed > 0 ? spi_jsonb(0, 1) : NULL;
		SPI_freetuptable(SPI_tuptable);
		if (m && (ent_kind(m) == ENT_NODE || ent_kind(m) == ENT_REL))
		{
			JsonbValue *pv = jb_get(m, "properties");

			m = JsonbValueToJsonb(pv);
			from_entity = true;
		}
		if (m != NULL && !JB_ROOT_IS_OBJECT(m))
		{
			if (JB_ROOT_IS_SCALAR(m))
			{
				JsonbValue	sv;

				if (JsonbExtractScalar(&m->root, &sv) && sv.type == jbvNull)
					m = NULL;
			}
			if (m != NULL)
				cy_error(cx, ERRCODE_DATATYPE_MISMATCH, si->pos, "SET %s %s expects a map",
						 si->var, si->kind == SI_MERGE ? "+=" : "=");
		}
		if (m)
		{
			JsonbIterator *it = JsonbIteratorInit(&m->root);
			JsonbValue	jv;
			JsonbIteratorToken tok;

			while ((tok = JsonbIteratorNext(&it, &jv, true)) != WJB_DONE)
			{
				if (tok == WJB_KEY)
				{
					char	   *k = pnstrdup(jv.val.string.val, jv.val.string.len);

					/* copying an entity's properties never copies its identity */
					if (from_entity &&
						(isrel ? (strcmp(k, e->src) == 0 || strcmp(k, e->dst) == 0)
						 : strcmp(k, v->key) == 0))
						continue;
					check_prop(cx, si->pos, cols, isrel, label, k);
					keys = lappend(keys, k);
				}
			}
		}
		else
			m = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum("{}")));
		initStringInfo(&sets);
		foreach(lc, cols)
		{
			ColInfo    *c = lfirst(lc);
			bool		inmap = false;
			ListCell   *kc;

			foreach(kc, keys)
				if (strcmp(lfirst(kc), c->name) == 0)
					inmap = true;
			if (!inmap)
			{
				/* SET n = map clears every other property */
				if (si->kind == SI_MERGE || c->noassign)
					continue;
				if (isrel ? (strcmp(c->name, e->src) == 0 || strcmp(c->name, e->dst) == 0)
					: strcmp(c->name, v->key) == 0)
					continue;
			}
			appendStringInfo(&sets, "%s%s = r.%s", sets.len ? ", " : "",
							 quote_identifier(c->name), quote_identifier(c->name));
		}
		nset = list_length(keys);
		if (sets.len == 0)
			return;
		wa.map = m;
		wrun(cx, NULL,
			 psprintf("UPDATE %s AS t SET %s FROM pg_catalog.jsonb_populate_record(NULL::%s, $5) r "
					  "WHERE %s RETURNING %s", tbl, sets.data, tbl, SET_IDENT(), SET_RET()),
			 nv, row, &wa);
	}
	if (SPI_processed > 0)
	{
		Jsonb	   *nj = spi_jsonb(0, 1);

		ent_set(cx, j, nj, false);
		row[idx] = nj;
		cx->counters.props_set += nset;
	}
	SPI_freetuptable(SPI_tuptable);
#undef SET_IDENT
#undef SET_RET
}

static void
exec_set(CyCtx *cx, Bindings *B, Clause *c)
{
	List	   *scope = row_cvars(B->schema);
	ListCell   *lc,
			   *ic;

	foreach(ic, c->items)
		check_set_item(cx, B->schema, scope, lfirst(ic));
	foreach(lc, B->rows)
	{
		CHECK_FOR_INTERRUPTS();
		foreach(ic, c->items)
			apply_set(cx, B->schema, scope, lfirst(lc), lfirst(ic));
	}
}

/* ---------------- CREATE ---------------- */

typedef struct CElem
{
	bool		isrel;
	NodePat    *n;
	RelPat	   *r;
	VLabel	   *vl;
	ELabel	   *el;
	int			slot;			/* schema index of a new named entity, or -1 */
	int			bound;			/* schema index of an already bound node, or -1 */
	int			left;			/* element indexes of the end nodes (rels) */
	int			right;
} CElem;

static void
exec_create(CyCtx *cx, Bindings *B, Clause *c)
{
	List	   *schema = list_copy(B->schema);
	int			oldn = list_length(B->schema);
	List	   *elems = NIL;
	List	   *scope;
	List	   *newrows = NIL;
	ListCell   *plc,
			   *lc;
	int			ne;

	/* compile */
	foreach(plc, c->patterns)
	{
		PathPat    *p = lfirst(plc);
		int			nn = list_length(p->nodes);
		int		   *nidx = palloc(sizeof(int) * nn);
		int			i;

		for (i = 0; i < nn; i++)
		{
			NodePat    *n = list_nth(p->nodes, i);
			CElem	   *el = palloc0(sizeof(CElem));
			int			si = schema_index(schema, n->var);

			el->n = n;
			el->slot = el->bound = -1;
			if (si >= 0)
			{
				if (((BVar *) list_nth(schema, si))->kind != VK_NODE)
					cy_error(cx, ERRCODE_DATATYPE_MISMATCH, n->pos,
							 "variable `%s` is already declared as a %s", n->var,
							 kind_name(((BVar *) list_nth(schema, si))->kind));
				if (n->labels != NIL || n->pkeys != NIL)
					cy_error(cx, ERRCODE_DUPLICATE_ALIAS, n->pos,
							 "cannot create node `%s` with labels or properties: the variable is already declared",
							 n->var);
				el->bound = si;
			}
			else
			{
				if (list_length(n->labels) != 1)
					cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, n->pos,
							 "CREATE requires exactly one label per new node (a label is a table)");
				el->vl = find_vlabel(cx, linitial(n->labels));
				if (el->vl == NULL)
					cy_error(cx, ERRCODE_UNDEFINED_OBJECT, n->pos,
							 "vertex label \"%s\" does not exist in graph \"%s\"",
							 (char *) linitial(n->labels), cx->graph);
				check_create_props(cx, n->pos, el->vl, NULL, n->pkeys);
				if (n->var)
				{
					el->slot = list_length(schema);
					schema = lappend(schema, mkbvar(n->var, VK_NODE));
				}
			}
			nidx[i] = list_length(elems);
			elems = lappend(elems, el);
		}
		for (i = 0; i < nn - 1; i++)
		{
			RelPat	   *r = list_nth(p->rels, i);
			CElem	   *el = palloc0(sizeof(CElem));

			el->isrel = true;
			el->r = r;
			el->slot = el->bound = -1;
			if (r->var && schema_index(schema, r->var) >= 0)
				cy_error(cx, ERRCODE_DUPLICATE_ALIAS, r->pos,
						 "variable `%s` is already declared", r->var);
			if (list_length(r->types) != 1)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, r->pos,
						 "CREATE requires exactly one type per relationship");
			if (r->varlen)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, r->pos,
						 "variable-length relationships cannot be created");
			if (r->dir == DIR_BOTH)
				cy_error(cx, ERRCODE_SYNTAX_ERROR, r->pos,
						 "relationships must be directed in CREATE (use -> or <-)");
			el->el = find_elabel(cx, linitial(r->types));
			if (el->el == NULL)
				cy_error(cx, ERRCODE_UNDEFINED_OBJECT, r->pos,
						 "relationship type \"%s\" does not exist in graph \"%s\"",
						 (char *) linitial(r->types), cx->graph);
			check_create_props(cx, r->pos, NULL, el->el, r->pkeys);
			el->left = r->dir == DIR_OUT ? nidx[i] : nidx[i + 1];
			el->right = r->dir == DIR_OUT ? nidx[i + 1] : nidx[i];
			if (r->var)
			{
				el->slot = list_length(schema);
				schema = lappend(schema, mkbvar(r->var, VK_REL));
			}
			elems = lappend(elems, el);
		}
	}
	scope = row_cvars(schema);
	ne = list_length(elems);
	/* report expression errors even if no row reaches the CREATE */
	foreach(lc, elems)
	{
		CElem	   *el = lfirst(lc);

		if (el->bound < 0)
			(void) insert_sql(cx, scope, el->vl, el->el,
							  el->isrel ? el->r->pkeys : el->n->pkeys,
							  el->isrel ? el->r->pvals : el->n->pvals);
	}

	/* execute */
	foreach(lc, B->rows)
	{
		Jsonb	  **row = row_widen(lfirst(lc), oldn, list_length(schema));
		Jsonb	  **ej = palloc0(sizeof(Jsonb *) * ne);
		ListCell   *elc;

		CHECK_FOR_INTERRUPTS();
		foreach(elc, elems)
		{
			CElem	   *el = lfirst(elc);
			int			k = foreach_current_index(elc);
			SPIPlanPtr	plan;
			WArgs		wa;
			int			pos = el->isrel ? el->r->pos : el->n->pos;

			memset(&wa, 0, sizeof(wa));
			if (el->bound >= 0)
			{
				ej[k] = ent_resolve(cx, row[el->bound]);
				continue;
			}
			if (el->isrel)
			{
				Jsonb	   *a = ej[el->left];
				Jsonb	   *b = ej[el->right];

				check_endpoints(cx, pos, el->el, &a, &b);
				if (!jb_int8(a, "id", &wa.a) || !jb_int8(b, "id", &wa.b))
					cy_error(cx, ERRCODE_DATA_EXCEPTION, pos, "malformed node value");
				wa.has_a = wa.has_b = true;
			}
			plan = plan_get(cx, el, 0, 0);
			if (plan == NULL)
				plan = plan_put(cx, el, 0, 0,
								insert_sql(cx, scope, el->vl, el->el,
										   el->isrel ? el->r->pkeys : el->n->pkeys,
										   el->isrel ? el->r->pvals : el->n->pvals),
								list_length(schema));
			wrun(cx, plan, NULL, list_length(schema), row, &wa);
			if (SPI_processed != 1)
				elog(ERROR, "INSERT did not return the new row");
			ej[k] = spi_jsonb(0, 1);
			SPI_freetuptable(SPI_tuptable);
			if (el->isrel)
			{
				cx->counters.rels_created++;
				cx->counters.props_set += list_length(el->r->pkeys);
			}
			else
			{
				cx->counters.nodes_created++;
				cx->counters.props_set += list_length(el->n->pkeys);
			}
			if (el->slot >= 0)
				row[el->slot] = ej[k];
		}
		newrows = lappend(newrows, row);
	}
	B->schema = schema;
	B->rows = newrows;
}

/* ---------------- MERGE ---------------- */

/* typed equality of column col with a Cypher value (null matches null) */
static char *
merge_conds(CyCtx *cx, List *scope, const char *tbl, List *pkeys, List *pvals)
{
	StringInfoData b;
	ListCell   *lc,
			   *lc2;

	initStringInfo(&b);
	appendStringInfoString(&b, "true");
	forboth(lc, pkeys, lc2, pvals)
	{
		const char *k = lfirst(lc);
		char	   *x = coerce_col(tbl, k, compj(cx, scope, lfirst(lc2)));
		const char *qk = quote_identifier(k);

		appendStringInfo(&b, " AND (t.%s = %s OR (t.%s IS NULL AND %s IS NULL))", qk, x, qk, x);
	}
	return b.data;
}

static void
exec_merge(CyCtx *cx, Bindings *B, Clause *c)
{
	PathPat    *p = linitial(c->patterns);
	List	   *schema = list_copy(B->schema);
	int			oldn = list_length(B->schema);
	List	   *scope;
	List	   *newrows = NIL;
	ListCell   *lc;
	int			nv;
	int			slot = -1;
	int			ia = -1,
				ib = -1;
	NodePat    *n = linitial(p->nodes);
	RelPat	   *r = NULL;
	VLabel	   *vl = NULL;
	ELabel	   *el = NULL;
	char	   *match_sql;
	char	   *create_sql;

	if (list_length(p->nodes) == 1)
	{
		if (n->var && schema_index(schema, n->var) >= 0)
			cy_error(cx, ERRCODE_DUPLICATE_ALIAS, n->pos,
					 "variable `%s` is already declared", n->var);
		if (list_length(n->labels) != 1)
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, n->pos,
					 "MERGE requires exactly one label on the node (a label is a table)");
		vl = find_vlabel(cx, linitial(n->labels));
		if (vl == NULL)
			cy_error(cx, ERRCODE_UNDEFINED_OBJECT, n->pos,
					 "vertex label \"%s\" does not exist in graph \"%s\"",
					 (char *) linitial(n->labels), cx->graph);
		{
			ListCell   *kc;

			foreach(kc, n->pkeys)
				check_prop(cx, n->pos, vcols(vl), false, vl->label, lfirst(kc));
		}
		if (n->var)
		{
			slot = list_length(schema);
			schema = lappend(schema, mkbvar(n->var, VK_NODE));
		}
	}
	else
	{
		NodePat    *n2 = lsecond(p->nodes);

		r = linitial(p->rels);
		if (list_length(p->nodes) != 2 ||
			(ia = schema_index(schema, n->var)) < 0 ||
			(ib = schema_index(schema, n2->var)) < 0 ||
			n->labels != NIL || n->pkeys != NIL || n2->labels != NIL || n2->pkeys != NIL)
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, p->pos,
					 "MERGE supports a single node pattern or one relationship between two bound nodes, e.g. MATCH (a), (b) MERGE (a)-[:T]->(b)");
		if (((BVar *) list_nth(schema, ia))->kind != VK_NODE ||
			((BVar *) list_nth(schema, ib))->kind != VK_NODE)
			cy_error(cx, ERRCODE_DATATYPE_MISMATCH, p->pos, "MERGE end points must be nodes");
		if (r->var && schema_index(schema, r->var) >= 0)
			cy_error(cx, ERRCODE_DUPLICATE_ALIAS, r->pos, "variable `%s` is already declared", r->var);
		if (list_length(r->types) != 1 || r->varlen)
			cy_error(cx, ERRCODE_SYNTAX_ERROR, r->pos,
					 "MERGE requires exactly one type and a single-hop relationship");
		el = find_elabel(cx, linitial(r->types));
		if (el == NULL)
			cy_error(cx, ERRCODE_UNDEFINED_OBJECT, r->pos,
					 "relationship type \"%s\" does not exist in graph \"%s\"",
					 (char *) linitial(r->types), cx->graph);
		check_create_props(cx, r->pos, NULL, el, r->pkeys);
		if (r->var)
		{
			slot = list_length(schema);
			schema = lappend(schema, mkbvar(r->var, VK_REL));
		}
	}
	nv = list_length(schema);
	scope = row_cvars(schema);
	cx->allow_agg = false;
	if (vl)
	{
		match_sql = psprintf("SELECT %s FROM %s t WHERE %s", node_ret(vl), vl->tbl,
							 merge_conds(cx, scope, vl->tbl, n->pkeys, n->pvals));
		create_sql = insert_sql(cx, scope, vl, NULL, n->pkeys, n->pvals);
	}
	else
	{
		bool		both = (r->dir == DIR_BOTH || !el->directed);

		match_sql = psprintf("SELECT %s FROM %s t WHERE ((t.%s = $3 AND t.%s = $4)%s) AND %s",
							 rel_ret(el), el->tbl, quote_identifier(el->src), quote_identifier(el->dst),
							 both ? psprintf(" OR (t.%s = $4 AND t.%s = $3)", quote_identifier(el->src),
											 quote_identifier(el->dst)) : "",
							 merge_conds(cx, scope, el->tbl, r->pkeys, r->pvals));
		create_sql = insert_sql(cx, scope, NULL, el, r->pkeys, r->pvals);
	}
	foreach(lc, c->on_create)
		check_set_item(cx, schema, scope, lfirst(lc));
	foreach(lc, c->on_match)
		check_set_item(cx, schema, scope, lfirst(lc));

	foreach(lc, B->rows)
	{
		Jsonb	  **row = row_widen(lfirst(lc), oldn, nv);
		WArgs		wa;
		SPIPlanPtr	plan;
		List	   *found;
		Jsonb	   *a = NULL,
				   *b = NULL;

		CHECK_FOR_INTERRUPTS();
		memset(&wa, 0, sizeof(wa));
		if (el)
		{
			a = ent_resolve(cx, row[ia]);
			b = ent_resolve(cx, row[ib]);
			if (r->dir == DIR_IN)
			{
				Jsonb	   *t = a;

				a = b;
				b = t;
			}
			check_endpoints(cx, r->pos, el, &a, &b);
			if (!jb_int8(a, "id", &wa.a) || !jb_int8(b, "id", &wa.b))
				cy_error(cx, ERRCODE_DATA_EXCEPTION, r->pos, "malformed node value");
			wa.has_a = wa.has_b = true;
		}
		plan = plan_get(cx, c, 0, 0);
		if (plan == NULL)
			plan = plan_put(cx, c, 0, 0, match_sql, nv);
		wrun(cx, plan, NULL, nv, row, &wa);
		found = spi_jsonb_list();
		if (found != NIL)
		{
			ListCell   *flc;

			foreach(flc, found)
			{
				Jsonb	  **r2 = row_widen(row, nv, nv);
				ListCell   *slc;

				if (slot >= 0)
					r2[slot] = lfirst(flc);
				foreach(slc, c->on_match)
					apply_set(cx, schema, scope, r2, lfirst(slc));
				newrows = lappend(newrows, r2);
			}
		}
		else
		{
			Jsonb	   *nj;
			ListCell   *slc;

			if (vl)
				check_create_props(cx, n->pos, vl, NULL, n->pkeys);
			plan = plan_get(cx, c, 0, 1);
			if (plan == NULL)
				plan = plan_put(cx, c, 0, 1, create_sql, nv);
			wrun(cx, plan, NULL, nv, row, &wa);
			if (SPI_processed != 1)
				elog(ERROR, "INSERT did not return the new row");
			nj = spi_jsonb(0, 1);
			SPI_freetuptable(SPI_tuptable);
			if (vl)
			{
				cx->counters.nodes_created++;
				cx->counters.props_set += list_length(n->pkeys);
			}
			else
			{
				cx->counters.rels_created++;
				cx->counters.props_set += list_length(r->pkeys);
			}
			if (slot >= 0)
				row[slot] = nj;
			foreach(slc, c->on_create)
				apply_set(cx, schema, scope, row, lfirst(slc));
			newrows = lappend(newrows, row);
		}
	}
	B->schema = schema;
	B->rows = newrows;
}

/* ---------------- DELETE ---------------- */

static void
collect_targets(CyCtx *cx, Jsonb *j, List **nodes, List **rels, int pos)
{
	int			kind;

	if (j == NULL)
		return;
	kind = ent_kind(j);
	if (kind == ENT_NODE)
		*nodes = lappend(*nodes, j);
	else if (kind == ENT_REL)
		*rels = lappend(*rels, j);
	else if (kind == ENT_PATH)
	{
		collect_targets(cx, JsonbValueToJsonb(jb_get(j, "relationships")), nodes, rels, pos);
		collect_targets(cx, JsonbValueToJsonb(jb_get(j, "nodes")), nodes, rels, pos);
	}
	else if (JB_ROOT_IS_ARRAY(j) && !JB_ROOT_IS_SCALAR(j))
	{
		JsonbIterator *it = JsonbIteratorInit(&j->root);
		JsonbValue	v;
		JsonbIteratorToken tok;

		while ((tok = JsonbIteratorNext(&it, &v, true)) != WJB_DONE)
		{
			if (tok != WJB_ELEM || v.type == jbvNull)
				continue;
			if (v.type != jbvBinary)
				cy_error(cx, ERRCODE_DATATYPE_MISMATCH, pos,
						 "DELETE expects nodes, relationships or paths");
			collect_targets(cx, JsonbValueToJsonb(&v), nodes, rels, pos);
		}
	}
	else
	{
		JsonbValue	sv;

		if (JB_ROOT_IS_SCALAR(j) && JsonbExtractScalar(&j->root, &sv) && sv.type == jbvNull)
			return;
		cy_error(cx, ERRCODE_DATATYPE_MISMATCH, pos,
				 "DELETE expects nodes, relationships or paths");
	}
}

static bool
elabel_touches(ELabel *e, VLabel *v)
{
	return strcmp(e->src_label, v->label) == 0 || strcmp(e->dst_label, v->label) == 0;
}

/* WHERE condition: edges of e incident to the vertex key $3 of label v */
static char *
incident_cond(ELabel *e, VLabel *v)
{
	bool		s = strcmp(e->src_label, v->label) == 0;
	bool		d = strcmp(e->dst_label, v->label) == 0;

	if (s && d)
		return psprintf("(t.%s = $3 OR t.%s = $3)", quote_identifier(e->src), quote_identifier(e->dst));
	return psprintf("t.%s = $3", quote_identifier(s ? e->src : e->dst));
}

static void
exec_delete(CyCtx *cx, Bindings *B, Clause *c)
{
	List	   *scope = row_cvars(B->schema);
	int			nv = list_length(B->schema);
	List	   *nodes = NIL;
	List	   *rels = NIL;
	ListCell   *lc,
			   *elc;

	cx->allow_agg = false;
	foreach(elc, c->exprs)
		(void) compj(cx, scope, lfirst(elc));

	/* evaluate all targets first */
	foreach(lc, B->rows)
	{
		Jsonb	  **row = lfirst(lc);

		CHECK_FOR_INTERRUPTS();
		foreach(elc, c->exprs)
		{
			CyExpr	   *e = lfirst(elc);
			int			idx = e->kind == EK_VAR ? schema_index(B->schema, e->str) : -1;
			Jsonb	   *j;

			if (idx >= 0)
				j = ent_resolve(cx, row[idx]);
			else
			{
				SPIPlanPtr	plan = plan_get(cx, e, 0, 0);

				if (plan == NULL)
					plan = plan_put(cx, e, 0, 0, psprintf("SELECT %s", compj(cx, scope, e)), nv);
				wrun(cx, plan, NULL, nv, row, NULL);
				j = SPI_processed > 0 ? spi_jsonb(0, 1) : NULL;
				SPI_freetuptable(SPI_tuptable);
			}
			collect_targets(cx, j, &nodes, &rels, e->pos);
		}
	}

	/* relationships before nodes, so that DELETE r, n works */
	foreach(lc, rels)
	{
		Jsonb	   *j = ent_resolve(cx, lfirst(lc));
		int			li;
		ELabel	   *e;
		WArgs		wa;
		SPIPlanPtr	plan;

		if (ent_deleted(cx, j))
			continue;
		e = rel_label(cx, j, &li, c->pos);
		ident_args(cx, j, true, &wa, c->pos);
		plan = plan_get(cx, e, 0, 10);
		if (plan == NULL)
			plan = plan_put(cx, e, 0, 10,
							psprintf("DELETE FROM %s AS t WHERE " REL_IDENT, e->tbl), 0);
		wrun(cx, plan, NULL, 0, NULL, &wa);
		cx->counters.rels_deleted += SPI_processed;
		if (SPI_processed > 0)
			ent_set(cx, j, NULL, true);
	}
	foreach(lc, nodes)
	{
		Jsonb	   *j = ent_resolve(cx, lfirst(lc));
		int			li;
		VLabel	   *v;
		WArgs		wa;
		SPIPlanPtr	plan;

		if (ent_deleted(cx, j))
			continue;
		v = node_label(cx, j, &li, c->pos);
		ident_args(cx, j, false, &wa, c->pos);
		if (c->detach)
		{
			foreach(elc, cx->elabels)
			{
				ELabel	   *e = lfirst(elc);
				List	   *gone;
				ListCell   *glc;

				if (!elabel_touches(e, v))
					continue;
				plan = plan_get(cx, e, li, 11);
				if (plan == NULL)
					plan = plan_put(cx, e, li, 11,
									psprintf("DELETE FROM %s AS t WHERE %s RETURNING %s",
											 e->tbl, incident_cond(e, v), rel_ret(e)), 0);
				wrun(cx, plan, NULL, 0, NULL, &wa);
				cx->counters.rels_deleted += SPI_processed;
				gone = spi_jsonb_list();
				foreach(glc, gone)
					ent_set(cx, lfirst(glc), NULL, true);
			}
		}
		else
		{
			plan = plan_get(cx, v, 0, 12);
			if (plan == NULL)
			{
				StringInfoData q;

				initStringInfo(&q);
				foreach(elc, cx->elabels)
				{
					ELabel	   *e = lfirst(elc);

					/* ON DELETE CASCADE labels: the edges go with the node */
					if (!elabel_touches(e, v) || e->cascade)
						continue;
					appendStringInfo(&q, "%sEXISTS (SELECT 1 FROM %s AS t WHERE %s)",
									 q.len ? " OR " : "SELECT ", e->tbl, incident_cond(e, v));
				}
				if (q.len == 0)
					appendStringInfoString(&q, "SELECT false");
				plan = plan_put(cx, v, 0, 12, q.data, 0);
			}
			wrun(cx, plan, NULL, 0, NULL, &wa);
			if (SPI_processed > 0)
			{
				bool		isnull;
				bool		has = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
															 SPI_tuptable->tupdesc, 1, &isnull));

				if (!isnull && has)
					ereport(ERROR,
							(errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
							 errmsg("Cypher error at position %d: cannot delete node %lld with label \"%s\" because it still has relationships",
									char_pos(cx, c->pos), (long long) wa.a, v->label),
							 errhint("Use DETACH DELETE to delete the node together with its relationships.")));
			}
			SPI_freetuptable(SPI_tuptable);
		}
		plan = plan_get(cx, v, 0, 13);
		if (plan == NULL)
			plan = plan_put(cx, v, 0, 13,
							psprintf("DELETE FROM %s AS t WHERE t.%s = $3", v->tbl,
									 quote_identifier(v->key)), 0);
		wrun(cx, plan, NULL, 0, NULL, &wa);
		cx->counters.nodes_deleted += SPI_processed;
		if (SPI_processed > 0)
			ent_set(cx, j, NULL, true);
	}
}

/* ---------------- read segments ---------------- */

static void
stream_query(const char *sql, int nargs, Oid *types, Datum *values, char *nulls,
			 bool read_only, Tuplestorestate *tupstore, TupleDesc tupdesc)
{
	Portal		portal;

	portal = SPI_cursor_open_with_args(NULL, sql, nargs, types, values, nulls, read_only, 0);
	for (;;)
	{
		uint64		i;

		SPI_cursor_fetch(portal, true, 1000);
		if (SPI_processed == 0)
			break;
		for (i = 0; i < SPI_processed; i++)
		{
			bool		isnull;
			Datum		d = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &isnull);

			tuplestore_putvalues(tupstore, tupdesc, &d, &isnull);
		}
		SPI_freetuptable(SPI_tuptable);
		CHECK_FOR_INTERRUPTS();
	}
	SPI_cursor_close(portal);
}

/*
 * Run a run of read clauses over the current bindings: either the final
 * RETURN (rows go to the tuplestore, returns true) or a new binding table.
 */
static bool
exec_read(CyCtx *cx, Bindings *B, List *clauses, Tuplestorestate *ts, TupleDesc td)
{
	int			nv = list_length(B->schema);
	int			nrows = list_length(B->rows);
	bool		unnest = !(nv == 0 && nrows == 1);
	int			nargs = unnest ? 3 + nv : 2;
	Oid		   *types = palloc(sizeof(Oid) * nargs);
	Datum	   *vals = palloc0(sizeof(Datum) * nargs);
	char	   *nulls = palloc(nargs);
	Stage		st;
	char	   *sql;
	StringInfoData q;
	List	   *schema = NIL;
	List	   *rows = NIL;
	ListCell   *lc;
	uint64		i;
	int			ret;

	memset(&st, 0, sizeof(st));
	memset(nulls, ' ', nargs);
	types[0] = JSONBOID;
	types[1] = TIMESTAMPTZOID;
	vals[0] = JsonbPGetDatum(cx->params);
	nulls[1] = 'n';
	if (unnest)
	{
		char	   *al = next_alias(cx, "b");
		Datum	   *ords = palloc(sizeof(Datum) * Max(nrows, 1));
		int			k;

		initStringInfo(&q);
		appendStringInfoString(&q, "ROWS FROM (pg_catalog.unnest($3::pg_catalog.int8[])");
		for (k = 0; k < nv; k++)
			appendStringInfo(&q, ", pg_catalog.unnest($%d::pg_catalog.jsonb[])", 4 + k);
		appendStringInfo(&q, ") AS %s(ord", al);
		for (k = 0; k < nv; k++)
			appendStringInfo(&q, ", v%d", k);
		appendStringInfoChar(&q, ')');
		st.from = list_make1(q.data);
		foreach(lc, B->schema)
			st.vars = lappend(st.vars, bvar_cvar(lfirst(lc),
												 psprintf("%s.v%d", al, foreach_current_index(lc))));

		types[2] = INT8ARRAYOID;
		for (k = 0; k < nrows; k++)
			ords[k] = Int64GetDatum(k + 1);
		vals[2] = nrows > 0 ? PointerGetDatum(construct_array_builtin(ords, nrows, INT8OID))
			: PointerGetDatum(construct_empty_array(INT8OID));
		for (k = 0; k < nv; k++)
		{
			Datum	   *el = palloc0(sizeof(Datum) * Max(nrows, 1));
			bool	   *en = palloc0(sizeof(bool) * Max(nrows, 1));
			int			dims[1];
			int			lbs[1];

			foreach(lc, B->rows)
			{
				Jsonb	   *j = ent_resolve(cx, ((Jsonb **) lfirst(lc))[k]);
				int			ri = foreach_current_index(lc);

				if (j)
					el[ri] = JsonbPGetDatum(j);
				else
					en[ri] = true;
			}
			types[3 + k] = JSONBARRAYOID;
			dims[0] = nrows;
			lbs[0] = 1;
			vals[3 + k] = nrows > 0 ?
				PointerGetDatum(construct_md_array(el, en, 1, dims, lbs, JSONBOID, -1, false, TYPALIGN_INT)) :
				PointerGetDatum(construct_empty_array(JSONBOID));
		}
	}

	sql = translate_clauses(cx, &st, clauses);
	if (sql)
	{
		stream_query(sql, nargs, types, vals, nulls, false, ts, td);
		return true;
	}

	/* export the variables in scope as the new binding table */
	initStringInfo(&q);
	appendStringInfoString(&q, "SELECT ");
	foreach(lc, st.vars)
	{
		CVar	   *v = lfirst(lc);
		BVar	   *bv;

		if (v->name == NULL || schema_index(schema, v->name) >= 0)
			continue;
		bv = mkbvar(v->name, v->kind);
		bv->ispath = v->ispath;
		appendStringInfo(&q, "%s%s", schema ? ", " : "",
						 v->kind == VK_NODE ? node_json(v) : v->kind == VK_REL ? rel_json(v) : v->expr);
		schema = lappend(schema, bv);
	}
	if (schema == NIL)
		appendStringInfoString(&q, "1");
	append_from_where(&q, &st);
	ret = SPI_execute_with_args(q.data, nargs, types, vals, nulls, false, 0);
	if (ret != SPI_OK_SELECT)
		elog(ERROR, "SPI_execute_with_args failed: %s", SPI_result_code_string(ret));
	for (i = 0; i < SPI_processed; i++)
	{
		Jsonb	  **row = palloc0(sizeof(Jsonb *) * Max(list_length(schema), 1));
		int			k;

		for (k = 0; k < list_length(schema); k++)
			row[k] = spi_jsonb(i, k + 1);
		rows = lappend(rows, row);
	}
	SPI_freetuptable(SPI_tuptable);
	B->schema = schema;
	B->rows = rows;
	return false;
}

static bool
is_read_clause(Clause *c)
{
	return !is_write_clause(c);
}

static void exec_write_clause(CyCtx *cx, Bindings *B, Clause *c);

/*
 * FOREACH (x IN list | clauses): the current rows are expanded by
 * unwinding the list (as UNWIND would), the inner write clauses run over
 * the expanded rows, and the outer bindings are kept unchanged (variables
 * introduced inside FOREACH are not visible after it; changes to entities
 * are, through entmap).
 */
static void
exec_foreach(CyCtx *cx, Bindings *B, Clause *c)
{
	Bindings	inner;
	Clause	   *u = palloc0(sizeof(Clause));
	ListCell   *lc;

	check_stack_depth();
	if (schema_index(B->schema, c->var) >= 0)
		cy_error(cx, ERRCODE_DUPLICATE_ALIAS, c->pos, "variable `%s` is already declared", c->var);
	u->kind = CK_UNWIND;
	u->expr = c->expr;
	u->var = c->var;
	u->pos = c->pos;
	inner.schema = B->schema;
	inner.rows = B->rows;
	(void) exec_read(cx, &inner, list_make1(u), NULL, NULL);

	/*
	 * A list of nodes (or of relationships) makes the loop variable a node
	 * (relationship), so that it can be used in patterns, SET and DELETE.
	 */
	{
		int			idx = schema_index(inner.schema, c->var);
		int			kind = ENT_NONE;
		bool		uniform = true;

		foreach(lc, inner.rows)
		{
			Jsonb	   *j = ((Jsonb **) lfirst(lc))[idx];
			int			k;

			if (j == NULL)
				continue;
			k = ent_kind(j);
			if (k != ENT_NODE && k != ENT_REL)
				uniform = false;
			else if (kind == ENT_NONE)
				kind = k;
			else if (kind != k)
				uniform = false;
			if (!uniform)
				break;
		}
		if (uniform && kind != ENT_NONE)
		{
			BVar	   *bv = mkbvar(c->var, kind == ENT_NODE ? VK_NODE : VK_REL);

			inner.schema = list_copy(inner.schema);
			list_nth_cell(inner.schema, idx)->ptr_value = bv;
		}
	}
	foreach(lc, c->body)
		exec_write_clause(cx, &inner, lfirst(lc));
}

static void
exec_write_clause(CyCtx *cx, Bindings *B, Clause *c)
{
	switch (c->kind)
	{
		case CK_CREATE:
			exec_create(cx, B, c);
			break;
		case CK_MERGE:
			exec_merge(cx, B, c);
			break;
		case CK_SET:
		case CK_REMOVE:
			exec_set(cx, B, c);
			break;
		case CK_DELETE:
			exec_delete(cx, B, c);
			break;
		case CK_FOREACH:
			exec_foreach(cx, B, c);
			break;
		default:
			elog(ERROR, "unexpected Cypher clause kind %d", (int) c->kind);
	}
}

/* Execute a single query containing write clauses. */
static void
run_exec(CyCtx *cx, List *clauses, Tuplestorestate *ts, TupleDesc td)
{
	Bindings	B;
	HASHCTL		ctl;
	int			n = list_length(clauses);
	int			i = 0;
	bool		returned = false;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(EntKey);
	ctl.entrysize = sizeof(EntEntry);
	ctl.hcxt = CurrentMemoryContext;
	cx->entmap = hash_create("pg_graph Cypher entities", 256, &ctl,
							 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	B.schema = NIL;
	B.rows = list_make1(palloc0(sizeof(Jsonb *)));
	while (i < n)
	{
		Clause	   *c = list_nth(clauses, i);

		if (is_read_clause(c))
		{
			int			j = i;

			while (j < n && is_read_clause(list_nth(clauses, j)))
				j++;
			returned = exec_read(cx, &B, list_truncate(list_copy_tail(clauses, i), j - i), ts, td);
			i = j;
			continue;
		}
		exec_write_clause(cx, &B, c);
		i++;
	}
	if (!returned)
	{
		char	   *s = psprintf("{\"nodes_created\": " INT64_FORMAT ", \"nodes_deleted\": " INT64_FORMAT
								 ", \"relationships_created\": " INT64_FORMAT
								 ", \"relationships_deleted\": " INT64_FORMAT
								 ", \"properties_set\": " INT64_FORMAT "}",
								 cx->counters.nodes_created, cx->counters.nodes_deleted,
								 cx->counters.rels_created, cx->counters.rels_deleted,
								 cx->counters.props_set);
		Datum		d = DirectFunctionCall1(jsonb_in, CStringGetDatum(s));
		bool		isnull = false;

		tuplestore_putvalues(ts, td, &d, &isnull);
	}
}

/* ----------------------------------------------------------------
 * shortestPath() / allShortestPaths() helper
 * ----------------------------------------------------------------
 */
typedef struct BfsKey
{
	int64		id;
	int32		lbl;
	int32		pad;
} BfsKey;

typedef struct BfsNode
{
	BfsKey		key;
	int			depth;
	bool		visible;
	Jsonb	   *json;
	List	   *parents;		/* BfsParent* */
} BfsNode;

typedef struct BfsParent
{
	BfsNode    *from;
	Jsonb	   *rel;
} BfsParent;

static void
bfs_emit(Jsonb **nodes, Jsonb **rels, int len, Tuplestorestate *ts, TupleDesc td)
{
	StringInfoData b;
	Datum		d;
	bool		isnull = false;
	int			i;

	initStringInfo(&b);
	appendStringInfoString(&b, "{\"nodes\": [");
	for (i = 0; i <= len; i++)
	{
		if (i > 0)
			appendStringInfoString(&b, ", ");
		(void) JsonbToCString(&b, &nodes[i]->root, VARSIZE(nodes[i]));
	}
	appendStringInfoString(&b, "], \"relationships\": [");
	for (i = 0; i < len; i++)
	{
		if (i > 0)
			appendStringInfoString(&b, ", ");
		(void) JsonbToCString(&b, &rels[i]->root, VARSIZE(rels[i]));
	}
	appendStringInfoString(&b, "]}");
	d = DirectFunctionCall1(jsonb_in, CStringGetDatum(b.data));
	tuplestore_putvalues(ts, td, &d, &isnull);
}

/* enumerate shortest paths back from node x (position pos in the path) */
static void
bfs_paths(BfsNode *x, int pos, Jsonb **nodes, Jsonb **rels, int len, bool all,
		  Tuplestorestate *ts, TupleDesc td)
{
	ListCell   *lc;

	CHECK_FOR_INTERRUPTS();
	nodes[pos] = x->json;
	if (pos == 0)
	{
		bfs_emit(nodes, rels, len, ts, td);
		return;
	}
	foreach(lc, x->parents)
	{
		BfsParent  *p = lfirst(lc);

		if (p->from->depth != pos - 1 || !p->from->visible)
			continue;
		rels[pos - 1] = p->rel;
		bfs_paths(p->from, pos - 1, nodes, rels, len, all, ts, td);
		if (!all)
			return;
	}
}

/* visibility (privileges / RLS) and JSON of newly reached vertices */
static void
bfs_fetch_nodes(CyCtx *cx, HTAB *h, List *pending)
{
	ListCell   *vlc;

	foreach(vlc, cx->vlabels)
	{
		int			li = foreach_current_index(vlc);
		Datum	   *ids = palloc(sizeof(Datum) * Max(list_length(pending), 1));
		int			n = 0;
		ListCell   *lc;
		Oid			types[1] = {INT8ARRAYOID};
		Datum		vals[1];
		uint64		i;
		int			ret;

		foreach(lc, pending)
		{
			BfsNode    *bn = lfirst(lc);

			if (bn->key.lbl == li)
				ids[n++] = Int64GetDatum(bn->key.id);
		}
		if (n == 0)
			continue;
		vals[0] = PointerGetDatum(construct_array_builtin(ids, n, INT8OID));
		ret = SPI_execute_with_args(psprintf("SELECT v.id, pg_catalog.jsonb_build_object('id', v.id, 'label', v.label, "
											 "'properties', v.props) FROM %s v WHERE v.id = ANY ($1)",
											 vertex_rel(cx, list_make1(makeString(((VLabel *) lfirst(vlc))->label)))),
									1, types, vals, NULL, true, 0);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "SPI_execute_with_args failed: %s", SPI_result_code_string(ret));
		for (i = 0; i < SPI_processed; i++)
		{
			bool		isnull;
			BfsKey		k;
			BfsNode    *bn;

			memset(&k, 0, sizeof(k));
			k.lbl = li;
			k.id = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &isnull));
			bn = hash_search(h, &k, HASH_FIND, NULL);
			if (bn)
			{
				bn->visible = true;
				bn->json = spi_jsonb(i, 2);
			}
		}
		SPI_freetuptable(SPI_tuptable);
	}
}

static void
cypher_shortest(CyCtx *cx, int64 src, int srcl, int64 dst, int dstl, List *types,
				int dir, int minh, int maxh, bool all, Datum as_of, bool as_of_null,
				Tuplestorestate *ts, TupleDesc td)
{
	HASHCTL		ctl;
	HTAB	   *h;
	BfsKey		k;
	BfsNode    *s;
	BfsNode    *target = NULL;
	List	   *frontier;
	const char *cur = dir == DIR_IN ? "d" : "s";
	const char *nxt = dir == DIR_IN ? "s" : "d";
	char	   *esql;
	int			d;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(BfsKey);
	ctl.entrysize = sizeof(BfsNode);
	ctl.hcxt = CurrentMemoryContext;
	h = hash_create("pg_graph shortest path", 1024, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	memset(&k, 0, sizeof(k));
	k.id = src;
	k.lbl = srcl;
	s = hash_search(h, &k, HASH_ENTER, NULL);
	s->depth = 0;
	s->visible = false;
	s->json = NULL;
	s->parents = NIL;
	bfs_fetch_nodes(cx, h, list_make1(s));
	if (!s->visible)
		return;
	if (src == dst && srcl == dstl)
	{
		if (minh == 0)
		{
			Jsonb	   *nodes[1];

			nodes[0] = s->json;
			bfs_emit(nodes, NULL, 0, ts, td);
		}
		return;					/* a node is not its own shortest path of length >= 1 */
	}

	esql = psprintf("SELECT e.%s, e.%sl, e.%s, e.%sl, pg_catalog.jsonb_build_object('id', e.eid, 'type', e.type, "
					"'start', e.sid, 'end', e.did, 'properties', e.props) "
					"FROM %s e WHERE e.%s = ANY ($3) ORDER BY 1, 3, e.eid",
					cur, cur, nxt, nxt, edge_rel_ext(cx, types, dir == DIR_BOTH, true), cur);
	frontier = list_make1(s);
	for (d = 0; d < maxh && frontier != NIL && target == NULL; d++)
	{
		Datum	   *ids = palloc(sizeof(Datum) * list_length(frontier));
		Oid			argt[3] = {JSONBOID, TIMESTAMPTZOID, INT8ARRAYOID};
		Datum		vals[3];
		char		nulls[3] = {'n', ' ', ' '};
		List	   *pending = NIL;
		ListCell   *lc;
		uint64		i;
		int			ret;

		foreach(lc, frontier)
			ids[foreach_current_index(lc)] = Int64GetDatum(((BfsNode *) lfirst(lc))->key.id);
		vals[0] = (Datum) 0;
		vals[1] = as_of;
		if (as_of_null)
			nulls[1] = 'n';
		vals[2] = PointerGetDatum(construct_array_builtin(ids, list_length(frontier), INT8OID));
		ret = SPI_execute_with_args(esql, 3, argt, vals, nulls, true, 0);
		if (ret != SPI_OK_SELECT)
			elog(ERROR, "SPI_execute_with_args failed: %s", SPI_result_code_string(ret));
		for (i = 0; i < SPI_processed; i++)
		{
			HeapTuple	tup = SPI_tuptable->vals[i];
			TupleDesc	desc = SPI_tuptable->tupdesc;
			bool		isnull;
			BfsKey		ck,
						nk;
			BfsNode    *cn,
					   *nn;
			bool		found;
			BfsParent  *bp;

			memset(&ck, 0, sizeof(ck));
			memset(&nk, 0, sizeof(nk));
			ck.id = DatumGetInt64(SPI_getbinval(tup, desc, 1, &isnull));
			ck.lbl = vlabel_index(cx, SPI_getvalue(tup, desc, 2));
			nk.id = DatumGetInt64(SPI_getbinval(tup, desc, 3, &isnull));
			nk.lbl = vlabel_index(cx, SPI_getvalue(tup, desc, 4));
			cn = hash_search(h, &ck, HASH_FIND, NULL);
			if (cn == NULL || cn->depth != d || !cn->visible || nk.lbl < 0)
				continue;
			nn = hash_search(h, &nk, HASH_ENTER, &found);
			if (!found)
			{
				nn->depth = d + 1;
				nn->visible = false;
				nn->json = NULL;
				nn->parents = NIL;
				pending = lappend(pending, nn);
			}
			else if (nn->depth != d + 1 || (!all && nn->parents != NIL))
				continue;
			bp = palloc(sizeof(BfsParent));
			bp->from = cn;
			bp->rel = spi_jsonb(i, 5);
			nn->parents = lappend(nn->parents, bp);
		}
		SPI_freetuptable(SPI_tuptable);
		bfs_fetch_nodes(cx, h, pending);
		frontier = NIL;
		foreach(lc, pending)
		{
			BfsNode    *bn = lfirst(lc);

			if (!bn->visible)
				continue;
			frontier = lappend(frontier, bn);
			if (bn->key.id == dst && bn->key.lbl == dstl && d + 1 >= minh)
				target = bn;
		}
		CHECK_FOR_INTERRUPTS();
	}
	if (target)
	{
		Jsonb	  **nodes = palloc(sizeof(Jsonb *) * (target->depth + 1));
		Jsonb	  **rels = palloc(sizeof(Jsonb *) * Max(target->depth, 1));

		bfs_paths(target, target->depth, nodes, rels, target->depth, all, ts, td);
	}
}

/* ----------------------------------------------------------------
 * SQL-callable functions
 * ----------------------------------------------------------------
 */
Datum
graph_cypher_sql(PG_FUNCTION_ARGS)
{
	CyCtx		cx;
	char	   *sql;
	MemoryContext oldcxt = CurrentMemoryContext;

	init_ctx(&cx, fcinfo);
	SPI_connect();
	load_catalog(&cx);
	sql = translate_query(&cx);
	MemoryContextSwitchTo(oldcxt);
	sql = pstrdup(sql);
	SPI_finish();
	PG_RETURN_TEXT_P(cstring_to_text(sql));
}

Datum
graph_cypher(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	CyCtx		cx;
	char	   *sql;
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	MemoryContext oldcxt;
	Oid			argtypes[2] = {JSONBOID, TIMESTAMPTZOID};
	Datum		values[2];
	char		nulls[2] = {' ', ' '};

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		(rsinfo->allowedModes & SFRM_Materialize) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph_cypher must be called in a context that accepts a set")));

	init_ctx(&cx, fcinfo);

	oldcxt = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTemplateTupleDesc(1);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "graph_cypher", JSONBOID, -1, 0);
	TupleDescFinalize(tupdesc);
	tupstore = tuplestore_begin_heap(true, false, work_mem);
	MemoryContextSwitchTo(oldcxt);

	SPI_connect();
	load_catalog(&cx);
	sql = translate_query(&cx);

	values[0] = JsonbPGetDatum(cx.params);
	if (PG_NARGS() > 3 && !PG_ARGISNULL(3))
		values[1] = PG_GETARG_DATUM(3);
	else
	{
		values[1] = (Datum) 0;
		nulls[1] = 'n';
	}

	stream_query(sql, 2, argtypes, values, nulls, true, tupstore, tupdesc);
	SPI_finish();

	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;
	return (Datum) 0;
}

/*
 * graph_cypher_exec(graph, query, params): like graph_cypher(), but also
 * runs write clauses (CREATE, MERGE, SET, REMOVE, DELETE).  A query
 * without RETURN yields one row of update counters.
 */
Datum
graph_cypher_exec(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	CyCtx		cx;
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	MemoryContext oldcxt;
	List	   *clauses;

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		(rsinfo->allowedModes & SFRM_Materialize) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph_cypher_exec must be called in a context that accepts a set")));

	init_ctx(&cx, fcinfo);
	cx.mode = CY_EXEC;

	oldcxt = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTemplateTupleDesc(1);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "graph_cypher_exec", JSONBOID, -1, 0);
	TupleDescFinalize(tupdesc);
	tupstore = tuplestore_begin_heap(true, false, work_mem);
	MemoryContextSwitchTo(oldcxt);

	SPI_connect();
	load_catalog(&cx);
	lex(&cx);
	clauses = parse_single_query(&cx);
	if (has_write_clause(clauses))
	{
		Tok		   *t = peek(&cx);

		if (tok_is_kw(t, "UNION"))
			cy_error(&cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos,
					 "write clauses cannot be used in a query with UNION");
		accept_op(&cx, ";");
		if (peek(&cx)->type != TK_EOF)
			syntax_error(&cx, "end of query");
		PreventCommandIfReadOnly("graph_cypher_exec() with write clauses");
		run_exec(&cx, clauses, tupstore, tupdesc);
	}
	else
	{
		/* read-only query: same translation as graph_cypher() */
		Oid			argtypes[2] = {JSONBOID, TIMESTAMPTZOID};
		Datum		values[2];
		char		nulls[2] = {' ', 'n'};
		char	   *sql;

		cx.mode = CY_EXEC_UNION;
		sql = translate_query(&cx);
		values[0] = JsonbPGetDatum(cx.params);
		values[1] = (Datum) 0;
		stream_query(sql, 2, argtypes, values, nulls, false, tupstore, tupdesc);
	}
	SPI_finish();

	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;
	return (Datum) 0;
}

/*
 * _graph_cypher_shortest(graph, src, src_label, dst, dst_label, types,
 *                        direction, min_hops, max_hops, all_paths, as_of)
 * Internal helper behind shortestPath() / allShortestPaths().
 */
Datum
graph_cypher_shortest(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	CyCtx		cx;
	List	   *types = NIL;
	int			i;
	int			srcl,
				dstl,
				dir,
				minh,
				maxh;

	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	MemoryContext oldcxt;

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		(rsinfo->allowedModes & SFRM_Materialize) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("_graph_cypher_shortest must be called in a context that accepts a set")));
	oldcxt = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTemplateTupleDesc(1);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "path", JSONBOID, -1, 0);
	TupleDescFinalize(tupdesc);
	tupstore = tuplestore_begin_heap(true, false, work_mem);
	MemoryContextSwitchTo(oldcxt);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;

	for (i = 0; i <= 9; i++)
		if (i != 5 && PG_ARGISNULL(i))
			return (Datum) 0;	/* no path */
	memset(&cx, 0, sizeof(cx));
	cx.graph = text_to_cstring(PG_GETARG_TEXT_PP(0));
	cx.query = "";
	dir = PG_GETARG_INT32(6);
	minh = PG_GETARG_INT32(7);
	maxh = PG_GETARG_INT32(8);
	if (dir < DIR_OUT || dir > DIR_BOTH || minh < 0 || minh > 1 || maxh < 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid shortest path arguments")));

	SPI_connect();
	load_catalog(&cx);
	if (!PG_ARGISNULL(5))
	{
		Datum	   *elems;
		bool	   *enulls;
		int			n;

		deconstruct_array_builtin(PG_GETARG_ARRAYTYPE_P(5), TEXTOID, &elems, &enulls, &n);
		for (i = 0; i < n; i++)
		{
			char	   *t;

			if (enulls[i])
				continue;
			t = TextDatumGetCString(elems[i]);
			if (find_elabel(&cx, t) == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_UNDEFINED_OBJECT),
						 errmsg("relationship type \"%s\" does not exist in graph \"%s\"", t, cx.graph)));
			types = lappend(types, makeString(t));
		}
	}
	srcl = vlabel_index(&cx, text_to_cstring(PG_GETARG_TEXT_PP(2)));
	dstl = vlabel_index(&cx, text_to_cstring(PG_GETARG_TEXT_PP(4)));
	if (srcl >= 0 && dstl >= 0)
		cypher_shortest(&cx, PG_GETARG_INT64(1), srcl, PG_GETARG_INT64(3), dstl, types,
						dir, minh, maxh, PG_GETARG_BOOL(9),
						PG_ARGISNULL(10) ? (Datum) 0 : PG_GETARG_DATUM(10), PG_ARGISNULL(10),
						rsinfo->setResult, rsinfo->setDesc);
	SPI_finish();
	return (Datum) 0;
}
