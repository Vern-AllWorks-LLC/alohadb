/*-------------------------------------------------------------------------
 *
 * cypher.c
 *	  Read-only OpenCypher subset for pg_graph.
 *
 *	  graph_cypher(graph, query, params, as_of) parses a Cypher query with a
 *	  hand-written recursive-descent parser and translates it into one SQL
 *	  statement over the vertex and edge tables registered for the graph in
 *	  the pg_graph catalog.  The statement is executed through SPI as the
 *	  calling user (table privileges and RLS apply) and every result row is
 *	  returned as a jsonb object keyed by the RETURN aliases.
 *	  graph_cypher_sql() returns the generated SQL instead.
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
 * Copyright (c) 2026, AlohaDB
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

typedef struct VLabel
{
	char	   *label;
	char	   *tbl;			/* regclass output, already quoted */
	char	   *key;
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
	EK_CASE						/* a = operand, args = whens, keys = thens, b = else */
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

typedef struct PathPat
{
	List	   *nodes;
	List	   *rels;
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
	CK_RETURN
} ClauseKind;

typedef struct Clause
{
	ClauseKind	kind;
	bool		optional;
	List	   *patterns;
	CyExpr	   *where;
	Projection *proj;
	CyExpr	   *expr;
	char	   *var;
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
		tok_is_kw(t, "FOREACH") || tok_is_kw(t, "CALL") || tok_is_kw(t, "LOAD");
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

static PathPat *
parse_path(CyCtx *cx)
{
	PathPat    *p = palloc0(sizeof(PathPat));

	p->pos = peek(cx)->pos;
	if (peek(cx)->type == TK_IDENT && tok_is_op(peekn(cx, 1), "="))
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, p->pos, "named paths are not supported");
	if (peek(cx)->type == TK_IDENT &&
		(pg_strcasecmp(peek(cx)->s, "shortestPath") == 0 ||
		 pg_strcasecmp(peek(cx)->s, "allShortestPaths") == 0))
		cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, p->pos,
				 "%s() is not supported; use graph_shortest_path()", peek(cx)->s);
	p->nodes = lappend(p->nodes, parse_node(cx));
	while (tok_is_op(peek(cx), "-") || tok_is_op(peek(cx), "<"))
	{
		p->rels = lappend(p->rels, parse_rel(cx));
		p->nodes = lappend(p->nodes, parse_node(cx));
	}
	return p;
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
				c->patterns = lappend(c->patterns, parse_path(cx));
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
				if (write_clause_kw(t))
					cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos,
							 "%s is not supported: graph_cypher is read-only",
							 asc_toupper(t->s, strlen(t->s)));
				syntax_error(cx, "end of query or UNION after RETURN");
			}
			return clauses;
		}
		else if (write_clause_kw(t))
			cy_error(cx, ERRCODE_FEATURE_NOT_SUPPORTED, t->pos,
					 "%s is not supported: graph_cypher is read-only",
					 asc_toupper(t->s, strlen(t->s)));
		else if (t->type == TK_EOF || tok_is_kw(t, "UNION") || tok_is_op(t, ";"))
		{
			cy_error(cx, ERRCODE_SYNTAX_ERROR, t->pos, "query must end with a RETURN clause");
		}
		else
			syntax_error(cx, "MATCH, OPTIONAL MATCH, WITH, UNWIND or RETURN");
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
edge_part(CyCtx *cx, StringInfo b, ELabel *e, bool reverse)
{
	const char *s = quote_identifier(e->src);
	const char *d = quote_identifier(e->dst);

	appendStringInfo(b,
					 "SELECT %s || ':' || t.tableoid::pg_catalog.oid::pg_catalog.text || t.ctid::pg_catalog.text AS eid, "
					 "%s::pg_catalog.text AS type, "
					 "t.%s::pg_catalog.int8 AS s, t.%s::pg_catalog.int8 AS d, "
					 "t.%s::pg_catalog.int8 AS sid, t.%s::pg_catalog.int8 AS did, "
					 "pg_catalog.jsonb_strip_nulls(pg_catalog.to_jsonb(t)) AS props "
					 "FROM %s t WHERE t.%s IS NOT NULL AND t.%s IS NOT NULL",
					 quote_literal_cstr(e->label), quote_literal_cstr(e->label),
					 reverse ? d : s, reverse ? s : d, s, d, e->tbl, s, d);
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
 * (eid, type, s, d, sid, did, props) relation over the given edge labels
 * (NIL = all).  both: every edge in both orientations; otherwise only
 * undirected labels are doubled.
 */
static char *
edge_rel(CyCtx *cx, List *types, bool both)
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
		edge_part(cx, &b, e, false);
		if (both || !e->directed)
		{
			appendStringInfoString(&b, " UNION ALL ");
			edge_part(cx, &b, e, true);
		}
	}
	if (first)
		appendStringInfoString(&b,
							   "SELECT NULL::pg_catalog.text AS eid, NULL::pg_catalog.text AS type, "
							   "NULL::pg_catalog.int8 AS s, NULL::pg_catalog.int8 AS d, "
							   "NULL::pg_catalog.int8 AS sid, NULL::pg_catalog.int8 AS did, "
							   "NULL::pg_catalog.jsonb AS props WHERE false");
	appendStringInfoChar(&b, ')');
	return b.data;
}

static char *
fn(CyCtx *cx, const char *name)
{
	return psprintf("%s._graph_cypher_%s", cx->schema, name);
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
			"tofloat", "toboolean", "abs", "trim", "head", "last", NULL
		};
		const char *const *h;

		for (h = unary_helpers; *h; h++)
		{
			if (strcmp(f, *h) == 0)
			{
				const char *hn = (strcmp(f, "length") == 0) ? "size" : f;

				check_nargs(cx, e, 1);
				return mkcexp(psprintf("%s(%s)", fn(cx, hn), compj(cx, vars, linitial(e->args))), false);
			}
		}
	}
	cy_error(cx, ERRCODE_UNDEFINED_FUNCTION, e->pos, "unknown function %s()", f);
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
		int			i;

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
				if (n->var == NULL && n->labels == NIL && n->pkeys == NIL && nn > 1)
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
				appendStringInfo(&q,
								 "LATERAL (WITH RECURSIVE %s(endid, depth, eids, rels) AS ("
								 "SELECT %s, 0, ARRAY[]::pg_catalog.text[], '[]'::pg_catalog.jsonb "
								 "UNION ALL "
								 "SELECT e.%s, p.depth + 1, p.eids || e.eid, "
								 "p.rels || pg_catalog.jsonb_build_array(pg_catalog.jsonb_build_object("
								 "'id', e.eid, 'type', e.type, 'start', e.sid, 'end', e.did, 'properties', e.props)) "
								 "FROM %s p JOIN %s e ON e.%s = p.endid "
								 "WHERE p.depth < %d AND NOT (e.eid = ANY (p.eids))",
								 cte, ids[i], nxt, cte, edge_rel(cx, types, r->dir == DIR_BOTH),
								 cur, maxh);
				foreach(lc, tmp.where)
					appendStringInfo(&q, " AND %s", (char *) lfirst(lc));
				appendStringInfo(&q, ") SELECT endid, eids, rels FROM %s WHERE depth >= %d) %s",
								 cte, r->minh, al);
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

static char *
translate_single(CyCtx *cx, List *clauses)
{
	Stage		st;
	ListCell   *lc;

	memset(&st, 0, sizeof(st));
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
			case CK_RETURN:
				return translate_projection(cx, &st, c->proj, true, NULL);
		}
	}
	elog(ERROR, "Cypher query without RETURN");
	return NULL;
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
					 "src_label, dst_label "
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
	Portal		portal;

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		(rsinfo->allowedModes & SFRM_Materialize) == 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("graph_cypher must be called in a context that accepts a set")));

	init_ctx(&cx, fcinfo);

	oldcxt = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	tupdesc = CreateTemplateTupleDesc(1);
	TupleDescInitEntry(tupdesc, (AttrNumber) 1, "graph_cypher", JSONBOID, -1, 0);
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

	portal = SPI_cursor_open_with_args(NULL, sql, 2, argtypes, values, nulls, true, 0);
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
	SPI_finish();

	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;
	return (Datum) 0;
}
