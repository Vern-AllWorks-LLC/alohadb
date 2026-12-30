/*-------------------------------------------------------------------------
 *
 * restapi_pgrst_parse.c
 *	  Parsers for the URL syntax of the table REST API at /rest/v1.
 *
 *	  Clean-room implementation written from public API documentation
 *	  (operators, select= / order= grammar, logical trees, Prefer and
 *	  Range headers).  The parsers only build trees (see
 *	  restapi_pgrst.h); they never produce SQL, so a value cannot reach the
 *	  query text from here.  Errors are reported as "unexpected ...
 *	  expecting ..." strings (the "details" of a PGRST100 error).
 *
 *	  Only palloc and StringInfo are used: the file also builds as part
 *	  of the standalone fuzz harness (fuzz/pgrst_fuzz.c).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_pgrst_parse.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <ctype.h>
#include <limits.h>

#include "lib/stringinfo.h"

#include "restapi_pgrst.h"

#define PGRST_MAX_DEPTH		32		/* nesting of embeds / logic trees */
#define PGRST_MAX_ITEMS		4096	/* select items, filters, order terms */

typedef struct PS
{
	const char *s;
	int			len;
	int			pos;
	int			depth;
	char	   *err;
} PS;

static inline int
ps_peek(PS *ps, int off)
{
	return (ps->pos + off < ps->len) ? (unsigned char) ps->s[ps->pos + off] : -1;
}

static inline bool
ps_eof(PS *ps)
{
	return ps->pos >= ps->len;
}

static bool
ps_lit(PS *ps, const char *lit)
{
	int			n = strlen(lit);

	if (ps->len - ps->pos >= n && memcmp(ps->s + ps->pos, lit, n) == 0)
	{
		ps->pos += n;
		return true;
	}
	return false;
}

static void
ps_skip_ws(PS *ps)
{
	while (!ps_eof(ps) && (ps_peek(ps, 0) == ' ' || ps_peek(ps, 0) == '\t' ||
						   ps_peek(ps, 0) == '\n' || ps_peek(ps, 0) == '\r'))
		ps->pos++;
}

static bool
ps_fail(PS *ps, const char *expecting)
{
	if (ps->err)
		return false;			/* keep the first (innermost) error */
	if (ps_eof(ps))
		ps->err = psprintf("unexpected end of input expecting %s", expecting);
	else
	{
		int			c = ps_peek(ps, 0);

		if (c >= 0x20 && c < 0x7f && c != '"' && c != '\\')
			ps->err = psprintf("unexpected \"%c\" at position %d expecting %s",
							   c, ps->pos + 1, expecting);
		else
			ps->err = psprintf("unexpected character 0x%02x at position %d expecting %s",
							   c, ps->pos + 1, expecting);
	}
	return false;
}

/* characters of an unquoted identifier */
static inline bool
ident_char(PS *ps, int off)
{
	int			c = ps_peek(ps, off);

	if (c < 0)
		return false;
	if (isalnum(c) || c == '_' || c == '$' || c >= 0x80)
		return true;
	/* a dash is part of the name unless it starts "->" */
	if (c == '-' && ps_peek(ps, off + 1) != '>')
		return true;
	return false;
}

/* "..." with "" or \" for a quote and \\ for a backslash */
static bool
parse_quoted(PS *ps, char **out)
{
	StringInfoData buf;

	if (ps_peek(ps, 0) != '"')
		return ps_fail(ps, "\"");
	ps->pos++;
	initStringInfo(&buf);
	for (;;)
	{
		int			c = ps_peek(ps, 0);

		if (c < 0)
			return ps_fail(ps, "closing quote");
		if (c == '\\' && (ps_peek(ps, 1) == '"' || ps_peek(ps, 1) == '\\'))
		{
			appendStringInfoChar(&buf, ps_peek(ps, 1));
			ps->pos += 2;
			continue;
		}
		if (c == '"')
		{
			if (ps_peek(ps, 1) == '"')
			{
				appendStringInfoChar(&buf, '"');
				ps->pos += 2;
				continue;
			}
			ps->pos++;
			break;
		}
		appendStringInfoChar(&buf, c);
		ps->pos++;
	}
	*out = buf.data;
	return true;
}

static bool
parse_ident(PS *ps, char **out, const char *what)
{
	int			start;

	if (ps_peek(ps, 0) == '"')
	{
		if (!parse_quoted(ps, out))
			return false;
		if ((*out)[0] == '\0')
			return ps_fail(ps, what);
		return true;
	}
	start = ps->pos;
	while (ident_char(ps, 0))
		ps->pos++;
	if (ps->pos == start)
		return ps_fail(ps, what);
	*out = pnstrdup(ps->s + start, ps->pos - start);
	return true;
}

static bool
is_int_str(const char *s)
{
	if (*s == '-')
		s++;
	if (!*s)
		return false;
	for (; *s; s++)
		if (!isdigit((unsigned char) *s))
			return false;
	return true;
}

/*
 * column [->key | ->>key]...
 * dot_term: a '.' ends an unquoted JSON key (select / order / logic trees);
 * otherwise only the end of input does (filter keys).
 */
static bool
parse_json_path(PS *ps, PgrstField *f, bool dot_term)
{
	int			cap = 0;

	while (ps_peek(ps, 0) == '-' && ps_peek(ps, 1) == '>')
	{
		PgrstJsonOp *op;

		ps->pos += 2;
		if (f->njson >= cap)
		{
			cap = cap ? cap * 2 : 4;
			f->json = f->json ? repalloc(f->json, cap * sizeof(PgrstJsonOp))
				: palloc(cap * sizeof(PgrstJsonOp));
		}
		if (f->njson >= 64)
			return ps_fail(ps, "a shorter JSON path");
		op = &f->json[f->njson++];
		memset(op, 0, sizeof(*op));
		if (ps_peek(ps, 0) == '>')
		{
			op->as_text = true;
			ps->pos++;
		}
		if (ps_peek(ps, 0) == '"')
		{
			if (!parse_quoted(ps, &op->key))
				return false;
		}
		else
		{
			int			start = ps->pos;

			for (;;)
			{
				int			c = ps_peek(ps, 0);

				if (c < 0 || c == ',' || c == '(' || c == ')' ||
					(c == ':' && ps_peek(ps, 1) == ':') ||
					(c == '-' && ps_peek(ps, 1) == '>') ||
					(dot_term && c == '.'))
					break;
				ps->pos++;
			}
			if (ps->pos == start)
				return ps_fail(ps, "JSON key");
			op->key = pnstrdup(ps->s + start, ps->pos - start);
			op->is_index = is_int_str(op->key);
		}
	}
	return true;
}

static bool
parse_field_ps(PS *ps, PgrstField *f, bool dot_term)
{
	memset(f, 0, sizeof(*f));
	if (!parse_ident(ps, &f->name, "field name"))
		return false;
	return parse_json_path(ps, f, dot_term);
}

/* ----------------------------------------------------------------
 * select=
 * ---------------------------------------------------------------- */

bool
pgrst_valid_cast(const char *s)
{
	int			n = 0;
	bool		brackets = false;

	if (!isalpha((unsigned char) *s) && *s != '_')
		return false;

	/*
	 * The type name goes into the SQL text, so it is limited to a word and
	 * optional [] suffixes.  Spaces are allowed only between the words of
	 * the multi-word built-in type names ("double precision", "timestamp
	 * with time zone", ...), never arbitrary words.
	 */
	if (strchr(s, ' '))
	{
		static const char *const words[] = {"double", "precision", "character", "varying",
		"timestamp", "time", "with", "without", "zone", "bit", "national", "char", NULL};
		const char *w = s;

		while (*w && *w != '[')
		{
			int			len = 0;
			bool		known = false;

			while (w[len] && w[len] != ' ' && w[len] != '[')
				len++;
			for (int i = 0; words[i]; i++)
				if ((int) strlen(words[i]) == len && pg_strncasecmp(words[i], w, len) == 0)
					known = true;
			if (!known)
				return false;
			w += len;
			if (*w == ' ')
				w++;
		}
	}
	for (; *s; s++, n++)
	{
		if (n >= NAMEDATALEN)
			return false;
		if (brackets)
		{
			if (s[0] == '[' && s[1] == ']')
			{
				s++;
				continue;
			}
			return false;
		}
		if (isalnum((unsigned char) *s) || *s == '_' ||
			(*s == ' ' && s[1] && s[1] != ' ' && s[1] != '['))
			continue;
		if (s[0] == '[' && s[1] == ']')
		{
			brackets = true;
			s++;
			continue;
		}
		return false;
	}
	return true;
}

static bool
parse_cast(PS *ps, char **cast)
{
	int			start = ps->pos;

	while (!ps_eof(ps) && (isalnum(ps_peek(ps, 0)) || ps_peek(ps, 0) == '_' ||
						   ps_peek(ps, 0) == '[' || ps_peek(ps, 0) == ']' ||
						   (ps_peek(ps, 0) == ' ' && isalpha(ps_peek(ps, 1)))))
		ps->pos++;
	*cast = pnstrdup(ps->s + start, ps->pos - start);
	if (!pgrst_valid_cast(*cast))
	{
		ps->pos = start;
		return ps_fail(ps, "type name");
	}
	return true;
}

static bool parse_items(PS *ps, PgrstItem **items, int *nitems, bool nested);

/* rel[!hint][!inner|!left](items) -- after the name */
static bool
parse_embed_tail(PS *ps, PgrstItem *it)
{
	while (ps_peek(ps, 0) == '!')
	{
		char	   *h;

		ps->pos++;
		if (!parse_ident(ps, &h, "embedding hint"))
			return false;
		if (strcmp(h, "inner") == 0)
			it->join = PGRST_JOIN_INNER;
		else if (strcmp(h, "left") == 0)
			it->join = PGRST_JOIN_LEFT;
		else if (it->hint == NULL)
			it->hint = h;
		else
			return ps_fail(ps, "\"(\" (only one embedding hint)");
	}
	if (ps_peek(ps, 0) != '(')
		return ps_fail(ps, "\"(\"");
	ps->pos++;
	if (++ps->depth > PGRST_MAX_DEPTH)
		return ps_fail(ps, "less nesting");
	ps_skip_ws(ps);
	if (ps_peek(ps, 0) == ')')
	{
		it->nitems = 0;
		it->items = NULL;
	}
	else if (!parse_items(ps, &it->items, &it->nitems, true))
		return false;
	ps->depth--;
	if (ps_peek(ps, 0) != ')')
		return ps_fail(ps, "\",\" or \")\"");
	ps->pos++;
	return true;
}

static bool
is_agg_name(const char *s)
{
	return strcmp(s, "sum") == 0 || strcmp(s, "avg") == 0 ||
		strcmp(s, "min") == 0 || strcmp(s, "max") == 0 ||
		strcmp(s, "count") == 0;
}

static bool
parse_item(PS *ps, PgrstItem *it)
{
	char	   *name;
	bool		quoted;

	memset(it, 0, sizeof(*it));
	ps_skip_ws(ps);
	if (ps_peek(ps, 0) == '*')
	{
		ps->pos++;
		it->kind = PGRST_ITEM_STAR;
		return true;
	}
	if (ps_lit(ps, "..."))
	{
		it->kind = PGRST_ITEM_SPREAD;
		if (!parse_ident(ps, &it->rel, "embedded resource name"))
			return false;
		return parse_embed_tail(ps, it);
	}

	quoted = ps_peek(ps, 0) == '"';
	if (!parse_ident(ps, &name, "field name, \"*\" or \"...\""))
		return false;
	if (ps_peek(ps, 0) == ':' && ps_peek(ps, 1) != ':')
	{
		ps->pos++;
		it->alias = name;
		if (ps_lit(ps, "..."))
			return ps_fail(ps, "field name (a spread cannot be aliased)");
		quoted = ps_peek(ps, 0) == '"';
		if (!parse_ident(ps, &name, "field name"))
			return false;
	}
	if (ps_peek(ps, 0) == '!' || (ps_peek(ps, 0) == '(' &&
								  !(strcmp(name, "count") == 0 && !quoted && ps_peek(ps, 1) == ')')))
	{
		it->kind = PGRST_ITEM_EMBED;
		it->rel = name;
		return parse_embed_tail(ps, it);
	}
	if (!quoted && strcmp(name, "count") == 0 && ps_lit(ps, "()"))
	{
		it->kind = PGRST_ITEM_COUNT;
		it->agg = "count";
		if (ps_lit(ps, "::") && !parse_cast(ps, &it->agg_cast))
			return false;
		return true;
	}

	/* column, with an optional JSON path */
	it->kind = PGRST_ITEM_COLUMN;
	it->field.name = name;
	if (!parse_json_path(ps, &it->field, true))
		return false;
	if (ps_lit(ps, "::") && !parse_cast(ps, &it->cast))
		return false;
	if (ps_peek(ps, 0) == '.')
	{
		char	   *agg;
		int			save = ps->pos;

		ps->pos++;
		if (!parse_ident(ps, &agg, "aggregate function"))
			return false;
		if (!is_agg_name(agg) || !ps_lit(ps, "()"))
		{
			ps->pos = save;
			return ps_fail(ps, "sum(), avg(), min(), max() or count()");
		}
		it->agg = agg;
		if (ps_lit(ps, "::") && !parse_cast(ps, &it->agg_cast))
			return false;
	}
	return true;
}

static bool
parse_items(PS *ps, PgrstItem **items, int *nitems, bool nested)
{
	int			cap = 8;
	int			n = 0;
	PgrstItem  *arr = palloc(cap * sizeof(PgrstItem));

	for (;;)
	{
		if (n >= PGRST_MAX_ITEMS)
			return ps_fail(ps, "fewer select items");
		if (n >= cap)
		{
			cap *= 2;
			arr = repalloc(arr, cap * sizeof(PgrstItem));
		}
		if (!parse_item(ps, &arr[n]))
			return false;
		n++;
		ps_skip_ws(ps);
		if (ps_peek(ps, 0) == ',')
		{
			ps->pos++;
			continue;
		}
		if (nested ? ps_peek(ps, 0) == ')' : ps_eof(ps))
			break;
		return ps_fail(ps, nested ? "\",\" or \")\"" : "\",\" or end of input");
	}
	*items = arr;
	*nitems = n;
	return true;
}

bool
pgrst_parse_select(const char *s, PgrstItem **items, int *nitems, char **err)
{
	PS			ps = {s, strlen(s), 0, 0, NULL};

	ps_skip_ws(&ps);
	if (ps_eof(&ps))
	{
		/* empty select: all columns */
		*items = palloc0(sizeof(PgrstItem));
		(*items)[0].kind = PGRST_ITEM_STAR;
		*nitems = 1;
		return true;
	}
	if (!parse_items(&ps, items, nitems, false))
	{
		*err = ps.err;
		return false;
	}
	return true;
}

bool
pgrst_parse_field(const char *s, PgrstField *field, char **err)
{
	PS			ps = {s, strlen(s), 0, 0, NULL};

	if (!parse_field_ps(&ps, field, false))
	{
		*err = ps.err;
		return false;
	}
	if (!ps_eof(&ps))
	{
		ps_fail(&ps, "\"->\", \"->>\" or end of input");
		*err = ps.err;
		return false;
	}
	return true;
}

/* ----------------------------------------------------------------
 * Filters: [not.]op[(modifier)].value
 * ---------------------------------------------------------------- */

static const struct
{
	const char *name;
	PgrstOp		op;
}			op_names[] =
{
	{"eq", PGRST_OP_EQ}, {"neq", PGRST_OP_NEQ}, {"gt", PGRST_OP_GT},
	{"gte", PGRST_OP_GTE}, {"lt", PGRST_OP_LT}, {"lte", PGRST_OP_LTE},
	{"like", PGRST_OP_LIKE}, {"ilike", PGRST_OP_ILIKE},
	{"match", PGRST_OP_MATCH}, {"imatch", PGRST_OP_IMATCH},
	{"in", PGRST_OP_IN}, {"is", PGRST_OP_IS},
	{"isdistinct", PGRST_OP_ISDISTINCT},
	{"fts", PGRST_OP_FTS}, {"plfts", PGRST_OP_PLFTS},
	{"phfts", PGRST_OP_PHFTS}, {"wfts", PGRST_OP_WFTS},
	{"cs", PGRST_OP_CS}, {"cd", PGRST_OP_CD}, {"ov", PGRST_OP_OV},
	{"sl", PGRST_OP_SL}, {"sr", PGRST_OP_SR}, {"nxr", PGRST_OP_NXR},
	{"nxl", PGRST_OP_NXL}, {"adj", PGRST_OP_ADJ},
};

const char *
pgrst_op_name(PgrstOp op)
{
	for (int i = 0; i < lengthof(op_names); i++)
		if (op_names[i].op == op)
			return op_names[i].name;
	return "?";
}

static bool
op_takes_quant(PgrstOp op)
{
	switch (op)
	{
		case PGRST_OP_EQ:
		case PGRST_OP_NEQ:
		case PGRST_OP_GT:
		case PGRST_OP_GTE:
		case PGRST_OP_LT:
		case PGRST_OP_LTE:
		case PGRST_OP_LIKE:
		case PGRST_OP_ILIKE:
		case PGRST_OP_MATCH:
		case PGRST_OP_IMATCH:
			return true;
		default:
			return false;
	}
}

static bool
op_is_fts(PgrstOp op)
{
	return op == PGRST_OP_FTS || op == PGRST_OP_PLFTS ||
		op == PGRST_OP_PHFTS || op == PGRST_OP_WFTS;
}

/* append s as a double-quoted element of a PostgreSQL array literal */
static void
append_array_elem(StringInfo buf, const char *s, int len)
{
	appendStringInfoChar(buf, '"');
	for (int i = 0; i < len; i++)
	{
		if (s[i] == '"' || s[i] == '\\')
			appendStringInfoChar(buf, '\\');
		appendStringInfoChar(buf, s[i]);
	}
	appendStringInfoChar(buf, '"');
}

/* "(a,"b,c",d)" -> {"a","b,c","d"}; ps positioned at "(" */
static bool
parse_in_list(PS *ps, char **out)
{
	StringInfoData buf;
	bool		first = true;

	if (ps_peek(ps, 0) != '(')
		return ps_fail(ps, "\"(\"");
	ps->pos++;
	initStringInfo(&buf);
	appendStringInfoChar(&buf, '{');
	if (ps_peek(ps, 0) == ')')
	{
		ps->pos++;
		appendStringInfoChar(&buf, '}');
		*out = buf.data;
		return true;
	}
	for (;;)
	{
		if (!first)
			appendStringInfoChar(&buf, ',');
		first = false;
		if (ps_peek(ps, 0) == '"')
		{
			char	   *v;

			if (!parse_quoted(ps, &v))
				return false;
			append_array_elem(&buf, v, strlen(v));
		}
		else
		{
			int			start = ps->pos;

			while (!ps_eof(ps) && ps_peek(ps, 0) != ',' && ps_peek(ps, 0) != ')')
				ps->pos++;
			append_array_elem(&buf, ps->s + start, ps->pos - start);
		}
		if (ps_peek(ps, 0) == ',')
		{
			ps->pos++;
			continue;
		}
		if (ps_peek(ps, 0) == ')')
		{
			ps->pos++;
			break;
		}
		return ps_fail(ps, "\",\" or \")\"");
	}
	appendStringInfoChar(&buf, '}');
	*out = buf.data;
	return true;
}

/*
 * A value inside a logic tree ends at "," or ")" outside quotes and
 * brackets; a fully double-quoted value is unquoted.
 */
static bool
parse_tree_value(PS *ps, char **out)
{
	int			start = ps->pos;
	int			depth = 0;
	bool		inq = false;

	if (ps_peek(ps, 0) == '"')
	{
		int			save = ps->pos;

		if (parse_quoted(ps, out) &&
			(ps_eof(ps) || ps_peek(ps, 0) == ',' || ps_peek(ps, 0) == ')'))
			return true;
		ps->pos = save;
		ps->err = NULL;
	}
	for (;;)
	{
		int			c = ps_peek(ps, 0);

		if (c < 0)
			break;
		if (inq)
		{
			if (c == '\\' && ps_peek(ps, 1) >= 0)
				ps->pos++;
			else if (c == '"')
				inq = false;
		}
		else if (c == '"')
			inq = true;
		else if (c == '{' || c == '[')
			depth++;
		else if ((c == '}' || c == ']') && depth > 0)
			depth--;
		else if (depth == 0 && (c == ',' || c == ')'))
			break;
		ps->pos++;
	}
	if (inq)
		return ps_fail(ps, "closing quote");
	*out = pnstrdup(ps->s + start, ps->pos - start);
	return true;
}

static char *
like_pattern(const char *v)
{
	char	   *r = pstrdup(v);

	for (char *p = r; *p; p++)
		if (*p == '*')
			*p = '%';
	return r;
}

/* operator part; toplevel: the value is the rest of the input */
static bool
parse_filter_ps(PS *ps, PgrstFilter *f, bool toplevel)
{
	int			start;
	char	   *opname;
	bool		found = false;

	f->negate = false;
	f->quant = PGRST_QUANT_NONE;
	f->config = NULL;
	f->value = NULL;
	f->isval = PGRST_IS_NULL;
	if (ps_lit(ps, "not."))
		f->negate = true;
	start = ps->pos;
	while (isalpha(ps_peek(ps, 0)))
		ps->pos++;
	opname = pnstrdup(ps->s + start, ps->pos - start);
	for (int i = 0; i < lengthof(op_names); i++)
		if (strcmp(op_names[i].name, opname) == 0)
		{
			f->op = op_names[i].op;
			found = true;
			break;
		}
	if (!found)
	{
		ps->pos = start;
		return ps_fail(ps, "an operator (eq, neq, gt, gte, lt, lte, like, ilike, match, imatch, "
					   "in, is, isdistinct, fts, plfts, phfts, wfts, cs, cd, ov, sl, sr, nxr, nxl, adj)");
	}
	if (ps_peek(ps, 0) == '(')
	{
		int			ms;
		char	   *mod;

		ps->pos++;
		ms = ps->pos;
		while (!ps_eof(ps) && ps_peek(ps, 0) != ')')
			ps->pos++;
		if (ps_eof(ps))
			return ps_fail(ps, "\")\"");
		mod = pnstrdup(ps->s + ms, ps->pos - ms);
		ps->pos++;
		if (op_is_fts(f->op))
		{
			if (mod[0] == '\0' || strlen(mod) >= NAMEDATALEN)
				return ps_fail(ps, "text search configuration");
			f->config = mod;
		}
		else if (op_takes_quant(f->op) && strcmp(mod, "any") == 0)
			f->quant = PGRST_QUANT_ANY;
		else if (op_takes_quant(f->op) && strcmp(mod, "all") == 0)
			f->quant = PGRST_QUANT_ALL;
		else
		{
			ps->pos = ms;
			return ps_fail(ps, op_takes_quant(f->op) ? "any or all" : "\".\"");
		}
	}
	if (ps_peek(ps, 0) != '.')
		return ps_fail(ps, "\".\"");
	ps->pos++;

	if (f->op == PGRST_OP_IN)
	{
		if (!parse_in_list(ps, &f->value))
			return false;
		if (toplevel && !ps_eof(ps))
			return ps_fail(ps, "end of input");
		return true;
	}
	if (f->op == PGRST_OP_IS)
	{
		static const struct
		{
			const char *s;
			PgrstIsValue v;
		}			isv[] = {{"null", PGRST_IS_NULL}, {"true", PGRST_IS_TRUE},
		{"false", PGRST_IS_FALSE}, {"unknown", PGRST_IS_UNKNOWN}};

		start = ps->pos;
		while (isalpha(ps_peek(ps, 0)))
			ps->pos++;
		for (int i = 0; i < lengthof(isv); i++)
			if ((int) strlen(isv[i].s) == ps->pos - start &&
				pg_strncasecmp(isv[i].s, ps->s + start, ps->pos - start) == 0)
			{
				f->isval = isv[i].v;
				if (toplevel && !ps_eof(ps))
					return ps_fail(ps, "end of input");
				return true;
			}
		ps->pos = start;
		return ps_fail(ps, "null, true, false or unknown");
	}
	if (toplevel)
	{
		f->value = pnstrdup(ps->s + ps->pos, ps->len - ps->pos);
		ps->pos = ps->len;
	}
	else if (!parse_tree_value(ps, &f->value))
		return false;
	if (f->op == PGRST_OP_LIKE || f->op == PGRST_OP_ILIKE)
		f->value = like_pattern(f->value);
	if (f->quant != PGRST_QUANT_NONE)
	{
		int			n = strlen(f->value);

		if (n < 2 || f->value[0] != '{' || f->value[n - 1] != '}')
			return ps_fail(ps, "an array value {a,b,...}");
	}
	return true;
}

bool
pgrst_parse_filter(const char *s, PgrstFilter *f, char **err)
{
	PS			ps = {s, strlen(s), 0, 0, NULL};

	if (!parse_filter_ps(&ps, f, true))
	{
		*err = ps.err;
		return false;
	}
	return true;
}

/* ----------------------------------------------------------------
 * Logic trees: (cond,cond,...) with cond = [not.]and(...) | [not.]or(...)
 *                                        | field.[not.]op.value
 * ---------------------------------------------------------------- */

static bool parse_logic_body(PS *ps, PgrstCond *cond);

static bool
parse_cond(PS *ps, PgrstCond *c)
{
	int			save = ps->pos;
	bool		negate = false;

	memset(c, 0, sizeof(*c));
	ps_skip_ws(ps);
	if (ps_lit(ps, "not."))
		negate = true;
	if (ps_lit(ps, "and("))
	{
		ps->pos--;
		c->kind = PGRST_COND_AND;
		c->negate = negate;
		return parse_logic_body(ps, c);
	}
	if (ps_lit(ps, "or("))
	{
		ps->pos--;
		c->kind = PGRST_COND_OR;
		c->negate = negate;
		return parse_logic_body(ps, c);
	}
	ps->pos = save;
	ps_skip_ws(ps);
	c->kind = PGRST_COND_FILTER;
	if (!parse_field_ps(ps, &c->filter.field, true))
		return false;
	if (ps_peek(ps, 0) != '.')
		return ps_fail(ps, "\".\"");
	ps->pos++;
	return parse_filter_ps(ps, &c->filter, false);
}

/* "(" cond ("," cond)* ")" */
static bool
parse_logic_body(PS *ps, PgrstCond *cond)
{
	int			cap = 4;

	if (ps_peek(ps, 0) != '(')
		return ps_fail(ps, "\"(\"");
	ps->pos++;
	if (++ps->depth > PGRST_MAX_DEPTH)
		return ps_fail(ps, "less nesting");
	cond->children = palloc(cap * sizeof(PgrstCond));
	cond->nchildren = 0;
	for (;;)
	{
		if (cond->nchildren >= PGRST_MAX_ITEMS)
			return ps_fail(ps, "fewer conditions");
		if (cond->nchildren >= cap)
		{
			cap *= 2;
			cond->children = repalloc(cond->children, cap * sizeof(PgrstCond));
		}
		if (!parse_cond(ps, &cond->children[cond->nchildren]))
			return false;
		cond->nchildren++;
		ps_skip_ws(ps);
		if (ps_peek(ps, 0) == ',')
		{
			ps->pos++;
			continue;
		}
		if (ps_peek(ps, 0) == ')')
		{
			ps->pos++;
			break;
		}
		return ps_fail(ps, "\",\" or \")\"");
	}
	ps->depth--;
	return true;
}

bool
pgrst_parse_logic(const char *s, bool is_and, bool negate, PgrstCond *cond, char **err)
{
	PS			ps = {s, strlen(s), 0, 0, NULL};

	memset(cond, 0, sizeof(*cond));
	cond->kind = is_and ? PGRST_COND_AND : PGRST_COND_OR;
	cond->negate = negate;
	if (!parse_logic_body(&ps, cond))
	{
		*err = ps.err;
		return false;
	}
	if (!ps_eof(&ps))
	{
		ps_fail(&ps, "end of input");
		*err = ps.err;
		return false;
	}
	return true;
}

/* ----------------------------------------------------------------
 * order=field[.asc|.desc][.nullsfirst|.nullslast],...
 * ---------------------------------------------------------------- */

bool
pgrst_parse_order(const char *s, PgrstOrder **orders, int *norders, char **err)
{
	PS			ps = {s, strlen(s), 0, 0, NULL};
	int			cap = 4;
	int			n = 0;
	PgrstOrder *arr = palloc(cap * sizeof(PgrstOrder));

	for (;;)
	{
		PgrstOrder *o;

		if (n >= PGRST_MAX_ITEMS)
		{
			ps_fail(&ps, "fewer order terms");
			goto fail;
		}
		if (n >= cap)
		{
			cap *= 2;
			arr = repalloc(arr, cap * sizeof(PgrstOrder));
		}
		o = &arr[n++];
		memset(o, 0, sizeof(*o));
		ps_skip_ws(&ps);
		if (!parse_field_ps(&ps, &o->field, true))
			goto fail;
		if (ps_peek(&ps, 0) == '(')
		{
			ps_fail(&ps, "\".\" or \",\" (ordering by an embedded resource is not supported)");
			goto fail;
		}
		if (ps_lit(&ps, ".asc"))
			o->desc = false;
		else if (ps_lit(&ps, ".desc"))
			o->desc = true;
		if (ps_lit(&ps, ".nullsfirst"))
			o->nulls = 1;
		else if (ps_lit(&ps, ".nullslast"))
			o->nulls = 2;
		if (ps_eof(&ps))
			break;
		if (ps_peek(&ps, 0) == ',')
		{
			ps.pos++;
			continue;
		}
		ps_fail(&ps, "\".asc\", \".desc\", \".nullsfirst\", \".nullslast\", \",\" or end of input");
		goto fail;
	}
	*orders = arr;
	*norders = n;
	return true;
fail:
	*err = ps.err;
	return false;
}

/* ----------------------------------------------------------------
 * Query parameter keys: [embed.]...[embed.]last
 * Dots split the key until a "->" starts a JSON path.
 * ---------------------------------------------------------------- */

bool
pgrst_parse_key(const char *s, PgrstKey *key, char **err)
{
	PS			ps = {s, strlen(s), 0, 0, NULL};
	int			cap = 4;

	key->npath = 0;
	key->path = palloc(cap * sizeof(char *));
	key->last = NULL;
	for (;;)
	{
		int			segstart = ps.pos;
		char	   *seg;

		if (!parse_ident(&ps, &seg, "field name"))
		{
			*err = ps.err;
			return false;
		}
		if (ps_peek(&ps, 0) == '.')
		{
			if (key->npath >= PGRST_MAX_DEPTH)
			{
				ps_fail(&ps, "less nesting");
				*err = ps.err;
				return false;
			}
			if (key->npath >= cap)
			{
				cap *= 2;
				key->path = repalloc(key->path, cap * sizeof(char *));
			}
			key->path[key->npath++] = seg;
			ps.pos++;
			continue;
		}
		/* the last segment, raw (it may carry a JSON path) */
		key->last = pstrdup(ps.s + segstart);
		return true;
	}
}

bool
pgrst_parse_columns(const char *s, char ***cols, int *ncols, char **err)
{
	PS			ps = {s, strlen(s), 0, 0, NULL};
	int			cap = 8;
	int			n = 0;
	char	  **arr = palloc(cap * sizeof(char *));

	for (;;)
	{
		if (n >= PGRST_MAX_ITEMS)
		{
			ps_fail(&ps, "fewer columns");
			*err = ps.err;
			return false;
		}
		if (n >= cap)
		{
			cap *= 2;
			arr = repalloc(arr, cap * sizeof(char *));
		}
		ps_skip_ws(&ps);
		if (!parse_ident(&ps, &arr[n], "column name"))
		{
			*err = ps.err;
			return false;
		}
		n++;
		ps_skip_ws(&ps);
		if (ps_eof(&ps))
			break;
		if (ps_peek(&ps, 0) == ',')
		{
			ps.pos++;
			continue;
		}
		ps_fail(&ps, "\",\" or end of input");
		*err = ps.err;
		return false;
	}
	*cols = arr;
	*ncols = n;
	return true;
}

/* non-negative decimal integer */
bool
pgrst_parse_int(const char *s, long *val)
{
	long		v = 0;

	if (!*s)
		return false;
	for (; *s; s++)
	{
		if (!isdigit((unsigned char) *s))
			return false;
		if (v > (LONG_MAX - 9) / 10)
			return false;
		v = v * 10 + (*s - '0');
	}
	*val = v;
	return true;
}

/* ----------------------------------------------------------------
 * Query string, Prefer, Range
 * ---------------------------------------------------------------- */

static int
hexval(int c)
{
	if (c >= '0' && c <= '9')
		return c - '0';
	if (c >= 'a' && c <= 'f')
		return c - 'a' + 10;
	if (c >= 'A' && c <= 'F')
		return c - 'A' + 10;
	return -1;
}

/* percent-decode; false on "%00" (would truncate the string) */
bool
pgrst_url_decode(const char *in, int len, bool plus_space, char **out)
{
	char	   *r = palloc(len + 1);
	int			o = 0;

	for (int i = 0; i < len; i++)
	{
		char		c = in[i];

		if (c == '%' && i + 2 < len &&
			hexval((unsigned char) in[i + 1]) >= 0 && hexval((unsigned char) in[i + 2]) >= 0)
		{
			int			v = hexval((unsigned char) in[i + 1]) * 16 + hexval((unsigned char) in[i + 2]);

			if (v == 0)
				return false;
			r[o++] = (char) v;
			i += 2;
		}
		else if (c == '+' && plus_space)
			r[o++] = ' ';
		else if (c == '\0')
			return false;
		else
			r[o++] = c;
	}
	r[o] = '\0';
	*out = r;
	return true;
}

bool
pgrst_parse_query_string(const char *qs, PgrstParam **params, int *nparams, char **err)
{
	int			cap = 8;
	int			n = 0;
	PgrstParam *arr = palloc(cap * sizeof(PgrstParam));
	const char *p = qs ? qs : "";

	while (*p)
	{
		const char *amp = strchr(p, '&');
		const char *end = amp ? amp : p + strlen(p);
		const char *eq = memchr(p, '=', end - p);
		PgrstParam *pr;

		if (end == p)
		{
			p = amp + 1;
			continue;
		}
		if (n >= PGRST_MAX_ITEMS)
		{
			*err = pstrdup("too many query parameters");
			return false;
		}
		if (n >= cap)
		{
			cap *= 2;
			arr = repalloc(arr, cap * sizeof(PgrstParam));
		}
		pr = &arr[n];
		pr->used = false;
		if (!pgrst_url_decode(p, (eq ? eq : end) - p, true, &pr->key) ||
			!pgrst_url_decode(eq ? eq + 1 : end, eq ? end - eq - 1 : 0, true, &pr->value))
		{
			*err = pstrdup("invalid percent-encoding (%00) in the query string");
			return false;
		}
		n++;
		if (!amp)
			break;
		p = amp + 1;
	}
	*params = arr;
	*nparams = n;
	return true;
}

static bool
tok_eq(const char *s, int len, const char *lit)
{
	return (int) strlen(lit) == len && pg_strncasecmp(s, lit, len) == 0;
}

void
pgrst_parse_prefer(const char *s, PgrstPrefer *p)
{
	memset(p, 0, sizeof(*p));
	p->max_affected = -1;
	if (s == NULL)
		return;
	while (*s)
	{
		const char *start;
		int			len;

		while (*s == ' ' || *s == '\t' || *s == ',' || *s == ';')
			s++;
		start = s;
		while (*s && *s != ',' && *s != ';')
			s++;
		len = s - start;
		while (len > 0 && (start[len - 1] == ' ' || start[len - 1] == '\t'))
			len--;
		if (len == 0)
			continue;
		if (tok_eq(start, len, "return=minimal"))
			p->ret = 1;
		else if (tok_eq(start, len, "return=headers-only"))
			p->ret = 2;
		else if (tok_eq(start, len, "return=representation"))
			p->ret = 3;
		else if (tok_eq(start, len, "count=exact"))
			p->count = 1;
		else if (tok_eq(start, len, "count=planned"))
			p->count = 2;
		else if (tok_eq(start, len, "count=estimated"))
			p->count = 3;
		else if (tok_eq(start, len, "resolution=merge-duplicates"))
			p->resolution = 1;
		else if (tok_eq(start, len, "resolution=ignore-duplicates"))
			p->resolution = 2;
		else if (tok_eq(start, len, "missing=default"))
			p->missing_default = true;
		else if (tok_eq(start, len, "missing=null"))
			p->missing_default = false;
		else if (tok_eq(start, len, "params=single-object"))
			p->params_single = true;
		else if (tok_eq(start, len, "tx=commit"))
			p->tx = 1;
		else if (tok_eq(start, len, "tx=rollback"))
			p->tx = 2;
		else if (tok_eq(start, len, "handling=strict"))
			p->strict = true;
		else if (tok_eq(start, len, "handling=lenient"))
			p->strict = false;
		else if (len > 13 && pg_strncasecmp(start, "max-affected=", 13) == 0)
		{
			char	   *v = pnstrdup(start + 13, len - 13);
			long		n;

			if (pgrst_parse_int(v, &n))
				p->max_affected = n;
			else if (!p->invalid)
				p->invalid = pnstrdup(start, len);
		}
		else if (len > 9 && pg_strncasecmp(start, "timezone=", 9) == 0)
			p->timezone = pnstrdup(start + 9, len - 9);
		else if (!p->invalid)
			p->invalid = pnstrdup(start, len);
	}
}

/* Range: "from-to" or "from-"; limit -1 when open-ended */
bool
pgrst_parse_range(const char *s, long *offset, long *limit)
{
	const char *dash;
	char	   *from;
	long		a,
				b;

	while (*s == ' ')
		s++;
	if (pg_strncasecmp(s, "items=", 6) == 0)
		s += 6;
	dash = strchr(s, '-');
	if (!dash)
		return false;
	from = pnstrdup(s, dash - s);
	if (!pgrst_parse_int(from, &a))
		return false;
	if (dash[1] == '\0')
	{
		*offset = a;
		*limit = -1;
		return true;
	}
	if (!pgrst_parse_int(dash + 1, &b) || b < a)
		return false;
	*offset = a;
	*limit = b - a + 1;
	return true;
}
