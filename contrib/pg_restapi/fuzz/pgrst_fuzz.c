/*-------------------------------------------------------------------------
 *
 * pgrst_fuzz.c
 *	  Standalone unit tests and fuzz harness for the /rest/v1 URL parsers
 *	  (restapi_pgrst_parse.c): select=, filters, logic trees, order=, keys,
 *	  columns=, query strings, Prefer and Range.
 *
 *	  palloc and StringInfo are emulated with one malloc() per allocation
 *	  (an arena freed after every input), so valgrind sees each block.  The
 *	  parse trees are walked after every successful parse to check their
 *	  invariants (and touch every byte).  See run_pgrst_fuzz.sh.
 *
 *	  pgrst_fuzz unit
 *	  pgrst_fuzz fuzz <iterations> [rngseed]
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * contrib/pg_restapi/fuzz/pgrst_fuzz.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <stdarg.h>

#include "lib/stringinfo.h"

#include "restapi_pgrst.h"

/* ---------------------------------------------------------------- *
 * arena allocator standing in for palloc
 * ---------------------------------------------------------------- */

typedef struct Blk
{
	struct Blk *next;
	size_t		size;
	char		data[FLEXIBLE_ARRAY_MEMBER];
} Blk;

static Blk *arena;
static long nalloc;

static void *
arena_alloc(size_t size, bool zero)
{
	Blk		   *b = malloc(offsetof(Blk, data) + size);

	if (!b)
		abort();
	b->next = arena;
	b->size = size;
	arena = b;
	nalloc++;
	if (zero)
		memset(b->data, 0, size);
	return b->data;
}

static void
arena_reset(void)
{
	while (arena)
	{
		Blk		   *n = arena->next;

		free(arena);
		arena = n;
	}
}

void *
palloc(Size size)
{
	return arena_alloc(size, false);
}

void *
palloc0(Size size)
{
	return arena_alloc(size, true);
}

void
pfree(void *pointer)
{
	/* freed with the arena */
}

void *
repalloc(void *pointer, Size size)
{
	Blk		   *old = (Blk *) ((char *) pointer - offsetof(Blk, data));
	void	   *n = arena_alloc(size, false);

	memcpy(n, pointer, Min(old->size, size));
	return n;
}

char *
pstrdup(const char *in)
{
	size_t		n = strlen(in);
	char	   *r = palloc(n + 1);

	memcpy(r, in, n + 1);
	return r;
}

char *
pnstrdup(const char *in, Size len)
{
	size_t		n = strnlen(in, len);
	char	   *r = palloc(n + 1);

	memcpy(r, in, n);
	r[n] = '\0';
	return r;
}

char *
psprintf(const char *fmt,...)
{
	va_list		ap;
	int			n;
	char	   *r;

	va_start(ap, fmt);
	n = vsnprintf(NULL, 0, fmt, ap);
	va_end(ap);
	r = palloc(n + 1);
	va_start(ap, fmt);
	vsnprintf(r, n + 1, fmt, ap);
	va_end(ap);
	return r;
}

void
initStringInfo(StringInfo str)
{
	str->maxlen = 64;
	str->data = palloc(str->maxlen);
	str->len = 0;
	str->cursor = 0;
	str->data[0] = '\0';
}

void
resetStringInfo(StringInfo str)
{
	str->len = 0;
	str->data[0] = '\0';
}

void
enlargeStringInfo(StringInfo str, int needed)
{
	int			newlen = str->maxlen;

	needed += str->len + 1;
	if (needed <= str->maxlen)
		return;
	while (needed > newlen)
		newlen *= 2;
	str->data = repalloc(str->data, newlen);
	str->maxlen = newlen;
}

void
appendBinaryStringInfo(StringInfo str, const void *data, int datalen)
{
	enlargeStringInfo(str, datalen);
	memcpy(str->data + str->len, data, datalen);
	str->len += datalen;
	str->data[str->len] = '\0';
}

void
appendStringInfoString(StringInfo str, const char *s)
{
	appendBinaryStringInfo(str, s, strlen(s));
}

void
appendStringInfoChar(StringInfo str, char ch)
{
	appendBinaryStringInfo(str, &ch, 1);
}

void
appendStringInfo(StringInfo str, const char *fmt,...)
{
	va_list		ap;
	int			n;

	va_start(ap, fmt);
	n = vsnprintf(NULL, 0, fmt, ap);
	va_end(ap);
	enlargeStringInfo(str, n);
	va_start(ap, fmt);
	vsnprintf(str->data + str->len, n + 1, fmt, ap);
	va_end(ap);
	str->len += n;
}

/* Assert() support (the headers are configured with assertions) */
void
ExceptionalCondition(const char *conditionName, const char *fileName, int lineNumber)
{
	fprintf(stderr, "assertion failed: %s (%s:%d)\n", conditionName, fileName, lineNumber);
	abort();
}

/* ---------------------------------------------------------------- *
 * canonical dumps of parse trees (also checks their invariants)
 * ---------------------------------------------------------------- */

#define CHECK(cond) do { if (!(cond)) { fprintf(stderr, "invariant failed: %s\n", #cond); abort(); } } while (0)

static void
dump_str(StringInfo b, const char *s)
{
	CHECK(s != NULL);
	appendStringInfoChar(b, '\'');
	appendStringInfoString(b, s);
	appendStringInfoChar(b, '\'');
}

static void
dump_field(StringInfo b, PgrstField *f)
{
	CHECK(f->name && f->name[0]);
	dump_str(b, f->name);
	CHECK(f->njson >= 0 && f->njson <= 64);
	for (int i = 0; i < f->njson; i++)
	{
		appendStringInfoString(b, f->json[i].as_text ? "->>" : "->");
		if (f->json[i].is_index)
			appendStringInfoChar(b, '#');
		dump_str(b, f->json[i].key);
		if (f->json[i].is_index)
		{
			const char *k = f->json[i].key;

			if (*k == '-')
				k++;
			CHECK(*k);
			for (; *k; k++)
				CHECK(*k >= '0' && *k <= '9');
		}
	}
}

static void
dump_items(StringInfo b, PgrstItem *items, int n, int depth)
{
	CHECK(depth <= 40);
	for (int i = 0; i < n; i++)
	{
		PgrstItem  *it = &items[i];

		if (i)
			appendStringInfoChar(b, ',');
		if (it->alias)
		{
			dump_str(b, it->alias);
			appendStringInfoChar(b, ':');
		}
		switch (it->kind)
		{
			case PGRST_ITEM_STAR:
				appendStringInfoChar(b, '*');
				break;
			case PGRST_ITEM_COUNT:
				appendStringInfoString(b, "count()");
				if (it->agg_cast)
				{
					CHECK(pgrst_valid_cast(it->agg_cast));
					appendStringInfo(b, "::%s", it->agg_cast);
				}
				break;
			case PGRST_ITEM_COLUMN:
				dump_field(b, &it->field);
				if (it->cast)
				{
					CHECK(pgrst_valid_cast(it->cast));
					appendStringInfo(b, "::%s", it->cast);
				}
				if (it->agg)
					appendStringInfo(b, ".%s()", it->agg);
				if (it->agg_cast)
				{
					CHECK(pgrst_valid_cast(it->agg_cast));
					appendStringInfo(b, "::%s", it->agg_cast);
				}
				break;
			case PGRST_ITEM_EMBED:
			case PGRST_ITEM_SPREAD:
				if (it->kind == PGRST_ITEM_SPREAD)
					appendStringInfoString(b, "...");
				dump_str(b, it->rel);
				if (it->hint)
				{
					appendStringInfoChar(b, '!');
					dump_str(b, it->hint);
				}
				if (it->join == PGRST_JOIN_INNER)
					appendStringInfoString(b, "!inner");
				else if (it->join == PGRST_JOIN_LEFT)
					appendStringInfoString(b, "!left");
				appendStringInfoChar(b, '(');
				CHECK(it->nitems >= 0);
				dump_items(b, it->items, it->nitems, depth + 1);
				appendStringInfoChar(b, ')');
				break;
		}
	}
}

static void
dump_filter(StringInfo b, PgrstFilter *f, bool with_field)
{
	if (with_field)
	{
		dump_field(b, &f->field);
		appendStringInfoChar(b, '.');
	}
	if (f->negate)
		appendStringInfoString(b, "not.");
	appendStringInfoString(b, pgrst_op_name(f->op));
	if (f->quant == PGRST_QUANT_ANY)
		appendStringInfoString(b, "(any)");
	else if (f->quant == PGRST_QUANT_ALL)
		appendStringInfoString(b, "(all)");
	if (f->config)
		appendStringInfo(b, "(%s)", f->config);
	appendStringInfoChar(b, '.');
	if (f->op == PGRST_OP_IS)
	{
		static const char *const isv[] = {"null", "notnull", "true", "false", "unknown"};

		CHECK(f->isval >= 0 && f->isval <= PGRST_IS_UNKNOWN);
		appendStringInfoString(b, isv[f->isval]);
	}
	else
	{
		dump_str(b, f->value);
		if (f->op == PGRST_OP_IN || f->quant != PGRST_QUANT_NONE)
		{
			size_t		n = strlen(f->value);

			CHECK(n >= 2 && f->value[0] == '{' && f->value[n - 1] == '}');
		}
	}
}

static void
dump_cond(StringInfo b, PgrstCond *c, int depth)
{
	CHECK(depth <= 40);
	if (c->kind == PGRST_COND_FILTER)
	{
		dump_filter(b, &c->filter, true);
		return;
	}
	CHECK(c->kind == PGRST_COND_AND || c->kind == PGRST_COND_OR);
	CHECK(c->nchildren >= 1);
	if (c->negate)
		appendStringInfoString(b, "not.");
	appendStringInfoString(b, c->kind == PGRST_COND_AND ? "and(" : "or(");
	for (int i = 0; i < c->nchildren; i++)
	{
		if (i)
			appendStringInfoChar(b, ',');
		dump_cond(b, &c->children[i], depth + 1);
	}
	appendStringInfoChar(b, ')');
}

/* parse s with the named parser; the canonical dump or "ERR" */
static char *
run(const char *kind, const char *s)
{
	StringInfoData b;
	char	   *err = NULL;

	initStringInfo(&b);
	if (strcmp(kind, "select") == 0)
	{
		PgrstItem  *items;
		int			n;

		if (!pgrst_parse_select(s, &items, &n, &err))
			goto error;
		dump_items(&b, items, n, 0);
	}
	else if (strcmp(kind, "filter") == 0)
	{
		PgrstFilter f;

		memset(&f, 0, sizeof(f));
		if (!pgrst_parse_filter(s, &f, &err))
			goto error;
		dump_filter(&b, &f, false);
	}
	else if (strcmp(kind, "or") == 0 || strcmp(kind, "and") == 0)
	{
		PgrstCond	c;

		if (!pgrst_parse_logic(s, kind[0] == 'a', false, &c, &err))
			goto error;
		dump_cond(&b, &c, 0);
	}
	else if (strcmp(kind, "order") == 0)
	{
		PgrstOrder *o;
		int			n;

		if (!pgrst_parse_order(s, &o, &n, &err))
			goto error;
		for (int i = 0; i < n; i++)
		{
			if (i)
				appendStringInfoChar(&b, ',');
			dump_field(&b, &o[i].field);
			appendStringInfoString(&b, o[i].desc ? ".desc" : ".asc");
			CHECK(o[i].nulls >= 0 && o[i].nulls <= 2);
			if (o[i].nulls)
				appendStringInfoString(&b, o[i].nulls == 1 ? ".nullsfirst" : ".nullslast");
		}
	}
	else if (strcmp(kind, "key") == 0)
	{
		PgrstKey	k;
		PgrstField	f;

		if (!pgrst_parse_key(s, &k, &err))
			goto error;
		for (int i = 0; i < k.npath; i++)
		{
			dump_str(&b, k.path[i]);
			appendStringInfoChar(&b, '.');
		}
		if (!pgrst_parse_field(k.last, &f, &err))
			goto error;
		dump_field(&b, &f);
	}
	else if (strcmp(kind, "columns") == 0)
	{
		char	  **cols;
		int			n;

		if (!pgrst_parse_columns(s, &cols, &n, &err))
			goto error;
		for (int i = 0; i < n; i++)
		{
			if (i)
				appendStringInfoChar(&b, ',');
			dump_str(&b, cols[i]);
		}
	}
	else if (strcmp(kind, "query") == 0)
	{
		PgrstParam *p;
		int			n;

		if (!pgrst_parse_query_string(s, &p, &n, &err))
			goto error;
		for (int i = 0; i < n; i++)
		{
			if (i)
				appendStringInfoChar(&b, '&');
			dump_str(&b, p[i].key);
			appendStringInfoChar(&b, '=');
			dump_str(&b, p[i].value);
		}
	}
	else if (strcmp(kind, "prefer") == 0)
	{
		PgrstPrefer p;

		pgrst_parse_prefer(s, &p);
		appendStringInfo(&b, "ret=%d count=%d res=%d missing=%d single=%d tx=%d strict=%d max=%ld invalid=%s",
						 p.ret, p.count, p.resolution, p.missing_default, p.params_single, p.tx,
						 p.strict, p.max_affected, p.invalid ? p.invalid : "-");
	}
	else if (strcmp(kind, "range") == 0)
	{
		long		off,
					lim;

		if (!pgrst_parse_range(s, &off, &lim))
			return "ERR";
		CHECK(off >= 0 && lim >= -1);
		appendStringInfo(&b, "%ld+%ld", off, lim);
	}
	else
		abort();
	return b.data;
error:
	CHECK(err != NULL && err[0]);
	return "ERR";
}

/* ---------------------------------------------------------------- *
 * unit tests
 * ---------------------------------------------------------------- */

static const struct
{
	const char *kind;
	const char *in;
	const char *out;
}			cases[] =
{
	{"select", "*", "*"},
	{"select", "", "*"},
	{"select", "id, name", "'id','name'"},
	{"select", "a:b,c::text,d->e->>f,g->0,\"x y\":\"a\"\"b\"", "'a':'b','c'::text,'d'->'e'->>'f','g'->#'0','x y':'a\"b'"},
	{"select", "data->\"a,b\"->>-1::int", "'data'->'a,b'->>#'-1'::int"},
	{"select", "rel(*)", "'rel'(*)"},
	{"select", "x:rel!fk!inner(a,sub!left(b))", "'x':'rel'!'fk'!inner('a','sub'!left('b'))"},
	{"select", "rel()", "'rel'()"},
	{"select", "...rel(a,b)", "...'rel'('a','b')"},
	{"select", "count(),n:count()::int,amount.sum(),x:amount::numeric.avg()::text", "count(),'n':count()::int,'amount'.sum(),'x':'amount'::numeric.avg()::text"},
	{"select", "count", "'count'"},
	{"select", "\"count\"()", "'count'()"},
	{"select", "a,", "ERR"},
	{"select", "a(", "ERR"},
	{"select", "a(b", "ERR"},
	{"select", "a::text;drop", "ERR"},
	{"select", "a;b", "ERR"},
	{"select", "a.bogus()", "ERR"},
	{"select", "a!b!c(*)", "ERR"},
	{"select", "...a:b(*)", "ERR"},
	{"select", "\"unterminated", "ERR"},
	{"select", "a::double precision", "'a'::double precision"},
	{"select", "a::timestamp with time zone[]", "'a'::timestamp with time zone[]"},
	{"select", "a::int as x from pg_authid", "ERR"},
	{"select", "a::text where true", "ERR"},
	{"select", "a::int[]", "'a'::int[]"},
	{"filter", "eq.5", "eq.'5'"},
	{"filter", "eq.", "eq.''"},
	{"filter", "eq.a.b,c(d)", "eq.'a.b,c(d)'"},
	{"filter", "not.gte.3", "not.gte.'3'"},
	{"filter", "like.*a*", "like.'%a%'"},
	{"filter", "in.(1,2,3)", "in.'{\"1\",\"2\",\"3\"}'"},
	{"filter", "in.(\"a,b\",\"c\\\"d\",e\\f)", "in.'{\"a,b\",\"c\\\"d\",\"e\\\\f\"}'"},
	{"filter", "in.()", "in.'{}'"},
	{"filter", "in.(1,2", "ERR"},
	{"filter", "in.(1)x", "ERR"},
	{"filter", "is.NULL", "is.null"},
	{"filter", "is.true", "is.true"},
	{"filter", "not.is.unknown", "not.is.unknown"},
	{"filter", "is.maybe", "ERR"},
	{"filter", "fts(english).a & b", "fts(english).'a & b'"},
	{"filter", "wfts.\"x\" -y", "wfts.'\"x\" -y'"},
	{"filter", "eq(any).{1,2}", "eq(any).'{1,2}'"},
	{"filter", "like(all).{a*,*b}", "like(all).'{a%,%b}'"},
	{"filter", "eq(any).1", "ERR"},
	{"filter", "in(any).(1)", "ERR"},
	{"filter", "cs.{a,b}", "cs.'{a,b}'"},
	{"filter", "adj.[1,2)", "adj.'[1,2)'"},
	{"filter", "bogus.1", "ERR"},
	{"filter", "eq", "ERR"},
	{"filter", "eq(", "ERR"},
	{"or", "(a.eq.1,b.gt.2)", "or('a'.eq.'1','b'.gt.'2')"},
	{"or", "(a.eq.1,and(b.lt.2,not.or(c.is.null,d.not.in.(1,\"2,3\"))))", "or('a'.eq.'1',and('b'.lt.'2',not.or('c'.is.null,'d'.not.in.'{\"1\",\"2,3\"}')))"},
	{"or", "(name.eq.\"a,b\",name.eq.\"c\\\"d\")", "or('name'.eq.'a,b','name'.eq.'c\"d')"},
	{"or", "(tags.cs.{a,b},r.ov.[1,2])", "or('tags'.cs.'{a,b}','r'.ov.'[1,2]')"},
	{"or", "(data->a->>b.eq.1)", "or('data'->'a'->>'b'.eq.'1')"},
	{"or", "(a.eq.1", "ERR"},
	{"or", "(a.eq.1))", "ERR"},
	{"or", "()", "ERR"},
	{"or", "(a)", "ERR"},
	{"and", "(a.fts(simple).x y)", "and('a'.fts(simple).'x y')"},
	{"order", "a", "'a'.asc"},
	{"order", "a.desc,b.asc.nullsfirst,c.nullslast,d->>e.desc", "'a'.desc,'b'.asc.nullsfirst,'c'.asc.nullslast,'d'->>'e'.desc"},
	{"order", "\"a.b\".desc", "'a.b'.desc"},
	{"order", "a.sideways", "ERR"},
	{"order", "a,", "ERR"},
	{"order", "rel(col).desc", "ERR"},
	{"key", "name", "'name'"},
	{"key", "rel.sub.col", "'rel'.'sub'.'col'"},
	{"key", "data->a.b->>c", "'data'->'a.b'->>'c'"},
	{"key", "\"a.b\".c", "'a.b'.'c'"},
	{"key", "a;b", "ERR"},
	{"key", "", "ERR"},
	{"columns", "\"a\",\"b c\",d", "'a','b c','d'"},
	{"columns", "a,,b", "ERR"},
	{"query", "select=a,b&id=eq.1&x=%20%2B+&&flag", "'select'='a,b'&'id'='eq.1'&'x'=' + '&'flag'=''"},
	{"query", "a=%00", "ERR"},
	{"query", "a=%zz%4", "'a'='%zz%4'"},
	{"prefer", "return=representation, count=exact,resolution=merge-duplicates;missing=default",
	"ret=3 count=1 res=1 missing=1 single=0 tx=0 strict=0 max=-1 invalid=-"},
	{"prefer", "handling=strict, max-affected=5, tx=rollback, params=single-object, foo=bar",
	"ret=0 count=0 res=0 missing=0 single=1 tx=2 strict=1 max=5 invalid=foo=bar"},
	{"range", "0-9", "0+10"},
	{"range", "items=5-", "5+-1"},
	{"range", "9-0", "ERR"},
	{"range", "-5", "ERR"},
};

static int
unit(void)
{
	int			bad = 0;

	for (int i = 0; i < lengthof(cases); i++)
	{
		char	   *got = run(cases[i].kind, cases[i].in);

		if (strcmp(got, cases[i].out) != 0)
		{
			printf("FAIL %s [%s]\n  expected: %s\n  got:      %s\n",
				   cases[i].kind, cases[i].in, cases[i].out, got);
			bad++;
		}
		arena_reset();
	}
	printf("unit: %d/%d passed\n", (int) lengthof(cases) - bad, (int) lengthof(cases));
	return bad ? 1 : 0;
}

/* ---------------------------------------------------------------- *
 * fuzzing: mutate the unit inputs
 * ---------------------------------------------------------------- */

static uint64 rng_state;

static uint32
rnd(void)
{
	rng_state ^= rng_state << 13;
	rng_state ^= rng_state >> 7;
	rng_state ^= rng_state << 17;
	return (uint32) rng_state;
}

static const char *const tokens[] = {
	"(", ")", ",", ".", ":", "::", "->", "->>", "!", "\"", "\\", "*", "...", "not.", "and(",
	"or(", "in.(", "is.", "eq.", "fts(", "any", "all", "{", "}", "[", "]", "%", "%00", "%2", "+",
	"&", "=", "inner", "-", "0", "-1", "count()", ".sum()", "nullsfirst", ".desc", " ", "\xff",
	"\x01", "''", "\"\"",
};

static void
mutate(StringInfo b, const char *seed)
{
	int			nm = 1 + rnd() % 8;

	resetStringInfo(b);
	appendStringInfoString(b, seed);
	for (int m = 0; m < nm; m++)
	{
		int			pos = b->len ? rnd() % (b->len + 1) : 0;
		StringInfoData t;

		initStringInfo(&t);
		switch (rnd() % 5)
		{
			case 0:				/* insert a token */
				appendBinaryStringInfo(&t, b->data, pos);
				appendStringInfoString(&t, tokens[rnd() % lengthof(tokens)]);
				appendBinaryStringInfo(&t, b->data + pos, b->len - pos);
				break;
			case 1:				/* delete a span */
				{
					int			n = rnd() % 6;

					appendBinaryStringInfo(&t, b->data, pos);
					if (pos + n < b->len)
						appendBinaryStringInfo(&t, b->data + pos + n, b->len - pos - n);
					break;
				}
			case 2:				/* random byte (never NUL) */
				appendBinaryStringInfo(&t, b->data, b->len);
				if (pos < t.len)
					t.data[pos] = (char) (1 + rnd() % 255);
				break;
			case 3:				/* duplicate a span (nesting, long inputs) */
				{
					int			n = rnd() % 40;

					if (pos + n > b->len)
						n = b->len - pos;
					appendBinaryStringInfo(&t, b->data, pos + n);
					for (int k = rnd() % 4; k >= 0; k--)
						appendBinaryStringInfo(&t, b->data + pos, n);
					appendBinaryStringInfo(&t, b->data + pos + n, b->len - pos - n);
					break;
				}
			default:			/* splice another seed */
				{
					const char *o = cases[rnd() % lengthof(cases)].in;

					appendBinaryStringInfo(&t, b->data, pos);
					appendStringInfoString(&t, o);
					break;
				}
		}
		if (t.len > 4000)
			t.len = 4000, t.data[4000] = '\0';
		resetStringInfo(b);
		appendBinaryStringInfo(b, t.data, t.len);
	}
}

static int
fuzz(long iterations, uint64 seed)
{
	static const char *const kinds[] = {"select", "filter", "or", "and", "order", "key",
	"columns", "query", "prefer", "range"};
	long		ok = 0;

	rng_state = seed ? seed * 0x9E3779B97F4A7C15ULL : 88172645463325252ULL;
	for (long i = 0; i < iterations; i++)
	{
		StringInfoData b;
		int			ci = rnd() % lengthof(cases);
		const char *kind = (rnd() % 4) ? cases[ci].kind : kinds[rnd() % lengthof(kinds)];

		initStringInfo(&b);
		mutate(&b, cases[ci].in);
		if (strcmp(run(kind, b.data), "ERR") != 0)
			ok++;
		/* deep nesting edge cases */
		if (i % 1000 == 0)
		{
			resetStringInfo(&b);
			for (int k = 0; k < 200; k++)
				appendStringInfoString(&b, kind[0] == 's' ? "a(" : "and(");
			run(kind, b.data);
		}
		arena_reset();
	}
	printf("fuzz: %ld inputs, %ld parsed, %ld allocations, no crashes\n", iterations, ok, nalloc);
	return 0;
}

int
main(int argc, char **argv)
{
	if (argc >= 2 && strcmp(argv[1], "unit") == 0)
		return unit();
	if (argc >= 3 && strcmp(argv[1], "fuzz") == 0)
		return fuzz(atol(argv[2]), argc >= 4 ? strtoull(argv[3], NULL, 10) : 0);
	fprintf(stderr, "usage: pgrst_fuzz unit | fuzz <iterations> [rngseed]\n");
	return 2;
}
