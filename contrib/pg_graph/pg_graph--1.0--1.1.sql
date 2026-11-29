/* contrib/pg_graph/pg_graph--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_graph UPDATE TO '1.1'" to load this file. \quit

-- ================================================================
-- OpenCypher (read-only subset)
--
-- graph_cypher() translates a Cypher query into SQL over the graph's
-- vertex and edge tables.  Every Cypher value is represented as jsonb in
-- the generated SQL (Cypher null = SQL NULL); the helpers below implement
-- Cypher operator semantics on jsonb.  They are internal: the generated
-- SQL references them schema-qualified.
-- ================================================================

-- Three-way comparison with Cypher comparability rules: numbers with
-- numbers, strings with strings, booleans with booleans (false < true) and
-- lists with lists; anything else (maps, nodes, relationships, mixed
-- types, null) is incomparable and yields null.  Lists compare
-- lexicographically element by element, a missing element sorting first
-- ([1] < [1, 0], [2] > [1, 5]); a pair of elements that is incomparable
-- (including null) before the first difference makes the lists
-- incomparable ([1, 2] < [1, null] is null).
CREATE FUNCTION @extschema@._graph_cypher_cmp(a jsonb, b jsonb)
RETURNS integer LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    ta text := pg_catalog.jsonb_typeof(a);
    tb text := pg_catalog.jsonb_typeof(b);
    na integer;
    nb integer;
    c  integer;
BEGIN
    IF ta IS NULL OR tb IS NULL OR ta <> tb THEN
        RETURN NULL;
    ELSIF ta IN ('number', 'string', 'boolean') THEN
        RETURN CASE WHEN a < b THEN -1 WHEN a > b THEN 1 ELSE 0 END;
    ELSIF ta <> 'array' THEN
        RETURN NULL;
    END IF;
    na := pg_catalog.jsonb_array_length(a);
    nb := pg_catalog.jsonb_array_length(b);
    FOR i IN 0 .. LEAST(na, nb) - 1 LOOP
        c := @extschema@._graph_cypher_cmp(a -> i, b -> i);
        IF c IS NULL OR c <> 0 THEN
            RETURN c;
        END IF;
    END LOOP;
    RETURN pg_catalog.sign(na - nb)::integer;
END;
$$;

-- Ordering comparisons (null when incomparable, see _graph_cypher_cmp).
CREATE FUNCTION @extschema@._graph_cypher_lt(a jsonb, b jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(a) = pg_catalog.jsonb_typeof(b)
                       AND pg_catalog.jsonb_typeof(a) IN ('number', 'string', 'boolean')
                  THEN a < b
                  WHEN pg_catalog.jsonb_typeof(a) = 'array' AND pg_catalog.jsonb_typeof(b) = 'array'
                  THEN @extschema@._graph_cypher_cmp(a, b) < 0 END $$;

CREATE FUNCTION @extschema@._graph_cypher_le(a jsonb, b jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(a) = pg_catalog.jsonb_typeof(b)
                       AND pg_catalog.jsonb_typeof(a) IN ('number', 'string', 'boolean')
                  THEN a <= b
                  WHEN pg_catalog.jsonb_typeof(a) = 'array' AND pg_catalog.jsonb_typeof(b) = 'array'
                  THEN @extschema@._graph_cypher_cmp(a, b) <= 0 END $$;

-- Sort key for ORDER BY, min() and max(): a jsonb value whose native jsonb
-- ordering is Cypher's global sort order.  Every key is a two-element
-- array [type rank, payload] (map 0, node 1, relationship 2, list 3,
-- string 5, boolean 6, number 7, null element 9), so the rank decides
-- between types and the payload within one type.  A list's payload is a
-- cons chain [key(e1), [key(e2), ... []]] so that lists compare
-- element by element with a shorter prefix first (plain jsonb arrays
-- compare by length first).  Cypher null stays SQL NULL (sorted last).
CREATE FUNCTION @extschema@._graph_cypher_sortkey_list(x jsonb)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    k jsonb := '[]';
BEGIN
    FOR i IN REVERSE pg_catalog.jsonb_array_length(x) - 1 .. 0 LOOP
        k := pg_catalog.jsonb_build_array(
                 COALESCE(@extschema@._graph_cypher_sortkey(x -> i), '[9, null]'::jsonb), k);
    END LOOP;
    RETURN k;
END;
$$;

CREATE FUNCTION @extschema@._graph_cypher_sortkey(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE pg_catalog.jsonb_typeof(x)
                  WHEN 'number' THEN pg_catalog.jsonb_build_array(7, x)
                  WHEN 'string' THEN pg_catalog.jsonb_build_array(5, x)
                  WHEN 'boolean' THEN pg_catalog.jsonb_build_array(6, x)
                  WHEN 'array' THEN pg_catalog.jsonb_build_array(3, @extschema@._graph_cypher_sortkey_list(x))
                  WHEN 'object' THEN pg_catalog.jsonb_build_array(
                      CASE WHEN x ? 'id' AND x ? 'properties' AND x ? 'label' THEN 1
                           WHEN x ? 'id' AND x ? 'properties' AND x ? 'type' THEN 2
                           ELSE 0 END, x)
                  WHEN 'null' THEN '[9, null]'::jsonb END $$;

-- Arithmetic.  Integers stay integers (integer division truncates);
-- + also concatenates strings and lists.
CREATE FUNCTION @extschema@._graph_cypher_add(a jsonb, b jsonb)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    ta text := pg_catalog.jsonb_typeof(a);
    tb text := pg_catalog.jsonb_typeof(b);
BEGIN
    IF a IS NULL OR b IS NULL THEN
        RETURN NULL;
    ELSIF ta = 'number' AND tb = 'number' THEN
        RETURN pg_catalog.to_jsonb(a::numeric + b::numeric);
    ELSIF ta = 'array' OR tb = 'array' THEN
        RETURN (CASE WHEN ta = 'array' THEN a ELSE pg_catalog.jsonb_build_array(a) END)
            || (CASE WHEN tb = 'array' THEN b ELSE pg_catalog.jsonb_build_array(b) END);
    ELSIF (ta = 'string' AND tb IN ('string', 'number', 'boolean'))
       OR (tb = 'string' AND ta IN ('number', 'boolean')) THEN
        RETURN pg_catalog.to_jsonb((a #>> '{}') || (b #>> '{}'));
    END IF;
    RAISE EXCEPTION 'Cypher type error: cannot add % and %', ta, tb;
END;
$$;

CREATE FUNCTION @extschema@._graph_cypher_num(a jsonb, op text)
RETURNS numeric LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
BEGIN
    IF pg_catalog.jsonb_typeof(a) <> 'number' THEN
        RAISE EXCEPTION 'Cypher type error: operator % expects numbers, got %', op, pg_catalog.jsonb_typeof(a);
    END IF;
    RETURN a::numeric;
END;
$$;

CREATE FUNCTION @extschema@._graph_cypher_sub(a jsonb, b jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT pg_catalog.to_jsonb(@extschema@._graph_cypher_num(a, '-') - @extschema@._graph_cypher_num(b, '-')) $$;

CREATE FUNCTION @extschema@._graph_cypher_mul(a jsonb, b jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT pg_catalog.to_jsonb(@extschema@._graph_cypher_num(a, '*') * @extschema@._graph_cypher_num(b, '*')) $$;

CREATE FUNCTION @extschema@._graph_cypher_div(a jsonb, b jsonb)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    x numeric := @extschema@._graph_cypher_num(a, '/');
    y numeric := @extschema@._graph_cypher_num(b, '/');
BEGIN
    IF x IS NULL OR y IS NULL THEN
        RETURN NULL;
    ELSIF pg_catalog.scale(x) = 0 AND pg_catalog.scale(y) = 0 THEN
        RETURN pg_catalog.to_jsonb(pg_catalog.trunc(x / y));
    END IF;
    RETURN pg_catalog.to_jsonb(x::float8 / y::float8);
END;
$$;

CREATE FUNCTION @extschema@._graph_cypher_mod(a jsonb, b jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT pg_catalog.to_jsonb(pg_catalog.mod(@extschema@._graph_cypher_num(a, '%'), @extschema@._graph_cypher_num(b, '%'))) $$;

CREATE FUNCTION @extschema@._graph_cypher_pow(a jsonb, b jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT pg_catalog.to_jsonb(pg_catalog.power(@extschema@._graph_cypher_num(a, '^')::float8, @extschema@._graph_cypher_num(b, '^')::float8)) $$;

CREATE FUNCTION @extschema@._graph_cypher_neg(a jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT pg_catalog.to_jsonb(- @extschema@._graph_cypher_num(a, '-')) $$;

-- x IN list (Cypher three-valued semantics)
CREATE FUNCTION @extschema@._graph_cypher_in(x jsonb, list jsonb)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
BEGIN
    IF list IS NULL THEN
        RETURN NULL;
    END IF;
    IF pg_catalog.jsonb_typeof(list) <> 'array' THEN
        RAISE EXCEPTION 'Cypher type error: IN expects a list, got %', pg_catalog.jsonb_typeof(list);
    END IF;
    IF pg_catalog.jsonb_array_length(list) = 0 THEN
        RETURN false;
    END IF;
    IF x IS NULL THEN
        RETURN NULL;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements(list) e WHERE e = x) THEN
        RETURN true;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements(list) e WHERE e = 'null'::jsonb) THEN
        RETURN NULL;
    END IF;
    RETURN false;
END;
$$;

CREATE FUNCTION @extschema@._graph_cypher_starts_with(a jsonb, b jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(a) = 'string' AND pg_catalog.jsonb_typeof(b) = 'string'
                  THEN pg_catalog.starts_with(a #>> '{}', b #>> '{}') END $$;

CREATE FUNCTION @extschema@._graph_cypher_ends_with(a jsonb, b jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(a) = 'string' AND pg_catalog.jsonb_typeof(b) = 'string'
                  THEN pg_catalog.right(a #>> '{}', pg_catalog.length(b #>> '{}')) = (b #>> '{}') END $$;

CREATE FUNCTION @extschema@._graph_cypher_contains(a jsonb, b jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(a) = 'string' AND pg_catalog.jsonb_typeof(b) = 'string'
                  THEN pg_catalog.strpos(a #>> '{}', b #>> '{}') > 0 END $$;

-- =~ matches the whole string (POSIX regular expression syntax)
CREATE FUNCTION @extschema@._graph_cypher_regex(a jsonb, b jsonb)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(a) = 'string' AND pg_catalog.jsonb_typeof(b) = 'string'
                  THEN (a #>> '{}') ~ ('^(?:' || (b #>> '{}') || ')$') END $$;

-- properties of an entity object ({"id","label"|"type","properties"}) or a map
CREATE FUNCTION @extschema@._graph_cypher_props(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) <> 'object' THEN NULL
                  WHEN x ? 'id' AND x ? 'properties' AND (x ? 'label' OR x ? 'type')
                  THEN x -> 'properties'
                  ELSE x END $$;

CREATE FUNCTION @extschema@._graph_cypher_prop(x jsonb, k text)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT NULLIF(@extschema@._graph_cypher_props(x) -> k, 'null'::jsonb) $$;

CREATE FUNCTION @extschema@._graph_cypher_index(x jsonb, i jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT NULLIF(CASE
                  WHEN pg_catalog.jsonb_typeof(x) = 'array' AND pg_catalog.jsonb_typeof(i) = 'number'
                  THEN x -> (i::int)
                  WHEN pg_catalog.jsonb_typeof(x) = 'object' AND pg_catalog.jsonb_typeof(i) = 'string'
                  THEN @extschema@._graph_cypher_props(x) -> (i #>> '{}') END, 'null'::jsonb) $$;

CREATE FUNCTION @extschema@._graph_cypher_keys(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'object' THEN
                  (SELECT COALESCE(pg_catalog.jsonb_agg(k ORDER BY k), '[]'::jsonb)
                     FROM pg_catalog.jsonb_object_keys(x) k) END $$;

CREATE FUNCTION @extschema@._graph_cypher_size(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE pg_catalog.jsonb_typeof(x)
                  WHEN 'array' THEN pg_catalog.to_jsonb(pg_catalog.jsonb_array_length(x))
                  WHEN 'string' THEN pg_catalog.to_jsonb(pg_catalog.char_length(x #>> '{}')) END $$;

CREATE FUNCTION @extschema@._graph_cypher_tolower(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' THEN pg_catalog.to_jsonb(pg_catalog.lower(x #>> '{}')) END $$;

CREATE FUNCTION @extschema@._graph_cypher_toupper(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' THEN pg_catalog.to_jsonb(pg_catalog.upper(x #>> '{}')) END $$;

CREATE FUNCTION @extschema@._graph_cypher_trim(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' THEN pg_catalog.to_jsonb(pg_catalog.btrim(x #>> '{}')) END $$;

CREATE FUNCTION @extschema@._graph_cypher_tostring(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) IN ('string', 'number', 'boolean')
                  THEN pg_catalog.to_jsonb(x #>> '{}') END $$;

CREATE FUNCTION @extschema@._graph_cypher_tointeger(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE
                  WHEN pg_catalog.jsonb_typeof(x) = 'number' THEN pg_catalog.to_jsonb(pg_catalog.trunc(x::numeric))
                  WHEN pg_catalog.jsonb_typeof(x) = 'string'
                       AND (x #>> '{}') ~ '^\s*[-+]?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?\s*$'
                  THEN pg_catalog.to_jsonb(pg_catalog.trunc((x #>> '{}')::numeric)) END $$;

CREATE FUNCTION @extschema@._graph_cypher_tofloat(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE
                  WHEN pg_catalog.jsonb_typeof(x) = 'number' THEN pg_catalog.to_jsonb(x::float8)
                  WHEN pg_catalog.jsonb_typeof(x) = 'string'
                       AND (x #>> '{}') ~ '^\s*[-+]?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?\s*$'
                  THEN pg_catalog.to_jsonb((x #>> '{}')::float8) END $$;

CREATE FUNCTION @extschema@._graph_cypher_toboolean(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE
                  WHEN pg_catalog.jsonb_typeof(x) = 'boolean' THEN x
                  WHEN pg_catalog.jsonb_typeof(x) = 'string' AND pg_catalog.lower(x #>> '{}') IN ('true', 'false')
                  THEN pg_catalog.to_jsonb(pg_catalog.lower(x #>> '{}')::boolean) END $$;

CREATE FUNCTION @extschema@._graph_cypher_abs(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT pg_catalog.to_jsonb(pg_catalog.abs(@extschema@._graph_cypher_num(x, 'abs'))) $$;

CREATE FUNCTION @extschema@._graph_cypher_head(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'array' THEN NULLIF(x -> 0, 'null'::jsonb) END $$;

CREATE FUNCTION @extschema@._graph_cypher_last(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'array' THEN NULLIF(x -> -1, 'null'::jsonb) END $$;

-- UNWIND: a list yields its elements, null yields nothing, a scalar itself
CREATE FUNCTION @extschema@._graph_cypher_unwind(x jsonb)
RETURNS SETOF jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT NULLIF(e, 'null'::jsonb)
        FROM pg_catalog.jsonb_array_elements(CASE WHEN pg_catalog.jsonb_typeof(x) = 'array' THEN x
                                                  WHEN x IS NULL THEN '[]'::jsonb
                                                  ELSE pg_catalog.jsonb_build_array(x) END) e $$;

CREATE FUNCTION @extschema@.graph_cypher(
    graph  text,
    query  text,
    params jsonb       DEFAULT '{}',
    as_of  timestamptz DEFAULT NULL)
RETURNS SETOF jsonb
AS 'MODULE_PATHNAME', 'graph_cypher'
LANGUAGE C STABLE PARALLEL RESTRICTED;

CREATE FUNCTION @extschema@.graph_cypher_sql(
    graph  text,
    query  text,
    params jsonb DEFAULT '{}')
RETURNS text
AS 'MODULE_PATHNAME', 'graph_cypher_sql'
LANGUAGE C STABLE PARALLEL RESTRICTED;

COMMENT ON FUNCTION @extschema@.graph_cypher(text, text, jsonb, timestamptz) IS
'Run a read-only OpenCypher query (MATCH/OPTIONAL MATCH/WHERE/WITH/UNWIND/RETURN) over the graph; one jsonb object per row keyed by RETURN aliases; as_of restricts temporal edge labels to edges valid at that time';
COMMENT ON FUNCTION @extschema@.graph_cypher_sql(text, text, jsonb) IS
'Show the SQL that graph_cypher() generates for a query ($1 = params jsonb, $2 = as_of timestamptz)';
