/* contrib/pg_graph/pg_graph--1.2--1.3.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_graph UPDATE TO '1.3'" to load this file. \quit

-- ================================================================
-- OpenCypher: more functions, FOREACH and CALL procedures
--
-- FOREACH and CALL are implemented in the translator (cypher.c); CALL
-- procedures map onto the existing algorithm functions and the graph
-- catalog.  The helpers below back the Cypher functions added in 1.3.
-- Like the 1.1 helpers they are internal: the generated SQL references
-- them schema-qualified, and every Cypher value is jsonb (null = SQL NULL).
-- ================================================================

-- Integer argument of a Cypher function (error for non-integers).
CREATE FUNCTION @extschema@._graph_cypher_intarg(x jsonb, fname text)
RETURNS numeric LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
BEGIN
    IF pg_catalog.jsonb_typeof(x) <> 'number' OR pg_catalog.scale(x::numeric) <> 0 THEN
        RAISE EXCEPTION 'Cypher type error: %() expects integer arguments, got %', fname, x;
    END IF;
    RETURN x::numeric;
END;
$$;

-- range(start, end [, step]): inclusive, integers only, step <> 0,
-- at most 1000000 elements.
CREATE FUNCTION @extschema@._graph_cypher_range(s jsonb, e jsonb, st jsonb)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    a numeric;
    b numeric;
    c numeric;
    n numeric;
BEGIN
    IF s IS NULL OR e IS NULL OR st IS NULL THEN
        RETURN NULL;
    END IF;
    a := @extschema@._graph_cypher_intarg(s, 'range');
    b := @extschema@._graph_cypher_intarg(e, 'range');
    c := @extschema@._graph_cypher_intarg(st, 'range');
    IF c = 0 THEN
        RAISE EXCEPTION 'Cypher error: range() step must not be zero';
    END IF;
    n := pg_catalog.floor((b - a) / c) + 1;
    IF n <= 0 THEN
        RETURN '[]'::jsonb;
    END IF;
    IF n > 1000000 THEN
        RAISE EXCEPTION 'Cypher error: range() would produce % elements (the limit is 1000000)', n;
    END IF;
    RETURN (SELECT pg_catalog.jsonb_agg(pg_catalog.to_jsonb(a + c * i) ORDER BY i)
              FROM pg_catalog.generate_series(0::numeric, n - 1) i);
END;
$$;

-- reverse(string | list)
CREATE FUNCTION @extschema@._graph_cypher_reverse(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE pg_catalog.jsonb_typeof(x)
                  WHEN 'string' THEN pg_catalog.to_jsonb(pg_catalog.reverse(x #>> '{}'))
                  WHEN 'array' THEN
                      (SELECT COALESCE(pg_catalog.jsonb_agg(v ORDER BY o DESC), '[]'::jsonb)
                         FROM pg_catalog.jsonb_array_elements(x) WITH ORDINALITY a(v, o)) END $$;

-- tail(list): all but the first element
CREATE FUNCTION @extschema@._graph_cypher_tail(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'array' THEN x - 0 END $$;

-- split(string, delimiter); an empty delimiter splits into characters
CREATE FUNCTION @extschema@._graph_cypher_split(x jsonb, d jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' AND pg_catalog.jsonb_typeof(d) = 'string'
                  THEN pg_catalog.to_jsonb(CASE WHEN (d #>> '{}') = ''
                                                THEN pg_catalog.string_to_array(x #>> '{}', NULL)
                                                ELSE pg_catalog.string_to_array(x #>> '{}', d #>> '{}') END) END $$;

-- Non-negative integer length/offset argument of a string function.
CREATE FUNCTION @extschema@._graph_cypher_lenarg(x jsonb, fname text)
RETURNS integer LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    n numeric := @extschema@._graph_cypher_intarg(x, fname);
BEGIN
    IF n < 0 THEN
        RAISE EXCEPTION 'Cypher error: %() expects a non-negative integer, got %', fname, n;
    END IF;
    RETURN LEAST(n, 2147483647)::integer;
END;
$$;

-- substring(string, start [, length]); start is 0-based
CREATE FUNCTION @extschema@._graph_cypher_substring(x jsonb, s jsonb, l jsonb)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    st integer;
BEGIN
    IF pg_catalog.jsonb_typeof(x) <> 'string' OR s IS NULL THEN
        RETURN NULL;
    END IF;
    st := @extschema@._graph_cypher_lenarg(s, 'substring');
    IF l IS NULL THEN
        RETURN pg_catalog.to_jsonb(pg_catalog.substr(x #>> '{}', st + 1));
    END IF;
    RETURN pg_catalog.to_jsonb(pg_catalog.substr(x #>> '{}', st + 1,
                                                 @extschema@._graph_cypher_lenarg(l, 'substring')));
END;
$$;

CREATE FUNCTION @extschema@._graph_cypher_left(x jsonb, n jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' AND n IS NOT NULL
                  THEN pg_catalog.to_jsonb(pg_catalog."left"(x #>> '{}', @extschema@._graph_cypher_lenarg(n, 'left'))) END $$;

CREATE FUNCTION @extschema@._graph_cypher_right(x jsonb, n jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' AND n IS NOT NULL
                  THEN pg_catalog.to_jsonb(pg_catalog."right"(x #>> '{}', @extschema@._graph_cypher_lenarg(n, 'right'))) END $$;

CREATE FUNCTION @extschema@._graph_cypher_ltrim(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' THEN pg_catalog.to_jsonb(pg_catalog.ltrim(x #>> '{}')) END $$;

CREATE FUNCTION @extschema@._graph_cypher_rtrim(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' THEN pg_catalog.to_jsonb(pg_catalog.rtrim(x #>> '{}')) END $$;

-- replace(string, search, replacement)
CREATE FUNCTION @extschema@._graph_cypher_replace(x jsonb, a jsonb, b jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE WHEN pg_catalog.jsonb_typeof(x) = 'string' AND pg_catalog.jsonb_typeof(a) = 'string'
                       AND pg_catalog.jsonb_typeof(b) = 'string'
                  THEN pg_catalog.to_jsonb(pg_catalog.replace(x #>> '{}', a #>> '{}', b #>> '{}')) END $$;

-- round(x): nearest integer, halves rounded up (as a float);
-- round(x, precision): halves rounded away from zero
CREATE FUNCTION @extschema@._graph_cypher_round(x jsonb, p jsonb)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    v numeric := @extschema@._graph_cypher_num(x, 'round');
BEGIN
    IF v IS NULL THEN
        RETURN NULL;
    ELSIF p IS NULL THEN
        RETURN pg_catalog.to_jsonb(pg_catalog.floor(v + 0.5)::float8);
    END IF;
    RETURN pg_catalog.to_jsonb(pg_catalog.round(v, @extschema@._graph_cypher_intarg(p, 'round')::integer)::float8);
END;
$$;

-- one-argument numeric functions; out-of-domain arguments yield null
CREATE FUNCTION @extschema@._graph_cypher_math(x jsonb, f text)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
DECLARE
    v numeric := @extschema@._graph_cypher_num(x, f);
    d float8 := v::float8;
BEGIN
    IF v IS NULL THEN
        RETURN NULL;
    END IF;
    CASE f
        WHEN 'ceil' THEN RETURN pg_catalog.to_jsonb(pg_catalog.ceil(d));
        WHEN 'floor' THEN RETURN pg_catalog.to_jsonb(pg_catalog.floor(d));
        WHEN 'sign' THEN RETURN pg_catalog.to_jsonb(pg_catalog.sign(v)::integer);
        WHEN 'sqrt' THEN RETURN CASE WHEN d >= 0 THEN pg_catalog.to_jsonb(pg_catalog.sqrt(d)) END;
        WHEN 'exp' THEN RETURN pg_catalog.to_jsonb(pg_catalog.exp(d));
        WHEN 'log' THEN RETURN CASE WHEN d > 0 THEN pg_catalog.to_jsonb(pg_catalog.ln(d)) END;
        WHEN 'log10' THEN RETURN CASE WHEN d > 0 THEN pg_catalog.to_jsonb(pg_catalog.log(d)) END;
        WHEN 'sin' THEN RETURN pg_catalog.to_jsonb(pg_catalog.sin(d));
        WHEN 'cos' THEN RETURN pg_catalog.to_jsonb(pg_catalog.cos(d));
        WHEN 'tan' THEN RETURN pg_catalog.to_jsonb(pg_catalog.tan(d));
        WHEN 'cot' THEN RETURN CASE WHEN d <> 0 THEN pg_catalog.to_jsonb(pg_catalog.cot(d)) END;
        WHEN 'asin' THEN RETURN CASE WHEN d BETWEEN -1 AND 1 THEN pg_catalog.to_jsonb(pg_catalog.asin(d)) END;
        WHEN 'acos' THEN RETURN CASE WHEN d BETWEEN -1 AND 1 THEN pg_catalog.to_jsonb(pg_catalog.acos(d)) END;
        WHEN 'atan' THEN RETURN pg_catalog.to_jsonb(pg_catalog.atan(d));
        WHEN 'degrees' THEN RETURN pg_catalog.to_jsonb(pg_catalog.degrees(d));
        WHEN 'radians' THEN RETURN pg_catalog.to_jsonb(pg_catalog.radians(d));
        ELSE RAISE EXCEPTION 'unknown Cypher math function %', f;
    END CASE;
END;
$$;

-- isEmpty(string | list | map)
CREATE FUNCTION @extschema@._graph_cypher_isempty(x jsonb)
RETURNS jsonb LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$ SELECT CASE pg_catalog.jsonb_typeof(x)
                  WHEN 'string' THEN pg_catalog.to_jsonb((x #>> '{}') = '')
                  WHEN 'array' THEN pg_catalog.to_jsonb(x = '[]'::jsonb)
                  WHEN 'object' THEN pg_catalog.to_jsonb(@extschema@._graph_cypher_props(x) = '{}'::jsonb) END $$;

-- CALL arguments: a node (or an integer vertex key) as a vertex key
CREATE FUNCTION @extschema@._graph_cypher_vid(x jsonb)
RETURNS bigint LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
BEGIN
    IF x IS NULL OR pg_catalog.jsonb_typeof(x) = 'null' THEN
        RETURN NULL;
    ELSIF pg_catalog.jsonb_typeof(x) = 'object' AND x ? 'id' AND x ? 'label' AND x ? 'properties' THEN
        RETURN (x ->> 'id')::bigint;
    ELSIF pg_catalog.jsonb_typeof(x) = 'number' AND pg_catalog.scale(x::numeric) = 0 THEN
        RETURN x::bigint;
    END IF;
    RAISE EXCEPTION 'Cypher type error: expected a node or an integer vertex key, got %', x;
END;
$$;

-- CALL arguments: relationship type(s), a string or a list of strings
CREATE FUNCTION @extschema@._graph_cypher_textarr(x jsonb)
RETURNS text[] LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
AS $$
BEGIN
    IF x IS NULL OR pg_catalog.jsonb_typeof(x) = 'null' THEN
        RETURN NULL;
    ELSIF pg_catalog.jsonb_typeof(x) = 'string' THEN
        RETURN ARRAY[x #>> '{}'];
    ELSIF pg_catalog.jsonb_typeof(x) = 'array'
          AND NOT EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements(x) e
                           WHERE pg_catalog.jsonb_typeof(e) <> 'string') THEN
        RETURN ARRAY(SELECT pg_catalog.jsonb_array_elements_text(x));
    END IF;
    RAISE EXCEPTION 'Cypher type error: expected a relationship type or a list of relationship types, got %', x;
END;
$$;

COMMENT ON FUNCTION @extschema@.graph_cypher(text, text, jsonb, timestamptz) IS
'Run a read-only OpenCypher query (MATCH/OPTIONAL MATCH/WHERE/WITH/UNWIND/CALL/RETURN, named paths, shortestPath/allShortestPaths) over the graph; one jsonb object per row keyed by RETURN aliases; as_of restricts temporal edge labels to edges valid at that time';
COMMENT ON FUNCTION @extschema@.graph_cypher_exec(text, text, jsonb) IS
'Run an OpenCypher query that may modify the graph (CREATE, MERGE ... ON CREATE/ON MATCH SET, SET, REMOVE, [DETACH] DELETE, FOREACH) as INSERT/UPDATE/DELETE on the label tables; returns the RETURN rows, or one row of update counters when there is no RETURN';

-- graph_drop(): skip label tables that no longer exist (their constraints
-- went with them); before, a graph whose table had been dropped could not
-- be dropped ("ALTER TABLE <oid> ..." syntax error).
CREATE OR REPLACE FUNCTION @extschema@.graph_drop(name text, keep_constraints boolean DEFAULT false)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
    r record;
    c text;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM @extschema@.pg_graph_graphs g WHERE g.graph_name = name) THEN
        RAISE EXCEPTION 'graph "%" does not exist', name;
    END IF;
    IF NOT coalesce(keep_constraints, false) THEN
        FOR r IN SELECT e.table_name, e.constraint_names
                   FROM @extschema@.pg_graph_edge_labels e
                  WHERE e.graph_name = name
                    AND EXISTS (SELECT 1 FROM pg_catalog.pg_class k WHERE k.oid = e.table_name) LOOP
            FOREACH c IN ARRAY r.constraint_names LOOP
                EXECUTE format('ALTER TABLE %s DROP CONSTRAINT IF EXISTS %I', r.table_name, c);
            END LOOP;
        END LOOP;
        FOR r IN SELECT coalesce(v.table_name, e.table_name) AS table_name, p.constraint_name
                   FROM @extschema@.pg_graph_property_rules p
                   LEFT JOIN @extschema@.pg_graph_vertex_labels v
                          ON v.graph_name = p.graph_name AND v.label = p.label
                   LEFT JOIN @extschema@.pg_graph_edge_labels e
                          ON e.graph_name = p.graph_name AND e.label = p.label
                  WHERE p.graph_name = name AND p.constraint_name IS NOT NULL LOOP
            IF r.table_name IS NOT NULL
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_class k WHERE k.oid = r.table_name) THEN
                EXECUTE format('ALTER TABLE %s DROP CONSTRAINT IF EXISTS %I',
                               r.table_name, r.constraint_name);
            END IF;
        END LOOP;
    END IF;
    DELETE FROM @extschema@.pg_graph_graphs g WHERE g.graph_name = name;
END;
$$;
