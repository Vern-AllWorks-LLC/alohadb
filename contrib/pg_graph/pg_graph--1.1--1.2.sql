/* contrib/pg_graph/pg_graph--1.1--1.2.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_graph UPDATE TO '1.2'" to load this file. \quit

-- ================================================================
-- OpenCypher writes and shortest paths
--
-- graph_cypher() stays a STABLE, read-only function.  Write clauses
-- (CREATE, MERGE, SET, REMOVE, DELETE, DETACH DELETE) run through the
-- separate VOLATILE graph_cypher_exec(), which translates them into
-- ordinary INSERT / UPDATE / DELETE statements on the label tables,
-- executed as the calling user (privileges, RLS, constraints, triggers
-- and pg_graph's edge enforcement apply).
-- ================================================================

CREATE FUNCTION @extschema@.graph_cypher_exec(
    graph  text,
    query  text,
    params jsonb DEFAULT '{}')
RETURNS SETOF jsonb
AS 'MODULE_PATHNAME', 'graph_cypher_exec'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

COMMENT ON FUNCTION @extschema@.graph_cypher_exec(text, text, jsonb) IS
'Run an OpenCypher query that may modify the graph (CREATE, MERGE ... ON CREATE/ON MATCH SET, SET, REMOVE, [DETACH] DELETE) as INSERT/UPDATE/DELETE on the label tables; returns the RETURN rows, or one row of update counters when there is no RETURN';

-- Internal: unweighted breadth-first search behind shortestPath() and
-- allShortestPaths(); returns each path as
-- {"nodes": [...], "relationships": [...]}.
CREATE FUNCTION @extschema@._graph_cypher_shortest(
    graph     text,
    src       bigint,
    src_label text,
    dst       bigint,
    dst_label text,
    types     text[],
    direction integer,
    min_hops  integer,
    max_hops  integer,
    all_paths boolean,
    as_of     timestamptz)
RETURNS SETOF jsonb
AS 'MODULE_PATHNAME', 'graph_cypher_shortest'
LANGUAGE C STABLE PARALLEL RESTRICTED;

COMMENT ON FUNCTION @extschema@.graph_cypher(text, text, jsonb, timestamptz) IS
'Run a read-only OpenCypher query (MATCH/OPTIONAL MATCH/WHERE/WITH/UNWIND/RETURN, named paths, shortestPath/allShortestPaths) over the graph; one jsonb object per row keyed by RETURN aliases; as_of restricts temporal edge labels to edges valid at that time';
