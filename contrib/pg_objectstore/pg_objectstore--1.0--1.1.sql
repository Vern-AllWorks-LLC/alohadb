/* contrib/pg_objectstore/pg_objectstore--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_objectstore UPDATE TO '1.1'" to load this file. \quit

-- Parse CSV in memory.  objectstore_read_csv used to write the object to
-- /tmp with pg_file_write(), which no longer exists.
CREATE FUNCTION objectstore_parse_csv(
    content    text,
    delimiter  text DEFAULT ',',
    has_header bool DEFAULT true
)
RETURNS SETOF jsonb
AS 'MODULE_PATHNAME', 'objectstore_parse_csv'
LANGUAGE C IMMUTABLE;

COMMENT ON FUNCTION objectstore_parse_csv(text, text, bool) IS
'Parse CSV text into one jsonb object per row (header names as keys)';

CREATE OR REPLACE FUNCTION objectstore_read_csv(
    p_uri              text,
    p_credential_label text,
    p_delimiter        text DEFAULT ',',
    p_has_header       bool DEFAULT true
)
RETURNS SETOF jsonb
LANGUAGE sql VOLATILE STRICT
AS $$
    SELECT objectstore_parse_csv(objectstore_get_text(p_uri, p_credential_label),
                                 p_delimiter, p_has_header)
$$;
