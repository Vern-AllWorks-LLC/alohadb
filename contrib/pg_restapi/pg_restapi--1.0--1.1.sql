/* contrib/pg_restapi/pg_restapi--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_restapi UPDATE TO '1.1'" to load this file. \quit

-- ================================================================
-- 1.1: API keys.  A key ("ak_" + 64 hex digits) authenticates HTTP
-- requests (Authorization: Bearer ak_...) as one database role, which
-- must not be a superuser.  Only the SHA-256 hash is stored; the key is
-- shown once, when it is created.  The HTTP worker reads this table in
-- the database named by pg_restapi.database.
-- ================================================================

CREATE TABLE pg_restapi_api_keys (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name         text        NOT NULL UNIQUE CHECK (name <> ''),
    role         name        NOT NULL,
    key_hash     bytea       NOT NULL UNIQUE,
    key_prefix   text        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT pg_catalog.now(),
    expires_at   timestamptz,
    last_used_at timestamptz,
    revoked_at   timestamptz
);
REVOKE ALL ON pg_restapi_api_keys FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('pg_restapi_api_keys', '');

COMMENT ON TABLE pg_restapi_api_keys IS
'pg_restapi: API keys (SHA-256 hashes) and the role each one acts as';

-- Create a key for a role; returns the key (shown only now).
CREATE FUNCTION pg_restapi_create_key(name text, role name, expires_in interval DEFAULT NULL)
RETURNS text
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    k   text;
    sup boolean;
BEGIN
    SELECT r.rolsuper INTO sup FROM pg_catalog.pg_roles r WHERE r.rolname = role;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'role "%" does not exist', role;
    END IF;
    IF sup THEN
        RAISE EXCEPTION 'API keys cannot act as a superuser role';
    END IF;
    -- 256 bits from the server's strong random source
    k := 'ak_' || replace(gen_random_uuid()::text || gen_random_uuid()::text, '-', '');
    EXECUTE format('INSERT INTO %I.pg_restapi_api_keys (name, role, key_hash, key_prefix, expires_at) '
                   'VALUES ($1, $2, sha256(convert_to($3, ''UTF8'')), left($3, 10), now() + $4)',
                   (SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
                     WHERE e.extname = 'pg_restapi'))
        USING name, role, k, expires_in;
    RETURN k;
END;
$$;
REVOKE ALL ON FUNCTION pg_restapi_create_key(text, name, interval) FROM PUBLIC;

CREATE FUNCTION pg_restapi_revoke_key(name text)
RETURNS boolean
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    n int;
BEGIN
    EXECUTE format('UPDATE %I.pg_restapi_api_keys k SET revoked_at = now() '
                   'WHERE k.name = $1 AND k.revoked_at IS NULL',
                   (SELECT ns.nspname FROM pg_extension e JOIN pg_namespace ns ON ns.oid = e.extnamespace
                     WHERE e.extname = 'pg_restapi'))
        USING name;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n > 0;
END;
$$;
REVOKE ALL ON FUNCTION pg_restapi_revoke_key(text) FROM PUBLIC;

COMMENT ON FUNCTION pg_restapi_create_key(text, name, interval) IS
'Create an API key (returned once) that authenticates HTTP requests as the given non-superuser role';
COMMENT ON FUNCTION pg_restapi_revoke_key(text) IS
'Revoke an API key by name';

-- SQL entry point for the RPC API (same resolution and conversion as
-- POST /rpc/<function>, as the current role); mainly for testing.
CREATE FUNCTION pg_restapi_rpc(function_name text, args jsonb DEFAULT '{}')
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_restapi_rpc'
LANGUAGE C VOLATILE;

COMMENT ON FUNCTION pg_restapi_rpc(text, jsonb) IS
'Call a function in pg_restapi.rpc_schemas with named arguments from a jsonb object, as the HTTP RPC API does';
