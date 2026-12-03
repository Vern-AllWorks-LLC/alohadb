/* contrib/pg_js/pg_js--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_js" to load this file. \quit

CREATE FUNCTION pg_js_call_handler()
RETURNS language_handler
AS 'MODULE_PATHNAME'
LANGUAGE C;

CREATE FUNCTION pg_js_inline_handler(internal)
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT;

CREATE FUNCTION pg_js_validator(oid)
RETURNS void
AS 'MODULE_PATHNAME'
LANGUAGE C STRICT;

-- Trusted: code has no file system, process or network access of its own;
-- fetch() reaches only the hosts a superuser lists in
-- pg_js.fetch_allowed_hosts, SQL runs with the caller's privileges and
-- secrets are readable only by functions whose owner may read pg_js_env.
CREATE TRUSTED LANGUAGE js
  HANDLER pg_js_call_handler
  INLINE pg_js_inline_handler
  VALIDATOR pg_js_validator;

COMMENT ON LANGUAGE js IS 'JavaScript (pg_js)';

-- Secrets for env.get(name).  A function reads them with its owner's
-- privileges: grant SELECT on this table to the roles that deploy
-- functions.  A row holds either the value itself or the key of a
-- pg_vault secret (stored encrypted, read with pg_vault_fetch()).
CREATE TABLE pg_js_env (
    name        text PRIMARY KEY CHECK (name ~ '^[A-Za-z_][A-Za-z0-9_.-]*$'),
    value       text,
    vault_key   text,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    CHECK ((value IS NULL) <> (vault_key IS NULL))
);
REVOKE ALL ON pg_js_env FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump('pg_js_env', '');

COMMENT ON TABLE pg_js_env IS
'Secrets for JavaScript env.get(); readable by functions whose owner has SELECT';

CREATE FUNCTION pg_js_env_set(p_name text, p_value text)
RETURNS void
LANGUAGE sql
AS $$
  INSERT INTO @extschema@.pg_js_env AS e (name, value, vault_key)
  VALUES (p_name, p_value, NULL)
  ON CONFLICT (name) DO UPDATE
    SET value = EXCLUDED.value, vault_key = NULL, updated_at = pg_catalog.now();
$$;

CREATE FUNCTION pg_js_env_set_vault(p_name text, p_vault_key text)
RETURNS void
LANGUAGE sql
AS $$
  INSERT INTO @extschema@.pg_js_env AS e (name, value, vault_key)
  VALUES (p_name, NULL, p_vault_key)
  ON CONFLICT (name) DO UPDATE
    SET value = NULL, vault_key = EXCLUDED.vault_key, updated_at = pg_catalog.now();
$$;

CREATE FUNCTION pg_js_env_unset(p_name text)
RETURNS boolean
LANGUAGE sql
AS $$
  WITH d AS (DELETE FROM @extschema@.pg_js_env WHERE name = p_name RETURNING 1)
  SELECT pg_catalog.count(*) > 0 FROM d;
$$;

REVOKE ALL ON FUNCTION pg_js_env_set(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pg_js_env_set_vault(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pg_js_env_unset(text) FROM PUBLIC;

-- Drop this backend's cached JavaScript contexts; returns how many.
CREATE FUNCTION pg_js_reset()
RETURNS int
AS 'MODULE_PATHNAME', 'pg_js_reset'
LANGUAGE C VOLATILE;

-- This backend's cached JavaScript contexts.
CREATE FUNCTION pg_js_contexts(
    OUT fn          oid,
    OUT name        text,
    OUT role        oid,
    OUT memory_used bigint,
    OUT is_module   boolean
)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_js_contexts'
LANGUAGE C VOLATILE;

CREATE FUNCTION pg_js_engine_version()
RETURNS text
AS 'MODULE_PATHNAME', 'pg_js_engine_version'
LANGUAGE C IMMUTABLE;
