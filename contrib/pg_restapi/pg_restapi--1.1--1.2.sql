/* contrib/pg_restapi/pg_restapi--1.1--1.2.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_restapi UPDATE TO '1.2'" to load this file. \quit

-- ================================================================
-- 1.2: JSON Web Tokens (HS256) and Supabase-compatible APIs.
-- ================================================================

-- Sign claims with pg_restapi.jwt_secret (or the given secret).  Not for
-- PUBLIC: whoever can call it with the default secret can mint tokens for
-- any role in pg_restapi.jwt_roles.
CREATE FUNCTION pg_restapi_jwt_sign(claims jsonb, secret text DEFAULT NULL)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_restapi_jwt_sign'
LANGUAGE C VOLATILE;
REVOKE ALL ON FUNCTION pg_restapi_jwt_sign(jsonb, text) FROM PUBLIC;

COMMENT ON FUNCTION pg_restapi_jwt_sign(jsonb, text) IS
'Sign a JWT (HS256) with pg_restapi.jwt_secret or the given secret; returns the compact token';

-- Verify a token as the HTTP layer would and return its claims.
CREATE FUNCTION pg_restapi_jwt_verify(token text)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_restapi_jwt_verify'
LANGUAGE C VOLATILE STRICT;
REVOKE ALL ON FUNCTION pg_restapi_jwt_verify(text) FROM PUBLIC;

COMMENT ON FUNCTION pg_restapi_jwt_verify(text) IS
'Verify a JWT against pg_restapi.jwt_secret / jwt_aud / jwt_roles and return its claims';

-- ----------------------------------------------------------------
-- HTTP-triggered functions (/functions/v1/<name>)
-- ----------------------------------------------------------------

-- Return this from a <functions_schema>.<name>(request jsonb) function to
-- choose the HTTP status and Content-Type of the response.
CREATE TYPE pg_restapi_http_response AS (status int, headers jsonb, body text);

COMMENT ON TYPE pg_restapi_http_response IS
'Full HTTP response from a /functions/v1 function: status, headers (Content-Type is honoured), body';
