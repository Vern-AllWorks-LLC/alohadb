/* contrib/pg_restapi/pg_restapi--1.2--1.3.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_restapi UPDATE TO '1.3'" to load this file. \quit

-- ================================================================
-- 1.3: RS256 / ES256 tokens (pg_restapi.jwt_jwks, restapi_jwks.c).
-- ================================================================

-- Check an RS256/ES256 token's signature against a JSON Web Key Set and
-- its exp/nbf, and return its claims.  Issuer, audience and the other
-- claims are left to the caller.  It only does arithmetic on its
-- arguments, so it is not restricted.
CREATE FUNCTION pg_restapi_jwt_verify_jwks(token text, jwks jsonb)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_restapi_jwt_verify_jwks'
LANGUAGE C STABLE STRICT PARALLEL SAFE;

COMMENT ON FUNCTION pg_restapi_jwt_verify_jwks(text, jsonb) IS
'Verify an RS256/ES256 JWT with a JSON Web Key Set (signature, exp, nbf) and return its claims';

COMMENT ON FUNCTION pg_restapi_jwt_verify(text) IS
'Verify a JWT as the HTTP layer would (HS256 with pg_restapi.jwt_secret, RS256/ES256 with pg_restapi.jwt_jwks; jwt_issuers, jwt_aud, jwt_roles) and return its claims';
