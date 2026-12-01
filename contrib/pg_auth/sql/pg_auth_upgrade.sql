-- pg_auth: upgrade from 1.0 (released in AlohaDB 21.5) to 1.1
-- (signInWithIdToken).  The ID token flow itself is tested end to end by
-- test/e2e.mjs.
SET client_min_messages = warning;
DROP EXTENSION IF EXISTS pg_restapi;
CREATE EXTENSION pg_restapi VERSION '1.2';
CREATE EXTENSION pg_auth VERSION '1.0' CASCADE;
RESET client_min_messages;
-- a provider configured under 1.0
SELECT auth.set_provider('google', 'cid', 'sec');
\set VERBOSITY terse
ALTER EXTENSION pg_auth UPDATE;       -- needs pg_restapi 1.3 first
\set VERBOSITY default
ALTER EXTENSION pg_restapi UPDATE;
ALTER EXTENSION pg_auth UPDATE;
SELECT extname, extversion FROM pg_extension WHERE extname IN ('pg_auth', 'pg_restapi') ORDER BY 1;
SELECT name, jwks_url, id_token_audiences, id_token_skip_nonce FROM auth.providers;

-- the same privileges as a fresh 1.1 install
SELECT has_function_privilege('auth_admin', 'auth.set_provider(text,text,text,text,text,text,text,text,text,boolean,boolean,text,text,text[],boolean)', 'EXECUTE') AS admin_set_provider,
       has_function_privilege('anon', 'auth._grant_id_token(jsonb)', 'EXECUTE') AS anon_grant,
       has_function_privilege('auth_admin', 'auth._grant_id_token(jsonb)', 'EXECUTE') AS admin_grant,
       has_function_privilege('auth_admin', 'auth._provider_jwks(auth.providers,text)', 'EXECUTE') AS admin_jwks,
       has_table_privilege('authenticated', 'auth.jwks_cache', 'SELECT') AS user_cache,
       has_table_privilege('auth_admin', 'auth.jwks_cache', 'INSERT') AS admin_cache,
       to_regprocedure('auth.set_provider(text,text,text,text,text,text,text,text,text,boolean,boolean,text)') AS old_set_provider;

-- new settings
SELECT auth.set_provider('apple', 'com.example.app', '', kind => 'oidc', issuer => 'https://appleid.apple.com',
                         authorize_url => 'https://appleid.apple.com/auth/authorize',
                         token_url => 'https://appleid.apple.com/auth/token',
                         jwks_url => 'https://appleid.apple.com/auth/keys',
                         id_token_audiences => ARRAY['com.example.web'], id_token_skip_nonce => true);
SELECT name, kind, jwks_url, id_token_audiences, id_token_skip_nonce FROM auth.providers ORDER BY name;
SELECT auth.set_provider('bad', 'c', 's', kind => 'oidc', authorize_url => 'https://x/a', token_url => 'https://x/t',
                         jwks_url => 'file:///etc/passwd');

-- grant_type=id_token through the HTTP layer
SELECT auth.set_provider('noidt', 'c', 's', kind => 'oidc', issuer => 'https://idp.test',
                         authorize_url => 'https://idp.test/a', token_url => 'https://idp.test/t');
CREATE SCHEMA authtest_up;
SELECT auth.configure('require_apikey', 'false');
CREATE FUNCTION authtest_up.call(b jsonb) RETURNS TABLE (status int, code text) LANGUAGE sql AS $$
  SELECT r.status, r.body ->> 'error_code'
    FROM auth.http_request('POST', '/token', '{"grant_type": "id_token"}', '{}', b::text, '192.0.2.10') r $$;
GRANT USAGE ON SCHEMA authtest_up TO auth_admin;
SET ROLE auth_admin;
SELECT * FROM authtest_up.call('{}');                                                  -- missing fields
SELECT * FROM authtest_up.call('{"provider": "nope", "id_token": "a.b.c"}');           -- unknown provider
SELECT * FROM authtest_up.call('{"provider": "noidt", "id_token": "a.b.c"}');          -- no jwks_url
RESET ROLE;
DROP SCHEMA authtest_up CASCADE;

-- pg_auth's own sessions and keys are HS256 tokens only
SET pg_restapi.jwt_secret = 'test-secret-0123456789-0123456789-abcdef';
SELECT auth._jwt_claims(pg_restapi_jwt_sign('{"role": "anon"}')) ->> 'role' AS hs256,
       auth._jwt_claims('eyJhbGciOiJSUzI1NiJ9.eyJyb2xlIjoiYW5vbiJ9.c2ln') AS rs256;
RESET pg_restapi.jwt_secret;

SET client_min_messages = warning;
DROP EXTENSION pg_auth;
DROP EXTENSION pg_restapi;
RESET client_min_messages;
