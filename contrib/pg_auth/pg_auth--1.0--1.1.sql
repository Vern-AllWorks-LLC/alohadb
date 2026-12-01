/* contrib/pg_auth/pg_auth--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_auth UPDATE TO '1.1'" to load this file. \quit

-- ================================================================
-- 1.1: sign-in with an OpenID Connect ID token (signInWithIdToken,
-- POST /token?grant_type=id_token).  The token comes from the client
-- (native sign-in on a phone, one-tap sign-in on the web),
-- so its signature is checked with the provider's published keys (JWKS,
-- RS256 or ES256, through pg_restapi_jwt_verify_jwks), as well as its
-- issuer, audience, expiry and nonce.
-- ================================================================

DO $chk$
BEGIN
  IF pg_catalog.to_regprocedure('@extschema:pg_restapi@.pg_restapi_jwt_verify_jwks(text, jsonb)') IS NULL THEN
    RAISE EXCEPTION 'pg_auth 1.1 needs pg_restapi 1.3'
      USING HINT = 'Run ALTER EXTENSION pg_restapi UPDATE first.';
  END IF;
END $chk$;

ALTER TABLE auth.providers
  ADD COLUMN jwks_url text,
  ADD COLUMN id_token_audiences text[] NOT NULL DEFAULT '{}',
  ADD COLUMN id_token_skip_nonce boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN auth.providers.jwks_url IS
'The provider''s JSON Web Key Set (signing keys of its ID tokens); needed for signInWithIdToken';
COMMENT ON COLUMN auth.providers.id_token_audiences IS
'Client ids besides client_id whose ID tokens are accepted (for example the iOS and Android clients)';
COMMENT ON COLUMN auth.providers.id_token_skip_nonce IS
'Accept ID tokens that carry a nonce when the client sends none (some native SDKs cannot pass it on)';

UPDATE auth.providers SET jwks_url = 'https://www.googleapis.com/oauth2/v3/certs'
 WHERE kind = 'google' AND jwks_url IS NULL;

-- Key sets fetched from providers (refreshed hourly, or when a token names
-- a key that is not in the cached set).
CREATE UNLOGGED TABLE auth.jwks_cache (
  url        text PRIMARY KEY,
  jwks       jsonb NOT NULL,
  fetched_at timestamptz NOT NULL,
  tried_at   timestamptz NOT NULL
);
REVOKE ALL ON auth.jwks_cache FROM PUBLIC;
GRANT SELECT, INSERT, UPDATE, DELETE ON auth.jwks_cache TO auth_admin;

-- The key set of a provider: cached, or fetched when older than an hour or
-- when it lacks the token's key id (a rotation).  Fetches are at most every
-- 30 seconds; when one fails the cached keys keep working.  NULL if there
-- is no key set at all.
CREATE FUNCTION auth._provider_jwks(p auth.providers, p_kid text) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
  c auth.jwks_cache;
  r record;
  j jsonb;
  msg text;
BEGIN
  SELECT * INTO c FROM auth.jwks_cache WHERE url = p.jwks_url;
  IF c.url IS NOT NULL
     AND (c.tried_at > pg_catalog.now() - interval '30 seconds'
          OR (c.fetched_at > pg_catalog.now() - interval '1 hour'
              AND (p_kid IS NULL OR EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements(c.jwks -> 'keys') k
                                             WHERE k ->> 'kid' = p_kid)))) THEN
    RETURN c.jwks;
  END IF;
  BEGIN
    SELECT * INTO r FROM auth._http_fetch('GET', p.jwks_url, ARRAY['Accept: application/json'], NULL,
                                          auth._cfg_int('http_timeout_ms'));
    IF r.status <> 200 THEN
      RAISE EXCEPTION 'HTTP status %', r.status;
    END IF;
    j := r.body::jsonb;
    IF pg_catalog.jsonb_typeof(j -> 'keys') IS DISTINCT FROM 'array' THEN
      RAISE EXCEPTION 'the response is not a JSON Web Key Set';
    END IF;
  EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RAISE WARNING 'pg_auth: could not fetch the signing keys of provider %: %', p.name, msg;
    INSERT INTO auth.jwks_cache AS x (url, jwks, fetched_at, tried_at)
    VALUES (p.jwks_url, '{"keys": []}', '-infinity', pg_catalog.now())
    ON CONFLICT (url) DO UPDATE SET tried_at = pg_catalog.now();
    RETURN c.jwks;
  END;
  INSERT INTO auth.jwks_cache AS x (url, jwks, fetched_at, tried_at)
  VALUES (p.jwks_url, j, pg_catalog.now(), pg_catalog.now())
  ON CONFLICT (url) DO UPDATE SET jwks = EXCLUDED.jwks, fetched_at = EXCLUDED.fetched_at, tried_at = EXCLUDED.tried_at;
  RETURN j;
END $$;

-- POST /token?grant_type=id_token
-- {provider, id_token, access_token?, nonce?}: provider is the name given
-- to auth.set_provider (optionally prefixed "custom:").
CREATE FUNCTION auth._grant_id_token(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  pname text := pg_catalog.regexp_replace(COALESCE(b ->> 'provider', ''), '^custom:', '');
  tok text := b ->> 'id_token';
  p auth.providers;
  hdr jsonb;
  keys jsonb;
  claims jsonb;
  auds jsonb;
  nonce text := NULLIF(b ->> 'nonce', '');
  at_hash text;
  prof jsonb;
  u auth.users;
  msg text;
BEGIN
  IF pname = '' OR COALESCE(tok, '') = '' THEN
    RETURN auth._err(400, 'validation_failed', 'provider and id_token are required');
  END IF;
  SELECT * INTO p FROM auth.providers WHERE name = pname AND enabled;
  IF p.name IS NULL OR p.kind = 'github' OR COALESCE(p.jwks_url, '') = '' OR COALESCE(p.issuer, '') = '' THEN
    RETURN auth._err(400, 'provider_disabled',
                     'Provider ' || pname || ' is not enabled for ID token sign-in (set its issuer and jwks_url)');
  END IF;
  IF NOT auth._have_curl() THEN
    RETURN auth._err(400, 'provider_disabled', 'ID token sign-in needs pg_auth built with libcurl');
  END IF;

  BEGIN
    hdr := pg_catalog.convert_from(auth._b64url_decode(pg_catalog.split_part(tok, '.', 1)), 'UTF8')::jsonb;
  EXCEPTION WHEN OTHERS THEN
    RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: malformed JWT');
  END;
  -- outside the block below: the cache entry (and the time of the fetch,
  -- which limits fetches to one per 30 s) must survive a failed check
  keys := auth._provider_jwks(p, CASE WHEN pg_catalog.jsonb_typeof(hdr -> 'kid') = 'string' THEN hdr ->> 'kid' END);
  IF keys IS NULL THEN
    RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: the provider''s signing keys are not available');
  END IF;
  BEGIN
    claims := @extschema:pg_restapi@.pg_restapi_jwt_verify_jwks(tok, keys);
  EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: ' || msg);
  END;

  IF claims ->> 'iss' IS DISTINCT FROM p.issuer
     AND NOT (p.kind = 'google' AND claims ->> 'iss' = 'accounts.google.com') THEN
    RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: issuer ' || COALESCE(claims ->> 'iss', '(none)')
                     || ' does not match ' || p.issuer);
  END IF;
  auds := CASE pg_catalog.jsonb_typeof(claims -> 'aud') WHEN 'array' THEN claims -> 'aud'
               WHEN 'string' THEN pg_catalog.jsonb_build_array(claims -> 'aud') ELSE '[]' END;
  IF NOT EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements_text(auds) a
                  WHERE a = p.client_id OR a = ANY (p.id_token_audiences)) THEN
    RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: the audience is not a client id of provider ' || p.name);
  END IF;
  IF NOT claims ? 'exp' THEN
    RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: no exp claim');
  END IF;
  IF COALESCE(claims ->> 'sub', '') = '' THEN
    RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: no subject');
  END IF;
  -- the client hashes its nonce for the provider and sends it unhashed here,
  -- so a token taken from elsewhere cannot be replayed
  IF nonce IS NOT NULL THEN
    IF NOT auth._secure_eq(COALESCE(claims ->> 'nonce', ''), auth._sha256(nonce)) THEN
      RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: nonces mismatch');
    END IF;
  ELSIF claims ? 'nonce' AND NOT p.id_token_skip_nonce THEN
    RETURN auth._err(400, 'bad_jwt', 'Passed nonce and nonce in id_token should either both exist or not');
  END IF;
  -- at_hash (OIDC Core 3.1.3.6): left half of SHA-256 of the access token
  at_hash := claims ->> 'at_hash';
  IF COALESCE(b ->> 'access_token', '') <> '' AND at_hash IS NOT NULL
     AND NOT auth._secure_eq(at_hash, auth._b64url(pg_catalog.substr(
           pg_catalog.sha256(pg_catalog.convert_to(b ->> 'access_token', 'UTF8')), 1, 16))) THEN
    RETURN auth._err(400, 'bad_jwt', 'Invalid ID token: at_hash does not match the access token');
  END IF;

  prof := auth._strip_nulls(pg_catalog.jsonb_build_object(
    'iss', claims ->> 'iss', 'sub', claims ->> 'sub', 'provider_id', claims ->> 'sub',
    'email', pg_catalog.lower(claims ->> 'email'),
    'email_verified', COALESCE((claims ->> 'email_verified')::boolean, false), 'phone_verified', false,
    'name', claims ->> 'name', 'full_name', claims ->> 'name', 'picture', claims ->> 'picture',
    'avatar_url', claims ->> 'picture', 'preferred_username', claims ->> 'preferred_username',
    'user_name', claims ->> 'preferred_username'));
  u := auth._oauth_user(p, prof, NULL, req);
  RETURN auth._ok(auth._issue_session(u, 'oauth', req,
    CASE WHEN COALESCE(b ->> 'access_token', '') <> ''
         THEN pg_catalog.jsonb_build_object('provider_token', b ->> 'access_token') END));
END $$;

CREATE OR REPLACE FUNCTION auth._h_token(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
BEGIN
  CASE req -> 'query' ->> 'grant_type'
    WHEN 'password' THEN RETURN auth._grant_password(req);
    WHEN 'refresh_token' THEN RETURN auth._grant_refresh(req);
    WHEN 'pkce' THEN RETURN auth._grant_pkce(req);
    WHEN 'id_token' THEN RETURN auth._grant_id_token(req);
    ELSE
      RETURN auth._err(400, 'validation_failed', 'unsupported_grant_type');
  END CASE;
END $$;

-- Only pg_auth's own tokens (HS256 with pg_restapi.jwt_secret) are sessions
-- and API keys here: pg_restapi may also accept RS256/ES256 tokens of other
-- issuers (pg_restapi.jwt_jwks) for the REST API.
CREATE OR REPLACE FUNCTION auth._jwt_claims(p_token text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
  IF p_token IS NULL OR p_token = '' THEN
    RETURN NULL;
  END IF;
  IF pg_catalog.convert_from(auth._b64url_decode(pg_catalog.split_part(p_token, '.', 1)), 'UTF8')::jsonb ->> 'alg'
     IS DISTINCT FROM 'HS256' THEN
    RETURN NULL;
  END IF;
  RETURN @extschema:pg_restapi@.pg_restapi_jwt_verify(p_token);
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END $$;

-- set_provider gains jwks_url, id_token_audiences and id_token_skip_nonce.
DROP FUNCTION auth.set_provider(text, text, text, text, text, text, text, text, text, boolean, boolean, text);

-- set_provider: configure an OAuth / OpenID Connect provider.  kind is
-- 'github', 'google' (endpoints filled in) or 'oidc' (pass the endpoint
-- URLs, or just issuer with discover => true to read
-- <issuer>/.well-known/openid-configuration).  jwks_url (filled in for
-- google and by discovery) enables signInWithIdToken.
CREATE FUNCTION auth.set_provider(name text, client_id text, client_secret text,
                                  kind text DEFAULT NULL, issuer text DEFAULT NULL,
                                  authorize_url text DEFAULT NULL, token_url text DEFAULT NULL,
                                  userinfo_url text DEFAULT NULL, scopes text DEFAULT NULL,
                                  enabled boolean DEFAULT true, discover boolean DEFAULT false,
                                  token_auth_method text DEFAULT 'client_secret_post',
                                  jwks_url text DEFAULT NULL, id_token_audiences text[] DEFAULT NULL,
                                  id_token_skip_nonce boolean DEFAULT false)
RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  k text := COALESCE(kind, CASE WHEN name IN ('github', 'google') THEN name ELSE 'oidc' END);
  r record;
  d jsonb;
BEGIN
  IF k = 'github' THEN
    authorize_url := COALESCE(authorize_url, 'https://github.com/login/oauth/authorize');
    token_url := COALESCE(token_url, 'https://github.com/login/oauth/access_token');
    userinfo_url := COALESCE(userinfo_url, 'https://api.github.com/user');
    scopes := COALESCE(scopes, 'read:user user:email');
  ELSIF k = 'google' THEN
    issuer := COALESCE(issuer, 'https://accounts.google.com');
    authorize_url := COALESCE(authorize_url, 'https://accounts.google.com/o/oauth2/v2/auth');
    token_url := COALESCE(token_url, 'https://oauth2.googleapis.com/token');
    userinfo_url := COALESCE(userinfo_url, 'https://openidconnect.googleapis.com/v1/userinfo');
    jwks_url := COALESCE(jwks_url, 'https://www.googleapis.com/oauth2/v3/certs');
    scopes := COALESCE(scopes, 'openid email profile');
  ELSIF k = 'oidc' THEN
    IF discover THEN
      IF issuer IS NULL THEN
        RAISE EXCEPTION 'discover needs the issuer URL';
      END IF;
      SELECT * INTO r FROM auth._http_fetch('GET', pg_catalog.rtrim(issuer, '/') || '/.well-known/openid-configuration',
                                            ARRAY['Accept: application/json'], NULL, auth._cfg_int('http_timeout_ms'));
      IF r.status <> 200 THEN
        RAISE EXCEPTION 'OpenID discovery at % failed with HTTP %', issuer, r.status;
      END IF;
      d := r.body::jsonb;
      IF d ->> 'issuer' IS DISTINCT FROM issuer THEN
        RAISE EXCEPTION 'discovery document names issuer %, expected %', d ->> 'issuer', issuer;
      END IF;
      authorize_url := COALESCE(authorize_url, d ->> 'authorization_endpoint');
      token_url := COALESCE(token_url, d ->> 'token_endpoint');
      userinfo_url := COALESCE(userinfo_url, d ->> 'userinfo_endpoint');
      jwks_url := COALESCE(jwks_url, d ->> 'jwks_uri');
    END IF;
    scopes := COALESCE(scopes, 'openid email profile');
  ELSE
    RAISE EXCEPTION 'kind must be github, google or oidc';
  END IF;
  IF authorize_url IS NULL OR token_url IS NULL THEN
    RAISE EXCEPTION 'authorize_url and token_url are required';
  END IF;
  IF authorize_url !~* '^https?://' OR token_url !~* '^https?://' OR COALESCE(userinfo_url, 'http://') !~* '^https?://'
     OR COALESCE(jwks_url, 'http://') !~* '^https?://' THEN
    RAISE EXCEPTION 'provider endpoints must be http(s) URLs';
  END IF;
  INSERT INTO auth.providers AS p (name, kind, enabled, client_id, client_secret, authorize_url, token_url,
                                   userinfo_url, issuer, scopes, token_auth_method, jwks_url,
                                   id_token_audiences, id_token_skip_nonce)
  VALUES (set_provider.name, k, set_provider.enabled, set_provider.client_id, set_provider.client_secret,
          set_provider.authorize_url, set_provider.token_url, set_provider.userinfo_url, set_provider.issuer,
          COALESCE(set_provider.scopes, ''), set_provider.token_auth_method, set_provider.jwks_url,
          COALESCE(set_provider.id_token_audiences, '{}'), set_provider.id_token_skip_nonce)
  ON CONFLICT ON CONSTRAINT providers_pkey DO UPDATE
    SET kind = EXCLUDED.kind, enabled = EXCLUDED.enabled, client_id = EXCLUDED.client_id,
        client_secret = EXCLUDED.client_secret, authorize_url = EXCLUDED.authorize_url,
        token_url = EXCLUDED.token_url, userinfo_url = EXCLUDED.userinfo_url, issuer = EXCLUDED.issuer,
        scopes = EXCLUDED.scopes, token_auth_method = EXCLUDED.token_auth_method,
        jwks_url = EXCLUDED.jwks_url, id_token_audiences = EXCLUDED.id_token_audiences,
        id_token_skip_nonce = EXCLUDED.id_token_skip_nonce, updated_at = pg_catalog.now();
END $$;
COMMENT ON FUNCTION auth.set_provider(text, text, text, text, text, text, text, text, text, boolean, boolean, text,
                                      text, text[], boolean) IS
'Configure an OAuth/OIDC sign-in provider (github, google or generic oidc); jwks_url enables signInWithIdToken';

-- privileges of the new functions (as in 1.0: internals for auth_admin,
-- administration for superusers only)
REVOKE ALL ON FUNCTION auth._provider_jwks(auth.providers, text), auth._grant_id_token(jsonb),
  auth.set_provider(text, text, text, text, text, text, text, text, text, boolean, boolean, text, text, text[], boolean)
  FROM PUBLIC;
GRANT EXECUTE ON FUNCTION auth._provider_jwks(auth.providers, text), auth._grant_id_token(jsonb) TO auth_admin;
GRANT EXECUTE ON FUNCTION @extschema:pg_restapi@.pg_restapi_jwt_verify_jwks(text, jsonb) TO auth_admin;

-- Neutral descriptions (same text as a fresh 1.1 install from 1.0).
COMMENT ON TABLE auth.users IS 'User accounts; one row per account';
COMMENT ON FUNCTION auth.http_request(text, text, jsonb, jsonb, text, text) IS
'The /auth/v1 API; pg_restapi calls it as auth_admin for each request';

CREATE OR REPLACE FUNCTION auth._h_health() RETURNS auth.http_response
LANGUAGE sql STABLE AS $$
  SELECT auth._ok(pg_catalog.jsonb_build_object(
    'version', (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_auth'),
    'name', 'pg_auth',
    'description', 'pg_auth is an authentication API for AlohaDB'))
$$;
