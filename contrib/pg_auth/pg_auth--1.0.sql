/* contrib/pg_auth/pg_auth--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_auth CASCADE" to load this file. \quit

-- ================================================================
-- pg_auth: Supabase-compatible authentication.
--
-- Users, identities, sessions with rotating refresh tokens, one-time
-- tokens (confirmation, recovery, magic link, email change, OTP: only
-- hashes are stored), TOTP MFA, PKCE, OAuth 2.0 / OpenID Connect sign-in,
-- an audit log and a mail outbox.  auth.http_request() implements the
-- /auth/v1 HTTP API that pg_restapi serves; access tokens are HS256 JWTs
-- signed with pg_restapi.jwt_secret, so pg_restapi accepts them on its
-- other endpoints and auth.uid() / auth.jwt() see their claims in RLS
-- policies.
--
-- Privileges: the tables are readable only by their owner and by the
-- NOLOGIN role auth_admin, which pg_restapi switches to for /auth/v1
-- requests.  Secrets (SMTP password, OAuth client secrets, TOTP secrets)
-- are therefore not readable by ordinary roles.
-- ================================================================

DO $$
BEGIN
  IF pg_catalog.to_regprocedure('@extschema:pg_restapi@.pg_restapi_jwt_sign(jsonb,text)') IS NULL THEN
    RAISE EXCEPTION 'pg_auth needs pg_restapi 1.2 or later'
      USING HINT = 'Run ALTER EXTENSION pg_restapi UPDATE first.';
  END IF;
END $$;

-- ----------------------------------------------------------------
-- Roles (cluster-wide; created when missing, never dropped)
-- ----------------------------------------------------------------
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'anon') THEN
    CREATE ROLE anon NOLOGIN NOINHERIT;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'authenticated') THEN
    CREATE ROLE authenticated NOLOGIN NOINHERIT;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'service_role') THEN
    CREATE ROLE service_role NOLOGIN NOINHERIT BYPASSRLS;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'auth_admin') THEN
    CREATE ROLE auth_admin NOLOGIN NOINHERIT;
  END IF;
  IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles
             WHERE rolname IN ('anon', 'authenticated', 'service_role', 'auth_admin') AND rolsuper) THEN
    RAISE EXCEPTION 'roles anon, authenticated, service_role and auth_admin must not be superusers';
  END IF;
END $$;

GRANT USAGE ON SCHEMA auth TO PUBLIC;
GRANT USAGE ON SCHEMA @extschema:pgcrypto@ TO auth_admin;
GRANT USAGE ON SCHEMA @extschema:pg_restapi@ TO auth_admin;
GRANT EXECUTE ON FUNCTION @extschema:pg_restapi@.pg_restapi_jwt_sign(jsonb, text) TO auth_admin;
GRANT EXECUTE ON FUNCTION @extschema:pg_restapi@.pg_restapi_jwt_verify(text) TO auth_admin;

-- ----------------------------------------------------------------
-- Tables
-- ----------------------------------------------------------------

CREATE TABLE auth.users (
  id                          uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  aud                         varchar(255) NOT NULL DEFAULT 'authenticated',
  role                        varchar(255) NOT NULL DEFAULT 'authenticated',
  email                       varchar(255) CHECK (email = pg_catalog.lower(email)),
  encrypted_password          varchar(255),
  email_confirmed_at          timestamptz,
  invited_at                  timestamptz,
  confirmation_sent_at        timestamptz,
  recovery_sent_at            timestamptz,
  email_change                varchar(255),
  email_change_sent_at        timestamptz,
  email_change_confirm_status smallint NOT NULL DEFAULT 0,   -- 1: current confirmed, 2: new confirmed
  last_sign_in_at             timestamptz,
  raw_app_meta_data           jsonb NOT NULL DEFAULT '{}',
  raw_user_meta_data          jsonb NOT NULL DEFAULT '{}',
  phone                       text,
  phone_confirmed_at          timestamptz,
  phone_change                text,
  phone_change_sent_at        timestamptz,
  confirmed_at                timestamptz GENERATED ALWAYS AS (LEAST(email_confirmed_at, phone_confirmed_at)) STORED,
  reauthentication_sent_at    timestamptz,
  banned_until                timestamptz,
  is_sso_user                 boolean NOT NULL DEFAULT false,
  is_anonymous                boolean NOT NULL DEFAULT false,
  created_at                  timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at                  timestamptz NOT NULL DEFAULT pg_catalog.now(),
  deleted_at                  timestamptz
);
CREATE UNIQUE INDEX users_email_key ON auth.users (email) WHERE email IS NOT NULL AND deleted_at IS NULL;
CREATE UNIQUE INDEX users_phone_key ON auth.users (phone) WHERE phone IS NOT NULL AND deleted_at IS NULL;
CREATE INDEX users_created_at_idx ON auth.users (created_at, id);
COMMENT ON TABLE auth.users IS 'Supabase-compatible users; one row per account';

CREATE TABLE auth.identities (
  id              uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  provider_id     text NOT NULL,
  user_id         uuid NOT NULL REFERENCES auth.users ON DELETE CASCADE,
  identity_data   jsonb NOT NULL DEFAULT '{}',
  provider        text NOT NULL,
  last_sign_in_at timestamptz,
  created_at      timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at      timestamptz NOT NULL DEFAULT pg_catalog.now(),
  email           text GENERATED ALWAYS AS (pg_catalog.lower(identity_data ->> 'email')) STORED,
  UNIQUE (provider_id, provider)
);
CREATE INDEX identities_user_id_idx ON auth.identities (user_id);
COMMENT ON TABLE auth.identities IS 'Sign-in identities of a user: email, phone, anonymous or an OAuth/OIDC provider';

CREATE TABLE auth.sessions (
  id           uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  user_id      uuid NOT NULL REFERENCES auth.users ON DELETE CASCADE,
  created_at   timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at   timestamptz NOT NULL DEFAULT pg_catalog.now(),
  factor_id    uuid,
  aal          text NOT NULL DEFAULT 'aal1' CHECK (aal IN ('aal1', 'aal2', 'aal3')),
  not_after    timestamptz,
  refreshed_at timestamptz,
  user_agent   text,
  ip           inet,
  tag          text
);
CREATE INDEX sessions_user_id_idx ON auth.sessions (user_id);

CREATE TABLE auth.mfa_amr_claims (
  id                    uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  session_id            uuid NOT NULL REFERENCES auth.sessions ON DELETE CASCADE,
  authentication_method text NOT NULL,
  created_at            timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at            timestamptz NOT NULL DEFAULT pg_catalog.now(),
  UNIQUE (session_id, authentication_method)
);

-- Refresh tokens are stored as SHA-256 hashes.  Each use revokes the token
-- and issues a child; presenting a revoked token after
-- refresh_token_reuse_interval seconds revokes the whole session.
CREATE TABLE auth.refresh_tokens (
  id          bigserial PRIMARY KEY,
  token_hash  text NOT NULL UNIQUE,
  user_id     uuid NOT NULL REFERENCES auth.users ON DELETE CASCADE,
  session_id  uuid NOT NULL REFERENCES auth.sessions ON DELETE CASCADE,
  parent      text,
  revoked     boolean NOT NULL DEFAULT false,
  created_at  timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at  timestamptz NOT NULL DEFAULT pg_catalog.now()
);
CREATE INDEX refresh_tokens_session_id_idx ON auth.refresh_tokens (session_id);

CREATE TABLE auth.mfa_factors (
  id                 uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  user_id            uuid NOT NULL REFERENCES auth.users ON DELETE CASCADE,
  friendly_name      text,
  factor_type        text NOT NULL CHECK (factor_type IN ('totp', 'phone', 'webauthn')),
  status             text NOT NULL DEFAULT 'unverified' CHECK (status IN ('unverified', 'verified')),
  secret             text CHECK (factor_type <> 'totp' OR secret IS NOT NULL),  -- base32 TOTP secret
  phone              text CHECK (factor_type <> 'phone' OR phone IS NOT NULL),  -- phone factors (E.164, no +)
  last_used_step     bigint,                   -- TOTP replay protection
  last_challenged_at timestamptz,
  created_at         timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at         timestamptz NOT NULL DEFAULT pg_catalog.now()
);
CREATE INDEX mfa_factors_user_id_idx ON auth.mfa_factors (user_id);
CREATE UNIQUE INDEX mfa_factors_name_key ON auth.mfa_factors (user_id, friendly_name)
  WHERE friendly_name IS NOT NULL AND friendly_name <> '';

CREATE TABLE auth.mfa_challenges (
  id          uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  factor_id   uuid NOT NULL REFERENCES auth.mfa_factors ON DELETE CASCADE,
  created_at  timestamptz NOT NULL DEFAULT pg_catalog.now(),
  verified_at timestamptz,
  ip_address  inet,
  attempts    int NOT NULL DEFAULT 0,
  otp_code    text,                         -- phone factors: SHA-256 of the texted code
  web_authn_session_data jsonb              -- WebAuthn factors: challenge, rp id, origins
);
CREATE INDEX mfa_challenges_factor_id_idx ON auth.mfa_challenges (factor_id);

-- The public key credential of a verified WebAuthn factor.  Credential IDs
-- are unique across all users (WebAuthn section 7.1 step 22).
CREATE TABLE auth.mfa_webauthn_credentials (
  factor_id          uuid PRIMARY KEY REFERENCES auth.mfa_factors ON DELETE CASCADE,
  credential_id      bytea NOT NULL UNIQUE,
  public_key         bytea NOT NULL,           -- DER SubjectPublicKeyInfo
  alg                int NOT NULL,             -- COSE algorithm: -7 ES256, -8 EdDSA, -257 RS256
  sign_count         bigint NOT NULL DEFAULT 0,
  aaguid             uuid,
  attestation_format text NOT NULL,
  attestation_type   text NOT NULL,            -- none, self or basic (never trust-anchored)
  transports         text[],
  backup_eligible    boolean NOT NULL DEFAULT false,
  backed_up          boolean NOT NULL DEFAULT false,
  user_verified      boolean NOT NULL DEFAULT false,
  created_at         timestamptz NOT NULL DEFAULT pg_catalog.now(),
  last_used_at       timestamptz
);

-- One-time tokens: a long link token (in e-mailed links, "token_hash" in
-- the API) and a short numeric OTP; only SHA-256 hashes are stored.
CREATE TABLE auth.one_time_tokens (
  id            uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  user_id       uuid NOT NULL REFERENCES auth.users ON DELETE CASCADE,
  token_type    text NOT NULL CHECK (token_type IN ('confirmation', 'invite', 'magiclink', 'recovery',
                                                   'email_change_current', 'email_change_new',
                                                   'reauthentication', 'sms', 'phone_change')),
  token_hash    text NOT NULL UNIQUE,
  otp_hash      text,
  relates_to    text NOT NULL,                 -- the e-mail address or phone number
  flow_state_id uuid,
  redirect_to   text,
  attempts      int NOT NULL DEFAULT 0,
  created_at    timestamptz NOT NULL DEFAULT pg_catalog.now(),
  expires_at    timestamptz NOT NULL
);
CREATE INDEX one_time_tokens_user_idx ON auth.one_time_tokens (user_id, token_type);
CREATE INDEX one_time_tokens_relates_to_idx ON auth.one_time_tokens (relates_to);

-- OAuth sign-in state (kind 'oauth', between /authorize and /callback) and
-- PKCE authorization codes (kind 'pkce', exchanged at /token?grant_type=pkce).
CREATE TABLE auth.flow_state (
  id                     uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  kind                   text NOT NULL CHECK (kind IN ('oauth', 'pkce')),
  user_id                uuid REFERENCES auth.users ON DELETE CASCADE,
  state_hash             text UNIQUE,
  auth_code_hash         text UNIQUE,
  code_challenge         text,
  code_challenge_method  text CHECK (code_challenge_method IN ('s256', 'plain')),
  provider_type          text,
  provider_access_token  text,
  provider_refresh_token text,
  provider_code_verifier text,
  nonce                  text,
  scopes                 text,
  redirect_to            text,
  link_user_id           uuid REFERENCES auth.users ON DELETE CASCADE,
  authentication_method  text,
  auth_code_issued_at    timestamptz,
  created_at             timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at             timestamptz NOT NULL DEFAULT pg_catalog.now()
);

CREATE TABLE auth.audit_log_entries (
  id         uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  payload    jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT pg_catalog.now(),
  ip_address varchar(64) NOT NULL DEFAULT ''
);
CREATE INDEX audit_log_entries_created_at_idx ON auth.audit_log_entries (created_at);

-- OAuth 2.0 / OpenID Connect providers; see auth.set_provider().
CREATE TABLE auth.providers (
  name              text PRIMARY KEY CHECK (name ~ '^[a-z0-9][a-z0-9_-]{0,63}$'
                                            AND name NOT IN ('email', 'phone', 'anonymous')),
  kind              text NOT NULL CHECK (kind IN ('github', 'google', 'oidc')),
  enabled           boolean NOT NULL DEFAULT true,
  client_id         text NOT NULL,
  client_secret     text NOT NULL,
  authorize_url     text NOT NULL,
  token_url         text NOT NULL,
  userinfo_url      text,
  issuer            text,
  scopes            text NOT NULL DEFAULT '',
  token_auth_method text NOT NULL DEFAULT 'client_secret_post'
                    CHECK (token_auth_method IN ('client_secret_post', 'client_secret_basic')),
  created_at        timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at        timestamptz NOT NULL DEFAULT pg_catalog.now()
);

-- Settings that differ from the defaults (auth.settings() shows all).
CREATE TABLE auth.config (
  key        text PRIMARY KEY,
  value      text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT pg_catalog.now()
);

-- E-mail template overrides (defaults: auth._template_default()).
CREATE TABLE auth.email_templates (
  name       text PRIMARY KEY CHECK (name IN ('confirmation', 'invite', 'magic_link', 'recovery',
                                              'email_change', 'reauthentication')),
  subject    text NOT NULL,
  body_html  text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT pg_catalog.now()
);

CREATE TABLE auth.email_outbox (
  id              bigserial PRIMARY KEY,
  user_id         uuid,
  template        text NOT NULL,
  to_email        text NOT NULL,
  subject         text NOT NULL,
  body_html       text,                        -- cleared once sent (it holds live tokens)
  body_text       text,
  status          text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent', 'failed')),
  attempts        int NOT NULL DEFAULT 0,
  last_error      text,
  message_id      text,
  created_at      timestamptz NOT NULL DEFAULT pg_catalog.now(),
  next_attempt_at timestamptz NOT NULL DEFAULT pg_catalog.now(),
  sent_at         timestamptz
);
CREATE INDEX email_outbox_pending_idx ON auth.email_outbox (next_attempt_at) WHERE status = 'pending';

-- Fixed-window request counters (per IP address or per account).
CREATE UNLOGGED TABLE auth.rate_limits (
  bucket       text NOT NULL,
  key          text NOT NULL,
  window_start timestamptz NOT NULL,
  hits         int NOT NULL,
  PRIMARY KEY (bucket, key)
);

SELECT pg_catalog.pg_extension_config_dump('auth.users', '');
SELECT pg_catalog.pg_extension_config_dump('auth.identities', '');
SELECT pg_catalog.pg_extension_config_dump('auth.sessions', '');
SELECT pg_catalog.pg_extension_config_dump('auth.mfa_amr_claims', '');
SELECT pg_catalog.pg_extension_config_dump('auth.refresh_tokens', '');
SELECT pg_catalog.pg_extension_config_dump('auth.refresh_tokens_id_seq', '');
SELECT pg_catalog.pg_extension_config_dump('auth.mfa_factors', '');
SELECT pg_catalog.pg_extension_config_dump('auth.mfa_challenges', '');
SELECT pg_catalog.pg_extension_config_dump('auth.mfa_webauthn_credentials', '');
SELECT pg_catalog.pg_extension_config_dump('auth.one_time_tokens', '');
SELECT pg_catalog.pg_extension_config_dump('auth.flow_state', '');
SELECT pg_catalog.pg_extension_config_dump('auth.audit_log_entries', '');
SELECT pg_catalog.pg_extension_config_dump('auth.providers', '');
SELECT pg_catalog.pg_extension_config_dump('auth.config', '');
SELECT pg_catalog.pg_extension_config_dump('auth.email_templates', '');
SELECT pg_catalog.pg_extension_config_dump('auth.email_outbox', '');
SELECT pg_catalog.pg_extension_config_dump('auth.email_outbox_id_seq', '');

CREATE TYPE auth.http_response AS (status int, headers jsonb, body jsonb);

-- ----------------------------------------------------------------
-- RLS helpers (what policies use; Supabase-compatible names)
-- ----------------------------------------------------------------

CREATE FUNCTION auth.jwt() RETURNS jsonb
LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT COALESCE(NULLIF(pg_catalog.current_setting('request.jwt.claims', true), ''), '{}')::jsonb
$$;
COMMENT ON FUNCTION auth.jwt() IS 'Claims of the request''s JWT (request.jwt.claims), {} without one';

CREATE FUNCTION auth.uid() RETURNS uuid
LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT NULLIF(COALESCE(NULLIF(pg_catalog.current_setting('request.jwt.claim.sub', true), ''),
                                    NULLIF(pg_catalog.current_setting('request.jwt.claims', true), '')::jsonb ->> 'sub'),
                           '')::uuid
$$;
COMMENT ON FUNCTION auth.uid() IS 'The user id ("sub" claim) of the request''s JWT, or NULL';

CREATE FUNCTION auth.role() RETURNS text
LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT NULLIF(COALESCE(NULLIF(pg_catalog.current_setting('request.jwt.claim.role', true), ''),
                                    NULLIF(pg_catalog.current_setting('request.jwt.claims', true), '')::jsonb ->> 'role'),
                           '')
$$;
COMMENT ON FUNCTION auth.role() IS 'The "role" claim of the request''s JWT, or NULL';

CREATE FUNCTION auth.email() RETURNS text
LANGUAGE sql STABLE PARALLEL SAFE AS $$
  SELECT NULLIF(COALESCE(NULLIF(pg_catalog.current_setting('request.jwt.claim.email', true), ''),
                                    NULLIF(pg_catalog.current_setting('request.jwt.claims', true), '')::jsonb ->> 'email'),
                           '')
$$;
COMMENT ON FUNCTION auth.email() IS 'The "email" claim of the request''s JWT, or NULL';

-- ----------------------------------------------------------------
-- Settings
-- ----------------------------------------------------------------

-- SAML 2.0 SSO settings (see the SAML section below)
CREATE FUNCTION auth._saml_config_defaults() RETURNS jsonb
LANGUAGE sql IMMUTABLE AS $$
SELECT '{
  "saml_enabled": "false",
  "saml_entity_id": "",
  "saml_allow_idp_initiated": "false",
  "saml_allow_sha1": "false",
  "saml_clock_skew": "60",
  "saml_max_response_size": "262144",
  "saml_relay_state_validity": "600",
  "saml_metadata_refresh": "86400",
  "saml_private_key": "",
  "saml_certificate": ""
}'::jsonb
$$;

-- was pg_auth built with SAML support (libxml2 + OpenSSL)?
CREATE FUNCTION auth._saml_available() RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_auth_saml_available'
LANGUAGE C IMMUTABLE;

CREATE FUNCTION auth._config_defaults() RETURNS jsonb
LANGUAGE sql IMMUTABLE AS $$
SELECT '{
  "site_url": "http://localhost:3000",
  "uri_allow_list": "",
  "api_external_url": "http://localhost:8432",
  "jwt_exp": "3600",
  "jwt_issuer": "",
  "require_apikey": "true",
  "admin_roles": "service_role",
  "disable_signup": "false",
  "external_email_enabled": "true",
  "external_phone_enabled": "false",
  "external_anonymous_users_enabled": "false",
  "mailer_autoconfirm": "false",
  "phone_autoconfirm": "false",
  "mailer_secure_email_change_enabled": "true",
  "secure_password_change": "false",
  "mailer_otp_exp": "3600",
  "mailer_otp_length": "6",
  "sms_otp_exp": "60",
  "sms_otp_length": "6",
  "sms_hook": "",
  "sms_template": "Your code is {{ .Code }}",
  "sms_provider": "",
  "sms_provider_url": "",
  "sms_twilio_account_sid": "",
  "sms_twilio_auth_token": "",
  "sms_twilio_message_service_sid": "",
  "sms_twilio_verify_service_sid": "",
  "sms_messagebird_access_key": "",
  "sms_messagebird_originator": "",
  "sms_vonage_api_key": "",
  "sms_vonage_api_secret": "",
  "sms_vonage_from": "",
  "sms_textlocal_api_key": "",
  "sms_textlocal_sender": "",
  "sms_webhook_url": "",
  "sms_webhook_secret": "",
  "rate_limit_sms_sent": "30",
  "smtp_url": "",
  "smtp_user": "",
  "smtp_pass": "",
  "smtp_tls": "try",
  "smtp_admin_email": "noreply@localhost",
  "smtp_sender_name": "",
  "smtp_max_frequency": "60",
  "password_min_length": "6",
  "password_required_characters": "",
  "refresh_token_rotation_enabled": "true",
  "refresh_token_reuse_interval": "10",
  "sessions_timebox": "0",
  "sessions_inactivity_timeout": "0",
  "mfa_max_enrolled_factors": "10",
  "mfa_totp_issuer": "",
  "mfa_challenge_expiry": "300",
  "mfa_phone_enroll_enabled": "false",
  "mfa_phone_verify_enabled": "false",
  "mfa_phone_template": "Your code is {{ .Code }}",
  "mfa_webauthn_enroll_enabled": "false",
  "mfa_webauthn_verify_enabled": "false",
  "mfa_webauthn_rp_id": "",
  "mfa_webauthn_rp_display_name": "",
  "mfa_webauthn_rp_origins": "",
  "mfa_webauthn_user_verification": "preferred",
  "mfa_webauthn_attestation": "none",
  "otp_max_attempts": "5",
  "flow_state_expiry": "600",
  "rate_limit_sign_in": "30",
  "rate_limit_token_refresh": "150",
  "rate_limit_verify": "30",
  "rate_limit_otp": "30",
  "rate_limit_anonymous": "30",
  "rate_limit_email_sent": "30",
  "password_max_failures": "10",
  "trust_forwarded_for": "false",
  "http_timeout_ms": "10000",
  "audit_log_disabled": "false"
}'::jsonb || auth._saml_config_defaults()
$$;

CREATE FUNCTION auth._cfg(p_key text) RETURNS text
LANGUAGE sql STABLE AS $$
  SELECT COALESCE((SELECT c.value FROM auth.config c WHERE c.key = p_key),
                  auth._config_defaults() ->> p_key)
$$;

CREATE FUNCTION auth._cfg_bool(p_key text) RETURNS boolean
LANGUAGE sql STABLE AS $$ SELECT COALESCE(auth._cfg(p_key), 'false')::boolean $$;

CREATE FUNCTION auth._cfg_int(p_key text) RETURNS int
LANGUAGE sql STABLE AS $$ SELECT COALESCE(NULLIF(auth._cfg(p_key), ''), '0')::int $$;

-- Secrets: shown masked by auth.settings()
CREATE FUNCTION auth._is_secret_setting(p_key text) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
  SELECT p_key IN ('smtp_pass', 'sms_twilio_auth_token', 'sms_messagebird_access_key', 'sms_vonage_api_secret',
                   'sms_textlocal_api_key', 'sms_webhook_secret', 'saml_private_key')
$$;

-- Value checks of the SMS provider and MFA settings (raises on bad values)
CREATE FUNCTION auth._check_mfa_sms_setting(p_key text, p_value text) RETURNS void
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF p_key = 'sms_provider' AND p_value NOT IN ('', 'hook', 'twilio', 'twilio_verify', 'messagebird', 'vonage',
                                                'textlocal', 'webhook') THEN
    RAISE EXCEPTION 'sms_provider must be one of hook, twilio, twilio_verify, messagebird, vonage, textlocal, webhook';
  END IF;
  IF p_key IN ('sms_provider_url', 'sms_webhook_url') AND p_value <> ''
     AND p_value !~ '^https?://[^/?#\s@\\]+(/[^\s\\#]*)?$' THEN
    RAISE EXCEPTION 'setting "%" must be an http(s) URL', p_key;
  END IF;
  IF p_key = 'sms_webhook_secret' AND p_value <> '' AND p_value !~ '^(v1,)?(whsec_)?[A-Za-z0-9+/]+=*$' THEN
    RAISE EXCEPTION 'sms_webhook_secret must be a base64 key, optionally prefixed with v1,whsec_';
  END IF;
  IF p_key = 'mfa_webauthn_user_verification' AND p_value NOT IN ('required', 'preferred', 'discouraged') THEN
    RAISE EXCEPTION 'mfa_webauthn_user_verification must be required, preferred or discouraged';
  END IF;
  IF p_key = 'mfa_webauthn_attestation' AND p_value NOT IN ('none', 'indirect', 'direct') THEN
    RAISE EXCEPTION 'mfa_webauthn_attestation must be none, indirect or direct';
  END IF;
  IF p_key = 'mfa_webauthn_rp_id' AND p_value <> ''
     AND p_value !~ '^[a-z0-9]([a-z0-9-]{0,62})(\.[a-z0-9]([a-z0-9-]{0,62}))*$' THEN
    RAISE EXCEPTION 'mfa_webauthn_rp_id must be a lower-case domain name (no scheme or port)';
  END IF;
  IF p_key = 'mfa_webauthn_rp_origins' AND p_value <> '' AND EXISTS (
       SELECT 1 FROM pg_catalog.regexp_split_to_table(p_value, '\s*,\s*') o
       WHERE o !~ '^https?://[a-z0-9.-]+(:[0-9]{1,5})?$') THEN
    RAISE EXCEPTION 'mfa_webauthn_rp_origins must be a comma-separated list of origins (scheme://host[:port])';
  END IF;
END $$;

-- configure(key, value): set a setting (NULL value: back to the default)
CREATE FUNCTION auth.configure(p_key text, p_value text) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  kind text;
BEGIN
  IF NOT (auth._config_defaults() ? p_key) THEN
    RAISE EXCEPTION 'unknown pg_auth setting "%"', p_key
      USING HINT = 'SELECT * FROM auth.settings() lists them.';
  END IF;
  IF p_value IS NULL THEN
    DELETE FROM auth.config WHERE key = p_key;
    RETURN;
  END IF;
  -- type check against the default
  kind := CASE WHEN auth._config_defaults() ->> p_key IN ('true', 'false') THEN 'bool'
               WHEN auth._config_defaults() ->> p_key ~ '^[0-9]+$' THEN 'int' ELSE 'text' END;
  IF kind = 'bool' THEN
    PERFORM p_value::boolean;
  ELSIF kind = 'int' THEN
    IF p_value !~ '^[0-9]+$' THEN
      RAISE EXCEPTION 'setting "%" must be a non-negative integer', p_key;
    END IF;
  END IF;
  IF p_key IN ('site_url', 'api_external_url') AND p_value !~ '^https?://[^/?#\s@\\]+(/[^\s\\?#]*)?$' THEN
    RAISE EXCEPTION 'setting "%" must be an http(s) URL', p_key;
  END IF;
  IF p_key = 'smtp_url' AND p_value <> '' AND p_value !~* '^smtps?://' THEN
    RAISE EXCEPTION 'smtp_url must start with smtp:// or smtps://';
  END IF;
  IF p_key = 'smtp_tls' AND p_value NOT IN ('require', 'try', 'off') THEN
    RAISE EXCEPTION 'smtp_tls must be require, try or off';
  END IF;
  IF p_key = 'sms_hook' AND p_value <> '' AND pg_catalog.to_regprocedure(p_value || '(text,text,text)') IS NULL THEN
    RAISE EXCEPTION 'sms_hook must name a function (phone text, otp text, kind text)';
  END IF;
  PERFORM auth._check_mfa_sms_setting(p_key, p_value);
  INSERT INTO auth.config (key, value) VALUES (p_key, p_value)
  ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = pg_catalog.now();
END $$;
COMMENT ON FUNCTION auth.configure(text, text) IS
'Set a pg_auth setting (NULL resets it to the default); see auth.settings()';

-- settings(): every setting with its effective value (secrets masked)
CREATE FUNCTION auth.settings(OUT key text, OUT value text, OUT is_default boolean)
RETURNS SETOF record
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT d.key,
         CASE WHEN auth._is_secret_setting(d.key) AND COALESCE(c.value, '') <> '' THEN '********' ELSE COALESCE(c.value, d.value) END,
         c.key IS NULL
  FROM pg_catalog.jsonb_each_text(auth._config_defaults()) d
  LEFT JOIN auth.config c ON c.key = d.key
  ORDER BY d.key
$$;

-- ----------------------------------------------------------------
-- Encoding and crypto helpers
-- ----------------------------------------------------------------

CREATE FUNCTION auth._b64url(p bytea) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT pg_catalog.translate(pg_catalog.rtrim(pg_catalog.encode(p, 'base64'), '='), E'+/\n', '-_')
$$;

CREATE FUNCTION auth._b64url_decode(p text) RETURNS bytea
LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT pg_catalog.decode(pg_catalog.rpad(pg_catalog.translate(p, '-_', '+/'),
                                           ((pg_catalog.length(p) + 3) / 4) * 4, '='), 'base64')
$$;

CREATE FUNCTION auth._random_token(p_bytes int) RETURNS text
LANGUAGE sql VOLATILE AS $$ SELECT auth._b64url(@extschema:pgcrypto@.gen_random_bytes(p_bytes)) $$;

CREATE FUNCTION auth._sha256(p text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
  SELECT pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(p, 'UTF8')), 'hex')
$$;

-- Timing-safe comparison: compare HMACs under a fresh random key, so the
-- time taken says nothing about how much of a secret matched.
CREATE FUNCTION auth._secure_eq(a text, b text) RETURNS boolean
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  k bytea := @extschema:pgcrypto@.gen_random_bytes(32);
BEGIN
  IF a IS NULL OR b IS NULL THEN
    RETURN false;
  END IF;
  RETURN @extschema:pgcrypto@.hmac(pg_catalog.convert_to(a, 'UTF8'), k, 'sha256')
       = @extschema:pgcrypto@.hmac(pg_catalog.convert_to(b, 'UTF8'), k, 'sha256');
END $$;

-- A random decimal code of p_len digits (CSPRNG)
CREATE FUNCTION auth._random_digits(p_len int) RETURNS text
LANGUAGE sql VOLATILE AS $$
  SELECT pg_catalog.lpad((('x' || pg_catalog.encode(@extschema:pgcrypto@.gen_random_bytes(7), 'hex'))::bit(56)::bigint
                          % (10::numeric ^ p_len)::bigint)::text, p_len, '0')
$$;

-- RFC 4648 base32 (TOTP secrets)
CREATE FUNCTION auth._base32_encode(p bytea) RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
  alphabet constant text := 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
  bits bigint := 0;
  nbits int := 0;
  out text := '';
BEGIN
  FOR i IN 0 .. pg_catalog.length(p) - 1 LOOP
    bits := (bits << 8) | pg_catalog.get_byte(p, i);
    nbits := nbits + 8;
    WHILE nbits >= 5 LOOP
      out := out || pg_catalog.substr(alphabet, ((bits >> (nbits - 5)) & 31)::int + 1, 1);
      nbits := nbits - 5;
    END LOOP;
    bits := bits & ((1::bigint << nbits) - 1);
  END LOOP;
  IF nbits > 0 THEN
    out := out || pg_catalog.substr(alphabet, ((bits << (5 - nbits)) & 31)::int + 1, 1);
  END IF;
  RETURN out;
END $$;

CREATE FUNCTION auth._base32_decode(p text) RETURNS bytea
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
  alphabet constant text := 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
  s text := pg_catalog.upper(pg_catalog.replace(pg_catalog.rtrim(p, '='), ' ', ''));
  bits bigint := 0;
  nbits int := 0;
  v int;
  out bytea := ''::bytea;
BEGIN
  FOR i IN 1 .. pg_catalog.length(s) LOOP
    v := pg_catalog.strpos(alphabet, pg_catalog.substr(s, i, 1)) - 1;
    IF v < 0 THEN
      RAISE EXCEPTION 'invalid base32';
    END IF;
    bits := (bits << 5) | v;
    nbits := nbits + 5;
    IF nbits >= 8 THEN
      out := out || pg_catalog.set_byte('\x00'::bytea, 0, ((bits >> (nbits - 8)) & 255)::int);
      nbits := nbits - 8;
      bits := bits & ((1::bigint << nbits) - 1);
    END IF;
  END LOOP;
  RETURN out;
END $$;

-- HOTP (RFC 4226) with HMAC-SHA1; TOTP (RFC 6238) uses counter = unix time / 30
CREATE FUNCTION auth._hotp(p_key bytea, p_counter bigint, p_digits int DEFAULT 6) RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
  h bytea := @extschema:pgcrypto@.hmac(pg_catalog.int8send(p_counter), p_key, 'sha1');
  o int := pg_catalog.get_byte(h, 19) & 15;
  bin bigint;
BEGIN
  bin := ((pg_catalog.get_byte(h, o) & 127)::bigint << 24)
       | (pg_catalog.get_byte(h, o + 1)::bigint << 16)
       | (pg_catalog.get_byte(h, o + 2)::bigint << 8)
       | pg_catalog.get_byte(h, o + 3)::bigint;
  RETURN pg_catalog.lpad((bin % (10::numeric ^ p_digits)::bigint)::text, p_digits, '0');
END $$;

CREATE FUNCTION auth._urlencode(p text) RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
  b bytea := pg_catalog.convert_to(p, 'UTF8');
  out text := '';
  c int;
BEGIN
  FOR i IN 0 .. pg_catalog.length(b) - 1 LOOP
    c := pg_catalog.get_byte(b, i);
    IF (c BETWEEN 48 AND 57) OR (c BETWEEN 65 AND 90) OR (c BETWEEN 97 AND 122) OR c IN (45, 46, 95, 126) THEN
      out := out || pg_catalog.chr(c);
    ELSE
      out := out || '%' || pg_catalog.upper(pg_catalog.lpad(pg_catalog.to_hex(c), 2, '0'));
    END IF;
  END LOOP;
  RETURN out;
END $$;

-- {"a": "x", "b": 1} -> a=x&b=1 (NULL members are skipped)
CREATE FUNCTION auth._form(p jsonb) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT COALESCE(pg_catalog.string_agg(auth._urlencode(e.key) || '=' || auth._urlencode(e.value), '&' ORDER BY e.ord), '')
  FROM pg_catalog.jsonb_each_text(p) WITH ORDINALITY AS e(key, value, ord)
  WHERE e.value IS NOT NULL
$$;

-- url + ?query (or &query)
CREATE FUNCTION auth._url_with_query(p_url text, p jsonb) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT pg_catalog.split_part(p_url, '#', 1)
         || CASE WHEN pg_catalog.strpos(pg_catalog.split_part(p_url, '#', 1), '?') > 0 THEN '&' ELSE '?' END
         || auth._form(p)
$$;

-- url (without its fragment) + #fragment
CREATE FUNCTION auth._url_with_fragment(p_url text, p jsonb) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT pg_catalog.split_part(p_url, '#', 1) || '#' || auth._form(p)
$$;

CREATE FUNCTION auth._html_escape(p text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(
           COALESCE(p, ''), '&', '&amp;'), '<', '&lt;'), '>', '&gt;'), '"', '&quot;'), '''', '&#39;')
$$;

CREATE FUNCTION auth._strip_nulls(p jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE AS $$
  SELECT COALESCE(pg_catalog.jsonb_object_agg(e.key, e.value), '{}')
  FROM pg_catalog.jsonb_each(p) e WHERE pg_catalog.jsonb_typeof(e.value) <> 'null'
$$;

CREATE FUNCTION auth._epoch(p timestamptz) RETURNS bigint
LANGUAGE sql IMMUTABLE AS $$ SELECT pg_catalog.floor(EXTRACT(epoch FROM p))::bigint $$;

CREATE FUNCTION auth._inet(p text) RETURNS inet
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RETURN p::inet;
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END $$;

-- Go-style durations as used by the admin API's ban_duration: "24h", "1h30m", "90s"
CREATE FUNCTION auth._parse_duration(p text) RETURNS interval
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  m text[];
  total numeric := 0;
BEGIN
  IF p IS NULL OR p !~ '^([0-9]+(\.[0-9]+)?(ns|us|µs|ms|s|m|h))+$' THEN
    PERFORM auth._raise(400, 'validation_failed', 'invalid format for ban duration: ' || COALESCE(p, ''));
  END IF;
  FOR m IN SELECT pg_catalog.regexp_matches(p, '([0-9]+(?:\.[0-9]+)?)(ns|us|µs|ms|s|m|h)', 'g') LOOP
    total := total + m[1]::numeric * CASE m[2] WHEN 'h' THEN 3600 WHEN 'm' THEN 60 WHEN 's' THEN 1
                                              WHEN 'ms' THEN 0.001 ELSE 0.000001 END;
  END LOOP;
  RETURN pg_catalog.make_interval(secs => total::double precision);
END $$;

-- ----------------------------------------------------------------
-- Responses and errors
-- ----------------------------------------------------------------

-- Abort the current request with an API error (the dispatcher rolls back
-- the handler's work and answers {"code", "error_code", "msg"}).
CREATE FUNCTION auth._raise(p_status int, p_code text, p_msg text, p_extra jsonb DEFAULT NULL) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION USING ERRCODE = 'AUTHE', MESSAGE = p_msg,
    DETAIL = pg_catalog.jsonb_build_object('status', p_status, 'error_code', p_code, 'extra', p_extra)::text;
END $$;

CREATE FUNCTION auth._err(p_status int, p_code text, p_msg text, p_extra jsonb DEFAULT NULL)
RETURNS auth.http_response
LANGUAGE sql IMMUTABLE AS $$
  SELECT ROW(p_status, '{}'::jsonb,
             pg_catalog.jsonb_build_object('code', p_status, 'error_code', p_code, 'msg', p_msg)
             || COALESCE(p_extra, '{}'))::auth.http_response
$$;

CREATE FUNCTION auth._ok(p_body jsonb, p_status int DEFAULT 200, p_headers jsonb DEFAULT '{}')
RETURNS auth.http_response
LANGUAGE sql IMMUTABLE AS $$ SELECT ROW(p_status, p_headers, p_body)::auth.http_response $$;

CREATE FUNCTION auth._redirect(p_url text, p_status int DEFAULT 303) RETURNS auth.http_response
LANGUAGE sql IMMUTABLE AS $$
  SELECT ROW(p_status, pg_catalog.jsonb_build_object('Location', p_url), NULL::jsonb)::auth.http_response
$$;

-- ----------------------------------------------------------------
-- URLs: issuer, redirect allow-list
-- ----------------------------------------------------------------

CREATE FUNCTION auth._api_url() RETURNS text
LANGUAGE sql STABLE AS $$ SELECT pg_catalog.rtrim(auth._cfg('api_external_url'), '/') || '/auth/v1' $$;

CREATE FUNCTION auth._issuer() RETURNS text
LANGUAGE sql STABLE AS $$ SELECT COALESCE(NULLIF(auth._cfg('jwt_issuer'), ''), auth._api_url()) $$;

-- scheme://authority, lower-cased, of a well-formed absolute URL (no
-- userinfo, backslashes or whitespace), else NULL
CREATE FUNCTION auth._url_origin(p text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT pg_catalog.lower(m[1])
  FROM pg_catalog.regexp_match(p, '^([a-zA-Z][a-zA-Z0-9+.-]*://[^/?#\s@\\]+)([/?#][^\s\\]*)?$') AS m
$$;

-- Is p_url an allowed redirect target?  The site URL's origin, or an
-- entry of uri_allow_list (comma-separated): an exact URL, a URL prefix
-- ending at a path/query boundary, or a glob (* = one path/host segment,
-- ** = anything).
CREATE FUNCTION auth._redirect_allowed(p_url text) RETURNS boolean
LANGUAGE plpgsql STABLE AS $$
DECLARE
  origin text := auth._url_origin(p_url);
  pat text;
  re text;
BEGIN
  IF origin IS NULL THEN
    RETURN false;
  END IF;
  IF origin = auth._url_origin(auth._cfg('site_url')) THEN
    RETURN true;
  END IF;
  FOREACH pat IN ARRAY pg_catalog.string_to_array(auth._cfg('uri_allow_list'), ',') LOOP
    pat := pg_catalog.btrim(pat);
    CONTINUE WHEN pat = '';
    IF pg_catalog.strpos(pat, '*') > 0 THEN
      re := pg_catalog.regexp_replace(pat, '([.+?^${}()|\[\]\\])', '\\\1', 'g');
      re := pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(re, '**', E'\x01'), '*', '[^/.?#]*'), E'\x01', '.*');
      IF p_url ~ ('^' || re || '$') THEN
        RETURN true;
      END IF;
    ELSIF p_url = pat
       OR (pg_catalog.starts_with(p_url, pat) AND auth._url_origin(pat) = origin
           AND (pg_catalog.right(pat, 1) IN ('/', '?', '#')
                OR pg_catalog.substr(p_url, pg_catalog.length(pat) + 1, 1) IN ('/', '?', '#'))) THEN
      RETURN true;
    END IF;
  END LOOP;
  RETURN false;
END $$;

-- The redirect target to use: the requested URL when allowed, else the site URL.
CREATE FUNCTION auth._redirect_target(p_requested text) RETURNS text
LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN p_requested IS NOT NULL AND p_requested <> '' AND auth._redirect_allowed(p_requested)
              THEN p_requested ELSE auth._cfg('site_url') END
$$;

-- ----------------------------------------------------------------
-- Rate limits (fixed windows)
-- ----------------------------------------------------------------

-- Count a hit; false when the bucket is over p_max for this window.
CREATE FUNCTION auth._rate_hit(p_bucket text, p_key text, p_max int, p_window_s int) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
  n int;
BEGIN
  IF p_max IS NULL OR p_max <= 0 OR p_key IS NULL THEN
    RETURN true;
  END IF;
  INSERT INTO auth.rate_limits AS r (bucket, key, window_start, hits)
  VALUES (p_bucket, p_key, pg_catalog.now(), 1)
  ON CONFLICT (bucket, key) DO UPDATE
    SET hits = CASE WHEN r.window_start > pg_catalog.now() - pg_catalog.make_interval(secs => p_window_s)
                    THEN r.hits + 1 ELSE 1 END,
        window_start = CASE WHEN r.window_start > pg_catalog.now() - pg_catalog.make_interval(secs => p_window_s)
                            THEN r.window_start ELSE pg_catalog.now() END
  RETURNING hits INTO n;
  RETURN n <= p_max;
END $$;

-- Is the bucket below p_max (without counting)?
CREATE FUNCTION auth._rate_peek(p_bucket text, p_key text, p_max int, p_window_s int) RETURNS boolean
LANGUAGE sql STABLE AS $$
  SELECT p_max IS NULL OR p_max <= 0 OR NOT EXISTS (
    SELECT 1 FROM auth.rate_limits r
    WHERE r.bucket = p_bucket AND r.key = p_key AND r.hits >= p_max
      AND r.window_start > pg_catalog.now() - pg_catalog.make_interval(secs => p_window_s))
$$;

-- ----------------------------------------------------------------
-- Audit log
-- ----------------------------------------------------------------

CREATE FUNCTION auth._audit(p_action text, p_user auth.users, p_req jsonb, p_traits jsonb DEFAULT NULL) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  IF auth._cfg_bool('audit_log_disabled') THEN
    RETURN;
  END IF;
  INSERT INTO auth.audit_log_entries (payload, ip_address)
  VALUES (auth._strip_nulls(pg_catalog.jsonb_build_object(
            'action', p_action,
            'actor_id', p_user.id,
            'actor_username', COALESCE(p_user.email, p_user.phone),
            'actor_via_sso', false,
            'log_type', CASE WHEN p_action IN ('login', 'logout', 'token_refreshed', 'token_revoked', 'login_failed')
                             THEN 'token' WHEN p_action LIKE 'user_%' THEN 'user' ELSE 'account' END,
            'traits', p_traits)),
          COALESCE(p_req ->> 'ip', ''));
END $$;

-- ----------------------------------------------------------------
-- JSON shapes of users, identities and factors (as the clients expect)
-- ----------------------------------------------------------------

CREATE FUNCTION auth._identity_json(i auth.identities) RETURNS jsonb
LANGUAGE sql STABLE AS $$
  SELECT auth._strip_nulls(pg_catalog.jsonb_build_object(
    'identity_id', i.id, 'id', i.provider_id, 'user_id', i.user_id, 'identity_data', i.identity_data,
    'provider', i.provider, 'last_sign_in_at', i.last_sign_in_at, 'created_at', i.created_at,
    'updated_at', i.updated_at, 'email', i.email))
$$;

CREATE FUNCTION auth._factor_json(f auth.mfa_factors) RETURNS jsonb
LANGUAGE sql STABLE AS $$
  SELECT pg_catalog.jsonb_build_object(
    'id', f.id, 'friendly_name', COALESCE(f.friendly_name, ''), 'factor_type', f.factor_type,
    'status', f.status, 'created_at', f.created_at, 'updated_at', f.updated_at)
    || CASE WHEN f.phone IS NOT NULL THEN pg_catalog.jsonb_build_object('phone', '+' || f.phone) ELSE '{}' END
    || CASE WHEN f.last_challenged_at IS NOT NULL
            THEN pg_catalog.jsonb_build_object('last_challenged_at', f.last_challenged_at) ELSE '{}' END
$$;

CREATE FUNCTION auth._user_json(u auth.users) RETURNS jsonb
LANGUAGE sql STABLE AS $$
  SELECT auth._strip_nulls(pg_catalog.jsonb_build_object(
    'id', u.id, 'aud', u.aud, 'role', u.role, 'email', u.email,
    'email_confirmed_at', u.email_confirmed_at, 'phone', COALESCE(u.phone, ''),
    'phone_confirmed_at', u.phone_confirmed_at, 'confirmation_sent_at', u.confirmation_sent_at,
    'confirmed_at', u.confirmed_at, 'recovery_sent_at', u.recovery_sent_at,
    'new_email', u.email_change, 'email_change_sent_at', u.email_change_sent_at,
    'new_phone', u.phone_change, 'phone_change_sent_at', u.phone_change_sent_at,
    'reauthentication_sent_at', u.reauthentication_sent_at, 'invited_at', u.invited_at,
    'last_sign_in_at', u.last_sign_in_at,
    'app_metadata', u.raw_app_meta_data, 'user_metadata', u.raw_user_meta_data,
    'identities', (SELECT COALESCE(pg_catalog.jsonb_agg(auth._identity_json(i) ORDER BY i.created_at), '[]')
                   FROM auth.identities i WHERE i.user_id = u.id),
    'factors', (SELECT pg_catalog.jsonb_agg(auth._factor_json(f) ORDER BY f.created_at)
                FROM auth.mfa_factors f WHERE f.user_id = u.id),
    'created_at', u.created_at, 'updated_at', u.updated_at, 'is_anonymous', u.is_anonymous,
    'is_sso_user', CASE WHEN u.is_sso_user THEN true END,
    'banned_until', u.banned_until, 'deleted_at', u.deleted_at))
$$;

CREATE FUNCTION auth._get_user(p_id uuid) RETURNS auth.users
LANGUAGE sql STABLE AS $$ SELECT * FROM auth.users WHERE id = p_id $$;

-- ----------------------------------------------------------------
-- Validation
-- ----------------------------------------------------------------

CREATE FUNCTION auth._norm_email(p text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  e text := pg_catalog.lower(pg_catalog.btrim(p));
BEGIN
  IF e IS NULL OR e = '' THEN
    RETURN NULL;
  END IF;
  IF pg_catalog.length(e) > 255 OR e !~ '^[^@\s<>(),;:"\[\]\\]+@[^@\s<>(),;:"\[\]\\]+\.[^@\s<>(),;:"\[\]\\.]+$' THEN
    PERFORM auth._raise(400, 'email_address_invalid', 'Unable to validate email address: invalid format');
  END IF;
  RETURN e;
END $$;

-- E.164 phone number without the leading +
CREATE FUNCTION auth._norm_phone(p text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  d text := pg_catalog.regexp_replace(pg_catalog.btrim(COALESCE(p, '')), '[\s().-]', '', 'g');
BEGIN
  IF d = '' THEN
    RETURN NULL;
  END IF;
  d := pg_catalog.ltrim(d, '+');
  IF d !~ '^[1-9][0-9]{7,14}$' THEN
    PERFORM auth._raise(400, 'validation_failed', 'Invalid phone number format (E.164 required)');
  END IF;
  RETURN d;
END $$;

CREATE FUNCTION auth._check_password(p text) RETURNS void
LANGUAGE plpgsql STABLE AS $$
DECLARE
  minlen int := auth._cfg_int('password_min_length');
  req text := auth._cfg('password_required_characters');
  reasons text[] := '{}';
  msg text;
BEGIN
  IF p IS NULL OR p = '' THEN
    PERFORM auth._raise(422, 'validation_failed', 'Password is required');
  END IF;
  IF pg_catalog.octet_length(p) > 72 THEN
    PERFORM auth._raise(422, 'validation_failed', 'Password cannot be longer than 72 characters');
  END IF;
  IF pg_catalog.length(p) < minlen THEN
    reasons := reasons || 'length'::text;
    msg := pg_catalog.format('Password should be at least %s characters.', minlen);
  END IF;
  IF (req ~ 'lower' AND p !~ '[a-z]') OR (req ~ 'upper' AND p !~ '[A-Z]')
     OR (req ~ 'digit' AND p !~ '[0-9]') OR (req ~ 'symbol' AND p !~ '[^a-zA-Z0-9]') THEN
    reasons := reasons || 'characters'::text;
    msg := COALESCE(msg || ' ', '') || 'Password should contain: ' || req || '.';
  END IF;
  IF pg_catalog.cardinality(reasons) > 0 THEN
    PERFORM auth._raise(422, 'weak_password', msg,
      pg_catalog.jsonb_build_object('weak_password',
        pg_catalog.jsonb_build_object('reasons', pg_catalog.to_jsonb(reasons), 'message', msg)));
  END IF;
END $$;

CREATE FUNCTION auth._hash_password(p text) RETURNS text
LANGUAGE sql VOLATILE AS $$
  SELECT @extschema:pgcrypto@.crypt(p, @extschema:pgcrypto@.gen_salt('bf', 10))
$$;

-- bcrypt check; without a stored hash a dummy hash is checked anyway, so
-- the time taken does not tell whether the account exists.
CREATE FUNCTION auth._password_ok(p_hash text, p text) RETURNS boolean
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  h text := COALESCE(p_hash, '$2a$10$0000000000000000000000000000000000000000000000000000.');
  ok boolean;
BEGIN
  IF p IS NULL THEN
    RETURN false;
  END IF;
  ok := @extschema:pgcrypto@.crypt(p, h) = h;
  RETURN ok AND p_hash IS NOT NULL;
EXCEPTION WHEN OTHERS THEN
  RETURN false;
END $$;

-- A role users may be given: listed in pg_restapi.jwt_roles, existing, not a superuser.
CREATE FUNCTION auth._check_role(p_role text) RETURNS void
LANGUAGE plpgsql STABLE AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = p_role AND NOT rolsuper)
     OR NOT (p_role = ANY (pg_catalog.string_to_array(pg_catalog.replace(
               COALESCE(pg_catalog.current_setting('pg_restapi.jwt_roles', true), ''), ' ', ''), ','))) THEN
    PERFORM auth._raise(400, 'validation_failed',
      pg_catalog.format('role "%s" must be an existing non-superuser role listed in pg_restapi.jwt_roles', p_role));
  END IF;
END $$;

-- ----------------------------------------------------------------
-- Users
-- ----------------------------------------------------------------

CREATE FUNCTION auth._add_provider(p_meta jsonb, p_provider text) RETURNS jsonb
LANGUAGE sql IMMUTABLE AS $$
  SELECT p_meta
    || pg_catalog.jsonb_build_object('provider', COALESCE(p_meta ->> 'provider', p_provider))
    || pg_catalog.jsonb_build_object('providers',
         (SELECT COALESCE(pg_catalog.jsonb_agg(DISTINCT x), '[]')
          FROM (SELECT pg_catalog.jsonb_array_elements_text(COALESCE(p_meta -> 'providers', '[]')) AS x
                UNION SELECT p_provider) s))
$$;

-- Insert a user with its email/phone/anonymous identity.
CREATE FUNCTION auth._create_user(p_email text, p_phone text, p_password_hash text, p_user_meta jsonb,
                                  p_app_meta jsonb, p_provider text, p_email_confirmed boolean,
                                  p_phone_confirmed boolean, p_anonymous boolean DEFAULT false,
                                  p_id uuid DEFAULT NULL, p_role text DEFAULT NULL)
RETURNS auth.users
LANGUAGE plpgsql AS $$
DECLARE
  u auth.users;
  meta jsonb := COALESCE(p_user_meta, '{}');
BEGIN
  IF pg_catalog.jsonb_typeof(meta) <> 'object' OR pg_catalog.jsonb_typeof(COALESCE(p_app_meta, '{}')) <> 'object' THEN
    PERFORM auth._raise(400, 'validation_failed', 'metadata must be a JSON object');
  END IF;
  IF p_email IS NOT NULL AND EXISTS (SELECT 1 FROM auth.users WHERE email = p_email AND deleted_at IS NULL) THEN
    PERFORM auth._raise(422, 'email_exists', 'A user with this email address has already been registered');
  END IF;
  IF p_phone IS NOT NULL AND EXISTS (SELECT 1 FROM auth.users WHERE phone = p_phone AND deleted_at IS NULL) THEN
    PERFORM auth._raise(422, 'phone_exists', 'A user with this phone number has already been registered');
  END IF;
  INSERT INTO auth.users (id, email, phone, encrypted_password, raw_user_meta_data, raw_app_meta_data,
                          email_confirmed_at, phone_confirmed_at, is_anonymous, role)
  VALUES (COALESCE(p_id, pg_catalog.gen_random_uuid()), p_email, p_phone, p_password_hash, meta,
          auth._add_provider(COALESCE(p_app_meta, '{}') - 'provider' - 'providers', p_provider),
          CASE WHEN p_email_confirmed AND p_email IS NOT NULL THEN pg_catalog.now() END,
          CASE WHEN p_phone_confirmed AND p_phone IS NOT NULL THEN pg_catalog.now() END,
          p_anonymous, COALESCE(p_role, 'authenticated'))
  RETURNING * INTO u;
  IF p_provider IN ('email', 'phone') THEN
    INSERT INTO auth.identities (provider_id, user_id, identity_data, provider)
    VALUES (u.id::text, u.id,
            auth._strip_nulls(meta || pg_catalog.jsonb_build_object('sub', u.id::text,
                                                 'email', u.email, 'email_verified', u.email_confirmed_at IS NOT NULL,
                                                 'phone', u.phone, 'phone_verified', u.phone_confirmed_at IS NOT NULL)),
            p_provider);
  END IF;
  RETURN u;
END $$;

-- The email identity follows the user's email address.
CREATE FUNCTION auth._sync_email_identity(p_user auth.users) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  IF p_user.email IS NULL THEN
    RETURN;
  END IF;
  UPDATE auth.identities
     SET identity_data = identity_data || pg_catalog.jsonb_build_object(
           'email', p_user.email, 'email_verified', p_user.email_confirmed_at IS NOT NULL),
         updated_at = pg_catalog.now()
   WHERE user_id = p_user.id AND provider = 'email';
  IF NOT FOUND THEN
    INSERT INTO auth.identities (provider_id, user_id, identity_data, provider)
    VALUES (p_user.id::text, p_user.id,
            pg_catalog.jsonb_build_object('sub', p_user.id::text, 'email', p_user.email,
                                          'email_verified', p_user.email_confirmed_at IS NOT NULL,
                                          'phone_verified', false),
            'email')
    ON CONFLICT (provider_id, provider) DO NOTHING;
    UPDATE auth.users SET raw_app_meta_data = auth._add_provider(raw_app_meta_data, 'email')
     WHERE id = p_user.id;
  END IF;
END $$;

-- ----------------------------------------------------------------
-- Sessions and tokens
-- ----------------------------------------------------------------

CREATE FUNCTION auth._access_token(p_user auth.users, p_session auth.sessions) RETURNS jsonb
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  iat bigint := auth._epoch(pg_catalog.now());
  exp bigint := iat + auth._cfg_int('jwt_exp');
  amr jsonb;
BEGIN
  IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = p_user.role AND rolsuper) THEN
    PERFORM auth._raise(403, 'not_admin', 'refusing to issue a token for a superuser role');
  END IF;
  IF p_session.not_after IS NOT NULL THEN
    exp := LEAST(exp, auth._epoch(p_session.not_after));
  END IF;
  SELECT COALESCE(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
           'method', c.authentication_method, 'timestamp', auth._epoch(c.created_at))
           ORDER BY c.created_at DESC), '[]')
    INTO amr FROM auth.mfa_amr_claims c WHERE c.session_id = p_session.id;
  RETURN pg_catalog.jsonb_build_object(
    'token', @extschema:pg_restapi@.pg_restapi_jwt_sign(pg_catalog.jsonb_build_object(
       'aud', p_user.aud, 'exp', exp, 'iat', iat, 'iss', auth._issuer(), 'sub', p_user.id,
       'email', COALESCE(p_user.email, ''), 'phone', COALESCE(p_user.phone, ''),
       'app_metadata', p_user.raw_app_meta_data, 'user_metadata', p_user.raw_user_meta_data,
       'role', p_user.role, 'aal', p_session.aal, 'amr', amr, 'session_id', p_session.id,
       'is_anonymous', p_user.is_anonymous)),
    'exp', exp, 'expires_in', exp - iat);
END $$;

-- Session response: a new refresh token (child of p_parent) and an access token.
CREATE FUNCTION auth._session_json(p_user_id uuid, p_session_id uuid, p_parent text DEFAULT NULL) RETURNS jsonb
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  u auth.users := auth._get_user(p_user_id);
  s auth.sessions;
  rt text := auth._random_token(24);
  at jsonb;
BEGIN
  SELECT * INTO s FROM auth.sessions WHERE id = p_session_id;
  INSERT INTO auth.refresh_tokens (token_hash, user_id, session_id, parent)
  VALUES (auth._sha256(rt), u.id, s.id, p_parent);
  at := auth._access_token(u, s);
  RETURN pg_catalog.jsonb_build_object(
    'access_token', at ->> 'token', 'token_type', 'bearer',
    'expires_in', (at ->> 'expires_in')::int, 'expires_at', (at ->> 'exp')::bigint,
    'refresh_token', rt, 'user', auth._user_json(u));
END $$;

-- Start a session for a user signed in with p_method.
CREATE FUNCTION auth._issue_session(p_user auth.users, p_method text, p_req jsonb, p_extra jsonb DEFAULT NULL)
RETURNS jsonb
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  sid uuid;
  timebox int := auth._cfg_int('sessions_timebox');
BEGIN
  IF p_user.banned_until IS NOT NULL AND p_user.banned_until > pg_catalog.now() THEN
    PERFORM auth._raise(400, 'user_banned', 'User is banned');
  END IF;
  IF p_user.is_sso_user AND p_method <> 'sso/saml' THEN
    PERFORM auth._raise(422, 'user_sso_managed', 'This account signs in through its SSO identity provider');
  END IF;
  INSERT INTO auth.sessions (user_id, not_after, user_agent, ip)
  VALUES (p_user.id,
          CASE WHEN timebox > 0 THEN pg_catalog.now() + pg_catalog.make_interval(secs => timebox) END,
          pg_catalog.left(p_req -> 'headers' ->> 'user-agent', 512), auth._inet(p_req ->> 'ip'))
  RETURNING id INTO sid;
  INSERT INTO auth.mfa_amr_claims (session_id, authentication_method) VALUES (sid, p_method);
  UPDATE auth.users SET last_sign_in_at = pg_catalog.now(), updated_at = pg_catalog.now() WHERE id = p_user.id;
  IF p_method = 'password' THEN
    UPDATE auth.identities SET last_sign_in_at = pg_catalog.now()
     WHERE user_id = p_user.id AND provider IN ('email', 'phone');
  END IF;
  PERFORM auth._audit('login', p_user, p_req, pg_catalog.jsonb_build_object('provider', p_method));
  RETURN auth._session_json(p_user.id, sid) || COALESCE(p_extra, '{}');
END $$;

-- The verified JWT claims of a token, or NULL
CREATE FUNCTION auth._jwt_claims(p_token text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
  IF p_token IS NULL OR p_token = '' THEN
    RETURN NULL;
  END IF;
  RETURN @extschema:pg_restapi@.pg_restapi_jwt_verify(p_token);
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END $$;

-- The session of a request's access token (Authorization: Bearer); raises
-- unless the token, its user and its session are all valid.
CREATE FUNCTION auth._require_session(p_req jsonb) RETURNS auth.sessions
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  claims jsonb := p_req -> 'bearer_claims';
  idle int := auth._cfg_int('sessions_inactivity_timeout');
  u auth.users;
  s auth.sessions;
BEGIN
  IF p_req ->> 'bearer' IS NULL THEN
    PERFORM auth._raise(401, 'no_authorization', 'This endpoint requires a Bearer token');
  END IF;
  IF claims IS NULL THEN
    PERFORM auth._raise(403, 'bad_jwt', 'invalid JWT: unable to parse or verify signature, token is expired or invalid');
  END IF;
  IF claims ->> 'sub' IS NULL OR claims ->> 'sub' !~ '^[0-9a-fA-F-]{36}$' THEN
    PERFORM auth._raise(403, 'bad_jwt', 'invalid claim: missing sub claim');
  END IF;
  SELECT * INTO u FROM auth.users WHERE id = (claims ->> 'sub')::uuid AND deleted_at IS NULL;
  IF NOT FOUND THEN
    PERFORM auth._raise(403, 'user_not_found', 'User from sub claim in JWT does not exist');
  END IF;
  IF claims ->> 'session_id' IS NULL OR claims ->> 'session_id' !~ '^[0-9a-fA-F-]{36}$' THEN
    PERFORM auth._raise(403, 'session_not_found', 'Session from session_id claim in JWT does not exist');
  END IF;
  SELECT * INTO s FROM auth.sessions WHERE id = (claims ->> 'session_id')::uuid AND user_id = u.id;
  IF NOT FOUND OR (s.not_after IS NOT NULL AND s.not_after < pg_catalog.now())
     OR (idle > 0 AND COALESCE(s.refreshed_at, s.created_at) + pg_catalog.make_interval(secs => idle) < pg_catalog.now()) THEN
    PERFORM auth._raise(403, 'session_not_found', 'Session from session_id claim in JWT does not exist');
  END IF;
  IF u.banned_until IS NOT NULL AND u.banned_until > pg_catalog.now() THEN
    PERFORM auth._raise(403, 'user_banned', 'User is banned');
  END IF;
  RETURN s;
END $$;

CREATE FUNCTION auth._require_admin(p_req jsonb) RETURNS void
LANGUAGE plpgsql STABLE AS $$
BEGIN
  IF p_req -> 'bearer_claims' IS NULL
     OR NOT ((p_req -> 'bearer_claims' ->> 'role') = ANY (pg_catalog.string_to_array(
               pg_catalog.replace(auth._cfg('admin_roles'), ' ', ''), ','))) THEN
    PERFORM auth._raise(403, 'not_admin', 'User not allowed');
  END IF;
END $$;

-- ----------------------------------------------------------------
-- One-time tokens
-- ----------------------------------------------------------------

-- Replace the user's token of this kind; returns {"link": ..., "otp": ...}.
CREATE FUNCTION auth._new_ott(p_user_id uuid, p_kind text, p_relates_to text, p_flow uuid,
                              p_redirect text, p_ttl_s int, p_otp_len int) RETURNS jsonb
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  link text := pg_catalog.encode(@extschema:pgcrypto@.gen_random_bytes(28), 'hex');
  otp text := auth._random_digits(GREATEST(LEAST(p_otp_len, 10), 6));
BEGIN
  DELETE FROM auth.one_time_tokens WHERE user_id = p_user_id AND token_type = p_kind;
  INSERT INTO auth.one_time_tokens (user_id, token_type, token_hash, otp_hash, relates_to,
                                    flow_state_id, redirect_to, expires_at)
  VALUES (p_user_id, p_kind, auth._sha256(link), auth._sha256(p_relates_to || ':' || otp), p_relates_to,
          p_flow, p_redirect, pg_catalog.now() + pg_catalog.make_interval(secs => p_ttl_s));
  RETURN pg_catalog.jsonb_build_object('link', link, 'otp', otp);
END $$;

-- Refuse a new message while the previous one of this kind is younger than smtp_max_frequency.
CREATE FUNCTION auth._check_frequency(p_user_id uuid, p_kind text) RETURNS void
LANGUAGE plpgsql STABLE AS $$
DECLARE
  freq int := auth._cfg_int('smtp_max_frequency');
  last timestamptz;
BEGIN
  SELECT max(created_at) INTO last FROM auth.one_time_tokens WHERE user_id = p_user_id AND token_type = p_kind;
  IF freq > 0 AND last IS NOT NULL AND last > pg_catalog.now() - pg_catalog.make_interval(secs => freq) THEN
    PERFORM auth._raise(429, 'over_email_send_rate_limit',
      pg_catalog.format('For security purposes, you can only request this after %s seconds.',
                        GREATEST(1, pg_catalog.ceil(freq - EXTRACT(epoch FROM pg_catalog.now() - last)))::int));
  END IF;
END $$;

-- Consume a token by its link token ("token_hash"); NULL when invalid or expired.
CREATE FUNCTION auth._take_link(p_kinds text[], p_link text) RETURNS auth.one_time_tokens
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  t auth.one_time_tokens;
BEGIN
  IF p_link IS NULL OR p_link = '' THEN
    RETURN NULL;
  END IF;
  DELETE FROM auth.one_time_tokens
   WHERE token_hash = auth._sha256(pg_catalog.regexp_replace(p_link, '^pkce_', ''))
     AND token_type = ANY (p_kinds)
  RETURNING * INTO t;
  IF t.id IS NULL OR t.expires_at < pg_catalog.now() THEN
    RETURN NULL;
  END IF;
  RETURN t;
END $$;

-- Consume a token by its OTP; a wrong code counts against every candidate
-- (otp_max_attempts, then the token is void).  NULL when invalid.
CREATE FUNCTION auth._take_otp(p_kinds text[], p_relates_to text, p_otp text) RETURNS auth.one_time_tokens
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  t auth.one_time_tokens;
  found_id uuid;
BEGIN
  IF p_relates_to IS NULL OR p_otp IS NULL OR p_otp = '' THEN
    RETURN NULL;
  END IF;
  FOR t IN SELECT * FROM auth.one_time_tokens
            WHERE relates_to = p_relates_to AND token_type = ANY (p_kinds) AND expires_at > pg_catalog.now()
            ORDER BY created_at DESC FOR UPDATE LOOP
    IF found_id IS NULL AND auth._secure_eq(t.otp_hash, auth._sha256(p_relates_to || ':' || pg_catalog.btrim(p_otp))) THEN
      found_id := t.id;
    ELSIF found_id IS NULL AND t.otp_hash IS NULL AND t.token_type IN ('sms', 'phone_change', 'reauthentication')
          AND auth._sms_verify_check(p_relates_to, pg_catalog.btrim(p_otp)) THEN
      found_id := t.id;           -- texted by Twilio Verify, which checked the code
    END IF;
  END LOOP;
  IF found_id IS NOT NULL THEN
    DELETE FROM auth.one_time_tokens WHERE id = found_id RETURNING * INTO t;
    RETURN t;
  END IF;
  UPDATE auth.one_time_tokens SET attempts = attempts + 1
   WHERE relates_to = p_relates_to AND token_type = ANY (p_kinds);
  DELETE FROM auth.one_time_tokens
   WHERE relates_to = p_relates_to AND token_type = ANY (p_kinds) AND attempts >= auth._cfg_int('otp_max_attempts');
  RETURN NULL;
END $$;

-- ----------------------------------------------------------------
-- PKCE (RFC 7636)
-- ----------------------------------------------------------------

CREATE FUNCTION auth._pkce_flow(p_body jsonb, p_method text) RETURNS uuid
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  ch text := p_body ->> 'code_challenge';
  m text := pg_catalog.lower(COALESCE(p_body ->> 'code_challenge_method', ''));
  v_id uuid;
BEGIN
  IF ch IS NULL OR ch = '' THEN
    RETURN NULL;
  END IF;
  IF m NOT IN ('s256', 'plain') THEN
    PERFORM auth._raise(400, 'validation_failed', 'code challenge method not supported');
  END IF;
  IF ch !~ '^[A-Za-z0-9._~-]{43,128}$' THEN
    PERFORM auth._raise(400, 'validation_failed', 'code challenge has to be between 43 and 128 characters');
  END IF;
  INSERT INTO auth.flow_state (kind, code_challenge, code_challenge_method, authentication_method)
  VALUES ('pkce', ch, m, p_method) RETURNING flow_state.id INTO v_id;
  RETURN v_id;
END $$;

-- Give a PKCE flow its user and a fresh authorization code (returned).
CREATE FUNCTION auth._pkce_code(p_flow uuid, p_user_id uuid, p_method text) RETURNS text
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  code text := pg_catalog.gen_random_uuid()::text;
BEGIN
  UPDATE auth.flow_state
     SET user_id = p_user_id, auth_code_hash = auth._sha256(code), auth_code_issued_at = pg_catalog.now(),
         authentication_method = p_method, updated_at = pg_catalog.now()
   WHERE id = p_flow AND kind = 'pkce';
  IF NOT FOUND THEN
    RETURN NULL;
  END IF;
  RETURN code;
END $$;

-- ----------------------------------------------------------------
-- E-mail
-- ----------------------------------------------------------------

CREATE FUNCTION auth._template_default(p_name text, OUT subject text, OUT body_html text)
LANGUAGE sql IMMUTABLE AS $$
  SELECT t.s, t.b FROM (VALUES
    ('confirmation', 'Confirm your sign-up',
     '<h2>Confirm your sign-up</h2><p>Follow this link to confirm your e-mail address:</p>'
     '<p><a href="{{ .ConfirmationURL }}">Confirm my e-mail address</a></p>'
     '<p>Or enter this code: {{ .Token }}</p>'),
    ('invite', 'You have been invited',
     '<h2>You have been invited</h2><p>You have been invited to create an account on {{ .SiteURL }}. '
     'Follow this link to accept the invitation:</p><p><a href="{{ .ConfirmationURL }}">Accept the invitation</a></p>'),
    ('magic_link', 'Your sign-in link',
     '<h2>Your sign-in link</h2><p>Follow this link to sign in:</p>'
     '<p><a href="{{ .ConfirmationURL }}">Sign in</a></p><p>Or enter this code: {{ .Token }}</p>'),
    ('recovery', 'Reset your password',
     '<h2>Reset your password</h2><p>Follow this link to reset the password of your account:</p>'
     '<p><a href="{{ .ConfirmationURL }}">Reset password</a></p><p>Or enter this code: {{ .Token }}</p>'),
    ('email_change', 'Confirm your new e-mail address',
     '<h2>Confirm the e-mail address change</h2><p>Follow this link to confirm changing the e-mail address '
     'of your account from {{ .Email }} to {{ .NewEmail }}:</p>'
     '<p><a href="{{ .ConfirmationURL }}">Confirm the change</a></p><p>Or enter this code: {{ .Token }}</p>'),
    ('reauthentication', 'Confirm it is you',
     '<h2>Confirm it is you</h2><p>Enter this code to continue: {{ .Token }}</p>')
  ) AS t(n, s, b) WHERE t.n = p_name
$$;

-- Replace {{ .Name }} placeholders with HTML-escaped values.
CREATE FUNCTION auth._render(p_template text, p_vars jsonb) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  out text := p_template;
  k text;
  v text;
BEGIN
  FOR k, v IN SELECT e.key, e.value FROM pg_catalog.jsonb_each_text(p_vars) e LOOP
    out := pg_catalog.regexp_replace(out, '\{\{\s*\.' || k || '\s*\}\}',
                                     pg_catalog.replace(auth._html_escape(v), '\', '\\'), 'g');
  END LOOP;
  RETURN out;
END $$;

-- A plain-text version of an HTML body
CREATE FUNCTION auth._html_to_text(p text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(
           pg_catalog.regexp_replace(
             pg_catalog.regexp_replace(
               pg_catalog.regexp_replace(p, '<a\s[^>]*href="([^"]*)"[^>]*>([^<]*)</a>', '\2: \1', 'gi'),
               '</(p|h[1-6]|div)>|<br\s*/?>', E'\n', 'gi'),
             '<[^>]+>', '', 'g'),
           '&quot;', '"'), '&#39;', ''''), '&lt;', '<'), '&gt;', '>'), '&amp;', '&')
$$;

-- Queue an e-mail with a fresh one-time token; returns {"link", "otp"}.
CREATE FUNCTION auth._send_email(p_user auth.users, p_template text, p_kind text, p_verify_type text,
                                 p_to text, p_redirect text, p_flow uuid, p_new_email text DEFAULT NULL)
RETURNS jsonb
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  tok jsonb;
  tpl record;
  url text;
  vars jsonb;
  html text;
  subj text;
BEGIN
  IF NOT auth._rate_hit('email_sent', 'all', auth._cfg_int('rate_limit_email_sent'), 3600) THEN
    PERFORM auth._raise(429, 'over_email_send_rate_limit', 'Email rate limit exceeded');
  END IF;
  tok := auth._new_ott(p_user.id, p_kind, p_to, p_flow, p_redirect,
                       auth._cfg_int('mailer_otp_exp'), auth._cfg_int('mailer_otp_length'));
  url := auth._url_with_query(auth._api_url() || '/verify',
           pg_catalog.jsonb_build_object('token', CASE WHEN p_flow IS NOT NULL THEN 'pkce_' ELSE '' END || (tok ->> 'link'),
                                         'type', p_verify_type, 'redirect_to', p_redirect));
  SELECT t.subject, t.body_html INTO tpl FROM auth.email_templates t WHERE t.name = p_template;
  IF NOT FOUND THEN
    SELECT d.subject, d.body_html INTO tpl FROM auth._template_default(p_template) d;
  END IF;
  vars := pg_catalog.jsonb_build_object(
    'ConfirmationURL', url, 'Token', tok ->> 'otp', 'TokenHash', tok ->> 'link',
    'SiteURL', auth._cfg('site_url'), 'Email', COALESCE(p_user.email, p_to), 'NewEmail', COALESCE(p_new_email, ''),
    'RedirectTo', COALESCE(p_redirect, ''));
  html := auth._render(tpl.body_html, vars);
  subj := pg_catalog.regexp_replace(auth._render(tpl.subject, vars), '[\r\n]+', ' ', 'g');
  INSERT INTO auth.email_outbox (user_id, template, to_email, subject, body_html, body_text)
  VALUES (p_user.id, p_template, p_to, subj, html, auth._html_to_text(html));
  RETURN tok;
END $$;

-- Text an OTP through the SMS provider (see auth._sms_deliver); returns its message id.
CREATE FUNCTION auth._send_sms(p_user auth.users, p_kind text, p_phone text, p_channel text DEFAULT 'sms') RETURNS text
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  tok jsonb;
BEGIN
  PERFORM auth._sms_check_provider(p_channel);
  tok := auth._new_ott(p_user.id, p_kind, p_phone, NULL, NULL,
                       auth._cfg_int('sms_otp_exp'), auth._cfg_int('sms_otp_length'));
  IF auth._sms_provider() = 'twilio_verify' THEN
    -- Twilio Verify makes and checks the code itself (see auth._take_otp)
    UPDATE auth.one_time_tokens SET otp_hash = NULL WHERE user_id = p_user.id AND token_type = p_kind;
  END IF;
  RETURN auth._sms_deliver(p_phone, pg_catalog.replace(auth._cfg('sms_template'), '{{ .Code }}', tok ->> 'otp'),
                           tok ->> 'otp', p_kind, p_channel, p_user.id);
END $$;

-- ----------------------------------------------------------------
-- SMS providers: an SQL hook function (sms_hook), an HTTP webhook, or
-- the Twilio (Messages and Verify), MessageBird, Vonage and Textlocal
-- APIs over libcurl (auth._http_fetch).  Messages are sent while the
-- request waits, so the provider's message id can be returned.
-- ----------------------------------------------------------------

-- The provider in use: sms_provider, or 'hook' when only sms_hook is set.
CREATE FUNCTION auth._sms_provider() RETURNS text
LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN auth._cfg('sms_provider') <> '' THEN auth._cfg('sms_provider')
              WHEN auth._cfg('sms_hook') <> '' THEN 'hook' ELSE '' END
$$;

-- Refuse early when no provider is configured or it cannot use the channel.
CREATE FUNCTION auth._sms_check_provider(p_channel text) RETURNS void
LANGUAGE plpgsql STABLE AS $$
DECLARE
  prov text := auth._sms_provider();
BEGIN
  IF p_channel NOT IN ('sms', 'whatsapp') THEN
    PERFORM auth._raise(400, 'validation_failed', 'channel must be sms or whatsapp');
  END IF;
  IF prov = '' OR (prov = 'hook' AND pg_catalog.to_regprocedure(auth._cfg('sms_hook') || '(text,text,text)') IS NULL)
     OR (prov = 'webhook' AND auth._cfg('sms_webhook_url') = '') THEN
    PERFORM auth._raise(400, 'sms_send_failed', 'Unsupported phone provider: configure the sms_provider setting');
  END IF;
  IF prov NOT IN ('hook', 'webhook') AND NOT auth._have_curl() THEN
    PERFORM auth._raise(400, 'sms_send_failed', 'Unsupported phone provider: pg_auth was built without libcurl');
  END IF;
  IF p_channel = 'whatsapp' AND prov NOT IN ('twilio', 'twilio_verify', 'hook', 'webhook') THEN
    PERFORM auth._raise(400, 'sms_send_failed', 'The WhatsApp channel needs the twilio, twilio_verify, hook or webhook SMS provider');
  END IF;
END $$;

-- One POST to the provider: {"status": int, "body": jsonb or null}.
-- Transport failures raise sms_send_failed (422, so that clients see the
-- error code) and are logged without the URL.
CREATE FUNCTION auth._sms_http(p_url text, p_headers text[], p_body text) RETURNS jsonb
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  st int;
  txt text;
  j jsonb;
BEGIN
  BEGIN
    SELECT r.status, r.body INTO st, txt
      FROM auth._http_fetch('POST', p_url, p_headers, p_body, auth._cfg_int('http_timeout_ms')) r;
  EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'pg_auth: SMS provider request failed: %',
      pg_catalog.regexp_replace(SQLERRM, 'https?://\S+', '<provider>', 'g');
    PERFORM auth._raise(422, 'sms_send_failed', 'Error sending SMS: the provider could not be reached');
  END;
  BEGIN
    j := txt::jsonb;
  EXCEPTION WHEN OTHERS THEN
    j := NULL;
  END;
  RETURN pg_catalog.jsonb_build_object('status', st, 'body', j);
END $$;

CREATE FUNCTION auth._sms_fail(p_provider text, p_detail text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM auth._raise(422, 'sms_send_failed',
    'Error sending SMS through ' || p_provider || ': ' || pg_catalog.left(COALESCE(NULLIF(p_detail, ''), 'unknown error'), 200));
END $$;

CREATE FUNCTION auth._basic_auth(p_user text, p_pass text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT 'Authorization: Basic ' || pg_catalog.translate(pg_catalog.encode(pg_catalog.convert_to(p_user || ':' || p_pass, 'UTF8'), 'base64'), E'\n', '')
$$;

CREATE FUNCTION auth._sms_url(p_default text) RETURNS text
LANGUAGE sql STABLE AS $$ SELECT COALESCE(NULLIF(pg_catalog.rtrim(auth._cfg('sms_provider_url'), '/'), ''), p_default) $$;

-- Send p_message (containing p_otp) to +p_phone (E.164 without +);
-- returns the provider's message id.  Counts against rate_limit_sms_sent
-- (messages per hour, all users).  p_kind: sms, phone_change,
-- reauthentication or mfa.
CREATE FUNCTION auth._sms_deliver(p_phone text, p_message text, p_otp text, p_kind text, p_channel text,
                                  p_user_id uuid) RETURNS text
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  prov text := auth._sms_provider();
  form constant text := 'Content-Type: application/x-www-form-urlencoded';
  wa boolean := p_channel = 'whatsapp';
  r jsonb;
  b jsonb;
  sid text;
  sender text;
  msgid text;
  payload text;
  wid text;
  ts text;
  key bytea;
  hdrs text[];
BEGIN
  PERFORM auth._sms_check_provider(p_channel);
  IF NOT auth._rate_hit('sms_sent', 'all', auth._cfg_int('rate_limit_sms_sent'), 3600) THEN
    PERFORM auth._raise(429, 'over_sms_send_rate_limit', 'SMS rate limit exceeded');
  END IF;

  IF prov = 'hook' THEN
    EXECUTE pg_catalog.format('SELECT %s($1, $2, $3)::text',
                              pg_catalog.to_regprocedure(auth._cfg('sms_hook') || '(text,text,text)')::regproc)
      INTO msgid
      USING CASE WHEN wa THEN 'whatsapp:+' ELSE '+' END || p_phone, p_message, p_kind;
    RETURN COALESCE(msgid, '');

  ELSIF prov = 'twilio' THEN
    -- Messages API; sms_twilio_message_service_sid is a Messaging Service SID (MG...) or a sender number
    sid := auth._cfg('sms_twilio_account_sid');
    sender := auth._cfg('sms_twilio_message_service_sid');
    r := auth._sms_http(auth._sms_url('https://api.twilio.com') || '/2010-04-01/Accounts/' || auth._urlencode(sid) || '/Messages.json',
                        ARRAY[auth._basic_auth(sid, auth._cfg('sms_twilio_auth_token')), form],
                        auth._form(pg_catalog.jsonb_build_object(
                          'To', CASE WHEN wa THEN 'whatsapp:+' ELSE '+' END || p_phone,
                          'Body', p_message)
                          || CASE WHEN sender ~ '^MG' AND NOT wa THEN pg_catalog.jsonb_build_object('MessagingServiceSid', sender)
                                  ELSE pg_catalog.jsonb_build_object('From', CASE WHEN wa THEN 'whatsapp:' ELSE '' END || sender) END));
    b := r -> 'body';
    IF (r ->> 'status')::int NOT BETWEEN 200 AND 299 OR b ->> 'sid' IS NULL THEN
      PERFORM auth._sms_fail('Twilio', b ->> 'message');
    END IF;
    IF b ->> 'error_code' IS NOT NULL AND b ->> 'error_code' <> '' THEN
      PERFORM auth._sms_fail('Twilio', b ->> 'error_message');
    END IF;
    RETURN b ->> 'sid';

  ELSIF prov = 'twilio_verify' THEN
    -- Verify API: Twilio makes the code (p_message and p_otp are unused)
    r := auth._sms_http(auth._sms_url('https://verify.twilio.com') || '/v2/Services/'
                          || auth._urlencode(auth._cfg('sms_twilio_verify_service_sid')) || '/Verifications',
                        ARRAY[auth._basic_auth(auth._cfg('sms_twilio_account_sid'), auth._cfg('sms_twilio_auth_token')), form],
                        auth._form(pg_catalog.jsonb_build_object('To', '+' || p_phone, 'Channel', p_channel)));
    b := r -> 'body';
    IF (r ->> 'status')::int NOT BETWEEN 200 AND 299 OR b ->> 'sid' IS NULL THEN
      PERFORM auth._sms_fail('Twilio Verify', b ->> 'message');
    END IF;
    RETURN b ->> 'sid';

  ELSIF prov = 'messagebird' THEN
    r := auth._sms_http(auth._sms_url('https://rest.messagebird.com') || '/messages',
                        ARRAY['Authorization: AccessKey ' || auth._cfg('sms_messagebird_access_key'), form],
                        auth._form(pg_catalog.jsonb_build_object('recipients', p_phone,
                          'originator', auth._cfg('sms_messagebird_originator'), 'body', p_message)));
    b := r -> 'body';
    IF (r ->> 'status')::int NOT BETWEEN 200 AND 299 OR b ->> 'id' IS NULL THEN
      PERFORM auth._sms_fail('MessageBird', b #>> '{errors,0,description}');
    END IF;
    RETURN b ->> 'id';

  ELSIF prov = 'vonage' THEN
    r := auth._sms_http(auth._sms_url('https://rest.nexmo.com') || '/sms/json', ARRAY[form],
                        auth._form(pg_catalog.jsonb_build_object('api_key', auth._cfg('sms_vonage_api_key'),
                          'api_secret', auth._cfg('sms_vonage_api_secret'), 'from', auth._cfg('sms_vonage_from'),
                          'to', p_phone, 'text', p_message)));
    b := r -> 'body';
    IF (r ->> 'status')::int NOT BETWEEN 200 AND 299 OR b #>> '{messages,0,status}' IS DISTINCT FROM '0' THEN
      PERFORM auth._sms_fail('Vonage', b #>> '{messages,0,error-text}');
    END IF;
    RETURN b #>> '{messages,0,message-id}';

  ELSIF prov = 'textlocal' THEN
    r := auth._sms_http(auth._sms_url('https://api.txtlocal.com') || '/send/', ARRAY[form],
                        auth._form(pg_catalog.jsonb_build_object('apikey', auth._cfg('sms_textlocal_api_key'),
                          'numbers', p_phone, 'sender', auth._cfg('sms_textlocal_sender'), 'message', p_message)));
    b := r -> 'body';
    IF (r ->> 'status')::int NOT BETWEEN 200 AND 299 OR b ->> 'status' IS DISTINCT FROM 'success' THEN
      PERFORM auth._sms_fail('Textlocal', b #>> '{errors,0,message}');
    END IF;
    RETURN COALESCE(b #>> '{messages,0,id}', b ->> 'batch_id', '');

  ELSIF prov = 'webhook' THEN
    -- JSON POST, signed like Standard Webhooks when sms_webhook_secret is set
    payload := pg_catalog.jsonb_build_object(
      'user', pg_catalog.jsonb_build_object('id', p_user_id, 'phone', p_phone),
      'sms', pg_catalog.jsonb_build_object('otp', p_otp, 'message', p_message, 'phone', '+' || p_phone,
                                           'kind', p_kind, 'channel', p_channel))::text;
    wid := 'msg_' || pg_catalog.replace(pg_catalog.gen_random_uuid()::text, '-', '');
    ts := auth._epoch(pg_catalog.now())::text;
    hdrs := ARRAY['Content-Type: application/json', 'webhook-id: ' || wid, 'webhook-timestamp: ' || ts];
    IF auth._cfg('sms_webhook_secret') <> '' THEN
      key := pg_catalog.decode(pg_catalog.regexp_replace(auth._cfg('sms_webhook_secret'), '^(v1,)?(whsec_)?', ''), 'base64');
      hdrs := hdrs || ('webhook-signature: v1,' || pg_catalog.translate(pg_catalog.encode(
                @extschema:pgcrypto@.hmac(pg_catalog.convert_to(wid || '.' || ts || '.' || payload, 'UTF8'), key, 'sha256'),
                'base64'), E'\n', ''));
    END IF;
    r := auth._sms_http(auth._cfg('sms_webhook_url'), hdrs, payload);
    IF (r ->> 'status')::int NOT BETWEEN 200 AND 299 THEN
      PERFORM auth._sms_fail('the SMS webhook', COALESCE(r #>> '{body,error,message}', r #>> '{body,message}',
                                                       'HTTP ' || (r ->> 'status')));
    END IF;
    RETURN COALESCE(r #>> '{body,message_id}', wid);
  END IF;
  PERFORM auth._raise(400, 'sms_send_failed', 'Unsupported phone provider');
  RETURN NULL;
END $$;

-- Twilio Verify: is p_code the code Twilio texted to +p_phone?
CREATE FUNCTION auth._sms_verify_check(p_phone text, p_code text) RETURNS boolean
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
  r jsonb;
BEGIN
  IF auth._sms_provider() <> 'twilio_verify' OR p_code !~ '^[0-9]{4,10}$' THEN
    RETURN false;
  END IF;
  r := auth._sms_http(auth._sms_url('https://verify.twilio.com') || '/v2/Services/'
                        || auth._urlencode(auth._cfg('sms_twilio_verify_service_sid')) || '/VerificationCheck',
                      ARRAY[auth._basic_auth(auth._cfg('sms_twilio_account_sid'), auth._cfg('sms_twilio_auth_token')),
                            'Content-Type: application/x-www-form-urlencoded'],
                      auth._form(pg_catalog.jsonb_build_object('To', '+' || p_phone, 'Code', p_code)));
  RETURN (r ->> 'status')::int BETWEEN 200 AND 299 AND r #>> '{body,status}' = 'approved';
END $$;

-- Deliver pending outbox mail over SMTP; returns the number sent.
CREATE FUNCTION auth.process_outbox(max_messages int DEFAULT 50) RETURNS int
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  m auth.email_outbox;
  sent int := 0;
  url text := auth._cfg('smtp_url');
  msgid text;
BEGIN
  PERFORM auth.cleanup();
  IF url = '' THEN
    RETURN 0;
  END IF;
  FOR m IN SELECT * FROM auth.email_outbox
            WHERE status = 'pending' AND next_attempt_at <= pg_catalog.now()
            ORDER BY id LIMIT max_messages FOR UPDATE SKIP LOCKED LOOP
    BEGIN
      msgid := auth._smtp_send(url, auth._cfg('smtp_user'), auth._cfg('smtp_pass'), auth._cfg('smtp_tls'),
                               auth._cfg('smtp_admin_email'), auth._cfg('smtp_sender_name'),
                               m.to_email, m.subject, m.body_html, m.body_text,
                               auth._cfg_int('http_timeout_ms') * 3);
      UPDATE auth.email_outbox
         SET status = 'sent', sent_at = pg_catalog.now(), message_id = msgid, attempts = attempts + 1,
             body_html = NULL, body_text = NULL, last_error = NULL
       WHERE id = m.id;
      sent := sent + 1;
    EXCEPTION WHEN OTHERS THEN
      UPDATE auth.email_outbox
         SET attempts = attempts + 1, last_error = SQLERRM,
             status = CASE WHEN attempts + 1 >= 6 THEN 'failed' ELSE 'pending' END,
             body_html = CASE WHEN attempts + 1 >= 6 THEN NULL ELSE body_html END,
             body_text = CASE WHEN attempts + 1 >= 6 THEN NULL ELSE body_text END,
             next_attempt_at = pg_catalog.now() + pg_catalog.make_interval(mins => (1 << LEAST(attempts, 6)))
       WHERE id = m.id;
    END;
  END LOOP;
  RETURN sent;
END $$;
COMMENT ON FUNCTION auth.process_outbox(int) IS
'Send pending auth e-mails over SMTP (smtp_url); run by the pg_auth worker or pg_cronjobs';

-- Remove expired tokens, flows, challenges and rate-limit windows.
CREATE FUNCTION auth.cleanup() RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  DELETE FROM auth.one_time_tokens WHERE expires_at < pg_catalog.now() - interval '1 day';
  DELETE FROM auth.flow_state
   WHERE created_at < pg_catalog.now() - pg_catalog.make_interval(secs => auth._cfg_int('flow_state_expiry')) - interval '1 hour';
  DELETE FROM auth.mfa_challenges WHERE created_at < pg_catalog.now() - interval '1 day';
  DELETE FROM auth.rate_limits WHERE window_start < pg_catalog.now() - interval '1 day';
  DELETE FROM auth.sessions WHERE not_after < pg_catalog.now() - interval '1 day';
  DELETE FROM auth.saml_relay_states WHERE created_at < pg_catalog.now() - interval '1 day';
  DELETE FROM auth.saml_assertions WHERE expires_at < pg_catalog.now();
END $$;

CREATE FUNCTION auth._smtp_send(url text, username text, password text, tls text, from_addr text, from_name text,
                                to_addr text, subject text, html text, txt text, timeout_ms int)
RETURNS text
AS 'MODULE_PATHNAME', 'pg_auth_smtp_send'
LANGUAGE C VOLATILE;

CREATE FUNCTION auth._http_fetch(method text, url text, headers text[], req_body text, timeout_ms int,
                                 OUT status int, OUT body text)
AS 'MODULE_PATHNAME', 'pg_auth_http_fetch'
LANGUAGE C VOLATILE;

CREATE FUNCTION auth._have_curl() RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_auth_have_curl'
LANGUAGE C IMMUTABLE;

-- ================================================================
-- /auth/v1 handlers.  Each takes the request as JSON:
--   {method, path, query, headers, body, ip, bearer, bearer_claims}
-- and returns auth.http_response.  Handlers either raise with
-- auth._raise() (the dispatcher rolls their work back) or return an
-- error with auth._err() (work done so far is kept: failed-attempt
-- counters, revocations).
-- ================================================================

CREATE FUNCTION auth._h_health() RETURNS auth.http_response
LANGUAGE sql STABLE AS $$
  SELECT auth._ok(pg_catalog.jsonb_build_object(
    'version', (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_auth'),
    'name', 'pg_auth',
    'description', 'pg_auth is a Supabase-compatible authentication API for AlohaDB'))
$$;

CREATE FUNCTION auth._h_settings() RETURNS auth.http_response
LANGUAGE sql STABLE AS $$
  SELECT auth._ok(pg_catalog.jsonb_build_object(
    'external',
      (SELECT pg_catalog.jsonb_object_agg(n, false)
         FROM pg_catalog.unnest(ARRAY['apple', 'azure', 'bitbucket', 'discord', 'facebook', 'figma', 'github',
                                      'gitlab', 'google', 'keycloak', 'linkedin', 'linkedin_oidc', 'notion',
                                      'slack', 'slack_oidc', 'spotify', 'twitch', 'twitter', 'workos', 'zoom']) n)
      || COALESCE((SELECT pg_catalog.jsonb_object_agg(p.name, p.enabled) FROM auth.providers p), '{}')
      || pg_catalog.jsonb_build_object(
           'anonymous_users', auth._cfg_bool('external_anonymous_users_enabled'),
           'email', auth._cfg_bool('external_email_enabled'),
           'phone', auth._cfg_bool('external_phone_enabled')),
    'disable_signup', auth._cfg_bool('disable_signup'),
    'mailer_autoconfirm', auth._cfg_bool('mailer_autoconfirm'),
    'phone_autoconfirm', auth._cfg_bool('phone_autoconfirm'),
    'sms_provider', auth._sms_provider(),
    'saml_enabled', auth._cfg_bool('saml_enabled') AND auth._saml_available()))
$$;

-- Obfuscated user returned when signing up with an existing, confirmed
-- address while confirmations are on (no account enumeration).
CREATE FUNCTION auth._fake_user(p_email text, p_data jsonb) RETURNS jsonb
LANGUAGE sql VOLATILE AS $$
  SELECT pg_catalog.jsonb_build_object(
    'id', pg_catalog.gen_random_uuid(), 'aud', 'authenticated', 'role', 'authenticated', 'email', p_email,
    'phone', '', 'confirmation_sent_at', pg_catalog.now(),
    'app_metadata', '{"provider": "email", "providers": ["email"]}'::jsonb,
    'user_metadata', COALESCE(p_data, '{}'), 'identities', '[]'::jsonb,
    'created_at', pg_catalog.now(), 'updated_at', pg_catalog.now(), 'is_anonymous', false)
$$;

-- POST /signup
CREATE FUNCTION auth._h_signup(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  v_email text := auth._norm_email(b ->> 'email');
  v_phone text := auth._norm_phone(b ->> 'phone');
  pw text := b ->> 'password';
  data jsonb := COALESCE(b -> 'data', '{}');
  redirect text := auth._redirect_target(req -> 'query' ->> 'redirect_to');
  u auth.users;
  autoconfirm boolean;
BEGIN
  IF pg_catalog.jsonb_typeof(data) <> 'object' THEN
    PERFORM auth._raise(400, 'validation_failed', 'data must be a JSON object');
  END IF;
  IF v_email IS NULL AND v_phone IS NULL THEN
    IF COALESCE(pw, '') <> '' THEN
      PERFORM auth._raise(400, 'validation_failed', 'To sign up, please provide your email or phone number');
    END IF;
    IF NOT auth._cfg_bool('external_anonymous_users_enabled') THEN
      PERFORM auth._raise(422, 'anonymous_provider_disabled', 'Anonymous sign-ins are disabled');
    END IF;
    IF auth._cfg_bool('disable_signup') THEN
      PERFORM auth._raise(422, 'signup_disabled', 'Signups not allowed for this instance');
    END IF;
    u := auth._create_user(NULL, NULL, NULL, data, '{}', 'anonymous', false, false, true);
    PERFORM auth._audit('user_signedup', u, req, '{"provider": "anonymous"}');
    RETURN auth._ok(auth._issue_session(u, 'anonymous', req));
  END IF;
  IF auth._cfg_bool('disable_signup') THEN
    PERFORM auth._raise(422, 'signup_disabled', 'Signups not allowed for this instance');
  END IF;
  PERFORM auth._check_password(pw);

  IF v_email IS NOT NULL THEN
    IF NOT auth._cfg_bool('external_email_enabled') THEN
      PERFORM auth._raise(422, 'email_provider_disabled', 'Email signups are disabled');
    END IF;
    autoconfirm := auth._cfg_bool('mailer_autoconfirm');
    SELECT * INTO u FROM auth.users WHERE email = v_email AND deleted_at IS NULL FOR UPDATE;
    IF FOUND THEN
      IF autoconfirm THEN
        PERFORM auth._raise(422, 'user_already_exists', 'User already registered');
      END IF;
      IF u.email_confirmed_at IS NOT NULL THEN
        PERFORM auth._hash_password(pw);       -- same work as a real sign-up
        RETURN auth._ok(auth._fake_user(v_email, data));
      END IF;
      -- not confirmed yet: nobody has proven the address, so the latest
      -- sign-up's credentials replace the earlier ones; confirm again
      PERFORM auth._check_frequency(u.id, 'confirmation');
      UPDATE auth.users SET encrypted_password = auth._hash_password(pw),
                            raw_user_meta_data = data, updated_at = pg_catalog.now()
       WHERE id = u.id RETURNING * INTO u;
      PERFORM auth._send_email(u, 'confirmation', 'confirmation', 'signup', v_email, redirect,
                               auth._pkce_flow(b, 'otp'));
      UPDATE auth.users SET confirmation_sent_at = pg_catalog.now() WHERE id = u.id RETURNING * INTO u;
      RETURN auth._ok(auth._user_json(u));
    END IF;
    u := auth._create_user(v_email, NULL, auth._hash_password(pw), data, '{}', 'email', autoconfirm, false);
  ELSE
    IF NOT auth._cfg_bool('external_phone_enabled') THEN
      PERFORM auth._raise(422, 'phone_provider_disabled', 'Phone signups are disabled');
    END IF;
    autoconfirm := auth._cfg_bool('phone_autoconfirm');
    SELECT * INTO u FROM auth.users WHERE phone = v_phone AND deleted_at IS NULL FOR UPDATE;
    IF FOUND THEN
      IF autoconfirm OR u.phone_confirmed_at IS NOT NULL THEN
        PERFORM auth._raise(422, 'user_already_exists', 'User already registered');
      END IF;
      PERFORM auth._check_frequency(u.id, 'sms');
      PERFORM auth._send_sms(u, 'sms', v_phone);
      UPDATE auth.users SET confirmation_sent_at = pg_catalog.now() WHERE id = u.id RETURNING * INTO u;
      RETURN auth._ok(auth._user_json(u));
    END IF;
    u := auth._create_user(NULL, v_phone, auth._hash_password(pw), data, '{}', 'phone', false, autoconfirm);
  END IF;

  PERFORM auth._audit('user_signedup', u, req,
                      pg_catalog.jsonb_build_object('provider', CASE WHEN v_email IS NOT NULL THEN 'email' ELSE 'phone' END));
  IF autoconfirm THEN
    RETURN auth._ok(auth._issue_session(u, 'password', req));
  END IF;
  IF v_email IS NOT NULL THEN
    PERFORM auth._send_email(u, 'confirmation', 'confirmation', 'signup', v_email, redirect,
                             auth._pkce_flow(b, 'otp'));
  ELSE
    PERFORM auth._send_sms(u, 'sms', v_phone);
  END IF;
  UPDATE auth.users SET confirmation_sent_at = pg_catalog.now() WHERE id = u.id RETURNING * INTO u;
  RETURN auth._ok(auth._user_json(u));
END $$;

-- POST /token?grant_type=password
CREATE FUNCTION auth._grant_password(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  v_email text := auth._norm_email(b ->> 'email');
  v_phone text := auth._norm_phone(b ->> 'phone');
  k text;
  u auth.users;
BEGIN
  IF v_email IS NULL AND v_phone IS NULL THEN
    PERFORM auth._raise(400, 'validation_failed', 'An email address or phone number is required');
  END IF;
  -- failed attempts per account and client address (so that strangers
  -- cannot lock the owner out), and ten times as many per account
  k := COALESCE('email:' || v_email, 'phone:' || v_phone);
  IF NOT auth._rate_peek('password_failures', k || '|' || COALESCE(req ->> 'ip', ''),
                         auth._cfg_int('password_max_failures'), 900)
     OR NOT auth._rate_peek('password_failures_account', k, auth._cfg_int('password_max_failures') * 10, 900) THEN
    RETURN auth._err(429, 'over_request_rate_limit', 'Too many failed sign-in attempts; try again later');
  END IF;
  IF v_email IS NOT NULL THEN
    SELECT * INTO u FROM auth.users WHERE email = v_email AND deleted_at IS NULL;
  ELSE
    SELECT * INTO u FROM auth.users WHERE phone = v_phone AND deleted_at IS NULL;
  END IF;
  IF NOT auth._password_ok(u.encrypted_password, b ->> 'password') THEN
    PERFORM auth._rate_hit('password_failures', k || '|' || COALESCE(req ->> 'ip', ''),
                           auth._cfg_int('password_max_failures'), 900);
    PERFORM auth._rate_hit('password_failures_account', k, auth._cfg_int('password_max_failures') * 10, 900);
    IF u.id IS NOT NULL THEN
      PERFORM auth._audit('login_failed', u, req, '{"provider": "password"}');
    END IF;
    RETURN auth._err(400, 'invalid_credentials', 'Invalid login credentials');
  END IF;
  IF v_email IS NOT NULL AND u.email_confirmed_at IS NULL AND NOT auth._cfg_bool('mailer_autoconfirm') THEN
    RETURN auth._err(400, 'email_not_confirmed', 'Email not confirmed');
  END IF;
  IF v_phone IS NOT NULL AND u.phone_confirmed_at IS NULL AND NOT auth._cfg_bool('phone_autoconfirm') THEN
    RETURN auth._err(400, 'phone_not_confirmed', 'Phone not confirmed');
  END IF;
  RETURN auth._ok(auth._issue_session(u, 'password', req));
END $$;

-- POST /token?grant_type=refresh_token
CREATE FUNCTION auth._grant_refresh(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  tok text := req -> 'body' ->> 'refresh_token';
  rt auth.refresh_tokens;
  s auth.sessions;
  u auth.users;
  idle int := auth._cfg_int('sessions_inactivity_timeout');
BEGIN
  IF COALESCE(tok, '') = '' THEN
    RETURN auth._err(400, 'refresh_token_not_found', 'Invalid Refresh Token: Refresh Token Not Found');
  END IF;
  SELECT * INTO rt FROM auth.refresh_tokens WHERE token_hash = auth._sha256(tok) FOR UPDATE;
  IF NOT FOUND THEN
    RETURN auth._err(400, 'refresh_token_not_found', 'Invalid Refresh Token: Refresh Token Not Found');
  END IF;
  SELECT * INTO s FROM auth.sessions WHERE id = rt.session_id FOR UPDATE;
  u := auth._get_user(rt.user_id);
  IF u.id IS NULL OR u.deleted_at IS NOT NULL OR s.id IS NULL THEN
    RETURN auth._err(400, 'refresh_token_not_found', 'Invalid Refresh Token: Refresh Token Not Found');
  END IF;
  IF u.banned_until IS NOT NULL AND u.banned_until > pg_catalog.now() THEN
    RETURN auth._err(400, 'user_banned', 'User is banned');
  END IF;
  IF (s.not_after IS NOT NULL AND s.not_after < pg_catalog.now())
     OR (idle > 0 AND COALESCE(s.refreshed_at, s.created_at) + pg_catalog.make_interval(secs => idle) < pg_catalog.now()) THEN
    DELETE FROM auth.sessions WHERE id = s.id;
    RETURN auth._err(400, 'session_expired', 'Invalid Refresh Token: Session Expired');
  END IF;
  IF rt.revoked THEN
    IF rt.updated_at < pg_catalog.now() - pg_catalog.make_interval(secs => auth._cfg_int('refresh_token_reuse_interval')) THEN
      -- a revoked token came back: assume it was stolen and end the session
      DELETE FROM auth.sessions WHERE id = s.id;
      PERFORM auth._audit('token_revoked', u, req, '{"reason": "refresh token reuse"}');
      RETURN auth._err(400, 'refresh_token_already_used', 'Invalid Refresh Token: Already Used');
    END IF;
    -- else: a concurrent refresh within the reuse interval gets a sibling token
  ELSIF auth._cfg_bool('refresh_token_rotation_enabled') THEN
    UPDATE auth.refresh_tokens SET revoked = true, updated_at = pg_catalog.now() WHERE id = rt.id;
  END IF;
  UPDATE auth.sessions SET refreshed_at = pg_catalog.now(), updated_at = pg_catalog.now() WHERE id = s.id;
  PERFORM auth._audit('token_refreshed', u, req);
  RETURN auth._ok(auth._session_json(u.id, s.id, rt.token_hash));
END $$;

-- POST /token?grant_type=pkce
CREATE FUNCTION auth._grant_pkce(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  code text := req -> 'body' ->> 'auth_code';
  verifier text := req -> 'body' ->> 'code_verifier';
  f auth.flow_state;
  u auth.users;
  expected text;
BEGIN
  IF COALESCE(code, '') = '' OR COALESCE(verifier, '') = '' THEN
    PERFORM auth._raise(400, 'validation_failed', 'invalid request: both auth code and code verifier should be non-empty');
  END IF;
  -- consumed on first use, whatever the outcome
  DELETE FROM auth.flow_state WHERE auth_code_hash = auth._sha256(code) AND kind = 'pkce' RETURNING * INTO f;
  IF f.id IS NULL THEN
    RETURN auth._err(404, 'flow_state_not_found', 'invalid flow state, no valid flow state found');
  END IF;
  IF f.auth_code_issued_at < pg_catalog.now() - pg_catalog.make_interval(secs => auth._cfg_int('flow_state_expiry')) THEN
    RETURN auth._err(400, 'flow_state_expired', 'invalid flow state, flow state has expired');
  END IF;
  expected := CASE f.code_challenge_method
                WHEN 's256' THEN auth._b64url(pg_catalog.sha256(pg_catalog.convert_to(verifier, 'UTF8')))
                ELSE verifier END;
  IF NOT auth._secure_eq(expected, f.code_challenge) THEN
    RETURN auth._err(400, 'bad_code_verifier', 'code challenge does not match previously saved code verifier');
  END IF;
  u := auth._get_user(f.user_id);
  IF u.id IS NULL OR u.deleted_at IS NOT NULL THEN
    RETURN auth._err(404, 'user_not_found', 'User not found');
  END IF;
  RETURN auth._ok(auth._issue_session(u, COALESCE(f.authentication_method, 'otp'), req,
    CASE WHEN f.provider_access_token IS NOT NULL THEN
      auth._strip_nulls(pg_catalog.jsonb_build_object('provider_token', f.provider_access_token,
                                                      'provider_refresh_token', f.provider_refresh_token)) END));
END $$;

CREATE FUNCTION auth._h_token(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
BEGIN
  CASE req -> 'query' ->> 'grant_type'
    WHEN 'password' THEN RETURN auth._grant_password(req);
    WHEN 'refresh_token' THEN RETURN auth._grant_refresh(req);
    WHEN 'pkce' THEN RETURN auth._grant_pkce(req);
    WHEN 'id_token' THEN
      RETURN auth._err(400, 'provider_disabled',
                       'grant_type=id_token is not supported: sign in through /authorize instead');
    ELSE
      RETURN auth._err(400, 'validation_failed', 'unsupported_grant_type');
  END CASE;
END $$;

-- GET /user
CREATE FUNCTION auth._h_user_get(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  s auth.sessions := auth._require_session(req);
BEGIN
  RETURN auth._ok(auth._user_json(auth._get_user(s.user_id)));
END $$;

-- metadata update: merge top-level keys, a null value removes the key
CREATE FUNCTION auth._merge_meta(p_old jsonb, p_new jsonb) RETURNS jsonb
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF p_new IS NULL OR pg_catalog.jsonb_typeof(p_new) = 'null' THEN
    RETURN p_old;
  END IF;
  IF pg_catalog.jsonb_typeof(p_new) <> 'object' THEN
    PERFORM auth._raise(400, 'validation_failed', 'metadata must be a JSON object');
  END IF;
  RETURN auth._strip_nulls(COALESCE(p_old, '{}') || p_new);
END $$;

-- Start an e-mail address change (confirmation to the new address and,
-- with mailer_secure_email_change_enabled, to the current one).
CREATE FUNCTION auth._start_email_change(u auth.users, p_new text, p_redirect text, p_flow uuid) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
  secure boolean := auth._cfg_bool('mailer_secure_email_change_enabled')
                    AND u.email IS NOT NULL AND u.email_confirmed_at IS NOT NULL;
BEGIN
  IF EXISTS (SELECT 1 FROM auth.users WHERE email = p_new AND deleted_at IS NULL AND id <> u.id) THEN
    PERFORM auth._raise(422, 'email_exists', 'A user with this email address has already been registered');
  END IF;
  PERFORM auth._check_frequency(u.id, 'email_change_new');
  UPDATE auth.users
     SET email_change = p_new, email_change_sent_at = pg_catalog.now(),
         email_change_confirm_status = CASE WHEN secure THEN 4 ELSE 0 END, updated_at = pg_catalog.now()
   WHERE id = u.id RETURNING * INTO u;
  PERFORM auth._send_email(u, 'email_change', 'email_change_new', 'email_change', p_new, p_redirect, p_flow, p_new);
  IF secure THEN
    PERFORM auth._send_email(u, 'email_change', 'email_change_current', 'email_change', u.email, p_redirect, p_flow, p_new);
  ELSE
    DELETE FROM auth.one_time_tokens WHERE user_id = u.id AND token_type = 'email_change_current';
  END IF;
END $$;

-- PUT /user
CREATE FUNCTION auth._h_user_put(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  s auth.sessions := auth._require_session(req);
  u auth.users := auth._get_user(s.user_id);
  b jsonb := req -> 'body';
  pw text := b ->> 'password';
  v_email text;
  v_phone text;
  t auth.one_time_tokens;
  redirect text := auth._redirect_target(req -> 'query' ->> 'redirect_to');
BEGIN
  IF pw IS NOT NULL THEN
    PERFORM auth._check_password(pw);
    IF auth._cfg_bool('secure_password_change') AND u.encrypted_password IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM auth.mfa_amr_claims c WHERE c.session_id = s.id
                       AND c.authentication_method = 'recovery'
                       AND c.created_at > pg_catalog.now() - interval '1 hour') THEN
      IF COALESCE(b ->> 'nonce', '') = '' THEN
        PERFORM auth._raise(400, 'reauthentication_needed', 'Password update requires reauthentication');
      END IF;
      t := auth._take_otp(ARRAY['reauthentication'], COALESCE(u.email, u.phone), b ->> 'nonce');
      IF t.id IS NULL OR t.user_id <> u.id THEN
        RETURN auth._err(400, 'reauthentication_not_valid', 'Requires a valid reauthentication nonce');
      END IF;
    END IF;
    IF u.encrypted_password IS NOT NULL AND auth._password_ok(u.encrypted_password, pw) THEN
      PERFORM auth._raise(422, 'same_password', 'New password should be different from the old password.');
    END IF;
    UPDATE auth.users SET encrypted_password = auth._hash_password(pw), updated_at = pg_catalog.now()
     WHERE id = u.id RETURNING * INTO u;
    PERFORM auth._audit('user_updated_password', u, req);
  END IF;
  IF b ? 'data' THEN
    UPDATE auth.users SET raw_user_meta_data = auth._merge_meta(raw_user_meta_data, b -> 'data'),
                          updated_at = pg_catalog.now()
     WHERE id = u.id RETURNING * INTO u;
  END IF;
  v_email := auth._norm_email(b ->> 'email');
  IF v_email IS NOT NULL AND v_email IS DISTINCT FROM u.email THEN
    IF NOT auth._cfg_bool('external_email_enabled') THEN
      PERFORM auth._raise(422, 'email_provider_disabled', 'Email logins are disabled');
    END IF;
    PERFORM auth._start_email_change(u, v_email, redirect, auth._pkce_flow(b, 'email_change'));
  END IF;
  v_phone := auth._norm_phone(b ->> 'phone');
  IF v_phone IS NOT NULL AND v_phone IS DISTINCT FROM u.phone THEN
    IF EXISTS (SELECT 1 FROM auth.users WHERE phone = v_phone AND deleted_at IS NULL AND id <> u.id) THEN
      PERFORM auth._raise(422, 'phone_exists', 'A user with this phone number has already been registered');
    END IF;
    PERFORM auth._check_frequency(u.id, 'phone_change');
    UPDATE auth.users SET phone_change = v_phone, phone_change_sent_at = pg_catalog.now()
     WHERE id = u.id RETURNING * INTO u;
    PERFORM auth._send_sms(u, 'phone_change', v_phone);
  END IF;
  PERFORM auth._audit('user_modified', u, req);
  RETURN auth._ok(auth._user_json(auth._get_user(u.id)));
END $$;

-- POST /logout?scope=global|local|others
CREATE FUNCTION auth._h_logout(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  scope text := COALESCE(req -> 'query' ->> 'scope', 'global');
  s auth.sessions;
BEGIN
  IF scope NOT IN ('global', 'local', 'others') THEN
    PERFORM auth._raise(400, 'validation_failed', 'Unsupported logout scope: use global, local or others');
  END IF;
  s := auth._require_session(req);
  IF scope = 'local' THEN
    DELETE FROM auth.sessions WHERE id = s.id;
  ELSIF scope = 'others' THEN
    DELETE FROM auth.sessions WHERE user_id = s.user_id AND id <> s.id;
  ELSE
    DELETE FROM auth.sessions WHERE user_id = s.user_id;
  END IF;
  PERFORM auth._audit('logout', auth._get_user(s.user_id), req, pg_catalog.jsonb_build_object('scope', scope));
  RETURN auth._ok(NULL, 204);
END $$;

-- POST /recover
CREATE FUNCTION auth._h_recover(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  v_email text := auth._norm_email(b ->> 'email');
  u auth.users;
BEGIN
  IF v_email IS NULL THEN
    PERFORM auth._raise(400, 'validation_failed', 'Password recovery requires an email');
  END IF;
  SELECT * INTO u FROM auth.users WHERE email = v_email AND deleted_at IS NULL FOR UPDATE;
  IF FOUND THEN
    PERFORM auth._check_frequency(u.id, 'recovery');
    PERFORM auth._send_email(u, 'recovery', 'recovery', 'recovery', v_email,
                             auth._redirect_target(req -> 'query' ->> 'redirect_to'),
                             auth._pkce_flow(b, 'recovery'));
    UPDATE auth.users SET recovery_sent_at = pg_catalog.now() WHERE id = u.id;
    PERFORM auth._audit('user_recovery_requested', u, req);
  END IF;
  RETURN auth._ok('{}');   -- the same answer whether or not the account exists
END $$;

-- POST /otp: magic link / e-mail OTP, or SMS OTP through sms_hook
CREATE FUNCTION auth._h_otp(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  v_email text := auth._norm_email(b ->> 'email');
  v_phone text := auth._norm_phone(b ->> 'phone');
  create_user boolean := COALESCE((b ->> 'create_user')::boolean, true);
  data jsonb := COALESCE(b -> 'data', '{}');
  redirect text := auth._redirect_target(req -> 'query' ->> 'redirect_to');
  u auth.users;
  msgid text;
BEGIN
  IF v_email IS NOT NULL THEN
    IF NOT auth._cfg_bool('external_email_enabled') THEN
      PERFORM auth._raise(422, 'email_provider_disabled', 'Email logins are disabled');
    END IF;
    SELECT * INTO u FROM auth.users WHERE email = v_email AND deleted_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN
      IF NOT create_user OR auth._cfg_bool('disable_signup') THEN
        PERFORM auth._raise(422, 'otp_disabled', 'Signups not allowed for otp');
      END IF;
      u := auth._create_user(v_email, NULL, NULL, data, '{}', 'email', false, false);
      PERFORM auth._audit('user_signedup', u, req, '{"provider": "email"}');
    END IF;
    PERFORM auth._check_frequency(u.id, 'magiclink');
    PERFORM auth._send_email(u, 'magic_link', 'magiclink', 'magiclink', v_email, redirect, auth._pkce_flow(b, 'otp'));
    IF u.email_confirmed_at IS NULL THEN
      UPDATE auth.users SET confirmation_sent_at = pg_catalog.now() WHERE id = u.id;
    ELSE
      UPDATE auth.users SET recovery_sent_at = pg_catalog.now() WHERE id = u.id;
    END IF;
    RETURN auth._ok('{}');
  ELSIF v_phone IS NOT NULL THEN
    IF NOT auth._cfg_bool('external_phone_enabled') THEN
      PERFORM auth._raise(422, 'phone_provider_disabled', 'Unsupported phone provider');
    END IF;
    SELECT * INTO u FROM auth.users WHERE phone = v_phone AND deleted_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN
      IF NOT create_user OR auth._cfg_bool('disable_signup') THEN
        PERFORM auth._raise(422, 'otp_disabled', 'Signups not allowed for otp');
      END IF;
      u := auth._create_user(NULL, v_phone, NULL, data, '{}', 'phone', false, false);
      PERFORM auth._audit('user_signedup', u, req, '{"provider": "phone"}');
    END IF;
    PERFORM auth._check_frequency(u.id, 'sms');
    msgid := auth._send_sms(u, 'sms', v_phone, COALESCE(NULLIF(b ->> 'channel', ''), 'sms'));
    RETURN auth._ok(pg_catalog.jsonb_build_object('message_id', msgid));
  END IF;
  PERFORM auth._raise(400, 'validation_failed', 'An email address or phone number is required');
  RETURN NULL;
END $$;

-- token kinds accepted by a verification type
CREATE FUNCTION auth._verify_kinds(p_type text) RETURNS text[]
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  RETURN CASE p_type
    WHEN 'signup' THEN ARRAY['confirmation', 'magiclink']
    WHEN 'invite' THEN ARRAY['invite']
    WHEN 'magiclink' THEN ARRAY['magiclink', 'confirmation']
    WHEN 'email' THEN ARRAY['confirmation', 'magiclink', 'invite']
    WHEN 'recovery' THEN ARRAY['recovery']
    WHEN 'email_change' THEN ARRAY['email_change_new', 'email_change_current']
    WHEN 'sms' THEN ARRAY['sms']
    WHEN 'phone_change' THEN ARRAY['phone_change']
    ELSE NULL END;
END $$;

CREATE FUNCTION auth._amr_for(p_kind text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE p_kind WHEN 'invite' THEN 'invite' WHEN 'recovery' THEN 'recovery'
                     WHEN 'email_change_new' THEN 'email_change' WHEN 'email_change_current' THEN 'email_change'
                     ELSE 'otp' END
$$;

-- Apply a consumed one-time token; false while an e-mail change still
-- waits for its other confirmation.
CREATE FUNCTION auth._apply_ott(t auth.one_time_tokens, req jsonb) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
  u auth.users;
  st int;
BEGIN
  SELECT * INTO u FROM auth.users WHERE id = t.user_id AND deleted_at IS NULL FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._raise(403, 'otp_expired', 'Token has expired or is invalid');
  END IF;
  IF u.banned_until IS NOT NULL AND u.banned_until > pg_catalog.now() THEN
    PERFORM auth._raise(403, 'user_banned', 'User is banned');
  END IF;
  IF t.token_type IN ('confirmation', 'invite', 'magiclink', 'recovery') THEN
    IF u.email IS DISTINCT FROM t.relates_to THEN
      PERFORM auth._raise(403, 'otp_expired', 'Token has expired or is invalid');
    END IF;
    IF u.email_confirmed_at IS NULL AND t.token_type <> 'confirmation' THEN
      -- first proof of the address through a link the account holder did
      -- not set a password with: drop a password someone else may have
      -- chosen when pre-registering the address
      UPDATE auth.users SET encrypted_password = NULL WHERE id = u.id;
      DELETE FROM auth.sessions WHERE user_id = u.id;
    END IF;
    UPDATE auth.users SET email_confirmed_at = COALESCE(email_confirmed_at, pg_catalog.now()), updated_at = pg_catalog.now()
     WHERE id = u.id RETURNING * INTO u;
    PERFORM auth._sync_email_identity(u);
    IF t.token_type IN ('confirmation', 'invite') THEN
      PERFORM auth._audit('user_signedup', u, req, pg_catalog.jsonb_build_object('confirmed', t.token_type));
    END IF;
  ELSIF t.token_type IN ('email_change_new', 'email_change_current') THEN
    IF u.email_change IS NULL
       OR (t.token_type = 'email_change_new' AND t.relates_to IS DISTINCT FROM u.email_change)
       OR (t.token_type = 'email_change_current' AND t.relates_to IS DISTINCT FROM u.email) THEN
      PERFORM auth._raise(403, 'otp_expired', 'Token has expired or is invalid');
    END IF;
    st := u.email_change_confirm_status | CASE t.token_type WHEN 'email_change_current' THEN 1 ELSE 2 END;
    IF (st & 2) = 0 OR ((st & 4) <> 0 AND (st & 1) = 0) THEN
      UPDATE auth.users SET email_change_confirm_status = st WHERE id = u.id;
      RETURN false;
    END IF;
    IF EXISTS (SELECT 1 FROM auth.users WHERE email = u.email_change AND deleted_at IS NULL AND id <> u.id) THEN
      PERFORM auth._raise(422, 'email_exists', 'A user with this email address has already been registered');
    END IF;
    UPDATE auth.users
       SET email = email_change, email_change = NULL, email_change_confirm_status = 0,
           email_confirmed_at = pg_catalog.now(), is_anonymous = false, updated_at = pg_catalog.now()
     WHERE id = u.id RETURNING * INTO u;
    DELETE FROM auth.one_time_tokens WHERE user_id = u.id AND token_type IN ('email_change_new', 'email_change_current');
    PERFORM auth._sync_email_identity(u);
    PERFORM auth._audit('user_modified', u, req, '{"email_change": true}');
  ELSIF t.token_type = 'sms' THEN
    IF u.phone IS DISTINCT FROM t.relates_to THEN
      PERFORM auth._raise(403, 'otp_expired', 'Token has expired or is invalid');
    END IF;
    UPDATE auth.users SET phone_confirmed_at = COALESCE(phone_confirmed_at, pg_catalog.now()), updated_at = pg_catalog.now()
     WHERE id = u.id;
    UPDATE auth.identities SET identity_data = identity_data || '{"phone_verified": true}'
     WHERE user_id = u.id AND provider = 'phone';
  ELSIF t.token_type = 'phone_change' THEN
    IF u.phone_change IS DISTINCT FROM t.relates_to THEN
      PERFORM auth._raise(403, 'otp_expired', 'Token has expired or is invalid');
    END IF;
    UPDATE auth.users SET phone = phone_change, phone_change = NULL, phone_confirmed_at = pg_catalog.now(),
                          is_anonymous = false, updated_at = pg_catalog.now()
     WHERE id = u.id RETURNING * INTO u;
    INSERT INTO auth.identities (provider_id, user_id, identity_data, provider)
    VALUES (u.id::text, u.id, pg_catalog.jsonb_build_object('sub', u.id::text, 'phone', u.phone, 'phone_verified', true), 'phone')
    ON CONFLICT (provider_id, provider) DO UPDATE SET identity_data = EXCLUDED.identity_data, updated_at = pg_catalog.now();
    UPDATE auth.users SET raw_app_meta_data = auth._add_provider(raw_app_meta_data, 'phone') WHERE id = u.id;
  ELSE
    PERFORM auth._raise(403, 'otp_expired', 'Token has expired or is invalid');
  END IF;
  RETURN true;
END $$;

-- POST /verify
CREATE FUNCTION auth._h_verify_post(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  vtype text := b ->> 'type';
  kinds text[] := auth._verify_kinds(vtype);
  t auth.one_time_tokens;
  relates text;
BEGIN
  IF kinds IS NULL THEN
    PERFORM auth._raise(400, 'validation_failed', 'Verify requires a verification type');
  END IF;
  IF COALESCE(b ->> 'token_hash', '') <> '' THEN
    t := auth._take_link(kinds, b ->> 'token_hash');
  ELSIF COALESCE(b ->> 'token', '') <> '' THEN
    relates := CASE WHEN vtype IN ('sms', 'phone_change') THEN auth._norm_phone(b ->> 'phone')
                    ELSE auth._norm_email(b ->> 'email') END;
    IF relates IS NULL THEN
      PERFORM auth._raise(400, 'validation_failed', 'Verify requires the email or phone the token was sent to');
    END IF;
    t := auth._take_otp(kinds, relates, b ->> 'token');
  ELSE
    PERFORM auth._raise(400, 'validation_failed', 'Verify requires either a token or a token hash');
  END IF;
  IF t.id IS NULL THEN
    RETURN auth._err(403, 'otp_expired', 'Token has expired or is invalid');
  END IF;
  IF NOT auth._apply_ott(t, req) THEN
    RETURN auth._ok(pg_catalog.jsonb_build_object('msg',
      'Confirmation link accepted. Please proceed to confirm link sent to the other email'));
  END IF;
  RETURN auth._ok(auth._issue_session(auth._get_user(t.user_id), auth._amr_for(t.token_type), req));
END $$;

-- GET /verify?token=...&type=...&redirect_to=...  (e-mailed links)
CREATE FUNCTION auth._h_verify_get(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  q jsonb := req -> 'query';
  kinds text[] := auth._verify_kinds(q ->> 'type');
  t auth.one_time_tokens;
  redirect text := auth._redirect_target(q ->> 'redirect_to');
  done boolean;
  code text;
  sess jsonb;
  msg text;
  det jsonb;
BEGIN
  IF kinds IS NOT NULL THEN
    t := auth._take_link(kinds, q ->> 'token');
  END IF;
  IF t.id IS NULL THEN
    RETURN auth._redirect(auth._url_with_fragment(redirect, '{"error": "access_denied", "error_code": "otp_expired",
      "error_description": "Email link is invalid or has expired"}'));
  END IF;
  IF COALESCE(q ->> 'redirect_to', '') = '' AND t.redirect_to IS NOT NULL THEN
    redirect := auth._redirect_target(t.redirect_to);
  END IF;
  BEGIN
    done := auth._apply_ott(t, req);
    IF done AND t.flow_state_id IS NOT NULL THEN
      code := auth._pkce_code(t.flow_state_id, t.user_id, auth._amr_for(t.token_type));
    ELSIF done THEN
      sess := auth._issue_session(auth._get_user(t.user_id), auth._amr_for(t.token_type), req);
    END IF;
  EXCEPTION WHEN SQLSTATE 'AUTHE' THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RETURN auth._redirect(auth._url_with_fragment(redirect, pg_catalog.jsonb_build_object(
      'error', 'access_denied', 'error_code', 'otp_expired', 'error_description', msg)));
  END;
  IF NOT done THEN
    RETURN auth._redirect(auth._url_with_fragment(redirect, '{"message": "Confirmation link accepted. Please proceed to confirm link sent to the other email"}'));
  END IF;
  IF t.flow_state_id IS NOT NULL THEN
    IF code IS NULL THEN
      RETURN auth._redirect(auth._url_with_query(redirect, '{"error": "invalid_request", "error_code": "flow_state_not_found",
        "error_description": "invalid flow state"}'));
    END IF;
    RETURN auth._redirect(auth._url_with_query(redirect, pg_catalog.jsonb_build_object('code', code)));
  END IF;
  RETURN auth._redirect(auth._url_with_fragment(redirect, pg_catalog.jsonb_build_object(
    'access_token', sess ->> 'access_token', 'expires_at', sess ->> 'expires_at',
    'expires_in', sess ->> 'expires_in', 'refresh_token', sess ->> 'refresh_token',
    'token_type', 'bearer', 'type', q ->> 'type')));
END $$;

-- POST /resend
CREATE FUNCTION auth._h_resend(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  vtype text := b ->> 'type';
  redirect text := auth._redirect_target(req -> 'query' ->> 'redirect_to');
  v_email text;
  v_phone text;
  u auth.users;
  msgid text;
BEGIN
  IF vtype IN ('signup', 'email_change') THEN
    v_email := auth._norm_email(b ->> 'email');
    IF v_email IS NULL THEN
      PERFORM auth._raise(400, 'validation_failed', 'Resend requires an email');
    END IF;
  ELSIF vtype IN ('sms', 'phone_change') THEN
    v_phone := auth._norm_phone(b ->> 'phone');
    IF v_phone IS NULL THEN
      PERFORM auth._raise(400, 'validation_failed', 'Resend requires a phone number');
    END IF;
  ELSE
    PERFORM auth._raise(400, 'validation_failed', 'Missing one of these types: signup, email_change, sms, phone_change');
  END IF;

  IF vtype = 'signup' THEN
    SELECT * INTO u FROM auth.users WHERE email = v_email AND deleted_at IS NULL AND email_confirmed_at IS NULL FOR UPDATE;
    IF FOUND THEN
      PERFORM auth._check_frequency(u.id, 'confirmation');
      PERFORM auth._send_email(u, 'confirmation', 'confirmation', 'signup', v_email, redirect, auth._pkce_flow(b, 'otp'));
      UPDATE auth.users SET confirmation_sent_at = pg_catalog.now() WHERE id = u.id;
    END IF;
  ELSIF vtype = 'email_change' THEN
    SELECT * INTO u FROM auth.users
     WHERE (email = v_email OR email_change = v_email) AND email_change IS NOT NULL AND deleted_at IS NULL FOR UPDATE;
    IF FOUND THEN
      PERFORM auth._start_email_change(u, u.email_change, redirect, auth._pkce_flow(b, 'email_change'));
    END IF;
  ELSIF vtype = 'sms' THEN
    SELECT * INTO u FROM auth.users WHERE phone = v_phone AND deleted_at IS NULL AND phone_confirmed_at IS NULL FOR UPDATE;
    IF FOUND THEN
      PERFORM auth._check_frequency(u.id, 'sms');
      msgid := auth._send_sms(u, 'sms', v_phone);
    END IF;
  ELSE
    SELECT * INTO u FROM auth.users WHERE phone_change = v_phone AND deleted_at IS NULL FOR UPDATE;
    IF FOUND THEN
      PERFORM auth._check_frequency(u.id, 'phone_change');
      msgid := auth._send_sms(u, 'phone_change', v_phone);
    END IF;
  END IF;
  RETURN auth._ok(CASE WHEN v_phone IS NOT NULL THEN pg_catalog.jsonb_build_object('message_id', msgid) ELSE '{}' END);
END $$;

-- GET /reauthenticate: a one-time code (the "nonce" of PUT /user)
CREATE FUNCTION auth._h_reauthenticate(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  s auth.sessions := auth._require_session(req);
  u auth.users := auth._get_user(s.user_id);
BEGIN
  PERFORM auth._check_frequency(u.id, 'reauthentication');
  IF u.email IS NOT NULL THEN
    PERFORM auth._send_email(u, 'reauthentication', 'reauthentication', 'reauthentication', u.email, NULL, NULL);
  ELSIF u.phone IS NOT NULL THEN
    PERFORM auth._send_sms(u, 'reauthentication', u.phone);
  ELSE
    PERFORM auth._raise(422, 'reauthentication_not_valid', 'Reauthentication requires an email or a phone number');
  END IF;
  UPDATE auth.users SET reauthentication_sent_at = pg_catalog.now() WHERE id = u.id;
  RETURN auth._ok('{}');
END $$;

-- ----------------------------------------------------------------
-- OAuth 2.0 / OpenID Connect sign-in
-- ----------------------------------------------------------------

-- GET /authorize?provider=...  (and /user/identities/authorize for linking)
CREATE FUNCTION auth._h_authorize(req jsonb, p_link_user uuid DEFAULT NULL) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  q jsonb := req -> 'query';
  p auth.providers;
  redirect text := auth._redirect_target(q ->> 'redirect_to');
  ch text := NULLIF(q ->> 'code_challenge', '');
  chm text := pg_catalog.lower(COALESCE(q ->> 'code_challenge_method', ''));
  state text := auth._random_token(32);
  verifier text := auth._random_token(48);
  nonce text := auth._random_token(16);
  scopes text;
  params jsonb;
  url text;
BEGIN
  SELECT * INTO p FROM auth.providers WHERE name = pg_catalog.lower(COALESCE(q ->> 'provider', '')) AND enabled;
  IF NOT FOUND THEN
    PERFORM auth._raise(400, 'validation_failed', 'Unsupported provider: provider is not enabled');
  END IF;
  IF ch IS NOT NULL AND (chm NOT IN ('s256', 'plain') OR ch !~ '^[A-Za-z0-9._~-]{43,128}$') THEN
    PERFORM auth._raise(400, 'validation_failed', 'invalid code challenge');
  END IF;
  SELECT pg_catalog.string_agg(DISTINCT x, ' ') INTO scopes
    FROM pg_catalog.regexp_split_to_table(p.scopes || ' ' || COALESCE(q ->> 'scopes', ''), '[\s,]+') x
   WHERE x <> '';
  INSERT INTO auth.flow_state (kind, state_hash, code_challenge, code_challenge_method, provider_type,
                               provider_code_verifier, nonce, scopes, redirect_to, link_user_id,
                               authentication_method)
  VALUES ('oauth', auth._sha256(state), ch, CASE WHEN ch IS NOT NULL THEN chm END, p.name,
          verifier, nonce, scopes, redirect, p_link_user, 'oauth');
  params := pg_catalog.jsonb_build_object(
    'client_id', p.client_id, 'redirect_uri', auth._api_url() || '/callback', 'response_type', 'code',
    'scope', scopes, 'state', state,
    'code_challenge', auth._b64url(pg_catalog.sha256(pg_catalog.convert_to(verifier, 'UTF8'))),
    'code_challenge_method', 'S256')
    || CASE WHEN p.kind IN ('google', 'oidc') THEN pg_catalog.jsonb_build_object('nonce', nonce) ELSE '{}' END
    || COALESCE((SELECT pg_catalog.jsonb_object_agg(e.key, e.value) FROM pg_catalog.jsonb_each(q) e
                  WHERE e.key IN ('access_type', 'prompt', 'login_hint', 'hd', 'include_granted_scopes',
                                  'display', 'ui_locales', 'max_age')
                    AND pg_catalog.jsonb_typeof(e.value) = 'string'), '{}');
  url := auth._url_with_query(p.authorize_url, params);
  IF COALESCE(q ->> 'skip_http_redirect', 'false') = 'true' THEN
    RETURN auth._ok(pg_catalog.jsonb_build_object('url', url));
  END IF;
  RETURN auth._redirect(url, 302);
END $$;

-- The profile of the signed-in provider user, as identity_data.
-- OpenID Connect ID tokens are taken from the token endpoint's response,
-- which came straight from the provider over the TLS connection
-- authenticated with the client secret (OIDC Core 3.1.3.7, step 6), so
-- they are checked for issuer, audience, expiry and nonce but their
-- signature is not verified; the userinfo endpoint is preferred when set.
CREATE FUNCTION auth._oauth_profile(p auth.providers, tok jsonb, p_nonce text) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
  access text := tok ->> 'access_token';
  t int := auth._cfg_int('http_timeout_ms');
  hdrs text[] := ARRAY['Authorization: Bearer ' || access, 'Accept: application/json'];
  r record;
  j jsonb;
  claims jsonb;
  e jsonb;
  email text;
  verified boolean := false;
BEGIN
  IF p.kind = 'github' THEN
    SELECT * INTO r FROM auth._http_fetch('GET', COALESCE(p.userinfo_url, 'https://api.github.com/user'),
                                          ARRAY['Authorization: Bearer ' || access, 'Accept: application/vnd.github+json'], NULL, t);
    IF r.status <> 200 THEN
      RAISE EXCEPTION 'userinfo request failed with HTTP %', r.status;
    END IF;
    j := r.body::jsonb;
    email := j ->> 'email';
    SELECT * INTO r FROM auth._http_fetch('GET',
             pg_catalog.regexp_replace(COALESCE(p.userinfo_url, 'https://api.github.com/user'), '/user$', '/user/emails'),
             ARRAY['Authorization: Bearer ' || access, 'Accept: application/vnd.github+json'], NULL, t);
    IF r.status = 200 AND pg_catalog.jsonb_typeof(r.body::jsonb) = 'array' THEN
      SELECT x INTO e FROM pg_catalog.jsonb_array_elements(r.body::jsonb) x
       WHERE (x ->> 'verified')::boolean
       ORDER BY (x ->> 'primary')::boolean DESC NULLS LAST LIMIT 1;
      IF e IS NOT NULL THEN
        email := e ->> 'email';
        verified := true;
      END IF;
    END IF;
    RETURN auth._strip_nulls(pg_catalog.jsonb_build_object(
      'iss', 'https://api.github.com', 'sub', j ->> 'id', 'provider_id', j ->> 'id',
      'email', pg_catalog.lower(email), 'email_verified', verified, 'phone_verified', false,
      'name', j ->> 'name', 'full_name', j ->> 'name', 'user_name', j ->> 'login',
      'preferred_username', j ->> 'login', 'avatar_url', j ->> 'avatar_url'));
  END IF;

  IF tok ? 'id_token' THEN
    claims := pg_catalog.convert_from(auth._b64url_decode(pg_catalog.split_part(tok ->> 'id_token', '.', 2)), 'UTF8')::jsonb;
    IF p.issuer IS NOT NULL AND p.issuer <> '' AND claims ->> 'iss' IS DISTINCT FROM p.issuer
       AND NOT (p.kind = 'google' AND claims ->> 'iss' = 'accounts.google.com') THEN
      RAISE EXCEPTION 'ID token issuer % does not match %', claims ->> 'iss', p.issuer;
    END IF;
    IF NOT (claims -> 'aud' = pg_catalog.to_jsonb(p.client_id)
            OR (pg_catalog.jsonb_typeof(claims -> 'aud') = 'array' AND claims -> 'aud' ? p.client_id)) THEN
      RAISE EXCEPTION 'ID token audience does not match the client id';
    END IF;
    IF (claims ->> 'exp')::numeric < EXTRACT(epoch FROM pg_catalog.now()) - 60 THEN
      RAISE EXCEPTION 'ID token expired';
    END IF;
    IF claims ? 'nonce' AND NOT auth._secure_eq(claims ->> 'nonce', p_nonce) THEN
      RAISE EXCEPTION 'ID token nonce mismatch';
    END IF;
  END IF;
  IF p.userinfo_url IS NOT NULL AND p.userinfo_url <> '' THEN
    SELECT * INTO r FROM auth._http_fetch('GET', p.userinfo_url, hdrs, NULL, t);
    IF r.status <> 200 THEN
      RAISE EXCEPTION 'userinfo request failed with HTTP %', r.status;
    END IF;
    j := r.body::jsonb;
    IF claims IS NOT NULL AND j ->> 'sub' IS DISTINCT FROM claims ->> 'sub' THEN
      RAISE EXCEPTION 'userinfo subject does not match the ID token';
    END IF;
    claims := COALESCE(claims, '{}') || j;
  END IF;
  IF claims IS NULL OR COALESCE(claims ->> 'sub', '') = '' THEN
    RAISE EXCEPTION 'the provider returned no subject';
  END IF;
  RETURN auth._strip_nulls(pg_catalog.jsonb_build_object(
    'iss', COALESCE(claims ->> 'iss', p.issuer), 'sub', claims ->> 'sub', 'provider_id', claims ->> 'sub',
    'email', pg_catalog.lower(claims ->> 'email'),
    'email_verified', COALESCE((claims ->> 'email_verified')::boolean, false), 'phone_verified', false,
    'name', claims ->> 'name', 'full_name', claims ->> 'name', 'picture', claims ->> 'picture',
    'avatar_url', claims ->> 'picture', 'preferred_username', claims ->> 'preferred_username',
    'user_name', claims ->> 'preferred_username'));
END $$;

-- Find, link or create the user of a provider identity.
CREATE FUNCTION auth._oauth_user(p auth.providers, prof jsonb, p_link_user uuid, req jsonb) RETURNS auth.users
LANGUAGE plpgsql AS $$
DECLARE
  ident auth.identities;
  u auth.users;
  v_email text := pg_catalog.lower(prof ->> 'email');
  verified boolean := COALESCE((prof ->> 'email_verified')::boolean, false);
BEGIN
  SELECT * INTO ident FROM auth.identities WHERE provider = p.name AND provider_id = prof ->> 'sub';
  IF p_link_user IS NOT NULL THEN
    IF ident.id IS NOT NULL AND ident.user_id <> p_link_user THEN
      PERFORM auth._raise(422, 'identity_already_exists', 'Identity is already linked to another user');
    END IF;
    u := auth._get_user(p_link_user);
    PERFORM auth._audit('identity_linked', u, req, pg_catalog.jsonb_build_object('provider', p.name));
  ELSIF ident.id IS NOT NULL THEN
    u := auth._get_user(ident.user_id);
  ELSE
    IF v_email IS NOT NULL AND verified THEN
      SELECT * INTO u FROM auth.users WHERE email = v_email AND deleted_at IS NULL;
    END IF;
    IF u.id IS NULL THEN
      IF auth._cfg_bool('disable_signup') THEN
        PERFORM auth._raise(422, 'signup_disabled', 'Signups not allowed for this instance');
      END IF;
      IF v_email IS NOT NULL AND EXISTS (SELECT 1 FROM auth.users WHERE email = v_email AND deleted_at IS NULL) THEN
        v_email := NULL;     -- unverified address of another account: not taken over
      END IF;
      u := auth._create_user(v_email, NULL, NULL, prof, '{}', p.name, verified, false);
      PERFORM auth._audit('user_signedup', u, req, pg_catalog.jsonb_build_object('provider', p.name));
    ELSE
      IF u.email_confirmed_at IS NULL THEN
        -- the provider proved the address; an unconfirmed password is not trusted
        UPDATE auth.users SET encrypted_password = NULL WHERE id = u.id;
        DELETE FROM auth.sessions WHERE user_id = u.id;
      END IF;
      PERFORM auth._audit('identity_linked', u, req, pg_catalog.jsonb_build_object('provider', p.name));
    END IF;
  END IF;
  IF u.id IS NULL OR u.deleted_at IS NOT NULL THEN
    PERFORM auth._raise(404, 'user_not_found', 'User not found');
  END IF;
  INSERT INTO auth.identities (provider_id, user_id, identity_data, provider, last_sign_in_at)
  VALUES (prof ->> 'sub', u.id, prof, p.name, pg_catalog.now())
  ON CONFLICT (provider_id, provider) DO UPDATE
    SET identity_data = EXCLUDED.identity_data, last_sign_in_at = pg_catalog.now(), updated_at = pg_catalog.now();
  UPDATE auth.users
     SET raw_app_meta_data = auth._add_provider(raw_app_meta_data, p.name),
         raw_user_meta_data = raw_user_meta_data || prof,
         email_confirmed_at = CASE WHEN email_confirmed_at IS NULL AND verified AND email = v_email
                                   THEN pg_catalog.now() ELSE email_confirmed_at END,
         updated_at = pg_catalog.now()
   WHERE id = u.id RETURNING * INTO u;
  RETURN u;
END $$;

CREATE FUNCTION auth._oauth_error(p_redirect text, p_pkce boolean, p_code text, p_desc text) RETURNS auth.http_response
LANGUAGE sql STABLE AS $$
  SELECT auth._redirect(
    CASE WHEN p_pkce THEN auth._url_with_query(p_redirect, pg_catalog.jsonb_build_object(
                            'error', 'server_error', 'error_code', p_code, 'error_description', p_desc))
         ELSE auth._url_with_fragment(p_redirect, pg_catalog.jsonb_build_object(
                            'error', 'server_error', 'error_code', p_code, 'error_description', p_desc)) END, 302)
$$;

-- GET /callback?code=...&state=...  (the provider redirects here)
CREATE FUNCTION auth._h_callback(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  q jsonb := req -> 'query';
  f auth.flow_state;
  p auth.providers;
  pkce boolean;
  r record;
  tok jsonb;
  prof jsonb;
  u auth.users;
  fid uuid;
  code text;
  sess jsonb;
  form jsonb;
  hdrs text[];
  msg text;
BEGIN
  DELETE FROM auth.flow_state WHERE kind = 'oauth' AND state_hash = auth._sha256(COALESCE(q ->> 'state', ''))
  RETURNING * INTO f;
  IF f.id IS NULL THEN
    RETURN auth._redirect(auth._url_with_query(auth._cfg('site_url'), '{"error": "invalid_request",
      "error_code": "bad_oauth_state", "error_description": "OAuth state parameter missing or invalid"}'), 302);
  END IF;
  pkce := f.code_challenge IS NOT NULL;
  IF f.created_at < pg_catalog.now() - pg_catalog.make_interval(secs => auth._cfg_int('flow_state_expiry')) THEN
    RETURN auth._oauth_error(f.redirect_to, pkce, 'flow_state_expired', 'OAuth state has expired');
  END IF;
  IF q ? 'error' THEN
    RETURN auth._redirect(
      (CASE WHEN pkce THEN auth._url_with_query(f.redirect_to, pg_catalog.jsonb_build_object(
                             'error', pg_catalog.left(q ->> 'error', 100), 'error_code', 'provider_error',
                             'error_description', pg_catalog.left(COALESCE(q ->> 'error_description', ''), 500)))
            ELSE auth._url_with_fragment(f.redirect_to, pg_catalog.jsonb_build_object(
                             'error', pg_catalog.left(q ->> 'error', 100), 'error_code', 'provider_error',
                             'error_description', pg_catalog.left(COALESCE(q ->> 'error_description', ''), 500))) END), 302);
  END IF;
  SELECT * INTO p FROM auth.providers WHERE name = f.provider_type AND enabled;
  IF NOT FOUND OR COALESCE(q ->> 'code', '') = '' THEN
    RETURN auth._oauth_error(f.redirect_to, pkce, 'bad_oauth_callback', 'OAuth callback with missing code or disabled provider');
  END IF;

  BEGIN
    form := pg_catalog.jsonb_build_object('grant_type', 'authorization_code', 'code', q ->> 'code',
                                          'redirect_uri', auth._api_url() || '/callback',
                                          'code_verifier', f.provider_code_verifier, 'client_id', p.client_id);
    hdrs := ARRAY['Content-Type: application/x-www-form-urlencoded', 'Accept: application/json'];
    IF p.token_auth_method = 'client_secret_basic' THEN
      hdrs := hdrs || ('Authorization: Basic ' || pg_catalog.translate(pg_catalog.encode(pg_catalog.convert_to(
                auth._urlencode(p.client_id) || ':' || auth._urlencode(p.client_secret), 'UTF8'), 'base64'), E'\n', ''));
    ELSE
      form := form || pg_catalog.jsonb_build_object('client_secret', p.client_secret);
    END IF;
    SELECT * INTO r FROM auth._http_fetch('POST', p.token_url, hdrs, auth._form(form), auth._cfg_int('http_timeout_ms'));
    IF r.status <> 200 THEN
      RAISE EXCEPTION 'token endpoint answered HTTP %', r.status;
    END IF;
    tok := r.body::jsonb;
    IF COALESCE(tok ->> 'access_token', '') = '' THEN
      RAISE EXCEPTION 'token endpoint returned no access token';
    END IF;
    prof := auth._oauth_profile(p, tok, f.nonce);
  EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RAISE WARNING 'pg_auth: OAuth sign-in with % failed: %', p.name, msg;
    RETURN auth._oauth_error(f.redirect_to, pkce, 'unexpected_failure', 'Unable to exchange external code');
  END;

  BEGIN
    u := auth._oauth_user(p, prof, f.link_user_id, req);
    IF pkce THEN
      INSERT INTO auth.flow_state (kind, code_challenge, code_challenge_method, provider_type,
                                   provider_access_token, provider_refresh_token, authentication_method)
      VALUES ('pkce', f.code_challenge, f.code_challenge_method, p.name,
              tok ->> 'access_token', tok ->> 'refresh_token', 'oauth')
      RETURNING id INTO fid;
      code := auth._pkce_code(fid, u.id, 'oauth');
    ELSE
      sess := auth._issue_session(u, 'oauth', req);
    END IF;
  EXCEPTION WHEN SQLSTATE 'AUTHE' THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RETURN auth._oauth_error(f.redirect_to, pkce, 'access_denied', msg);
  END;
  IF pkce THEN
    RETURN auth._redirect(auth._url_with_query(f.redirect_to, pg_catalog.jsonb_build_object('code', code)), 302);
  END IF;
  RETURN auth._redirect(auth._url_with_fragment(f.redirect_to, auth._strip_nulls(pg_catalog.jsonb_build_object(
    'access_token', sess ->> 'access_token', 'expires_at', sess ->> 'expires_at', 'expires_in', sess ->> 'expires_in',
    'provider_token', tok ->> 'access_token', 'provider_refresh_token', tok ->> 'refresh_token',
    'refresh_token', sess ->> 'refresh_token', 'token_type', 'bearer'))), 302);
END $$;

-- DELETE /user/identities/{id}
CREATE FUNCTION auth._h_unlink_identity(req jsonb, p_id uuid) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  s auth.sessions := auth._require_session(req);
  ident auth.identities;
BEGIN
  SELECT * INTO ident FROM auth.identities WHERE id = p_id AND user_id = s.user_id FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._raise(404, 'identity_not_found', 'Identity doesn''t exist');
  END IF;
  IF (SELECT count(*) FROM auth.identities WHERE user_id = s.user_id) < 2 THEN
    PERFORM auth._raise(422, 'single_identity_not_deletable', 'User must have at least 1 identity after unlinking');
  END IF;
  DELETE FROM auth.identities WHERE id = p_id;
  UPDATE auth.users
     SET raw_app_meta_data = raw_app_meta_data || pg_catalog.jsonb_build_object('providers',
           (SELECT COALESCE(pg_catalog.jsonb_agg(DISTINCT i.provider), '[]') FROM auth.identities i WHERE i.user_id = s.user_id)),
         updated_at = pg_catalog.now()
   WHERE id = s.user_id;
  PERFORM auth._audit('identity_unlinked', auth._get_user(s.user_id), req,
                      pg_catalog.jsonb_build_object('provider', ident.provider));
  RETURN auth._ok('{}');
END $$;

-- ----------------------------------------------------------------
-- MFA (TOTP, RFC 6238; phone and WebAuthn factors further below)
-- ----------------------------------------------------------------

-- POST /factors
CREATE FUNCTION auth._h_factor_enroll(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  s auth.sessions := auth._require_session(req);
  u auth.users := auth._get_user(s.user_id);
  b jsonb := req -> 'body';
  ftype text := COALESCE(b ->> 'factor_type', '');
  fname text := NULLIF(b ->> 'friendly_name', '');
  issuer text;
  secret text := auth._base32_encode(@extschema:pgcrypto@.gen_random_bytes(20));
  fid uuid;
  uri text;
BEGIN
  IF ftype NOT IN ('totp', 'phone', 'webauthn') THEN
    PERFORM auth._raise(400, 'validation_failed', 'factor_type needs to be totp, phone or webauthn');
  END IF;
  PERFORM auth._mfa_check_enabled(ftype, 'enroll');
  -- with a verified factor, only an aal2 session may add another one
  IF s.aal <> 'aal2' AND EXISTS (SELECT 1 FROM auth.mfa_factors WHERE user_id = u.id AND status = 'verified') THEN
    PERFORM auth._raise(422, 'insufficient_aal', 'AAL2 required to enroll a new factor');
  END IF;
  IF (SELECT count(*) FROM auth.mfa_factors WHERE user_id = u.id AND status = 'verified')
     >= auth._cfg_int('mfa_max_enrolled_factors') THEN
    PERFORM auth._raise(422, 'too_many_enrolled_mfa_factors', 'Maximum number of verified factors reached, unenroll to continue');
  END IF;
  -- unverified leftovers of earlier attempts
  DELETE FROM auth.mfa_factors WHERE user_id = u.id AND status = 'unverified'
     AND created_at < pg_catalog.now() - interval '1 day';
  IF fname IS NOT NULL AND EXISTS (SELECT 1 FROM auth.mfa_factors WHERE user_id = u.id AND friendly_name = fname) THEN
    PERFORM auth._raise(422, 'mfa_factor_name_conflict',
      pg_catalog.format('A factor with the friendly name "%s" for this user already exists', fname));
  END IF;
  IF (SELECT count(*) FROM auth.mfa_factors WHERE user_id = u.id AND status = 'unverified') >= 10 THEN
    PERFORM auth._raise(422, 'too_many_enrolled_mfa_factors', 'Too many unverified factors, verify or unenroll one first');
  END IF;
  IF ftype <> 'totp' THEN
    RETURN auth._mfa_enroll_other(req, u, ftype, fname);
  END IF;
  issuer := COALESCE(NULLIF(b ->> 'issuer', ''), NULLIF(auth._cfg('mfa_totp_issuer'), ''),
                     substring(auth._cfg('site_url') FROM '^[a-zA-Z]+://([^/:?#]+)'), 'pg_auth');
  INSERT INTO auth.mfa_factors (user_id, friendly_name, factor_type, secret)
  VALUES (u.id, fname, 'totp', secret) RETURNING id INTO fid;
  uri := 'otpauth://totp/' || auth._urlencode(issuer) || ':' || auth._urlencode(COALESCE(u.email, u.phone, u.id::text))
         || '?secret=' || secret || '&issuer=' || auth._urlencode(issuer);
  PERFORM auth._audit('factor_enrolled', u, req, pg_catalog.jsonb_build_object('factor_id', fid));
  RETURN auth._ok(pg_catalog.jsonb_build_object(
    'id', fid, 'type', 'totp', 'friendly_name', COALESCE(fname, ''),
    'totp', pg_catalog.jsonb_build_object('qr_code', '', 'secret', secret, 'uri', uri)));
END $$;

-- POST /factors/{id}/challenge
CREATE FUNCTION auth._h_factor_challenge(req jsonb, p_factor uuid) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  s auth.sessions := auth._require_session(req);
  f auth.mfa_factors;
  c auth.mfa_challenges;
BEGIN
  SELECT * INTO f FROM auth.mfa_factors WHERE id = p_factor AND user_id = s.user_id;
  IF NOT FOUND THEN
    PERFORM auth._raise(404, 'mfa_factor_not_found', 'Factor not found');
  END IF;
  PERFORM auth._mfa_check_new_factor_aal(s, f);
  IF f.factor_type <> 'totp' THEN
    RETURN auth._mfa_challenge_other(req, s, f);
  END IF;
  INSERT INTO auth.mfa_challenges (factor_id, ip_address) VALUES (f.id, auth._inet(req ->> 'ip')) RETURNING * INTO c;
  UPDATE auth.mfa_factors SET last_challenged_at = pg_catalog.now() WHERE id = f.id;
  RETURN auth._ok(pg_catalog.jsonb_build_object(
    'id', c.id, 'type', 'totp',
    'expires_at', auth._epoch(c.created_at) + auth._cfg_int('mfa_challenge_expiry')));
END $$;

-- POST /factors/{id}/verify
CREATE FUNCTION auth._h_factor_verify(req jsonb, p_factor uuid) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  s auth.sessions := auth._require_session(req);
  u auth.users := auth._get_user(s.user_id);
  b jsonb := req -> 'body';
  f auth.mfa_factors;
  c auth.mfa_challenges;
  k bytea;
  step bigint := pg_catalog.floor(EXTRACT(epoch FROM pg_catalog.clock_timestamp()) / 30)::bigint;
  matched bigint;
  code text := pg_catalog.btrim(COALESCE(b ->> 'code', ''));
BEGIN
  SELECT * INTO f FROM auth.mfa_factors WHERE id = p_factor AND user_id = u.id FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._raise(404, 'mfa_factor_not_found', 'Factor not found');
  END IF;
  PERFORM auth._mfa_check_new_factor_aal(s, f);
  IF COALESCE(b ->> 'challenge_id', '') !~ '^[0-9a-fA-F-]{36}$' THEN
    PERFORM auth._raise(400, 'validation_failed', 'challenge_id is required');
  END IF;
  SELECT * INTO c FROM auth.mfa_challenges WHERE id = (b ->> 'challenge_id')::uuid AND factor_id = f.id FOR UPDATE;
  IF NOT FOUND OR c.verified_at IS NOT NULL THEN
    PERFORM auth._raise(404, 'mfa_challenge_not_found', 'Challenge not found');
  END IF;
  IF c.created_at < pg_catalog.now() - pg_catalog.make_interval(secs => auth._cfg_int('mfa_challenge_expiry'))
     OR c.attempts >= auth._cfg_int('otp_max_attempts') THEN
    DELETE FROM auth.mfa_challenges WHERE id = c.id;
    RETURN auth._err(422, 'mfa_challenge_expired',
      pg_catalog.format('MFA challenge %s has expired, verify against another challenge or create a new challenge.', c.id));
  END IF;
  IF f.factor_type <> 'totp' THEN
    RETURN auth._mfa_verify_other(req, s, u, f, c);
  END IF;
  k := auth._base32_decode(f.secret);
  FOR d IN -1 .. 1 LOOP
    IF step + d > COALESCE(f.last_used_step, -1)
       AND auth._secure_eq(auth._hotp(k, step + d), code) THEN
      matched := step + d;
    END IF;
  END LOOP;
  IF matched IS NULL THEN
    UPDATE auth.mfa_challenges SET attempts = attempts + 1 WHERE id = c.id;
    RETURN auth._err(422, 'mfa_verification_failed', 'Invalid TOTP code entered');
  END IF;
  UPDATE auth.mfa_challenges SET verified_at = pg_catalog.now() WHERE id = c.id;
  UPDATE auth.mfa_factors SET status = 'verified', last_used_step = matched, updated_at = pg_catalog.now()
   WHERE id = f.id;
  UPDATE auth.sessions SET aal = 'aal2', factor_id = f.id, updated_at = pg_catalog.now() WHERE id = s.id;
  INSERT INTO auth.mfa_amr_claims (session_id, authentication_method) VALUES (s.id, 'totp')
  ON CONFLICT (session_id, authentication_method) DO UPDATE SET created_at = pg_catalog.now(), updated_at = pg_catalog.now();
  PERFORM auth._audit('verification_attempted', u, req, pg_catalog.jsonb_build_object('factor_id', f.id, 'result', 'verified'));
  RETURN auth._ok(auth._session_json(u.id, s.id));
END $$;

-- DELETE /factors/{id}
CREATE FUNCTION auth._h_factor_delete(req jsonb, p_factor uuid) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  s auth.sessions := auth._require_session(req);
  f auth.mfa_factors;
BEGIN
  SELECT * INTO f FROM auth.mfa_factors WHERE id = p_factor AND user_id = s.user_id FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._raise(404, 'mfa_factor_not_found', 'Factor not found');
  END IF;
  IF f.status = 'verified' AND s.aal <> 'aal2' THEN
    PERFORM auth._raise(403, 'insufficient_aal', 'AAL2 required to unenroll verified factor');
  END IF;
  PERFORM auth._delete_factor(f);
  PERFORM auth._audit('factor_unenrolled', auth._get_user(s.user_id), req, pg_catalog.jsonb_build_object('factor_id', f.id));
  RETURN auth._ok(pg_catalog.jsonb_build_object('id', f.id));
END $$;

CREATE FUNCTION auth._delete_factor(f auth.mfa_factors) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM auth.mfa_amr_claims WHERE authentication_method = auth._mfa_amr(f.factor_type)
     AND session_id IN (SELECT id FROM auth.sessions WHERE factor_id = f.id);
  UPDATE auth.sessions SET aal = 'aal1', factor_id = NULL WHERE factor_id = f.id;
  DELETE FROM auth.mfa_factors WHERE id = f.id;
END $$;

-- ----------------------------------------------------------------
-- MFA: phone factors (codes by SMS or WhatsApp) and WebAuthn factors
-- (security keys, platform authenticators).  The handlers above call
-- these for factor types other than totp.
-- ----------------------------------------------------------------

CREATE FUNCTION auth._mfa_amr(p_type text) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE p_type WHEN 'phone' THEN 'mfa/phone' WHEN 'webauthn' THEN 'mfa/webauthn' ELSE 'totp' END
$$;

-- Completing a new (unverified) factor needs aal2 once the user has a
-- verified one; otherwise a password alone could add a second factor.
CREATE FUNCTION auth._mfa_check_new_factor_aal(s auth.sessions, f auth.mfa_factors) RETURNS void
LANGUAGE plpgsql STABLE AS $$
BEGIN
  IF f.status = 'unverified' AND s.aal <> 'aal2'
     AND EXISTS (SELECT 1 FROM auth.mfa_factors WHERE user_id = f.user_id AND status = 'verified' AND id <> f.id) THEN
    PERFORM auth._raise(422, 'insufficient_aal', 'AAL2 required to verify a new factor');
  END IF;
END $$;

-- p_what: enroll (and verifying a new factor) or verify (a verified factor)
CREATE FUNCTION auth._mfa_check_enabled(p_type text, p_what text) RETURNS void
LANGUAGE plpgsql STABLE AS $$
BEGIN
  IF p_type IN ('phone', 'webauthn') AND NOT auth._cfg_bool('mfa_' || p_type || '_' || p_what || '_enabled') THEN
    PERFORM auth._raise(422, 'mfa_' || p_type || '_' || p_what || '_not_enabled',
      'MFA ' || p_what || ' is disabled for ' || CASE p_type WHEN 'phone' THEN 'Phone' ELSE 'WebAuthn' END);
  END IF;
  IF p_type = 'webauthn' AND NOT auth._have_webauthn() THEN
    PERFORM auth._raise(422, 'mfa_webauthn_' || p_what || '_not_enabled', 'WebAuthn needs pg_auth built with OpenSSL');
  END IF;
END $$;

-- A verified challenge: the factor is verified and the session reaches aal2.
CREATE FUNCTION auth._mfa_complete(req jsonb, s auth.sessions, u auth.users, f auth.mfa_factors, c auth.mfa_challenges)
RETURNS auth.http_response
LANGUAGE plpgsql AS $$
BEGIN
  UPDATE auth.mfa_challenges SET verified_at = pg_catalog.now() WHERE id = c.id;
  UPDATE auth.mfa_factors SET status = 'verified', updated_at = pg_catalog.now() WHERE id = f.id;
  UPDATE auth.sessions SET aal = 'aal2', factor_id = f.id, updated_at = pg_catalog.now() WHERE id = s.id;
  INSERT INTO auth.mfa_amr_claims (session_id, authentication_method) VALUES (s.id, auth._mfa_amr(f.factor_type))
  ON CONFLICT (session_id, authentication_method) DO UPDATE SET created_at = pg_catalog.now(), updated_at = pg_catalog.now();
  PERFORM auth._audit('verification_attempted', u, req, pg_catalog.jsonb_build_object('factor_id', f.id, 'result', 'verified'));
  RETURN auth._ok(auth._session_json(u.id, s.id));
END $$;

-- POST /factors with factor_type phone or webauthn (after the common checks)
CREATE FUNCTION auth._mfa_enroll_other(req jsonb, u auth.users, p_type text, p_name text) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  v_phone text;
  fid uuid;
BEGIN
  IF p_type = 'phone' THEN
    v_phone := auth._norm_phone(req -> 'body' ->> 'phone');
    IF v_phone IS NULL THEN
      PERFORM auth._raise(400, 'validation_failed', 'A phone number is required to enroll a phone factor');
    END IF;
    -- an abandoned enrollment of the same number is replaced
    DELETE FROM auth.mfa_factors WHERE user_id = u.id AND factor_type = 'phone' AND phone = v_phone AND status = 'unverified';
    IF EXISTS (SELECT 1 FROM auth.mfa_factors WHERE user_id = u.id AND factor_type = 'phone' AND phone = v_phone) THEN
      PERFORM auth._raise(422, 'phone_exists', 'A phone factor with this number already exists for this user');
    END IF;
    PERFORM auth._sms_check_provider('sms');
  END IF;
  INSERT INTO auth.mfa_factors (user_id, friendly_name, factor_type, phone)
  VALUES (u.id, p_name, p_type, v_phone) RETURNING id INTO fid;
  PERFORM auth._audit('factor_enrolled', u, req, pg_catalog.jsonb_build_object('factor_id', fid));
  RETURN auth._ok(pg_catalog.jsonb_build_object('id', fid, 'type', p_type, 'friendly_name', COALESCE(p_name, ''))
                  || CASE WHEN v_phone IS NOT NULL THEN pg_catalog.jsonb_build_object('phone', '+' || v_phone) ELSE '{}' END);
END $$;

-- WebAuthn relying party: {"rp_id", "rp_name", "origins": [...]} from
-- mfa_webauthn_rp_id / _rp_display_name / _rp_origins, defaulting to the
-- host and origin of site_url.
CREATE FUNCTION auth._webauthn_rp() RETURNS jsonb
LANGUAGE plpgsql STABLE AS $$
DECLARE
  site text := auth._cfg('site_url');
  rp_id text := COALESCE(NULLIF(auth._cfg('mfa_webauthn_rp_id'), ''),
                         pg_catalog.lower(substring(site FROM '^[a-zA-Z]+://([^/:?#]+)')));
  origins text[] := CASE WHEN auth._cfg('mfa_webauthn_rp_origins') <> ''
                         THEN pg_catalog.regexp_split_to_array(pg_catalog.btrim(auth._cfg('mfa_webauthn_rp_origins')), '\s*,\s*')
                         ELSE ARRAY[auth._url_origin(site)] END;
BEGIN
  RETURN pg_catalog.jsonb_build_object(
    'rp_id', rp_id,
    'rp_name', COALESCE(NULLIF(auth._cfg('mfa_webauthn_rp_display_name'), ''), NULLIF(auth._cfg('mfa_totp_issuer'), ''), rp_id),
    -- an origin must be the RP ID's host or one of its subdomains
    'origins', (SELECT COALESCE(pg_catalog.jsonb_agg(DISTINCT o), '[]') FROM pg_catalog.unnest(origins) o
                 WHERE pg_catalog.lower(substring(o FROM '^https?://([^/:]+)(:[0-9]+)?$')) = rp_id
                    OR pg_catalog.right(pg_catalog.lower(substring(o FROM '^https?://([^/:]+)(:[0-9]+)?$')),
                                        pg_catalog.length(rp_id) + 1) = '.' || rp_id));
END $$;

-- The rp id and origins of a new challenge: the configured ones, narrowed
-- to the client's webauthn.rpOrigins when it sends them.  webauthn.rpId
-- must be the configured RP ID.
CREATE FUNCTION auth._webauthn_rp_for(p jsonb) RETURNS jsonb
LANGUAGE plpgsql STABLE AS $$
DECLARE
  rp jsonb := auth._webauthn_rp();
  origins jsonb := rp -> 'origins';
BEGIN
  IF p IS NOT NULL AND pg_catalog.jsonb_typeof(p) NOT IN ('object', 'null') THEN
    PERFORM auth._raise(400, 'validation_failed', 'webauthn must be an object');
  END IF;
  IF rp ->> 'rp_id' IS NULL OR rp ->> 'rp_id' = '' THEN
    PERFORM auth._raise(500, 'unexpected_failure', 'WebAuthn relying party ID is not configured (mfa_webauthn_rp_id)');
  END IF;
  IF COALESCE(p ->> 'rpId', '') <> '' AND p ->> 'rpId' <> rp ->> 'rp_id' THEN
    PERFORM auth._raise(400, 'validation_failed',
      pg_catalog.format('webauthn.rpId must be the configured relying party ID "%s"', rp ->> 'rp_id'));
  END IF;
  IF pg_catalog.jsonb_typeof(p -> 'rpOrigins') = 'array' AND pg_catalog.jsonb_array_length(p -> 'rpOrigins') > 0 THEN
    IF pg_catalog.jsonb_array_length(p -> 'rpOrigins') > 20 OR NOT ((p -> 'rpOrigins') <@ origins) THEN
      PERFORM auth._raise(400, 'validation_failed', 'webauthn.rpOrigins contains an origin that is not allowed (mfa_webauthn_rp_origins)');
    END IF;
    origins := (SELECT pg_catalog.jsonb_agg(DISTINCT o) FROM pg_catalog.jsonb_array_elements(p -> 'rpOrigins') o);
  END IF;
  IF pg_catalog.jsonb_array_length(origins) = 0 THEN
    PERFORM auth._raise(500, 'unexpected_failure', 'No allowed WebAuthn origin: set mfa_webauthn_rp_origins');
  END IF;
  RETURN rp || pg_catalog.jsonb_build_object('origins', origins);
END $$;

-- WebAuthn verification failure (caught by auth._mfa_verify_other)
CREATE FUNCTION auth._wa_fail(p_msg text) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION USING ERRCODE = 'invalid_authorization_specification', MESSAGE = p_msg;
END $$;

-- base64url field of a credential response, at most p_max characters
CREATE FUNCTION auth._wa_b64(p text, p_what text, p_max int) RETURNS bytea
LANGUAGE plpgsql AS $$
BEGIN
  IF p IS NULL OR p = '' THEN
    PERFORM auth._wa_fail('webauthn: ' || p_what || ' is missing');
  END IF;
  IF pg_catalog.length(p) > p_max THEN
    PERFORM auth._wa_fail('webauthn: ' || p_what || ' is too large');
  END IF;
  IF p !~ '^[A-Za-z0-9_-]+={0,2}$' OR pg_catalog.length(pg_catalog.rtrim(p, '=')) % 4 = 1 THEN
    PERFORM auth._wa_fail('webauthn: ' || p_what || ' is not base64url');
  END IF;
  RETURN auth._b64url_decode(pg_catalog.rtrim(p, '='));
END $$;

-- Verify a WebAuthn credential response (webauthn.credential_response of
-- POST /factors/{id}/verify) against the challenge's session data sd.
-- Returns what to store; raises invalid_authorization_specification with
-- the reason when the response is not acceptable.
CREATE FUNCTION auth._webauthn_check(f auth.mfa_factors, u auth.users, sd jsonb, w jsonb) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
  cr jsonb;
  resp jsonb;
  cdj bytea;
  cd jsonb;
  cdh bytea;
  origins jsonb := sd -> 'origins';
  require_uv boolean := sd ->> 'user_verification' = 'required';
  raw_id bytea;
  a record;
  v record;
  cred auth.mfa_webauthn_credentials;
  uh bytea;
BEGIN
  IF pg_catalog.jsonb_typeof(w) IS DISTINCT FROM 'object' THEN
    PERFORM auth._wa_fail('webauthn: the webauthn object with a credential_response is required');
  END IF;
  IF w ->> 'type' IS DISTINCT FROM sd ->> 'type' THEN
    PERFORM auth._wa_fail(pg_catalog.format('webauthn: webauthn.type must be "%s" for this challenge', sd ->> 'type'));
  END IF;
  IF COALESCE(w ->> 'rpId', '') <> '' AND w ->> 'rpId' <> sd ->> 'rp_id' THEN
    PERFORM auth._wa_fail('webauthn: webauthn.rpId differs from the challenge''s relying party');
  END IF;
  IF pg_catalog.jsonb_typeof(w -> 'rpOrigins') = 'array' AND pg_catalog.jsonb_array_length(w -> 'rpOrigins') > 0 THEN
    -- the client may narrow the origins further, never widen them
    origins := (SELECT COALESCE(pg_catalog.jsonb_agg(o), '[]') FROM pg_catalog.jsonb_array_elements(w -> 'rpOrigins') o
                 WHERE origins @> pg_catalog.jsonb_build_array(o));
  END IF;
  cr := w -> 'credential_response';
  resp := cr -> 'response';
  IF pg_catalog.jsonb_typeof(cr) IS DISTINCT FROM 'object' OR pg_catalog.jsonb_typeof(resp) IS DISTINCT FROM 'object' THEN
    PERFORM auth._wa_fail('webauthn: credential_response.response is required');
  END IF;
  IF COALESCE(cr ->> 'type', 'public-key') <> 'public-key' THEN
    PERFORM auth._wa_fail('webauthn: credential_response.type must be public-key');
  END IF;

  -- client data (WebAuthn 7.1 steps 5-10, 7.2 steps 10-14)
  cdj := auth._wa_b64(resp ->> 'clientDataJSON', 'clientDataJSON', 8192);
  cd := pg_catalog.convert_from(cdj, 'UTF8')::jsonb;
  IF pg_catalog.jsonb_typeof(cd) <> 'object' THEN
    PERFORM auth._wa_fail('webauthn: clientDataJSON is not an object');
  END IF;
  IF cd ->> 'type' IS DISTINCT FROM (CASE sd ->> 'type' WHEN 'create' THEN 'webauthn.create' ELSE 'webauthn.get' END) THEN
    PERFORM auth._wa_fail('webauthn: clientDataJSON.type is wrong for this ceremony');
  END IF;
  IF NOT auth._secure_eq(cd ->> 'challenge', sd ->> 'challenge') THEN
    PERFORM auth._wa_fail('webauthn: clientDataJSON.challenge does not match the challenge');
  END IF;
  IF pg_catalog.jsonb_typeof(cd -> 'origin') IS DISTINCT FROM 'string'
     OR NOT origins @> pg_catalog.jsonb_build_array(cd -> 'origin') THEN
    PERFORM auth._wa_fail(pg_catalog.format('webauthn: origin %s is not allowed', pg_catalog.left(cd ->> 'origin', 200)));
  END IF;
  IF cd -> 'crossOrigin' = 'true'::jsonb OR cd ? 'topOrigin' THEN
    PERFORM auth._wa_fail('webauthn: cross-origin ceremonies are not allowed');
  END IF;
  cdh := pg_catalog.sha256(cdj);

  IF sd ->> 'type' = 'create' THEN
    SELECT * INTO a FROM auth._webauthn_attestation(
      auth._wa_b64(resp ->> 'attestationObject', 'attestationObject', 90000), cdh, sd ->> 'rp_id', require_uv);
    raw_id := auth._wa_b64(COALESCE(cr ->> 'rawId', cr ->> 'id'), 'credential id', 1400);
    IF raw_id <> a.credential_id THEN
      PERFORM auth._wa_fail('webauthn: the credential id differs from the attested credential');
    END IF;
    IF EXISTS (SELECT 1 FROM auth.mfa_webauthn_credentials WHERE credential_id = a.credential_id) THEN
      PERFORM auth._wa_fail('webauthn: this credential is already registered');
    END IF;
    RETURN pg_catalog.jsonb_build_object(
      'credential_id', pg_catalog.encode(a.credential_id, 'base64'), 'public_key', pg_catalog.encode(a.public_key, 'base64'),
      'alg', a.alg, 'sign_count', a.sign_count, 'aaguid', a.aaguid, 'fmt', a.fmt,
      'attestation_type', a.attestation_type, 'flags', a.flags,
      'transports', CASE WHEN pg_catalog.jsonb_typeof(resp -> 'transports') = 'array'
                         THEN (SELECT pg_catalog.jsonb_agg(t) FROM (
                                 SELECT t FROM pg_catalog.jsonb_array_elements_text(resp -> 'transports') t
                                 WHERE t ~ '^[a-z-]{1,20}$' LIMIT 8) x) END);
  END IF;

  SELECT * INTO cred FROM auth.mfa_webauthn_credentials WHERE factor_id = f.id FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._wa_fail('webauthn: the factor has no credential');
  END IF;
  raw_id := auth._wa_b64(COALESCE(cr ->> 'rawId', cr ->> 'id'), 'credential id', 1400);
  IF raw_id <> cred.credential_id THEN
    PERFORM auth._wa_fail('webauthn: the credential is not the one registered for this factor');
  END IF;
  IF COALESCE(resp ->> 'userHandle', '') <> '' THEN
    uh := auth._wa_b64(resp ->> 'userHandle', 'userHandle', 100);
    IF uh <> pg_catalog.uuid_send(u.id) THEN
      PERFORM auth._wa_fail('webauthn: userHandle does not belong to this user');
    END IF;
  END IF;
  SELECT * INTO v FROM auth._webauthn_assertion(
    auth._wa_b64(resp ->> 'authenticatorData', 'authenticatorData', 22000), cdh,
    auth._wa_b64(resp ->> 'signature', 'signature', 1400), sd ->> 'rp_id', require_uv, cred.public_key, cred.alg);
  -- signature counter (7.2 step 22): when either side is non-zero it must grow
  IF (v.sign_count <> 0 OR cred.sign_count <> 0) AND v.sign_count <= cred.sign_count THEN
    PERFORM auth._wa_fail('webauthn: the signature counter did not increase (the authenticator may be cloned)');
  END IF;
  RETURN pg_catalog.jsonb_build_object('sign_count', v.sign_count, 'flags', v.flags);
END $$;

-- POST /factors/{id}/challenge for phone and WebAuthn factors
CREATE FUNCTION auth._mfa_challenge_other(req jsonb, s auth.sessions, f auth.mfa_factors) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  u auth.users := auth._get_user(s.user_id);
  expiry int := auth._cfg_int('mfa_challenge_expiry');
  cid uuid := pg_catalog.gen_random_uuid();
  freq int := auth._cfg_int('smtp_max_frequency');
  channel text := COALESCE(NULLIF(b ->> 'channel', ''), 'sms');
  otp text;
  rp jsonb;
  chal text;
  uv text := auth._cfg('mfa_webauthn_user_verification');
  uname text;
  opts jsonb;
  wtype text;
  cred auth.mfa_webauthn_credentials;
BEGIN
  PERFORM auth._mfa_check_enabled(f.factor_type, CASE WHEN f.status = 'verified' THEN 'verify' ELSE 'enroll' END);
  DELETE FROM auth.mfa_challenges WHERE factor_id = f.id AND verified_at IS NULL
     AND created_at < pg_catalog.now() - pg_catalog.make_interval(secs => expiry);
  IF (SELECT count(*) FROM auth.mfa_challenges WHERE factor_id = f.id AND verified_at IS NULL) >= 20 THEN
    PERFORM auth._raise(429, 'too_many_requests', 'Too many open challenges for this factor, retry later');
  END IF;

  IF f.factor_type = 'phone' THEN
    IF freq > 0 AND f.last_challenged_at IS NOT NULL
       AND f.last_challenged_at > pg_catalog.now() - pg_catalog.make_interval(secs => freq) THEN
      PERFORM auth._raise(429, 'over_sms_send_rate_limit',
        pg_catalog.format('For security purposes, you can only request this after %s seconds.',
                          GREATEST(1, pg_catalog.ceil(freq - EXTRACT(epoch FROM pg_catalog.now() - f.last_challenged_at)))::int));
    END IF;
    PERFORM auth._sms_check_provider(channel);
    otp := auth._random_digits(GREATEST(LEAST(auth._cfg_int('sms_otp_length'), 10), 6));
    INSERT INTO auth.mfa_challenges (id, factor_id, ip_address, otp_code)
    VALUES (cid, f.id, auth._inet(req ->> 'ip'),
            CASE WHEN auth._sms_provider() <> 'twilio_verify' THEN auth._sha256(cid::text || ':' || otp) END);
    UPDATE auth.mfa_factors SET last_challenged_at = pg_catalog.now() WHERE id = f.id;
    PERFORM auth._sms_deliver(f.phone, pg_catalog.replace(auth._cfg('mfa_phone_template'), '{{ .Code }}', otp),
                              otp, 'mfa', channel, u.id);
    RETURN auth._ok(pg_catalog.jsonb_build_object(
      'id', cid, 'type', 'phone',
      'expires_at', auth._epoch(pg_catalog.now()) + LEAST(expiry, auth._cfg_int('sms_otp_exp'))));
  END IF;

  -- WebAuthn: credential creation options for a new factor, request
  -- options for a verified one (W3C WebAuthn, JSON encoding of Level 3)
  rp := auth._webauthn_rp_for(b -> 'webauthn');
  chal := auth._b64url(@extschema:pgcrypto@.gen_random_bytes(32));
  IF f.status = 'unverified' THEN
    wtype := 'create';
    uname := COALESCE(u.email, '+' || u.phone, u.id::text);
    opts := pg_catalog.jsonb_build_object(
      'challenge', chal,
      'rp', pg_catalog.jsonb_build_object('id', rp ->> 'rp_id', 'name', rp ->> 'rp_name'),
      'user', pg_catalog.jsonb_build_object('id', auth._b64url(pg_catalog.uuid_send(u.id)), 'name', uname,
                                            'displayName', COALESCE(NULLIF(f.friendly_name, ''), uname)),
      'pubKeyCredParams', '[{"type": "public-key", "alg": -7}, {"type": "public-key", "alg": -8},
                            {"type": "public-key", "alg": -257}]'::jsonb,
      'timeout', expiry * 1000,
      'excludeCredentials', (SELECT COALESCE(pg_catalog.jsonb_agg(auth._strip_nulls(pg_catalog.jsonb_build_object(
                                 'type', 'public-key', 'id', auth._b64url(c.credential_id), 'transports', c.transports))), '[]')
                               FROM auth.mfa_webauthn_credentials c JOIN auth.mfa_factors mf ON mf.id = c.factor_id
                              WHERE mf.user_id = u.id),
      'authenticatorSelection', pg_catalog.jsonb_build_object('userVerification', uv, 'residentKey', 'discouraged',
                                                              'requireResidentKey', false),
      'attestation', auth._cfg('mfa_webauthn_attestation'));
  ELSE
    wtype := 'request';
    SELECT * INTO cred FROM auth.mfa_webauthn_credentials WHERE factor_id = f.id;
    IF NOT FOUND THEN
      PERFORM auth._raise(422, 'mfa_factor_not_found', 'The WebAuthn factor has no credential');
    END IF;
    opts := pg_catalog.jsonb_build_object(
      'challenge', chal, 'rpId', rp ->> 'rp_id', 'timeout', expiry * 1000, 'userVerification', uv,
      'allowCredentials', pg_catalog.jsonb_build_array(auth._strip_nulls(pg_catalog.jsonb_build_object(
        'type', 'public-key', 'id', auth._b64url(cred.credential_id), 'transports', cred.transports))));
  END IF;
  INSERT INTO auth.mfa_challenges (id, factor_id, ip_address, web_authn_session_data)
  VALUES (cid, f.id, auth._inet(req ->> 'ip'), pg_catalog.jsonb_build_object(
            'type', wtype, 'challenge', chal, 'rp_id', rp ->> 'rp_id', 'origins', rp -> 'origins', 'user_verification', uv));
  UPDATE auth.mfa_factors SET last_challenged_at = pg_catalog.now() WHERE id = f.id;
  RETURN auth._ok(pg_catalog.jsonb_build_object(
    'id', cid, 'type', 'webauthn', 'expires_at', auth._epoch(pg_catalog.now()) + expiry,
    'webauthn', pg_catalog.jsonb_build_object('type', wtype, 'credential_options',
                                              pg_catalog.jsonb_build_object('publicKey', opts))));
END $$;

-- POST /factors/{id}/verify for phone and WebAuthn factors; c is an
-- unexpired, locked challenge of f.
CREATE FUNCTION auth._mfa_verify_other(req jsonb, s auth.sessions, u auth.users, f auth.mfa_factors, c auth.mfa_challenges)
RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  code text := pg_catalog.btrim(COALESCE(b ->> 'code', ''));
  ok boolean;
  r jsonb;
  msg text;
BEGIN
  PERFORM auth._mfa_check_enabled(f.factor_type, CASE WHEN f.status = 'verified' THEN 'verify' ELSE 'enroll' END);

  IF f.factor_type = 'phone' THEN
    IF c.created_at < pg_catalog.now() - pg_catalog.make_interval(secs => auth._cfg_int('sms_otp_exp')) THEN
      DELETE FROM auth.mfa_challenges WHERE id = c.id;
      RETURN auth._err(422, 'mfa_challenge_expired',
        pg_catalog.format('MFA challenge %s has expired, verify against another challenge or create a new challenge.', c.id));
    END IF;
    ok := CASE WHEN code !~ '^[0-9]{4,10}$' THEN false
               WHEN c.otp_code IS NULL THEN auth._sms_verify_check(f.phone, code)
               ELSE auth._secure_eq(c.otp_code, auth._sha256(c.id::text || ':' || code)) END;
    IF NOT ok THEN
      UPDATE auth.mfa_challenges SET attempts = attempts + 1 WHERE id = c.id;
      PERFORM auth._audit('verification_attempted', u, req, pg_catalog.jsonb_build_object('factor_id', f.id, 'result', 'failed'));
      RETURN auth._err(422, 'mfa_verification_failed', 'Invalid MFA Phone code entered');
    END IF;
    RETURN auth._mfa_complete(req, s, u, f, c);
  END IF;

  -- WebAuthn: the challenge is single-use, whatever the outcome
  DELETE FROM auth.mfa_challenges WHERE id = c.id;
  BEGIN
    r := auth._webauthn_check(f, u, c.web_authn_session_data, b -> 'webauthn');
  EXCEPTION WHEN invalid_authorization_specification OR data_exception THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    PERFORM auth._audit('verification_attempted', u, req, pg_catalog.jsonb_build_object('factor_id', f.id, 'result', 'failed'));
    RETURN auth._err(422, 'mfa_verification_failed',
                     CASE WHEN msg LIKE 'webauthn: %' THEN 'WebAuthn verification failed: ' || pg_catalog.substr(msg, 11)
                          ELSE 'WebAuthn verification failed: malformed credential response' END);
  END;
  IF c.web_authn_session_data ->> 'type' = 'create' THEN
    INSERT INTO auth.mfa_webauthn_credentials (factor_id, credential_id, public_key, alg, sign_count, aaguid,
                                               attestation_format, attestation_type, transports,
                                               backup_eligible, backed_up, user_verified)
    VALUES (f.id, pg_catalog.decode(r ->> 'credential_id', 'base64'), pg_catalog.decode(r ->> 'public_key', 'base64'),
            (r ->> 'alg')::int, (r ->> 'sign_count')::bigint, (r ->> 'aaguid')::uuid, r ->> 'fmt', r ->> 'attestation_type',
            CASE WHEN pg_catalog.jsonb_typeof(r -> 'transports') = 'array'
                 THEN ARRAY(SELECT pg_catalog.jsonb_array_elements_text(r -> 'transports')) END,
            ((r ->> 'flags')::int & 8) <> 0, ((r ->> 'flags')::int & 16) <> 0, ((r ->> 'flags')::int & 4) <> 0);
  ELSE
    UPDATE auth.mfa_webauthn_credentials
       SET sign_count = (r ->> 'sign_count')::bigint, last_used_at = pg_catalog.now(),
           backed_up = ((r ->> 'flags')::int & 16) <> 0
     WHERE factor_id = f.id;
  END IF;
  RETURN auth._mfa_complete(req, s, u, f, c);
END $$;

CREATE FUNCTION auth._have_webauthn() RETURNS boolean
AS 'MODULE_PATHNAME', 'pg_auth_have_webauthn'
LANGUAGE C IMMUTABLE;

CREATE FUNCTION auth._cbor_diag(cbor bytea) RETURNS text
AS 'MODULE_PATHNAME', 'pg_auth_cbor_diag'
LANGUAGE C IMMUTABLE STRICT;

CREATE FUNCTION auth._webauthn_attestation(attestation_object bytea, client_data_hash bytea, rp_id text, require_uv boolean,
                                           OUT credential_id bytea, OUT public_key bytea, OUT alg int,
                                           OUT sign_count bigint, OUT aaguid uuid, OUT fmt text,
                                           OUT attestation_type text, OUT flags int)
AS 'MODULE_PATHNAME', 'pg_auth_webauthn_attestation'
LANGUAGE C IMMUTABLE;

CREATE FUNCTION auth._webauthn_assertion(authenticator_data bytea, client_data_hash bytea, signature bytea, rp_id text,
                                         require_uv boolean, public_key bytea, alg int,
                                         OUT sign_count bigint, OUT flags int)
AS 'MODULE_PATHNAME', 'pg_auth_webauthn_assertion'
LANGUAGE C IMMUTABLE;

-- ----------------------------------------------------------------
-- Admin API (callers whose JWT role is in admin_roles, i.e. service_role)
-- ----------------------------------------------------------------

CREATE FUNCTION auth._ban_until(p jsonb) RETURNS timestamptz
LANGUAGE plpgsql STABLE AS $$
BEGIN
  IF p IS NULL OR pg_catalog.jsonb_typeof(p) = 'null' OR p #>> '{}' = 'none' THEN
    RETURN NULL;
  END IF;
  RETURN pg_catalog.now() + auth._parse_duration(p #>> '{}');
END $$;

CREATE FUNCTION auth._admin_password_hash(attrs jsonb) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
  IF COALESCE(attrs ->> 'password', '') <> '' THEN
    PERFORM auth._check_password(attrs ->> 'password');
    RETURN auth._hash_password(attrs ->> 'password');
  END IF;
  IF COALESCE(attrs ->> 'password_hash', '') <> '' THEN
    IF attrs ->> 'password_hash' !~ '^\$2[abxy]?\$[0-9]{2}\$[./A-Za-z0-9]{53}$' THEN
      PERFORM auth._raise(400, 'validation_failed', 'password_hash must be a bcrypt hash');
    END IF;
    RETURN attrs ->> 'password_hash';
  END IF;
  RETURN NULL;
END $$;

-- Create a user as an administrator (POST /admin/users).
CREATE FUNCTION auth._admin_create(attrs jsonb, req jsonb) RETURNS auth.users
LANGUAGE plpgsql AS $$
DECLARE
  v_email text := auth._norm_email(attrs ->> 'email');
  v_phone text := auth._norm_phone(attrs ->> 'phone');
  u auth.users;
BEGIN
  IF v_email IS NULL AND v_phone IS NULL THEN
    PERFORM auth._raise(400, 'validation_failed', 'An email address or phone number is required');
  END IF;
  IF attrs ->> 'role' IS NOT NULL THEN
    PERFORM auth._check_role(attrs ->> 'role');
  END IF;
  u := auth._create_user(v_email, v_phone, auth._admin_password_hash(attrs), attrs -> 'user_metadata',
                         attrs -> 'app_metadata', CASE WHEN v_email IS NOT NULL THEN 'email' ELSE 'phone' END,
                         COALESCE((attrs ->> 'email_confirm')::boolean, false),
                         COALESCE((attrs ->> 'phone_confirm')::boolean, false), false,
                         (attrs ->> 'id')::uuid, attrs ->> 'role');
  IF attrs ? 'ban_duration' THEN
    UPDATE auth.users SET banned_until = auth._ban_until(attrs -> 'ban_duration') WHERE id = u.id RETURNING * INTO u;
  END IF;
  PERFORM auth._audit('user_signedup', u, req, '{"provider": "admin"}');
  RETURN u;
END $$;

-- Update a user as an administrator (PUT /admin/users/{id}).
CREATE FUNCTION auth._admin_update(p_id uuid, attrs jsonb, req jsonb) RETURNS auth.users
LANGUAGE plpgsql AS $$
DECLARE
  u auth.users;
  v_email text;
  v_phone text;
  h text;
BEGIN
  SELECT * INTO u FROM auth.users WHERE id = p_id AND deleted_at IS NULL FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._raise(404, 'user_not_found', 'User not found');
  END IF;
  IF attrs ? 'email' THEN
    v_email := auth._norm_email(attrs ->> 'email');
    IF v_email IS DISTINCT FROM u.email THEN
      IF EXISTS (SELECT 1 FROM auth.users WHERE email = v_email AND deleted_at IS NULL AND id <> u.id) THEN
        PERFORM auth._raise(422, 'email_exists', 'A user with this email address has already been registered');
      END IF;
      UPDATE auth.users SET email = v_email, email_change = NULL, email_change_confirm_status = 0,
                            email_confirmed_at = CASE WHEN (attrs ->> 'email_confirm')::boolean THEN pg_catalog.now() END
       WHERE id = u.id RETURNING * INTO u;
      PERFORM auth._sync_email_identity(u);
    END IF;
  END IF;
  IF COALESCE((attrs ->> 'email_confirm')::boolean, false) THEN
    UPDATE auth.users SET email_confirmed_at = COALESCE(email_confirmed_at, pg_catalog.now()) WHERE id = u.id;
  END IF;
  IF attrs ? 'phone' THEN
    v_phone := auth._norm_phone(attrs ->> 'phone');
    IF v_phone IS DISTINCT FROM u.phone THEN
      IF EXISTS (SELECT 1 FROM auth.users WHERE phone = v_phone AND deleted_at IS NULL AND id <> u.id) THEN
        PERFORM auth._raise(422, 'phone_exists', 'A user with this phone number has already been registered');
      END IF;
      UPDATE auth.users SET phone = v_phone, phone_change = NULL,
                            phone_confirmed_at = CASE WHEN (attrs ->> 'phone_confirm')::boolean THEN pg_catalog.now() END
       WHERE id = u.id;
    END IF;
  END IF;
  IF COALESCE((attrs ->> 'phone_confirm')::boolean, false) THEN
    UPDATE auth.users SET phone_confirmed_at = COALESCE(phone_confirmed_at, pg_catalog.now()) WHERE id = u.id;
  END IF;
  h := auth._admin_password_hash(attrs);
  IF h IS NOT NULL THEN
    UPDATE auth.users SET encrypted_password = h WHERE id = u.id;
  END IF;
  IF attrs ? 'user_metadata' THEN
    UPDATE auth.users SET raw_user_meta_data = auth._merge_meta(raw_user_meta_data, attrs -> 'user_metadata') WHERE id = u.id;
  END IF;
  IF attrs ? 'app_metadata' THEN
    UPDATE auth.users SET raw_app_meta_data = auth._merge_meta(raw_app_meta_data, attrs -> 'app_metadata') WHERE id = u.id;
  END IF;
  IF attrs ? 'role' THEN
    PERFORM auth._check_role(attrs ->> 'role');
    UPDATE auth.users SET role = attrs ->> 'role' WHERE id = u.id;
  END IF;
  IF attrs ? 'ban_duration' THEN
    UPDATE auth.users SET banned_until = auth._ban_until(attrs -> 'ban_duration') WHERE id = u.id;
  END IF;
  UPDATE auth.users SET updated_at = pg_catalog.now() WHERE id = u.id RETURNING * INTO u;
  PERFORM auth._audit('user_modified', u, req, '{"via": "admin"}');
  RETURN u;
END $$;

CREATE FUNCTION auth._admin_delete(p_id uuid, p_soft boolean, req jsonb) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
  u auth.users;
  j jsonb;
BEGIN
  SELECT * INTO u FROM auth.users WHERE id = p_id AND deleted_at IS NULL FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._raise(404, 'user_not_found', 'User not found');
  END IF;
  j := auth._user_json(u);
  PERFORM auth._audit('user_deleted', u, req, pg_catalog.jsonb_build_object('soft', p_soft));
  IF p_soft THEN
    DELETE FROM auth.sessions WHERE user_id = u.id;
    DELETE FROM auth.identities WHERE user_id = u.id;
    DELETE FROM auth.mfa_factors WHERE user_id = u.id;
    DELETE FROM auth.one_time_tokens WHERE user_id = u.id;
    UPDATE auth.users SET deleted_at = pg_catalog.now(), email = NULL, phone = NULL, encrypted_password = NULL,
                          email_change = NULL, phone_change = NULL, updated_at = pg_catalog.now()
     WHERE id = u.id;
  ELSE
    DELETE FROM auth.users WHERE id = u.id;
  END IF;
  RETURN j;
END $$;

-- GET /admin/users?page=&per_page=
CREATE FUNCTION auth._h_admin_list(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  q jsonb := req -> 'query';
  page int := GREATEST(1, COALESCE(NULLIF(q ->> 'page', '')::int, 1));
  per int := LEAST(1000, GREATEST(1, COALESCE(NULLIF(q ->> 'per_page', '')::int, 50)));
  total bigint;
  last int;
  users jsonb;
  links text[] := '{}';
BEGIN
  SELECT count(*) INTO total FROM auth.users WHERE deleted_at IS NULL;
  SELECT COALESCE(pg_catalog.jsonb_agg(auth._user_json(x) ORDER BY x.created_at, x.id), '[]') INTO users
    FROM (SELECT * FROM auth.users WHERE deleted_at IS NULL ORDER BY created_at, id
          LIMIT per OFFSET (page - 1)::bigint * per) x;
  last := GREATEST(1, pg_catalog.ceil(total::numeric / per)::int);
  IF page < last THEN
    links := links || pg_catalog.format('</admin/users?page=%s&per_page=%s>; rel="next"', page + 1, per);
  END IF;
  links := links || pg_catalog.format('</admin/users?page=%s&per_page=%s>; rel="last"', last, per);
  RETURN auth._ok(pg_catalog.jsonb_build_object('users', users, 'aud', 'authenticated'), 200,
                  pg_catalog.jsonb_build_object('X-Total-Count', total::text,
                                                'Link', pg_catalog.array_to_string(links, ', ')));
END $$;

-- POST /admin/generate_link
CREATE FUNCTION auth._h_generate_link(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  ltype text := b ->> 'type';
  v_email text := auth._norm_email(b ->> 'email');
  v_new text;
  redirect text := auth._redirect_target(COALESCE(req -> 'query' ->> 'redirect_to', b ->> 'redirect_to', b ->> 'redirectTo'));
  u auth.users;
  kind text;
  vtype text;
  relates text;
  tok jsonb;
BEGIN
  IF v_email IS NULL THEN
    PERFORM auth._raise(400, 'validation_failed', 'An email address is required');
  END IF;
  SELECT * INTO u FROM auth.users WHERE email = v_email AND deleted_at IS NULL FOR UPDATE;
  relates := v_email;
  CASE ltype
    WHEN 'signup' THEN
      IF u.id IS NOT NULL AND u.email_confirmed_at IS NOT NULL THEN
        PERFORM auth._raise(422, 'email_exists', 'A user with this email address has already been registered');
      END IF;
      IF u.id IS NULL THEN
        PERFORM auth._check_password(b ->> 'password');
        u := auth._create_user(v_email, NULL, auth._hash_password(b ->> 'password'), b -> 'data', '{}', 'email', false, false);
      END IF;
      kind := 'confirmation'; vtype := 'signup';
    WHEN 'invite' THEN
      IF u.id IS NOT NULL AND u.email_confirmed_at IS NOT NULL THEN
        PERFORM auth._raise(422, 'email_exists', 'A user with this email address has already been registered');
      END IF;
      IF u.id IS NULL THEN
        u := auth._create_user(v_email, NULL, NULL, b -> 'data', '{}', 'email', false, false);
      END IF;
      UPDATE auth.users SET invited_at = pg_catalog.now() WHERE id = u.id RETURNING * INTO u;
      kind := 'invite'; vtype := 'invite';
    WHEN 'magiclink' THEN
      IF u.id IS NULL THEN
        u := auth._create_user(v_email, NULL, NULL, b -> 'data', '{}', 'email', false, false);
      END IF;
      kind := 'magiclink'; vtype := 'magiclink';
    WHEN 'recovery' THEN
      IF u.id IS NULL THEN
        PERFORM auth._raise(404, 'user_not_found', 'User with this email not found');
      END IF;
      kind := 'recovery'; vtype := 'recovery';
    WHEN 'email_change_current', 'email_change_new' THEN
      IF u.id IS NULL THEN
        PERFORM auth._raise(404, 'user_not_found', 'User with this email not found');
      END IF;
      v_new := auth._norm_email(b ->> 'new_email');
      IF v_new IS NULL THEN
        PERFORM auth._raise(400, 'validation_failed', 'new_email is required for email change links');
      END IF;
      IF EXISTS (SELECT 1 FROM auth.users WHERE email = v_new AND deleted_at IS NULL AND id <> u.id) THEN
        PERFORM auth._raise(422, 'email_exists', 'A user with this email address has already been registered');
      END IF;
      UPDATE auth.users SET email_change = v_new, email_change_sent_at = pg_catalog.now(), email_change_confirm_status = 0
       WHERE id = u.id RETURNING * INTO u;
      kind := ltype; vtype := 'email_change';
      relates := CASE ltype WHEN 'email_change_new' THEN v_new ELSE v_email END;
    ELSE
      PERFORM auth._raise(400, 'validation_failed', 'Invalid email action link type requested');
  END CASE;
  tok := auth._new_ott(u.id, kind, relates, NULL, redirect, auth._cfg_int('mailer_otp_exp'), auth._cfg_int('mailer_otp_length'));
  PERFORM auth._audit('generate_link', u, req, pg_catalog.jsonb_build_object('type', ltype));
  RETURN auth._ok(auth._user_json(auth._get_user(u.id)) || pg_catalog.jsonb_build_object(
    'action_link', auth._url_with_query(auth._api_url() || '/verify', pg_catalog.jsonb_build_object(
                     'token', tok ->> 'link', 'type', vtype, 'redirect_to', redirect)),
    'email_otp', tok ->> 'otp', 'hashed_token', tok ->> 'link',
    'redirect_to', redirect, 'verification_type', vtype));
END $$;

-- POST /invite
CREATE FUNCTION auth._h_invite(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  v_email text := auth._norm_email(b ->> 'email');
  u auth.users;
BEGIN
  IF v_email IS NULL THEN
    PERFORM auth._raise(400, 'validation_failed', 'An email address is required');
  END IF;
  SELECT * INTO u FROM auth.users WHERE email = v_email AND deleted_at IS NULL FOR UPDATE;
  IF FOUND AND u.email_confirmed_at IS NOT NULL THEN
    PERFORM auth._raise(422, 'email_exists', 'A user with this email address has already been registered');
  END IF;
  IF NOT FOUND THEN
    u := auth._create_user(v_email, NULL, NULL, b -> 'data', '{}', 'email', false, false);
  END IF;
  UPDATE auth.users SET invited_at = pg_catalog.now() WHERE id = u.id RETURNING * INTO u;
  PERFORM auth._send_email(u, 'invite', 'invite', 'invite', v_email,
                           auth._redirect_target(req -> 'query' ->> 'redirect_to'), NULL);
  PERFORM auth._audit('user_invited', u, req);
  RETURN auth._ok(auth._user_json(u));
END $$;

-- DELETE /admin/users/{id}/factors/{factor}
CREATE FUNCTION auth._h_admin_factor_delete(req jsonb, p_user uuid, p_factor uuid) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  f auth.mfa_factors;
BEGIN
  SELECT * INTO f FROM auth.mfa_factors WHERE id = p_factor AND user_id = p_user FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._raise(404, 'mfa_factor_not_found', 'Factor not found');
  END IF;
  PERFORM auth._delete_factor(f);
  PERFORM auth._audit('factor_unenrolled', auth._get_user(p_user), req, pg_catalog.jsonb_build_object('factor_id', f.id, 'via', 'admin'));
  RETURN auth._ok(auth._factor_json(f));
END $$;

-- ----------------------------------------------------------------
-- Dispatcher
-- ----------------------------------------------------------------

CREATE FUNCTION auth._route(m text, path text, req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  ids text[];
  b jsonb := req -> 'body';
BEGIN
  IF m = 'GET' AND path = '/health' THEN RETURN auth._h_health(); END IF;
  IF m = 'GET' AND path = '/settings' THEN RETURN auth._h_settings(); END IF;
  IF m = 'GET' AND path = '/.well-known/jwks.json' THEN RETURN auth._ok('{"keys": []}'); END IF;
  IF m = 'POST' AND path = '/signup' THEN RETURN auth._h_signup(req); END IF;
  IF m = 'POST' AND path = '/token' THEN RETURN auth._h_token(req); END IF;
  IF m = 'GET' AND path = '/user' THEN RETURN auth._h_user_get(req); END IF;
  IF m = 'PUT' AND path = '/user' THEN RETURN auth._h_user_put(req); END IF;
  IF m = 'POST' AND path = '/logout' THEN RETURN auth._h_logout(req); END IF;
  IF m = 'POST' AND path = '/recover' THEN RETURN auth._h_recover(req); END IF;
  IF m = 'POST' AND path IN ('/otp', '/magiclink') THEN RETURN auth._h_otp(req); END IF;
  IF m = 'POST' AND path = '/verify' THEN RETURN auth._h_verify_post(req); END IF;
  IF m = 'GET' AND path = '/verify' THEN RETURN auth._h_verify_get(req); END IF;
  IF m = 'POST' AND path = '/resend' THEN RETURN auth._h_resend(req); END IF;
  IF m = 'GET' AND path = '/reauthenticate' THEN RETURN auth._h_reauthenticate(req); END IF;
  IF m = 'GET' AND path = '/authorize' THEN RETURN auth._h_authorize(req); END IF;
  IF m = 'GET' AND path = '/callback' THEN RETURN auth._h_callback(req); END IF;
  IF m = 'POST' AND path = '/callback' THEN
    -- response_mode=form_post is not requested; answer like GET with the form fields
    RETURN auth._h_callback(req || pg_catalog.jsonb_build_object('query', req -> 'query' || b));
  END IF;
  IF m = 'GET' AND path = '/user/identities/authorize' THEN
    RETURN auth._h_authorize(req, (auth._require_session(req)).user_id);
  END IF;
  IF path ~ '^/(sso|saml|admin/sso)(/|$)' THEN RETURN auth._saml_route(m, path, req); END IF;

  ids := pg_catalog.regexp_match(path, '^/user/identities/([0-9a-fA-F-]{36})$');
  IF ids IS NOT NULL AND m = 'DELETE' THEN RETURN auth._h_unlink_identity(req, ids[1]::uuid); END IF;

  IF m = 'POST' AND path = '/factors' THEN RETURN auth._h_factor_enroll(req); END IF;
  ids := pg_catalog.regexp_match(path, '^/factors/([0-9a-fA-F-]{36})(/challenge|/verify)?$');
  IF ids IS NOT NULL THEN
    IF m = 'POST' AND ids[2] = '/challenge' THEN RETURN auth._h_factor_challenge(req, ids[1]::uuid); END IF;
    IF m = 'POST' AND ids[2] = '/verify' THEN RETURN auth._h_factor_verify(req, ids[1]::uuid); END IF;
    IF m = 'DELETE' AND ids[2] IS NULL THEN RETURN auth._h_factor_delete(req, ids[1]::uuid); END IF;
  END IF;

  IF path = '/invite' OR path LIKE '/admin/%' OR path = '/admin' THEN
    PERFORM auth._require_admin(req);
    IF m = 'POST' AND path = '/invite' THEN RETURN auth._h_invite(req); END IF;
    IF m = 'GET' AND path = '/admin/users' THEN RETURN auth._h_admin_list(req); END IF;
    IF m = 'POST' AND path = '/admin/users' THEN
      RETURN auth._ok(auth._user_json(auth._admin_create(b, req)));
    END IF;
    IF m = 'POST' AND path = '/admin/generate_link' THEN RETURN auth._h_generate_link(req); END IF;
    ids := pg_catalog.regexp_match(path, '^/admin/users/([0-9a-fA-F-]{36})$');
    IF ids IS NOT NULL THEN
      IF m = 'GET' THEN
        RETURN (SELECT CASE WHEN u.id IS NULL OR u.deleted_at IS NOT NULL
                            THEN auth._err(404, 'user_not_found', 'User not found')
                            ELSE auth._ok(auth._user_json(u)) END
                  FROM auth._get_user(ids[1]::uuid) u);
      END IF;
      IF m = 'PUT' THEN RETURN auth._ok(auth._user_json(auth._admin_update(ids[1]::uuid, b, req))); END IF;
      IF m = 'DELETE' THEN
        RETURN auth._ok(auth._admin_delete(ids[1]::uuid, COALESCE((b ->> 'should_soft_delete')::boolean, false), req));
      END IF;
    END IF;
    ids := pg_catalog.regexp_match(path, '^/admin/users/([0-9a-fA-F-]{36})/factors(?:/([0-9a-fA-F-]{36}))?$');
    IF ids IS NOT NULL THEN
      IF m = 'GET' AND ids[2] IS NULL THEN
        RETURN auth._ok((SELECT COALESCE(pg_catalog.jsonb_agg(auth._factor_json(f) ORDER BY f.created_at), '[]')
                           FROM auth.mfa_factors f WHERE f.user_id = ids[1]::uuid));
      END IF;
      IF m = 'DELETE' AND ids[2] IS NOT NULL THEN
        RETURN auth._h_admin_factor_delete(req, ids[1]::uuid, ids[2]::uuid);
      END IF;
    END IF;
  END IF;
  RETURN auth._err(404, 'not_found', 'Not found');
END $$;

CREATE FUNCTION auth._finish(r auth.http_response) RETURNS auth.http_response
LANGUAGE sql IMMUTABLE AS $$
  SELECT ROW(r.status,
             CASE WHEN r.body IS NOT NULL AND NOT (COALESCE(r.headers, '{}') ? 'Content-Type')
                  THEN '{"Content-Type": "application/json"}'::jsonb ELSE '{}'::jsonb END
             || '{"Cache-Control": "no-store", "Access-Control-Expose-Headers": "X-Total-Count, Link"}'::jsonb
             || COALESCE(r.headers, '{}'),
             r.body)::auth.http_response
$$;

-- ----------------------------------------------------------------
-- auth.http_request: the /auth/v1 API (called by pg_restapi)
-- ----------------------------------------------------------------
CREATE FUNCTION auth.http_request(p_method text, p_path text, p_query jsonb, p_headers jsonb,
                                  p_body text, p_client_ip text)
RETURNS auth.http_response
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  path text := COALESCE(NULLIF(pg_catalog.rtrim(p_path, '/'), ''), '/');
  m text := pg_catalog.upper(p_method);
  q jsonb := COALESCE(p_query, '{}');
  h jsonb := COALESCE(p_headers, '{}');
  body jsonb;
  ip text := p_client_ip;
  bearer text;
  apikey text;
  claims jsonb;
  req jsonb;
  resp auth.http_response;
  bucket text;
  msg text;
  det text;
  st text;
  dj jsonb;
BEGIN
  IF auth._cfg_bool('trust_forwarded_for') AND COALESCE(h ->> 'x-forwarded-for', '') <> '' THEN
    ip := COALESCE(pg_catalog.host(auth._inet(pg_catalog.btrim(pg_catalog.split_part(h ->> 'x-forwarded-for', ',', 1)))), ip);
  END IF;
  IF path IN ('/sso/saml/acs', '/saml/acs') AND h ->> 'content-type' ~* '^application/x-www-form-urlencoded' THEN
    body := auth._form_decode(p_body);   -- SAML HTTP-POST binding
    IF body IS NULL THEN
      RETURN auth._finish(auth._err(400, 'bad_form', 'Could not parse the request body as a form'));
    END IF;
  ELSIF p_body IS NULL OR pg_catalog.btrim(p_body) = '' THEN
    body := '{}';
  ELSE
    BEGIN
      body := p_body::jsonb;
    EXCEPTION WHEN OTHERS THEN
      body := NULL;
    END;
    IF body IS NULL OR pg_catalog.jsonb_typeof(body) <> 'object' THEN
      RETURN auth._finish(auth._err(400, 'bad_json', 'Could not parse request body as a JSON object'));
    END IF;
  END IF;

  bearer := substring(h ->> 'authorization' FROM '^[Bb][Ee][Aa][Rr][Ee][Rr]\s+(\S+)\s*$');
  claims := auth._jwt_claims(bearer);
  apikey := NULLIF(h ->> 'apikey', '');
  req := pg_catalog.jsonb_build_object('method', m, 'path', path, 'query', q, 'headers', h, 'body', body,
                                       'ip', ip, 'bearer', bearer, 'bearer_claims', claims);

  -- browser navigations (e-mailed links, OAuth redirects) carry no API key
  IF NOT ((m = 'GET' AND path IN ('/health', '/verify', '/authorize', '/callback', '/.well-known/jwks.json',
                                   '/sso/saml/metadata', '/saml/metadata'))
          OR (m = 'POST' AND path IN ('/callback', '/sso/saml/acs', '/saml/acs')))
     AND auth._cfg_bool('require_apikey')
     AND (CASE WHEN apikey IS NULL OR apikey = bearer THEN claims ELSE auth._jwt_claims(apikey) END) IS NULL THEN
    RETURN auth._finish(auth._err(401, 'no_api_key', 'Invalid API key: send the anon or service_role key in the apikey header'));
  END IF;

  -- per-address rate limits
  bucket := CASE
    WHEN m = 'POST' AND path = '/token' AND q ->> 'grant_type' = 'refresh_token' THEN 'token_refresh'
    WHEN m = 'POST' AND path = '/token' THEN 'sign_in'
    WHEN m = 'GET' AND path IN ('/authorize', '/user/identities/authorize') THEN 'sign_in'
    WHEN m = 'POST' AND path IN ('/sso', '/sso/saml/acs', '/saml/acs') THEN 'sign_in'
    WHEN m = 'POST' AND path = '/signup' AND body ->> 'email' IS NULL AND body ->> 'phone' IS NULL THEN 'anonymous'
    WHEN m = 'POST' AND path = '/signup' THEN 'sign_in'
    WHEN path = '/verify' OR path ~ '^/factors/[^/]+/verify$' THEN 'verify'
    WHEN (m = 'POST' AND path IN ('/otp', '/magiclink', '/recover', '/resend')) OR (m = 'GET' AND path = '/reauthenticate') THEN 'otp'
  END;
  IF bucket IS NOT NULL AND ip IS NOT NULL
     AND NOT auth._rate_hit('ip_' || bucket, ip, auth._cfg_int('rate_limit_' || bucket),
                            CASE WHEN bucket = 'anonymous' THEN 3600 ELSE 300 END) THEN
    RETURN auth._finish(auth._err(429, 'over_request_rate_limit', 'Request rate limit reached'));
  END IF;

  BEGIN
    resp := auth._route(m, path, req);
  EXCEPTION
    WHEN SQLSTATE 'AUTHE' THEN
      GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT, det = PG_EXCEPTION_DETAIL;
      dj := det::jsonb;
      resp := auth._err((dj ->> 'status')::int, dj ->> 'error_code', msg,
                        CASE WHEN pg_catalog.jsonb_typeof(dj -> 'extra') = 'object' THEN dj -> 'extra' END);
    WHEN invalid_text_representation OR invalid_parameter_value OR invalid_datetime_format
         OR datetime_field_overflow OR numeric_value_out_of_range OR invalid_binary_representation THEN
      GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
      resp := auth._err(400, 'validation_failed', msg);
    WHEN unique_violation THEN
      resp := auth._err(422, 'conflict', 'The request conflicts with an existing record');
    WHEN OTHERS THEN
      GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT, st = RETURNED_SQLSTATE;
      RAISE WARNING 'pg_auth: % % failed: % (SQLSTATE %)', m, path, msg, st;
      resp := auth._err(500, 'unexpected_failure', 'Internal server error');
  END;
  RETURN auth._finish(resp);
END $$;
COMMENT ON FUNCTION auth.http_request(text, text, jsonb, jsonb, text, text) IS
'The Supabase-compatible /auth/v1 API; pg_restapi calls it as auth_admin for each request';

-- ----------------------------------------------------------------
-- Administration from SQL
-- ----------------------------------------------------------------

-- set_provider: configure an OAuth / OpenID Connect provider.  kind is
-- 'github', 'google' (endpoints filled in) or 'oidc' (pass the endpoint
-- URLs, or just issuer with discover => true to read
-- <issuer>/.well-known/openid-configuration).
CREATE FUNCTION auth.set_provider(name text, client_id text, client_secret text,
                                  kind text DEFAULT NULL, issuer text DEFAULT NULL,
                                  authorize_url text DEFAULT NULL, token_url text DEFAULT NULL,
                                  userinfo_url text DEFAULT NULL, scopes text DEFAULT NULL,
                                  enabled boolean DEFAULT true, discover boolean DEFAULT false,
                                  token_auth_method text DEFAULT 'client_secret_post')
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
    END IF;
    scopes := COALESCE(scopes, 'openid email profile');
  ELSE
    RAISE EXCEPTION 'kind must be github, google or oidc';
  END IF;
  IF authorize_url IS NULL OR token_url IS NULL THEN
    RAISE EXCEPTION 'authorize_url and token_url are required';
  END IF;
  IF authorize_url !~* '^https?://' OR token_url !~* '^https?://' OR COALESCE(userinfo_url, 'http://') !~* '^https?://' THEN
    RAISE EXCEPTION 'provider endpoints must be http(s) URLs';
  END IF;
  INSERT INTO auth.providers AS p (name, kind, enabled, client_id, client_secret, authorize_url, token_url,
                                   userinfo_url, issuer, scopes, token_auth_method)
  VALUES (set_provider.name, k, set_provider.enabled, set_provider.client_id, set_provider.client_secret,
          set_provider.authorize_url, set_provider.token_url, set_provider.userinfo_url, set_provider.issuer,
          COALESCE(set_provider.scopes, ''), set_provider.token_auth_method)
  ON CONFLICT ON CONSTRAINT providers_pkey DO UPDATE
    SET kind = EXCLUDED.kind, enabled = EXCLUDED.enabled, client_id = EXCLUDED.client_id,
        client_secret = EXCLUDED.client_secret, authorize_url = EXCLUDED.authorize_url,
        token_url = EXCLUDED.token_url, userinfo_url = EXCLUDED.userinfo_url, issuer = EXCLUDED.issuer,
        scopes = EXCLUDED.scopes, token_auth_method = EXCLUDED.token_auth_method, updated_at = pg_catalog.now();
END $$;
COMMENT ON FUNCTION auth.set_provider(text, text, text, text, text, text, text, text, text, boolean, boolean, text) IS
'Configure an OAuth/OIDC sign-in provider (github, google or generic oidc)';

-- sign_api_key: an anon or service_role key (a JWT) for clients.
CREATE FUNCTION auth.sign_api_key(role text, expires_in interval DEFAULT '10 years')
RETURNS text
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  now_s bigint := auth._epoch(pg_catalog.now());
BEGIN
  IF role NOT IN ('anon', 'service_role') THEN
    RAISE EXCEPTION 'API keys are for the anon and service_role roles';
  END IF;
  RETURN @extschema:pg_restapi@.pg_restapi_jwt_sign(pg_catalog.jsonb_build_object(
    'iss', auth._issuer(), 'role', role, 'iat', now_s,
    'exp', now_s + auth._epoch('epoch'::timestamptz + expires_in)));
END $$;
COMMENT ON FUNCTION auth.sign_api_key(text, interval) IS
'Sign an anon or service_role API key with pg_restapi.jwt_secret';

-- admin_create_user: create a user from SQL ({email, password, email_confirm,
-- user_metadata, app_metadata, phone, role, ...} like POST /admin/users)
CREATE FUNCTION auth.admin_create_user(attrs jsonb) RETURNS jsonb
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  msg text;
BEGIN
  RETURN auth._user_json(auth._admin_create(attrs, '{}'));
EXCEPTION WHEN SQLSTATE 'AUTHE' THEN
  GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
  RAISE EXCEPTION '%', msg USING ERRCODE = 'invalid_parameter_value';
END $$;
COMMENT ON FUNCTION auth.admin_create_user(jsonb) IS 'Create a user (attributes as for POST /admin/users)';

-- ================================================================
-- SAML 2.0 single sign-on (GoTrue-compatible)
--
--   POST /sso                         start: {provider_id | domain, redirect_to,
--                                     code_challenge, ...} -> {url} of the IdP
--                                     (AuthnRequest, HTTP-Redirect binding)
--   GET  /sso/saml/metadata           service provider metadata (?download=true)
--   POST /sso/saml/acs                assertion consumer service (HTTP-POST
--                                     binding: SAMLResponse + RelayState)
--   /admin/sso/providers[/{id}]       provider administration (service_role)
--
-- XML parsing and signature verification are C (auth_saml.c, libxml2 and
-- OpenSSL); the protocol checks are here.  Users signing in through SAML
-- get the identity provider "sso:<provider id>" and is_sso_user = true;
-- they are separate accounts (never linked to an existing account with
-- the same e-mail address) and can only sign in through their provider.
-- ================================================================

CREATE TABLE auth.sso_providers (
  id          uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  resource_id text UNIQUE CHECK (resource_id IS NULL OR pg_catalog.length(resource_id) BETWEEN 1 AND 255),
  disabled    boolean NOT NULL DEFAULT false,
  created_at  timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at  timestamptz NOT NULL DEFAULT pg_catalog.now()
);
COMMENT ON TABLE auth.sso_providers IS 'SSO (SAML 2.0) identity providers; see /auth/v1/admin/sso/providers';

CREATE TABLE auth.sso_domains (
  id              uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  sso_provider_id uuid NOT NULL REFERENCES auth.sso_providers ON DELETE CASCADE,
  domain          text NOT NULL UNIQUE CHECK (domain = pg_catalog.lower(domain) AND pg_catalog.length(domain) <= 253),
  created_at      timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at      timestamptz NOT NULL DEFAULT pg_catalog.now()
);
CREATE INDEX sso_domains_sso_provider_id_idx ON auth.sso_domains (sso_provider_id);

CREATE TABLE auth.saml_providers (
  id                  uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  sso_provider_id     uuid NOT NULL UNIQUE REFERENCES auth.sso_providers ON DELETE CASCADE,
  entity_id           text NOT NULL UNIQUE CHECK (entity_id <> ''),
  metadata_xml        text NOT NULL,
  metadata_url        text,
  attribute_mapping   jsonb,
  name_id_format      text,
  sso_url             text NOT NULL,             -- HTTP-Redirect SingleSignOnService (from the metadata)
  certificates        text[] NOT NULL,           -- signing certificates, base64 DER (from the metadata)
  metadata_fetched_at timestamptz,
  created_at          timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at          timestamptz NOT NULL DEFAULT pg_catalog.now()
);

-- Outstanding AuthnRequests (single use; RelayState is the id).
CREATE TABLE auth.saml_relay_states (
  id              uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
  sso_provider_id uuid NOT NULL REFERENCES auth.sso_providers ON DELETE CASCADE,
  request_id      text NOT NULL UNIQUE,
  for_email       text,
  redirect_to     text,
  flow_state_id   uuid REFERENCES auth.flow_state ON DELETE CASCADE,
  created_at      timestamptz NOT NULL DEFAULT pg_catalog.now(),
  updated_at      timestamptz NOT NULL DEFAULT pg_catalog.now()
);
CREATE INDEX saml_relay_states_created_at_idx ON auth.saml_relay_states (created_at);

-- Replay cache: IDs of consumed assertions until they expire.
CREATE TABLE auth.saml_assertions (
  sso_provider_id uuid NOT NULL REFERENCES auth.sso_providers ON DELETE CASCADE,
  assertion_id    text NOT NULL,
  expires_at      timestamptz NOT NULL,
  PRIMARY KEY (sso_provider_id, assertion_id)
);
CREATE INDEX saml_assertions_expires_at_idx ON auth.saml_assertions (expires_at);

SELECT pg_catalog.pg_extension_config_dump('auth.sso_providers', '');
SELECT pg_catalog.pg_extension_config_dump('auth.sso_domains', '');
SELECT pg_catalog.pg_extension_config_dump('auth.saml_providers', '');

-- Decode and verify a SAMLResponse against the certificates (NULL: only
-- peek at the claimed issuer and InResponseTo, nothing verified).
CREATE FUNCTION auth._saml_verify_response(response text, certificates text[], allow_sha1 boolean, max_size int)
RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_auth_saml_verify_response'
LANGUAGE C VOLATILE;

CREATE FUNCTION auth._saml_parse_metadata(xml text) RETURNS jsonb
AS 'MODULE_PATHNAME', 'pg_auth_saml_parse_metadata'
LANGUAGE C STRICT VOLATILE;

CREATE FUNCTION auth._saml_sign(data text, key_pem text) RETURNS text
AS 'MODULE_PATHNAME', 'pg_auth_saml_sign'
LANGUAGE C STRICT VOLATILE;

CREATE FUNCTION auth._saml_entity_id() RETURNS text
LANGUAGE sql STABLE AS $$
  SELECT COALESCE(NULLIF(auth._cfg('saml_entity_id'), ''), auth._api_url() || '/sso/saml/metadata')
$$;

CREATE FUNCTION auth._saml_acs_url() RETURNS text
LANGUAGE sql STABLE AS $$ SELECT auth._api_url() || '/sso/saml/acs' $$;

-- SAML endpoints answer only when built with libxml2 and saml_enabled is on.
CREATE FUNCTION auth._saml_check() RETURNS void
LANGUAGE plpgsql STABLE AS $$
BEGIN
  IF NOT auth._saml_available() THEN
    PERFORM auth._raise(501, 'saml_provider_disabled',
                        'SAML 2.0 is not available: pg_auth was built without libxml2');
  END IF;
  IF NOT auth._cfg_bool('saml_enabled') THEN
    PERFORM auth._raise(404, 'saml_provider_disabled', 'SAML 2.0 is disabled');
  END IF;
END $$;

-- application/x-www-form-urlencoded -> {"name": "value"} (first occurrence
-- of each name, at most 32 fields); NULL when not valid UTF-8.
CREATE FUNCTION auth._form_decode(p text) RETURNS jsonb
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  out jsonb := '{}';
  pair text;
  k text;
  v text;
  n int := 0;
BEGIN
  FOREACH pair IN ARRAY pg_catalog.string_to_array(COALESCE(p, ''), '&') LOOP
    CONTINUE WHEN pair = '';
    n := n + 1;
    EXIT WHEN n > 32;
    k := pg_catalog.split_part(pair, '=', 1);
    v := pg_catalog.substr(pair, pg_catalog.length(k) + 2);
    SELECT pg_catalog.convert_from(pg_catalog.decode(COALESCE(pg_catalog.string_agg(
             CASE WHEN m[1] IS NOT NULL THEN pg_catalog.substr(m[1], 2)
                  ELSE pg_catalog.encode(pg_catalog.convert_to(m[2], 'UTF8'), 'hex') END, '' ORDER BY o), ''), 'hex'), 'UTF8')
      INTO k
      FROM pg_catalog.regexp_matches(pg_catalog.replace(k, '+', ' '), '(%[0-9A-Fa-f]{2})|([^%]+|%)', 'g') WITH ORDINALITY AS x(m, o);
    SELECT pg_catalog.convert_from(pg_catalog.decode(COALESCE(pg_catalog.string_agg(
             CASE WHEN m[1] IS NOT NULL THEN pg_catalog.substr(m[1], 2)
                  ELSE pg_catalog.encode(pg_catalog.convert_to(m[2], 'UTF8'), 'hex') END, '' ORDER BY o), ''), 'hex'), 'UTF8')
      INTO v
      FROM pg_catalog.regexp_matches(pg_catalog.replace(v, '+', ' '), '(%[0-9A-Fa-f]{2})|([^%]+|%)', 'g') WITH ORDINALITY AS x(m, o);
    IF NOT out ? k THEN
      out := out || pg_catalog.jsonb_build_object(k, v);
    END IF;
  END LOOP;
  RETURN out;
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END $$;

-- Raw DEFLATE (RFC 1951) with stored blocks: what the HTTP-Redirect
-- binding needs, without a compression library.
CREATE FUNCTION auth._deflate_stored(p bytea) RETURNS bytea
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
  out bytea := '';
  pos int := 0;
  n int := pg_catalog.length(p);
  len int;
BEGIN
  LOOP
    len := LEAST(n - pos, 65535);
    out := out || pg_catalog.decode(
             CASE WHEN pos + len >= n THEN '01' ELSE '00' END
             || pg_catalog.lpad(pg_catalog.to_hex(len & 255), 2, '0') || pg_catalog.lpad(pg_catalog.to_hex(len >> 8), 2, '0')
             || pg_catalog.lpad(pg_catalog.to_hex((65535 - len) & 255), 2, '0')
             || pg_catalog.lpad(pg_catalog.to_hex((65535 - len) >> 8), 2, '0'), 'hex')
           || pg_catalog.substr(p, pos + 1, len);
    pos := pos + len;
    EXIT WHEN pos >= n;
  END LOOP;
  RETURN out;
END $$;

-- xs:dateTime with a time zone (as SAML requires) -> timestamptz; NULL if malformed
CREATE FUNCTION auth._saml_time(p text) RETURNS timestamptz
LANGUAGE plpgsql STABLE AS $$
BEGIN
  IF p IS NULL OR p !~ '^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$' THEN
    RETURN NULL;
  END IF;
  RETURN p::timestamptz;
EXCEPTION WHEN OTHERS THEN
  RETURN NULL;
END $$;

-- ----------------------------------------------------------------
-- Provider administration
-- ----------------------------------------------------------------

CREATE FUNCTION auth._sso_provider_json(p_id uuid) RETURNS jsonb
LANGUAGE sql STABLE AS $$
  SELECT auth._strip_nulls(pg_catalog.jsonb_build_object(
           'id', sp.id, 'resource_id', sp.resource_id, 'disabled', sp.disabled,
           'created_at', sp.created_at, 'updated_at', sp.updated_at))
         || pg_catalog.jsonb_build_object(
           'saml', (SELECT auth._strip_nulls(pg_catalog.jsonb_build_object(
                             'id', s.id, 'entity_id', s.entity_id, 'metadata_url', s.metadata_url,
                             'metadata_xml', s.metadata_xml, 'name_id_format', s.name_id_format,
                             'created_at', s.created_at, 'updated_at', s.updated_at))
                           || pg_catalog.jsonb_build_object('attribute_mapping', COALESCE(s.attribute_mapping, '{}'))
                      FROM auth.saml_providers s WHERE s.sso_provider_id = sp.id),
           'domains', (SELECT COALESCE(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                                'id', d.id, 'domain', d.domain, 'created_at', d.created_at,
                                'updated_at', d.updated_at) ORDER BY d.domain), '[]')
                         FROM auth.sso_domains d WHERE d.sso_provider_id = sp.id))
  FROM auth.sso_providers sp WHERE sp.id = p_id
$$;

-- Metadata from metadata_xml or metadata_url: {xml, url, md (parsed)}
CREATE FUNCTION auth._saml_load_metadata(b jsonb) RETURNS jsonb
LANGUAGE plpgsql AS $$
DECLARE
  xml text := b ->> 'metadata_xml';
  url text := NULLIF(pg_catalog.btrim(b ->> 'metadata_url'), '');
  r record;
  md jsonb;
  msg text;
BEGIN
  IF (NULLIF(xml, '') IS NULL) = (url IS NULL) THEN
    PERFORM auth._raise(400, 'validation_failed', 'Exactly one of metadata_xml or metadata_url is required');
  END IF;
  IF url IS NOT NULL THEN
    IF pg_catalog.length(url) > 2048
       OR (url !~* '^https://[^/?#\s@\\]+([/?][^\s\\]*)?$'
           AND url !~* '^http://(localhost|127\.0\.0\.1|\[::1\])(:\d+)?([/?][^\s\\]*)?$') THEN
      PERFORM auth._raise(400, 'validation_failed', 'metadata_url must be an https:// URL');
    END IF;
    IF NOT auth._have_curl() THEN
      PERFORM auth._raise(400, 'saml_metadata_fetch_failed', 'metadata_url needs pg_auth built with libcurl: send metadata_xml instead');
    END IF;
    BEGIN
      SELECT * INTO r FROM auth._http_fetch('GET', url, ARRAY['Accept: application/samlmetadata+xml, application/xml, text/xml'],
                                            NULL, auth._cfg_int('http_timeout_ms'));
    EXCEPTION WHEN OTHERS THEN
      GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
      PERFORM auth._raise(400, 'saml_metadata_fetch_failed', 'Fetching the SAML metadata failed: ' || msg);
    END;
    IF r.status <> 200 OR r.body IS NULL THEN
      PERFORM auth._raise(400, 'saml_metadata_fetch_failed', 'Fetching the SAML metadata failed with HTTP ' || COALESCE(r.status, 0));
    END IF;
    xml := r.body;
  END IF;
  IF pg_catalog.octet_length(xml) > 1048576 THEN
    PERFORM auth._raise(400, 'validation_failed', 'SAML metadata is too large');
  END IF;
  BEGIN
    md := auth._saml_parse_metadata(xml);
  EXCEPTION WHEN SQLSTATE 'SAML0' OR invalid_parameter_value OR character_not_in_repertoire
                 OR untranslatable_character OR feature_not_supported THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    PERFORM auth._raise(400, 'validation_failed', 'Invalid SAML metadata: ' || msg);
  END;
  IF md ->> 'sso_redirect_url' IS NULL OR md ->> 'sso_redirect_url' !~* '^https?://[^/?#\s@\\]+([/?][^\s\\]*)?$' THEN
    PERFORM auth._raise(400, 'validation_failed',
                        'SAML metadata has no usable HTTP-Redirect SingleSignOnService (the only binding supported for requests)');
  END IF;
  RETURN pg_catalog.jsonb_build_object('xml', xml, 'url', url, 'md', md);
END $$;

CREATE FUNCTION auth._sso_domain_list(p jsonb) RETURNS text[]
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  out text[] := '{}';
  d text;
BEGIN
  IF p IS NULL OR pg_catalog.jsonb_typeof(p) = 'null' THEN
    RETURN out;
  END IF;
  IF pg_catalog.jsonb_typeof(p) <> 'array' OR pg_catalog.jsonb_array_length(p) > 100 THEN
    PERFORM auth._raise(400, 'validation_failed', 'domains must be an array of (at most 100) domain names');
  END IF;
  FOR d IN SELECT pg_catalog.lower(pg_catalog.btrim(x #>> '{}')) FROM pg_catalog.jsonb_array_elements(p) x LOOP
    IF d IS NULL OR pg_catalog.length(d) > 253
       OR d !~ '^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$' THEN
      PERFORM auth._raise(400, 'validation_failed', 'invalid domain name: ' || COALESCE(d, 'null'));
    END IF;
    IF NOT d = ANY (out) THEN
      out := out || d;
    END IF;
  END LOOP;
  RETURN out;
END $$;

-- attribute_mapping: {"keys": {"<claim>": {"name": "<attribute>", "names": [...],
--                                          "default": <json>, "array": <bool>}}}
CREATE FUNCTION auth._saml_check_mapping(p jsonb) RETURNS jsonb
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
  e record;
BEGIN
  IF p IS NULL OR pg_catalog.jsonb_typeof(p) = 'null' THEN
    RETURN NULL;
  END IF;
  IF pg_catalog.jsonb_typeof(p) <> 'object' OR (p ? 'keys' AND pg_catalog.jsonb_typeof(p -> 'keys') <> 'object')
     OR pg_catalog.length(p::text) > 65536 THEN
    PERFORM auth._raise(400, 'validation_failed', 'attribute_mapping must be an object {"keys": {...}}');
  END IF;
  FOR e IN SELECT * FROM pg_catalog.jsonb_each(COALESCE(p -> 'keys', '{}')) LOOP
    IF pg_catalog.jsonb_typeof(e.value) <> 'object'
       OR (e.value ? 'name' AND pg_catalog.jsonb_typeof(e.value -> 'name') <> 'string')
       OR (e.value ? 'names' AND (pg_catalog.jsonb_typeof(e.value -> 'names') <> 'array'
           OR EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements(e.value -> 'names') x
                       WHERE pg_catalog.jsonb_typeof(x) <> 'string')))
       OR (e.value ? 'array' AND pg_catalog.jsonb_typeof(e.value -> 'array') <> 'boolean') THEN
      PERFORM auth._raise(400, 'validation_failed', 'invalid attribute_mapping for key ' || e.key);
    END IF;
  END LOOP;
  RETURN p;
END $$;

CREATE FUNCTION auth._saml_check_name_id_format(p text) RETURNS text
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF p IS NULL OR p = '' THEN
    RETURN NULL;
  END IF;
  IF p NOT IN ('urn:oasis:names:tc:SAML:2.0:nameid-format:persistent',
               'urn:oasis:names:tc:SAML:2.0:nameid-format:transient',
               'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress',
               'urn:oasis:names:tc:SAML:1.1:nameid-format:unspecified') THEN
    PERFORM auth._raise(400, 'validation_failed', 'name_id_format must be a SAML persistent, transient, emailAddress or unspecified NameID format');
  END IF;
  RETURN p;
END $$;

CREATE FUNCTION auth._sso_set_domains(p_provider uuid, p_domains text[]) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  DELETE FROM auth.sso_domains WHERE sso_provider_id = p_provider AND NOT domain = ANY (p_domains);
  IF EXISTS (SELECT 1 FROM auth.sso_domains WHERE domain = ANY (p_domains) AND sso_provider_id <> p_provider) THEN
    PERFORM auth._raise(400, 'sso_domain_already_exists', 'SSO domain already assigned to another provider');
  END IF;
  INSERT INTO auth.sso_domains (sso_provider_id, domain)
  SELECT p_provider, d FROM pg_catalog.unnest(p_domains) d
  ON CONFLICT (domain) DO NOTHING;
END $$;

-- POST /admin/sso/providers
CREATE FUNCTION auth._h_sso_provider_create(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  m jsonb;
  doms text[];
  mapping jsonb;
  nif text;
  pid uuid;
BEGIN
  IF COALESCE(b ->> 'type', '') <> 'saml' THEN
    PERFORM auth._raise(400, 'validation_failed', 'Only "saml" is supported for type');
  END IF;
  doms := auth._sso_domain_list(b -> 'domains');
  mapping := auth._saml_check_mapping(b -> 'attribute_mapping');
  nif := auth._saml_check_name_id_format(b ->> 'name_id_format');
  m := auth._saml_load_metadata(b);
  IF EXISTS (SELECT 1 FROM auth.saml_providers WHERE entity_id = m -> 'md' ->> 'entity_id') THEN
    PERFORM auth._raise(422, 'saml_idp_already_exists', 'A SAML provider with this entity ID (' || (m -> 'md' ->> 'entity_id') || ') already exists');
  END IF;
  INSERT INTO auth.sso_providers (resource_id, disabled)
  VALUES (NULLIF(b ->> 'resource_id', ''), COALESCE((b ->> 'disabled')::boolean, false))
  RETURNING id INTO pid;
  INSERT INTO auth.saml_providers (sso_provider_id, entity_id, metadata_xml, metadata_url, attribute_mapping,
                                   name_id_format, sso_url, certificates, metadata_fetched_at)
  VALUES (pid, m -> 'md' ->> 'entity_id', m ->> 'xml', m ->> 'url', mapping, nif, m -> 'md' ->> 'sso_redirect_url',
          ARRAY(SELECT pg_catalog.jsonb_array_elements_text(m -> 'md' -> 'certificates')),
          CASE WHEN m ->> 'url' IS NOT NULL THEN pg_catalog.now() END);
  PERFORM auth._sso_set_domains(pid, doms);
  RETURN auth._ok(auth._sso_provider_json(pid), 201);
END $$;

-- PUT /admin/sso/providers/{id}
CREATE FUNCTION auth._h_sso_provider_update(req jsonb, p_id uuid) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  s auth.saml_providers;
  m jsonb;
BEGIN
  SELECT * INTO s FROM auth.saml_providers WHERE sso_provider_id = p_id FOR UPDATE;
  IF NOT FOUND THEN
    PERFORM auth._raise(404, 'sso_provider_not_found', 'SSO provider not found');
  END IF;
  IF b ? 'type' AND b ->> 'type' IS DISTINCT FROM 'saml' THEN
    PERFORM auth._raise(400, 'validation_failed', 'Only "saml" is supported for type');
  END IF;
  IF NULLIF(b ->> 'metadata_xml', '') IS NOT NULL OR NULLIF(b ->> 'metadata_url', '') IS NOT NULL THEN
    m := auth._saml_load_metadata(b);
    IF m -> 'md' ->> 'entity_id' IS DISTINCT FROM s.entity_id THEN
      PERFORM auth._raise(400, 'saml_entity_id_mismatch', 'The new metadata names a different entity ID; create a new provider instead');
    END IF;
    UPDATE auth.saml_providers
       SET metadata_xml = m ->> 'xml', metadata_url = m ->> 'url', sso_url = m -> 'md' ->> 'sso_redirect_url',
           certificates = ARRAY(SELECT pg_catalog.jsonb_array_elements_text(m -> 'md' -> 'certificates')),
           metadata_fetched_at = CASE WHEN m ->> 'url' IS NOT NULL THEN pg_catalog.now() END,
           updated_at = pg_catalog.now()
     WHERE id = s.id;
  END IF;
  IF b ? 'attribute_mapping' THEN
    UPDATE auth.saml_providers SET attribute_mapping = auth._saml_check_mapping(b -> 'attribute_mapping'),
                                   updated_at = pg_catalog.now() WHERE id = s.id;
  END IF;
  IF b ? 'name_id_format' THEN
    UPDATE auth.saml_providers SET name_id_format = auth._saml_check_name_id_format(b ->> 'name_id_format'),
                                   updated_at = pg_catalog.now() WHERE id = s.id;
  END IF;
  IF b ? 'domains' THEN
    PERFORM auth._sso_set_domains(p_id, auth._sso_domain_list(b -> 'domains'));
  END IF;
  UPDATE auth.sso_providers
     SET disabled = CASE WHEN b ? 'disabled' THEN COALESCE((b ->> 'disabled')::boolean, false) ELSE disabled END,
         resource_id = CASE WHEN b ? 'resource_id' THEN NULLIF(b ->> 'resource_id', '') ELSE resource_id END,
         updated_at = pg_catalog.now()
   WHERE id = p_id;
  RETURN auth._ok(auth._sso_provider_json(p_id));
END $$;

-- Re-read metadata_url metadata older than saml_metadata_refresh seconds
-- (certificate rotation); failures keep the current metadata.
CREATE FUNCTION auth._saml_refresh_metadata(s auth.saml_providers) RETURNS auth.saml_providers
LANGUAGE plpgsql AS $$
DECLARE
  m jsonb;
  msg text;
  secs int := auth._cfg_int('saml_metadata_refresh');
BEGIN
  IF s.metadata_url IS NULL OR secs <= 0
     OR s.metadata_fetched_at > pg_catalog.now() - pg_catalog.make_interval(secs => secs) THEN
    RETURN s;
  END IF;
  BEGIN
    m := auth._saml_load_metadata(pg_catalog.jsonb_build_object('metadata_url', s.metadata_url));
    IF m -> 'md' ->> 'entity_id' IS DISTINCT FROM s.entity_id THEN
      RAISE EXCEPTION 'the metadata now names entity ID %', m -> 'md' ->> 'entity_id';
    END IF;
    UPDATE auth.saml_providers
       SET metadata_xml = m ->> 'xml', sso_url = m -> 'md' ->> 'sso_redirect_url',
           certificates = ARRAY(SELECT pg_catalog.jsonb_array_elements_text(m -> 'md' -> 'certificates')),
           metadata_fetched_at = pg_catalog.now(), updated_at = pg_catalog.now()
     WHERE id = s.id RETURNING * INTO s;
  EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RAISE WARNING 'pg_auth: refreshing SAML metadata of % failed: %', s.entity_id, msg;
    UPDATE auth.saml_providers SET metadata_fetched_at = pg_catalog.now() WHERE id = s.id;
  END;
  RETURN s;
END $$;

-- ----------------------------------------------------------------
-- Sign-in
-- ----------------------------------------------------------------

-- POST /sso
CREATE FUNCTION auth._h_sso(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  pid text := NULLIF(b ->> 'provider_id', '');
  dom text := pg_catalog.lower(pg_catalog.btrim(NULLIF(b ->> 'domain', '')));
  sp auth.sso_providers;
  s auth.saml_providers;
  flow uuid;
  rs_id uuid;
  req_id text := '_' || pg_catalog.encode(@extschema:pgcrypto@.gen_random_bytes(20), 'hex');
  xml text;
  q text;
  key text := auth._cfg('saml_private_key');
  url text;
BEGIN
  PERFORM auth._saml_check();
  IF (pid IS NULL) = (dom IS NULL) THEN
    PERFORM auth._raise(400, 'validation_failed', 'Only one of provider_id or domain supported');
  END IF;
  IF pid IS NOT NULL THEN
    IF pid !~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' THEN
      PERFORM auth._raise(400, 'validation_failed', 'provider_id must be a UUID');
    END IF;
    SELECT * INTO sp FROM auth.sso_providers WHERE id = pid::uuid;
  ELSE
    SELECT p.* INTO sp FROM auth.sso_providers p JOIN auth.sso_domains d ON d.sso_provider_id = p.id
     WHERE d.domain = dom;
  END IF;
  IF sp.id IS NULL OR sp.disabled THEN
    PERFORM auth._raise(404, 'sso_provider_not_found', 'No SSO provider assigned for this domain');
  END IF;
  SELECT * INTO s FROM auth.saml_providers WHERE sso_provider_id = sp.id;
  s := auth._saml_refresh_metadata(s);

  DELETE FROM auth.saml_relay_states
   WHERE created_at < pg_catalog.now() - pg_catalog.make_interval(secs => auth._cfg_int('saml_relay_state_validity'));
  flow := auth._pkce_flow(b, 'sso/saml');
  INSERT INTO auth.saml_relay_states (sso_provider_id, request_id, redirect_to, flow_state_id)
  VALUES (sp.id, req_id, auth._redirect_target(b ->> 'redirect_to'), flow)
  RETURNING id INTO rs_id;

  xml := '<samlp:AuthnRequest xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol"'
      || ' xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion"'
      || ' ID="' || req_id || '" Version="2.0"'
      || ' IssueInstant="' || pg_catalog.to_char(pg_catalog.now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') || '"'
      || ' Destination="' || auth._html_escape(s.sso_url) || '"'
      || ' AssertionConsumerServiceURL="' || auth._html_escape(auth._saml_acs_url()) || '"'
      || ' ProtocolBinding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST">'
      || '<saml:Issuer>' || auth._html_escape(auth._saml_entity_id()) || '</saml:Issuer>'
      || '<samlp:NameIDPolicy'
      || CASE WHEN s.name_id_format IS NOT NULL THEN ' Format="' || auth._html_escape(s.name_id_format) || '"' ELSE '' END
      || ' AllowCreate="true"/>'
      || '</samlp:AuthnRequest>';
  q := 'SAMLRequest=' || auth._urlencode(pg_catalog.translate(pg_catalog.encode(
          auth._deflate_stored(pg_catalog.convert_to(xml, 'UTF8')), 'base64'), E'\n', ''))
       || '&RelayState=' || auth._urlencode(rs_id::text);
  IF key <> '' THEN
    q := q || '&SigAlg=' || auth._urlencode('http://www.w3.org/2001/04/xmldsig-more#rsa-sha256');
    q := q || '&Signature=' || auth._urlencode(auth._saml_sign(q, key));
  END IF;
  url := s.sso_url || CASE WHEN pg_catalog.strpos(s.sso_url, '?') > 0 THEN '&' ELSE '?' END || q;
  IF COALESCE(b ->> 'skip_http_redirect', 'false') = 'true' THEN
    RETURN auth._ok(pg_catalog.jsonb_build_object('url', url));
  END IF;
  RETURN auth._redirect(url, 303);
END $$;

-- GET /sso/saml/metadata
CREATE FUNCTION auth._h_saml_metadata(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  cert text := pg_catalog.regexp_replace(auth._cfg('saml_certificate'), '-----[A-Z0-9 ]+-----|\s', '', 'g');
  signed boolean := auth._cfg('saml_private_key') <> '' AND cert <> '';
  xml text;
BEGIN
  PERFORM auth._saml_check();
  xml := '<?xml version="1.0" encoding="UTF-8"?>' || E'\n'
      || '<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata"'
      || ' entityID="' || auth._html_escape(auth._saml_entity_id()) || '">'
      || '<md:SPSSODescriptor AuthnRequestsSigned="' || CASE WHEN signed THEN 'true' ELSE 'false' END || '"'
      || ' WantAssertionsSigned="true" protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">'
      || CASE WHEN signed THEN
           '<md:KeyDescriptor use="signing"><ds:KeyInfo xmlns:ds="http://www.w3.org/2000/09/xmldsig#">'
           || '<ds:X509Data><ds:X509Certificate>' || auth._html_escape(cert) || '</ds:X509Certificate></ds:X509Data>'
           || '</ds:KeyInfo></md:KeyDescriptor>' ELSE '' END
      || '<md:NameIDFormat>urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress</md:NameIDFormat>'
      || '<md:NameIDFormat>urn:oasis:names:tc:SAML:2.0:nameid-format:persistent</md:NameIDFormat>'
      || '<md:AssertionConsumerService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST"'
      || ' Location="' || auth._html_escape(auth._saml_acs_url()) || '" index="0" isDefault="true"/>'
      || '</md:SPSSODescriptor></md:EntityDescriptor>' || E'\n';
  RETURN auth._ok(pg_catalog.to_jsonb(xml), 200,
                  pg_catalog.jsonb_build_object('Content-Type', 'application/xml; charset=utf-8')
                  || CASE WHEN COALESCE(req -> 'query' ->> 'download', '') IN ('true', '1')
                          THEN '{"Content-Disposition": "attachment; filename=\"metadata.xml\""}'::jsonb
                          ELSE '{}'::jsonb END);
END $$;

-- Protocol checks of a verified response; (NULL, NULL) when it is acceptable.
CREATE FUNCTION auth._saml_check_response(r jsonb, s auth.saml_providers, p_request_id text,
                                          OUT code text, OUT msg text)
LANGUAGE plpgsql STABLE AS $$
DECLARE
  a jsonb := r -> 'assertion';
  c jsonb := a -> 'conditions';
  skew interval := pg_catalog.make_interval(secs => auth._cfg_int('saml_clock_skew'));
  now_ts timestamptz := pg_catalog.now();
  acs text := auth._saml_acs_url();
  sp text := auth._saml_entity_id();
  sc jsonb;
  ok boolean := false;
  ar jsonb;
BEGIN
  IF r ->> 'status' IS DISTINCT FROM 'urn:oasis:names:tc:SAML:2.0:status:Success' THEN
    code := 'saml_authentication_failed';
    msg := 'The identity provider did not sign the user in: '
           || pg_catalog.regexp_replace(COALESCE(r ->> 'status_detail', r ->> 'status', 'no status'), '^.*:', '')
           || COALESCE(' (' || pg_catalog.left(r ->> 'status_message', 200) || ')', '');
    RETURN;
  END IF;
  code := 'saml_assertion_invalid';
  IF r ->> 'issuer' IS NOT NULL AND r ->> 'issuer' <> s.entity_id THEN
    msg := 'SAML Response issuer does not match the provider'; RETURN;
  END IF;
  IF a ->> 'issuer' IS DISTINCT FROM s.entity_id THEN
    msg := 'SAML Assertion issuer does not match the provider'; RETURN;
  END IF;
  IF r ->> 'destination' IS DISTINCT FROM acs
     AND (r ->> 'destination' IS NOT NULL OR (r ->> 'response_signed')::boolean) THEN
    msg := 'SAML Response Destination is not this service''s ACS URL'; RETURN;
  END IF;
  IF r ->> 'in_response_to' IS DISTINCT FROM p_request_id AND r ->> 'in_response_to' IS NOT NULL THEN
    msg := 'SAML Response InResponseTo does not match the request'; RETURN;
  END IF;
  IF COALESCE(a ->> 'id', '') = '' THEN
    msg := 'SAML Assertion has no ID'; RETURN;
  END IF;
  IF COALESCE(pg_catalog.btrim(a ->> 'name_id'), '') = '' OR pg_catalog.length(a ->> 'name_id') > 1024 THEN
    code := 'saml_assertion_no_user_id';
    msg := 'SAML Assertion has no usable NameID'; RETURN;
  END IF;

  -- a bearer SubjectConfirmation for this ACS, in time, for this request
  FOR sc IN SELECT x FROM pg_catalog.jsonb_array_elements(a -> 'subject_confirmations') x LOOP
    CONTINUE WHEN sc ->> 'method' IS DISTINCT FROM 'urn:oasis:names:tc:SAML:2.0:cm:bearer';
    CONTINUE WHEN sc ->> 'recipient' IS DISTINCT FROM acs;
    CONTINUE WHEN auth._saml_time(sc ->> 'not_on_or_after') IS NULL
               OR auth._saml_time(sc ->> 'not_on_or_after') <= now_ts - skew;
    CONTINUE WHEN sc ->> 'not_before' IS NOT NULL
              AND COALESCE(auth._saml_time(sc ->> 'not_before') > now_ts + skew, true);
    CONTINUE WHEN sc ->> 'in_response_to' IS DISTINCT FROM p_request_id;
    ok := true;
    EXIT;
  END LOOP;
  IF NOT ok THEN
    msg := 'SAML Assertion has no valid bearer SubjectConfirmation (Recipient, NotOnOrAfter, InResponseTo)'; RETURN;
  END IF;
  IF p_request_id IS NOT NULL AND r ->> 'in_response_to' IS NULL
     AND NOT EXISTS (SELECT 1 FROM pg_catalog.jsonb_array_elements(a -> 'subject_confirmations') x
                      WHERE x ->> 'in_response_to' = p_request_id) THEN
    msg := 'SAML Response does not answer the request'; RETURN;
  END IF;

  IF c IS NULL OR pg_catalog.jsonb_typeof(c) <> 'object' THEN
    msg := 'SAML Assertion has no Conditions'; RETURN;
  END IF;
  IF (c ->> 'not_before' IS NOT NULL AND COALESCE(auth._saml_time(c ->> 'not_before') > now_ts + skew, true))
     OR (c ->> 'not_on_or_after' IS NOT NULL AND COALESCE(auth._saml_time(c ->> 'not_on_or_after') <= now_ts - skew, true)) THEN
    code := 'saml_assertion_expired';
    msg := 'SAML Assertion is not valid at this time (Conditions NotBefore/NotOnOrAfter)'; RETURN;
  END IF;
  IF pg_catalog.jsonb_array_length(COALESCE(c -> 'audience_restrictions', '[]')) = 0 THEN
    msg := 'SAML Assertion has no AudienceRestriction'; RETURN;
  END IF;
  FOR ar IN SELECT x FROM pg_catalog.jsonb_array_elements(c -> 'audience_restrictions') x LOOP
    IF NOT ar @> pg_catalog.jsonb_build_array(sp) THEN
      msg := 'SAML Assertion is not meant for this service (Audience)'; RETURN;
    END IF;
  END LOOP;
  code := NULL;
END $$;

-- Find or create the user of a verified assertion.
CREATE FUNCTION auth._saml_user(s auth.saml_providers, a jsonb, req jsonb) RETURNS auth.users
LANGUAGE plpgsql AS $$
DECLARE
  v_provider text := 'sso:' || s.sso_provider_id;
  name_id text := pg_catalog.btrim(a ->> 'name_id');
  attrs jsonb := '{}';
  at jsonb;
  mapping jsonb := s.attribute_mapping -> 'keys';
  claims jsonb := '{}';
  e record;
  vals jsonb;
  nm text;
  v_email text;
  prof jsonb;
  ident auth.identities;
  u auth.users;
BEGIN
  FOR at IN SELECT x FROM pg_catalog.jsonb_array_elements(COALESCE(a -> 'attributes', '[]')) x LOOP
    IF at ->> 'name' IS NOT NULL AND NOT attrs ? (at ->> 'name') THEN
      attrs := attrs || pg_catalog.jsonb_build_object(at ->> 'name', at -> 'values');
    END IF;
    IF at ->> 'friendly_name' IS NOT NULL AND NOT attrs ? (at ->> 'friendly_name') THEN
      attrs := attrs || pg_catalog.jsonb_build_object(at ->> 'friendly_name', at -> 'values');
    END IF;
  END LOOP;

  IF mapping IS NOT NULL AND pg_catalog.jsonb_typeof(mapping) = 'object' THEN
    FOR e IN SELECT * FROM pg_catalog.jsonb_each(mapping) LOOP
      vals := NULL;
      FOR nm IN SELECT e.value ->> 'name' WHERE e.value ? 'name'
                UNION ALL SELECT pg_catalog.jsonb_array_elements_text(COALESCE(e.value -> 'names', '[]')) LOOP
        IF attrs ? nm AND pg_catalog.jsonb_array_length(attrs -> nm) > 0 THEN
          vals := attrs -> nm;
          EXIT;
        END IF;
      END LOOP;
      IF vals IS NOT NULL THEN
        claims := claims || pg_catalog.jsonb_build_object(e.key,
                    CASE WHEN COALESCE((e.value ->> 'array')::boolean, false) THEN vals ELSE vals -> 0 END);
      ELSIF e.value ? 'default' THEN
        claims := claims || pg_catalog.jsonb_build_object(e.key, e.value -> 'default');
      END IF;
    END LOOP;
  ELSE
    -- no mapping: every attribute (one value: a string, several: an array)
    SELECT COALESCE(pg_catalog.jsonb_object_agg(x.key, CASE WHEN pg_catalog.jsonb_array_length(x.value) = 1
                                                             THEN x.value -> 0 ELSE x.value END), '{}')
      INTO claims
      FROM (SELECT * FROM pg_catalog.jsonb_each(attrs) LIMIT 100) x
     WHERE pg_catalog.jsonb_array_length(x.value) > 0;
  END IF;

  v_email := CASE WHEN pg_catalog.jsonb_typeof(claims -> 'email') = 'string' THEN claims ->> 'email' END;
  IF v_email IS NULL THEN
    SELECT attrs -> n ->> 0 INTO v_email
      FROM pg_catalog.unnest(ARRAY['email', 'mail', 'Email', 'emailAddress',
                                   'http://schemas.xmlsoap.org/ws/2005/05/identity/claims/emailaddress',
                                   'urn:oid:0.9.2342.19200300.100.1.3']) WITH ORDINALITY AS t(n, o)
     WHERE attrs ? n ORDER BY o LIMIT 1;
  END IF;
  IF v_email IS NULL AND (a ->> 'name_id_format' = 'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress'
                          OR name_id ~ '^[^@\s]+@[^@\s]+\.[^@\s.]+$') THEN
    v_email := name_id;
  END IF;
  v_email := pg_catalog.lower(pg_catalog.btrim(v_email));
  IF v_email IS NOT NULL AND (pg_catalog.length(v_email) > 255
       OR v_email !~ '^[^@\s<>(),;:"\[\]\\]+@[^@\s<>(),;:"\[\]\\]+\.[^@\s<>(),;:"\[\]\\.]+$') THEN
    v_email := NULL;
  END IF;

  prof := claims || auth._strip_nulls(pg_catalog.jsonb_build_object(
            'iss', s.entity_id, 'sub', name_id, 'provider_id', name_id,
            'email', v_email, 'email_verified', v_email IS NOT NULL, 'phone_verified', false,
            'custom_claims', claims));

  SELECT * INTO ident FROM auth.identities WHERE provider = v_provider AND provider_id = name_id;
  IF ident.id IS NOT NULL THEN
    u := auth._get_user(ident.user_id);
    IF u.id IS NULL OR u.deleted_at IS NOT NULL THEN
      PERFORM auth._raise(404, 'user_not_found', 'User not found');
    END IF;
  ELSE
    IF auth._cfg_bool('disable_signup') THEN
      PERFORM auth._raise(422, 'signup_disabled', 'Signups not allowed for this instance');
    END IF;
    u := auth._create_user(CASE WHEN v_email IS NOT NULL AND NOT EXISTS
                                  (SELECT 1 FROM auth.users WHERE email = v_email AND deleted_at IS NULL)
                                THEN v_email END,
                           NULL, NULL, prof, '{}', v_provider, true, false);
    UPDATE auth.users SET is_sso_user = true WHERE id = u.id RETURNING * INTO u;
    PERFORM auth._audit('user_signedup', u, req, pg_catalog.jsonb_build_object('provider', v_provider));
  END IF;
  INSERT INTO auth.identities (provider_id, user_id, identity_data, provider, last_sign_in_at)
  VALUES (name_id, u.id, prof, v_provider, pg_catalog.now())
  ON CONFLICT (provider_id, provider) DO UPDATE
    SET identity_data = EXCLUDED.identity_data, last_sign_in_at = pg_catalog.now(), updated_at = pg_catalog.now();
  UPDATE auth.users
     SET raw_app_meta_data = auth._add_provider(raw_app_meta_data, v_provider),
         raw_user_meta_data = raw_user_meta_data || prof,
         email = CASE WHEN v_email IS NOT NULL AND email IS DISTINCT FROM v_email
                       AND NOT EXISTS (SELECT 1 FROM auth.users o WHERE o.email = v_email AND o.deleted_at IS NULL)
                      THEN v_email ELSE email END,
         email_confirmed_at = CASE WHEN v_email IS NOT NULL AND email_confirmed_at IS NULL THEN pg_catalog.now()
                                   ELSE email_confirmed_at END,
         updated_at = pg_catalog.now()
   WHERE id = u.id RETURNING * INTO u;
  RETURN u;
END $$;

-- A failed sign-in: back to the application when we know where, else an error.
CREATE FUNCTION auth._saml_fail(p_redirect text, p_pkce boolean, p_code text, p_msg text) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  r auth.http_response;
BEGIN
  RAISE LOG 'pg_auth: SAML sign-in rejected: %', p_msg;
  IF p_redirect IS NULL THEN
    RETURN auth._err(400, p_code, p_msg);
  END IF;
  r := auth._oauth_error(p_redirect, p_pkce, p_code, p_msg);
  r.status := 303;               -- answering a POST
  RETURN r;
END $$;

-- POST /sso/saml/acs
CREATE FUNCTION auth._h_saml_acs(req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  b jsonb := req -> 'body';
  resp text := b ->> 'SAMLResponse';
  relay text := b ->> 'RelayState';
  max_size int := auth._cfg_int('saml_max_response_size');
  peek jsonb;
  r jsonb;
  a jsonb;
  rs auth.saml_relay_states;
  s auth.saml_providers;
  sp auth.sso_providers;
  redirect text;
  pkce boolean := false;
  chk record;
  exp_at timestamptz;
  u auth.users;
  code text;
  sess jsonb;
  msg text;
BEGIN
  PERFORM auth._saml_check();
  IF COALESCE(resp, '') = '' THEN
    RETURN auth._err(400, 'validation_failed', 'SAMLResponse is missing');
  END IF;
  IF pg_catalog.octet_length(resp) > max_size THEN
    RETURN auth._err(400, 'validation_failed', 'SAMLResponse is larger than saml_max_response_size');
  END IF;
  IF pg_catalog.length(COALESCE(relay, '')) > 2048 THEN
    RETURN auth._err(400, 'validation_failed', 'RelayState is too long');
  END IF;

  -- the request this answers (consumed whatever the outcome)
  IF relay ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' THEN
    DELETE FROM auth.saml_relay_states WHERE id = relay::uuid RETURNING * INTO rs;
  END IF;
  BEGIN
    peek := auth._saml_verify_response(resp, NULL, false, max_size);
  EXCEPTION WHEN SQLSTATE 'SAML0' OR character_not_in_repertoire OR untranslatable_character THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RETURN auth._saml_fail(rs.redirect_to, rs.flow_state_id IS NOT NULL, 'saml_response_invalid', msg);
  END;
  IF rs.id IS NULL AND peek ->> 'in_response_to' IS NOT NULL THEN
    DELETE FROM auth.saml_relay_states WHERE request_id = peek ->> 'in_response_to' RETURNING * INTO rs;
    IF rs.id IS NULL THEN
      RETURN auth._saml_fail(NULL, false, 'saml_relay_state_not_found',
                             'SAML response to an unknown, expired or already used request');
    END IF;
  END IF;

  IF rs.id IS NOT NULL THEN
    redirect := rs.redirect_to;
    pkce := rs.flow_state_id IS NOT NULL;
    IF rs.created_at < pg_catalog.now() - pg_catalog.make_interval(secs => auth._cfg_int('saml_relay_state_validity')) THEN
      RETURN auth._saml_fail(redirect, pkce, 'saml_relay_state_expired', 'SAML relay state has expired');
    END IF;
    SELECT * INTO s FROM auth.saml_providers WHERE sso_provider_id = rs.sso_provider_id;
  ELSE
    -- unsolicited (IdP-initiated): RelayState, if any, is where to go
    IF NOT auth._cfg_bool('saml_allow_idp_initiated') THEN
      RETURN auth._saml_fail(NULL, false, 'saml_relay_state_not_found',
                             'Unsolicited (IdP-initiated) SAML responses are not accepted (saml_allow_idp_initiated)');
    END IF;
    redirect := auth._redirect_target(relay);
    SELECT * INTO s FROM auth.saml_providers WHERE entity_id = COALESCE(peek ->> 'issuer', peek ->> 'assertion_issuer');
  END IF;
  SELECT * INTO sp FROM auth.sso_providers WHERE id = s.sso_provider_id;
  IF s.id IS NULL OR sp.disabled THEN
    RETURN auth._saml_fail(redirect, pkce, 'saml_idp_not_found', 'Unknown or disabled SAML identity provider');
  END IF;

  BEGIN
    r := auth._saml_verify_response(resp, s.certificates, auth._cfg_bool('saml_allow_sha1'), max_size);
  EXCEPTION WHEN SQLSTATE 'SAML0' OR character_not_in_repertoire OR untranslatable_character THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RETURN auth._saml_fail(redirect, pkce, 'saml_response_invalid', msg);
  END;
  SELECT * INTO chk FROM auth._saml_check_response(r, s, rs.request_id);
  IF chk.code IS NOT NULL THEN
    RETURN auth._saml_fail(redirect, pkce, chk.code, chk.msg);
  END IF;
  a := r -> 'assertion';

  -- replay cache: an assertion is accepted once
  DELETE FROM auth.saml_assertions WHERE expires_at < pg_catalog.now();
  exp_at := GREATEST(auth._saml_time(a -> 'conditions' ->> 'not_on_or_after'),
                     (SELECT max(auth._saml_time(x ->> 'not_on_or_after'))
                        FROM pg_catalog.jsonb_array_elements(a -> 'subject_confirmations') x),
                     pg_catalog.now())
            + pg_catalog.make_interval(secs => auth._cfg_int('saml_clock_skew')) + interval '1 minute';
  INSERT INTO auth.saml_assertions (sso_provider_id, assertion_id, expires_at)
  VALUES (s.sso_provider_id, a ->> 'id', exp_at)
  ON CONFLICT DO NOTHING;
  IF NOT FOUND THEN
    RETURN auth._saml_fail(redirect, pkce, 'saml_assertion_replayed', 'SAML Assertion has already been used');
  END IF;

  BEGIN
    u := auth._saml_user(s, a, req);
    IF pkce THEN
      code := auth._pkce_code(rs.flow_state_id, u.id, 'sso/saml');
      IF code IS NULL THEN
        PERFORM auth._raise(400, 'flow_state_not_found', 'PKCE flow state not found');
      END IF;
    ELSE
      sess := auth._issue_session(u, 'sso/saml', req);
    END IF;
  EXCEPTION WHEN SQLSTATE 'AUTHE' THEN
    GET STACKED DIAGNOSTICS msg = MESSAGE_TEXT;
    RETURN auth._saml_fail(redirect, pkce, 'access_denied', msg);
  END;
  IF pkce THEN
    RETURN auth._redirect(auth._url_with_query(redirect, pg_catalog.jsonb_build_object('code', code)), 303);
  END IF;
  RETURN auth._redirect(auth._url_with_fragment(redirect, pg_catalog.jsonb_build_object(
    'access_token', sess ->> 'access_token', 'expires_at', sess ->> 'expires_at', 'expires_in', sess ->> 'expires_in',
    'refresh_token', sess ->> 'refresh_token', 'token_type', 'bearer')), 303);
END $$;

-- /sso, /sso/saml/*, /saml/* and /admin/sso/providers
CREATE FUNCTION auth._saml_route(m text, path text, req jsonb) RETURNS auth.http_response
LANGUAGE plpgsql AS $$
DECLARE
  ids text[];
  dj jsonb;
BEGIN
  IF path LIKE '/admin/%' THEN
    PERFORM auth._require_admin(req);
    PERFORM auth._saml_check();
    IF path = '/admin/sso/providers' THEN
      IF m = 'GET' THEN
        RETURN auth._ok(pg_catalog.jsonb_build_object('items',
          (SELECT COALESCE(pg_catalog.jsonb_agg(auth._sso_provider_json(p.id) ORDER BY p.created_at, p.id), '[]')
             FROM auth.sso_providers p
            WHERE req -> 'query' ->> 'resource_id' IS NULL OR p.resource_id = req -> 'query' ->> 'resource_id')));
      END IF;
      IF m = 'POST' THEN RETURN auth._h_sso_provider_create(req); END IF;
    END IF;
    ids := pg_catalog.regexp_match(path, '^/admin/sso/providers/([0-9a-fA-F-]{36})$');
    IF ids IS NOT NULL THEN
      dj := auth._sso_provider_json(ids[1]::uuid);
      IF dj IS NULL THEN
        RETURN auth._err(404, 'sso_provider_not_found', 'SSO provider not found');
      END IF;
      IF m = 'GET' THEN RETURN auth._ok(dj); END IF;
      IF m = 'PUT' THEN RETURN auth._h_sso_provider_update(req, ids[1]::uuid); END IF;
      IF m = 'DELETE' THEN
        DELETE FROM auth.sso_providers WHERE id = ids[1]::uuid;
        RETURN auth._ok(dj);
      END IF;
    END IF;
    RETURN auth._err(404, 'not_found', 'Not found');
  END IF;
  IF m = 'POST' AND path = '/sso' THEN RETURN auth._h_sso(req); END IF;
  IF m = 'GET' AND path IN ('/sso/saml/metadata', '/saml/metadata') THEN RETURN auth._h_saml_metadata(req); END IF;
  IF m = 'POST' AND path IN ('/sso/saml/acs', '/saml/acs') THEN RETURN auth._h_saml_acs(req); END IF;
  RETURN auth._err(404, 'not_found', 'Not found');
END $$;

-- ----------------------------------------------------------------
-- Privileges
-- ----------------------------------------------------------------
REVOKE ALL ON ALL TABLES IN SCHEMA auth FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA auth FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA auth FROM PUBLIC;
GRANT EXECUTE ON FUNCTION auth.uid(), auth.role(), auth.email(), auth.jwt() TO PUBLIC;

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA auth TO auth_admin;
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA auth TO auth_admin;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA auth TO auth_admin;
-- SQL administration stays with superusers (and roles they grant it to)
REVOKE EXECUTE ON FUNCTION auth.configure(text, text), auth.set_provider(text, text, text, text, text, text, text, text, text, boolean, boolean, text),
  auth.sign_api_key(text, interval), auth.admin_create_user(jsonb) FROM auth_admin;
