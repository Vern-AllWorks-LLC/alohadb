/* contrib/pg_auth/pg_auth--1.1--1.2.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_auth UPDATE TO '1.2'" to load this file. \quit

-- ================================================================
-- 1.2: security fixes from the 2026-12 security review.
--   * Phone sign-up: signing up again with an unconfirmed number replaces
--     the earlier password (as for e-mail), and the first proof of a
--     number through an OTP sign-in drops a password set by whoever
--     pre-registered it.
--   * TOTP: at most 10 wrong codes per factor in 15 minutes, over all of
--     its challenges.
--   * trust_forwarded_for: the client address is the rightmost
--     X-Forwarded-For entry (added by the trusted proxy), not the leftmost
--     (chosen by the client).
--   * uri_allow_list globs: "**" no longer matches across the host part.
-- ================================================================

CREATE OR REPLACE FUNCTION auth._h_signup(req jsonb) RETURNS auth.http_response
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
      -- not confirmed yet: as for e-mail, the latest sign-up's credentials
      -- replace the earlier ones (a password chosen by whoever registered
      -- the number first must not survive the owner's confirmation)
      PERFORM auth._check_frequency(u.id, 'sms');
      UPDATE auth.users SET encrypted_password = auth._hash_password(pw),
                            raw_user_meta_data = data, updated_at = pg_catalog.now()
       WHERE id = u.id RETURNING * INTO u;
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

CREATE OR REPLACE FUNCTION auth._apply_ott(t auth.one_time_tokens, req jsonb) RETURNS boolean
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
    IF u.phone_confirmed_at IS NULL AND u.encrypted_password IS NOT NULL
       AND u.confirmation_sent_at IS DISTINCT FROM t.created_at THEN
      -- first proof of the number through a code the account holder did
      -- not set a password with (an OTP sign-in, not the sign-up's own
      -- confirmation): drop a password someone else may have chosen when
      -- pre-registering the number, as for e-mail links
      UPDATE auth.users SET encrypted_password = NULL WHERE id = u.id;
      DELETE FROM auth.sessions WHERE user_id = u.id;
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

CREATE OR REPLACE FUNCTION auth._h_resend(req jsonb) RETURNS auth.http_response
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
      -- marks the code as the sign-up confirmation (see auth._apply_ott)
      UPDATE auth.users SET confirmation_sent_at = pg_catalog.now() WHERE id = u.id;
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

CREATE OR REPLACE FUNCTION auth._h_factor_verify(req jsonb, p_factor uuid) RETURNS auth.http_response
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
  -- wrong codes per factor, over all its challenges: a new challenge every
  -- otp_max_attempts tries must not give unlimited guesses
  IF NOT auth._rate_peek('mfa_totp_failures', f.id::text, 10, 900) THEN
    RETURN auth._err(429, 'over_request_rate_limit', 'Too many failed verification attempts; try again later');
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
    PERFORM auth._rate_hit('mfa_totp_failures', f.id::text, 10, 900);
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

CREATE OR REPLACE FUNCTION auth.http_request(p_method text, p_path text, p_query jsonb, p_headers jsonb,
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
    -- the rightmost entry is the one the trusted proxy added; entries to
    -- its left come from the client and can be anything
    ip := COALESCE(pg_catalog.host(auth._inet(pg_catalog.btrim(pg_catalog.split_part(h ->> 'x-forwarded-for', ',', -1)))), ip);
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

-- A "**" in the scheme/host part of a uri_allow_list glob no longer matches
-- across "/" (https://**.example.com/** matched https://evil.net/x.example.com/):
-- the URL's origin must match the pattern's origin on its own, with * and
-- ** confined to the host.
CREATE OR REPLACE FUNCTION auth._redirect_allowed(p_url text) RETURNS boolean
LANGUAGE plpgsql STABLE AS $$
DECLARE
  origin text := auth._url_origin(p_url);
  pat text;
  re text;
  pat_origin text;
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
      -- the origin part of the pattern (scheme://host[:port]) against the URL's origin
      pat_origin := pg_catalog.lower(pg_catalog.substring(pat, '^[a-zA-Z][a-zA-Z0-9+.*-]*://[^/?#]*'));
      CONTINUE WHEN pat_origin IS NULL;
      re := pg_catalog.regexp_replace(pat_origin, '([.+?^${}()|\[\]\\])', '\\\1', 'g');
      re := pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(re, '**', E'\x01'), '*', '[^/.?#@:]*'),
                               E'\x01', '[^/?#@:]*');
      CONTINUE WHEN origin !~ ('^' || re || '$');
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
