-- pg_auth: SQL layer.  The HTTP API itself (auth.http_request) is called
-- directly here, as pg_restapi does, running as auth_admin.
SET client_min_messages = warning;
CREATE EXTENSION pg_auth CASCADE;
RESET client_min_messages;

-- roles
SELECT rolname, rolsuper, rolcanlogin, rolbypassrls FROM pg_roles
 WHERE rolname IN ('anon', 'authenticated', 'service_role', 'auth_admin') ORDER BY 1;

-- nobody but auth_admin (and superusers) can read the tables
SELECT has_table_privilege('authenticated', 'auth.users', 'SELECT') AS users,
       has_table_privilege('anon', 'auth.config', 'SELECT') AS config,
       has_table_privilege('service_role', 'auth.providers', 'SELECT') AS providers,
       has_table_privilege('auth_admin', 'auth.users', 'SELECT') AS admin_users,
       has_function_privilege('anon', 'auth.uid()', 'EXECUTE') AS uid,
       has_function_privilege('anon', 'auth.http_request(text,text,jsonb,jsonb,text,text)', 'EXECUTE') AS http,
       has_function_privilege('auth_admin', 'auth.configure(text,text)', 'EXECUTE') AS admin_configure;

-- ----------------------------------------------------------------
-- helpers
-- ----------------------------------------------------------------
-- HOTP test values of RFC 4226 (appendix D)
SELECT c, auth._hotp(convert_to('12345678901234567890', 'UTF8'), c) FROM generate_series(0, 4) c;
-- TOTP (RFC 6238 appendix B, SHA-1, 8 digits) at T = 59 s and 1111111109 s
SELECT auth._hotp(convert_to('12345678901234567890', 'UTF8'), 59 / 30, 8),
       auth._hotp(convert_to('12345678901234567890', 'UTF8'), 1111111109 / 30, 8);
SELECT auth._base32_encode('\x48656c6c6f21deadbeef'::bytea),
       auth._base32_decode(auth._base32_encode('\x48656c6c6f21deadbeef'::bytea)) = '\x48656c6c6f21deadbeef'::bytea;
SELECT auth._b64url('\xfbff'::bytea), auth._b64url_decode('-_8') = '\xfbff'::bytea;
SELECT auth._urlencode('a b&c=d/é~'), auth._form('{"x": "1 2", "y": null, "z": "ü"}');
SELECT auth._url_with_query('http://h/p?a=1#frag', '{"code": "x"}'),
       auth._url_with_fragment('http://h/p#old', '{"access_token": "t"}');
SELECT auth._parse_duration('24h'), auth._parse_duration('1h30m'), auth._parse_duration('90s');
SELECT auth._secure_eq('abc', 'abc'), auth._secure_eq('abc', 'abd'), auth._secure_eq(NULL, 'x');
SELECT length(auth._random_digits(6)), auth._random_digits(8) ~ '^[0-9]{8}$';
SELECT auth._html_escape('<a href="x">&''</a>');

-- redirect allow-list
SELECT auth.configure('site_url', 'https://app.example.com');
SELECT auth.configure('uri_allow_list', 'https://*.example.org/cb, myapp://login, http://localhost:3000/**');
SELECT u, auth._redirect_allowed(u)
FROM unnest(ARRAY[
  'https://app.example.com/welcome',
  'https://app.example.com.evil.net/',
  'https://evil.net/?https://app.example.com',
  'https://user@app.example.com/',
  'https://a.example.org/cb',
  'https://a.b.example.org/cb',
  'https://a.example.org/cb/../x',
  'myapp://login',
  'myapp://login?next=1',
  'myapp://loginx',
  'http://localhost:3000/a/b?c=d',
  'http://localhost:30000/',
  'javascript:alert(1)',
  '//evil.net',
  'https://app.example.com\@evil.net']) u;
SELECT auth._redirect_target('https://evil.net/'), auth._redirect_target(NULL);

-- configure() checks its input
SELECT auth.configure('no_such_setting', 'x');
SELECT auth.configure('jwt_exp', 'soon');
SELECT auth.configure('mailer_autoconfirm', 'maybe');
SELECT auth.configure('site_url', 'ftp://x');
SELECT auth.configure('smtp_tls', 'sometimes');
SELECT auth.configure('smtp_pass', 'hunter2');
SELECT key, value, is_default FROM auth.settings() WHERE key IN ('smtp_pass', 'jwt_exp', 'site_url');

-- RLS helpers read the request's JWT claims (set by pg_restapi)
SELECT auth.uid(), auth.role(), auth.email(), auth.jwt();
BEGIN;
SELECT set_config('request.jwt.claims', '{"sub": "8d3c6f0e-1a52-4c49-a8c6-6b7c2b0d2f11", "role": "authenticated", "email": "x@example.com", "aal": "aal2"}', true);
SELECT auth.uid(), auth.role(), auth.email(), auth.jwt() ->> 'aal';
ROLLBACK;

-- ----------------------------------------------------------------
-- the HTTP API
-- ----------------------------------------------------------------
SET pg_restapi.jwt_secret = 'regression-secret-0123456789abcdefghijklmnop';
SELECT auth.configure('api_external_url', 'https://db.example.com');
SELECT auth.configure('uri_allow_list', 'https://app.example.com/**');
SELECT set_config('test.anon', auth.sign_api_key('anon'), false) IS NOT NULL AS anon_key,
       set_config('test.service', auth.sign_api_key('service_role'), false) IS NOT NULL AS service_key;
SELECT auth.sign_api_key('authenticated');

-- call(method, path, query, body[, bearer]): as pg_restapi would
CREATE SCHEMA authtest;
CREATE FUNCTION authtest.call(m text, p text, q jsonb, b jsonb, bearer text DEFAULT NULL)
RETURNS auth.http_response LANGUAGE sql AS $$
  SELECT * FROM auth.http_request(m, p, q,
    jsonb_build_object('apikey', current_setting('test.anon'), 'user-agent', 'regress',
                       'authorization', 'Bearer ' || COALESCE(bearer, current_setting('test.anon'))),
    b::text, '192.0.2.10')
$$;
-- the latest mail to an address: its code and link token
CREATE FUNCTION authtest.mail(addr text, OUT code text, OUT link text, OUT subject text)
LANGUAGE sql AS $$
  SELECT substring(body_text FROM 'code: ([0-9]+)'), substring(body_text FROM 'token=(?:pkce_)?([0-9a-f]+)'), subject
  FROM auth.email_outbox WHERE to_email = addr ORDER BY id DESC LIMIT 1
$$;
GRANT USAGE ON SCHEMA authtest TO auth_admin;
SET ROLE auth_admin;

SELECT status, body ->> 'name' FROM authtest.call('GET', '/health', '{}', NULL);
-- API key required (except for browser redirects and health)
SELECT status, body ->> 'error_code' FROM auth.http_request('GET', '/settings', '{}', '{}', NULL, NULL);
SELECT status, body ->> 'error_code' FROM auth.http_request('GET', '/settings', '{}', '{"apikey": "x.y.z"}', NULL, NULL);
SELECT status, body -> 'external' ->> 'email', body ->> 'mailer_autoconfirm' FROM authtest.call('GET', '/settings', '{}', NULL);
SELECT status, body ->> 'error_code' FROM authtest.call('GET', '/nope', '{}', NULL);
SELECT status, body ->> 'error_code' FROM auth.http_request('POST', '/signup', '{}',
  jsonb_build_object('apikey', current_setting('test.anon')), '{not json', NULL);

-- sign-up with e-mail confirmation
SELECT status, body ->> 'error_code', body -> 'weak_password' FROM authtest.call('POST', '/signup', '{}', '{"email": "Ann@Example.com", "password": "123"}');
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/signup', '{}', '{"email": "not-an-email", "password": "secret-1"}');
SELECT status, body ->> 'email', body ->> 'email_confirmed_at' IS NULL AS unconfirmed, body -> 'user_metadata',
       body -> 'app_metadata', jsonb_array_length(body -> 'identities') AS identities, body ? 'access_token' AS session
  FROM authtest.call('POST', '/signup', '{"redirect_to": "https://app.example.com/hi"}',
                    '{"email": "Ann@Example.com", "password": "secret-1", "data": {"name": "Ann"}}');
SELECT to_email, subject, status, body_text ~ 'code: [0-9]{6}' AS has_code,
       body_text ~ 'https://db\.example\.com/auth/v1/verify\?' AS has_link,
       body_text ~ 'redirect_to=https%3A%2F%2Fapp\.example\.com%2Fhi' AS has_redirect
  FROM auth.email_outbox;
-- only hashes are stored
SELECT token_type, length(token_hash), length(otp_hash), relates_to,
       token_hash <> (SELECT link FROM authtest.mail('ann@example.com')) AS hashed
  FROM auth.one_time_tokens;
SELECT status, body ->> 'error_code', body ->> 'msg' FROM authtest.call('POST', '/token', '{"grant_type": "password"}',
  '{"email": "ann@example.com", "password": "secret-1"}');
-- wrong code, then the right one
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/verify', '{}', '{"type": "signup", "email": "ann@example.com", "token": "000000"}');
SELECT status, body ->> 'token_type', body ->> 'expires_in', body ? 'refresh_token' AS refresh,
       body -> 'user' ->> 'email_confirmed_at' IS NOT NULL AS confirmed
  FROM authtest.call('POST', '/verify', '{}',
       jsonb_build_object('type', 'signup', 'email', 'ann@example.com', 'token', (SELECT code FROM authtest.mail('ann@example.com'))));
SELECT count(*) AS tokens_left FROM auth.one_time_tokens;

-- an existing confirmed address: same answer as a new sign-up, no session
SELECT status, body ->> 'email', body -> 'identities', body ? 'access_token' FROM authtest.call('POST', '/signup', '{}',
  '{"email": "ann@example.com", "password": "other-pass"}');

-- password sign-in and the access token's claims
SELECT status, body ->> 'error_code', body ->> 'msg' FROM authtest.call('POST', '/token', '{"grant_type": "password"}',
  '{"email": "ann@example.com", "password": "wrong"}');
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "password"}',
  '{"email": "nobody@example.com", "password": "wrong"}');
SELECT set_config('test.s1', body::text, false) IS NOT NULL AS signed_in
  FROM authtest.call('POST', '/token', '{"grant_type": "password"}', '{"email": "ann@example.com", "password": "secret-1"}');
SELECT c ->> 'role', c ->> 'aud', c ->> 'aal', c -> 'amr' -> 0 ->> 'method', c ->> 'email', c ->> 'iss',
       c ->> 'sub' = (current_setting('test.s1')::jsonb -> 'user' ->> 'id') AS sub, c ? 'session_id',
       (c ->> 'exp')::bigint - (c ->> 'iat')::bigint AS lifetime, c -> 'user_metadata', c ->> 'is_anonymous'
  FROM (SELECT public.pg_restapi_jwt_verify(current_setting('test.s1')::jsonb ->> 'access_token') c) x;
SELECT status, body ->> 'email', body -> 'user_metadata'
  FROM authtest.call('GET', '/user', '{}', NULL, current_setting('test.s1')::jsonb ->> 'access_token');
SELECT status, body ->> 'error_code' FROM authtest.call('GET', '/user', '{}', NULL);   -- the anon key is no session
SELECT status, body -> 'user_metadata' FROM authtest.call('PUT', '/user', '{}', '{"data": {"name": null, "plan": "free"}}',
  current_setting('test.s1')::jsonb ->> 'access_token');
SELECT status, body ->> 'error_code' FROM authtest.call('PUT', '/user', '{}', '{"password": "secret-1"}',
  current_setting('test.s1')::jsonb ->> 'access_token');

-- refresh token rotation and reuse detection
SELECT set_config('test.s2', body::text, false) IS NOT NULL AS refreshed, status
  FROM authtest.call('POST', '/token', '{"grant_type": "refresh_token"}',
       jsonb_build_object('refresh_token', current_setting('test.s1')::jsonb ->> 'refresh_token'));
SELECT (current_setting('test.s2')::jsonb ->> 'refresh_token') <> (current_setting('test.s1')::jsonb ->> 'refresh_token') AS rotated;
SELECT revoked, parent IS NULL AS root FROM auth.refresh_tokens ORDER BY id;
-- within refresh_token_reuse_interval a revoked token still works (concurrent tabs)
SELECT status FROM authtest.call('POST', '/token', '{"grant_type": "refresh_token"}',
       jsonb_build_object('refresh_token', current_setting('test.s1')::jsonb ->> 'refresh_token'));
RESET ROLE;
SELECT auth.configure('refresh_token_reuse_interval', '0');
SET ROLE auth_admin;
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "refresh_token"}',
       jsonb_build_object('refresh_token', current_setting('test.s1')::jsonb ->> 'refresh_token'));
-- ... which revoked the whole session
SELECT count(*) AS sessions FROM auth.sessions;
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "refresh_token"}',
       jsonb_build_object('refresh_token', current_setting('test.s2')::jsonb ->> 'refresh_token'));
SELECT status, body ->> 'error_code' FROM authtest.call('GET', '/user', '{}', NULL, current_setting('test.s2')::jsonb ->> 'access_token');
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "refresh_token"}', '{"refresh_token": "made-up"}');
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "id_token"}', '{}');

-- logout
SELECT set_config('test.s3', body::text, false) IS NOT NULL
  FROM authtest.call('POST', '/token', '{"grant_type": "password"}', '{"email": "ann@example.com", "password": "secret-1"}');
SELECT status, body FROM authtest.call('POST', '/logout', '{"scope": "local"}', NULL, current_setting('test.s3')::jsonb ->> 'access_token');
SELECT count(*) AS sessions FROM auth.sessions;

-- recovery: same answer for unknown addresses; PKCE code exchange
SELECT status, body FROM authtest.call('POST', '/recover', '{}', '{"email": "ghost@example.com"}');
SELECT status, body FROM authtest.call('POST', '/recover', '{"redirect_to": "https://app.example.com/reset"}',
  '{"email": "ann@example.com", "code_challenge": "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM", "code_challenge_method": "s256"}');
SELECT (SELECT subject FROM authtest.mail('ann@example.com')), (SELECT link FROM authtest.mail('ann@example.com')) IS NOT NULL;
-- the e-mailed link (GET /verify) redirects with an authorization code
SELECT status, split_part(headers ->> 'Location', '?', 1) AS location,
       set_config('test.code', substring(headers ->> 'Location' FROM '[?&]code=([^&#]+)'), false) IS NOT NULL AS has_code
  FROM auth.http_request('GET', '/verify', jsonb_build_object('type', 'recovery',
         'token', 'pkce_' || (SELECT link FROM authtest.mail('ann@example.com'))), '{}', NULL, '192.0.2.10');
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "pkce"}',
  jsonb_build_object('auth_code', current_setting('test.code'), 'code_verifier', 'wrong-verifier-wrong-verifier-wrong-verifier'));
-- a failed exchange uses the code up
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "pkce"}',
  jsonb_build_object('auth_code', current_setting('test.code'), 'code_verifier', 'dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk'));
-- the RFC 7636 example verifier/challenge pair, through a fresh link
RESET ROLE;
SELECT auth.configure('smtp_max_frequency', '0');
SET ROLE auth_admin;
SELECT status FROM authtest.call('POST', '/recover', '{}',
  '{"email": "ann@example.com", "code_challenge": "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM", "code_challenge_method": "s256"}');
SELECT set_config('test.code', substring(headers ->> 'Location' FROM '[?&]code=([^&#]+)'), false) IS NOT NULL AS has_code
  FROM auth.http_request('GET', '/verify', jsonb_build_object('type', 'recovery',
         'token', 'pkce_' || (SELECT link FROM authtest.mail('ann@example.com'))), '{}', NULL, '192.0.2.10');
SELECT status, body -> 'user' ->> 'email', body ? 'access_token'
  FROM authtest.call('POST', '/token', '{"grant_type": "pkce"}',
  jsonb_build_object('auth_code', current_setting('test.code'), 'code_verifier', 'dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk'));
-- an expired or used link redirects with an error, to the site URL
SELECT status, headers ->> 'Location' FROM auth.http_request('GET', '/verify',
  '{"type": "recovery", "token": "deadbeef", "redirect_to": "https://evil.net/"}', '{}', NULL, NULL);

-- e-mail OTP sign-in; signups through /otp can be refused
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/otp', '{}', '{"email": "new@example.com", "create_user": false}');
SELECT status FROM authtest.call('POST', '/otp', '{}', '{"email": "ann@example.com"}');
SELECT status, body -> 'user' ->> 'email', public.pg_restapi_jwt_verify(body ->> 'access_token') -> 'amr' -> 0 ->> 'method'
  FROM authtest.call('POST', '/verify', '{}',
       jsonb_build_object('type', 'email', 'email', 'ann@example.com', 'token', (SELECT code FROM authtest.mail('ann@example.com'))));
-- account pre-hijacking: a password set before the address was proven
-- does not survive the owner's first magic-link sign-in
SELECT status FROM authtest.call('POST', '/signup', '{}', '{"email": "dave@example.com", "password": "attacker-pw"}');
SELECT status FROM authtest.call('POST', '/otp', '{}', '{"email": "dave@example.com"}');
SELECT status, body -> 'user' ->> 'email_confirmed_at' IS NOT NULL AS confirmed FROM authtest.call('POST', '/verify', '{}',
       jsonb_build_object('type', 'email', 'email', 'dave@example.com', 'token', (SELECT code FROM authtest.mail('dave@example.com'))));
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "password"}',
  '{"email": "dave@example.com", "password": "attacker-pw"}');

-- phone OTP needs an SMS hook
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/otp', '{}', '{"phone": "+15555550100"}');

-- anonymous sign-in is off by default
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/signup', '{}', '{}');

-- MFA (TOTP)
SELECT set_config('test.s4', body::text, false) IS NOT NULL
  FROM authtest.call('POST', '/token', '{"grant_type": "password"}', '{"email": "ann@example.com", "password": "secret-1"}');
SELECT status, body ->> 'type', body -> 'totp' ->> 'uri' ~ '^otpauth://totp/app\.example\.com:ann%40example\.com\?secret=[A-Z2-7]{32}&issuer=app\.example\.com$' AS uri,
       set_config('test.factor', body ->> 'id', false) IS NOT NULL
  FROM authtest.call('POST', '/factors', '{}', '{"factor_type": "totp", "friendly_name": "app"}',
                    current_setting('test.s4')::jsonb ->> 'access_token');
SELECT status, set_config('test.challenge', body ->> 'id', false) IS NOT NULL
  FROM authtest.call('POST', '/factors/' || current_setting('test.factor') || '/challenge', '{}', '{}',
                    current_setting('test.s4')::jsonb ->> 'access_token');
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/factors/' || current_setting('test.factor') || '/verify', '{}',
  jsonb_build_object('challenge_id', current_setting('test.challenge'), 'code', 'abcdef'),
  current_setting('test.s4')::jsonb ->> 'access_token');
SELECT status, public.pg_restapi_jwt_verify(body ->> 'access_token') ->> 'aal' AS aal,
       (SELECT array_agg(m ->> 'method' ORDER BY m ->> 'method')
          FROM jsonb_array_elements(public.pg_restapi_jwt_verify(body ->> 'access_token') -> 'amr') m) AS amr
  FROM authtest.call('POST', '/factors/' || current_setting('test.factor') || '/verify', '{}',
       jsonb_build_object('challenge_id', current_setting('test.challenge'),
                          'code', (SELECT auth._hotp(auth._base32_decode(secret),
                                                     floor(extract(epoch FROM clock_timestamp()) / 30)::bigint)
                                     FROM auth.mfa_factors)),
       current_setting('test.s4')::jsonb ->> 'access_token');
SELECT factor_type, status, last_used_step IS NOT NULL AS replay_guard FROM auth.mfa_factors;
SELECT status, body -> 'factors' -> 0 ->> 'status' FROM authtest.call('GET', '/user', '{}', NULL, current_setting('test.s4')::jsonb ->> 'access_token');

-- admin API: service_role only
SELECT status, body ->> 'error_code' FROM authtest.call('GET', '/admin/users', '{}', NULL);
SELECT status, body ->> 'email', body -> 'app_metadata' ->> 'plan', body ->> 'email_confirmed_at' IS NOT NULL
  FROM authtest.call('POST', '/admin/users', '{}',
       '{"email": "bob@example.com", "password": "bob-pass-1", "email_confirm": true, "app_metadata": {"plan": "pro"}}',
       current_setting('test.service'));
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/admin/users', '{}',
       '{"email": "bob@example.com", "password": "bob-pass-1"}', current_setting('test.service'));
SELECT status, jsonb_array_length(body -> 'users'), headers ->> 'X-Total-Count', headers ->> 'Link'
  FROM authtest.call('GET', '/admin/users', '{"page": "1", "per_page": "1"}', NULL, current_setting('test.service'));
SELECT status, body ->> 'error_code' FROM authtest.call('PUT', '/admin/users/' || (SELECT id FROM auth.users WHERE email = 'bob@example.com'),
       '{}', '{"role": "auth_admin"}', current_setting('test.service'));
SELECT status, body ->> 'banned_until' IS NOT NULL FROM authtest.call('PUT', '/admin/users/' || (SELECT id FROM auth.users WHERE email = 'bob@example.com'),
       '{}', '{"ban_duration": "1h"}', current_setting('test.service'));
SELECT status, body ->> 'error_code' FROM authtest.call('POST', '/token', '{"grant_type": "password"}', '{"email": "bob@example.com", "password": "bob-pass-1"}');
SELECT status, body ->> 'verification_type', body ->> 'email', body ->> 'action_link' ~ '^https://db\.example\.com/auth/v1/verify\?'
  FROM authtest.call('POST', '/admin/generate_link', '{}', '{"type": "recovery", "email": "bob@example.com"}', current_setting('test.service'));
SELECT status, body ->> 'email' FROM authtest.call('DELETE', '/admin/users/' || (SELECT id FROM auth.users WHERE email = 'bob@example.com'),
       '{}', '{}', current_setting('test.service'));
SELECT count(*) FROM auth.users WHERE email = 'bob@example.com';

-- per-address rate limit
RESET ROLE;
SELECT auth.configure('rate_limit_verify', '2');
SET ROLE auth_admin;
SELECT i, status, body ->> 'error_code' FROM generate_series(1, 3) i,
  LATERAL auth.http_request('POST', '/verify', '{}', jsonb_build_object('apikey', current_setting('test.anon')),
                            '{"type": "signup", "email": "zed@example.com", "token": "12345' || i || '"}', '198.51.100.7');
RESET ROLE;

-- audit log
SELECT payload ->> 'action' AS action, count(*) > 0 AS logged FROM auth.audit_log_entries GROUP BY 1 ORDER BY 1;

-- SQL administration
SELECT auth.admin_create_user('{"email": "carol@example.com", "password": "carol-pass-1", "email_confirm": true}') ->> 'email';
SELECT auth.admin_create_user('{"email": "carol@example.com"}');
SELECT auth.set_provider('github', 'gh-client', 'gh-secret');
SELECT name, kind, authorize_url, token_url, userinfo_url, scopes FROM auth.providers;
SELECT auth.set_provider('corp', 'c', 's', authorize_url => 'file:///etc/passwd', token_url => 'https://x/token');
SET ROLE auth_admin;
SELECT status, split_part(headers ->> 'Location', '?', 1),
       headers ->> 'Location' ~ 'code_challenge_method=S256' AS pkce, headers ->> 'Location' ~ 'state=[A-Za-z0-9_-]{43}' AS state
  FROM authtest.call('GET', '/authorize', '{"provider": "github", "redirect_to": "https://app.example.com/cb"}', NULL);
SELECT kind, provider_type, redirect_to, length(state_hash) FROM auth.flow_state WHERE kind = 'oauth';
SELECT status, headers ->> 'Location' FROM authtest.call('GET', '/callback', '{"code": "x", "state": "forged"}', NULL);
RESET ROLE;

DROP SCHEMA authtest CASCADE;
DROP EXTENSION pg_auth;
