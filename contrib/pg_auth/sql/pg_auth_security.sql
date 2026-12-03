-- pg_auth 1.2 and 1.3: regression tests for the fixes of the 2026-12 security
-- review: phone pre-registration, TOTP guess
-- limit, X-Forwarded-For and redirect allow-list globs.
SET client_min_messages = warning;
CREATE EXTENSION pg_auth CASCADE;
RESET client_min_messages;
SELECT extversion FROM pg_extension WHERE extname = 'pg_auth';

SET pg_restapi.jwt_secret = 'regression-secret-0123456789abcdefghijklmnop';
SELECT auth.configure('site_url', 'https://app.example.com');
SELECT auth.configure('external_phone_enabled', 'true');
SELECT auth.configure('smtp_max_frequency', '0');
SELECT set_config('test.anon', auth.sign_api_key('anon'), false) IS NOT NULL AS anon_key;

CREATE SCHEMA sectest;
CREATE TABLE sectest.sms (id serial, phone text, message text, kind text);
CREATE FUNCTION sectest.hook(phone text, message text, kind text) RETURNS void
LANGUAGE sql AS $$ INSERT INTO sectest.sms (phone, message, kind) VALUES (phone, message, kind) $$;
SELECT auth.configure('sms_hook', 'sectest.hook');
CREATE FUNCTION sectest.call(m text, p text, q jsonb, b jsonb, bearer text DEFAULT NULL, ip text DEFAULT '192.0.2.10',
                             xff text DEFAULT NULL)
RETURNS auth.http_response LANGUAGE sql AS $$
  SELECT * FROM auth.http_request(m, p, q,
    jsonb_build_object('apikey', current_setting('test.anon'),
                       'authorization', 'Bearer ' || COALESCE(bearer, current_setting('test.anon')))
      || CASE WHEN xff IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('x-forwarded-for', xff) END,
    b::text, ip)
$$;
-- the code of the latest SMS to a number
CREATE FUNCTION sectest.otp(p text) RETURNS text
LANGUAGE sql AS $$ SELECT substring(message FROM '[0-9]{6,}') FROM sectest.sms WHERE phone = p ORDER BY id DESC LIMIT 1 $$;
CREATE FUNCTION sectest.totp_guesses(n int) RETURNS TABLE (i int, status int, code text)
LANGUAGE plpgsql AS $$
DECLARE
  tok text := current_setting('test.s')::jsonb ->> 'access_token';
  fac text := current_setting('test.factor');
  ch text;
  r auth.http_response;
BEGIN
  FOR k IN 1 .. n LOOP
    IF k % 4 = 1 THEN
      r := sectest.call('POST', '/factors/' || fac || '/challenge', '{}', '{}', tok);
      ch := r.body ->> 'id';
    END IF;
    r := sectest.call('POST', '/factors/' || fac || '/verify', '{}',
                      jsonb_build_object('challenge_id', ch, 'code', '000000'), tok, '192.0.2.' || k);
    i := k; status := r.status; code := r.body ->> 'error_code';
    RETURN NEXT;
  END LOOP;
END $$;
GRANT USAGE ON SCHEMA sectest TO auth_admin;
GRANT ALL ON ALL TABLES IN SCHEMA sectest TO auth_admin;
GRANT ALL ON ALL SEQUENCES IN SCHEMA sectest TO auth_admin;
SET ROLE auth_admin;

-- ----------------------------------------------------------------
-- phone pre-registration: an attacker's password must not survive the
-- owner's confirmation of the number
-- ----------------------------------------------------------------
-- 1. the attacker signs up first, then the owner signs up and confirms
SELECT status FROM sectest.call('POST', '/signup', '{}', '{"phone": "+15555550101", "password": "attacker-pw-1"}');
SELECT status FROM sectest.call('POST', '/signup', '{}', '{"phone": "+15555550101", "password": "owner-pw-1"}');
SELECT status, body -> 'user' ->> 'phone_confirmed_at' IS NOT NULL AS confirmed
  FROM sectest.call('POST', '/verify', '{}',
       jsonb_build_object('type', 'sms', 'phone', '+15555550101', 'token', sectest.otp('+15555550101')));
SELECT status, body ->> 'error_code' FROM sectest.call('POST', '/token', '{"grant_type": "password"}',
  '{"phone": "+15555550101", "password": "attacker-pw-1"}');
SELECT status FROM sectest.call('POST', '/token', '{"grant_type": "password"}',
  '{"phone": "+15555550101", "password": "owner-pw-1"}');

-- 2. the attacker signs up, the owner signs in with an SMS code (/otp)
SELECT status FROM sectest.call('POST', '/signup', '{}', '{"phone": "+15555550102", "password": "attacker-pw-2"}');
SELECT status FROM sectest.call('POST', '/otp', '{}', '{"phone": "+15555550102"}');
SELECT status, body -> 'user' ->> 'phone_confirmed_at' IS NOT NULL AS confirmed
  FROM sectest.call('POST', '/verify', '{}',
       jsonb_build_object('type', 'sms', 'phone', '+15555550102', 'token', sectest.otp('+15555550102')));
SELECT status, body ->> 'error_code' FROM sectest.call('POST', '/token', '{"grant_type": "password"}',
  '{"phone": "+15555550102", "password": "attacker-pw-2"}');

-- 3. a normal sign-up, confirmed with a resent code, keeps its password
SELECT status FROM sectest.call('POST', '/signup', '{}', '{"phone": "+15555550103", "password": "owner-pw-3"}');
SELECT status FROM sectest.call('POST', '/resend', '{}', '{"type": "sms", "phone": "+15555550103"}');
SELECT status FROM sectest.call('POST', '/verify', '{}',
       jsonb_build_object('type', 'sms', 'phone', '+15555550103', 'token', sectest.otp('+15555550103')));
SELECT status FROM sectest.call('POST', '/token', '{"grant_type": "password"}',
  '{"phone": "+15555550103", "password": "owner-pw-3"}');

-- ----------------------------------------------------------------
-- TOTP: wrong codes are limited per factor, across challenges
-- ----------------------------------------------------------------
SELECT set_config('test.s', body::text, false) IS NOT NULL
  FROM sectest.call('POST', '/token', '{"grant_type": "password"}', '{"phone": "+15555550103", "password": "owner-pw-3"}');
SELECT status, set_config('test.factor', body ->> 'id', false) IS NOT NULL
  FROM sectest.call('POST', '/factors', '{}', '{"factor_type": "totp"}', current_setting('test.s')::jsonb ->> 'access_token');
-- 12 wrong codes, a new challenge for every 4 (each challenge allows otp_max_attempts)
SELECT * FROM sectest.totp_guesses(12);

-- ----------------------------------------------------------------
-- trust_forwarded_for uses the entry the proxy added (rightmost)
-- ----------------------------------------------------------------
RESET ROLE;
SELECT auth.configure('trust_forwarded_for', 'true');
SELECT auth.configure('rate_limit_verify', '2');
SET ROLE auth_admin;
-- the client rotates the leftmost entry; the proxy appends 203.0.113.9 each time
SELECT i, status, body ->> 'error_code' FROM generate_series(1, 3) i,
  LATERAL sectest.call('POST', '/verify', '{}', '{"type": "sms", "phone": "+15555550199", "token": "123456"}',
                       NULL, '10.0.0.1', '198.51.100.' || i || ', 203.0.113.9');

-- ----------------------------------------------------------------
-- redirect allow-list: ** stays inside the host part of a pattern
-- ----------------------------------------------------------------
RESET ROLE;
SELECT auth.configure('uri_allow_list', 'https://**.example.net/**, https://*.example.org/cb');
SELECT u, auth._redirect_allowed(u)
FROM unnest(ARRAY[
  'https://a.example.net/x',
  'https://a.b.example.net/x/y',
  'https://evil.test/x.example.net/',
  'https://evil.test/?.example.net/',
  'https://evil.test#.example.net/',
  'https://a.example.org/cb',
  'https://evil.test/a.example.org/cb']) u;

-- pg_auth 1.3: rate-limit counters, one row per server process (shard);
-- the limit applies to the sum of the rows whose window is current
SELECT auth._rate_hit('t_bucket', 'k1', 3, 60) AS h1, auth._rate_hit('t_bucket', 'k1', 3, 60) AS h2,
       auth._rate_hit('t_bucket', 'k1', 3, 60) AS h3, auth._rate_hit('t_bucket', 'k1', 3, 60) AS h4;
INSERT INTO auth.rate_limits (bucket, key, shard, window_start, hits)
VALUES ('t_bucket', 'k2', -1, now(), 3),               -- another process, current window
       ('t_bucket', 'k3', -1, now() - interval '2 minutes', 100);  -- an expired window
SELECT auth._rate_hit('t_bucket', 'k2', 3, 60) AS k2_over,
       auth._rate_hit('t_bucket', 'k3', 3, 60) AS k3_expired_ignored;
SELECT auth._rate_peek('t_bucket', 'k2', 5, 60) AS k2_peek_5, auth._rate_peek('t_bucket', 'k2', 4, 60) AS k2_peek_4;
SELECT count(*) AS own_rows FROM auth.rate_limits WHERE bucket = 't_bucket' AND shard = pg_backend_pid();
DELETE FROM auth.rate_limits WHERE bucket = 't_bucket';

DROP SCHEMA sectest CASCADE;
DROP EXTENSION pg_auth;
