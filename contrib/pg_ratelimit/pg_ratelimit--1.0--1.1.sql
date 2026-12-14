/* contrib/pg_ratelimit/pg_ratelimit--1.0--1.1.sql */

\echo Use "ALTER EXTENSION pg_ratelimit UPDATE TO '1.1'" to load this file. \quit

-- NULL arguments crashed the server: the C functions do not check for them.
ALTER FUNCTION ratelimit_check(text, int, float8, interval) STRICT;
ALTER FUNCTION ratelimit_remaining(text) STRICT;
ALTER FUNCTION ratelimit_reset(text) STRICT;
ALTER FUNCTION ratelimit_sliding_window(text, int, interval) STRICT;
ALTER FUNCTION session_set(text, text, jsonb, text) STRICT;
ALTER FUNCTION session_get(text, text) STRICT;
ALTER FUNCTION session_get_all(text) STRICT;
ALTER FUNCTION session_delete(text) STRICT;
ALTER FUNCTION session_touch(text, interval) STRICT;

-- Clearing every bucket is an administrator action.
REVOKE EXECUTE ON FUNCTION ratelimit_reset_all() FROM PUBLIC;
