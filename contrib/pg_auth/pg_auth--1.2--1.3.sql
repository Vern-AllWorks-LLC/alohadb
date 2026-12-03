/* contrib/pg_auth/pg_auth--1.2--1.3.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_auth UPDATE TO '1.3'" to load this file. \quit

-- ================================================================
-- 1.3: rate-limit counters that do not serialize concurrent requests.
--   Every /auth/v1 request counts a hit for its client address before it
--   is served, in the same transaction.  With one counter row per address
--   the row lock was held until commit, so with several pg_restapi HTTP
--   workers the sign-ins from one address (all clients behind one proxy,
--   or a load test) ran one at a time, each holding the lock through its
--   password hash.  Each server process now counts in its own row
--   (shard = its process id) and the limit applies to the sum of the rows
--   whose window is current.  Concurrent hits from other processes that
--   have not committed yet are not seen, so a burst can exceed a limit by
--   at most the number of processes serving it.
-- ================================================================

ALTER TABLE auth.rate_limits ADD COLUMN shard int NOT NULL DEFAULT 0;
ALTER TABLE auth.rate_limits DROP CONSTRAINT rate_limits_pkey;
ALTER TABLE auth.rate_limits ADD PRIMARY KEY (bucket, key, shard);

-- Count a hit; false when the bucket is over p_max for this window.
CREATE OR REPLACE FUNCTION auth._rate_hit(p_bucket text, p_key text, p_max int, p_window_s int) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
  n bigint;
  w interval := pg_catalog.make_interval(secs => p_window_s);
BEGIN
  IF p_max IS NULL OR p_max <= 0 OR p_key IS NULL THEN
    RETURN true;
  END IF;
  INSERT INTO auth.rate_limits AS r (bucket, key, shard, window_start, hits)
  VALUES (p_bucket, p_key, pg_catalog.pg_backend_pid(), pg_catalog.now(), 1)
  ON CONFLICT (bucket, key, shard) DO UPDATE
    SET hits = CASE WHEN r.window_start > pg_catalog.now() - w THEN r.hits + 1 ELSE 1 END,
        window_start = CASE WHEN r.window_start > pg_catalog.now() - w
                            THEN r.window_start ELSE pg_catalog.now() END;
  SELECT COALESCE(sum(r.hits), 0) INTO n FROM auth.rate_limits r
   WHERE r.bucket = p_bucket AND r.key = p_key AND r.window_start > pg_catalog.now() - w;
  RETURN n <= p_max;
END $$;

-- Is the bucket below p_max (without counting)?
CREATE OR REPLACE FUNCTION auth._rate_peek(p_bucket text, p_key text, p_max int, p_window_s int) RETURNS boolean
LANGUAGE sql STABLE AS $$
  SELECT p_max IS NULL OR p_max <= 0 OR (
    SELECT COALESCE(sum(r.hits), 0) FROM auth.rate_limits r
    WHERE r.bucket = p_bucket AND r.key = p_key
      AND r.window_start > pg_catalog.now() - pg_catalog.make_interval(secs => p_window_s)) < p_max
$$;
