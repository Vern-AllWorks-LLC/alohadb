/* contrib/pg_scale/pg_scale--1.0--1.1.sql */

\echo Use "ALTER EXTENSION pg_scale UPDATE TO '1.1'" to load this file. \quit

-- scale_suspend() runs pg_scale.suspend_command, which can stop the server,
-- and scale_configure() changes the policy: administrator actions.
REVOKE EXECUTE ON FUNCTION scale_suspend() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION scale_configure(interval, int) FROM PUBLIC;
