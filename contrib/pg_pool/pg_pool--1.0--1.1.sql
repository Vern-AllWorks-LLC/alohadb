/* contrib/pg_pool/pg_pool--1.0--1.1.sql */

\echo Use "ALTER EXTENSION pg_pool UPDATE TO '1.1'" to load this file. \quit

REVOKE EXECUTE ON FUNCTION pool_reset(text) FROM PUBLIC;
