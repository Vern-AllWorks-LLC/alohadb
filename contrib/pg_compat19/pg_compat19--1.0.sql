/* contrib/pg_compat19/pg_compat19--1.0.sql */

\echo Use "CREATE EXTENSION pg_compat19" to load this file. \quit

-- AlohaDB releases based on PostgreSQL 18 shipped this extension with
-- backports of PostgreSQL 19 functions and casts (error_on_null, tid_block,
-- tid_offset, random(min, max) for date/timestamp/timestamptz,
-- range_minus_multi, multirange_minus_multi and the uuid <-> bytea casts).
-- Since AlohaDB is based on PostgreSQL 19 they are built in, so the
-- extension is empty.  It is kept so that dumps of databases that had it
-- installed still restore.
