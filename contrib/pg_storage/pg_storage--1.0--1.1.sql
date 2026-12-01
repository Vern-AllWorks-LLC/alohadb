/* contrib/pg_storage/pg_storage--1.0--1.1.sql */

-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_storage UPDATE TO '1.1'" to load this file. \quit

-- ================================================================
-- 1.1: neutral table descriptions (same text as a fresh install).
-- ================================================================

COMMENT ON TABLE storage.buckets IS
'Storage buckets.  Access is decided by row-level security policies.';

COMMENT ON TABLE storage.objects IS
'Stored objects.  metadata holds size, mimetype, cacheControl, eTag, '
'lastModified, contentLength; user_metadata the metadata given at upload.  Access is decided '
'by row-level security policies.';
