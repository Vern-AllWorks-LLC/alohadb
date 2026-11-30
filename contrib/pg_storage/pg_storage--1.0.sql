/* contrib/pg_storage/pg_storage--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_storage" to load this file. \quit

-- ================================================================
-- Supabase-compatible storage schema, served over HTTP by pg_restapi at
-- /storage/v1.  Table and column names follow Supabase Storage, so
-- row-level security policies written for it port over unchanged.  Rows
-- hold metadata only; the bytes are kept by pg_restapi under
-- pg_restapi.storage_path (or in storage.object_blobs).
-- ================================================================

CREATE TABLE storage.buckets (
    id                 text PRIMARY KEY,
    name               text NOT NULL UNIQUE,
    owner              uuid,
    owner_id           text,
    public             boolean NOT NULL DEFAULT false,
    file_size_limit    bigint CHECK (file_size_limit IS NULL OR file_size_limit > 0),
    allowed_mime_types text[],
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE storage.buckets IS
'Storage buckets (Supabase-compatible).  Access is decided by row-level security policies.';

CREATE TABLE storage.objects (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    bucket_id        text NOT NULL REFERENCES storage.buckets (id),
    name             text COLLATE "C" NOT NULL,
    owner            uuid,
    owner_id         text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    last_accessed_at timestamptz NOT NULL DEFAULT now(),
    metadata         jsonb,
    user_metadata    jsonb,
    version          text,
    path_tokens      text[] GENERATED ALWAYS AS (string_to_array(name, '/')) STORED,
    CONSTRAINT objects_bucket_id_name_key UNIQUE (bucket_id, name)
);

COMMENT ON TABLE storage.objects IS
'Stored objects (Supabase-compatible).  metadata holds size, mimetype, cacheControl, eTag, '
'lastModified, contentLength; user_metadata the metadata given at upload.  Access is decided '
'by row-level security policies.';

CREATE INDEX objects_owner_id_idx ON storage.objects (owner_id);

-- Bytes of objects for pg_restapi.storage_backend = 'database'.  Only the
-- server reads it (as a superuser), after the request's own role passed
-- the storage.objects policies.
CREATE TABLE storage.object_blobs (
    object_id  uuid NOT NULL,
    version    text NOT NULL,
    data       bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (object_id, version)
);
-- uncompressed out-of-line storage: Range reads fetch only what they need
ALTER TABLE storage.object_blobs ALTER COLUMN data SET STORAGE EXTERNAL;

-- In-progress resumable (TUS) uploads.  Server-only, like object_blobs.
-- Where the bytes collect depends on the backend chosen at creation:
--   file:     <storage_path>/<db oid>/uploads/<id>
--   database: storage.resumable_upload_chunks
--   s3:       an S3 multipart upload (s3_upload_id, s3_parts) to s3_key,
--             with tails under the 5 MB part minimum kept in
--             storage.resumable_upload_chunks until they fill a part
-- bucket_id and name may be NULL for partial uploads (tus concatenation),
-- upload_length until it is known (Upload-Defer-Length).
CREATE TABLE storage.resumable_uploads (
    id             uuid PRIMARY KEY,
    bucket_id      text,
    name           text,
    role           text NOT NULL,
    owner_id       text,
    upload_length  bigint CHECK (upload_length IS NULL OR upload_length >= 0),
    upload_offset  bigint NOT NULL DEFAULT 0,
    content_type   text NOT NULL,
    cache_control  text NOT NULL,
    user_metadata  jsonb,
    upsert         boolean NOT NULL DEFAULT false,
    is_partial     boolean NOT NULL DEFAULT false,
    backend        text NOT NULL DEFAULT 'file' CHECK (backend IN ('file', 'database', 's3')),
    object_id      uuid,
    version        text,
    s3_key         text,
    s3_upload_id   text,
    s3_parts       text[] NOT NULL DEFAULT '{}',
    created_at     timestamptz NOT NULL DEFAULT now(),
    CHECK (is_partial OR (bucket_id IS NOT NULL AND name IS NOT NULL))
);
CREATE INDEX resumable_uploads_role_idx ON storage.resumable_uploads (role, owner_id);

CREATE TABLE storage.resumable_upload_chunks (
    upload_id     uuid NOT NULL REFERENCES storage.resumable_uploads (id) ON DELETE CASCADE,
    chunk_offset  bigint NOT NULL,
    data          bytea NOT NULL,
    PRIMARY KEY (upload_id, chunk_offset)
);
ALTER TABLE storage.resumable_upload_chunks ALTER COLUMN data SET STORAGE EXTERNAL;

ALTER TABLE storage.buckets ENABLE ROW LEVEL SECURITY;
ALTER TABLE storage.objects ENABLE ROW LEVEL SECURITY;
ALTER TABLE storage.object_blobs ENABLE ROW LEVEL SECURITY;      -- no policies: server only
ALTER TABLE storage.resumable_uploads ENABLE ROW LEVEL SECURITY; -- no policies: server only
ALTER TABLE storage.resumable_upload_chunks ENABLE ROW LEVEL SECURITY; -- no policies: server only
REVOKE ALL ON storage.object_blobs, storage.resumable_uploads, storage.resumable_upload_chunks FROM PUBLIC;

-- ----------------------------------------------------------------
-- Helpers for policies (same names and results as Supabase)
-- ----------------------------------------------------------------

-- Folders of an object name: storage.foldername('a/b/c.png') = {a,b}
CREATE FUNCTION storage.foldername(name text)
RETURNS text[]
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN (pg_catalog.string_to_array(name, '/'))
       [1:pg_catalog.cardinality(pg_catalog.string_to_array(name, '/')) - 1];

-- Last segment: storage.filename('a/b/c.png') = 'c.png'
CREATE FUNCTION storage.filename(name text)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN (pg_catalog.string_to_array(name, '/'))
       [pg_catalog.cardinality(pg_catalog.string_to_array(name, '/'))];

-- Extension of the file name, without the dot ('' if none):
-- storage.extension('a/b/c.tar.gz') = 'gz'
CREATE FUNCTION storage.extension(name text)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN CASE WHEN pg_catalog.strpos(storage.filename(name), '.') > 0
            THEN pg_catalog.reverse(pg_catalog.split_part(pg_catalog.reverse(storage.filename(name)), '.', 1))
            ELSE '' END;

-- LIKE pattern matching s literally
CREATE FUNCTION storage.like_escape(s text)
RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN pg_catalog.replace(pg_catalog.replace(pg_catalog.replace(s, '\', '\\'), '%', '\%'), '_', '\_');

-- ----------------------------------------------------------------
-- Listing (as the calling role: row-level security applies)
-- ----------------------------------------------------------------

-- Entries directly below a folder: files, and sub-folders (id and
-- metadata NULL), like Supabase's list.  search filters entry names
-- (case-insensitive substring).
CREATE FUNCTION storage.list_objects(bucket text, prefix text DEFAULT '', search text DEFAULT '',
                                     lim integer DEFAULT 100, offs integer DEFAULT 0,
                                     sort_column text DEFAULT 'name', sort_order text DEFAULT 'asc')
RETURNS TABLE (name text, id uuid, updated_at timestamptz, created_at timestamptz,
               last_accessed_at timestamptz, metadata jsonb)
LANGUAGE sql STABLE
BEGIN ATOMIC
  WITH p AS (
    SELECT CASE WHEN prefix = '' OR pg_catalog.right(prefix, 1) = '/' THEN prefix
                ELSE prefix || '/' END AS pfx
  ), o AS (
    SELECT o.*, pg_catalog.substr(o.name, pg_catalog.length(p.pfx) + 1) AS rest
      FROM storage.objects o, p
     WHERE o.bucket_id = bucket
       AND o.name >= p.pfx
       AND o.name LIKE storage.like_escape(p.pfx) || '%'
  ), e AS (
    SELECT DISTINCT pg_catalog.split_part(o.rest, '/', 1) AS name,
           NULL::uuid AS id, NULL::timestamptz AS updated_at, NULL::timestamptz AS created_at,
           NULL::timestamptz AS last_accessed_at, NULL::jsonb AS metadata
      FROM o WHERE pg_catalog.strpos(o.rest, '/') > 0
    UNION ALL
    SELECT o.rest, o.id, o.updated_at, o.created_at, o.last_accessed_at, o.metadata
      FROM o WHERE pg_catalog.strpos(o.rest, '/') = 0
  )
  SELECT e.name, e.id, e.updated_at, e.created_at, e.last_accessed_at, e.metadata
    FROM e
   WHERE search = '' OR e.name ILIKE '%' || storage.like_escape(search) || '%'
   ORDER BY
     CASE WHEN sort_order = 'desc' AND sort_column = 'name' THEN e.name END DESC,
     CASE WHEN sort_order = 'desc' AND sort_column = 'updated_at' THEN e.updated_at END DESC NULLS LAST,
     CASE WHEN sort_order = 'desc' AND sort_column = 'created_at' THEN e.created_at END DESC NULLS LAST,
     CASE WHEN sort_order = 'desc' AND sort_column = 'last_accessed_at' THEN e.last_accessed_at END DESC NULLS LAST,
     CASE WHEN sort_order <> 'desc' AND sort_column = 'name' THEN e.name END ASC,
     CASE WHEN sort_order <> 'desc' AND sort_column = 'updated_at' THEN e.updated_at END ASC NULLS FIRST,
     CASE WHEN sort_order <> 'desc' AND sort_column = 'created_at' THEN e.created_at END ASC NULLS FIRST,
     CASE WHEN sort_order <> 'desc' AND sort_column = 'last_accessed_at' THEN e.last_accessed_at END ASC NULLS FIRST,
     e.name
   LIMIT lim OFFSET offs;
END;

-- Flat, S3-style listing: keys starting with prefix; with_delimiter
-- groups keys by their next '/' into folders.  cursor is an offset.
CREATE FUNCTION storage.list_objects_v2(bucket text, prefix text DEFAULT '', cursor_offset integer DEFAULT 0,
                                        lim integer DEFAULT 1000, with_delimiter boolean DEFAULT false,
                                        sort_column text DEFAULT 'name', sort_order text DEFAULT 'asc')
RETURNS jsonb
LANGUAGE sql STABLE
BEGIN ATOMIC
  WITH o AS (
    SELECT o.*, pg_catalog.substr(o.name, pg_catalog.length(prefix) + 1) AS rest
      FROM storage.objects o
     WHERE o.bucket_id = bucket
       AND o.name >= prefix
       AND o.name LIKE storage.like_escape(prefix) || '%'
  ), e AS (
    SELECT DISTINCT true AS is_folder,
           pg_catalog.split_part(o.rest, '/', 1) AS name,
           prefix || pg_catalog.split_part(o.rest, '/', 1) || '/' AS key,
           NULL::uuid AS id, NULL::timestamptz AS updated_at, NULL::timestamptz AS created_at,
           NULL::timestamptz AS last_accessed_at, NULL::jsonb AS metadata
      FROM o WHERE with_delimiter AND pg_catalog.strpos(o.rest, '/') > 0
    UNION ALL
    SELECT false, o.name, o.name, o.id, o.updated_at, o.created_at, o.last_accessed_at, o.metadata
      FROM o WHERE NOT with_delimiter OR pg_catalog.strpos(o.rest, '/') = 0
  ), page AS (
    SELECT e.*, pg_catalog.row_number() OVER () AS ord FROM (
      SELECT * FROM e
       ORDER BY
         CASE WHEN sort_order = 'desc' AND sort_column = 'name' THEN e.key END DESC,
         CASE WHEN sort_order = 'desc' AND sort_column = 'updated_at' THEN e.updated_at END DESC NULLS LAST,
         CASE WHEN sort_order = 'desc' AND sort_column = 'created_at' THEN e.created_at END DESC NULLS LAST,
         CASE WHEN sort_order <> 'desc' AND sort_column = 'name' THEN e.key END ASC,
         CASE WHEN sort_order <> 'desc' AND sort_column = 'updated_at' THEN e.updated_at END ASC NULLS FIRST,
         CASE WHEN sort_order <> 'desc' AND sort_column = 'created_at' THEN e.created_at END ASC NULLS FIRST,
         e.key
       LIMIT lim + 1 OFFSET cursor_offset) e
  )
  SELECT pg_catalog.jsonb_build_object(
           'hasNext', (SELECT pg_catalog.count(*) FROM page) > lim,
           'nextCursor', CASE WHEN (SELECT pg_catalog.count(*) FROM page) > lim
                              THEN (cursor_offset + lim)::text END,
           'folders', COALESCE((SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object('name', p.name, 'key', p.key) ORDER BY p.ord)
                                  FROM page p WHERE p.is_folder AND p.ord <= lim), '[]'),
           'objects', COALESCE((SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                                         'name', p.name, 'key', p.key, 'id', p.id,
                                         'updated_at', p.updated_at, 'created_at', p.created_at,
                                         'last_accessed_at', p.last_accessed_at, 'metadata', p.metadata) ORDER BY p.ord)
                                  FROM page p WHERE NOT p.is_folder AND p.ord <= lim), '[]'));
END;

-- ----------------------------------------------------------------
-- Maintenance
-- ----------------------------------------------------------------

-- Remove stored files that no storage.objects row references (left by a
-- crash between writing a file and committing), older than min_age.
-- With pg_restapi.storage_s3_bucket set, also unreferenced S3 objects and
-- abandoned S3 multipart uploads under this database's key prefix.
-- pg_restapi's worker also does this about once an hour.
CREATE FUNCTION storage.gc(min_age interval DEFAULT '1 hour')
RETURNS bigint
AS '$libdir/pg_restapi', 'pg_restapi_storage_gc'
LANGUAGE C STRICT VOLATILE
SET search_path = pg_catalog, pg_temp;
REVOKE ALL ON FUNCTION storage.gc(interval) FROM PUBLIC;

-- ----------------------------------------------------------------
-- Privileges: the usual Supabase API roles, when they exist.  Access to
-- rows is then decided by the policies you write.  For other roles:
--   GRANT USAGE ON SCHEMA storage TO r;
--   GRANT SELECT, INSERT, UPDATE, DELETE ON storage.buckets, storage.objects TO r;
-- ----------------------------------------------------------------
DO $$
DECLARE r text;
BEGIN
  FOREACH r IN ARRAY ARRAY['anon', 'authenticated', 'service_role'] LOOP
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = r) THEN
      EXECUTE pg_catalog.format('GRANT USAGE ON SCHEMA storage TO %I', r);
      EXECUTE pg_catalog.format('GRANT SELECT, INSERT, UPDATE, DELETE ON storage.buckets, storage.objects TO %I', r);
    END IF;
  END LOOP;
END
$$;
