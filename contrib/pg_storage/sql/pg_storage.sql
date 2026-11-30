CREATE EXTENSION pg_storage;

-- policy helpers
SELECT storage.foldername('a/b/c.png'), storage.filename('a/b/c.png'), storage.extension('a/b/c.tar.gz');
SELECT storage.foldername('c.png'), storage.filename('c.png'), storage.extension('noext');
SELECT storage.like_escape('50%_off\x');

-- listing as an ordinary role under row-level security
CREATE ROLE storage_test_alice;
CREATE ROLE storage_test_bob;
GRANT USAGE ON SCHEMA storage TO storage_test_alice, storage_test_bob;
GRANT SELECT, INSERT, UPDATE, DELETE ON storage.buckets, storage.objects TO storage_test_alice, storage_test_bob;
INSERT INTO storage.buckets (id, name) VALUES ('docs', 'docs');
INSERT INTO storage.objects (bucket_id, name, owner_id, metadata) VALUES
  ('docs', 'alice/a.txt', 'alice', '{"size": 1}'),
  ('docs', 'alice/sub/b.txt', 'alice', '{"size": 2}'),
  ('docs', 'alice/sub/c.txt', 'alice', '{"size": 3}'),
  ('docs', 'bob/x.txt', 'bob', '{"size": 4}'),
  ('docs', 'top.txt', 'alice', '{"size": 5}');
CREATE POLICY own_files ON storage.objects FOR SELECT
  USING ((storage.foldername(name))[1] = current_setting('request.jwt.claim.sub', true));
CREATE POLICY see_buckets ON storage.buckets FOR SELECT USING (true);

SET ROLE storage_test_alice;
SELECT set_config('request.jwt.claim.sub', 'alice', false);
SELECT name, id IS NULL AS is_folder, metadata->'size' AS size FROM storage.list_objects('docs', '');
SELECT name, id IS NULL AS is_folder FROM storage.list_objects('docs', 'alice');
SELECT name FROM storage.list_objects('docs', 'alice/', 'B');
SELECT name FROM storage.list_objects('docs', 'alice', '', 1, 1, 'name', 'desc');
SELECT r->'folders' AS folders, jsonb_path_query_array(r, '$.objects[*].key') AS keys, r->'hasNext' AS more
  FROM storage.list_objects_v2('docs', 'alice/', 0, 10, true) r;
SELECT jsonb_array_length(storage.list_objects_v2('docs', '', 0, 2, false)->'objects'),
       storage.list_objects_v2('docs', '', 0, 2, false)->'hasNext';
SELECT set_config('request.jwt.claim.sub', 'bob', false);
SELECT name FROM storage.list_objects('docs', 'bob');
SELECT count(*) FROM storage.list_objects('docs', 'alice');
-- the byte tables are server-only
SELECT count(*) FROM storage.object_blobs;
SELECT count(*) FROM storage.resumable_uploads;
SELECT count(*) FROM storage.resumable_upload_chunks;
RESET ROLE;

-- storage.gc() needs a superuser
SET ROLE storage_test_bob;
SELECT storage.gc();
RESET ROLE;

DROP EXTENSION pg_storage;
-- the schema is created by CREATE EXTENSION but not dropped with it
DROP SCHEMA storage;
DROP ROLE storage_test_alice;
DROP ROLE storage_test_bob;
