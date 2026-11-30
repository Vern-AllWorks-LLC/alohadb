#!/bin/bash
# End-to-end test of the Supabase-compatible Storage API (/storage/v1) with
# the official @supabase/supabase-js client.
#
#   test_storage_http.sh <http-port> <node_modules-dir> [file|database|s3]
#
# The third argument picks pg_restapi.storage_backend for the run (set with
# ALTER SYSTEM and reset afterwards); default file.  For s3 the S3 settings
# must be in place (test_storage_s3.sh does that with a local moto_server)
# and S3_COUNT_CMD may name a command printing the number of stored S3 keys.
# <node_modules-dir> must contain @supabase/supabase-js (npm install
# @supabase/supabase-js).  Needs a running server with pg_restapi (1.2) and
# pg_storage available, and:
#   shared_preload_libraries = 'pg_restapi'
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
#   pg_restapi.jwt_secret = '<at least 32 characters>'
#   pg_restapi.storage_path = '<writable directory>'
#   pg_restapi.storage_max_file_size = '20MB'
#   pg_restapi.max_body_size = '8MB'
# PGHOST/PGPORT/PGUSER must reach it as a superuser; DB defaults to postgres
# (= pg_restapi.database).  Uses psql and node (18+).
set -u
HTTP=$1 NODE_MODULES=$2 BACKEND=${3:-file} DB=${DB:-postgres}
export PGOPTIONS='-c client_min_messages=warning'
q() { psql -X -At -q -d "$DB" -c "$1"; }
fail=0

# ---- roles, schema, policies (Supabase-style)
q "DO \$\$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE service_role NOLOGIN BYPASSRLS; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE storage_super SUPERUSER NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE;
   DROP EXTENSION IF EXISTS pg_storage CASCADE; DROP SCHEMA IF EXISTS storage CASCADE;
   CREATE EXTENSION pg_storage;
   SELECT storage.gc('0')   -- files left by earlier runs" >/dev/null || exit 1
q "CREATE POLICY buckets_read ON storage.buckets FOR SELECT TO anon, authenticated USING (true);
   -- private: each user owns the folder named after their user id
   CREATE POLICY own_read ON storage.objects FOR SELECT TO authenticated
     USING (bucket_id IN ('private', 'pub') AND (storage.foldername(name))[1] = current_setting('request.jwt.claim.sub', true));
   CREATE POLICY own_insert ON storage.objects FOR INSERT TO authenticated
     WITH CHECK (bucket_id IN ('private', 'pub', 'limited') AND (storage.foldername(name))[1] = current_setting('request.jwt.claim.sub', true));
   CREATE POLICY own_update ON storage.objects FOR UPDATE TO authenticated
     USING (bucket_id = 'private' AND (storage.foldername(name))[1] = current_setting('request.jwt.claim.sub', true))
     WITH CHECK (bucket_id = 'private' AND (storage.foldername(name))[1] = current_setting('request.jwt.claim.sub', true));
   CREATE POLICY own_delete ON storage.objects FOR DELETE TO authenticated
     USING (bucket_id = 'private' AND owner_id = current_setting('request.jwt.claim.sub', true));
   -- anyone may read the public bucket's listing
   CREATE POLICY pub_read ON storage.objects FOR SELECT TO anon USING (bucket_id = 'pub')" >/dev/null || exit 1

USER_A=11111111-1111-4111-8111-111111111111
USER_B=22222222-2222-4222-8222-222222222222
tok() { q "SELECT pg_restapi_jwt_sign(jsonb_build_object('role', '$1', 'sub', '$2', 'exp', extract(epoch FROM now())::bigint + $3))"; }
# RESTAPI_URL overrides the origin (https: also set NODE_EXTRA_CA_CERTS)
export SB_URL=${RESTAPI_URL:-http://127.0.0.1:$HTTP}
export SB_ANON=$(tok anon '' 3600)
export SB_SERVICE=$(tok service_role '' 3600)
export SB_USER_A=$(tok authenticated $USER_A 3600)
export SB_USER_B=$(tok authenticated $USER_B 3600)
export SB_EXPIRED=$(tok authenticated $USER_A -3600)
export SB_SUPER=$(q "SELECT pg_restapi_jwt_sign('{\"role\": \"storage_super\"}')")
export USER_A USER_B
export STORAGE_PATH=$(q "SHOW pg_restapi.storage_path")
export DBOID=$(q "SELECT oid FROM pg_database WHERE datname = current_database()")

export SB_BACKEND=$BACKEND
q "ALTER SYSTEM SET pg_restapi.storage_backend = '$BACKEND'" >/dev/null
# let a JWT name a superuser role, to see the API refuse it
q "ALTER SYSTEM SET pg_restapi.jwt_roles = 'anon, authenticated, service_role, storage_super'" && q "SELECT pg_reload_conf()" >/dev/null
sleep 1
NODE_PATH=$NODE_MODULES node "$(dirname "$0")/test_storage_http.js" || fail=1
q "ALTER SYSTEM RESET pg_restapi.jwt_roles" && q "ALTER SYSTEM RESET pg_restapi.storage_backend" &&
  q "SELECT pg_reload_conf()" >/dev/null

# ---- after the run: rows and stored bytes agree
nfiles=$(find "$STORAGE_PATH/$DBOID" -type f -not -path '*/uploads/*' 2>/dev/null | wc -l)
nrows=$(q "SELECT count(*) FROM storage.objects")
if [ "$BACKEND" = database ]; then
  nfiles=$(q "SELECT count(*) FROM storage.object_blobs b JOIN storage.objects o ON o.id = b.object_id AND o.version = b.version")
  nblobs=$(q "SELECT count(*) FROM storage.object_blobs")
  if [ "$nblobs" = "$nrows" ]; then echo "ok   - no stale blobs"; else echo "FAIL - blobs $nblobs != objects $nrows"; fail=1; fi
fi
if [ "$BACKEND" = s3 ]; then
  nfiles=$(${S3_COUNT_CMD:-echo $nrows})
fi
nups=$(q "SELECT (SELECT count(*) FROM storage.resumable_uploads) + (SELECT count(*) FROM storage.resumable_upload_chunks)")
if [ "$nups" = 0 ]; then echo "ok   - no resumable uploads or chunks left"; else echo "FAIL - $nups resumable upload rows left"; fail=1; fi
if [ "$nfiles" = "$nrows" ]; then echo "ok   - stored bytes for every object ($nrows)"; else echo "FAIL - stored $nfiles != objects $nrows"; fail=1; fi
nnames=$(find "$STORAGE_PATH" -name '*hello*' | wc -l)
if [ "$nnames" = 0 ]; then echo "ok   - object names never reach the file system"; else echo "FAIL - object names on disk"; fail=1; fi
owner=$(q "SELECT owner_id FROM storage.objects WHERE name = '$USER_A/signed-upload.txt'")
if [ "$owner" = "$USER_A" ]; then echo "ok   - signed upload records the signer as owner"; else echo "FAIL - owner '$owner'"; fail=1; fi

# orphan collection: a file without a row, older than min_age
nbefore=$(find "$STORAGE_PATH/$DBOID" -type f -not -path '*/uploads/*' 2>/dev/null | wc -l)
orphan_dir="$STORAGE_PATH/$DBOID/ab/abababab-abab-4bab-8bab-abababababab"
mkdir -p "$orphan_dir" && echo x > "$orphan_dir/cdcdcdcd-cdcd-4dcd-8dcd-cdcdcdcdcdcd"
touch -d '2 hours ago' "$orphan_dir/cdcdcdcd-cdcd-4dcd-8dcd-cdcdcdcdcdcd"
removed=$(q "SELECT storage.gc('1 hour')")
if [ "$removed" = 1 ] && [ ! -e "$orphan_dir" ]; then echo "ok   - storage.gc() removes orphans"; else echo "FAIL - storage.gc() removed $removed"; fail=1; fi
nfiles2=$(find "$STORAGE_PATH/$DBOID" -type f -not -path '*/uploads/*' | wc -l)
if [ "$nfiles2" = "$nbefore" ]; then echo "ok   - storage.gc() keeps referenced files"; else echo "FAIL - gc removed referenced files"; fail=1; fi

[ $fail = 0 ] && echo "ALL STORAGE TESTS PASSED" || echo "STORAGE TESTS FAILED"
exit $fail
