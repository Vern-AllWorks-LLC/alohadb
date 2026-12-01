#!/bin/bash
# End-to-end test of Storage image transformations (/storage/v1/render/image,
# transform options) with an unmodified JavaScript client library.
#
#   test_storage_image.sh <http-port> <node_modules-dir> <python>
#
# <python> must have Pillow (python3 -m venv v && v/bin/pip install pillow):
# it writes the test images (image_test/make_images.py) and decodes every
# result to check its format and size (image_test/inspect_image.py).
# The server needs the same settings as test_storage_http.sh and pg_restapi
# built with libjpeg, libpng and libwebp.  Uses psql, curl and node (18+).
set -u
HTTP=$1 NODE_MODULES=$2 PYTHON=$3 DB=${DB:-postgres}
HERE=$(cd "$(dirname "$0")" && pwd)
export PGOPTIONS='-c client_min_messages=warning'
q() { psql -X -At -q -d "$DB" -c "$1"; }
fail=0

IMG_DIR=$(mktemp -d)
trap 'rm -rf "$IMG_DIR"' EXIT
"$PYTHON" -I "$HERE/image_test/make_images.py" "$IMG_DIR" || exit 1

q "DO \$\$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE service_role NOLOGIN BYPASSRLS; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE;
   DROP EXTENSION IF EXISTS pg_storage CASCADE; DROP SCHEMA IF EXISTS storage CASCADE;
   CREATE EXTENSION pg_storage;
   SELECT storage.gc('0')" >/dev/null || exit 1
q "CREATE POLICY buckets_read ON storage.buckets FOR SELECT TO anon, authenticated USING (true);
   CREATE POLICY own_read ON storage.objects FOR SELECT TO authenticated
     USING (bucket_id = 'imgpriv' AND (storage.foldername(name))[1] = current_setting('request.jwt.claim.sub', true));
   CREATE POLICY own_insert ON storage.objects FOR INSERT TO authenticated
     WITH CHECK (bucket_id = 'imgpriv' AND (storage.foldername(name))[1] = current_setting('request.jwt.claim.sub', true))" >/dev/null || exit 1

USER_A=11111111-1111-4111-8111-111111111111
USER_B=22222222-2222-4222-8222-222222222222
tok() { q "SELECT pg_restapi_jwt_sign(jsonb_build_object('role', '$1', 'sub', '$2', 'exp', extract(epoch FROM now())::bigint + $3))"; }
export API_URL=${RESTAPI_URL:-http://127.0.0.1:$HTTP}   # https: also set NODE_EXTRA_CA_CERTS and CURL_CA_BUNDLE
export API_ANON=$(tok anon '' 3600)
export API_SERVICE=$(tok service_role '' 3600)
export API_USER_A=$(tok authenticated $USER_A 3600)
export API_USER_B=$(tok authenticated $USER_B 3600)
export API_EXPIRED=$(tok authenticated $USER_A -3600)
export USER_A USER_B IMG_DIR PYTHON

NODE_PATH=$NODE_MODULES node "$HERE/test_storage_image.js" || fail=1

# ---- settings
url="$API_URL/storage/v1/render/image/public/imgpub/photo.jpg?width=10"
status() { curl -s -o /dev/null -w '%{http_code}' "$1"; }
setting() { q "ALTER SYSTEM SET $1" && q "SELECT pg_reload_conf()" >/dev/null; sleep 1; }
reset_settings() {
  q "ALTER SYSTEM RESET pg_restapi.storage_image_transformation" && \
  q "ALTER SYSTEM RESET pg_restapi.storage_image_max_source_size" && \
  q "ALTER SYSTEM RESET pg_restapi.storage_image_max_megapixels" && \
  q "ALTER SYSTEM RESET pg_restapi.storage_image_cache_size" && q "SELECT pg_reload_conf()" >/dev/null
  sleep 1
}
expect() { # name expected actual
  if [ "$2" = "$3" ]; then echo "ok   - $1"; else echo "FAIL - $1: got $3, expected $2"; fail=1; fi
}
setting "pg_restapi.storage_image_transformation = off"
expect "transformations disabled -> 501" 501 "$(status "$url&x=1")"
expect "plain public download still works when disabled" 200 \
  "$(status "$API_URL/storage/v1/object/public/imgpub/photo.jpg")"
reset_settings
setting "pg_restapi.storage_image_max_source_size = '1kB'"
expect "object above storage_image_max_source_size -> 413" 413 "$(status "${url}1")"
reset_settings
setting "pg_restapi.storage_image_max_megapixels = 1"
expect "3000x2000 above storage_image_max_megapixels = 1 -> 413" 413 \
  "$(status "$API_URL/storage/v1/render/image/public/imgpub/big.jpg?width=10&x=3")"
reset_settings
setting "pg_restapi.storage_image_cache_size = 0"
expect "works without the cache" 200 "$(status "$url&x=4")"
reset_settings
expect "enabled again" 200 "$(status "$url&x=5")"

[ $fail = 0 ] && echo "ALL IMAGE TESTS PASSED" || echo "IMAGE TESTS FAILED"
exit $fail
