#!/bin/bash
# End-to-end test of the Storage API's s3 byte backend against a local S3
# fake (moto_server, Apache-2.0), which checks every request's AWS
# Signature V4.
#
#   test_storage_s3.sh <http-port> <node_modules-dir> <python-venv> <s3-port>
#
# <python-venv> must have moto's server (python3 -m venv v && v/bin/pip
# install "moto[server]").  The script starts moto_server on
# 127.0.0.1:<s3-port>, points pg_restapi.storage_s3_* at it with ALTER
# SYSTEM, runs the storage suite (test_storage_http.sh) with the s3
# backend, then S3-specific checks (multipart objects, ranges, copy,
# bulk delete, signature errors, garbage collection, S3 down or hanging),
# and finally stops moto and resets the settings.  Same server
# requirements as test_storage_http.sh; SERVER_LOG may name the server's
# log file (checked for the S3 error and for the secret).
set -u
HTTP=$1 NODE_MODULES=$2 VENV=$3 S3PORT=$4 DB=${DB:-postgres}
DIR=$(cd "$(dirname "$0")" && pwd)
EP=http://127.0.0.1:$S3PORT
BUCKET=aloha-test
export PGOPTIONS='-c client_min_messages=warning'
q() { psql -X -At -q -d "$DB" -c "$1"; }
fail=0
ok() { echo "ok   - $1"; }
bad() { echo "FAIL - $1"; fail=1; }
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (got '$2', want '$3')"; fi; }
fake() { "$VENV/bin/python" "$DIR/s3_fake.py" "$1" "$EP" "$BUCKET" "${@:2}"; }

MOTO_LOG=$(mktemp)
"$VENV/bin/moto_server" -H 127.0.0.1 -p "$S3PORT" >"$MOTO_LOG" 2>&1 &
MOTO=$!
HANG=
cleanup() {
  kill $MOTO $HANG 2>/dev/null
  rm -f "$MOTO_LOG"
  for s in endpoint bucket prefix access_key_id secret_access_key part_size timeout url_style; do
    q "ALTER SYSTEM RESET pg_restapi.storage_s3_$s" >/dev/null
  done
  q "ALTER SYSTEM RESET pg_restapi.storage_backend" >/dev/null
  q "SELECT pg_reload_conf()" >/dev/null
}
trap cleanup EXIT
for _ in $(seq 100); do curl -s -o /dev/null "$EP/moto-api/" && break; sleep 0.1; done
read -r AK SK < <(fake setup) || { echo "FAIL - moto setup"; exit 1; }
export S3_AK=$AK S3_SK=$SK

DBOID=$(q "SELECT oid FROM pg_database WHERE datname = current_database()")
PREFIX=it/$DBOID/
s3conf() {
  q "ALTER SYSTEM SET pg_restapi.storage_s3_endpoint = '${1:-$EP}'" &&
  q "ALTER SYSTEM SET pg_restapi.storage_s3_bucket = '$BUCKET'" &&
  q "ALTER SYSTEM SET pg_restapi.storage_s3_prefix = 'it'" &&
  q "ALTER SYSTEM SET pg_restapi.storage_s3_access_key_id = '$AK'" &&
  q "ALTER SYSTEM SET pg_restapi.storage_s3_secret_access_key = '${2:-$SK}'" &&
  q "ALTER SYSTEM SET pg_restapi.storage_s3_part_size = '5MB'" &&
  q "ALTER SYSTEM SET pg_restapi.storage_s3_timeout = '${3:-5s}'" &&
  q "ALTER SYSTEM SET pg_restapi.storage_s3_url_style = '${4:-auto}'" &&
  q "ALTER SYSTEM SET pg_restapi.storage_backend = 's3'" &&
  q "SELECT pg_reload_conf()" >/dev/null && sleep 1
}
s3conf || exit 1
check "the secret is never shown" "$(q 'SHOW pg_restapi.storage_s3_secret_access_key')" '********'

# ---- the storage suite with the s3 backend (moto checks each signature)
S3_COUNT_CMD="$VENV/bin/python $DIR/s3_fake.py count $EP $BUCKET $PREFIX" \
  bash "$DIR/test_storage_http.sh" "$HTTP" "$NODE_MODULES" s3 || fail=1
s3conf || exit 1      # test_storage_http.sh resets the backend

# ---- S3-specific
export API_URL=${RESTAPI_URL:-http://127.0.0.1:$HTTP}   # https: also set NODE_EXTRA_CA_CERTS and CURL_CA_BUNDLE
export API_SERVICE=$(q "SELECT pg_restapi_jwt_sign(jsonb_build_object('role', 'service_role', 'exp', extract(epoch FROM now())::bigint + 3600))")
NODE_PATH=$NODE_MODULES node "$DIR/test_storage_s3.js" main || fail=1
key=$(q "SELECT '$PREFIX' || substr(id::text, 1, 2) || '/' || id || '/' || version FROM storage.objects WHERE bucket_id = 's3only' AND name = 'mp.bin'")
etag=$(fake etag "$key")
case "$etag" in *-3\"*) ok "12MB object is a 3-part multipart object in S3 ($etag)";; *) bad "S3 ETag $etag";; esac
nrows=$(q "SELECT count(*) FROM storage.objects")
check "S3 keys match storage.objects rows" "$(fake count "$PREFIX")" "$nrows"

# signature errors are not retryable and never reveal the secret
s3conf "$EP" "wrong-secret-0123456789" || exit 1
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $API_SERVICE" \
  -H 'Content-Type: text/plain' --data 'x' "$API_URL/storage/v1/object/s3only/badsig.txt")
check "wrong secret: S3 refuses the signature -> 500" "$code" 500
# virtual-hosted addressing (<bucket>.localhost resolves to the loopback)
s3conf "http://localhost:$S3PORT" "$SK" 5s virtual || exit 1
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $API_SERVICE" \
  -H 'Content-Type: text/plain' --data 'virtual' "$API_URL/storage/v1/object/s3only/virtual.txt")
body=$(curl -s -H "Authorization: Bearer $API_SERVICE" "$API_URL/storage/v1/object/s3only/virtual.txt")
check "virtual-hosted style upload and download" "$code $body" "200 virtual"
s3conf || exit 1
key=$(q "SELECT '$PREFIX' || substr(id::text, 1, 2) || '/' || id || '/' || version FROM storage.objects WHERE bucket_id = 's3only' AND name = 'virtual.txt'")
check "... stored under the same key layout" "$(fake exists "$key")" 1
logfile=${SERVER_LOG:-$(q "SELECT current_setting('data_directory') || '/' || pg_current_logfile()")}
if [ -f "$logfile" ]; then
  grep -q "SignatureDoesNotMatch" "$logfile" && ok "S3's error code is logged" || bad "no S3 error in $logfile"
  grep -q -- "$SK" "$logfile" && bad "secret found in $logfile" || ok "secret access key not in the server log"
else
  echo "# server log not found: set SERVER_LOG to check it"
fi

# garbage collection: an unreferenced object and an abandoned multipart upload
fake put "${PREFIX}ab/abababab-abab-4bab-8bab-abababababab/cdcdcdcd-cdcd-4dcd-8dcd-cdcdcdcdcdcd"
fake put "it-other/keep-me"
fake mpu "${PREFIX}uploads/efefefef-efef-4fef-8fef-efefefefefef"
nbefore=$(fake count "$PREFIX")
removed=$(q "SELECT storage.gc('0')")
check "storage.gc() removes the orphan and aborts the multipart upload" "$removed" 2
check "storage.gc() keeps referenced S3 objects" "$(fake count "$PREFIX")" "$((nbefore - 1))"
check "storage.gc() leaves keys outside its prefix alone" "$(fake exists it-other/keep-me)" 1
check "no multipart uploads left" "$(fake uploads "$PREFIX")" 0

# S3 unreachable (connection refused): 503 at once
s3conf "http://127.0.0.1:1" || exit 1
S3_STATE=unreachable S3_MAX_MS=3000 NODE_PATH=$NODE_MODULES node "$DIR/test_storage_s3.js" down || fail=1
# S3 accepts connections but never answers: 503 after storage_s3_timeout
kill $MOTO 2>/dev/null; wait $MOTO 2>/dev/null
node -e "require('net').createServer(() => {}).listen($S3PORT, '127.0.0.1')" &
HANG=$!
sleep 0.5
s3conf "$EP" "$SK" 2s || exit 1
S3_STATE=hanging S3_MAX_MS=4000 NODE_PATH=$NODE_MODULES node "$DIR/test_storage_s3.js" down || fail=1
code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 -H "Authorization: Bearer $API_SERVICE" "$API_URL/storage/v1/bucket")
check "the worker keeps serving after S3 timeouts" "$code" 200

[ $fail = 0 ] && echo "ALL STORAGE S3 TESTS PASSED" || echo "STORAGE S3 TESTS FAILED"
exit $fail
