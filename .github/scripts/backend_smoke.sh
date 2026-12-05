#!/bin/bash
# Smoke test of the backend endpoints (storage, auth, image transformations,
# TLS) in a release package.
#   backend_smoke.sh <bindir> <datadir> <psql-host> <psql-port>
# Run after otlp_smoke.sh (pg_restapi is preloaded and listening on 18089).
# Checks that pg_storage and pg_auth install, that SAML (libxml2 + OpenSSL)
# is compiled in, that Storage image transformations decode PNG and encode
# WebP, JPEG and PNG (libpng, libjpeg-turbo, libwebp), that a JavaScript
# edge function (pg_js) answers through /functions/v1, and, when the openssl
# command is available, that pg_restapi serves HTTPS.
# CURL may name the curl binary (see otlp_smoke.sh).
set -euo pipefail
CURL=${CURL:-curl}
B=$1 D=$2 H=$3 P=$4 HTTP=18089
BASE=http://127.0.0.1:$HTTP
psql() { "$B/psql" -X -At -h "$H" -p "$P" -U ci -d postgres -v ON_ERROR_STOP=1 "$@"; }
T=$(mktemp -d)

psql -c "DO \$\$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$" \
     -c "DO \$\$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$" \
     -c "DO \$\$BEGIN CREATE ROLE service_role NOLOGIN BYPASSRLS; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$" \
     -c "CREATE EXTENSION IF NOT EXISTS pgcrypto" \
     -c "CREATE EXTENSION IF NOT EXISTS pg_restapi" \
     -c "CREATE EXTENSION pg_storage" \
     -c "CREATE EXTENSION pg_auth" >/dev/null
[ "$(psql -c "SELECT auth._saml_available()")" = t ] || { echo "SAML is not compiled into pg_auth"; exit 1; }

psql -c "ALTER SYSTEM SET pg_restapi.jwt_secret = 'smoke-secret-0123456789abcdefghijklmnopqrstuv'" \
     -c "ALTER SYSTEM SET pg_restapi.storage_backend = 'database'" \
     -c "SELECT pg_reload_conf()" >/dev/null
sleep 2
SERVICE=$(psql -c "SELECT pg_restapi_jwt_sign('{\"role\": \"service_role\"}')")
auth=(-H "apikey: $SERVICE" -H "Authorization: Bearer $SERVICE")

# an 8x6 opaque PNG
echo 'iVBORw0KGgoAAAANSUhEUgAAAAgAAAAGCAYAAAD+Bd/7AAAAFklEQVR4nGM8ISf3nwEPYMInOVgUAACOcQIPRKuYtQAAAABJRU5ErkJggg==' \
  | base64 -d > "$T/a.png"
r=$("$CURL" -s -o "$T/out" -w '%{http_code}' "${auth[@]}" -H 'Content-Type: application/json' \
    -d '{"id": "pub", "name": "pub", "public": true}' "$BASE/storage/v1/bucket")
[ "$r" = 200 ] || { echo "create bucket: $r $(cat "$T/out")"; exit 1; }
r=$("$CURL" -s -o "$T/out" -w '%{http_code}' "${auth[@]}" -H 'Content-Type: image/png' \
    --data-binary @"$T/a.png" "$BASE/storage/v1/object/pub/a.png")
[ "$r" = 200 ] || { echo "upload: $r $(cat "$T/out")"; exit 1; }
for f in webp jpeg png; do
  r=$("$CURL" -s -o "$T/out.$f" -w '%{http_code} %{content_type}' \
      "$BASE/storage/v1/render/image/public/pub/a.png?width=4&height=3&format=$f")
  [ "$r" = "200 image/$f" ] || { echo "render as $f: $r $(head -c 300 "$T/out.$f")"; exit 1; }
done
echo "storage image transformations: ok"

# JavaScript edge function (pg_js): Request in, Response (status, header,
# bytes) out through /functions/v1
psql -c "CREATE EXTENSION pg_js" \
     -c "CREATE SCHEMA functions" \
     -c "GRANT USAGE ON SCHEMA functions TO service_role" \
     -c "CREATE FUNCTION functions.smoke_js(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
export default {
  async fetch(req) {
    const { n } = await req.json();
    const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode('abc')));
    const [row] = await sql\`select \${n}::int * 2 as twice\`;
    return Response.json({ twice: row.twice, sha: digest[0], path: new URL(req.url).pathname },
                         { status: 201, headers: { 'x-smoke': 'js' } });
  }
}
\$js\$" \
     -c "ALTER SYSTEM SET pg_restapi.functions_schema = 'functions'" \
     -c "SELECT pg_reload_conf()" >/dev/null
sleep 2
r=$("$CURL" -s -D "$T/hdr" -o "$T/out" -w '%{http_code}' "${auth[@]}" -H 'Content-Type: application/json' \
    -d '{"n": 21}' "$BASE/functions/v1/smoke-js/x")
[ "$r" = 201 ] || { echo "JavaScript function: $r $(cat "$T/out")"; exit 1; }
grep -qi '^x-smoke: js' "$T/hdr" || { echo "JavaScript function: header missing"; cat "$T/hdr"; exit 1; }
[ "$(tr -d ' ' < "$T/out")" = '{"twice":42,"sha":186,"path":"/functions/v1/smoke-js/x"}' ] \
  || { echo "JavaScript function: body $(cat "$T/out")"; exit 1; }
psql -c "ALTER SYSTEM RESET pg_restapi.functions_schema" -c "SELECT pg_reload_conf()" >/dev/null
echo "JavaScript edge function: ok"

if command -v openssl >/dev/null 2>&1; then
  # MSYS2: keep the -subj argument from being turned into a Windows path
  # (relative output names: native and MSYS2 openssl builds both accept them)
  (cd "$D" && MSYS2_ARG_CONV_EXCL='*' openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=127.0.0.1 \
    -keyout restapi.key -out restapi.crt >/dev/null 2>&1 && chmod 600 restapi.key)
  psql -c "ALTER SYSTEM SET pg_restapi.ssl_cert_file = 'restapi.crt'" \
       -c "ALTER SYSTEM SET pg_restapi.ssl_key_file = 'restapi.key'" \
       -c "ALTER SYSTEM SET pg_restapi.ssl = on" \
       -c "SELECT pg_reload_conf()" >/dev/null
  code=000
  for i in $(seq 1 20); do
    code=$("$CURL" -sk -o /dev/null -w '%{http_code}' "https://127.0.0.1:$HTTP/storage/v1/object/public/pub/a.png" || true)
    [ "$code" = 200 ] && break
    sleep 1
  done
  [ "$code" = 200 ] || { echo "HTTPS download: $code"; exit 1; }
  "$CURL" -sk -o "$T/tls.png" "https://127.0.0.1:$HTTP/storage/v1/object/public/pub/a.png"
  [ "$(base64 < "$T/tls.png")" = "$(base64 < "$T/a.png")" ] || { echo "HTTPS download differs"; exit 1; }
  psql -c "ALTER SYSTEM RESET pg_restapi.ssl" -c "SELECT pg_reload_conf()" >/dev/null
  echo "pg_restapi TLS: ok"
else
  echo "openssl command not found: skipping the TLS check"
fi
echo "backend smoke: ok"
