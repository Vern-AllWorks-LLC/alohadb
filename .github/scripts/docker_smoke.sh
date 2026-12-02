#!/bin/bash
# Smoke test of the AlohaDB container image (docker/Dockerfile).
#   docker_smoke.sh <image>
# Starts the image with the HTTP API enabled and checks: initialization,
# SQL over TCP with the password, PL/Python on the bundled runtime, a REST
# call with the generated anon key, an auth sign-up and the session it
# returns, a storage bucket, and a restart on the existing data volume.
# CONTAINER names the container tool (default docker; podman works too).
set -euo pipefail
IMAGE=$1
CT=${CONTAINER:-docker}
NAME=alohadb-smoke-$$
VOLUME=$NAME-data
SQL_PORT=${SQL_PORT:-55432}
API_PORT=${API_PORT:-58432}
API=http://127.0.0.1:$API_PORT

cleanup() {
  status=$?
  if [ $status -ne 0 ]; then
    echo "---- container log"
    $CT logs "$NAME" 2>&1 | tail -n 200 || true
  fi
  $CT rm -f "$NAME" >/dev/null 2>&1 || true
  $CT volume rm -f "$VOLUME" >/dev/null 2>&1 || true
  exit $status
}
trap cleanup EXIT

start() {
  $CT run -d --name "$NAME" -v "$VOLUME:/var/lib/alohadb/data" \
    -p "127.0.0.1:$SQL_PORT:5432" -p "127.0.0.1:$API_PORT:8432" \
    -e ALOHADB_PASSWORD=smoke-password -e ALOHADB_DB=app \
    -e ALOHADB_AUTH=on -e ALOHADB_STORAGE=on -e ALOHADB_REALTIME=on \
    -e ALOHADB_PUBLIC_API_GRANTS=on -e ALOHADB_AUTH_AUTOCONFIRM=on \
    -e ALOHADB_JWT_SECRET=smoke-test-jwt-secret-0123456789abcdefghij \
    -e ALOHADB_API_EXTERNAL_URL="$API" \
    "$IMAGE" >/dev/null
}

wait_healthy() {
  for _ in $(seq 1 120); do
    s=$($CT inspect -f '{{.State.Health.Status}}' "$NAME" 2>/dev/null || echo missing)
    [ "$s" = healthy ] && break
    [ "$($CT inspect -f '{{.State.Running}}' "$NAME")" = true ] || { echo "container exited"; exit 1; }
    sleep 2
  done
  [ "$s" = healthy ] || { echo "container not healthy: $s"; exit 1; }
  # the HTTP worker starts with the server; give it a moment
  for _ in $(seq 1 30); do
    curl -s -o /dev/null "$API/rest/v1/" && return 0
    sleep 1
  done
  echo "HTTP API not reachable"; exit 1
}

sql() {
  $CT exec -e PGPASSWORD=smoke-password "$NAME" \
    psql -X -At -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -d app "$@"
}

start
wait_healthy

echo "== SQL over TCP with the password"
sql -c "SELECT version()"
[ "$(sql -c "SHOW wal_level")" = logical ]
sql -c "CREATE EXTENSION pg_python CASCADE" \
    -c "SELECT python_eval('import sys, ssl, sqlite3; return sys.version.split()[0]')"
if $CT exec -e PGPASSWORD=wrong "$NAME" psql -X -h 127.0.0.1 -U postgres -d app -c "SELECT 1" >/dev/null 2>&1; then
  echo "a wrong password was accepted"; exit 1
fi

echo "== REST call with the anon key"
# shellcheck disable=SC1090
eval "$($CT exec "$NAME" cat /var/lib/alohadb/data/api-keys.env | grep '^ALOHADB_')"
[ -n "${ALOHADB_ANON_KEY:-}" ] && [ -n "${ALOHADB_SERVICE_ROLE_KEY:-}" ] || { echo "no API keys"; exit 1; }
sql -c "CREATE TABLE todos (id serial PRIMARY KEY, title text NOT NULL)" \
    -c "INSERT INTO todos (title) VALUES ('from sql')" >/dev/null
r=$(curl -sf -H "apikey: $ALOHADB_ANON_KEY" "$API/rest/v1/todos?select=id,title")
echo "$r"
[ "$r" = '[{"id":1,"title":"from sql"}]' ] || { echo "unexpected REST answer"; exit 1; }
curl -sf -o /dev/null -H "apikey: $ALOHADB_ANON_KEY" -H 'Content-Type: application/json' \
  -d '{"title": "from rest"}' "$API/rest/v1/todos"
[ "$(sql -c "SELECT count(*) FROM todos")" = 2 ]

echo "== auth sign-up"
r=$(curl -sf -H "apikey: $ALOHADB_ANON_KEY" -H 'Content-Type: application/json' \
  -d '{"email": "smoke@example.com", "password": "correct horse battery"}' "$API/auth/v1/signup")
token=$(echo "$r" | python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])')
r=$(curl -sf -H "apikey: $ALOHADB_ANON_KEY" -H "Authorization: Bearer $token" "$API/auth/v1/user")
echo "$r" | python3 -c 'import json, sys; u = json.load(sys.stdin); assert u["email"] == "smoke@example.com", u; print("user", u["id"])'
[ "$(sql -c "SELECT count(*) FROM auth.users")" = 1 ]

echo "== storage bucket"
curl -sf -o /dev/null -H "apikey: $ALOHADB_SERVICE_ROLE_KEY" -H "Authorization: Bearer $ALOHADB_SERVICE_ROLE_KEY" \
  -H 'Content-Type: application/json' -d '{"id": "smoke", "name": "smoke", "public": true}' "$API/storage/v1/bucket"
printf 'hello' | curl -sf -o /dev/null -H "apikey: $ALOHADB_SERVICE_ROLE_KEY" \
  -H "Authorization: Bearer $ALOHADB_SERVICE_ROLE_KEY" -H 'Content-Type: text/plain' \
  --data-binary @- "$API/storage/v1/object/smoke/hello.txt"
[ "$(curl -sf "$API/storage/v1/object/public/smoke/hello.txt")" = hello ]

echo "== restart on the existing volume"
$CT restart "$NAME" >/dev/null
wait_healthy
[ "$(sql -c "SELECT count(*) FROM todos")" = 2 ]
[ "$(curl -sf -H "apikey: $ALOHADB_ANON_KEY" "$API/rest/v1/todos?select=title&id=eq.2")" = '[{"title":"from rest"}]' ]
[ "$($CT exec "$NAME" id -u)" != 0 ] || { echo "the container runs as root"; exit 1; }

echo "container smoke test: ok"
