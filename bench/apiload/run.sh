#!/bin/bash
# HTTP load test of the pg_restapi server: /rest/v1 reads and writes, /rpc,
# /auth/v1 password sign-in, each with and without keep-alive.
#
#   run.sh [--http-port P] [--users N] [--out DIR] [-- loadgen.py options]
#
# Environment (see ../common/cluster.sh): BENCH_BIN, BENCH_DATA, BENCH_PORT.
# Creates the cluster if BENCH_DATA does not exist yet (postgresql.bench.conf
# appended, pg_restapi on --http-port), loads setup.sql, signs up N users,
# writes keys.json and runs loadgen.py (default: 6 scenarios x keep-alive
# on/off x concurrency 1,4,16,64 (sign-in: 1,4,16) x (0.5 + 4 + 1) s = about 4 minutes).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
HTTP=55963 USERS=20 OUT=$here/results
while [ $# -gt 0 ]; do
  case $1 in
    --http-port) HTTP=$2; shift ;;
    --users) USERS=$2; shift ;;
    --out) OUT=$2; shift ;;
    --) shift; break ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
  shift
done
: "${BENCH_DATA:?set BENCH_DATA}"
export BENCH_BIN=${BENCH_BIN:-$(pg_config --bindir)} BENCH_PORT=${BENCH_PORT:-55962}
CL="$here/../common/cluster.sh"
PSQL=("$BENCH_BIN/psql" -X -q -v ON_ERROR_STOP=1 -h "${BENCH_SOCK:-/tmp}" -p "$BENCH_PORT" -U postgres -d postgres)
URL=http://127.0.0.1:$HTTP
mkdir -p "$OUT"

if [ ! -e "$BENCH_DATA/PG_VERSION" ]; then
  conf=$(mktemp); { cat "$here/postgresql.bench.conf"; echo "pg_restapi.port = $HTTP"; } > "$conf"
  BENCH_CONF=$conf "$CL" init; rm -f "$conf"
fi
"$CL" start 2>/dev/null || true
"${PSQL[@]}" -f "$here/setup.sql" >/dev/null
for _ in $(seq 50); do curl -sf "$URL/auth/v1/health" >/dev/null && break; sleep 0.2; done

anon=$("${PSQL[@]}" -At -c "SELECT auth.sign_api_key('anon')")
"${PSQL[@]}" -c "DELETE FROM pg_restapi_api_keys WHERE name = 'bench'" 2>/dev/null || true
apikey=$("${PSQL[@]}" -At -c "SELECT pg_restapi_create_key('bench', 'bench_rpc')")

# sign up the test users (bcrypt cost 10, as in production)
users='['
for i in $(seq "$USERS"); do
  email="bench$i@example.com" pw="bench-password-$i"
  curl -sf -o /dev/null -X POST "$URL/auth/v1/signup" -H "apikey: $anon" -H 'Content-Type: application/json' \
       -d "{\"email\":\"$email\",\"password\":\"$pw\"}" || true
  users+="{\"email\":\"$email\",\"password\":\"$pw\"},"
done
users="${users%,}]"
token=$(curl -sf -X POST "$URL/auth/v1/token?grant_type=password" -H "apikey: $anon" \
        -H 'Content-Type: application/json' -d '{"email":"bench1@example.com","password":"bench-password-1"}' |
        python3 -I -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
keys=$(mktemp)
printf '{"anon": "%s", "api_key": "%s", "user_token": "%s", "users": %s}\n' "$anon" "$apikey" "$token" "$users" > "$keys"

# smoke-check every endpoint once before the timed runs
check() { code=$(curl -s -o /dev/null -w '%{http_code}' "$@"); echo "  $code ${*: -1}" >&2; }
check -H "apikey: $anon" "$URL/rest/v1/items?id=eq.1"
check -X POST -H "apikey: $anon" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -H 'Prefer: return=minimal' -d '{"kind":"smoke"}' "$URL/rest/v1/events"
check -X POST -H "Authorization: Bearer $apikey" -H 'Content-Type: application/json' -d '{"item_id":1}' "$URL/rpc/bench_lookup"
check -X POST -H "apikey: $anon" -H 'Content-Type: application/json' -d '{"item_id":1}' "$URL/rest/v1/rpc/bench_lookup"

pid=$(head -1 "$BENCH_DATA/postmaster.pid")
python3 -I "$here/loadgen.py" --url "$URL" --keys "$keys" --server-pid "$pid" --out "$OUT/apiload.json" "$@" >/dev/null
rm -f "$keys"
"${PSQL[@]}" -At -c "SELECT 'events written: ' || count(*) FROM public.events" >&2
python3 -I "$here/summarize.py" "$OUT/apiload.json" > "$OUT/summary.md"
echo "summary: $OUT/summary.md" >&2
