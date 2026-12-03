#!/bin/bash
# Remote reads of pg_parquetio (HTTP(S) range requests, S3 with SigV4)
# against local fakes:
#
#   test_remote.sh <port> [<moto-venv> <moto-port>]
#
# <port>: free port for fake_server.py (plain HTTP + S3-compatible API that
# verifies AWS Signature V4 itself and counts requests and bytes).
# <moto-venv>: optional python venv with moto's server
# (python3 -m venv v && v/bin/pip install "moto[server]"); the S3 checks are
# then repeated against moto_server with request authentication on.
#
# Connects with psql's usual environment (PGHOST, PGPORT, PGUSER, PGDATABASE)
# as a superuser.  SERVER_LOG may name the server's log file: it is checked
# for the secret access key.  Prints ok/FAIL lines; exit status 1 on failure.
set -u
PORT=$1 VENV=${2:-} MOTO_PORT=${3:-}
DIR=$(cd "$(dirname "$0")" && pwd)
ROOT=$(mktemp -d /tmp/pq_remote.XXXXXX)
chmod 777 "$ROOT"
EP=http://127.0.0.1:$PORT
AK=AKIDPQTEST SK=pq-secret-$$-key
export PGOPTIONS="-c client_min_messages=warning -c pg_parquetio.allowed_paths=$ROOT -c pg_parquetio.allowed_urls=$EP/"
fail=0 n=0
ok() { n=$((n + 1)); echo "ok   - $1"; }
bad() { n=$((n + 1)); echo "FAIL - $1"; fail=1; }
check() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1 (got '$2', want '$3')"; fi; }
q() { psql -X -At -q -v ON_ERROR_STOP=1 -c "$1" 2>&1; }
stats() { curl -s "$EP/__stats"; }
jget() { python3 -I -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

python3 -I "$DIR/fake_server.py" "$PORT" "$ROOT" --access-key "$AK" --secret-key "$SK" &
FAKE=$!
MOTO=
cleanup() {
  kill $FAKE $MOTO 2>/dev/null
  q "DROP SERVER IF EXISTS pq_http CASCADE; DROP SERVER IF EXISTS pq_s3 CASCADE;
     DROP SERVER IF EXISTS pq_moto CASCADE" >/dev/null
  rm -rf "$ROOT"
}
trap cleanup EXIT
for _ in $(seq 50); do curl -s "$EP/__stats" >/dev/null && break; sleep 0.1; done

# ---------------------------------------------------------------- data
mkdir -p "$ROOT/web" "$ROOT/bkt/hive/k=1" "$ROOT/bkt/hive/k=2" "$ROOT/bkt/hive/k=3" "$ROOT/bkt/odd dir"
chmod -R 777 "$ROOT"
q "CREATE EXTENSION IF NOT EXISTS pg_parquetio" >/dev/null
q "SELECT write_parquet('SELECT g AS id, g % 10 AS k, md5(g::text) AS h FROM generate_series(1, 200000) g',
                        '$ROOT/web/big.parquet', 'zstd', 20000, 2000)" >/dev/null
cp "$ROOT/web/big.parquet" "$ROOT/bkt/big.parquet"
cp "$ROOT/web/big.parquet" "$ROOT/bkt/odd dir/b+c=d.parquet"
for k in 1 2 3; do
  q "SELECT write_parquet('SELECT g AS id, ''v'' || g AS v FROM generate_series($k * 100, $k * 100 + 9) g',
                          '$ROOT/bkt/hive/k=$k/part.parquet')" >/dev/null
done
size=$(stat -c %s "$ROOT/web/big.parquet")
want=$(q "SELECT count(*) || ' ' || sum(id) FROM read_parquet_typed('$ROOT/web/big.parquet') t(id int, k int) WHERE k = 3 AND id < 50000")

# ---------------------------------------------------------------- HTTP
q "CREATE SERVER pq_http FOREIGN DATA WRAPPER parquetio;
   CREATE FOREIGN TABLE http_big (id int, k int, h text) SERVER pq_http
     OPTIONS (filename '$EP/http/web/big.parquet')" >/dev/null
curl -s "$EP/__reset" >/dev/null
check "http: full scan" "$(q 'SELECT count(*), sum(id) FROM http_big' | tr '|' ' ')" "200000 20000100000"
check "http: function form" "$(q "SELECT count(*) FROM read_parquet_typed('$EP/http/web/big.parquet') t(h text)")" "200000"
curl -s "$EP/__reset" >/dev/null
check "http: selective query" "$(q 'SELECT count(*) || '"' '"' || sum(id) FROM http_big WHERE k = 3 AND id < 50000')" "$want"
s=$(stats)
bytes=$(echo "$s" | jget "d['bytes']")
reqs=$(echo "$s" | jget "d['requests']")
plain=$(echo "$s" | jget "sum(1 for r in d['ranges'] if not r)")
if [ "$bytes" -lt $((size / 3)) ]; then ok "http: read $bytes of $size bytes in $reqs requests (ranges)"; else bad "http: read $bytes of $size bytes"; fi
check "http: every GET had a Range header" "$plain" "0"
# the footer cache lives in the session: run two statements in one
psql -X -q -o /dev/null <<EOF
SELECT count(*) FROM http_big WHERE k = 3 AND id < 50000;
\\! curl -s "$EP/__reset" >/dev/null
SELECT count(*) FROM http_big WHERE k = 3 AND id < 50000;
EOF
s=$(stats)
check "http: footer cached across statements (one HEAD, no tail read)" \
  "$(echo "$s" | jget "str(d['methods'].count('HEAD')) + ' ' + str(sum(1 for r in d['ranges'] if r and r.startswith('bytes=-')))")" "1 0"
plan=$(q "EXPLAIN (ANALYZE, VERBOSE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM http_big WHERE id BETWEEN 120001 AND 120010")
echo "$plan" | grep -q "Row Groups: 1 read, 9 skipped by statistics" && ok "http: row groups skipped" || bad "http: row groups skipped: $plan"
echo "$plan" | grep -q "Pages Skipped" && ok "http: pages skipped" || bad "http: pages skipped"
curl -s "$EP/__mode?m=norange" >/dev/null
check "http: server without Range support" "$(q 'SELECT count(*) FROM http_big WHERE id BETWEEN 150000 AND 150009')" "10"
curl -s "$EP/__mode?m=redirect" >/dev/null
r=$(q "SELECT count(*) FROM read_parquet_typed('$EP/http/web/other.parquet') t(id int)")
echo "$r" | grep -q "HTTP status 302" && ok "http: redirects are not followed" || bad "http: redirect: $r"
curl -s "$EP/__mode?m=hang" >/dev/null
t0=$(date +%s)
r=$(PGOPTIONS="$PGOPTIONS -c pg_parquetio.remote_timeout=2" q "SELECT count(*) FROM read_parquet_typed('$EP/http/web/new.parquet') t(id int)")
t1=$(date +%s)
if echo "$r" | grep -qi "could not read" && [ $((t1 - t0)) -lt 20 ]; then ok "http: stalled server times out ($((t1 - t0)) s)"; else bad "http: timeout: $r"; fi
curl -s "$EP/__mode?m=normal" >/dev/null
r=$(q "SELECT count(*) FROM read_parquet_typed('http://127.0.0.2:$PORT/http/web/big.parquet') t(id int)")
echo "$r" | grep -q "not in pg_parquetio.allowed_urls" && ok "http: allow-list enforced" || bad "http: allow-list: $r"
r=$(q "SELECT count(*) FROM read_parquet_typed('$EP/http/web/missing.parquet?X-Amz-Signature=topsecret') t(id int)")
echo "$r" | grep -q "HTTP status 404" && ! echo "$r" | grep -q topsecret && ok "http: 404, query string not shown" || bad "http: 404: $r"
check "http: remote_max_mb" "$(PGOPTIONS="$PGOPTIONS -c pg_parquetio.remote_max_mb=1" q 'SELECT count(h) FROM http_big' | grep -c 'more than 1 MB')" "1"

# ---------------------------------------------------------------- S3 (fake)
q "CREATE SERVER pq_s3 FOREIGN DATA WRAPPER parquetio OPTIONS (endpoint '$EP', region 'eu-north-1');
   CREATE USER MAPPING FOR CURRENT_USER SERVER pq_s3 OPTIONS (access_key_id '$AK', secret_access_key '$SK');
   CREATE FOREIGN TABLE s3_big (id int, k int, h text) SERVER pq_s3 OPTIONS (filename 's3://bkt/big.parquet');
   CREATE FOREIGN TABLE s3_hive (id int, v text, k int) SERVER pq_s3 OPTIONS (filename 's3://bkt/hive/');
   CREATE FOREIGN TABLE s3_glob (id int) SERVER pq_s3 OPTIONS (filename 's3://bkt/hive/k=[12]/*.parquet');
   CREATE FOREIGN TABLE s3_odd (id int) SERVER pq_s3 OPTIONS (filename 's3://bkt/odd dir/b+c=d.parquet')" >/dev/null
PGOPTIONS="$PGOPTIONS -c pg_parquetio.allowed_urls=s3://bkt/,$EP/"
check "s3: signed requests (SigV4)" "$(q 'SELECT count(*) || '"' '"' || sum(id) FROM s3_big WHERE k = 3 AND id < 50000')" "$want"
check "s3: listing with pagination + hive partitions" "$(q 'SELECT string_agg(k || '"':'"' || n, '"','"' ORDER BY k) FROM (SELECT k, count(*) n FROM s3_hive GROUP BY k) x')" "1:10,2:10,3:10"
check "s3: partition pruning" "$(q "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT * FROM s3_hive WHERE k = 2" | grep -o 'Files: .*')" "Files: 1 read, 2 pruned"
check "s3: glob" "$(q 'SELECT count(*) FROM s3_glob')" "20"
check "s3: key needing URI encoding" "$(q 'SELECT count(*) FROM s3_odd')" "200000"
check "s3: function form with a server" "$(q "SELECT count(*) FROM read_parquet_typed('s3://bkt/hive/k=3/part.parquet', '{\"server\": \"pq_s3\"}') t(id int)")" "10"
q "ALTER USER MAPPING FOR CURRENT_USER SERVER pq_s3 OPTIONS (SET secret_access_key 'wrong')" >/dev/null
r=$(q 'SELECT count(*) FROM s3_big')
echo "$r" | grep -q "403, SignatureDoesNotMatch" && ok "s3: bad signature refused" || bad "s3: bad signature: $r"
q "ALTER USER MAPPING FOR CURRENT_USER SERVER pq_s3 OPTIONS (SET secret_access_key '$SK')" >/dev/null
r=$(PGOPTIONS="${PGOPTIONS/,$EP\//}" q 'SELECT count(*) FROM s3_big')
echo "$r" | grep -q "not in pg_parquetio.allowed_urls" && ok "s3: endpoint must be allowed too" || bad "s3: endpoint allow-list: $r"
if [ -n "${SERVER_LOG:-}" ]; then
  check "secret key not in the server log" "$(grep -c -- "$SK" "$SERVER_LOG")" "0"
fi

# ---------------------------------------------------------------- S3 (moto)
if [ -n "$VENV" ]; then
  MEP=http://127.0.0.1:$MOTO_PORT
  "$VENV/bin/moto_server" -H 127.0.0.1 -p "$MOTO_PORT" >/dev/null 2>&1 &
  MOTO=$!
  for _ in $(seq 100); do curl -s "$MEP/" >/dev/null && break; sleep 0.1; done
  read -r MAK MSK < <("$VENV/bin/python" "$DIR/../../pg_restapi/s3_fake.py" setup "$MEP" pqbucket)
  S3_AK=$MAK S3_SK=$MSK "$VENV/bin/python" -I - "$MEP" "$ROOT/web/big.parquet" <<'PY'
import os, sys, boto3
c = boto3.client('s3', endpoint_url=sys.argv[1], region_name='us-east-1',
                 aws_access_key_id=os.environ['S3_AK'], aws_secret_access_key=os.environ['S3_SK'])
c.upload_file(sys.argv[2], 'pqbucket', 'data/year=2025/big.parquet')
PY
  PGOPTIONS="$PGOPTIONS -c pg_parquetio.allowed_urls=s3://pqbucket/,$MEP/"
  q "CREATE SERVER pq_moto FOREIGN DATA WRAPPER parquetio OPTIONS (endpoint '$MEP', region 'us-east-1');
     CREATE USER MAPPING FOR CURRENT_USER SERVER pq_moto OPTIONS (access_key_id '$MAK', secret_access_key '$MSK');
     CREATE FOREIGN TABLE moto_big (id int, k int, year int) SERVER pq_moto OPTIONS (filename 's3://pqbucket/data/')" >/dev/null
  check "moto: SigV4 accepted, listing + ranges" "$(q 'SELECT count(*) || '"' '"' || sum(id) FROM moto_big WHERE k = 3 AND id < 50000')" "$want"
  check "moto: partition column" "$(q 'SELECT DISTINCT year FROM moto_big')" "2025"
  q "ALTER USER MAPPING FOR CURRENT_USER SERVER pq_moto OPTIONS (SET secret_access_key 'nope')" >/dev/null
  r=$(q 'SELECT count(*) FROM moto_big')
  echo "$r" | grep -q "HTTP status 403" && ok "moto: wrong secret refused" || bad "moto: wrong secret: $r"
fi

echo "$n checks, $([ $fail = 0 ] && echo all passed || echo FAILURES)"
exit $fail
