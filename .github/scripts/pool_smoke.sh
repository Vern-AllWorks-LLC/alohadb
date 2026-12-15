#!/bin/bash
# Smoke test of the pg_pool connection proxy in a release package.
#   pool_smoke.sh <bindir> <workdir> <port>
# Starts its own server (port <port>, pooler on <port>+1) with pg_pool in
# shared_preload_libraries and checks, through the pooler over TCP:
# SCRAM logins with and without TLS, wrong passwords, settings kept per
# client in transaction pooling, and pgbench with more clients than server
# connections (prepared statements pin a client to its server connection).  OPENSSL, if set, names the openssl
# command used to make a test certificate (OPENSSL_LIBDIR, if set, goes on
# its LD_LIBRARY_PATH); without it TLS is not tested.
set -euo pipefail
B=$1 W=$2 P=$3
PP=$((P + 1))
D="$W/pooldata"
rm -rf "$D"
mkdir -p "$W"
echo cipass > "$W/pw.txt"
"$B/initdb" -D "$D" -U ci -A scram-sha-256 --pwfile="$W/pw.txt" --no-instructions >/dev/null
cat >> "$D/postgresql.conf" <<EOF
port = $P
listen_addresses = '127.0.0.1'
shared_preload_libraries = 'pg_pool'
pg_pool.port = $PP
pg_pool.size = 2
EOF
TLS=0
if [ -n "${OPENSSL:-}" ]; then
  (cd "$D" && LD_LIBRARY_PATH="${OPENSSL_LIBDIR:-}${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" MSYS2_ARG_CONV_EXCL='*' "$OPENSSL" req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
     -nodes -days 2 -subj /CN=127.0.0.1 -keyout server.key -out server.crt 2>/dev/null) && {
    chmod 600 "$D/server.key"; echo "ssl = on" >> "$D/postgresql.conf"; TLS=1; }
fi
"$B/pg_ctl" -D "$D" -l "$W/pool.log" -w start >/dev/null || { cat "$W/pool.log"; exit 1; }
trap '"$B/pg_ctl" -D "$D" -m fast -w stop >/dev/null 2>&1 || true' EXIT
export PGPASSWORD=cipass PGHOST=127.0.0.1 PGCONNECT_TIMEOUT=10
q() { "$B/psql" -X -At -p "$P" -U ci -d postgres -v ON_ERROR_STOP=1 "$@"; }
q -c "CREATE ROLE app LOGIN PASSWORD 'apppass'" -c "CREATE DATABASE appdb OWNER app" >/dev/null
q -c "CREATE EXTENSION pg_pool" >/dev/null
for i in $(seq 1 20); do [ "$(q -c "SELECT setting_value FROM pool_settings() WHERE setting_name='running'")" = true ] && break; sleep 0.5; done

pq() { PGPASSWORD=apppass "$B/psql" -X -At "host=127.0.0.1 port=$PP user=app dbname=appdb $1" -v ON_ERROR_STOP=1 "${@:2}"; }

[ "$(pq sslmode=disable -c 'SELECT current_user')" = app ] || { echo "pg_pool: SCRAM login failed"; cat "$W/pool.log"; exit 1; }
echo "pg_pool: SCRAM login: ok"
if PGPASSWORD=wrong "$B/psql" -X -At "host=127.0.0.1 port=$PP user=app dbname=appdb sslmode=disable" -c 'SELECT 1' >/dev/null 2>&1; then
  echo "pg_pool: a wrong password was accepted"; exit 1
fi
echo "pg_pool: wrong password refused: ok"
if [ "$TLS" = 1 ]; then
  [ "$(pq 'sslmode=require channel_binding=require' -c 'SELECT 1')" = 1 ] || { echo "pg_pool: TLS login failed"; exit 1; }
  echo "pg_pool: TLS with channel binding: ok"
fi

# settings stay with their client while server connections are shared
out=$(pq sslmode=disable -c "SET TimeZone = 'Asia/Tokyo'" -c "SELECT 1" -c "SHOW TimeZone")
[ "$(echo "$out" | tail -1)" = Asia/Tokyo ] || { echo "pg_pool: TimeZone not kept: $out"; exit 1; }
[ "$(pq sslmode=disable -c 'SHOW TimeZone')" != Asia/Tokyo ] || { echo "pg_pool: TimeZone leaked to another client"; exit 1; }
echo "pg_pool: per-client settings: ok"

# 6 clients on 2 server connections, then clients pinned by prepared statements
PGPASSWORD=apppass "$B/pgbench" -i -q -s 1 -h 127.0.0.1 -p "$P" -U app appdb >/dev/null 2>&1
for mode in extended prepared; do
  PGPASSWORD=apppass "$B/pgbench" -n -M $mode -c 6 -j 6 -t 50 -h 127.0.0.1 -p "$PP" -U app appdb > "$W/pgbench.out" 2>&1 \
    || { cat "$W/pgbench.out"; cat "$W/pool.log"; exit 1; }
  grep -q 'number of failed transactions: 0' "$W/pgbench.out" || { cat "$W/pgbench.out"; exit 1; }
done
ok=$(PGPASSWORD=apppass "$B/psql" -X -At -h 127.0.0.1 -p "$P" -U app -d appdb -c \
  "SELECT (SELECT sum(abalance) FROM pgbench_accounts) = (SELECT sum(delta) FROM pgbench_history) AND (SELECT count(*) FROM pgbench_history) = 600")
[ "$ok" = t ] || { echo "pg_pool: pgbench results are inconsistent"; exit 1; }
echo "pg_pool: 6 clients on 2 server connections (extended and prepared): ok"
sleep 2	# statistics are published once a second
q -c "SELECT pool_name, total_served > 0 FROM pool_status()" | grep -q '^appdb/app|t$' || { echo "pg_pool: pool_status() shows no traffic"; exit 1; }
echo "pg_pool: pool_status: ok"
