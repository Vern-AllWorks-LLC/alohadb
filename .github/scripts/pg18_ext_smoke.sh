#!/bin/bash
# Loads real PostgreSQL 18 extension builds (from apt.postgresql.org) into
# AlohaDB with extension_abi_compat = 'pg18', packaged with pg_install --pack.
#   pg18_ext_smoke.sh <bindir> <workdir>
# Needs postgresql-18-ip4r, postgresql-18-semver and postgresql-18-hypopg
# installed (Debian/Ubuntu layout).  Changes the installation in <bindir>:
# run it against a scratch copy only.
set -euo pipefail
B=$1 W=$2
PORT=55960
export PGHOST=127.0.0.1 PGPORT=$PORT PGDATABASE=postgres PGUSER=ci
SRC_SHARE=/usr/share/postgresql/18/extension
SRC_LIB=/usr/lib/postgresql/18/lib

rm -rf "$W" && mkdir -p "$W"
"$B/initdb" -D "$W/data" -A trust -U ci --no-instructions >/dev/null
"$B/pg_ctl" -D "$W/data" -l "$W/server.log" -w \
  -o "-p $PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories= -c extension_abi_compat=pg18" start >/dev/null
trap '"$B/pg_ctl" -D "$W/data" -m fast stop >/dev/null 2>&1 || true' EXIT

pack() {  # pack NAME LIBNAME
  local d="$W/pkg-$1"
  mkdir -p "$d/extension" "$d/lib"
  cp "$SRC_SHARE/$1".control "$SRC_SHARE/$1"--*.sql "$d/extension/"
  cp "$SRC_LIB/$2.so" "$d/lib/"
  "$B/pg_install" --pack "$d" --abi postgresql-18 -o "$W/$1.zip"
  "$B/pg_install" "$W/$1.zip"
}
check() {  # check DESCRIPTION SQL EXPECTED
  local got
  got=$("$B/psql" -X -At -q -v ON_ERROR_STOP=1 -c "$2" 2>&1) || { echo "FAIL $1: $got"; tail -20 "$W/server.log"; exit 1; }
  [ "$got" = "$3" ] || { echo "FAIL $1: expected [$3], got [$got]"; exit 1; }
  echo "ok - $1"
}

pack ip4r ip4r
pack semver semver
pack hypopg hypopg
check "ip4r (types and GiST opclass)" \
  "CREATE EXTENSION ip4r; CREATE TABLE ips (r ip4r); INSERT INTO ips SELECT ('10.0.' || g || '.0/24')::ip4r FROM generate_series(0, 200) g; CREATE INDEX ON ips USING gist (r); SET enable_seqscan = off; SELECT count(*) FROM ips WHERE r >>= '10.0.7.9'" 1
check "semver (types and btree opclass)" \
  "CREATE EXTENSION semver; SELECT max(v)::text FROM (VALUES ('1.2.3'::semver), ('1.10.0'), ('1.9.9-beta')) t(v)" 1.10.0
"$B/psql" -X -At -q -v ON_ERROR_STOP=1 -c "CREATE EXTENSION hypopg" \
  -c "CREATE TABLE hp AS SELECT g AS id FROM generate_series(1, 100000) g" -c "ANALYZE hp" >/dev/null
# hypothetical indexes live in the session: create and use one in the same psql run
out=$("$B/psql" -X -At -q -v ON_ERROR_STOP=1 -c "SELECT count(*) FROM hypopg_create_index('CREATE INDEX ON hp (id)')" \
  -c "EXPLAIN SELECT * FROM hp WHERE id = 5" 2>&1) || { echo "FAIL hypopg: $out"; tail -20 "$W/server.log"; exit 1; }
grep -q 'Index.*Scan using "\?<[0-9]*>btree_hp_id'  <<<"$out" ||
  { echo "FAIL hypopg: the planner did not use the hypothetical index"; echo "$out"; exit 1; }
echo "ok - hypopg's hypothetical index is used by the planner"
echo "PostgreSQL 18 extensions: ok"
