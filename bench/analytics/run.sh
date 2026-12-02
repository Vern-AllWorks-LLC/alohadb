#!/bin/bash
# The public 43-query web-analytics ("hits") benchmark: heap vs pg_columnar.
#
#   run.sh [options]
#     --source FILE|URL   hits.tsv, hits.tsv.gz or an http(s) URL of hits.tsv.gz
#                         (default: the public dataset URL; streamed, never
#                         stored, when --rows is set)
#     --rows N            load only the first N rows (default 1000000; 0 = all)
#     --engines LIST      comma list of heap,columnar (default both)
#     --pk                add the benchmark's primary key to both tables
#     --tries N           runs per query (default 3; the first one is cold)
#     --no-cold           do not restart/evict before each query
#     --timeout SEC       per-statement timeout (default 600)
#     --out DIR           results directory (default ./results)
#     --defs DIR          use create.sql + queries.sql from DIR instead of
#                         downloading them (see below)
#
# Environment (see ../common/cluster.sh): BENCH_BIN, BENCH_DATA, BENCH_PORT.
# The script creates the cluster if BENCH_DATA does not exist yet, with
# postgresql.bench.conf appended; run it as the (non-root) cluster owner.
#
# The table definition and the 43 queries are not part of this repository:
# they belong to the public benchmark's repository and are licensed
# CC BY-NC-SA 4.0 there.  They are downloaded from a pinned commit of that
# repository (its PostgreSQL variant, no indexes) and checked against the
# SHA-256 sums below.  For pg_columnar the same table is switched to the
# columnar access method before loading.
#
# Cold run = server restart (empties shared_buffers) + posix_fadvise
# DONTNEED on every file of the data directory (drops this cluster's pages
# from the OS page cache without touching other processes' cache), then the
# query is run --tries times in one session: run 1 is cold, the rest hot.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
SOURCE=https://datasets.clickhouse.com/hits_compatible/hits.tsv.gz
ROWS=1000000 ENGINES=heap,columnar PK=0 TRIES=3 COLD=1 TIMEOUT=600 OUT=$here/results DEFS=
DEFS_COMMIT=fa8a8ca740d67ec4ccfc56793ac74e0215faa938
DEFS_URL=https://raw.githubusercontent.com/ClickHouse/ClickBench/$DEFS_COMMIT/postgresql
DEFS_SHA256="42d28575fd59fb4ae5d556683323c17937daaae8ff800e9089ddaaf91d1b2be7  create.sql
a7d6673357348ee9680443216b6f26f30d1dce9f313b419d38502417b2c2a219  queries.sql"
while [ $# -gt 0 ]; do
  case $1 in
    --source) SOURCE=$2; shift ;;
    --rows) ROWS=$2; shift ;;
    --engines) ENGINES=$2; shift ;;
    --pk) PK=1 ;;
    --tries) TRIES=$2; shift ;;
    --no-cold) COLD=0 ;;
    --timeout) TIMEOUT=$2; shift ;;
    --out) OUT=$2; shift ;;
    --defs) DEFS=$2; shift ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
  shift
done
: "${BENCH_DATA:?set BENCH_DATA}"
export BENCH_BIN=${BENCH_BIN:-$(pg_config --bindir)} BENCH_PORT=${BENCH_PORT:-55960}
export BENCH_CONF=$here/postgresql.bench.conf
CL="$here/../common/cluster.sh"
PSQL=("$BENCH_BIN/psql" -X -q -v ON_ERROR_STOP=1 -h "${BENCH_SOCK:-/tmp}" -p "$BENCH_PORT" -U postgres)
mkdir -p "$OUT"

if [ -z "$DEFS" ]; then
  DEFS=$here/.defs
  mkdir -p "$DEFS"
  for f in create.sql queries.sql; do
    [ -s "$DEFS/$f" ] || curl -sfL -o "$DEFS/$f" "$DEFS_URL/$f"
  done
  (cd "$DEFS" && sha256sum -c --quiet <<< "$DEFS_SHA256") || { echo "checksum mismatch in $DEFS" >&2; exit 1; }
fi

[ -e "$BENCH_DATA/PG_VERSION" ] || "$CL" init
"$CL" start 2>/dev/null || true

evict() {	# drop the cluster's files from the OS page cache
  python3 -I - "$BENCH_DATA" <<'PY'
import os, sys
for root, _, files in os.walk(sys.argv[1]):
    for f in files:
        try:
            fd = os.open(os.path.join(root, f), os.O_RDONLY)
        except OSError:
            continue
        try:
            os.fsync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        except OSError:
            pass
        finally:
            os.close(fd)
PY
}

source_rows() {	# stream the first $ROWS rows of the source to stdout
  local lim=cat
  [ "$ROWS" -gt 0 ] && lim="head -n $ROWS"
  case $SOURCE in
    http://*|https://*) curl -sfL "$SOURCE" | gzip -dc 2>/dev/null | $lim ;;
    *.gz) gzip -dc "$SOURCE" 2>/dev/null | $lim ;;
    *) $lim "$SOURCE" ;;
  esac
}

now() { date +%s.%N; }
machine="$(nproc) vCPU, $(awk '/MemTotal/ {printf "%.1f GiB RAM", $2/1048576}' /proc/meminfo), $(uname -m)"
version=$("${PSQL[@]}" -At -c "SHOW server_version")

IFS=, read -ra engines <<< "$ENGINES"
for eng in "${engines[@]}"; do
  db=hits_$eng
  echo "== $eng: loading $( [ "$ROWS" -gt 0 ] && echo "$ROWS rows" || echo "all rows" )" >&2
  "${PSQL[@]}" -c "DROP DATABASE IF EXISTS $db" -c "CREATE DATABASE $db"
  [ "$eng" = columnar ] && "${PSQL[@]}" -d $db -c "CREATE EXTENSION pg_columnar"
  "${PSQL[@]}" -d $db -f "$DEFS/create.sql"
  [ "$eng" = columnar ] && "${PSQL[@]}" -d $db -c "ALTER TABLE hits SET ACCESS METHOD columnar"
  [ "$PK" = 1 ] && "${PSQL[@]}" -d $db -c \
      "ALTER TABLE hits ADD PRIMARY KEY (CounterID, EventDate, UserID, EventTime, WatchID)"
  t0=$(now)
  source_rows | "${PSQL[@]}" -d $db -c "\\copy hits FROM STDIN"
  t1=$(now)
  "${PSQL[@]}" -d $db -c "VACUUM (ANALYZE) hits"
  t2=$(now)
  read -r nrows size dbsize < <("${PSQL[@]}" -d $db -At -F' ' -c \
      "SELECT count(*), pg_total_relation_size('hits'), pg_database_size(current_database()) FROM hits")
  extra='{}'
  [ "$eng" = columnar ] && extra=$("${PSQL[@]}" -d $db -At -c \
      "SELECT row_to_json(i) FROM pg_columnar_info('hits') i" 2>/dev/null || echo '{}')
  load=$(echo "$t1 - $t0" | bc) vac=$(echo "$t2 - $t1" | bc)
  echo "   rows=$nrows load=${load}s vacuum_analyze=${vac}s size=$size" >&2

  res="$OUT/$eng.tsv"; : > "$res"
  la0=$(cut -d' ' -f1-3 /proc/loadavg)	# other load on the machine skews the timings: record it
  qn=0
  while IFS= read -r q; do
    qn=$((qn + 1))
    if [ $COLD = 1 ]; then "$CL" restart; evict; fi
    args=(-c "SET statement_timeout = '${TIMEOUT}s'" -c '\timing on' -c '\o /dev/null')
    for _ in $(seq "$TRIES"); do args+=(-c "$q"); done
    times=$("${PSQL[@]}" -d $db "${args[@]}" 2>&1 | grep -oP '^Time: \K[0-9.]+' | tr '\n' ' ' || true)
    n=$(wc -w <<< "$times")
    while [ "$n" -lt "$TRIES" ]; do times+="null "; n=$((n + 1)); done   # error/timeout
    echo -e "$qn\t$times" >> "$res"
    printf '   Q%-2d %s\n' $qn "$times" >&2
  done < <(tr -d '\r' < "$DEFS/queries.sql" | grep -v '^[[:space:]]*$')
  la1=$(cut -d' ' -f1-3 /proc/loadavg)

  python3 -I - "$res" "$OUT/$eng.json" "$eng" "$nrows" "$load" "$vac" "$size" "$dbsize" \
      "$machine" "$version" "$COLD" "$PK" "$extra" "$la0" "$la1" <<'PY'
import json, sys, datetime
res, out, eng, nrows, load, vac, size, dbsize, machine, version, cold, pk, extra, la0, la1 = sys.argv[1:]
result = []
for line in open(res):
    _, times = line.rstrip('\n').split('\t')
    result.append([None if t == 'null' else round(float(t) / 1000, 4) for t in times.split()])
json.dump({'system': f'AlohaDB {version} ({"pg_columnar" if eng == "columnar" else "heap"})',
           'date': datetime.date.today().isoformat(), 'machine': machine,
           'rows': int(nrows), 'primary_key': pk == '1', 'cold_runs': cold == '1',
           'loadavg_before': la0, 'loadavg_after': la1,
           'load_time': round(float(load), 2), 'vacuum_analyze_time': round(float(vac), 2),
           'data_size': int(size), 'database_size': int(dbsize),
           'columnar_info': json.loads(extra) if extra.startswith('{') else None,
           'result': result}, open(out, 'w'), indent=1)
PY
  echo "   -> $OUT/$eng.json" >&2
done
python3 -I "$here/summarize.py" "$OUT" > "$OUT/summary.md"
echo "summary: $OUT/summary.md" >&2
