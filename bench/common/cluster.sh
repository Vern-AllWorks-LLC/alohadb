#!/bin/bash
# Private, throw-away AlohaDB cluster for the benchmarks.
#
#   cluster.sh init|start|stop|restart|status|destroy
#
# Environment:
#   BENCH_BIN   directory holding initdb/pg_ctl/postgres (default: the
#               directory of `pg_config --bindir`)
#   BENCH_DATA  data directory (required)
#   BENCH_PORT  port (default 55960); the socket goes to BENCH_SOCK (/tmp)
#   BENCH_CONF  optional file appended to postgresql.conf at init
#
# Must run as a non-root user (initdb refuses root).  The cluster listens on
# 127.0.0.1 and the Unix socket only, trust authentication.
set -euo pipefail
cmd=${1:?usage: cluster.sh init|start|stop|restart|status|destroy}
BENCH_BIN=${BENCH_BIN:-$(pg_config --bindir)}
: "${BENCH_DATA:?set BENCH_DATA}"
BENCH_PORT=${BENCH_PORT:-55960}
BENCH_SOCK=${BENCH_SOCK:-/tmp}
LOG="$BENCH_DATA.log"

case $cmd in
init)
  [ -e "$BENCH_DATA/PG_VERSION" ] && { echo "cluster exists: $BENCH_DATA"; exit 0; }
  "$BENCH_BIN/initdb" -D "$BENCH_DATA" -U postgres -A trust -E UTF8 --locale=C.UTF-8 >/dev/null
  cat >> "$BENCH_DATA/postgresql.conf" <<CONF

# --- benchmark cluster ---
port = $BENCH_PORT
listen_addresses = '127.0.0.1'
unix_socket_directories = '$BENCH_SOCK'
logging_collector = off
CONF
  if [ -n "${BENCH_CONF:-}" ]; then
    { echo; echo "# --- from $BENCH_CONF ---"; cat "$BENCH_CONF"; } >> "$BENCH_DATA/postgresql.conf"
  fi
  echo "initialized $BENCH_DATA (port $BENCH_PORT)"
  ;;
start)   "$BENCH_BIN/pg_ctl" -D "$BENCH_DATA" -l "$LOG" -w -t 120 start >/dev/null ;;
stop)    "$BENCH_BIN/pg_ctl" -D "$BENCH_DATA" -m fast -w -t 120 stop >/dev/null || true ;;
restart) "$BENCH_BIN/pg_ctl" -D "$BENCH_DATA" -l "$LOG" -m fast -w -t 120 restart >/dev/null ;;
status)  "$BENCH_BIN/pg_ctl" -D "$BENCH_DATA" status ;;
destroy)
  "$BENCH_BIN/pg_ctl" -D "$BENCH_DATA" -m immediate -w stop >/dev/null 2>&1 || true
  rm -rf "$BENCH_DATA" "$LOG"
  ;;
*) echo "unknown command: $cmd" >&2; exit 2 ;;
esac
