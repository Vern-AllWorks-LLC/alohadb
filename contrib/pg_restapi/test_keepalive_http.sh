#!/bin/bash
# End-to-end test of HTTP keep-alive (persistent connections, pipelining,
# idle timeout, request limit, eviction of idle connections).
#
#   test_keepalive_http.sh <http-port>
#
# Needs a running server with pg_restapi (1.2+) preloaded and:
#   shared_preload_libraries = 'pg_restapi'
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
# PGHOST/PGPORT/PGUSER must reach it as a superuser; DB defaults to postgres
# (= pg_restapi.database).  Uses python3 and psql.  The settings changed
# here (default_role, keepalive_*) are reset at the end.
#
# TLS_CA=<ca.crt> runs the checks over TLS (with pg_restapi.ssl = on).
# RESTART_CMD='pg_ctl -D ... -w restart' also checks that idle connections
# are closed to make room when all slots are taken (needs a restart for
# pg_restapi.max_connections = 8, with pg_restapi.workers = 1 since the
# slots are per worker).
set -u
HTTP=$1 DB=${DB:-postgres}
export PGOPTIONS='-c client_min_messages=warning'
cd "$(dirname "$0")"
fail=0
q() { psql -X -At -q -d "$DB" -c "$1"; }
set_conf() {	# set_conf name value ('' resets)
  if [ -z "$2" ]; then q "ALTER SYSTEM RESET $1"; else q "ALTER SYSTEM SET $1 = '$2'"; fi
  q "SELECT pg_reload_conf()" >/dev/null
  sleep 1.2
}
run() { python3 test_keepalive_http.py "$1" 127.0.0.1 "$HTTP" ${TLS_CA:+"$TLS_CA"} || fail=1; }

q "CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE" >/dev/null
q "DO \$\$BEGIN CREATE ROLE kv_anon; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DROP TABLE IF EXISTS public.kv_items;
   CREATE TABLE public.kv_items (id int PRIMARY KEY);
   INSERT INTO public.kv_items VALUES (1), (2);
   GRANT SELECT ON public.kv_items TO kv_anon;
   CREATE OR REPLACE FUNCTION public.kv_echo(jsonb) RETURNS jsonb LANGUAGE sql AS 'SELECT \$1';
   GRANT EXECUTE ON FUNCTION public.kv_echo(jsonb) TO kv_anon" >/dev/null
set_conf pg_restapi.default_role kv_anon

run basic
set_conf pg_restapi.keepalive_requests 3
run requests3
set_conf pg_restapi.keepalive_requests ''
set_conf pg_restapi.keepalive_timeout 2
run timeout2
set_conf pg_restapi.keepalive_timeout 0
run off
set_conf pg_restapi.keepalive_timeout ''
set_conf pg_restapi.request_timeout 2
run slow
set_conf pg_restapi.request_timeout ''

if [ -n "${RESTART_CMD:-}" ]; then
  # the slots are per worker: fill those of a single worker
  q "ALTER SYSTEM SET pg_restapi.max_connections = 8"
  q "ALTER SYSTEM SET pg_restapi.workers = 1"
  $RESTART_CMD >/dev/null && sleep 1
  run evict
  q "ALTER SYSTEM RESET pg_restapi.max_connections"
  q "ALTER SYSTEM RESET pg_restapi.workers"
  $RESTART_CMD >/dev/null && sleep 1
else
  echo "skipping the eviction checks (set RESTART_CMD)"
fi

set_conf pg_restapi.default_role ''
q "DROP TABLE public.kv_items; DROP FUNCTION public.kv_echo(jsonb)" >/dev/null
if [ $fail = 0 ]; then echo "keep-alive tests: all passed"; else echo "keep-alive tests: FAILED"; fi
exit $fail
