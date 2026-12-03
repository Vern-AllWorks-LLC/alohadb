#!/bin/bash
# End-to-end test of several HTTP workers (pg_restapi.workers).
#
#   test_workers_http.sh <http-port>
#
# Needs a running server with pg_restapi preloaded and:
#   shared_preload_libraries = 'pg_restapi'
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
#   pg_restapi.workers = 2 (or more; with 1 the cross-worker checks are skipped)
# PGHOST/PGPORT/PGUSER must reach it as a superuser; DB defaults to postgres
# (= pg_restapi.database).  Uses python3 and psql.  TLS_CA=<ca.crt> runs the
# checks over TLS (pg_restapi.ssl = on).  The settings changed here are reset
# at the end.
#
# Checks: requests are spread over the workers (pg_stat_activity shows each
# as "pg_restapi worker N"); Realtime presence and broadcasts work between
# WebSocket clients accepted by different workers (test_workers_http.py); a
# configuration reload reaches every worker; when one worker other than 0
# is terminated the others keep serving.
set -u
HTTP=$1 DB=${DB:-postgres}
export PGOPTIONS='-c client_min_messages=warning'
cd "$(dirname "$0")"
fail=0
q() { psql -X -At -q -d "$DB" -c "$1"; }
scheme=http; [ -n "${TLS_CA:-}" ] && scheme=https
URL=$scheme://127.0.0.1:$HTTP
CURL=(curl -s ${TLS_CA:+--cacert "$TLS_CA"})
ok() { echo "ok   - $1"; }
bad() { echo "FAIL - $1"; fail=1; }

q "CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE" >/dev/null
q "DO \$\$BEGIN CREATE ROLE workers_anon; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   CREATE OR REPLACE FUNCTION public.workers_whoami() RETURNS jsonb LANGUAGE sql AS
     \$f\$ SELECT jsonb_build_object('pid', pg_backend_pid(),
                                    'keepalive', current_setting('pg_restapi.keepalive_timeout')) \$f\$;
   GRANT EXECUTE ON FUNCTION public.workers_whoami() TO workers_anon" >/dev/null
q "ALTER SYSTEM SET pg_restapi.default_role = 'workers_anon'"
q "SELECT pg_reload_conf()" >/dev/null
sleep 1.2

workers() { q "SELECT string_agg(pid::text, ',' ORDER BY pid) FROM pg_stat_activity WHERE backend_type = 'pg_restapi'"; }
pids=$(workers)
n=$(echo "$pids" | tr ',' '\n' | grep -c .)
w0=$(q "SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_restapi'
        AND (application_name = 'pg_restapi worker 0' OR application_name = '') LIMIT 1")
echo "# $n worker(s): $pids (worker 0: $w0)"
if [ "$n" -gt 1 ]; then
  names=$(q "SELECT count(DISTINCT application_name) FROM pg_stat_activity
             WHERE backend_type = 'pg_restapi' AND application_name LIKE 'pg_restapi worker %'")
  [ "$names" = "$n" ] && ok "pg_stat_activity names each worker" || bad "pg_stat_activity names: $names of $n"
fi

whoami() {	# n requests, each on a new connection: "pid keepalive" lines
  for _ in $(seq "$1"); do
    "${CURL[@]}" -X POST -H 'Content-Type: application/json' -d '{}' "$URL/rest/v1/rpc/workers_whoami" |
      python3 -I -c 'import json,sys; d=json.load(sys.stdin); print(d["pid"], d["keepalive"])'
  done
}

# requests spread over the workers
seen=$(whoami 40 | awk '{print $1}' | sort -u | wc -l)
if [ "$n" -gt 1 ]; then
  [ "$seen" -gt 1 ] && ok "40 requests served by $seen workers" || bad "40 requests served by $seen worker(s)"
else
  [ "$seen" -eq 1 ] && ok "40 requests served by the one worker" || bad "served by $seen workers"
fi

# Realtime between clients of different workers
python3 test_workers_http.py 127.0.0.1 "$HTTP" "$pids" "$w0" ${TLS_CA:+"$TLS_CA"} || fail=1

# a reload reaches every worker
q "ALTER SYSTEM SET pg_restapi.keepalive_timeout = 7"
q "SELECT pg_reload_conf()" >/dev/null
sleep 1.5
out=$(whoami 30)
if echo "$out" | awk '{print $2}' | sort -u | grep -qvx 7s; then
  bad "reload: some worker still has the old keepalive_timeout: $(echo "$out" | sort | uniq -c | tr '\n' ';')"
else
  ok "reload reached the $(echo "$out" | awk '{print $1}' | sort -u | wc -l) worker(s) that answered"
fi
q "ALTER SYSTEM RESET pg_restapi.keepalive_timeout"
q "SELECT pg_reload_conf()" >/dev/null

# terminating one worker (not 0) leaves the others serving; it is restarted
if [ "$n" -gt 1 ]; then
  victim=$(q "SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_restapi'
              AND application_name <> 'pg_restapi worker 0' LIMIT 1")
  q "SELECT pg_terminate_backend($victim)" >/dev/null
  sleep 0.5
  out=$(whoami 20)
  good=$(echo "$out" | grep -c .)
  if [ "$good" -eq 20 ] && ! echo "$out" | grep -q "^$victim "; then
    ok "worker $victim terminated: 20 of 20 requests still served"
  else
    bad "after terminating $victim: $good of 20 requests served"
  fi
  # it comes back after its restart interval (60 s); WAIT_RESTART=1 checks that
  if [ -n "${WAIT_RESTART:-}" ]; then
    for _ in $(seq 90); do [ "$(workers | tr ',' '\n' | grep -c .)" -eq "$n" ] && break; sleep 1; done
    [ "$(workers | tr ',' '\n' | grep -c .)" -eq "$n" ] && ok "terminated worker restarted" || bad "terminated worker did not restart"
  fi
fi

q "ALTER SYSTEM RESET pg_restapi.default_role"
q "SELECT pg_reload_conf()" >/dev/null
[ $fail -eq 0 ] && echo "test_workers_http: all checks passed" || echo "test_workers_http: FAILED"
exit $fail
