#!/bin/bash
# End-to-end test of the Supabase-compatible Realtime endpoint of pg_restapi
# (GET /realtime/v1/websocket) with the official @supabase/supabase-js client.
#
#   test_realtime.sh <http-port> [test-name]
#
# Needs a running server with pg_restapi (1.2) preloaded and:
#   wal_level = logical
#   shared_preload_libraries = 'pg_restapi'
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
#   pg_restapi.default_role = ''
#   pg_restapi.jwt_secret = '<at least 32 characters>'
#   pg_restapi.jwt_roles = 'anon,authenticated'
#   pg_restapi.max_connections = 400          (the scale test opens 270 sockets)
# PGHOST/PGPORT/PGUSER must reach it as a superuser (database postgres =
# pg_restapi.database).  PGDATA_DIR (and PGLOG) enable the server restart
# test (pg_ctl restart).  NODE_MODULES names a directory with
# @supabase/supabase-js and ws installed (npm install @supabase/supabase-js ws);
# default: ./node_modules.  RT_URL overrides the origin (default
# http://127.0.0.1:<http-port>); for https://... set NODE_EXTRA_CA_CERTS.
set -eu
HTTP=$1
DIR=$(cd "$(dirname "$0")" && pwd)
export PGOPTIONS='-c client_min_messages=warning'
psql -X -q -v ON_ERROR_STOP=1 -d postgres -f "$DIR/setup.sql"
NODE_PATH=${NODE_MODULES:-$DIR/node_modules} RT_HTTP=$HTTP node "$DIR/realtime_e2e.js" ${2:-}
