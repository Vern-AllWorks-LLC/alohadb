#!/bin/sh
# Run the pg_auth end-to-end tests against a running server.
#
# The server needs (postgresql.conf):
#   shared_preload_libraries = 'pg_restapi, pg_auth'
#   pg_restapi.port = 18891                 # or set AUTH_BASE=http://host:port
#   pg_restapi.jwt_secret = '<32+ characters>'
#   pg_restapi.rpc_schemas = 'public'
#   pg_restapi.database = '<db>'   pg_auth.database = '<db>'   pg_auth.mail_interval = 1
# and PGHOST/PGPORT/PGDATABASE must reach <db> as a superuser.  The test
# recreates the pg_auth extension (all auth data in <db> is lost) and starts
# an SMTP sink and a fake OpenID Connect provider on free loopback ports.
# e2e_mfa.mjs (SMS providers, phone and WebAuthn MFA) starts a fake SMS
# gateway (on SMS_FAKE_PORT, default a free port) and a software WebAuthn
# authenticator.  Set PG_LOG to the server log file to also check that no
# provider secret was logged.  Nothing leaves the machine.
#
# Set PYTHON to a Python with supabase-py installed to also run e2e_py.py.
set -e
cd "$(dirname "$0")"
[ -d node_modules ] || npm install --no-audit --no-fund
node --test --test-concurrency=1 e2e_mfa.mjs
node --test --test-concurrency=1 e2e.mjs
if [ -n "$PYTHON" ]; then "$PYTHON" e2e_py.py; fi
