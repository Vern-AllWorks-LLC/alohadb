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
# Set PYTHON to a Python with the py client library installed to also run e2e_py.py.
#
# SAML 2.0 SSO (saml_e2e.mjs) runs when SAML_PYTHON (default: python3) can
# import signxml, lxml and cryptography, e.g.
#   python3 -m venv /tmp/saml-venv && /tmp/saml-venv/bin/pip install signxml lxml cryptography
#   SAML_PYTHON=/tmp/saml-venv/bin/python ./run.sh
# It starts a local identity provider (saml_idp.py) on a free loopback port.
set -e
cd "$(dirname "$0")"
[ -d node_modules ] || npm install --no-audit --no-fund
node --test --test-concurrency=1 e2e_mfa.mjs
node --test --test-concurrency=1 e2e.mjs
if [ -n "$PYTHON" ]; then "$PYTHON" e2e_py.py; fi
SAML_PYTHON=${SAML_PYTHON:-python3}
if "$SAML_PYTHON" -c 'import signxml, lxml, cryptography' 2>/dev/null; then
  SAML_PYTHON="$SAML_PYTHON" node --test --test-concurrency=1 saml_e2e.mjs
else
  echo "skipping saml_e2e.mjs: $SAML_PYTHON cannot import signxml, lxml and cryptography (set SAML_PYTHON)"
fi
