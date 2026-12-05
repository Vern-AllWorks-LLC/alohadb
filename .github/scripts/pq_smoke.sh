#!/bin/bash
# Post-quantum smoke test of a release package.
#   pq_smoke.sh <bindir> <datadir> <psql-host> <psql-port>
# OPENSSL names an openssl command of version 3.5 or later (OPENSSL_LIBDIR,
# if set, goes on its LD_LIBRARY_PATH).  Checks that pg_postquantum works
# (ML-KEM, ML-DSA, hybrid encryption) and that the server negotiates the
# hybrid X25519MLKEM768 TLS group by default, which needs the package's
# own OpenSSL to be 3.5 or later.  Leaves ssl as it found it.
set -euo pipefail
OPENSSL=${OPENSSL:-openssl}
B=$1 D=$2 H=$3 P=$4
psql() { "$B/psql" -X -At -h "$H" -p "$P" -U ci -d postgres -v ON_ERROR_STOP=1 "$@"; }
ossl() { LD_LIBRARY_PATH="${OPENSSL_LIBDIR:-}${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" MSYS2_ARG_CONV_EXCL='*' "$OPENSSL" "$@"; }

psql -c "CREATE EXTENSION IF NOT EXISTS pg_postquantum" >/dev/null
[ "$(psql -c "SELECT pq_available()")" = t ] || { echo "pg_postquantum: OpenSSL lacks ML-KEM/ML-DSA"; exit 1; }
out=$(psql -c "WITH k AS (SELECT * FROM pq_kem_keypair()), s AS (SELECT * FROM pq_sign_keypair())
  SELECT pq_decrypt_text(pq_encrypt('pq smoke', k.public_key), k.private_key)
         || ':' || pq_verify('m', pq_sign('m', s.private_key), s.public_key)
  FROM k, s")
[ "$out" = "pq smoke:true" ] || { echo "pg_postquantum round trip failed: $out"; exit 1; }
echo "pg_postquantum: ok"

ossl version
(cd "$D" && ossl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 \
   -subj /CN=127.0.0.1 -keyout pq_smoke.key -out pq_smoke.crt 2>/dev/null)
chmod 600 "$D/pq_smoke.key"
psql -c "ALTER SYSTEM SET ssl_cert_file = 'pq_smoke.crt'" -c "ALTER SYSTEM SET ssl_key_file = 'pq_smoke.key'" \
     -c "ALTER SYSTEM SET ssl = on" -c "SELECT pg_reload_conf()" >/dev/null
sleep 2
[ "$(psql -c "SHOW ssl")" = on ] || { echo "ssl did not turn on"; exit 1; }
hs=$(echo | ossl s_client -connect "127.0.0.1:$P" -starttls postgres -groups X25519MLKEM768:X25519 2>&1 || true)
group=$(printf '%s\n' "$hs" | sed -n 's/^Negotiated TLS1.3 group: //p' | tr -d '\r')
psql -c "ALTER SYSTEM RESET ssl" -c "ALTER SYSTEM RESET ssl_cert_file" -c "ALTER SYSTEM RESET ssl_key_file" \
     -c "SELECT pg_reload_conf()" >/dev/null
if [ "$group" != X25519MLKEM768 ]; then
  echo "TLS key exchange is not post-quantum (group: '${group:-none}')"
  printf '%s\n' "$hs" | tail -20
  exit 1
fi
echo "TLS: hybrid post-quantum key exchange ($group)"
