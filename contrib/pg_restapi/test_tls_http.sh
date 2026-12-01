#!/bin/bash
# End-to-end test of native TLS in the pg_restapi HTTP server (pg_restapi.ssl):
# https:// for /rest/v1, /auth/v1, /storage/v1, /functions/v1, /rpc and
# /v1/traces, wss:// for Realtime, gRPC over TLS (ALPN h2), certificate
# reload on SIGHUP without dropping open connections, and negative tests
# (protocol versions, garbage and stalled handshakes, cleartext HTTP on the
# TLS port, many concurrent handshakes, bad key permissions).
#
#   test_tls_http.sh <http-port> [<grpc-port>]
#
# Needs a running server with pg_restapi (1.2) and pg_storage available, and:
#   shared_preload_libraries = 'pg_restapi'
#   wal_level = logical                        (Realtime postgres_changes)
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
#   pg_restapi.otlp_grpc_port = <grpc-port>    (optional: the gRPC tests)
# PGHOST/PGPORT/PGUSER must reach it as a superuser that owns the files the
# test writes (the server's OS user); DB defaults to postgres
# (= pg_restapi.database).  Everything else (TLS, JWT secret, storage,
# functions, OTLP) is set with ALTER SYSTEM + reload and reset at the end.
# Uses curl, openssl, python3 and psql; the js client tests (REST, auth,
# storage, functions, Realtime over wss) run when NODE_MODULES names a
# node_modules with @supabase/supabase-js.  pg_auth and pg_agenttrace are
# used when installed; OTEL_PYTHON (a python with the OpenTelemetry gRPC
# exporter) adds a real gRPC client test.
#
# KEEP_TLS=1 leaves TLS on (with the certificate in $TLS_DIR, default a
# kept temporary directory) so that the other suites can be run against
# https://127.0.0.1:<http-port>: it prints the environment to use.
set -u
HTTP=$1 GRPC=${2:-} DB=${DB:-postgres}
export PGOPTIONS='-c client_min_messages=warning'
H=https://127.0.0.1:$HTTP
tmp=$(mktemp -d)
TLS_DIR=${TLS_DIR:-$tmp/tls}
trap '[ "${KEEP_TLS:-0}" = 1 ] || rm -rf "$tmp"' EXIT
fail=0 pass=0
DIR=$(cd "$(dirname "$0")" && pwd)

check() {
  if [ "$3" = "$2" ]; then echo "ok   - $1"; pass=$((pass + 1))
  else echo "FAIL - $1: expected '$2', got '$3'"; fail=1; fi
}
q() { psql -X -At -q -d "$DB" -c "$1"; }
reload() { q "SELECT pg_reload_conf()" >/dev/null; sleep "${1:-1}"; }
# req <curl args...> -> HTTP code; body in $tmp/out
req() { curl -s -g -o "$tmp/out" -w '%{http_code}' --max-time 60 --cacert "$TLS_DIR/ca.crt" "$@"; }
js() { python3 -c "import json,sys; d=json.load(open('$tmp/out')); print($1)"; }
worker_pid() { q "SELECT pid FROM pg_stat_activity WHERE backend_type = 'pg_restapi'"; }
# wait (up to 10 s) until https:// answers
wait_https() {
  for _ in $(seq 1 40); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 --cacert "$TLS_DIR/ca.crt" "$H/rest/v1/")" != 000 ] && return 0
    sleep 0.25
  done
  return 1
}
sclient() { timeout 10 openssl s_client -connect 127.0.0.1:$HTTP -CAfile "$TLS_DIR/ca.crt" "$@" </dev/null 2>&1; }
# negotiated protocol ("New, TLSv1.3"; "New, (NONE)" if the handshake failed)
proto() { sclient "$@" | grep -o '^New, [^,]*' | head -1; }

# ---------------------------------------------------------------- certificates
mkdir -p "$TLS_DIR" && chmod 700 "$TLS_DIR"
cd "$TLS_DIR" || exit 1
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout ca.key -out ca.crt -days 3 \
  -subj "/CN=pg_restapi test CA" -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign" 2>/dev/null || { echo "openssl failed"; exit 1; }
mkcert() {	# mkcert <name> <CN>
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout "$1.key" -out "$1.csr" \
    -subj "/CN=$2" 2>/dev/null
  printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n' > "$1.ext"
  openssl x509 -req -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -out "$1.crt" -days 3 \
    -extfile "$1.ext" 2>/dev/null
  chmod 600 "$1.key"
}
mkcert server "pg_restapi test server"
mkcert server2 "pg_restapi rotated server"
# an RSA certificate signed by nobody we trust
openssl req -x509 -newkey rsa:2048 -nodes -keyout rogue.key -out rogue.crt -days 3 -subj "/CN=rogue" 2>/dev/null
chmod 600 rogue.key
cd - >/dev/null || exit 1
[ -s "$TLS_DIR/server.crt" ] && [ -s "$TLS_DIR/server2.crt" ] || { echo "certificate generation failed"; exit 1; }

# ---------------------------------------------------------------- database objects
SECRET=tls-test-secret-0123456789-abcdefghijklmnop
q "DO \$\$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE service_role NOLOGIN BYPASSRLS; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE;
   CREATE EXTENSION IF NOT EXISTS pg_storage;
   DROP TABLE IF EXISTS public.tls_items, public.tls_rt;
   CREATE TABLE public.tls_items (id int PRIMARY KEY, name text);
   INSERT INTO public.tls_items VALUES (1, 'one'), (2, 'two'), (3, 'three');
   GRANT SELECT ON public.tls_items TO anon, authenticated;
   GRANT ALL ON public.tls_items TO service_role;
   CREATE TABLE public.tls_rt (id int PRIMARY KEY, v text);
   ALTER TABLE public.tls_rt REPLICA IDENTITY FULL;
   GRANT SELECT ON public.tls_rt TO anon, authenticated;
   ALTER PUBLICATION supabase_realtime ADD TABLE public.tls_rt;
   DROP SCHEMA IF EXISTS tls_functions CASCADE; CREATE SCHEMA tls_functions;
   GRANT USAGE ON SCHEMA tls_functions TO anon, authenticated;
   CREATE FUNCTION tls_functions.hello(request jsonb) RETURNS jsonb LANGUAGE sql
     AS \$f\$SELECT jsonb_build_object('hello', COALESCE(request->'body'->>'name', 'world'))\$f\$;
   CREATE OR REPLACE FUNCTION public.tls_add(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b';
   GRANT EXECUTE ON FUNCTION public.tls_add(int, int) TO anon" >/dev/null || { echo "setup failed"; exit 1; }
AUTH=0
if [ -n "$(q "SELECT 1 FROM pg_available_extensions WHERE name = 'pg_auth'")" ]; then
  q "CREATE EXTENSION IF NOT EXISTS pg_auth CASCADE" >/dev/null && AUTH=1
fi
OTLP=0
if [ -n "$(q "SELECT 1 FROM pg_available_extensions WHERE name = 'pg_agenttrace'")" ]; then
  q "CREATE EXTENSION IF NOT EXISTS pg_agenttrace CASCADE;
     DO \$\$BEGIN CREATE ROLE tls_otlp NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
     GRANT USAGE ON SCHEMA agenttrace TO tls_otlp;
     GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA agenttrace TO tls_otlp;
     GRANT INSERT, SELECT, UPDATE ON ALL TABLES IN SCHEMA agenttrace TO tls_otlp;
     GRANT USAGE ON ALL SEQUENCES IN SCHEMA agenttrace TO tls_otlp" >/dev/null && OTLP=1
fi
settings=(jwt_secret rpc_schemas functions_schema default_role storage_backend storage_max_file_size
          max_body_size otlp_traces_function otlp_token ssl ssl_cert_file ssl_key_file
          ssl_min_protocol_version ssl_handshake_timeout ssl_ciphers)
q "ALTER SYSTEM SET pg_restapi.jwt_secret = '$SECRET'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.rpc_schemas = 'public'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.functions_schema = 'tls_functions'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.default_role = ''" >/dev/null
q "ALTER SYSTEM SET pg_restapi.storage_backend = 'database'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.storage_max_file_size = '20MB'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.max_body_size = '8MB'" >/dev/null
if [ $OTLP = 1 ]; then
  q "ALTER SYSTEM SET pg_restapi.otlp_traces_function = 'agenttrace.agenttrace_ingest_otlp'" >/dev/null
  q "ALTER SYSTEM SET pg_restapi.otlp_token = 'tls-otlp-token'" >/dev/null
fi
cleanup_settings() {
  for s in "${settings[@]}"; do q "ALTER SYSTEM RESET pg_restapi.$s" >/dev/null; done
  q "SELECT pg_reload_conf()" >/dev/null
}
tok() { q "SET pg_restapi.jwt_secret = '$SECRET'; SELECT pg_restapi_jwt_sign('$1')" | tail -1; }
ANON=$(tok '{"role": "anon"}')
SERVICE=$(tok '{"role": "service_role"}')

# ---------------------------------------------------------------- TLS off: cleartext baseline
reload
PID0=$(worker_pid)
check "TLS off: http:// works" 200 "$(curl -s -o /dev/null -w '%{http_code}' -H "apikey: $ANON" http://127.0.0.1:$HTTP/rest/v1/tls_items)"

# ---------------------------------------------------------------- bad key permissions: not loaded
chmod 644 "$TLS_DIR/server.key"
q "ALTER SYSTEM SET pg_restapi.ssl_cert_file = '$TLS_DIR/server.crt'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.ssl_key_file = '$TLS_DIR/server.key'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.ssl = on" >/dev/null
q "ALTER SYSTEM SET pg_restapi.ssl_handshake_timeout = '2s'" >/dev/null
reload 1.5
check "key with group/world access refused: stays cleartext" 200 \
  "$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 -H "apikey: $ANON" http://127.0.0.1:$HTTP/rest/v1/tls_items)"
# a missing certificate is refused the same way
chmod 600 "$TLS_DIR/server.key"
q "ALTER SYSTEM SET pg_restapi.ssl_cert_file = '$TLS_DIR/nonexistent.crt'" >/dev/null
reload 1.5
check "missing certificate refused: stays cleartext" 200 \
  "$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 http://127.0.0.1:$HTTP/rest/v1/tls_items -H "apikey: $ANON")"
q "ALTER SYSTEM SET pg_restapi.ssl_cert_file = '$TLS_DIR/server.crt'" >/dev/null
reload
wait_https
check "TLS on after reload" 200 "$(req -H "apikey: $ANON" "$H/rest/v1/tls_items?select=id&order=id")"
check "rows over https" "[1, 2, 3]" "$(js '[r["id"] for r in d]')"
check "worker not restarted by reloads" "$PID0" "$(worker_pid)"

# ---------------------------------------------------------------- https: REST, RPC, functions, storage, OTLP
check "POST /rest/v1 over https" 201 "$(req -H "Authorization: Bearer $SERVICE" -H 'Content-Type: application/json' \
  -d '{"id": 4, "name": "four"}' "$H/rest/v1/tls_items")"
check "DELETE /rest/v1 over https" 204 "$(req -X DELETE -H "Authorization: Bearer $SERVICE" "$H/rest/v1/tls_items?id=eq.4")"
check "POST /rpc over https" 200 "$(req -H "apikey: $ANON" -H 'Content-Type: application/json' -d '{"a": 2, "b": 40}' "$H/rest/v1/rpc/tls_add")"
check "rpc result" 42 "$(cat "$tmp/out")"
check "functions over https" 200 "$(req -H "Authorization: Bearer $ANON" -H 'Content-Type: application/json' -d '{"name": "tls"}' "$H/functions/v1/hello")"
check "functions result" tls "$(js 'd["hello"]')"
check "chunked request body over https" 200 "$(req -H "Authorization: Bearer $ANON" -H 'Content-Type: application/json' \
  -H 'Transfer-Encoding: chunked' --data-binary '{"name": "chunky"}' "$H/functions/v1/hello")"
check "keep-alive client: two requests on one curl" "200200" \
  "$(curl -s -o /dev/null -o /dev/null -w '%{http_code}' --cacert "$TLS_DIR/ca.crt" -H "apikey: $ANON" "$H/rest/v1/tls_items" "$H/rest/v1/tls_items")"
if [ $AUTH = 1 ]; then
  check "/auth/v1/health over https" 200 "$(req "$H/auth/v1/health")"
fi
# storage: 7 MB upload (streamed by curl), download, range
head -c 7340032 /dev/urandom > "$tmp/big.bin"
S=(-H "Authorization: Bearer $SERVICE")
req "${S[@]}" -X DELETE "$H/storage/v1/bucket/tlscurl" >/dev/null
req "${S[@]}" -X POST -H 'Content-Type: application/json' -d '{"id": "tlscurl"}' "$H/storage/v1/bucket/tlscurl/empty" >/dev/null
req "${S[@]}" -X DELETE "$H/storage/v1/bucket/tlscurl" >/dev/null
check "storage: create bucket" 200 "$(req "${S[@]}" -H 'Content-Type: application/json' -d '{"id": "tlscurl", "name": "tlscurl"}' "$H/storage/v1/bucket")"
check "storage: 7 MB upload" 200 "$(req "${S[@]}" -H 'Content-Type: application/octet-stream' --data-binary @"$tmp/big.bin" "$H/storage/v1/object/tlscurl/big.bin")"
check "storage: 7 MB chunked upload" 200 "$(req "${S[@]}" -H 'Content-Type: application/octet-stream' -H 'Transfer-Encoding: chunked' \
  --data-binary @"$tmp/big.bin" "$H/storage/v1/object/tlscurl/big2.bin")"
curl -s --cacert "$TLS_DIR/ca.crt" "${S[@]}" -o "$tmp/dl.bin" "$H/storage/v1/object/tlscurl/big.bin"
check "storage: 7 MB download intact" "$(sha256sum < "$tmp/big.bin")" "$(sha256sum < "$tmp/dl.bin")"
curl -s --cacert "$TLS_DIR/ca.crt" "${S[@]}" -o "$tmp/dl2.bin" "$H/storage/v1/object/tlscurl/big2.bin"
check "storage: chunked upload intact" "$(sha256sum < "$tmp/big.bin")" "$(sha256sum < "$tmp/dl2.bin")"
check "storage: range request" 206 "$(req "${S[@]}" -H 'Range: bytes=5000000-5000099' "$H/storage/v1/object/tlscurl/big.bin")"
check "storage: range bytes" "$(tail -c +5000001 "$tmp/big.bin" | head -c 100 | sha256sum)" "$(sha256sum < "$tmp/out")"
# slow reader: the server must buffer through TLS partial writes
check "storage: rate-limited download intact" "$(sha256sum < "$tmp/big.bin")" \
  "$(curl -s --cacert "$TLS_DIR/ca.crt" "${S[@]}" --limit-rate 4M "$H/storage/v1/object/tlscurl/big.bin" | sha256sum)"
req "${S[@]}" -X DELETE -H 'Content-Type: application/json' -d '{"prefixes": ["big.bin", "big2.bin"]}' "$H/storage/v1/object/tlscurl" >/dev/null
req "${S[@]}" -X DELETE "$H/storage/v1/bucket/tlscurl" >/dev/null
if [ $OTLP = 1 ]; then
  NOW=$(date +%s)000000000
  printf '{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"tls-test"}}]},"scopeSpans":[{"spans":[{"traceId":"5b8efff798038103d269b633813fc60c","spanId":"eee19b7ec3c1b174","name":"tls-span","kind":1,"startTimeUnixNano":"%s","endTimeUnixNano":"%s"}]}]}]}' \
    "$NOW" "$NOW" > "$tmp/trace.json"
  q "ALTER SYSTEM SET pg_restapi.default_role = 'tls_otlp'" >/dev/null; reload
  check "OTLP/HTTP over https" 200 "$(req -H 'Authorization: Bearer tls-otlp-token' -H 'Content-Type: application/json' \
    --data-binary @"$tmp/trace.json" "$H/v1/traces")"
  q "ALTER SYSTEM SET pg_restapi.default_role = ''" >/dev/null; reload
fi

# ---------------------------------------------------------------- protocol details
check "cleartext HTTP on the TLS port -> 400" 400 \
  "$(curl -s -o "$tmp/out" -w '%{http_code}' --max-time 5 http://127.0.0.1:$HTTP/rest/v1/tls_items)"
check "cleartext answer says so" "this server speaks HTTPS: use an https:// URL" "$(js 'd["error"]')"
check "untrusted client CA -> verification fails" 60 \
  "$(curl -s -o /dev/null --max-time 5 --cacert "$TLS_DIR/rogue.crt" "$H/rest/v1/"; echo $?)"
check "ALPN http/1.1 on the HTTP port" "ALPN protocol: http/1.1" "$(sclient -alpn h2,http/1.1 | grep -o 'ALPN protocol: .*')"
check "no ALPN still accepted" "Verify return code: 0 (ok)" "$(sclient | grep -o 'Verify return code: 0 (ok)' | head -1)"
check "TLSv1.1 refused" "" "$(proto -tls1_1 | grep TLS)"
check "TLSv1.2 accepted" "New, TLSv1.2" "$(proto -tls1_2)"
check "TLSv1.3 accepted" "New, TLSv1.3" "$(proto -tls1_3)"
check "close_notify sent" 1 "$( (printf 'GET /rest/v1/ HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n'; sleep 2) | \
  timeout 10 openssl s_client -connect 127.0.0.1:$HTTP -CAfile "$TLS_DIR/ca.crt" -ign_eof 2>&1 | \
  grep -c 'closed\|close notify\|DONE' | awk '{print ($1 > 0)}')"
q "ALTER SYSTEM SET pg_restapi.ssl_min_protocol_version = 'TLSv1.3'" >/dev/null; reload
check "ssl_min_protocol_version = TLSv1.3: TLSv1.2 refused" "New, (NONE)" "$(proto -tls1_2)"
check "ssl_min_protocol_version = TLSv1.3: TLSv1.3 accepted" "New, TLSv1.3" "$(proto -tls1_3)"
q "ALTER SYSTEM RESET pg_restapi.ssl_min_protocol_version" >/dev/null
q "ALTER SYSTEM SET pg_restapi.ssl_ciphers = 'ECDHE-ECDSA-AES128-GCM-SHA256'" >/dev/null; reload
check "ssl_ciphers applies (TLS 1.2)" "Cipher is ECDHE-ECDSA-AES128-GCM-SHA256" \
  "$(sclient -tls1_2 | grep -o 'Cipher is ECDHE-ECDSA-AES128-GCM-SHA256' | head -1)"
check "ssl_ciphers: other TLS 1.2 cipher refused" "" \
  "$(sclient -tls1_2 -cipher ECDHE-ECDSA-AES256-GCM-SHA384 | grep -o 'Cipher is ECDHE' | head -1)"
q "ALTER SYSTEM RESET pg_restapi.ssl_ciphers" >/dev/null; reload

# ---------------------------------------------------------------- gRPC over TLS (ALPN h2)
if [ -n "$GRPC" ] && [ $OTLP = 1 ]; then
  check "ALPN h2 on the gRPC port" "ALPN protocol: h2" \
    "$(timeout 10 openssl s_client -connect 127.0.0.1:$GRPC -CAfile "$TLS_DIR/ca.crt" -alpn h2 </dev/null 2>&1 | grep -o 'ALPN protocol: .*')"
  q "ALTER SYSTEM SET pg_restapi.default_role = 'tls_otlp'" >/dev/null; reload
  # an empty ExportTraceServiceRequest in a gRPC message frame
  printf '\x00\x00\x00\x00\x00' > "$tmp/grpc.bin"
  curl -s --http2 --cacert "$TLS_DIR/ca.crt" -o "$tmp/grpc.out" -D "$tmp/grpc.hdr" --max-time 10 \
    -H 'Content-Type: application/grpc' -H 'TE: trailers' -H 'Authorization: Bearer tls-otlp-token' \
    --data-binary @"$tmp/grpc.bin" "https://127.0.0.1:$GRPC/opentelemetry.proto.collector.trace.v1.TraceService/Export"
  check "gRPC Export over TLS: HTTP/2 200" 1 "$(grep -c '^HTTP/2 200' "$tmp/grpc.hdr")"
  check "gRPC Export over TLS: grpc-status 0" 1 "$(grep -ci '^grpc-status: 0' "$tmp/grpc.hdr")"
  curl -s --http2 --cacert "$TLS_DIR/ca.crt" -o /dev/null -D "$tmp/grpc.hdr" --max-time 10 \
    -H 'Content-Type: application/grpc' -H 'TE: trailers' -H 'Authorization: Bearer wrong' \
    --data-binary @"$tmp/grpc.bin" "https://127.0.0.1:$GRPC/opentelemetry.proto.collector.trace.v1.TraceService/Export"
  check "gRPC over TLS: bad token -> UNAUTHENTICATED" 1 "$(grep -ci '^grpc-status: 16' "$tmp/grpc.hdr")"
  check "gRPC port: cleartext h2c refused" 000 "$(curl -s --http2-prior-knowledge -o /dev/null -w '%{http_code}' --max-time 5 \
    -H 'Content-Type: application/grpc' --data-binary @"$tmp/grpc.bin" \
    "http://127.0.0.1:$GRPC/opentelemetry.proto.collector.trace.v1.TraceService/Export")"
  # the OpenTelemetry Python gRPC exporter with TLS credentials (OTEL_PYTHON:
  # a python with opentelemetry-exporter-otlp-proto-grpc)
  if [ -n "${OTEL_PYTHON:-}" ]; then
    check "OTel Python gRPC exporter over TLS" SUCCESS "$("$OTEL_PYTHON" - "$GRPC" "$TLS_DIR/ca.crt" <<'PY' 2>&1 | tail -1
import sys, grpc
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
mem = InMemorySpanExporter()
tp = TracerProvider()
tp.add_span_processor(SimpleSpanProcessor(mem))
with tp.get_tracer("tls-test").start_as_current_span("tls-grpc-span"):
    pass
exp = OTLPSpanExporter(endpoint=f"localhost:{sys.argv[1]}", insecure=False,
                       credentials=grpc.ssl_channel_credentials(open(sys.argv[2], "rb").read()),
                       headers=(("authorization", "Bearer tls-otlp-token"),), timeout=10)
print(exp.export(mem.get_finished_spans()).name)
PY
)"
  fi
  q "ALTER SYSTEM SET pg_restapi.default_role = ''" >/dev/null; reload
fi

# ---------------------------------------------------------------- negative / DoS
PID1=$(worker_pid)
python3 - "$HTTP" "$TLS_DIR/ca.crt" <<'PY' || fail=1
import os, socket, ssl, sys, time, threading
port, ca = int(sys.argv[1]), sys.argv[2]
fails = 0
def check(name, cond, detail=''):
    global fails
    print(("ok   - " if cond else "FAIL - ") + name + ("" if cond else f": {detail}"))
    fails += 0 if cond else 1
def conn():
    s = socket.create_connection(("127.0.0.1", port), timeout=10)
    return s
def closed_within(s, secs):
    """True if the server closes s (EOF or reset) within secs."""
    s.settimeout(secs)
    try:
        while True:
            d = s.recv(4096)
            if not d:
                return True
    except (ConnectionResetError, BrokenPipeError):
        return True
    except socket.timeout:
        return False
ctx = ssl.create_default_context(cafile=ca)
def https_ok():
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=10) as raw:
            with ctx.wrap_socket(raw, server_hostname="localhost") as s:
                s.sendall(b"GET /rest/v1/ HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                data = b""
                while True:
                    d = s.recv(65536)
                    if not d:
                        break
                    data += d
                return data.startswith(b"HTTP/1.1 ")
    except Exception as e:
        print("# https_ok:", e)
        return False

# garbage that is not a TLS record: dropped at once
s = conn(); s.sendall(b"\x00\x01\x02garbage\r\n\r\n")
check("non-TLS garbage: closed", closed_within(s, 3)); s.close()
# a handshake record header followed by garbage
s = conn(); s.sendall(b"\x16\x03\x01\x00\x20" + os.urandom(32))
check("garbage handshake: closed", closed_within(s, 3)); s.close()
# oversized handshake record length
s = conn(); s.sendall(b"\x16\x03\x01\xff\xff" + os.urandom(2000))
check("oversized handshake record: closed", closed_within(s, 5)); s.close()
# SSLv2-style hello
s = conn(); s.sendall(b"\x80\x2e\x01\x00\x02" + os.urandom(40))
check("SSLv2 hello: closed", closed_within(s, 3)); s.close()

# slowloris: connections that never finish the handshake (silent, or a
# partial record) are closed after pg_restapi.ssl_handshake_timeout (2 s here)
slow = []
for i in range(20):
    s = conn()
    if i % 2:
        s.sendall(b"\x16\x03\x01")
    slow.append(s)
time.sleep(0.5)
check("https works while 20 handshakes stall", https_ok())
t0 = time.time()
closed = [closed_within(s, 6) for s in slow]
check("stalled handshakes closed by the timeout", all(closed), closed)
check("... after about 2 s", time.time() - t0 < 6, time.time() - t0)
for s in slow:
    s.close()
# byte-by-byte (slow but progressing) client still bounded by the timeout
s = conn()
hello = b"\x16\x03\x01\x02\x00" + os.urandom(512)
t0 = time.time(); died = False
for b in hello:
    try:
        s.sendall(bytes([b]))
    except OSError:
        died = True
        break
    time.sleep(0.02)
    if time.time() - t0 > 6:
        break
check("byte-by-byte handshake cut off", died or closed_within(s, 4))
s.close()

# many concurrent full handshakes
res = []
def worker():
    res.append(https_ok())
th = [threading.Thread(target=worker) for _ in range(40)]
[t.start() for t in th]; [t.join() for t in th]
check("40 concurrent handshakes", len(res) == 40 and all(res), res.count(False))

# client that completes the handshake and then sends a request slowly, then
# resets: no effect on others
raw = conn(); s = ctx.wrap_socket(raw, server_hostname="localhost")
s.sendall(b"GET /rest/v1/ HTTP/1.1\r\n")
raw2 = conn(); s2 = ctx.wrap_socket(raw2, server_hostname="localhost")
s2.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
s2.close()
s.sendall(b"Host: x\r\n\r\n")
data = s.recv(100)
check("request split across TLS records", data.startswith(b"HTTP/1.1 "), data[:40])
s.close()
# pipelined requests in the same TLS record (decrypted together, so the
# second one waits inside OpenSSL): all answered in order, then the
# "Connection: close" of the last one closes the connection
with ctx.wrap_socket(conn(), server_hostname="localhost") as s:
    s.sendall(b"GET /rest/v1/ HTTP/1.1\r\nHost: x\r\n\r\nGET /rest/v1/ HTTP/1.1\r\nHost: x\r\n\r\n"
              b"GET /rest/v1/ HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
    data = b""
    while True:
        d = s.recv(65536)
        if not d:
            break
        data += d
check("pipelined requests: three answers, then close", data.count(b"HTTP/1.1 ") == 3, data.count(b"HTTP/1.1 "))
check("https still works after the abuse", https_ok())
sys.exit(1 if fails else 0)
PY
check "worker survived the negative tests" "$PID1" "$(worker_pid)"

# ---------------------------------------------------------------- certificate reload, open connections kept
python3 - "$HTTP" "$TLS_DIR/ca.crt" "$ANON" "$DB" "$TLS_DIR/server2.crt" <<'PY' || fail=1
import base64, json, os, socket, ssl, struct, subprocess, sys, time
port, ca, anon, db, cert2 = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
fails = 0
def check(name, cond, detail=''):
    global fails
    print(("ok   - " if cond else "FAIL - ") + name + ("" if cond else f": {detail}"))
    fails += 0 if cond else 1
ctx = ssl.create_default_context(cafile=ca)
def q(sql):
    return subprocess.run(["psql", "-X", "-At", "-q", "-d", db, "-c", sql], check=True,
                          capture_output=True, text=True).stdout.strip()
def peer_cn(s):
    for rdn in s.getpeercert()["subject"]:
        for k, v in rdn:
            if k == "commonName":
                return v
def ws_frame(text):
    p = text.encode(); mask = os.urandom(4)
    hdr = bytes([0x81]) + (bytes([0x80 | len(p)]) if len(p) < 126 else bytes([0x80 | 126]) + struct.pack(">H", len(p)))
    return hdr + mask + bytes(b ^ mask[i & 3] for i, b in enumerate(p))
def ws_read(s, want):
    buf = b""; out = []
    s.settimeout(10)
    while len(out) < want:
        d = s.recv(65536)
        if not d:
            break
        buf += d
        while len(buf) >= 2:
            n = buf[1] & 127; off = 2
            if n == 126:
                if len(buf) < 4: break
                n = struct.unpack(">H", buf[2:4])[0]; off = 4
            elif n == 127:
                if len(buf) < 10: break
                n = struct.unpack(">Q", buf[2:10])[0]; off = 10
            if len(buf) < off + n: break
            if buf[0] & 15 == 1:
                out.append(json.loads(buf[off:off + n]))
            buf = buf[off + n:]
    return out
# open a wss:// Realtime connection with the first certificate
s = ctx.wrap_socket(socket.create_connection(("127.0.0.1", port), timeout=10), server_hostname="localhost")
check("first certificate before reload", peer_cn(s) == "pg_restapi test server", peer_cn(s))
key = base64.b64encode(os.urandom(16)).decode()
s.sendall((f"GET /realtime/v1/websocket?vsn=1.0.0&apikey={anon} HTTP/1.1\r\nHost: localhost\r\n"
           f"Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {key}\r\n\r\n").encode())
resp = b""
while b"\r\n\r\n" not in resp:
    resp += s.recv(1)
check("wss upgrade", resp.startswith(b"HTTP/1.1 101"), resp[:40])
s.sendall(ws_frame(json.dumps({"topic": "realtime:tls-rot", "event": "phx_join", "payload": {"config": {}}, "ref": "1"})))
r = ws_read(s, 1)
check("joined before reload", r and r[0]["payload"]["status"] == "ok", r)
# rotate the certificate
q(f"ALTER SYSTEM SET pg_restapi.ssl_cert_file = '{cert2}'")
q(f"ALTER SYSTEM SET pg_restapi.ssl_key_file = '{cert2[:-4]}.key'")
q("SELECT pg_reload_conf()")
cn = None
for _ in range(40):
    time.sleep(0.25)
    with ctx.wrap_socket(socket.create_connection(("127.0.0.1", port), timeout=10), server_hostname="localhost") as n:
        cn = peer_cn(n)
    if cn == "pg_restapi rotated server":
        break
check("new connections get the reloaded certificate", cn == "pg_restapi rotated server", cn)
# the old connection is still alive: heartbeat and a server-initiated broadcast
s.sendall(ws_frame(json.dumps({"topic": "phoenix", "event": "heartbeat", "payload": {}, "ref": "2"})))
r = ws_read(s, 1)
check("open wss connection survives the reload (heartbeat)", r and r[0]["ref"] == "2" and r[0]["payload"]["status"] == "ok", r)
q("SELECT realtime.send('{\"after\": \"reload\"}'::jsonb, 'ev', 'tls-rot', false)")
r = ws_read(s, 1)
check("server-initiated send on the old connection", r and r[0]["event"] == "broadcast" and r[0]["payload"]["payload"]["after"] == "reload", r)
s.close()
sys.exit(1 if fails else 0)
PY

# ---------------------------------------------------------------- js client over https / wss
if [ -n "${NODE_MODULES:-}" ] && [ -d "$NODE_MODULES/@supabase/supabase-js" ]; then
  API_URL=$H API_ANON=$ANON API_SERVICE=$SERVICE API_AUTH=$AUTH DB=$DB NODE_PATH=$NODE_MODULES \
    NODE_EXTRA_CA_CERTS="$TLS_DIR/ca.crt" node "$DIR/test_tls_http.mjs" || fail=1
else
  echo "# NODE_MODULES not set: js client tests skipped"
fi
check "worker still the same process" "$PID1" "$(worker_pid)"

# ---------------------------------------------------------------- back to cleartext
if [ "${KEEP_TLS:-0}" = 1 ]; then
  q "ALTER SYSTEM SET pg_restapi.ssl_cert_file = '$TLS_DIR/server.crt'" >/dev/null
  q "ALTER SYSTEM SET pg_restapi.ssl_key_file = '$TLS_DIR/server.key'" >/dev/null
  for s in "${settings[@]}"; do
    case $s in ssl|ssl_cert_file|ssl_key_file) ;; *) q "ALTER SYSTEM RESET pg_restapi.$s" >/dev/null ;; esac
  done
  reload
  echo "# TLS left on; for the other suites use:"
  echo "#   RESTAPI_URL=$H RT_URL=$H AUTH_BASE=$H CURL_CA_BUNDLE=$TLS_DIR/ca.crt NODE_EXTRA_CA_CERTS=$TLS_DIR/ca.crt SSL_CERT_FILE=$TLS_DIR/ca.crt"
else
  q "ALTER SYSTEM SET pg_restapi.ssl = off" >/dev/null; reload
  check "TLS off again: http:// works" 200 "$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 -H "apikey: $ANON" http://127.0.0.1:$HTTP/rest/v1/tls_items)"
  cleanup_settings
fi
q "DROP TABLE IF EXISTS public.tls_items, public.tls_rt; DROP SCHEMA IF EXISTS tls_functions CASCADE;
   DROP FUNCTION IF EXISTS public.tls_add(int, int)" >/dev/null

[ $fail = 0 ] && echo "# all tests passed" || echo "# SOME TESTS FAILED"
exit $fail
