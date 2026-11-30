#!/bin/bash
# Smoke test of the pg_restapi OTLP/HTTP receiver in a release package.
#   otlp_smoke.sh <bindir> <datadir> <psql-host> <psql-port>
# Expects a running server (started with pg_ctl) that already has
# pg_agenttrace installed in database postgres; restarts it with
# pg_restapi preloaded, then posts one OTLP/JSON and one OTLP/protobuf span,
# and exports one span over OTLP/gRPC (h2c) when curl supports HTTP/2.
# CURL may name the curl binary (on MSYS2: /usr/bin/curl, so that file
# arguments are not mangled by path conversion for native programs).
set -euo pipefail
CURL=${CURL:-curl}
B=$1 D=$2 H=$3 P=$4 HTTP=18089 GRPC=18090 TOKEN=smoketok
URL=http://127.0.0.1:$HTTP/v1/traces
psql() { "$B/psql" -X -At -h "$H" -p "$P" -U ci -d postgres -v ON_ERROR_STOP=1 "$@"; }

cat >> "$D/postgresql.conf" <<CONF
shared_preload_libraries = 'pg_restapi'
pg_restapi.port = $HTTP
pg_restapi.otlp_grpc_port = $GRPC
pg_restapi.listen_address = '127.0.0.1'
pg_restapi.otlp_traces_function = 'agenttrace.agenttrace_ingest_otlp'
pg_restapi.otlp_token = '$TOKEN'
pg_restapi.default_role = 'otlp_writer'
# the fixed span timestamps below may be older than the default window
agenttrace.auto_partition_past_days = 100000
CONF
psql -c "CREATE ROLE otlp_writer" -c "SELECT agenttrace.agenttrace_grant_writer('otlp_writer')" >/dev/null
"$B/pg_ctl" -D "$D" -w restart >/dev/null

for i in $(seq 1 30); do
  code=$("$CURL" -s -o /dev/null -w '%{http_code}' -X POST "$URL" || true)
  [ "$code" = 401 ] && break
  sleep 1
done
[ "$code" = 401 ] || { echo "OTLP receiver did not come up (last HTTP code: $code)"; exit 1; }

T=$(mktemp -d)
cat > "$T/span.json" <<'JSON'
{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"smoke"}}]},
 "scopeSpans":[{"spans":[{"traceId":"5b8efff798038103d269b633813fc60d","spanId":"0000000000000001",
 "name":"smoke-json","kind":3,"startTimeUnixNano":"1795860000000000000","endTimeUnixNano":"1795860000500000000",
 "attributes":[{"key":"gen_ai.usage.input_tokens","value":{"intValue":"5"}}]}]}]}]}
JSON
# Same shape as protobuf (span id 2, input_tokens 7), from the OTel proto classes.
printf '\x0a\x7a\x0a\x19\x0a\x17\x0a\x0c\x73\x65\x72\x76\x69\x63\x65\x2e\x6e\x61\x6d\x65\x12\x07\x0a\x05\x73\x6d\x6f\x6b\x65\x12\x5d\x12\x5b\x0a\x10\x5b\x8e\xff\xf7\x98\x03\x81\x03\xd2\x69\xb6\x33\x81\x3f\xc6\x0d\x12\x08\x00\x00\x00\x00\x00\x00\x00\x02\x2a\x08\x73\x6d\x6f\x6b\x65\x2d\x70\x62\x30\x03\x39\x00\x40\x55\xb6\x27\x2d\xec\x18\x41\x00\xa5\x22\xd4\x27\x2d\xec\x18\x4a\x1f\x0a\x19\x67\x65\x6e\x5f\x61\x69\x2e\x75\x73\x61\x67\x65\x2e\x69\x6e\x70\x75\x74\x5f\x74\x6f\x6b\x65\x6e\x73\x12\x02\x18\x07' > "$T/span.pb"
[ "$(wc -c < "$T/span.pb" | tr -d ' ')" = 124 ] || { echo "protobuf fixture has the wrong size"; exit 1; }

post() { "$CURL" -s -o "$T/out" -w '%{http_code} %{content_type}' -H "Authorization: Bearer $TOKEN" "$@" "$URL"; }
r=$(post -H 'Content-Type: application/json' --data-binary @"$T/span.json")
[ "$r" = "200 application/json" ] || { echo "JSON export: $r $(cat "$T/out")"; exit 1; }
r=$(post -H 'Content-Type: application/x-protobuf' --data-binary @"$T/span.pb")
[ "$r" = "200 application/x-protobuf" ] || { echo "protobuf export: $r"; exit 1; }
r=$(post -H 'Content-Type: application/x-protobuf' --data-binary 'x')
[ "${r%% *}" = 400 ] || { echo "malformed protobuf: expected 400, got $r"; exit 1; }

# OTLP/gRPC: the same protobuf span (span id 3, name smoke-gr, input_tokens 9)
# in a gRPC message frame, sent with curl over cleartext HTTP/2 with prior
# knowledge; curl -D writes the trailers (grpc-status) after the headers.
want="smoke-json:5,smoke-pb:7"
if "$CURL" -V | grep -w HTTP2 >/dev/null; then
  GURL=http://127.0.0.1:$GRPC/opentelemetry.proto.collector.trace.v1.TraceService/Export
  printf '\x00\x00\x00\x00\x7c' > "$T/span.grpc"
  printf '\x0a\x7a\x0a\x19\x0a\x17\x0a\x0c\x73\x65\x72\x76\x69\x63\x65\x2e\x6e\x61\x6d\x65\x12\x07\x0a\x05\x73\x6d\x6f\x6b\x65\x12\x5d\x12\x5b\x0a\x10\x5b\x8e\xff\xf7\x98\x03\x81\x03\xd2\x69\xb6\x33\x81\x3f\xc6\x0d\x12\x08\x00\x00\x00\x00\x00\x00\x00\x03\x2a\x08\x73\x6d\x6f\x6b\x65\x2d\x67\x72\x30\x03\x39\x00\x40\x55\xb6\x27\x2d\xec\x18\x41\x00\xa5\x22\xd4\x27\x2d\xec\x18\x4a\x1f\x0a\x19\x67\x65\x6e\x5f\x61\x69\x2e\x75\x73\x61\x67\x65\x2e\x69\x6e\x70\x75\x74\x5f\x74\x6f\x6b\x65\x6e\x73\x12\x02\x18\x09' >> "$T/span.grpc"
  [ "$(wc -c < "$T/span.grpc" | tr -d ' ')" = 129 ] || { echo "gRPC fixture has the wrong size"; exit 1; }
  grpc() {
    "$CURL" -s --http2-prior-knowledge -o "$T/gout" -D "$T/ghdr" -w '%{http_code} %{http_version}' \
      -H 'Content-Type: application/grpc' -H 'TE: trailers' -H "Authorization: Bearer $1" \
      --data-binary @"$T/span.grpc" "$GURL"
  }
  gstatus() { tr -d '\r' < "$T/ghdr" | sed -n 's/^grpc-status: *//p' | tail -1; }
  r=$(grpc wrongtoken)
  [ "$r $(gstatus)" = "200 2 16" ] || { echo "gRPC bad token: expected UNAUTHENTICATED (16), got $r $(gstatus)"; cat "$T/ghdr"; exit 1; }
  r=$(grpc "$TOKEN")
  [ "$r $(gstatus)" = "200 2 0" ] || { echo "gRPC export: $r grpc-status $(gstatus)"; cat "$T/ghdr"; exit 1; }
  want="$want,smoke-gr:9"
else
  echo "curl has no HTTP/2 support: skipping the OTLP/gRPC check"
fi

got=$(psql -c "SELECT string_agg(name || ':' || input_tokens, ',' ORDER BY span_id) FROM agenttrace.agenttrace_spans WHERE service_name = 'smoke' AND name LIKE 'smoke-%'")
[ "$got" = "$want" ] || { echo "stored spans: '$got', expected '$want'"; exit 1; }
echo "OTLP smoke test passed: $got"
rm -rf "$T"
