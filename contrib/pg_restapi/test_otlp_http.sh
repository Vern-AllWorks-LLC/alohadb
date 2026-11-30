#!/bin/bash
# End-to-end test of the pg_restapi HTTP server and its OTLP/HTTP receiver.
#
#   test_otlp_http.sh <http-port> <token>
#
# Needs a running server with pg_agenttrace available and:
#   shared_preload_libraries = 'pg_restapi'
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
#   pg_restapi.otlp_traces_function = 'agenttrace.agenttrace_ingest_otlp'
#   pg_restapi.otlp_token = '<token>'
#   pg_restapi.default_role = 'otlp_writer'   (set on the command line or in
#   postgresql.conf; the script changes it later with ALTER SYSTEM and resets it)
#   pg_restapi.max_body_size = '8MB'
# PGHOST/PGPORT/PGUSER must reach it as a superuser; DB defaults to postgres
# (= pg_restapi.database).  Uses curl, gzip and psql.
set -u
HTTP=$1 TOKEN=$2 DB=${DB:-postgres}
export PGOPTIONS='-c client_min_messages=warning'
# RESTAPI_URL overrides the origin (https: also set CURL_CA_BUNDLE)
BASE=${RESTAPI_URL:-http://127.0.0.1:$HTTP}
URL=$BASE/v1/traces
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail=0

check() {
  if [ "$3" = "$2" ]; then echo "ok   - $1"; else echo "FAIL - $1: expected '$2', got '$3'"; fail=1; fi
}
post() { curl -s -o "$tmp/out" -w '%{http_code}' --max-time 60 "$@"; }
q() { psql -X -At -q -d "$DB" -c "$1"; }
auth=(-H "Authorization: Bearer $TOKEN")
json=(-H 'Content-Type: application/json')

# $1 = number of spans (10 per trace), $2 = seed for the trace ids
gen() {
  q "SELECT json_build_object('resourceSpans', json_build_array(json_build_object(
      'resource', json_build_object('attributes', json_build_array(
          json_build_object('key', 'service.name', 'value', json_build_object('stringValue', 'http-test')))),
      'scopeSpans', json_build_array(json_build_object(
          'scope', json_build_object('name', 'test'),
          'spans', (SELECT json_agg(json_build_object(
              'traceId', md5('$2' || (i / 10)::text),
              'spanId', lpad(to_hex(i + 1), 16, '0'),
              'parentSpanId', CASE WHEN i % 10 = 0 THEN '' ELSE lpad(to_hex(i - i % 10 + 1), 16, '0') END,
              'name', 'span ' || i, 'kind', 3,
              'startTimeUnixNano', (1795860000000000000 + i * 1000000::bigint)::text,
              'endTimeUnixNano', (1795860000500000000 + i * 1000000::bigint)::text,
              'attributes', json_build_array(
                  json_build_object('key', 'gen_ai.operation.name', 'value', json_build_object('stringValue', 'chat')),
                  json_build_object('key', 'gen_ai.request.model', 'value', json_build_object('stringValue', 'm-test')),
                  json_build_object('key', 'gen_ai.usage.input_tokens', 'value', json_build_object('intValue', (i % 100)::text)),
                  json_build_object('key', 'gen_ai.input.messages', 'value', json_build_object('stringValue', repeat('x', 600))))))
            FROM generate_series(0, $1 - 1) AS i))))))"
}
count() { q "SELECT count(*) FROM agenttrace.agenttrace_spans"; }

# ---- setup
q "CREATE EXTENSION IF NOT EXISTS pg_agenttrace" >/dev/null
q "DO \$\$BEGIN CREATE ROLE otlp_writer; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$"
q "SELECT agenttrace.agenttrace_grant_writer('otlp_writer')" >/dev/null
q "TRUNCATE agenttrace.agenttrace_spans"

gen 10 a > "$tmp/small.json"
gen 10 g > "$tmp/g.json"; gzip -c "$tmp/g.json" > "$tmp/g.json.gz"
gen 100 c > "$tmp/chunked.json"
gen 5000 big > "$tmp/big.json"
echo "# big payload: $(stat -c %s "$tmp/big.json") bytes"

# ---- method, auth, media type
check "GET is rejected" 405 "$(post "${auth[@]}" "$URL")"
check "missing token" 401 "$(post "${json[@]}" --data-binary @"$tmp/small.json" "$URL")"
check "wrong token" 401 "$(post "${json[@]}" -H 'Authorization: Bearer nope' --data-binary @"$tmp/small.json" "$URL")"
check "undecoded Bearer%20 token" 200 "$(post -H "Authorization: Bearer%20$TOKEN" "${json[@]}" --data-binary '{}' "$URL")"
pb=(-H 'Content-Type: application/x-protobuf')
check "malformed protobuf" 400 "$(post "${auth[@]}" "${pb[@]}" --data-binary 'x' "$URL")"
# google.rpc.Status: 0x08 0x03 (code 3 = INVALID_ARGUMENT), then 0x12 <len> message
check "protobuf error body is google.rpc.Status" "0803" "$(head -c 2 "$tmp/out" | od -An -tx1 | tr -d ' \n')"
check "protobuf error mentions cause" 1 "$(grep -ac 'invalid OTLP protobuf request' "$tmp/out")"
printf '' > "$tmp/empty.pb"
check "empty protobuf request (no spans)" 200 "$(post "${auth[@]}" "${pb[@]}" --data-binary @"$tmp/empty.pb" "$URL")"
check "protobuf success body is empty" 0 "$(stat -c %s "$tmp/out")"
check "protobuf response Content-Type" "application/x-protobuf" \
  "$(curl -s -o /dev/null -w '%{content_type}' "${auth[@]}" "${pb[@]}" --data-binary @"$tmp/empty.pb" "$URL")"
check "protobuf 401 uses google.rpc.Status" "0810" \
  "$(curl -s "${pb[@]}" --data-binary @"$tmp/empty.pb" "$URL" | head -c 2 | od -An -tx1 | tr -d ' \n')"
check "unknown encoding" 415 "$(post "${auth[@]}" "${json[@]}" -H 'Content-Encoding: br' --data-binary @"$tmp/small.json" "$URL")"
check "invalid JSON" 400 "$(post "${auth[@]}" "${json[@]}" --data-binary '{"resourceSpans": [' "$URL")"
check "invalid trace id" 400 "$(post "${auth[@]}" "${json[@]}" --data-binary \
  '{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"zz","spanId":"0000000000000001","name":"x","startTimeUnixNano":"1795860000000000000"}]}]}]}' "$URL")"
check "empty body" 400 "$(post "${auth[@]}" "${json[@]}" --data-binary '' "$URL")"
# integrity errors (here: NOT NULL on span_id) are client errors too
check "missing spanId is 400" 400 "$(post "${auth[@]}" "${json[@]}" --data-binary \
  '{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"5b8efff798038103d269b633813fc60c","name":"x","startTimeUnixNano":"1795860000000000000"}]}]}]}' "$URL")"
# only plain "chunked" is a supported transfer coding
check "Transfer-Encoding gzip, chunked" 501 "$(post "${auth[@]}" "${json[@]}" -H 'Transfer-Encoding: gzip, chunked' --data-binary '{}' "$URL")"
check "501 is UNIMPLEMENTED" '"code": 12' "$(grep -o '"code": [0-9]*' "$tmp/out")"
check "Transfer-Encoding xchunked" 501 "$(post "${auth[@]}" "${json[@]}" -H 'Transfer-Encoding: xchunked' --data-binary '{}' "$URL")"

# ---- ingest
check "small batch" 200 "$(post "${auth[@]}" "${json[@]}" --data-binary @"$tmp/small.json" "$URL")"
check "response body" '{}' "$(cat "$tmp/out")"
check "spans stored" 10 "$(count)"
check "resend is idempotent" 200 "$(post "${auth[@]}" "${json[@]}" --data-binary @"$tmp/small.json" "$URL")"
check "no duplicates" 10 "$(count)"
check "gzip body" 200 "$(post "${auth[@]}" "${json[@]}" -H 'Content-Encoding: gzip' --data-binary @"$tmp/g.json.gz" "$URL")"
check "gzip spans stored" 20 "$(count)"
check "corrupt gzip" 400 "$(post "${auth[@]}" "${json[@]}" -H 'Content-Encoding: gzip' --data-binary 'not gzip' "$URL")"
start=$(date +%s.%N)
check "5000-span batch (Expect: 100-continue)" 200 "$(post "${auth[@]}" "${json[@]}" --data-binary @"$tmp/big.json" "$URL")"
echo "# 5000 spans in $(echo "$(date +%s.%N) - $start" | bc) s"
check "big batch stored" 5020 "$(count)"
check "chunked body" 200 "$(post "${auth[@]}" "${json[@]}" -H 'Transfer-Encoding: chunked' --data-binary @"$tmp/chunked.json" "$URL")"
check "chunked spans stored" 5120 "$(count)"

# ---- limits
head -c 9000000 /dev/zero | tr '\0' ' ' > "$tmp/huge.json"
check "body over max_body_size" 413 "$(post "${auth[@]}" "${json[@]}" --data-binary @"$tmp/huge.json" "$URL")"
check "413 is RESOURCE_EXHAUSTED" '"code": 8' "$(grep -o '"code": [0-9]*' "$tmp/out")"
check "chunked body over max_body_size" 413 "$(post "${auth[@]}" "${json[@]}" -H 'Transfer-Encoding: chunked' --data-binary @"$tmp/huge.json" "$URL")"
check "table API 413 uses its own error shape" 413 "$(post -H 'Content-Type: application/json' --data-binary @"$tmp/huge.json" "$BASE/api/http_items")"
check "table API error body" 1 "$(grep -c '^{"error": ' "$tmp/out")"
gzip -c "$tmp/huge.json" > "$tmp/huge.json.gz"
check "gzip bomb over max_body_size" 413 "$(post "${auth[@]}" "${json[@]}" -H 'Content-Encoding: gzip' --data-binary @"$tmp/huge.json.gz" "$URL")"

# ---- runs as pg_restapi.default_role
q "REVOKE EXECUTE ON FUNCTION agenttrace.agenttrace_ingest_otlp(jsonb) FROM otlp_writer"
check "default_role without EXECUTE" 403 "$(post "${auth[@]}" "${json[@]}" --data-binary @"$tmp/small.json" "$URL")"
q "SELECT agenttrace.agenttrace_grant_writer('otlp_writer')" >/dev/null

# ---- concurrency
for s in p1 p2 p3 p4; do gen 50 $s > "$tmp/$s.json"; done
for s in p1 p2 p3 p4; do
  curl -s -o /dev/null -w '%{http_code}\n' --max-time 60 "${auth[@]}" "${json[@]}" \
       --data-binary @"$tmp/$s.json" "$URL" > "$tmp/$s.code" &
done
wait
check "parallel posts" "200 200 200 200" "$(cat "$tmp"/p?.code | xargs)"
check "parallel spans stored" 5320 "$(count)"

# ---- the table REST API still works through the same server
q "DROP TABLE IF EXISTS public.http_items; CREATE TABLE public.http_items (id int PRIMARY KEY, label text);
   INSERT INTO public.http_items VALUES (1, 'one'); GRANT SELECT ON public.http_items TO otlp_writer"
check "REST GET by id" 200 "$(curl -s -o "$tmp/out" -w '%{http_code}' "$BASE/api/http_items/1")"
check "REST body" '{"id":1,"label":"one"}' "$(cat "$tmp/out")"
check "REST 404" 404 "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/http_items/2")"

# ---- X-PG-Role is restricted to pg_restapi.allowed_roles; never superuser
code() { curl -s -o "$tmp/out" -w '%{http_code}' "$@"; }
check "X-PG-Role superuser refused" 403 "$(code -H "X-PG-Role: $(q 'SELECT current_user')" "$BASE/api/http_items/1")"
check "X-PG-Role unlisted refused" 403 "$(code -H 'X-PG-Role: pg_read_all_data' "$BASE/api/http_items/1")"
check "X-PG-Role = default_role ok" 200 "$(code -H 'X-PG-Role: otlp_writer' "$BASE/api/http_items/1")"
q "DO \$\$BEGIN CREATE ROLE rest_reader; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$; GRANT SELECT ON public.http_items TO rest_reader"
q "ALTER SYSTEM SET pg_restapi.allowed_roles = 'rest_reader'" ; q "SELECT pg_reload_conf()" >/dev/null; sleep 1
check "X-PG-Role listed ok" 200 "$(code -H 'X-PG-Role: rest_reader' "$BASE/api/http_items/1")"
q "ALTER SYSTEM SET pg_restapi.api_token = 'tbl'" ; q "SELECT pg_reload_conf()" >/dev/null; sleep 1
check "api_token required" 401 "$(code "$BASE/api/http_items/1")"
check "api_token accepted" 200 "$(code -H 'Authorization: Bearer tbl' "$BASE/api/http_items/1")"
check "OTLP unaffected by api_token" 200 "$(post "${auth[@]}" "${json[@]}" --data '{"resourceSpans":[]}' "$URL")"
q "ALTER SYSTEM SET pg_restapi.default_role = ''" ; q "SELECT pg_reload_conf()" >/dev/null; sleep 1
check "no default_role disables table API" 403 "$(code -H 'Authorization: Bearer tbl' "$BASE/api/http_items/1")"
check "no default_role disables OTLP" 403 "$(post "${auth[@]}" "${json[@]}" --data-binary @"$tmp/small.json" "$URL")"
q "ALTER SYSTEM SET pg_restapi.default_role = '$(q 'SELECT current_user')'" ; q "SELECT pg_reload_conf()" >/dev/null; sleep 1
check "superuser default_role refused (OTLP)" 403 "$(post "${auth[@]}" "${json[@]}" --data-binary @"$tmp/small.json" "$URL")"
check "superuser default_role refused (table API)" 403 "$(code -H 'Authorization: Bearer tbl' "$BASE/api/http_items/1")"
q "ALTER SYSTEM RESET pg_restapi.allowed_roles"; q "ALTER SYSTEM RESET pg_restapi.api_token"; q "ALTER SYSTEM RESET pg_restapi.default_role"; q "SELECT pg_reload_conf()" >/dev/null; sleep 1
q "DROP TABLE public.http_items"

check "server alive" 1 "$(q 'SELECT 1')"
[ $fail = 0 ] && echo "# all tests passed" || echo "# some tests FAILED"
exit $fail
