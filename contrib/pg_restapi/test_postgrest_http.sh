#!/bin/bash
# End-to-end test of the table REST API at /rest/v1: raw HTTP edge cases with
# curl, then unmodified JavaScript and Python client libraries
# (postgrest/js_client_test.mjs, postgrest/py_client_test.py).
#
#   test_postgrest_http.sh <http-port>
#
# Needs a running server with pg_restapi (1.2+) preloaded and:
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
#   pg_restapi.default_role = 'anon'
#   pg_restapi.jwt_secret = '<at least 32 characters>'
#   pg_restapi.rest_schemas = 'public, api'
#   pg_restapi.rest_aggregates = on
# PGHOST/PGPORT/PGUSER must reach it as a superuser; DB defaults to postgres
# (= pg_restapi.database).  Uses curl, python3 and psql.  The client tests
# run when NODE_PATH points at a node_modules with @supabase/supabase-js,
# and when PYTHON names a python with the supabase package.
# RESTAPI_URL overrides the server origin (default http://127.0.0.1:<http-port>),
# e.g. https://127.0.0.1:<port> with CURL_CA_BUNDLE, NODE_EXTRA_CA_CERTS and
# SSL_CERT_FILE naming the CA (see test_tls_http.sh).
set -u
HTTP=$1 DB=${DB:-postgres}
export PGOPTIONS='-c client_min_messages=warning'
ORIGIN=${RESTAPI_URL:-http://127.0.0.1:$HTTP}
BASE=$ORIGIN/rest/v1
DIR=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail=0 pass=0

check() {
  if [ "$3" = "$2" ]; then echo "ok   - $1"; pass=$((pass + 1))
  else echo "FAIL - $1: expected '$2', got '$3'"; fail=1; fi
}
q() { psql -X -At -q -d "$DB" -c "$1"; }
# req <curl args...> -> HTTP code; body in $tmp/out, headers in $tmp/hdr
req() { curl -s -g -o "$tmp/out" -D "$tmp/hdr" -w '%{http_code}' --max-time 30 "$@"; }
js() { python3 -c "import json,sys; d=json.load(open('$tmp/out')); print($1)"; }
hdr() { grep -i "^$1:" "$tmp/hdr" | head -1 | sed 's/^[^:]*: *//; s/\r$//'; }
setup() { psql -X -q -d "$DB" -f "$DIR/postgrest/setup.sql" >/dev/null || { echo "setup failed"; exit 1; }; }
jwt() { q "SELECT pg_restapi_jwt_sign('$1'::jsonb)"; }

setup
ANON=$(jwt '{"role": "anon"}')
ALICE=$(jwt '{"role": "authenticated", "sub": "alice"}')
BOB=$(jwt '{"role": "authenticated", "sub": "bob"}')
SERVICE=$(jwt '{"role": "service_role"}')
EXPIRED=$(jwt '{"role": "authenticated", "sub": "alice", "exp": 1000}')
AA=(-H "apikey: $ANON" -H "Authorization: Bearer $ALICE")
SR=(-H "Authorization: Bearer $SERVICE")
JSON=(-H 'Content-Type: application/json')

# ---------------------------------------------------------------- reads
check "GET table" 200 "$(req "$BASE/cities?select=id,name&order=id")"
check "rows" 6 "$(js 'len(d)')"
check "Content-Range" "0-5/*" "$(hdr Content-Range)"
check "Content-Type" "application/json; charset=utf-8" "$(hdr Content-Type)"
check "count=exact + limit -> 206" 206 "$(req -H 'Prefer: count=exact' "$BASE/cities?select=id&limit=2&offset=1")"
check "Content-Range with count" "1-2/6" "$(hdr Content-Range)"
check "Preference-Applied" "count=exact" "$(hdr Preference-Applied)"
check "Range header" 200 "$(req -H 'Range-Unit: items' -H 'Range: 2-3' "$BASE/cities?select=id&order=id")"
check "Range header rows" "[3, 4]" "$(js '[r["id"] for r in d]')"
check "Range header Content-Range" "2-3/*" "$(hdr Content-Range)"
check "offset past the end with count -> 416" 416 "$(req -H 'Prefer: count=exact' "$BASE/cities?offset=50")"
check "416 code" PGRST103 "$(js 'd["code"]')"
check "HEAD" 200 "$(req -X HEAD -H 'Prefer: count=exact' "$BASE/cities")"
check "HEAD has no body" 0 "$(stat -c %s "$tmp/out")"
check "HEAD Content-Range" "0-5/6" "$(hdr Content-Range)"
check "max rows (rest_max_rows) applies" 200 "$(req "$BASE/cities?limit=100000")"
check "singular object" '{"id":1,"name":"Paris"}' "$(req -H 'Accept: application/vnd.pgrst.object+json' "$BASE/cities?select=id,name&id=eq.1" >/dev/null; cat "$tmp/out")"
check "singular Content-Type" "application/vnd.pgrst.object+json; charset=utf-8" "$(hdr Content-Type)"
check "singular with 0 rows -> 406" 406 "$(req -H 'Accept: application/vnd.pgrst.object+json' "$BASE/cities?id=eq.0")"
check "406 PGRST116" "PGRST116 The result contains 0 rows" "$(js 'd["code"] + " " + d["details"]')"
check "object nulls=stripped" '{"id":6}' "$(req -H 'Accept: application/vnd.pgrst.object+json;nulls=stripped' "$BASE/cities?select=id,population,meta&id=eq.6" >/dev/null; cat "$tmp/out")"
check "array nulls=stripped" '[{"id":6}]' "$(req -H 'Accept: application/vnd.pgrst.array+json;nulls=stripped' "$BASE/cities?select=id,population&id=eq.6" >/dev/null; cat "$tmp/out")"
check "csv" 200 "$(req -H 'Accept: text/csv' "$BASE/countries?select=id,name&order=id&id=lte.2")"
check "csv body" "id,name|1,France|2,Japan" "$(tr '\n' '|' < "$tmp/out")"
check "unsupported Accept -> 406 PGRST107" 406 "$(req -H 'Accept: application/xml' "$BASE/cities")"
check "Accept with q-values" 200 "$(req -H 'Accept: application/xml;q=0.9, application/json' "$BASE/cities?limit=1")"
check "in.() with quoted values" 200 "$(req "$BASE/cities?select=name&name=in.(%22Sao%20Paulo%22,%22O'Brien%20%5C%22Town%5C%22%22,%22a,b%22)&order=id")"
check "in.() rows" "['Sao Paulo', 'O\\'Brien \"Town\"']" "$(js '[r["name"] for r in d]')"
check "or with quoted value containing , and ()" 200 "$(req "$BASE/cities?select=id&or=(meta->>note.eq.%22a,b%20(c)%22,id.eq.1)&order=id")"
check "or rows" "[1, 5]" "$(js '[r["id"] for r in d]')"
check "not.or" 200 "$(req "$BASE/cities?select=id&not.or=(id.gt.2,population.is.null)&order=id")"
check "not.or rows" "[1, 2]" "$(js '[r["id"] for r in d]')"
check "nested and/or/not" 200 "$(req "$BASE/cities?select=id&or=(and(country_id.eq.1,name.not.eq.Paris),id.eq.3)&order=id")"
check "nested rows" "[2, 3]" "$(js '[r["id"] for r in d]')"
check "eq(any)" 200 "$(req "$BASE/cities?select=id&id=eq(any).%7B1,3%7D&order=id")"
check "eq(any) rows" "[1, 3]" "$(js '[r["id"] for r in d]')"
check "like(all)" 200 "$(req "$BASE/cities?select=id&name=like(all).%7BP*,*s%7D")"
check "like(all) rows" "[1]" "$(js '[r["id"] for r in d]')"
check "is.unknown on boolean" 200 "$(req "${SR[@]}" "$BASE/todos?select=id&done=is.unknown")"
check "isdistinct" 200 "$(req "$BASE/cities?select=id&country_id=isdistinct.1&order=id")"
check "isdistinct rows" "[3, 4, 5, 6]" "$(js '[r["id"] for r in d]')"
check "fts with config" 200 "$(req "$BASE/cities?select=id&fts=fts(english).tokyo%20%7C%20osaka&order=id")"
check "fts rows" "[3, 4]" "$(js '[r["id"] for r in d]')"
check "quoted identifiers (table, columns)" 200 "$(req "$BASE/Weird%20%22Name%22?select=%22a%20b%22,x:%22c,d%22&id=eq.1")"
check "quoted identifier values" '[{"a b":"x y","x":"p,q"}]' "$(cat "$tmp/out")"
check "quoted filter key" 200 "$(req "$BASE/Weird%20%22Name%22?select=id&%22a%20b%22=eq.x%20y")"
check "quoted filter key rows" 1 "$(js 'len(d)')"
check "order nullslast + json path order" 200 "$(req "$BASE/cities?select=id&order=meta->>rank.desc.nullslast,id")"
check "order rows" "[2, 1, 3, 5, 4, 6]" "$(js '[r["id"] for r in d]')"
check "embedded order/limit/offset" 200 "$(req "$BASE/countries?select=id,cities(id)&id=eq.1&cities.order=id.desc&cities.limit=1&cities.offset=1")"
check "embedded rows" "[{'id': 1}]" "$(js 'd[0]["cities"]')"
check "embed with !inner and filter on nested embed" 200 "$(req "$BASE/directors?select=name,films!inner(title,roles!inner(actors!inner(name)))&films.roles.actors.name=eq.Mifune")"
check "nested inner rows" "['Kurosawa']" "$(js '[r["name"] for r in d]')"
check "m2m hint by junction table" 200 "$(req "$BASE/actors?select=name,films!roles(title)&id=eq.2")"
check "m2m hint rows" "['Rashomon', 'Ikiru']" "$(js '[f["title"] for f in d[0]["films"]]')"
check "embed alias filter" 200 "$(req "$BASE/countries?select=id,big:cities!inner(name)&big.population=gt.10000000&order=id")"
check "embed alias rows" "[2, 3]" "$(js '[r["id"] for r in d]')"
check "view" 200 "$(req "$BASE/big_cities?select=name&order=population.desc&limit=1")"
check "view rows" "Tokyo" "$(js 'd[0]["name"]')"
check "view embeds its base table's FK target" 200 "$(req "$BASE/city_view?select=city_name,countries(name)&id=eq.3")"
check "  rows" "[{'city_name': 'Tokyo', 'countries': {'name': 'Japan'}}]" "$(js 'd')"
check "table embeds a view (one-to-many)" 200 "$(req "$BASE/countries?select=name,city_view(city_name)&id=eq.2&city_view.order=id")"
check "  rows" "['Tokyo', 'Osaka']" "$(js '[c["city_name"] for c in d[0]["city_view"]]')"
check "view over a private table" 200 "$(req "$BASE/cities?select=name,notes_v(body)&id=eq.1&notes_v.order=id")"
check "  rows" "['note on Paris', 'second']" "$(js '[n["body"] for n in d[0]["notes_v"]]')"
check "view to view" 200 "$(req "$BASE/notes_v?select=body,city_view(city_name)&id=eq.3")"
check "  rows" "Tokyo" "$(js 'd[0]["city_view"]["city_name"]')"
check "Accept-Profile api" 200 "$(req -H 'Accept-Profile: api' "$BASE/items?select=id")"
check "Content-Profile response header" "api" "$(hdr Content-Profile)"
check "embedded count: rel(count)" 200 "$(req "$BASE/countries?select=name,cities(count)&order=id")"
check "  rows" "[[{'count': 2}], [{'count': 2}], [{'count': 1}], [{'count': 0}]]" "$(js '[r["cities"] for r in d]')"
check "aggregate GROUP BY" 200 "$(req "$BASE/cities?select=country_id,count(),population.max()&country_id=not.is.null&order=country_id")"
check "aggregate rows" "[{'country_id': 1, 'count': 2, 'max': 2100000}, {'country_id': 2, 'count': 2, 'max': 14000000}, {'country_id': 3, 'count': 1, 'max': 12300000}]" "$(js 'd')"

# ---------------------------------------------------------------- errors
check "unknown table -> 404 PGRST205" 404 "$(req "$BASE/nope")"
check "PGRST205 shape" "PGRST205|None|None|Could not find the table 'public.nope' in the schema cache" \
  "$(js 'd["code"]+"|"+str(d["details"])+"|"+str(d["hint"])+"|"+d["message"]')"
check "unknown schema -> 406 PGRST106" 406 "$(req -H 'Accept-Profile: hidden' "$BASE/stuff")"
check "PGRST106" PGRST106 "$(js 'd["code"]')"
check "schema-qualified path is not a table" 404 "$(req "$BASE/hidden.stuff")"
check "no traversal" 404 "$(req "$BASE/..%2Fhidden/stuff")"
check "bad select -> PGRST100" 400 "$(req "$BASE/cities?select=name,countries(name")"
check "PGRST100" PGRST100 "$(js 'd["code"]')"
check "bad operator" 400 "$(req "$BASE/cities?name=foo.bar")"
check "filter without operator" 400 "$(req "$BASE/cities?name=Paris")"
check "bad order" 400 "$(req "$BASE/cities?order=name.sideways")"
check "bad limit" 400 "$(req "$BASE/cities?limit=-1")"
check "bad logic tree" 400 "$(req "$BASE/cities?or=(id.eq.1,name.eq.x")"
check "bad in list" 400 "$(req "$BASE/cities?id=in.(1,2")"
check "bad is value" 400 "$(req "$BASE/cities?id=is.maybe")"
check "too deep nesting" 400 "$(req "$BASE/cities?or=$(printf 'and(%.0s' $(seq 40))id.eq.1$(printf ')%.0s' $(seq 40)))")"
check "%00 in query" 400 "$(req "$BASE/cities?name=eq.a%00b")"
check "unknown embed filter -> PGRST108" 400 "$(req "$BASE/cities?select=name&films.id=eq.1")"
check "PGRST108" PGRST108 "$(js 'd["code"]')"
check "no relationship -> PGRST200" 400 "$(req "$BASE/cities?select=name,films(title)")"
check "ambiguous self-reference by table name" 200 "$(req "$BASE/employees?select=name,employees(name)&id=eq.1")"
check "type error -> 22P02 400" 400 "$(req "$BASE/cities?id=eq.abc")"
check "22P02" 22P02 "$(js 'd["code"]')"
check "unknown method -> 405" 405 "$(req -X TRACE "$BASE/cities")"
check "POST to OpenAPI root -> 405" 405 "$(req -X POST "$BASE/")"
check "strict handling, invalid preference -> PGRST122" 400 "$(req -H 'Prefer: handling=strict, bogus=1' "$BASE/cities")"
check "lenient handling ignores it" 200 "$(req -H 'Prefer: bogus=1' "$BASE/cities")"
check "Prefer timezone" '"2026-01-01T09:00:00+09:00"' "$(req -H 'Prefer: timezone=Asia/Tokyo' -H 'Accept: application/vnd.pgrst.object+json' "$BASE/cities?select=created_at&id=eq.1" >/dev/null; js 'json.dumps(d["created_at"])')"
check "  Preference-Applied" "timezone=Asia/Tokyo" "$(hdr Preference-Applied)"

# ---------------------------------------------------------------- injection attempts
check "column name injection is an unknown column" 400 "$(req "$BASE/cities?select=%22name%22%22;DROP%20TABLE%20cities;--%22")"
check "  -> 42703" 42703 "$(js 'd["code"]')"
check "unquoted column name with ; rejected by parser" 400 "$(req "$BASE/cities?select=name;drop%20table%20cities")"
check "filter value injection is a value" 200 "$(req "$BASE/cities?name=eq.x';DROP%20TABLE%20cities;--")"
check "  -> no rows" 0 "$(js 'len(d)')"
check "filter key injection" 400 "$(req "$BASE/cities?id);DROP%20TABLE%20cities;--=eq.1")"
check "cast injection" 400 "$(req "$BASE/cities?select=id::int);drop%20table%20cities;--")"
check "cast with SQL words rejected" 400 "$(req "$BASE/cities?select=id::int%20as%20x%20from%20pg_authid%20where%20true")"
check "  -> PGRST100" PGRST100 "$(js 'd["code"]')"
check "multi-word type cast" 200 "$(req "$BASE/cities?select=p:population::double%20precision&id=eq.1")"
check "JSON key injection is a key" 200 "$(req "$BASE/cities?select=x:meta->>%22rank');drop%20table%20cities;--%22&id=eq.1")"
check "  -> null" "[{'x': None}]" "$(js 'd')"
check "fts config injection" 400 "$(req "$BASE/cities?fts=fts(english'::regconfig);drop%20table%20cities;--).x")"
check "order injection" 400 "$(req "$BASE/cities?order=id;drop%20table%20cities")"
check "alias with quotes" 200 "$(req "$BASE/cities?select=%22a%22%22b%22:id&id=eq.1")"
check "  -> key" '[{"a\"b":1}]' "$(cat "$tmp/out")"
check "in-list element injection is a value" 400 "$(req "$BASE/cities?id=in.(1,2%7D'%3Bdrop%20table%20cities)")"
check "  -> 22P02" 22P02 "$(js 'd["code"]')"
check "in-list text element with } and quotes" 200 "$(req "$BASE/cities?name=in.(%22x%7D,%5C%22y%22,Paris)")"
check "  -> one row" 1 "$(js 'len(d)')"
check "embed hint injection" 400 "$(req "$BASE/cities?select=countries!%22x;drop%22(name)")"
check "table name injection" 404 "$(req "$BASE/cities%22;drop%20table%20cities;--")"
check "rpc name injection" 404 "$(req "$BASE/rpc/add_them(1,2);--")"
check "cities still there" 6 "$(q "SELECT count(*) FROM cities")"

# ---------------------------------------------------------------- auth, privileges, RLS
check "expired JWT -> 401 PGRST301" 401 "$(req -H "Authorization: Bearer $EXPIRED" "$BASE/cities")"
check "PGRST301" PGRST301 "$(js 'd["code"]')"
check "WWW-Authenticate on 401" "Bearer" "$(hdr WWW-Authenticate)"
check "anon on a private table -> 401" 401 "$(req -H "apikey: $ANON" "$BASE/secrets")"
check "authenticated on a private table -> 403" 403 "$(req "${AA[@]}" "$BASE/secrets")"
check "service_role reads it" 200 "$(req "${SR[@]}" "$BASE/secrets")"
check "RLS: alice sees 2 todos" 2 "$(req "${AA[@]}" "$BASE/todos" >/dev/null; js 'len(d)')"
check "RLS: bob sees 1 todo" 1 "$(req -H "Authorization: Bearer $BOB" "$BASE/todos" >/dev/null; js 'len(d)')"
check "RLS: service_role (BYPASSRLS) sees 3" 3 "$(req "${SR[@]}" "$BASE/todos" >/dev/null; js 'len(d)')"
check "RLS: insert as alice, owner from sub" 201 "$(req "${AA[@]}" "${JSON[@]}" -H 'Prefer: return=representation' -X POST -d '{"task":"t"}' "$BASE/todos?select=owner")"
check "  -> owner" alice "$(js 'd[0]["owner"]')"
check "RLS: alice inserting bob's -> 403" 403 "$(req "${AA[@]}" "${JSON[@]}" -X POST -d '{"task":"t","owner":"bob"}' "$BASE/todos")"
check "RLS: alice deleting bob's affects 0" "*/0" "$(req "${AA[@]}" -H 'Prefer: count=exact' -X DELETE "$BASE/todos?owner=eq.bob" >/dev/null; hdr Content-Range)"
check "request.jwt.claims in SQL" "alice authenticated GET" "$(req "${AA[@]}" "$BASE/rpc/whoami" >/dev/null; js 'd["sub"]+" "+d["role"]+" "+d["method"]')"

# ---------------------------------------------------------------- mutations
check "insert object, return=minimal" 201 "$(req "${SR[@]}" "${JSON[@]}" -X POST -d '{"id":20,"name":"Twenty"}' "$BASE/countries")"
check "  -> empty body" 0 "$(stat -c %s "$tmp/out")"
check "insert, headers-only -> Location" "/countries?id=eq.21" "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: return=headers-only' -X POST -d '{"id":21,"name":"x"}' "$BASE/countries" >/dev/null; hdr Location)"
check "insert array" 201 "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: return=representation' -X POST -d '[{"id":22,"name":"a"},{"id":23,"name":"b"}]' "$BASE/countries?select=id")"
check "  -> rows" "[22, 23]" "$(js '[r["id"] for r in d]')"
check "insert empty array" 201 "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: return=representation' -X POST -d '[]' "$BASE/countries")"
check "  -> []" "[]" "$(cat "$tmp/out")"
check "insert {} uses defaults" 201 "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: return=representation' -X POST -d '{}' "$BASE/events?select=kind,at")"
check "  -> defaults" "[{'kind': 'info', 'at': 42}]" "$(js 'd')"
check "insert mismatched keys -> PGRST102" 400 "$(req "${SR[@]}" "${JSON[@]}" -X POST -d '[{"id":24},{"name":"x"}]' "$BASE/countries")"
check "insert invalid JSON -> PGRST102" 400 "$(req "${SR[@]}" "${JSON[@]}" -X POST -d '{"id":' "$BASE/countries")"
check "insert scalar JSON -> PGRST102" 400 "$(req "${SR[@]}" "${JSON[@]}" -X POST -d '42' "$BASE/countries")"
check "insert non-JSON content type -> 415" 415 "$(req "${SR[@]}" -H 'Content-Type: text/plain' -X POST -d 'x' "$BASE/countries")"
check "insert unknown columns= -> PGRST204" 400 "$(req "${SR[@]}" "${JSON[@]}" -X POST -d '{"id":25}' "$BASE/countries?columns=id,bogus")"
check "insert FK violation -> 409 23503" 409 "$(req "${SR[@]}" "${JSON[@]}" -X POST -d '{"name":"x","country_id":999}' "$BASE/cities")"
check "upsert merge" 201 "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: resolution=merge-duplicates, return=representation' -X POST -d '{"id":20,"name":"Twenty!"}' "$BASE/countries")"
check "  -> merged" "Twenty!" "$(js 'd[0]["name"]')"
check "  Preference-Applied" "resolution=merge-duplicates, return=representation" "$(hdr Preference-Applied)"
check "upsert ignore" "[]" "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: resolution=ignore-duplicates, return=representation' -X POST -d '{"id":20,"name":"no"}' "$BASE/countries" >/dev/null; cat "$tmp/out")"
check "PATCH" 204 "$(req "${SR[@]}" "${JSON[@]}" -X PATCH -d '{"code":"TW"}' "$BASE/countries?id=eq.20")"
check "PATCH representation" 200 "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: return=representation' -X PATCH -d '{"name":"N2"}' "$BASE/countries?id=in.(20,21)&select=id,name")"
check "  -> rows" 2 "$(js 'len(d)')"
check "PATCH array body -> PGRST102" 400 "$(req "${SR[@]}" "${JSON[@]}" -X PATCH -d '[{"code":"x"}]' "$BASE/countries?id=eq.20")"
check "PATCH with order+limit" 200 "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: return=representation' -X PATCH -d '{"code":"LM"}' "$BASE/countries?id=gte.20&order=id.desc&limit=1&select=id")"
check "  -> one row" "[23]" "$(js '[r["id"] for r in d]')"
check "PUT insert" 200 "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: return=representation' -X PUT -d '{"id":30,"name":"Put"}' "$BASE/countries?id=eq.30")"
check "PUT update" 204 "$(req "${SR[@]}" "${JSON[@]}" -X PUT -d '{"id":30,"name":"Put2","code":null}' "$BASE/countries?id=eq.30")"
check "  -> updated" Put2 "$(q "SELECT name FROM countries WHERE id = 30")"
check "PUT key mismatch -> PGRST115" 400 "$(req "${SR[@]}" "${JSON[@]}" -X PUT -d '{"id":31,"name":"x"}' "$BASE/countries?id=eq.30")"
check "PUT without PK filter -> 405 PGRST105" 405 "$(req "${SR[@]}" "${JSON[@]}" -X PUT -d '{"id":30}' "$BASE/countries?name=eq.x")"
check "PUT with limit -> PGRST114" 400 "$(req "${SR[@]}" "${JSON[@]}" -X PUT -d '{"id":30}' "$BASE/countries?id=eq.30&limit=1")"
check "DELETE with count" "*/3" "$(req "${SR[@]}" -H 'Prefer: count=exact' -X DELETE "$BASE/countries?id=in.(21,22,23)" >/dev/null; hdr Content-Range)"
check "max-affected strict" 400 "$(req "${SR[@]}" -H 'Prefer: handling=strict, max-affected=1' -X DELETE "$BASE/countries?id=gte.20")"
check "  -> rolled back" 2 "$(q "SELECT count(*) FROM countries WHERE id >= 20")"
check "tx=rollback" 201 "$(req "${SR[@]}" "${JSON[@]}" -H 'Prefer: tx=rollback' -X POST -d '{"id":40,"name":"x"}' "$BASE/countries")"
check "  -> not stored" 0 "$(q "SELECT count(*) FROM countries WHERE id = 40")"
check "single object on mutation with 2 rows -> 406, rolled back" 406 "$(req "${SR[@]}" "${JSON[@]}" -H 'Accept: application/vnd.pgrst.object+json' -H 'Prefer: return=representation' -X PATCH -d '{"name":"ZZ"}' "$BASE/countries?id=gte.20")"
check "  -> unchanged" 0 "$(q "SELECT count(*) FROM countries WHERE name = 'ZZ'")"
check "GET is read-only" 405 "$(req "${AA[@]}" "$BASE/rpc/insert_city?name=x")"

# ---------------------------------------------------------------- RPC
check "rpc GET scalar" 3 "$(req "$BASE/rpc/add_them?a=1&b=2" >/dev/null; cat "$tmp/out")"
check "rpc POST named args" 15 "$(req "${JSON[@]}" -X POST -d '{"a":5}' "$BASE/rpc/add_them" >/dev/null; cat "$tmp/out")"
check "rpc unknown arg -> 404 PGRST202" 404 "$(req "${JSON[@]}" -X POST -d '{"zzz":5}' "$BASE/rpc/add_them")"
check "  message" "Could not find the function public.add_them(zzz) in the schema cache" "$(js 'd["message"]')"
check "rpc overload ambiguity -> 300 PGRST203" 300 "$(req "${JSON[@]}" -X POST -d '{"a":"1"}' "$BASE/rpc/overloaded")"
check "rpc SRF filtered" 200 "$(req "$BASE/rpc/stats?n=5&sq=gt.4&order=i.desc&limit=2")"
check "  rows" "[5, 4]" "$(js '[r["i"] for r in d]')"
check "rpc params=single-object" 200 "$(req "${JSON[@]}" -H 'Prefer: params=single-object' -X POST -d '{"k":[1]}' "$BASE/rpc/echo_json")"
check "rpc void -> 204" 204 "$(req -X POST "$BASE/rpc/do_nothing")"
check "rpc response.status / headers" "202 yes" "$(req -X POST "$BASE/rpc/set_status" >/dev/null; echo "$(head -1 "$tmp/hdr" | cut -d' ' -f2) $(hdr X-Custom)")"
check "rpc RAISE PGRST" "402 Nerd Rage" "$(req -X POST "$BASE/rpc/fail_custom" >/dev/null; echo "$(head -1 "$tmp/hdr" | cut -d' ' -f2) $(hdr X-Powered-By)")"
check "rpc PATCH -> 405" 405 "$(req -X PATCH "$BASE/rpc/add_them")"

# ---------------------------------------------------------------- OpenAPI
check "OpenAPI" 200 "$(req "$BASE/")"
check "swagger 2.0" "2.0" "$(js 'd["swagger"]')"
check "lists readable tables and functions" "True True" "$(js '"/cities" in d["paths"], "/rpc/add_them" in d["paths"]')"
check "hides tables anon cannot access" "False False" "$(js '"/secrets" in d["paths"], "/todos" in d["paths"]')"
check "definitions" "True" "$(js '"population" in d["definitions"]["cities"]["properties"]')"
check "OpenAPI per profile" "True" "$(req -H 'Accept-Profile: api' "$BASE/" >/dev/null; js '"/items" in d["paths"]')"

echo "curl: $pass passed$([ $fail = 0 ] || echo ', some FAILED')"

# ---------------------------------------------------------------- clients
if [ -n "${NODE_PATH:-}" ] && [ -d "$NODE_PATH/@supabase/supabase-js" ]; then
  setup
  node "$DIR/postgrest/js_client_test.mjs" "$ORIGIN" "$ANON" "$ALICE" "$BOB" "$SERVICE" || fail=1
else
  echo "skip - js client (set NODE_PATH to a node_modules with @supabase/supabase-js)"
fi
if [ -n "${PYTHON:-}" ] && "$PYTHON" -c 'import supabase' 2>/dev/null; then
  setup
  "$PYTHON" "$DIR/postgrest/py_client_test.py" "$ORIGIN" "$ANON" "$ALICE" "$SERVICE" || fail=1
else
  echo "skip - py client (set PYTHON to a python with the supabase package)"
fi
setup
exit $fail
