#!/bin/bash
# End-to-end test of JavaScript edge functions (contrib/pg_js) served at
# /functions/v1/<name> by pg_restapi.
#
#   test_functions_js_http.sh <http-port> [<helper-port>]
#
# Needs a running server with pg_restapi and pg_js available, and:
#   shared_preload_libraries = 'pg_restapi'
#   pg_restapi.port = <http-port>
#   pg_restapi.listen_address = '127.0.0.1'
#   pg_restapi.workers = 2 (or more, to run the functions in several workers)
# PGHOST/PGPORT/PGUSER must reach it as a superuser; DB defaults to postgres
# (= pg_restapi.database).  Uses curl, python3 and psql.  A local helper HTTP
# server (fetch target) listens on <helper-port> (default http-port + 1).
# The settings changed here are reset at the end.
set -u
HTTP=$1 HELPER=${2:-$(( $1 + 1 ))} DB=${DB:-postgres}
export PGOPTIONS='-c client_min_messages=warning'
BASE=${RESTAPI_URL:-http://127.0.0.1:$HTTP}
tmp=$(mktemp -d)
helper_pid=
trap '[ -n "$helper_pid" ] && kill $helper_pid 2>/dev/null; rm -rf "$tmp"' EXIT
fail=0

check() {
  if [ "$3" = "$2" ]; then echo "ok   - $1"; else echo "FAIL - $1: expected '$2', got '$3'"; fail=1; fi
}
q() { psql -X -At -q -d "$DB" -c "$1"; }
js() { python3 -c "import json,sys; d=json.load(open('$tmp/out')); print($1)"; }

# ---- helper HTTP server: the fetch() target
cat > "$tmp/helper.py" <<'EOF'
import json, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def reply(self, code, body, ctype='application/json', extra=()):
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(body)))
        for k, v in extra:
            self.send_header(k, v)
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)
    def handle_any(self):
        n = int(self.headers.get('Content-Length') or 0)
        body = self.rfile.read(n) if n else b''
        if self.path.startswith('/echo'):
            self.reply(200, json.dumps({'method': self.command, 'path': self.path,
                                        'auth': self.headers.get('X-Token'),
                                        'body': body.decode('utf-8', 'replace')}).encode())
        elif self.path == '/redirect':
            self.reply(302, b'', 'text/plain', [('Location', '/echo/redirected')])
        elif self.path == '/big':
            self.reply(200, b'x' * (2 * 1024 * 1024), 'text/plain')
        elif self.path == '/slow':
            time.sleep(3)
            self.reply(200, b'late', 'text/plain')
        else:
            self.reply(404, b'{"error": "nope"}')
    do_GET = do_POST = do_PUT = do_DELETE = do_HEAD = handle_any

ThreadingHTTPServer(('127.0.0.1', int(sys.argv[1])), H).serve_forever()
EOF
python3 "$tmp/helper.py" "$HELPER" 2>/dev/null & helper_pid=$!

# ---- setup
q "CREATE EXTENSION IF NOT EXISTS pg_restapi; ALTER EXTENSION pg_restapi UPDATE;
   CREATE EXTENSION IF NOT EXISTS pg_js" >/dev/null
q "DO \$\$BEGIN CREATE ROLE anon NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$;
   DO \$\$BEGIN CREATE ROLE authenticated NOLOGIN; EXCEPTION WHEN duplicate_object THEN NULL; END\$\$" >/dev/null
q "ALTER SYSTEM SET pg_restapi.functions_schema = 'functions'" >/dev/null
q "ALTER SYSTEM SET pg_restapi.jwt_secret = 'js-test-secret-0123456789-0123456789'" >/dev/null
q "ALTER SYSTEM SET pg_js.fetch_allowed_hosts = '127.0.0.1:$HELPER'" >/dev/null
q "ALTER SYSTEM SET pg_js.fetch_timeout = '1500ms'" >/dev/null
q "ALTER SYSTEM SET pg_js.fetch_max_bytes = '1MB'" >/dev/null
q "SELECT pg_reload_conf()" >/dev/null
sleep 1
q "DROP SCHEMA IF EXISTS functions CASCADE; CREATE SCHEMA functions;
   GRANT USAGE ON SCHEMA functions TO authenticated, anon;
   DROP TABLE IF EXISTS public.js_notes;
   CREATE TABLE public.js_notes (id serial PRIMARY KEY, owner text NOT NULL DEFAULT current_setting('request.jwt.claims', true)::jsonb->>'sub', body text);
   ALTER TABLE public.js_notes ENABLE ROW LEVEL SECURITY;
   CREATE POLICY own ON public.js_notes USING (owner = current_setting('request.jwt.claims', true)::jsonb->>'sub');
   GRANT SELECT, INSERT ON public.js_notes TO authenticated; GRANT USAGE ON SEQUENCE js_notes_id_seq TO authenticated;
   SELECT pg_js_env_set('GREETING_KEY', 's3cr3t-value')" >/dev/null

# handler style: default export with fetch(req, env, ctx)
q "CREATE FUNCTION functions.hello(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    let name = url.searchParams.get('name') || 'world';
    if (req.method === 'POST') name = (await req.json()).name;
    return Response.json({ hello: name, method: req.method, path: url.pathname,
                           ua: req.headers.get('user-agent'), auth: req.headers.get('authorization'),
                           sub: ctx.claims.sub, role: ctx.role }, { status: 201, headers: { 'X-Edge': 'yes' } });
  }
}
\$js\$" >/dev/null
# binary in / out
q "CREATE FUNCTION functions.bin(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
export default async function (req) {
  const b = new Uint8Array(await req.arrayBuffer());
  const out = new Uint8Array(b.length + 1);
  out.set(b); out[b.length] = 0xff;
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', b));
  return new Response(out, { headers: { 'content-type': 'application/x-bin',
    'x-sha256': [...digest].map(x => x.toString(16).padStart(2, '0')).join('') } });
}
\$js\$" >/dev/null
# custom status, plain text, cookies, hop-by-hop header dropped
q "CREATE FUNCTION functions.tea_pot(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
export default { fetch: () => new Response('short and stout', { status: 418,
  headers: [['set-cookie', 'a=1'], ['set-cookie', 'b=2'], ['connection', 'close'], ['x-multi', 'p']] }) }
\$js\$" >/dev/null
# async + timers + fetch to the helper
q "CREATE FUNCTION functions.proxy(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
export default {
  async fetch(req) {
    await new Promise((r) => setTimeout(r, 20));
    const target = new URL(req.url).searchParams.get('to');
    try {
      const r = await fetch('http://127.0.0.1:${HELPER}' + target, { method: 'POST', body: 'ping',
                            headers: { 'x-token': 'abc' } });
      return Response.json({ status: r.status, redirected: r.redirected, data: await r.json() });
    } catch (e) {
      return Response.json({ error: e.message }, { status: 502 });
    }
  }
}
\$js\$" >/dev/null
# SQL access as the caller, secrets, plain-body style (request jsonb)
q "CREATE FUNCTION functions.notes(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
  if (request.method === 'POST')
    await sql\`insert into public.js_notes (body) values (\${request.body.text})\`;
  const rows = await sql\`select body, owner from public.js_notes order by id\`;
  const who = (await db.query('select current_user as u')).rows[0].u;
  return { who, rows, secret: env.get('GREETING_KEY') ? 'present' : 'missing', viaProp: env.GREETING_KEY === env.get('GREETING_KEY') };
\$js\$" >/dev/null
q "CREATE FUNCTION functions.crash(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
export default { fetch() { throw new Error('secret internal detail /etc/passwd'); } }
\$js\$;
   CREATE FUNCTION functions.badsql(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
  return await sql\`select * from no_such_table\`;
\$js\$;
   CREATE FUNCTION functions.spin(request jsonb) RETURNS jsonb LANGUAGE js SET pg_js.time_limit = '300ms' AS \$js\$
  for (;;) {}
\$js\$;
   CREATE FUNCTION functions.pid(request jsonb) RETURNS jsonb LANGUAGE js AS \$js\$
  globalThis.calls = (globalThis.calls || 0) + 1;
  return { pid: (await sql\`select pg_backend_pid() as p\`)[0].p, calls: globalThis.calls };
\$js\$" >/dev/null

TU=$(q "SET pg_restapi.jwt_secret = 'js-test-secret-0123456789-0123456789'; SELECT pg_restapi_jwt_sign('{\"role\": \"authenticated\", \"sub\": \"user-1\", \"exp\": 4102444800}')" | tail -1)
TV=$(q "SET pg_restapi.jwt_secret = 'js-test-secret-0123456789-0123456789'; SELECT pg_restapi_jwt_sign('{\"role\": \"authenticated\", \"sub\": \"user-2\", \"exp\": 4102444800}')" | tail -1)
fn() { curl -s -o "$tmp/out" -D "$tmp/hdr" -w '%{http_code} %{content_type}' --max-time 30 -H "Authorization: Bearer $TU" "$@"; }
hdr() { grep -i "^$1:" "$tmp/hdr" | sed 's/^[^:]*: *//; s/\r$//' | paste -sd'|'; }

# ---- requests and responses
check "GET json" "201 application/json" "$(fn -A 'edge-test/1' "$BASE/functions/v1/hello/sub/path?name=Ada")"
check "request fields" "Ada GET /functions/v1/hello/sub/path edge-test/1 None user-1 authenticated" \
  "$(js "' '.join(str(x) for x in [d['hello'], d['method'], d['path'], d['ua'], d['auth'], d['sub'], d['role']])")"
check "custom header passed" "yes" "$(hdr x-edge)"
check "CORS header not duplicated" "*" "$(hdr access-control-allow-origin)"
check "POST json" "201" "$(fn -H 'Content-Type: application/json' --data-binary '{"name": "Grace"}' "$BASE/functions/v1/hello" | cut -d' ' -f1)"
check "POST body read" "Grace POST" "$(js "d['hello'] + ' ' + d['method']")"
python3 -c "import sys; sys.stdout.buffer.write(bytes(range(256)) * 4)" > "$tmp/bin"
check "binary body round trip" "200 application/x-bin" "$(fn -H 'Content-Type: application/octet-stream' --data-binary @"$tmp/bin" "$BASE/functions/v1/bin")"
check "binary bytes exact" "1025 ff" "$(python3 -c "d=open('$tmp/out','rb').read(); print(len(d), d[-1:].hex()) if d[:1024]==open('$tmp/bin','rb').read() else print('mismatch')")"
check "digest of binary body" "$(sha256sum "$tmp/bin" | cut -d' ' -f1)" "$(hdr x-sha256)"
check "custom status + text (dashes map to underscores)" "418 text/plain;charset=UTF-8" "$(fn "$BASE/functions/v1/tea-pot")"
check "text body" "short and stout" "$(cat "$tmp/out")"
check "repeated set-cookie" "a=1|b=2" "$(hdr set-cookie)"
check "hop-by-hop header dropped" "keep-alive" "$(hdr connection)"

# ---- async, timers, fetch
check "fetch through allow-list" 200 "$(fn "$BASE/functions/v1/proxy?to=/echo/x" | cut -d' ' -f1)"
check "fetch result" "200 POST /echo/x abc ping False" \
  "$(js "' '.join(str(x) for x in [d['status'], d['data']['method'], d['data']['path'], d['data']['auth'], d['data']['body'], d['redirected']])")"
fn "$BASE/functions/v1/proxy?to=/redirect" >/dev/null
check "fetch follows redirects (POST -> GET)" "GET /echo/redirected True" "$(js "' '.join(str(x) for x in [d['data']['method'], d['data']['path'], d['redirected']])")"
check "fetch response size limit" 502 "$(fn "$BASE/functions/v1/proxy?to=/big" | cut -d' ' -f1)"
check "size limit message" 1 "$(js "int('fetch_max_bytes' in d['error'])")"
check "fetch timeout" 502 "$(fn "$BASE/functions/v1/proxy?to=/slow" | cut -d' ' -f1)"
check "timeout message" 1 "$(js "int('timed out' in d['error'])")"
q "ALTER SYSTEM SET pg_js.fetch_allowed_hosts = 'example.invalid'" >/dev/null
q "SELECT pg_reload_conf()" >/dev/null
sleep 1
fn "$BASE/functions/v1/proxy?to=/echo" >/dev/null
check "host outside the allow-list refused" 1 "$(js "int('not in pg_js.fetch_allowed_hosts' in d['error'])")"
q "ALTER SYSTEM SET pg_js.fetch_allowed_hosts = '127.0.0.1:$HELPER'" >/dev/null
q "SELECT pg_reload_conf()" >/dev/null
sleep 1

# ---- SQL as the caller, row-level security, secrets
check "insert as caller" 200 "$(fn -H 'Content-Type: application/json' --data-binary '{"text": "first"}' "$BASE/functions/v1/notes" | cut -d' ' -f1)"
check "runs as the request role" "authenticated" "$(js "d['who']")"
check "RLS applies to the function's SQL" "first:user-1" "$(js "','.join(r['body'] + ':' + r['owner'] for r in d['rows'])")"
check "secret readable (owner may read pg_js_env)" "present True" "$(js "d['secret'] + ' ' + str(d['viaProp'])")"
curl -s -o "$tmp/out" -H "Authorization: Bearer $TV" "$BASE/functions/v1/notes"
check "another user sees none of user-1's rows" "0" "$(js "len(d['rows'])")"
check "the caller cannot read the secrets table" 1 \
  "$(psql -X -At -q -d "$DB" -c "SET ROLE authenticated; SELECT * FROM pg_js_env" 2>&1 | grep -c 'permission denied')"

# ---- errors: 500 without internals; SQL errors keep their status
check "thrown error -> 500" 500 "$(fn "$BASE/functions/v1/crash" | cut -d' ' -f1)"
check "no internal detail leaked" "internal error" "$(js "d['error']")"
check "detail not in body" 0 "$(grep -c 'passwd' "$tmp/out")"
check "SQL error keeps its status" 400 "$(fn "$BASE/functions/v1/badsql" | cut -d' ' -f1)"
check "SQL error message" 1 "$(js "int('no_such_table' in d['error'])")"
check "time limit -> 503/500" 1 "$(fn "$BASE/functions/v1/spin" | cut -d' ' -f1 | grep -cE '^(500|503)$')"
check "server still answers after a timeout" 201 "$(fn "$BASE/functions/v1/hello" | cut -d' ' -f1)"

# ---- several workers, context reuse per worker
jobs_=()
for i in $(seq 1 12); do
  curl -s -o "$tmp/p$i" --max-time 30 -H "Authorization: Bearer $TU" "$BASE/functions/v1/pid" & jobs_+=($!)
done
wait "${jobs_[@]}"
pids=$(for i in $(seq 1 12); do python3 -c "import json; print(json.load(open('$tmp/p$i'))['pid'])"; done | sort -u | wc -l)
workers=$(q "SHOW pg_restapi.workers")
if [ "$workers" -ge 2 ]; then
  check "requests served by several workers" 1 "$([ "$pids" -ge 2 ] && echo 1 || echo "$pids")"
fi
maxcalls=$(for i in $(seq 1 12); do python3 -c "import json; print(json.load(open('$tmp/p$i'))['calls'])"; done | sort -n | tail -1)
check "context reused within a worker" 1 "$([ "$maxcalls" -ge 2 ] && echo 1 || echo 0)"

# ---- cleanup
for g in pg_restapi.functions_schema pg_restapi.jwt_secret pg_js.fetch_allowed_hosts \
         pg_js.fetch_timeout pg_js.fetch_max_bytes; do
  q "ALTER SYSTEM RESET $g" >/dev/null
done
q "SELECT pg_reload_conf()" >/dev/null
q "DROP SCHEMA functions CASCADE; DROP TABLE public.js_notes; SELECT pg_js_env_unset('GREETING_KEY')" >/dev/null 2>&1

[ $fail = 0 ] && echo "all JavaScript function tests passed"
exit $fail
