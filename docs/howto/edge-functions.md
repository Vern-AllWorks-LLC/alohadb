# JavaScript edge functions

Write HTTP handlers in JavaScript, deploy them into the database with one command, and serve them at `/functions/v1/<name>` next to your data, with SQL access as the calling user.

## What you need

- AlohaDB 22.0 in `/opt/alohadb` with the HTTP server running: `pg_restapi` in `shared_preload_libraries`, `pg_restapi.jwt_secret` set and, for signed-in users, `pg_auth` installed. The guide *Serve a REST API, authentication, file storage and realtime* walks through that setup; this guide uses its `notes` table, anon key and user token.
- A superuser for the one-time setup (`CREATE EXTENSION pg_js`, server settings).
- Python 3.9+ for the `alohadb` command (`pip install "alohadb[cli]"`). You can also deploy with plain SQL.
- Outbound network access only if your functions call external HTTP APIs with `fetch()`.

How it works: an edge function is a SQL function `functions.<name>(request jsonb)` written in the trusted language `js` (extension `pg_js`). `pg_restapi` calls it for `/functions/v1/<name>` as the caller's role. Written as a module, its default export receives a web-platform `Request` and returns a `Response`.

## Step 1 — Install the language and enable the endpoint

```sql
CREATE EXTENSION pg_js;
CREATE SCHEMA functions;
SELECT pg_js_engine_version();   -- 0.18.0 in the 22.0 release
```

In `/opt/alohadb/data/postgresql.conf`:

```ini
pg_restapi.functions_schema = 'functions'   # empty (default) disables /functions/v1
#pg_js.context_reuse = on                   # keep module state between calls of the same role
#pg_js.fetch_allowed_hosts = ''             # empty = fetch() disabled
#pg_js.time_limit = 10s
#pg_js.memory_limit = 64MB
```

All `pg_js.*` settings and `functions_schema` take effect on **reload**:

```sh
/opt/alohadb/bin/psql -p 5432 -d app -c 'SELECT pg_reload_conf()'
```

## Step 2 — Create a function from the template

```sh
pip install "alohadb[cli]"
export ALOHADB_DB_URL='host=localhost port=5432 dbname=app user=postgres'
mkdir myapp && cd myapp
alohadb functions new hello
cat functions/hello/index.js
```

```js
// hello: an edge function, served at /functions/v1/hello
// (deploy with: alohadb functions deploy hello)
//
// The handler gets a web-platform Request, the env object (env.get(name)
// reads a secret from pg_js_env) and a context with the caller's JWT
// claims and role.  sql`...` and db.query() run SQL as the caller.
export default {
  async fetch(req, env, ctx) {
    const { name = 'world' } = req.method === 'POST' ? await req.json() : {};
    return Response.json({ message: `Hello ${name}!`, user: ctx.claims.sub ?? null });
  },
};
```

Deploy it, list it and try it through SQL (no HTTP server needed for `invoke`):

```sh
alohadb functions deploy hello --grant anon --grant authenticated
alohadb functions list
alohadb functions invoke hello --data '{"name":"Ada"}'
```

```sh
deployed hello -> functions.hello(request jsonb), served at /functions/v1/hello
hello                            /functions/v1/hello                            js         returns jsonb      544 bytes
{"body": {"user": null, "message": "Hello Ada!"}, "status": 200, "headers": {"content-type": "application/json"}}
```

Over HTTP, with a user's access token:

```sh
B=http://localhost:8432
curl -s -X POST $B/functions/v1/hello -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"name":"Ada"}'
```

```json
{"message":"Hello Ada!","user":"c8a80533-d2e6-4765-b27e-a47d161d5cf3"}
```

`deploy` runs `CREATE OR REPLACE FUNCTION functions.hello(request jsonb) RETURNS jsonb LANGUAGE js`; without names it deploys every `functions/<name>/index.js`. Dashes in a name become underscores in SQL (`/functions/v1/send-mail` calls `functions.send_mail`). `--dir` and `--schema` change the defaults `functions` / `functions`.

## Step 3 — Lock down who may call it

PostgreSQL grants `EXECUTE` on new functions to `PUBLIC`, so a function deployed without `--grant` can be called by every role, including `anon`. `deploy --grant ROLE` revokes `EXECUTE` from `PUBLIC` and grants it only to the listed roles (repeat `--grant` for several). Redeploying without `--grant` keeps the existing privileges. The same in SQL, for functions created another way:

```sql
REVOKE EXECUTE ON FUNCTION functions.notes(jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION functions.notes(jsonb) TO authenticated;
-- or, for every function the current role creates from now on (in any schema):
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
```

A caller without `EXECUTE` gets `404 {"error": "function \"notes\" not found, not executable, or not declared as functions.notes(request jsonb)"}`.

## Step 4 — A worked example: SQL, secrets and fetch()

This function lists the caller's notes (`GET`) and adds a note that includes a value fetched from an external API (`POST`).

Store the API's URL and token as secrets (superuser; only the table owner and roles with `SELECT` on `pg_js_env` can read them):

```sql
SELECT pg_js_env_set('RATES_URL', 'https://rates.example.com/rate.json');
SELECT pg_js_env_set('RATES_TOKEN', '<api token>');
```

Allow `fetch()` to reach that host only, then reload:

```ini
pg_js.fetch_allowed_hosts = 'rates.example.com'   # host, host:port, *.domain or *
```

`functions/notes/index.js`:

```js
// functions/notes/index.js -- served at /functions/v1/notes
export default {
  async fetch(req, env, ctx) {
    if (!ctx.claims.sub) {
      return Response.json({ error: 'sign in first' }, { status: 401 });
    }
    const url = new URL(req.url);

    if (req.method === 'GET') {
      // runs as the caller: row-level security on notes applies
      const limit = Number(url.searchParams.get('limit') ?? 10);
      const rows = await sql`select id, body from notes order by id desc limit ${limit}`;
      return Response.json({ user: ctx.claims.sub, notes: rows });
    }

    if (req.method === 'POST') {
      const { body } = await req.json();
      if (typeof body !== 'string' || body.length === 0) {
        return Response.json({ error: 'body must be a non-empty string' }, { status: 400 });
      }
      // a secret from pg_js_env and an outbound call to an allowed host
      const upstream = await fetch(env.get('RATES_URL'), {
        headers: { authorization: `Bearer ${env.get('RATES_TOKEN')}` },
      });
      const { rate } = await upstream.json();
      const [row] = await sql`insert into notes (body) values (${body + ' (rate ' + rate + ')'})
                              returning id, body`;
      return Response.json(row, { status: 201, headers: { 'cache-control': 'no-store' } });
    }

    return new Response('method not allowed', { status: 405, headers: { allow: 'GET, POST' } });
  },
};
```

```sh
alohadb functions deploy notes --grant authenticated

curl -s -i -X POST $B/functions/v1/notes -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"body":"from an edge function"}'
curl -s "$B/functions/v1/notes?limit=2" -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN"
curl -s -i -X DELETE $B/functions/v1/notes -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN"
```

```http
HTTP/1.1 201 Created
Content-Type: application/json
cache-control: no-store

{"id":3,"body":"from an edge function (rate 1.08)"}
```

```json
{"user":"c8a80533-d2e6-4765-b27e-a47d161d5cf3","notes":[{"id":3,"body":"from an edge function (rate 1.08)"},{"id":2,"body":"live note"}]}
```

The `DELETE` answers `405 Method Not Allowed` with `allow: GET, POST`; a request with only the anon key gets `404` (no `EXECUTE`), and an empty body gets `400 {"error":"body must be a non-empty string"}`.

## The runtime API

| Name | What it is |
|---|---|
| `req` | `Request`: `method`, `url` (full request URL), `headers` (all request headers except `Authorization`, `apikey`, `X-PG-Role`, `Proxy-Authorization`), `json()`, `text()`, `arrayBuffer()`, `formData()` (URL-encoded bodies only) |
| `Response` | `new Response(body, { status, headers })`, `Response.json(value, init)`, `Response.redirect(url, status)`; status, headers and bytes are sent as returned (the server sets `Content-Length`, CORS and hop-by-hop headers) |
| `env` | `env.get(name)` / `env.NAME` / `env.has(name)`: secrets from `pg_js_env`, read with the function owner's privileges |
| `ctx` | `ctx.claims` (the caller's JWT claims, `{}` without a token), `ctx.role`, `ctx.waitUntil(promise)` |
| `sql` | ``await sql`select ... ${value}` ``: an array of row objects (plus `count`, `command`); values are parameters, never SQL text |
| `db.query(text, params)` | `{rows, rowCount, command}` |
| `fetch(url, init)` | outbound HTTP/HTTPS to `pg_js.fetch_allowed_hosts` only, checked again on each redirect |
| web APIs | `Headers`, `URL`, `URLSearchParams`, `TextEncoder`/`TextDecoder`, `Blob`, `FormData`, `AbortController`, `crypto.getRandomValues`/`randomUUID`/`subtle.digest`/HMAC `subtle.sign`/`verify`, `atob`/`btoa`, `structuredClone`, timers, `console.*` |

SQL runs as the caller with its privileges and row-level security; each statement runs in a subtransaction, so a failed one throws a catchable `SqlError` (`sqlstate`, `detail`, `hint`). There is no file system, process or module access: `import` of anything fails.

`console.log()` goes to the server log at `pg_js.console_level` (default `LOG`):

```sh
LOG:  [js log] DO block: hello from js 2
```

## Context reuse

Each function gets one JavaScript context per calling role, cached in the server process (at most `pg_js.max_contexts` per process). Module-level variables survive between calls of the same role in the same process:

```js
let calls = 0;   // module state: kept between calls while the context is reused
export default {
  fetch() { calls += 1; return Response.json({ calls }); },
};
```

Three calls answer `{"calls":1}`, `{"calls":2}`, `{"calls":3}`. With `pg_js.context_reuse = off` (reload) every call starts fresh and answers `{"calls":1}`. Use module state only for caches: many end users share the `authenticated` role, so never keep per-user data in globals. Each HTTP worker process has its own contexts. `SELECT * FROM pg_js_contexts()` lists the contexts of the current session; `SELECT pg_js_reset()` drops them.

## Step 5 — Manage functions

```sh
alohadb functions list                          # name, URL, language, return type, size
alohadb functions deploy                        # all functions in ./functions
alohadb functions invoke notes --method GET --path /    # through SQL; ctx.claims is {}
alohadb functions delete notes                  # DROP FUNCTION functions.notes(jsonb)
```

Without the CLI, deploy with SQL:

```sql
CREATE OR REPLACE FUNCTION functions.hello(request jsonb) RETURNS jsonb LANGUAGE js AS $js$
export default { fetch: (req) => Response.json({ hello: 'world' }) };
$js$;
```

## Check that it works

- `alohadb functions list` shows the function, and `SHOW pg_restapi.functions_schema` returns `functions`.
- `curl $B/functions/v1/hello -H "apikey: $ANON"` answers `{"message":"Hello world!","user":null}`.
- With a user token, the `notes` function returns only that user's notes.

## Troubleshooting

- `500 {"error": "internal error", "sqlstate": "38000"}`: an exception escaped the function. The message is in the server log, for example `LOG:  pg_restapi: function boom failed: Error: something broke`.
- `pg_restapi: function boom failed: TypeError: fetch failed: host "example.org" is not in pg_js.fetch_allowed_hosts`: add the host to `pg_js.fetch_allowed_hosts` and reload.
- `404 {"error": "function \"nothere\" not found, not executable, or not declared as functions.nothere(request jsonb)"}`: not deployed, wrong schema (`pg_restapi.functions_schema`), wrong argument list, or the caller has no `EXECUTE`.
- `ERROR:  SyntaxError: invalid property name` with `CONTEXT: JavaScript stack: at functions.bad:1:28` at deploy time: the validator compiles the source when the function is created; fix the reported line and column.
- `ERROR:  JavaScript function "DO block" exceeded the time limit of 200 ms` with `HINT: The limit is set by pg_js.time_limit.`: raise `pg_js.time_limit` (capped by `pg_js.max_time_limit`); `statement_timeout` also applies.
- `note: pg_restapi.functions_schema is ...` after `alohadb functions deploy`: the CLI deployed to a schema the HTTP server does not serve; use `--schema` or change the setting.

## Reference

| Setting | Default | Takes effect | Meaning |
|---|---|---|---|
| `pg_restapi.functions_schema` | empty | reload | schema served at `/functions/v1` (superuser) |
| `pg_js.context_reuse` | `on` | reload / session | reuse a context for later calls of the same role (superuser) |
| `pg_js.max_contexts` | `32` | reload / session | contexts cached per server process (superuser) |
| `pg_js.memory_limit` | `64MB` | reload / session | heap per context (superuser) |
| `pg_js.time_limit` | `10s` | any user, `SET` | time per outermost call (0 = none) |
| `pg_js.max_time_limit` | `0` (none) | reload / session | upper bound of `time_limit` (superuser) |
| `pg_js.fetch_allowed_hosts` | empty | reload / session | hosts `fetch()` may reach; empty disables it (superuser) |
| `pg_js.fetch_timeout` | `10s` | reload / session | timeout per `fetch()` (superuser) |
| `pg_js.fetch_max_bytes` | `10MB` | reload / session | largest `fetch()` response body (superuser) |
| `pg_js.console_level` | `log` | reload / session | message level of `console.log()` (superuser) |

Functions: `pg_js_env_set(name, value)`, `pg_js_env_set_vault(name, vault_key)` (value kept encrypted in `pg_vault`), `pg_js_env_unset(name)`, `pg_js_contexts()`, `pg_js_reset()`, `pg_js_engine_version()`.

CLI (`alohadb functions ...`, connection from `--db`, `ALOHADB_DB_URL` or `DATABASE_URL`): `new <name>`, `deploy [names] [--grant ROLE]`, `list`, `invoke <name> [--data] [--method] [--path]`, `delete <name>`; all take `--dir` (default `functions`) and `--schema` (default `functions`).
