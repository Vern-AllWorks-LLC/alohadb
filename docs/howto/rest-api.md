# Serve a REST API, authentication, file storage and realtime

Turn an AlohaDB database into a complete HTTP backend: a table REST API, user sign-up and sign-in, file storage, realtime change feeds over WebSocket and a function-call API, all served by background workers inside the server.

## What you need

- AlohaDB 22.1 unpacked in `/opt/alohadb`, with a data directory in `/opt/alohadb/data` and a database `app`.
- Permission to edit `postgresql.conf` and restart the server (the HTTP server runs as background workers that start with the server).
- One free TCP port for the HTTP API (default `8432`).
- For TLS: a certificate and private key in PEM format.
- For e-mail (confirmation links, password recovery): an SMTP server. For social sign-in: an OAuth / OpenID Connect app registered at the identity provider.
- Optional: Python 3.9+ or Node 18+ for the client SDKs, Node 22+ (built-in `WebSocket`) for the realtime example.

The pieces:

| Extension | Endpoint | What it does |
|---|---|---|
| `pg_restapi` | `/rest/v1`, `/rpc`, `/functions/v1`, `/realtime/v1/websocket`, `/storage/v1` | HTTP server, JWT and API-key authentication |
| `pg_auth` | `/auth/v1` | users, sessions, tokens, e-mail, OAuth/OIDC, MFA |
| `pg_storage` | `/storage/v1` | schema `storage` (buckets, objects) with row-level security |

## Step 1 — Load the HTTP server

Edit `/opt/alohadb/data/postgresql.conf`:

```ini
shared_preload_libraries = 'pg_restapi, pg_auth'   # pg_auth here starts its mail worker
wal_level = logical                                 # only needed for realtime row changes

pg_restapi.port = 8432
pg_restapi.listen_address = 'localhost'             # '*' = all interfaces, or one IPv4 address
pg_restapi.database = 'app'                         # database the HTTP workers serve
pg_auth.database = 'app'                            # database whose mail outbox is delivered
pg_restapi.jwt_secret = '<at least 32 random characters>'
pg_restapi.default_role = 'anon'                    # role for requests without a token
#pg_restapi.workers = 0                             # 0 = automatic (CPUs, at most 4)
```

Generate the secret with `openssl rand -base64 48`. `postgresql.conf` is created with mode 600; keep it that way, because the secret signs every token.

Create the database and the extensions, then **restart** (`shared_preload_libraries`, `wal_level` and the listen port need a restart):

```sh
/opt/alohadb/bin/createdb -p 5432 app
/opt/alohadb/bin/psql -p 5432 -d app -c 'CREATE EXTENSION pg_auth CASCADE' -c 'CREATE EXTENSION pg_storage'
/opt/alohadb/bin/pg_ctl -D /opt/alohadb/data restart
```

```sh
NOTICE:  installing required extension "pgcrypto"
NOTICE:  installing required extension "pg_restapi"
```

`pg_auth` creates the roles `anon`, `authenticated`, `service_role` (`BYPASSRLS`) and `auth_admin`, all `NOLOGIN`. The server log shows the workers:

```sh
LOG:  pg_restapi: background worker 0 of 2 started, port = 8432, database = "app", schema = "public"
LOG:  pg_restapi: HTTP server listening on localhost:8432 (2 workers)
LOG:  pg_auth: mail worker started for database "app"
```

Each worker is a background worker counted in `max_worker_processes` (default 8). If you set `pg_restapi.workers` above the automatic value, raise `max_worker_processes` by the same amount.

## Step 2 — Create the API keys

Clients send the **anon key** in the `apikey` header. The **service_role key** bypasses row-level security: use it only on servers.

```sql
SELECT auth.sign_api_key('anon');           -- the anon key, valid 10 years by default
SELECT auth.sign_api_key('service_role');   -- the service key: keep it secret
```

Below, `$B` is the base URL and `$ANON` / `$SERVICE` hold the keys:

```sh
B=http://localhost:8432
ANON='<anon key>'
SERVICE='<service_role key>'
curl -s $B/auth/v1/health
```

```json
{"name": "pg_auth", "version": "1.3", "description": "pg_auth is an authentication API for AlohaDB"}
```

## Step 3 — Sign up and sign in users

For a first test, skip e-mail confirmation (superusers only; settings take effect immediately):

```sql
SELECT auth.configure('mailer_autoconfirm', 'true');
SELECT auth.configure('site_url', 'https://app.example.com');      -- default redirect target
SELECT auth.configure('api_external_url', 'https://db.example.com'); -- public URL of this API
SELECT key, value FROM auth.settings() WHERE key ~ '^(smtp|mailer|jwt_exp|password)';
```

```sh
curl -s -X POST $B/auth/v1/signup -H "apikey: $ANON" -H 'Content-Type: application/json' \
  -d '{"email":"ann@example.com","password":"correct horse battery"}'

curl -s -X POST "$B/auth/v1/token?grant_type=password" -H "apikey: $ANON" \
  -H 'Content-Type: application/json' \
  -d '{"email":"ann@example.com","password":"correct horse battery"}'
```

Both answer with a session: `access_token` (an HS256 JWT with `"role": "authenticated"`, valid `jwt_exp` = 3600 s), `refresh_token`, `expires_in`, `token_type: "bearer"` and `user`. Keep the token for the next steps:

```sh
TOKEN='<access_token>'
curl -s $B/auth/v1/user -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN"
curl -s -X POST "$B/auth/v1/token?grant_type=refresh_token" -H "apikey: $ANON" \
  -H 'Content-Type: application/json' -d '{"refresh_token":"<refresh_token>"}'
curl -s -X POST $B/auth/v1/logout -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN"   # 204
```

### E-mail delivery

With `mailer_autoconfirm` off (the default), sign-up, magic links and password recovery write messages to `auth.email_outbox`. The `pg_auth` worker sends them over SMTP every `pg_auth.mail_interval` seconds (default 5). Set the SMTP credentials as a superuser with `log_statement` off, so the password stays out of the server log; `auth.settings()` shows it masked.

```sql
SELECT auth.configure('smtp_url', 'smtps://smtp.example.com:465');   -- or smtp://host:587 (STARTTLS)
SELECT auth.configure('smtp_user', '<smtp user>');
SELECT auth.configure('smtp_pass', '<smtp password>');
SELECT auth.configure('smtp_tls', 'require');                        -- require | try | off
SELECT auth.configure('smtp_admin_email', 'no-reply@example.com');
SELECT auth.configure('mailer_autoconfirm', NULL);                   -- NULL = back to the default
```

### Providers that need external configuration

OAuth / OpenID Connect sign-in needs an app registered at the provider with `<api_external_url>/auth/v1/callback` as redirect URI:

```sql
SELECT auth.set_provider('github', '<client id>', '<client secret>');
SELECT auth.set_provider('corp', '<client id>', '<client secret>',
                         issuer => 'https://sso.example.com/realms/main', discover => true);
```

Phone sign-in needs an SMS provider (`auth.configure('sms_provider', ...)`), SAML single sign-on needs `saml_enabled` plus a provider registered through `/auth/v1/admin/sso/providers`. See the `pg_auth` section of `README.md` for these settings.

## Step 4 — Expose tables with row-level security

`/rest/v1` serves the schemas in `pg_restapi.rest_schemas` (default `public`). Every request runs as one role: the `role` claim of the JWT in `Authorization: Bearer`, else the `apikey` header, else `pg_restapi.default_role`. A bearer token that is neither a JWT nor an API key (`ak_...`) is refused with 401 (`invalid bearer token`); it never falls back to `default_role`. Grants and policies decide everything:

```sql
CREATE TABLE notes (
  id bigserial PRIMARY KEY,
  owner uuid NOT NULL DEFAULT auth.uid(),
  body text NOT NULL,
  created_at timestamptz DEFAULT now()
);
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
CREATE POLICY own_notes ON notes USING (owner = auth.uid()) WITH CHECK (owner = auth.uid());
GRANT SELECT, INSERT, UPDATE, DELETE ON notes TO authenticated;
GRANT USAGE ON SEQUENCE notes_id_seq TO authenticated;
```

```sh
curl -s -X POST $B/rest/v1/notes -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -H 'Prefer: return=representation' -d '{"body":"first note"}'
curl -s "$B/rest/v1/notes?select=id,body" -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN"
curl -s "$B/rest/v1/notes?select=id,body" -H "apikey: $ANON"      # no user token
```

```json
[{"id":1,"owner":"c8a80533-d2e6-4765-b27e-a47d161d5cf3","body":"first note","created_at":"2026-12-14T08:09:12.030119+02:00"}]
[{"id":1,"body":"first note"}]
{"code":"42501","details":null,"hint":null,"message":"permission denied for table notes"}
```

A second user who signs in gets `[]`: the policy hides Ann's rows.

To expose another schema, list it (reload is enough) and pick it per request with `Accept-Profile` (reads) or `Content-Profile` (writes); the first schema is the default:

```ini
pg_restapi.rest_schemas = 'public, api'
```

```sh
curl -s $B/rest/v1/products -H "apikey: $ANON" -H 'Accept-Profile: api'
```

## Step 5 — Store files

Set a directory owned by the database user, then reload:

```ini
pg_restapi.storage_path = '/opt/alohadb/storage'   # absolute path; or storage_backend = 'database' / 's3'
pg_restapi.storage_max_file_size = '50MB'
```

Create policies on `storage.objects` (here: each user owns the folder named after their user id), and a bucket with the service key:

```sql
CREATE POLICY "read own" ON storage.objects FOR SELECT TO authenticated
  USING (bucket_id = 'avatars' AND (storage.foldername(name))[1] = (SELECT auth.uid())::text);
CREATE POLICY "upload own" ON storage.objects FOR INSERT TO authenticated
  WITH CHECK (bucket_id = 'avatars' AND (storage.foldername(name))[1] = (SELECT auth.uid())::text);
CREATE POLICY "update own" ON storage.objects FOR UPDATE TO authenticated
  USING (bucket_id = 'avatars' AND owner_id = (SELECT auth.uid())::text);
CREATE POLICY "delete own" ON storage.objects FOR DELETE TO authenticated
  USING (bucket_id = 'avatars' AND owner_id = (SELECT auth.uid())::text);
```

```sh
curl -s -X POST $B/storage/v1/bucket -H "apikey: $SERVICE" -H "Authorization: Bearer $SERVICE" \
  -H 'Content-Type: application/json' \
  -d '{"id":"avatars","name":"avatars","public":false,"file_size_limit":2097152,"allowed_mime_types":["image/*","text/plain"]}'

USER_ID='<user id from the sign-in answer>'
curl -s -X POST $B/storage/v1/object/avatars/$USER_ID/hello.txt -H "apikey: $ANON" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: text/plain' --data-binary @hello.txt
curl -s $B/storage/v1/object/authenticated/avatars/$USER_ID/hello.txt \
  -H "apikey: $ANON" -H "Authorization: Bearer $TOKEN"
```

```json
{"name": "avatars"}
{"Id": "8e2a2b20-77d2-44e6-ab82-c50b3581b28f", "Key": "avatars/c8a80533-d2e6-4765-b27e-a47d161d5cf3/hello.txt"}
```

Other calls: `-F 'file=@photo.png;type=image/png'` for a multipart upload, `-H 'x-upsert: true'` or `PUT` to replace an object (needs the `UPDATE` policy), `POST /storage/v1/object/list/avatars` with `{"prefix": "<user id>"}`, `DELETE /storage/v1/object/avatars/<path>`, and `POST /storage/v1/object/sign/avatars/<path>` with `{"expiresIn": 3600}`, which returns a `signedURL` that works without any key: `curl "$B/storage/v1<signedURL>"`.

## Step 6 — Subscribe to changes over WebSocket

Realtime runs in the same workers at `/realtime/v1/websocket` (needs `wal_level = logical`). Choose which tables send row changes with a publication of your own:

```sql
CREATE PUBLICATION app_realtime FOR TABLE notes;
ALTER TABLE notes REPLICA IDENTITY FULL;    -- complete old rows on UPDATE/DELETE
```

```ini
pg_restapi.realtime_publication = 'app_realtime'   # reload
```

A minimal client (Node 22 or later; browsers work the same way):

```js
// rt.mjs -- node rt.mjs ws://localhost:8432 "$ANON" "$TOKEN"
const [url, apikey, token] = process.argv.slice(2);
const ws = new WebSocket(`${url}/realtime/v1/websocket?apikey=${apikey}&vsn=1.0.0`);
let ref = 0;
const send = (topic, event, payload) => ws.send(JSON.stringify({ topic, event, payload, ref: String(++ref) }));
ws.onopen = () => {
  send('realtime:notes', 'phx_join', {
    access_token: token,
    config: { postgres_changes: [{ event: '*', schema: 'public', table: 'notes' }] },
  });
  setInterval(() => send('phoenix', 'heartbeat', {}), 25000);   // idle connections close after 60 s
};
ws.onmessage = (m) => console.log(m.data);
```

Insert a note as Ann and the client prints (shortened):

```json
{"topic":"realtime:notes","event":"postgres_changes","payload":{"ids":[1],"data":{"schema":"public","table":"notes","type":"INSERT","record":{"id": 2, "body": "live note", "owner": "c8a80533-..."},"errors":null}}}
```

Each subscriber receives only rows its role and policies let it `SELECT`: a client joined with another user's token gets the join reply but no event. To broadcast from SQL, use `SELECT realtime.send('{"x":1}'::jsonb, 'cursor', 'room1', false);` (payload, event, topic, private); clients joined to `realtime:room1` receive it when the transaction commits.

The separate `pg_realtime` extension offers a SQL-only alternative based on triggers and polling (`pg_realtime_subscribe(table, filter)`, `pg_realtime_poll(since_event_id)`, `pg_realtime_cleanup(older_than)`).

## Step 7 — Call functions with API keys (RPC)

`POST /rpc/<function>` calls a SQL function with the JSON body as named arguments; `GET /rpc` lists what the caller may call. Expose a dedicated schema, so that helper functions in `public` (for example those of `pgcrypto`) are not listed:

```ini
pg_restapi.rpc_schemas = 'api'     # empty (default) disables /rpc; reload
```

```sql
CREATE SCHEMA api;
CREATE FUNCTION api.add(a int, b int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT a + b';
REVOKE EXECUTE ON FUNCTION api.add(int, int) FROM PUBLIC;
CREATE ROLE reporting NOLOGIN;
GRANT USAGE ON SCHEMA api TO reporting;
GRANT EXECUTE ON FUNCTION api.add(int, int) TO reporting;
SELECT pg_restapi_create_key('reports-prod', 'reporting', '90 days');   -- ak_..., shown once
```

```sh
AK='<ak_... key>'
curl -s -X POST $B/rpc/add -H "Authorization: Bearer $AK" -H 'Content-Type: application/json' -d '{"a":40,"b":2}'
```

```sh
42
```

Only the key's SHA-256 hash is stored. Check usage and revoke:

```sql
SELECT name, role, key_prefix, expires_at, last_used_at, revoked_at FROM pg_restapi_api_keys;
SELECT pg_restapi_revoke_key('reports-prod');
```

`last_used_at` is refreshed at most once a minute per key. API keys also work on `/rest/v1` and the other endpoints, as their role. User tokens from Step 3 work on `/rpc` too. Table functions in `rest_schemas` are also callable as `POST /rest/v1/rpc/<function>`.

## Step 8 — Use the client SDKs

```sh
pip install alohadb                    # Python client; "alohadb[cli]" adds the alohadb command
npm install @alohadb/client            # TypeScript client, no runtime dependencies
```

```python
from alohadb import AlohaDB, NotFound
db = AlohaDB("https://db.example.com:8432", api_key="<ak_... key>")   # or ALOHADB_URL / ALOHADB_API_KEY
print(db.rpc("add", a=2, b=3))         # 5
print(db.functions())                  # GET /rpc
```

```js
import { AlohaDB } from "@alohadb/client";
const db = new AlohaDB({ baseUrl: "https://db.example.com:8432", apiKey: process.env.ALOHADB_API_KEY });
console.log(await db.rpc("add", { a: 2, b: 3 }));   // 5
```

The `alohadb` command (`pip install "alohadb[cli]"`) manages migrations (`alohadb migration new|up|status`), signs keys (`alohadb gen keys`), generates TypeScript types and deploys JavaScript edge functions (see the edge functions guide). Standard JavaScript and Python clients for this REST/Auth/Storage/Realtime API shape also work: point `createClient(url, anonKey)` at the `pg_restapi` URL.

## Step 9 — Turn on TLS

```ini
pg_restapi.ssl = on
pg_restapi.ssl_cert_file = 'api.crt'      # PEM chain; relative to the data directory
pg_restapi.ssl_key_file = 'api.key'       # PEM, no passphrase, mode 0600
#pg_restapi.ssl_min_protocol_version = 'TLSv1.2'
#pg_restapi.ssl_groups = 'X25519MLKEM768:X25519:prime256v1'
```

A **reload** is enough (`SELECT pg_reload_conf();`), also for a renewed certificate. Clients then use `https://` and `wss://`. The default `ssl_groups` puts hybrid post-quantum key exchange first:

```sh
curl -s --cacert /opt/alohadb/data/api.crt https://localhost:8432/auth/v1/health
openssl s_client -connect localhost:8432 -CAfile /opt/alohadb/data/api.crt </dev/null 2>/dev/null | grep group
```

```sh
Negotiated TLS1.3 group: X25519MLKEM768
```

Plain HTTP to the TLS port answers `400 {"error": "this server speaks HTTPS: use an https:// URL"}`.

## Check that it works

```sql
SELECT * FROM pg_restapi_status();
SELECT application_name FROM pg_stat_activity WHERE backend_type = 'pg_restapi';
```

Then: `/auth/v1/health` answers 200; a signed-in user reads only their own `notes`; the anon key alone gets 401 on `notes`; an upload to another user's folder gets 403; the WebSocket client prints row changes.

## Troubleshooting

- `FATAL: database "app" does not exist` and `background worker "pg_restapi" ... exited with exit code 1` at startup: `pg_restapi.database` / `pg_auth.database` name a database that does not exist yet. Create it; the workers are restarted after 60 s (or restart the server).
- `{"code":"42501",...,"message":"permission denied for table notes"}` (401 without a user token, 403 with one): the role lacks a `GRANT`. An empty `[]` instead means the grant is there but row-level security hides the rows.
- `{"code":"PGRST301",...,"message":"invalid JWT signature"}`: the token was signed with another `pg_restapi.jwt_secret`; changing the secret invalidates all keys and sessions.
- 401 with `invalid bearer token`: the `Authorization: Bearer` value (or the `apikey` header) is neither a JWT nor an `ak_` API key, for example a truncated or mistyped key. Send a valid key or token, or none for an anonymous request. With `pg_restapi.api_token` set, such a value must match it, else the answer is 401 `missing or invalid bearer token`.
- `{"code":"PGRST205",...,"message":"Could not find the table 'public.products' in the schema cache"}`: the table is in another schema; add it to `rest_schemas` and send `Accept-Profile`.
- `{"error": "function \"nope\" not found or not executable (see pg_restapi.rpc_schemas)"}`: the function is not in `rpc_schemas`, or the role has no `EXECUTE`.
- `{"error": "invalid, expired or revoked API key"}`: check `expires_at` and `revoked_at` in `pg_restapi_api_keys`.
- Storage `{"statusCode": "403", "code": "AccessDenied", ... "new row violates row-level security policy for table \"objects\""}`: the path does not match your policy. `415 InvalidMimeType`: the bucket's `allowed_mime_types` refuse the `Content-Type`. `409 Duplicate` with `x-upsert: true`: add an `UPDATE` policy.
- Auth `{"msg": "Password should be at least 6 characters.", "code": 422, "error_code": "weak_password"}`: see `password_min_length`. `invalid_credentials` (400): wrong e-mail or password.
- TLS: `WARNING: pg_restapi: TLS private key file "api.key" is not usable`, preceded by `private key file "api.key" has group or world access`: `chmod 600` the key; the previous certificate stays in use until a reload succeeds.

## Reference

| Setting | Default | Takes effect | Meaning |
|---|---|---|---|
| `pg_restapi.port` | `8432` | restart | HTTP(S) port |
| `pg_restapi.listen_address` | `*` | restart | `*`, `localhost` or an IPv4 address |
| `pg_restapi.workers` | `0` (auto) | restart | HTTP worker processes |
| `pg_restapi.database` | `postgres` | restart | database served |
| `pg_restapi.default_role` | empty | reload | role for requests without a token or key (empty: no anonymous requests) |
| `pg_restapi.jwt_secret` | empty | reload | HS256 secret, 32+ characters |
| `pg_restapi.jwt_roles` | `anon,authenticated,service_role` | reload | roles a JWT `role` claim may name |
| `pg_restapi.jwt_aud` | empty | reload | required `aud` claim |
| `pg_restapi.jwt_jwks` / `jwt_issuers` | empty | reload | RS256/ES256 keys of an external identity provider |
| `pg_restapi.rest_schemas` | `public` | reload | schemas of `/rest/v1` |
| `pg_restapi.rest_max_rows` | `1000` | reload | row cap per read |
| `pg_restapi.rpc_schemas` | empty | reload | schemas of `/rpc` |
| `pg_restapi.storage_path` | empty | reload | directory for file storage |
| `pg_restapi.storage_backend` | `file` | reload | `file`, `database` or `s3` |
| `pg_restapi.storage_max_file_size` | `50MB` | reload | largest object |
| `pg_restapi.realtime` | `on` | reload | serve `/realtime/v1/websocket` |
| `pg_restapi.realtime_publication` | created by the extension (`SHOW` it) | reload | publication whose tables send row changes |
| `pg_restapi.max_connections` | `256` | restart | connection slots per worker |
| `pg_restapi.ssl` | `off` | reload | HTTPS / WSS |
| `pg_restapi.ssl_cert_file` / `ssl_key_file` | empty (server's) | reload | PEM files |
| `pg_restapi.ssl_min_protocol_version` | `TLSv1.2` | reload | minimum TLS version |
| `pg_restapi.ssl_groups` | `X25519MLKEM768:X25519:prime256v1` | reload | key exchange groups |
| `pg_auth.database` | `postgres` | worker start | database whose mail is sent |
| `pg_auth.mail_interval` | `5s` | reload | outbox interval (0 pauses) |

Functions used: `auth.sign_api_key(role, expires_in DEFAULT '10 years')`, `auth.configure(key, value)`, `auth.settings()`, `auth.set_provider(name, client_id, client_secret, ...)`, `auth.uid()`, `auth.process_outbox(max_messages)`, `storage.foldername(name)`, `realtime.send(payload, event, topic, private)`, `pg_restapi_create_key(name, role, expires_in)`, `pg_restapi_revoke_key(name)`, `pg_restapi_status()`.
