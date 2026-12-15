# Connect AlohaDB to an LLM

Configure one LLM endpoint for the whole server, then call the model from SQL with `pg_llm_complete()`, turn questions into SQL with `pg_nl2sql`, and produce embeddings for vector search.

## What you need

- AlohaDB 22.1 unpacked in `/opt/alohadb`, with a data directory in `/opt/alohadb/data` and a database `app`.
- **AlohaDB Pro**, the licensed add-on that contains `pg_nl2sql` (with `pg_llm_complete()`), `pg_docextract` and `pg_agentmem`. You need the Pro package for your platform from https://vernallworks.com/pro.php and a licence key from Vern AllWorks (info@vernallworks.com). The embeddings part (Step 7) uses only the public extensions.
- A superuser connection (`/opt/alohadb/bin/psql -p 5432 -d app`), and permission to edit `postgresql.conf` and reload the server.
- An LLM endpoint the database server can reach over HTTPS, and an API key for it. Two API shapes are supported: the **Anthropic Messages API** and an **OpenAI-compatible chat completions API** (many self-hosted model servers offer the second one). A third, "generic" shape is a plain JSON POST.
- LLM calls send data to that endpoint and usually cost money per call. Decide which roles may make them before you start.

## Step 1 — Install AlohaDB Pro and the licence

Unpack the Pro package for your AlohaDB major version (22.x for AlohaDB 22) and run its installer with the AlohaDB directory (the one that contains `bin/pg_config`):

```sh
tar -xzf alohadb-pro-<version>-linux-x86_64.tar.gz
alohadb-pro-<version>-linux-x86_64/install.sh /opt/alohadb
```

```sh
AlohaDB Pro installed into /opt/alohadb
```

The installer refuses an AlohaDB of another major version (`this AlohaDB Pro package is for AlohaDB 22, not PostgreSQL 21.11`). Databases that already have `pg_nl2sql` or `pg_agentmem` from an earlier release: run `ALTER EXTENSION pg_nl2sql UPDATE;` (and `ALTER EXTENSION pg_agentmem UPDATE;`) in each of them after installing. AlohaDB Pro 22.1 has `pg_nl2sql` 1.4 and `pg_agentmem` 1.4.

Save the licence key as `alohadb_pro.license` in the data directory, readable only by the operating-system user that runs the server:

```sh
cp alohadb_pro.license /opt/alohadb/data/alohadb_pro.license
chmod 600 /opt/alohadb/data/alohadb_pro.license
```

The key is checked offline and re-read within a minute when the file changes. Instead of the file you can set `alohadb_pro.license_key = 'ADBPRO1....'` in `postgresql.conf` (reload). It is a superuser-only setting: other roles get `permission denied to examine "alohadb_pro.license_key"`.

Create the extension and check the licence:

```sql
CREATE EXTENSION pg_nl2sql;
SELECT nl2sql_license();
```

```json
{"status": "valid", "feature": "nl2sql", "licence": {"id": "L-0001", "issued": "2026-12-05", "expires": "2027-12-31", "customer": "Acme Ltd", "features": ["*"]}}
```

The function shows the status, features and expiry date, never the key itself.

## Step 2 — Point pg_nl2sql at the endpoint

The endpoint, API shape and default model are server settings. Add them to `/opt/alohadb/data/postgresql.conf`.

For the Anthropic Messages API:

```ini
pg_nl2sql.endpoint = 'https://api.anthropic.com/v1/messages'
pg_nl2sql.model = 'claude-opus-5-5'          # the default; per call: model => '...'
pg_nl2sql.timeout = 120                       # seconds per call (default 300)
```

For an OpenAI-compatible chat completions server:

```ini
pg_nl2sql.endpoint = 'https://llm.internal.example:8000/v1/chat/completions'
pg_nl2sql.model = 'my-model'
```

`pg_nl2sql.api_format = 'auto'` (the default) picks the shape from the URL: `anthropic` for URLs containing `anthropic.com` or `/v1/messages`, `openai` for `openai.com` or `/chat/completions`, `generic` otherwise. Set it to `anthropic`, `openai` or `generic` if your URL looks different.

Reload (no restart needed):

```sql
SELECT pg_reload_conf();
```

New sessions use the new values at once. Sessions that are already open pick them up within a moment, from their next statement.

What each shape sends:

| Shape | Request | Key header | Structured output | Notes |
|---|---|---|---|---|
| `anthropic` | `model`, `max_tokens`, `system`, `messages` | `x-api-key`, plus `anthropic-version` (`pg_nl2sql.anthropic_version`) | `output_config.format` | `effort` is sent as `output_config.effort`; documents and images supported; for `claude-opus-5-5`, `claude-sonnet-5-5` and other models that accept it, the body also has `"fallbacks": "default"` with the header `anthropic-beta: server-side-fallback-2026-07-01` |
| `openai` | `model`, `max_tokens`, `messages` (system message first) | `Authorization: Bearer` | `response_format` (`json_schema`) | `effort` is ignored |
| `generic` | `{"model", "prompt", "system", "max_tokens"}` | `Authorization: Bearer` | not sent | reply is the first top-level `text`, `content`, `response` or `output` string |

## Step 3 — Keep the API key secret

`pg_nl2sql.api_key` is a superuser-only setting: other roles cannot `SHOW` it or see it in `pg_settings`. Keep it out of SQL scripts, shell history and server logs by putting it in its own file that only the server user can read:

```sh
cd /opt/alohadb/data
umask 077
printf "pg_nl2sql.api_key = 'YOUR-API-KEY'\n" > llm_secrets.conf
ls -l llm_secrets.conf       # -rw------- 1 alohadb alohadb ... llm_secrets.conf
```

Include it at the end of `postgresql.conf`:

```ini
include_if_exists = 'llm_secrets.conf'
```

Then reload: `SELECT pg_reload_conf();`. To rotate the key, edit the file and reload again.

`ALTER SYSTEM SET pg_nl2sql.api_key = '...'` also works (it writes to `postgresql.auto.conf`, mode 600), but the statement itself can end up in your psql history and, with `log_statement` set, in the server log.

A self-hosted server that needs no key still needs a value: any placeholder such as `'none'` will do.

Check that ordinary roles cannot read the key:

```sql
SET ROLE app_user;
SHOW pg_nl2sql.api_key;
```

```sh
ERROR:  permission denied to examine "pg_nl2sql.api_key"
DETAIL:  Only roles with privileges of the "pg_read_all_settings" role may examine this parameter.
```

Members of `pg_read_all_settings` (and superusers) can read it, so keep that role's membership small.

## Step 4 — Call the model from SQL

`pg_llm_complete()` is not granted to `PUBLIC`. Grant it to the roles that may spend money on LLM calls:

```sql
GRANT EXECUTE ON FUNCTION pg_llm_complete(text, text, int, text, jsonb, text) TO app_user;
```

Plain text, with an optional system prompt, output cap and effort level:

```sql
SELECT pg_llm_complete('Classify the sentiment: "late again"',
                       system => 'Answer with one word.', max_tokens => 1000, effort => 'low');
```

```sh
 pg_llm_complete
-----------------
 negative
```

Structured output: pass a JSON Schema, and the reply is JSON that follows it:

```sql
SELECT pg_llm_complete('Extract the city from: "Shipped from Lisbon on Monday"',
         json_schema => '{"type": "object", "properties": {"city": {"type": "string"}},
                          "required": ["city"], "additionalProperties": false}')::jsonb ->> 'city' AS city;
```

```sh
  city
--------
 Lisbon
```

Another model for one call: `model => 'claude-haiku-5-5'`.

Documents and images (Anthropic endpoints only): `pg_llm_complete_content()` sends content blocks before the prompt. A PDF read from the server's file system (`pg_read_binary_file` needs superuser or `pg_read_server_files`):

```sql
GRANT EXECUTE ON FUNCTION pg_llm_complete_content(jsonb, text, text, int, text, jsonb, text) TO app_user;

SELECT pg_llm_complete_content(
  jsonb_build_array(jsonb_build_object('type', 'document', 'source', jsonb_build_object(
    'type', 'base64', 'media_type', 'application/pdf',
    'data', translate(encode(pg_read_binary_file('/data/in/INV-1002.pdf'), 'base64'), E'\n', '')))),
  'What is the invoice total?');
```

Since `pg_nl2sql` 1.4 this one grant is enough (1.2 and 1.3 also needed a grant on `pg_llm_complete_content_c`, which still exists, so existing grants keep working). Documents are sent base64-encoded, so a request is about a third larger than the file; requests are limited by `pg_nl2sql.max_request_size` (Step 6).

For images use `'type', 'image'` and `media_type` `image/png`, `image/jpeg`, `image/gif` or `image/webp`. To turn whole documents into table rows, use `pg_docextract` instead (see [Ingest files and extract data into tables](ingest-documents.md)).

Errors are raised instead of returning partial text: a refusal (`LLM declined the request ...`), a reply cut off at `max_tokens` (`LLM reply was cut off at max_tokens`), and any non-2xx HTTP status.

## Step 5 — Natural language to SQL

`pg_nl2sql` sends a summary of the database schema (every user table: columns, types, primary and foreign keys, up to 32 KB) with the question, and asks for one SQL statement. It needs the licence feature `nl2sql`.

```sql
SELECT pg_nl2sql('how many orders shipped today');
```

```sh
                          pg_nl2sql
-------------------------------------------------------------
 SELECT count(*) FROM orders WHERE shipped_on = current_date
```

Generate and run it in one step; you give the result columns:

```sql
SELECT * FROM pg_nl2sql_execute('top 5 customers by revenue') AS t(name text, revenue numeric);
```

```sh
NOTICE:  pg_nl2sql: executing generated SQL: SELECT c.name, sum(o.amount) AS revenue FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.name ORDER BY revenue DESC LIMIT 5
 name  | revenue
-------+---------
 Ada   |  150.00
 Grace |   70.00
```

Explain a query in plain English:

```sql
SELECT pg_explain_query('SELECT count(*) FROM orders WHERE shipped_on = current_date');
```

### Make it safe

`pg_nl2sql_execute()` refuses statements that are not read-only (`DELETE is not allowed in a non-volatile function`), but a `SELECT` can still call functions that write (for example `nextval()`). There is no row-limit setting. Use these PostgreSQL controls:

1. Grant the functions only to the roles you choose. Like `pg_llm_complete()`, they are not granted to `PUBLIC` (`permission denied for function pg_nl2sql` otherwise):

   ```sql
   CREATE ROLE analyst LOGIN;
   GRANT SELECT ON customers, orders TO analyst;
   GRANT EXECUTE ON FUNCTION pg_nl2sql(text), pg_nl2sql_execute(text) TO analyst;
   ```

2. Run generated SQL in a read-only transaction with a time limit:

   ```sql
   BEGIN READ ONLY;
   SET LOCAL statement_timeout = '60s';
   SELECT * FROM pg_nl2sql_execute('how many orders shipped today') AS t(order_count bigint);
   COMMIT;
   ```

   In a read-only transaction even `nextval()` fails: `cannot execute nextval() in a read-only transaction`. For a role that should never write, `ALTER ROLE analyst SET default_transaction_read_only = on;`.

3. Ask for a limit in the question ("top 20 ..."). The whole result is built before it is returned, so a `LIMIT` outside the function call does not make the query cheaper.

## Step 6 — Timeouts and cost controls

- `pg_nl2sql.timeout` (seconds, default 300, settable per session) limits one HTTP call: `LLM request failed: Operation timed out after 1000 milliseconds with 0 bytes received`.
- `statement_timeout` and `pg_cancel_backend()` interrupt a call that is waiting for the model.
- `max_tokens` (default 16000) caps the output of each call; pick a smaller value for short answers.
- `effort => 'low'` (Anthropic endpoints) makes the model think less; `model =>` picks a cheaper model per call. `pg_nl2sql.model` can also be set per role: `ALTER ROLE app_user SET pg_nl2sql.model = 'claude-haiku-5-5';`.
- Requests are limited by `pg_nl2sql.max_request_size` (default 64 MB; superuser setting, 1 MB to 512 MB) and replies to 4 MB. A larger request fails with `LLM request of N bytes exceeds pg_nl2sql.max_request_size (65536 kB)`.
- Grant the LLM functions only to roles that should spend money; for HTTP clients, give each API key a role with only those grants.

## Step 7 — Produce embeddings

Vector search needs an embedding for each row and query. `pg_nl2sql` does not create embeddings; the public extensions do it through any SQL function `fn(text) RETURNS vector` that you register with `pg_embeddings`.

**From an embeddings service over HTTP or HTTPS** with `pg_http`. `https://` URLs go through libcurl, with certificate and host name checks against the system CA bundle; redirects are not followed. `pg_http` is off until a superuser enables it:

```ini
pg_http.enabled = on        # postgresql.conf, then SELECT pg_reload_conf();
```

```sql
CREATE EXTENSION pg_http;          -- the vector type is built in; no extension needed
CREATE EXTENSION pg_embeddings;

CREATE FUNCTION embed_text(t text) RETURNS vector
LANGUAGE sql VOLATILE AS $$
  SELECT (r.body::jsonb -> 'data' -> 0 ->> 'embedding')::vector
    FROM http_post('http://127.0.0.1:8080/v1/embeddings',
                   jsonb_build_object('model', 'my-embedder', 'input', t)::text,
                   '{"Content-Type": "application/json"}') r
$$;

SELECT embedding_model_register('my-embedder', 'v1', 384, 'cosine', 'embed_text(text)');
```

Use the dimension your model returns instead of `384`.

Once `pg_http` is enabled, every role can send requests from the server with `http_get()`, `http_post()` and so on. Keep that to the embedding function:

```sql
REVOKE EXECUTE ON FUNCTION http_get(text, jsonb, int), http_post(text, text, jsonb, int),
       http_put(text, text, jsonb, int), http_delete(text, jsonb, int),
       http_request(text, text, text, jsonb, int) FROM PUBLIC;
ALTER FUNCTION embed_text(text) SECURITY DEFINER SET search_path = public;
```

An API key passed in the headers of `http_post()` is part of the SQL text. To keep it in a table that only superusers can read, use the `rag_embed()` function from Step 3 of the [RAG guide](rag.md).

**With PL/Python** (bundled with the prebuilt packages), the key can come from the server's environment instead, so it never appears in SQL or in a table:

```sql
CREATE EXTENSION plpython3u;
CREATE FUNCTION embed_text_https(t text) RETURNS vector
LANGUAGE plpython3u VOLATILE AS $py$
import json, os, urllib.request
req = urllib.request.Request(
    'https://embeddings.example.com/v1/embeddings',
    data=json.dumps({'model': 'my-embedder', 'input': t}).encode(),
    headers={'Content-Type': 'application/json',
             'Authorization': 'Bearer ' + os.environ['EMBEDDINGS_API_KEY']})
with urllib.request.urlopen(req, timeout=30) as r:
    return str(json.load(r)['data'][0]['embedding'])
$py$;
```

Set `EMBEDDINGS_API_KEY` in the environment of the process that starts the server (for example in its service unit), then restart.

**Locally with ONNX:** `pg_inference` runs ONNX models on numeric `vector` input (`pg_infer(model, vector) RETURNS vector`). It has no tokenizer, so it does not turn text into embeddings by itself.

Then let `pg_embeddings` keep a table's embeddings up to date:

```sql
SELECT embedding_track('docs', 'id', 'title || '' '' || body', 'my-embedder', 'v1');
SELECT embedding_process(100);
SELECT * FROM embedding_search_text('docs', 'reset my password', 5);
```

The [RAG guide](rag.md) covers indexing, hybrid search and model upgrades.

## Check that it works

```sql
SELECT nl2sql_license() ->> 'status';                         -- valid
SHOW pg_nl2sql.endpoint;                                      -- your URL
SELECT pg_llm_complete('Reply with the word OK.', max_tokens => 100);
SELECT pg_nl2sql('how many tables are there');
```

## Troubleshooting

| Message | Cause and fix |
|---|---|
| `pg_nl2sql.endpoint is not configured` | Set the endpoint in `postgresql.conf` and reload; open a new session if the reload was just sent. |
| `pg_nl2sql.api_key is not configured` | The key file is not included, or not readable by the server user. Check `include_if_exists` and reload. |
| `this function requires an AlohaDB Pro licence (feature "nl2sql")` | No licence found: put `alohadb_pro.license` in the data directory. |
| `LLM API returned HTTP 401` (with `DETAIL: Response: ...`) | Wrong key or wrong API shape: check `pg_nl2sql.api_format`. |
| `LLM API returned HTTP 429` | Rate limited by the provider: retry later or spread calls out. |
| `LLM request failed: Operation timed out after ...` | The call took longer than `pg_nl2sql.timeout`. |
| `canceling statement due to statement timeout` | `statement_timeout` ended the call. |
| `LLM reply was cut off at max_tokens` | Pass a larger `max_tokens`. |
| `LLM declined the request (stop_reason "refusal" ...)` | The model refused; rephrase the prompt. |
| `document and image content needs an Anthropic endpoint (pg_nl2sql.api_format)` | `pg_llm_complete_content()` only works with the `anthropic` shape. |
| `LLM request of N bytes exceeds pg_nl2sql.max_request_size (65536 kB)` | A large document. A superuser can raise `pg_nl2sql.max_request_size`; for `pg_docextract`, `method => 'text'` sends much less. |
| `could not connect to "host:port"` (http) or `HTTPS request failed: ...` (https) from `http_post()` | The embeddings service is unreachable, or, for `https://`, its certificate does not verify against the system CA bundle (for example `HTTPS request failed: SSL certificate problem: self-signed certificate`). |
| `permission denied for function pg_llm_complete` (or `pg_llm_complete_content`, `pg_nl2sql`, `pg_nl2sql_execute`) | Grant `EXECUTE` to the role (Steps 4 and 5). A `permission denied for function pg_llm_complete_content_c` means the database still has `pg_nl2sql` 1.3 or older: `ALTER EXTENSION pg_nl2sql UPDATE;`. |
| `function return row and query-specified return row do not match` | The `AS t(...)` column list of `pg_nl2sql_execute()` does not match the generated query; check the `NOTICE` with the SQL. |
| `permission denied to set parameter "pg_nl2sql.endpoint"` | Endpoint, key, API shape and `anthropic_version` are superuser settings. |

## Reference

### Settings

| Name | Default | When it takes effect | Meaning |
|---|---|---|---|
| `pg_nl2sql.endpoint` | empty | reload (superuser) | URL of the LLM API |
| `pg_nl2sql.api_key` | empty | reload (superuser; hidden from other roles) | API key, sent as `x-api-key` (Anthropic) or `Authorization: Bearer` |
| `pg_nl2sql.api_format` | `auto` | reload (superuser) | `auto`, `anthropic`, `openai` or `generic` |
| `pg_nl2sql.model` | `claude-opus-5-5` | any session | default model |
| `pg_nl2sql.timeout` | `300` (s) | any session | timeout of one HTTP call (1-3600 s); connecting is limited to 30 s |
| `pg_nl2sql.anthropic_version` | `2026-10-21` | reload (superuser) | `anthropic-version` header |
| `pg_nl2sql.max_request_size` | `64MB` | superuser `SET` or reload | largest LLM request body (1 MB to 512 MB); documents count base64-encoded |
| `alohadb_pro.license_key` | empty | reload (superuser-only; hidden from other roles) | licence key text; when empty the file `alohadb_pro.license` in the data directory is read |
| `pg_http.enabled` | `off` | reload (superuser) | allow `pg_http` requests |

### Functions

| Function | Returns | Notes |
|---|---|---|
| `pg_llm_complete(prompt, system, max_tokens DEFAULT 16000, model, json_schema, effort)` | `text` | not granted to `PUBLIC`; NULL prompt returns NULL |
| `pg_llm_complete_content(content jsonb, prompt, system, max_tokens, model, json_schema, effort)` | `text` | content blocks (documents, images) before the prompt; Anthropic shape only; not granted to `PUBLIC` (one grant is enough since 1.4) |
| `pg_nl2sql(question)` | `text` | generated SQL; not granted to `PUBLIC` (also `pg_nl2sql_execute`, `pg_explain_query`) |
| `pg_nl2sql_execute(question)` | `SETOF record` | runs the SQL read-only; needs `AS t(...)` |
| `pg_explain_query(sql)` | `text` | plain-English explanation |
| `nl2sql_license()` | `jsonb` | licence status (the only one granted to `PUBLIC`) |

`pg_llm_complete()` works with any AlohaDB Pro feature (`nl2sql`, `agentmem` or `docextract`); `pg_nl2sql()`, `pg_nl2sql_execute()` and `pg_explain_query()` need `nl2sql`.

### Related guides

- [Retrieval-augmented generation](rag.md): embeddings, vector and hybrid search.
- [Agent memory](agent-memory.md): `pg_agentmem`, which uses `pg_llm_complete()` to extract memories.
- [Ingest files and extract data into tables](ingest-documents.md): `pg_docextract`.
- [REST API](rest-api.md): call these functions over HTTP with `POST /rpc/<function>`.
