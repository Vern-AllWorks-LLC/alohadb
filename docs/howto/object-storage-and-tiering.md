# Object storage, Parquet files and storage tiering

Query Parquet files in place over HTTP(S) and the S3 API with `pg_parquetio`, keep object-store credentials in `pg_objectstore` and read and write single objects with it, write query results to Parquet or Arrow files, and move old partitions to a cheaper tablespace automatically with `pg_tiering`.

## What you need

- AlohaDB 22.1 unpacked in `/opt/alohadb` with a data directory in `/opt/alohadb/data` (this guide uses a database called `app` on port 5432).
- A superuser for the one-time setup: the allow-lists, foreign servers, credentials and tiering rules.
- Network access from the database server to your object store or web server. Remote reads use HTTP range requests, and the prebuilt packages include the HTTP support.
- For tiering: a second tablespace directory, for example a slower and larger disk mounted at `/mnt/cold`. Also a server restart, because the tiering worker is loaded through `shared_preload_libraries`.

`pg_parquetio` and `pg_objectstore` need no preload and no restart.

## Step 1 — Allow the directories and URLs pg_parquetio may use

By default, `pg_parquetio` reads and writes local files only under `/tmp` and reads nothing remote. Both allow-lists are superuser settings. Set them in `postgresql.conf` and reload:

```ini
pg_parquetio.allowed_paths = '/srv/parquet'                                   # comma-separated directories
pg_parquetio.allowed_urls  = 's3://lake/, https://objects.internal:9000/, https://data.example.org/'
```

```sh
psql -p 5432 -d app -c "SELECT pg_reload_conf()"
```

The two lists work as follows:

- `allowed_paths` matches whole path components after resolving symbolic links.
- `allowed_urls` matches URL prefixes, and `*` allows every URL. For S3 locations, list the bucket (`s3://lake/`). If you use a custom endpoint, list the endpoint URL as well.

A superuser can also try out a list in one session first, with `SET pg_parquetio.allowed_urls = '...'`.

```sql
CREATE EXTENSION pg_parquetio;
SHOW pg_parquetio.allowed_urls;
```

## Step 2 — Write Parquet and Arrow files

Writing needs superuser or the `pg_write_server_files` role, and a target inside `allowed_paths`:

```sql
SELECT write_parquet(
  'SELECT g AS id, g % 3 AS vendor, (g % 97) * 1.25 AS fare,
          timestamp ''2024-06-01'' + g * interval ''1 minute'' AS pickup
     FROM generate_series(1, 50000) g',
  '/srv/parquet/trips.parquet', 'zstd');                  -- returns 50000
SELECT write_arrow('SELECT id, vendor FROM some_table', '/srv/parquet/sample.arrow');
SELECT * FROM parquet_schema('/srv/parquet/trips.parquet');
```

```text
 column_name |          data_type          |         parquet_type          | nullable
-------------+-----------------------------+-------------------------------+----------
 id          | integer                     | INT32 INT(32,signed)          | t
 vendor      | integer                     | INT32 INT(32,signed)          | t
 fare        | text                        | BYTE_ARRAY STRING             | t
 pickup      | timestamp without time zone | INT64 TIMESTAMP(MICROS,local) | t
```

`write_parquet(query, path, compression, row_group_rows, page_rows)` accepts `snappy` (default), `gzip`, `zstd`, `lz4` or `none` as compression. Each file gets column statistics and a page index, which readers use to skip data. `numeric` values are written as strings. Declare the column as `numeric` or `float8` when you read it back, and the value is cast for you. `arrow_ipc_stream(query)` returns Arrow stream messages to the client instead of writing a file.

To make files available remotely, upload them to the bucket or web server with your usual tools.

## Step 3 — Read files over HTTP(S)

`read_parquet_typed()` takes a URL and a column list. Only the listed columns are downloaded, using range requests:

```sql
SELECT count(*), sum(fare)
FROM read_parquet_typed('https://data.example.org/trips.parquet')
     AS t(id int, fare numeric(10,2))
WHERE id <= 100;
```

```text
 count |   sum
-------+---------
   100 | 5827.50
```

Reading a remote location with the functions needs superuser or `pg_read_server_files`. To give other roles access, create a foreign table (Step 4) and grant `SELECT` on it.

## Step 4 — Query an S3 bucket as a foreign table

Create a `parquetio` server for the store, and put the keys in a user mapping. A user mapping is visible only to its user and to superusers.

```sql
CREATE SERVER lake FOREIGN DATA WRAPPER parquetio
  OPTIONS (region 'eu-north-1');
--  For an S3-compatible store, add:  endpoint 'https://objects.internal:9000', url_style 'path'
CREATE USER MAPPING FOR analyst SERVER lake
  OPTIONS (access_key_id 'AKIA_PLACEHOLDER', secret_access_key 'SECRET_PLACEHOLDER');
CREATE FOREIGN TABLE trips (id bigint, vendor int, fare float8, day date)
  SERVER lake OPTIONS (filename 's3://lake/trips/');      -- s3://lake/trips/day=2024-06-01/part-0.parquet ...
GRANT SELECT ON trips TO analyst;
```

The options are:

- **Server options:** `region` (default `us-east-1`), `endpoint` (superuser only; a URL such as `https://host:port`), `url_style` (`virtual` or `path`; with an endpoint, `path` is the default) and `credential`.
- **User mapping options:** `access_key_id`, `secret_access_key`, `session_token` and `credential`.

Without keys, requests are sent unsigned, which works for public buckets. Each user who queries the table needs a mapping. If the whole team uses the same keys, create one mapping `FOR PUBLIC`.

The `day=...` directories become a `day` column, and conditions on that column skip whole files:

```sql
SELECT day, count(*) FROM trips GROUP BY day ORDER BY day;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)
  SELECT count(*) FROM trips WHERE day = '2024-06-02';
```

```text
   ->  Foreign Scan on trips (actual rows=1000.00 loops=1)
         Filter: (day = '2024-06-02'::date)
         Parquet Location: s3://lake/trips/
         Parquet Columns: day
         Parquet Filter: (day = '2024-06-02'::date)
         Parquet Files: 1 read, 2 pruned
```

To let AlohaDB work out the column types, import the schema instead of writing the column list:

```sql
CREATE SCHEMA lake_import;
IMPORT FOREIGN SCHEMA ignored FROM SERVER lake INTO lake_import
  OPTIONS (filename 's3://lake/trips/', table_name 'trips_imported');
```

The function form takes the same settings as JSON, either from a server or directly:

```sql
SELECT count(*) FROM read_parquet_typed('s3://lake/trips/day=2024-06-03/part-0.parquet',
                                        '{"server": "lake"}') AS t(id int);
```

The JSON keys are `server`, `credential`, `region`, `url_style`, `endpoint` (superuser only) and `hive_partitioning`.

## Step 5 — Keep credentials and single objects in pg_objectstore

`pg_objectstore` keeps named credential sets. A `parquetio` server or user mapping can refer to one by label instead of holding the keys itself:

```sql
CREATE EXTENSION pg_objectstore;
SELECT objectstore_credential_register('s3', 'lake-prod',
  '{"access_key_id":"AKIA_PLACEHOLDER","secret_access_key":"SECRET_PLACEHOLDER","region":"eu-north-1"}');
SELECT * FROM objectstore_credential_list();         -- label, provider, created_by, created_at (no secrets)

CREATE SERVER lake2 FOREIGN DATA WRAPPER parquetio OPTIONS (region 'eu-north-1');
CREATE USER MAPPING FOR PUBLIC SERVER lake2 OPTIONS (credential 'lake-prod');
```

For S3 credentials, `pg_parquetio` reads `access_key_id`, `secret_access_key`, `region`, `endpoint` and `session_token` from the config. Options set on the server or user mapping take precedence. The provider must be `s3`; `gcs` and `azure` labels are refused with `S3 credential "..." not found`.

Treat the credential table carefully:

- **Secrets are stored as plain JSON** in `pg_objectstore_credentials`, which by default only its owner (the superuser who ran `CREATE EXTENSION`) can read.
- **The table is read with the querying user's privileges.** A non-superuser who queries a table backed by a credential label gets `permission denied for table pg_objectstore_credentials`. Granting `SELECT` on that table lets the role read every secret in it. For non-superusers, prefer user mappings with the keys (Step 4).
- **Keep keys out of shared SQL history**: run the registration from a script file with mode 600 (`psql -f`), not interactively.

### Read and write objects with pg_objectstore

`pg_objectstore` also reads, writes, lists and deletes single objects through the S3 API, with a credential label. Its requests are signed with standard SigV4 (with the `session_token`, if the credential has one).

- **Without an `endpoint`** a request goes to the regional S3 host of the credential's `region` (default `us-east-1`).
- **With an `endpoint`** in the credential config (`host`, `host:port`, or an `http://` or `https://` URL) path-style addressing is used: `endpoint/bucket/key`. Use this for S3-compatible stores.
- **Redirects are not followed.** Use the endpoint and region the store expects.

```sql
SELECT objectstore_credential_register('s3', 'objects-local',
  '{"access_key_id":"AKIA_PLACEHOLDER","secret_access_key":"SECRET_PLACEHOLDER","endpoint":"https://objects.internal:9000"}');

SELECT objectstore_put('s3://lake/exports/hello.txt', convert_to('hello', 'UTF8'), 'objects-local');
SELECT objectstore_get_text('s3://lake/exports/hello.txt', 'objects-local');          -- hello
SELECT key, size_bytes, last_modified FROM objectstore_list('s3://lake/exports/', 'objects-local');
SELECT objectstore_delete('s3://lake/exports/hello.txt', 'objects-local');
```

`objectstore_get()` returns `bytea`; `objectstore_get_text()` returns `text` and refuses bytes that are not valid in the database encoding. A failed read returns NULL with a `WARNING` that names the HTTP status (`pg_objectstore: S3 returned HTTP 404 for GET https://...`); a failed `objectstore_put()` or `objectstore_delete()` raises an error. Every operation is recorded in `pg_objectstore_log`.

CSV objects come back as one `jsonb` per row. The header line gives the keys, empty fields become `null`, and numbers and `true`/`false` become JSON values:

```sql
SELECT * FROM objectstore_read_csv('s3://lake/exports/fares.csv', 'objects-local');
SELECT * FROM objectstore_parse_csv(E'id,name\n1,"a, b"\n2,x');      -- CSV text you already have
```

```text
   objectstore_parse_csv
---------------------------
 {"id": 1, "name": "a, b"}
 {"id": 2, "name": "x"}
```

The arguments after the content are `delimiter` (one character, default `,`) and `has_header` (default `true`; without a header the keys are `col1`, `col2`, ...). `objectstore_read_csv()` reads the whole object into memory; for large files and for Parquet, use `pg_parquetio` as in Steps 3 and 4.

The functions run with the caller's privileges, so non-superusers need `SELECT` on `pg_objectstore_credentials` to use a label (see above). The `gcs` and `azure` providers were not tested for this guide.

Databases that created `pg_objectstore` 1.0 with 22.0 need `ALTER EXTENSION pg_objectstore UPDATE;` for `objectstore_parse_csv()` and the working `objectstore_read_csv()`.

## Step 6 — Move old partitions to a cold tablespace with pg_tiering

`pg_tiering` runs a background worker in one database. In each check, it moves the partitions of a range-partitioned table whose upper bound is older than a threshold. Each move is an `ALTER TABLE ... SET TABLESPACE`, which locks the partition while it is copied.

Add the following to `postgresql.conf` and restart the server:

```ini
shared_preload_libraries = 'pg_tiering'    # append to an existing list with a comma
pg_tiering.database = 'app'                # restart to change
pg_tiering.check_interval = 3600           # seconds between checks; 0 = no periodic checks
```

```sh
/opt/alohadb/bin/pg_ctl -D /opt/alohadb/data restart
```

The log should show `LOG:  pg_tiering: background worker started, check interval = 3600 s, database = "app"`. Then create the tablespace, the table and a rule:

```sql
CREATE TABLESPACE cold_ts LOCATION '/mnt/cold/alohadb';   -- directory owned by the server's OS user
CREATE EXTENSION pg_tiering;

CREATE TABLE events (id bigint, at timestamptz NOT NULL, payload text) PARTITION BY RANGE (at);
CREATE TABLE events_2026_10 PARTITION OF events FOR VALUES FROM ('2026-10-01') TO ('2026-11-01');
CREATE TABLE events_2026_11 PARTITION OF events FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
CREATE TABLE events_2026_12 PARTITION OF events FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');

INSERT INTO pg_tiering_rules (parent_table, age_threshold, target_tablespace)
VALUES ('events', '30 days', 'cold_ts');
```

A partition moves when its `TO` bound is at least `age_threshold` in the past. The table can be in any schema (`'logs.access'`). To pause a rule, set `enabled = false` on it.

The worker picks up rules at its next check. To check now, call `pg_tiering_check_now()`. It runs in your transaction, moves the partitions and returns how many it moved:

```sql
SELECT pg_tiering_check_now();
```

```text
 pg_tiering_check_now
----------------------
                    1
```

The log shows `LOG:  pg_tiering: moved partition public.events_2026_10 to tablespace "cold_ts"`. Only superusers can call `pg_tiering_check_now()` unless you grant it; the caller also needs the rights to move the partitions (`ALTER TABLE ... SET TABLESPACE`). A reload (`SELECT pg_reload_conf();`) also makes the worker check right away.

`pg_tiering_status()` shows each rule with the number of partitions it has moved, the time of its last check and the error of that check, if any:

```sql
SELECT rule_id, parent_table, target_tablespace, partitions_moved, last_check, last_error
FROM pg_tiering_status();
```

```text
 rule_id | parent_table | target_tablespace | partitions_moved |          last_check           | last_error
---------+--------------+-------------------+------------------+-------------------------------+------------
       1 | events       | cold_ts           |                1 | 2026-12-15 11:02:25.752768+02 |
```

A rule that fails (for example, because its tablespace was dropped) is logged as `WARNING:  pg_tiering: rule 1 (events) failed: ...` and its error is kept in `last_error`; the other rules still run, and the worker keeps going.

You can also check where the partitions are in the catalog:

```sql
SELECT c.relname, coalesce(t.spcname, 'pg_default') AS tablespace
FROM pg_class c LEFT JOIN pg_tablespace t ON t.oid = c.reltablespace
WHERE c.relname LIKE 'events_%' ORDER BY 1;
```

```text
    relname     | tablespace
----------------+------------
 events_2026_10 | cold_ts
 events_2026_11 | pg_default
 events_2026_12 | pg_default
```

Use only `date`, `timestamp` or `timestamptz` range partitions. Partitions bounded by `MAXVALUE` and `DEFAULT` partitions are never moved.

Databases that created `pg_tiering` 1.0 with 22.0 need `ALTER EXTENSION pg_tiering UPDATE;` for the new `pg_tiering_status()` columns and the return value of `pg_tiering_check_now()`.

## Check that it works

1. `SELECT count(*) FROM trips;` returns rows. A wrong key gives `HTTP status 403`, and a URL missing from the allow-list gives `is not in pg_parquetio.allowed_urls`.
2. `EXPLAIN (ANALYZE) SELECT ... WHERE day = ...` shows `Parquet Files: 1 read, N pruned`.
3. As `analyst`, `SELECT count(*) FROM trips;` works, and `SELECT * FROM read_parquet_typed('https://...') AS t(id int);` is refused, as intended.
4. Object store: `SELECT objectstore_get_text(...)` returns the object you wrote with `objectstore_put()`, and `pg_objectstore_log` has a row for each call.
5. After `SELECT pg_tiering_check_now();`, the catalog query in Step 6 shows the old partitions in `cold_ts`, `pg_tiering_status()` shows `partitions_moved` and an empty `last_error`, and `SELECT count(*) FROM events;` is unchanged.

## Troubleshooting

| Message | Cause and fix |
|---|---|
| `ERROR:  remote Parquet access is disabled` | `pg_parquetio.allowed_urls` is empty; set it (Step 1). |
| `ERROR:  URL "..." is not in pg_parquetio.allowed_urls` | Add the prefix. For S3 with an endpoint, list both `s3://bucket/` and the endpoint URL. |
| `ERROR:  could not read "s3://lake/trips/": HTTP status 403, SignatureDoesNotMatch` | Wrong secret key, or wrong `region` for the store. |
| `ERROR:  could not read "s3://lake/trips/": HTTP status 403, AccessDenied` | The querying user has no user mapping (unsigned request); create one for that user or `PUBLIC`. |
| `ERROR:  permission denied for table pg_objectstore_credentials` | A non-superuser used a `credential` label; use a user mapping with keys instead. |
| `ERROR:  permission denied to read remote Parquet files` | Functions on remote locations need `pg_read_server_files`; grant `SELECT` on a foreign table instead. |
| `ERROR:  output path "..." is not in an allowed directory` | Add the directory to `pg_parquetio.allowed_paths`. |
| `ERROR:  permission denied to write server file` | Writing needs superuser or `pg_write_server_files`. |
| `ERROR:  a column definition list is required for functions returning "record"` | Add `AS t(col type, ...)` after `read_parquet_typed(...)`. |
| `WARNING:  pg_objectstore: S3 returned HTTP 404 for GET https://...` and a NULL result | The object does not exist, or the bucket or endpoint is wrong. |
| `WARNING:  pg_objectstore: S3 returned HTTP 403 for ...` | Wrong keys, wrong `region`, or the keys may not access the bucket. |
| `WARNING:  pg_objectstore: S3 request failed: Could not connect to server` | The endpoint is unreachable from the database server. |
| `ERROR:  objectstore: PUT to "s3://..." failed` (or `DELETE`) | See the `WARNING` just before it for the HTTP status. |
| `ERROR:  pg_objectstore: S3 credential is missing "access_key_id" or "secret_access_key"` | Add both keys to the credential config. |
| `ERROR:  pg_objectstore: endpoint must use http or https` | Fix the `endpoint` in the credential config. |
| `ERROR:  objectstore: credential label "..." not found` | Register the label with `objectstore_credential_register()`. |
| `ERROR:  invalid byte sequence for encoding "UTF8": ...` from `objectstore_get_text()` | The object is not text in the database encoding; use `objectstore_get()`. |
| `ERROR:  function objectstore_parse_csv(...) does not exist` | `ALTER EXTENSION pg_objectstore UPDATE;`. |
| `ERROR:  permission denied for function pg_tiering_check_now` | Only superusers may call it unless granted. |
| `WARNING:  pg_tiering: rule N (...) failed: ...` | The rule's error is also in `pg_tiering_status()`. Fix the cause (for example a dropped tablespace) or set `enabled = false` on the rule. |
| Partitions are not moved | Check that the extension is installed in `pg_tiering.database`, that the worker is running, that the partition's `TO` bound is older than the threshold, and `last_error` in `pg_tiering_status()`. |

## Reference

| Setting | Default | Takes effect | Meaning |
|---|---|---|---|
| `pg_parquetio.allowed_paths` | `/tmp` | reload (superuser) | directories for local reads and all writes |
| `pg_parquetio.allowed_urls` | empty | reload (superuser) | URL prefixes allowed for remote reads; `*` = any |
| `pg_parquetio.remote_timeout` | `30` (s) | immediately (any user) | give up when a remote server sends nothing for this long |
| `pg_parquetio.remote_max_mb` | `0` (no limit) | reload (superuser) | maximum bytes one scan may download |
| `pg_parquetio.max_footer_mb` | `64` | reload (superuser) | largest file footer (metadata) read |
| `pg_parquetio.metadata_cache_entries` | `256` | immediately (any user) | parsed footers cached per session |
| `pg_parquetio.enable_pushdown` / `enable_page_index` | `on` | immediately (any user) | skip files, row groups and pages using statistics |
| `shared_preload_libraries` | empty | restart | must include `pg_tiering` for the tiering worker |
| `pg_tiering.database` | `postgres` | restart | database whose `public.pg_tiering_rules` the worker reads |
| `pg_tiering.check_interval` | `3600` (s) | reload | seconds between checks; a reload also triggers a check; `0` turns periodic checks off (`pg_tiering_check_now()` still works) |

Functions and objects used:

- **pg_parquetio:** `read_parquet_typed(location, options jsonb = '{}') AS t(...)`, `parquet_schema(location, options)`, `read_parquet(path)` (one `jsonb` per row), `write_parquet(query, path, compression = 'snappy', row_group_rows = 131072, page_rows = 20000) → bigint`, `write_arrow(query, path, batch_rows = 65536) → bigint`, `arrow_ipc_stream(query, batch_rows)`, foreign data wrapper `parquetio` (table option `filename`; column option `column_name`; `hive_partitioning`).
- **pg_objectstore:** `objectstore_credential_register(provider, label, config jsonb) → bigint` (provider `s3`, `gcs` or `azure`; config keys for `s3`: `access_key_id`, `secret_access_key`, `region`, `endpoint`, `session_token`; re-registering a label replaces it), `objectstore_credential_list()`, `objectstore_get(uri, label) → bytea`, `objectstore_get_text(uri, label) → text`, `objectstore_put(uri, data bytea, label)`, `objectstore_list(prefix, label, max_keys = 1000) → (key, size_bytes, last_modified, etag)`, `objectstore_delete(uri, label)`, `objectstore_read_csv(uri, label, delimiter = ',', has_header = true) → SETOF jsonb`, `objectstore_parse_csv(content, delimiter = ',', has_header = true) → SETOF jsonb`, table `pg_objectstore_credentials`, audit table `pg_objectstore_log`.
- **pg_tiering:** table `pg_tiering_rules (id, parent_table regclass, age_threshold interval, target_tablespace name, enabled bool, last_check timestamptz, partitions_moved bigint, last_error text)`, `pg_tiering_status() → (rule_id, parent_table, target_tablespace, enabled, partitions_moved, last_check, last_error)`, `pg_tiering_check_now() → int` (partitions moved; superuser only by default).
