# Object storage, Parquet files and storage tiering

Query Parquet files in place over HTTP(S) and the S3 API with `pg_parquetio`, keep object-store credentials in `pg_objectstore`, write query results to Parquet or Arrow files, and move old partitions to a cheaper tablespace automatically with `pg_tiering`.

## What you need

- AlohaDB 22.0 unpacked in `/opt/alohadb` with a data directory in `/opt/alohadb/data` (this guide uses a database called `app` on port 5432).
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

## Step 5 — Keep credentials in pg_objectstore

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

Do not use `pg_objectstore` to read or write S3 objects in 22.0. Use it only as the credential store for `pg_parquetio`. The `objectstore_get()`, `objectstore_get_text()`, `objectstore_list()`, `objectstore_delete()` and `objectstore_put()` functions exist, but:

- **Their S3 requests are signed in a non-standard way** (for example, the canonical path lacks its leading `/`), so an S3 server that checks signatures refuses them.
- **With an `endpoint` set, the bucket name is left out** of the request.
- **The `gcs` and `azure` providers can only reach the public cloud endpoints.** They were not tested for this guide.

For S3 reads, use `pg_parquetio` as in Steps 3 and 4. To upload files, use your object store's own tools.

## Step 6 — Move old partitions to a cold tablespace with pg_tiering

`pg_tiering` runs a background worker in one database. In each check, it moves the partitions of a range-partitioned table whose upper bound is older than a threshold. Each move is an `ALTER TABLE ... SET TABLESPACE`, which locks the partition while it is copied.

Add the following to `postgresql.conf` and restart the server:

```ini
shared_preload_libraries = 'pg_tiering'    # append to an existing list with a comma
pg_tiering.database = 'app'
pg_tiering.check_interval = 3600           # seconds between checks; do not use 0 in 22.0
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

A partition moves when its `TO` bound is at least `age_threshold` in the past. To pause a rule, set `enabled = false` on it.

The worker picks up rules at its next check. To trigger a check now, reload the configuration. The reload wakes the worker, and it checks right away:

```sh
psql -p 5432 -d app -c "SELECT pg_reload_conf()"
```

The log then shows:

```text
LOG:  pg_tiering: configuration reloaded, check interval = 3600 s
LOG:  pg_tiering: moved partition ... to tablespace ...
```

The partition names in these log lines can come out garbled in 22.0. Check where the partitions are in the catalog instead:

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

Keep within these limits in 22.0:

- **Put partitioned tables in the `public` schema and use lower-case names.** If a rule names a table in another schema, the worker fails with `ERROR:  relation "logs.access_2026_01" does not exist`, exits, and fails again on every restart (once a minute) until you delete or disable that rule.
- **Use only `date`, `timestamp` or `timestamptz` range partitions.** Partitions bounded by `MAXVALUE` and `DEFAULT` partitions are never moved.
- **Do not call `pg_tiering_check_now()`.** It fails with `ERROR:  StartTransactionCommand: unexpected state STARTED`. Reload the configuration instead.
- **Do not rely on `pg_tiering_status()`.** It only reports checks made by the calling session itself, so it is empty in a normal session. Use the catalog query above and the server log.

## Check that it works

1. `SELECT count(*) FROM trips;` returns rows. A wrong key gives `HTTP status 403`, and a URL missing from the allow-list gives `is not in pg_parquetio.allowed_urls`.
2. `EXPLAIN (ANALYZE) SELECT ... WHERE day = ...` shows `Parquet Files: 1 read, N pruned`.
3. As `analyst`, `SELECT count(*) FROM trips;` works, and `SELECT * FROM read_parquet_typed('https://...') AS t(id int);` is refused, as intended.
4. After a reload, the catalog query in Step 6 shows the old partitions in `cold_ts`, and `SELECT count(*) FROM events;` is unchanged.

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
| `WARNING:  objectstore_s3: HTTP 404 for https://...` and a NULL result | The object (or, with an endpoint, the path without the bucket) does not exist; see Step 5. |
| `ERROR:  pg_objectstore: S3 credential is missing "access_key_id" or "secret_access_key"` | Add both keys to the credential config. |
| `ERROR:  StartTransactionCommand: unexpected state STARTED` | From `pg_tiering_check_now()`; reload the configuration instead. |
| Partitions are not moved | Check that the extension is installed in `pg_tiering.database`, that the worker is running, that the partition's `TO` bound is older than the threshold, and the schema/name limits in Step 6. |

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
| `pg_tiering.database` | `postgres` | reload | database whose `public.pg_tiering_rules` the worker reads |
| `pg_tiering.check_interval` | `3600` (s) | reload | seconds between checks; a reload also triggers a check. Do not set `0` in 22.0: the worker then checks continuously instead of waiting |

Functions and objects used:

- **pg_parquetio:** `read_parquet_typed(location, options jsonb = '{}') AS t(...)`, `parquet_schema(location, options)`, `read_parquet(path)` (one `jsonb` per row), `write_parquet(query, path, compression = 'snappy', row_group_rows = 131072, page_rows = 20000) → bigint`, `write_arrow(query, path, batch_rows = 65536) → bigint`, `arrow_ipc_stream(query, batch_rows)`, foreign data wrapper `parquetio` (table option `filename`; column option `column_name`; `hive_partitioning`).
- **pg_objectstore:** `objectstore_credential_register(provider, label, config jsonb) → bigint` (provider `s3`, `gcs` or `azure`; re-registering a label replaces it), `objectstore_credential_list()`, table `pg_objectstore_credentials`, audit table `pg_objectstore_log`.
- **pg_tiering:** table `pg_tiering_rules (id, parent_table regclass, age_threshold interval, target_tablespace name, enabled bool)`, `pg_tiering_status()`, `pg_tiering_check_now()` (see the limits in Step 6).
