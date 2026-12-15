# Use AlohaDB as a key-value cache

Cache values, counters, locks, sessions and rate limits inside AlohaDB with `pg_cache` (shared memory), `pg_kv` (unlogged table) and `pg_ratelimit` (token buckets and a session table), and call them from SQL, an application or HTTP.

## What you need

- AlohaDB 22.1 installed in `/opt/alohadb` with a data directory `/opt/alohadb/data` (examples use `psql -p 5432 -d app`).
- Superuser access to edit `postgresql.conf` and restart the server (needed for `pg_cache` and `pg_ratelimit`; `pg_kv` needs no restart).
- For the Python example: Python 3 with the `psycopg` driver (`pip install "psycopg[binary]"`).
- Optional, for HTTP access: `pg_restapi` (see [rest-api.md](rest-api.md)).

## Step 1 — Load pg_cache and pg_ratelimit at server start

`pg_cache` and `pg_ratelimit` keep their data in shared memory, which is reserved when the server starts. Add them to `shared_preload_libraries` and size the cache in `/opt/alohadb/data/postgresql.conf`:

```ini
shared_preload_libraries = 'pg_cache, pg_ratelimit'   # keep any libraries already listed

pg_cache.max_memory = 64MB        # memory for cached values (default 32MB)
pg_cache.max_entries = 100000     # maximum number of keys (default 10000)
pg_ratelimit.max_entries = 10000  # rate-limit buckets (default 10000)
```

All four settings take effect only at a **restart** (a reload just logs `parameter "pg_cache.max_entries" cannot be changed without restarting the server`):

```sh
/opt/alohadb/bin/pg_ctl -D /opt/alohadb/data restart
```

How much shared memory this reserves:

- `pg_cache.max_memory` bytes for the values, plus a key table of roughly 330 bytes per `pg_cache.max_entries` slot (keys are up to 255 bytes). With the values above: 64 MB + 32 MB.
- About 800 bytes per `pg_ratelimit.max_entries` bucket (8 MB for the default 10000).

You can confirm it after the restart:

```sql
SELECT name, pg_size_pretty(allocated_size)
FROM pg_shmem_allocations
WHERE name LIKE 'pg_cache%' OR name LIKE 'pg_ratelimit%';
```

```
       name        | pg_size_pretty
-------------------+----------------
 pg_cache hash     | 32 MB
 pg_ratelimit_hash | 7943 kB
 pg_cache control  | 64 MB
```

A single value may use at most a quarter of `pg_cache.max_memory` (16 MB with 64MB).

## Step 2 — Create the extensions and grant access

```sql
CREATE EXTENSION pg_cache;
CREATE EXTENSION pg_kv;
CREATE EXTENSION pg_ratelimit;
```

The `pg_cache` and `pg_kv` functions are revoked from `PUBLIC`; grant what your application role needs. `pg_kv` functions run with the caller's rights, so the role also needs privileges on the `kv_store` table:

```sql
CREATE ROLE web LOGIN PASSWORD 'change-me';

GRANT EXECUTE ON FUNCTION
    cache_get(text), cache_get_text(text),
    cache_set(text, jsonb, interval), cache_set_text(text, text, interval),
    cache_delete(text), cache_add(text, text, interval), cache_incr(text, bigint, interval)
TO web;

GRANT SELECT, INSERT, UPDATE, DELETE ON kv_store TO web;
GRANT EXECUTE ON FUNCTION kv_get(text), kv_set(text, text, interval),
    kv_del(text), kv_incr(text, bigint, interval) TO web;
```

`pg_ratelimit` functions are executable by every role, except `ratelimit_reset_all()`, which only superusers (or roles you grant it to) may call. The session functions run with the caller's rights, so a role that uses them needs privileges on the `pg_ratelimit_sessions` table:

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON pg_ratelimit_sessions TO web;
```

Databases that created `pg_ratelimit` 1.0 with an earlier 22.0 build get these defaults (and the fixes described below) with `ALTER EXTENSION pg_ratelimit UPDATE;`.

## Step 3 — Cache values with pg_cache

Values are `jsonb` (`cache_set` / `cache_get`) or `text` (`cache_set_text` / `cache_get_text`), with an optional time to live:

```sql
SELECT cache_set('user:42', '{"id":42,"name":"Kai"}', '10 minutes');
SELECT cache_get('user:42')->>'name';        -- Kai
SELECT cache_ttl('user:42');                 -- 00:09:59.99...
SELECT cache_set_text('greeting', 'hello');  -- no TTL
SELECT cache_ttl('greeting');                -- infinity
SELECT cache_expire('greeting', '1 hour');   -- add or change a TTL; NULL removes it
SELECT cache_delete('user:42');              -- true if it existed
SELECT cache_keys('user:%');                 -- LIKE pattern
```

A missing or expired key returns `NULL`. Expired entries are skipped on read and removed by eviction or by `SELECT cache_purge_expired();`.

### Transactional writes

By default (`pg_cache.transactional = on`) `cache_set`, `cache_set_text`, `cache_delete`, `cache_expire` and `cache_flush` are applied when the transaction **commits** and discarded on rollback. The writing transaction sees its own pending writes:

```sql
BEGIN;
UPDATE products SET name = 'Desk lamp' WHERE id = 1;
SELECT cache_delete('product:1');            -- invalidation commits with the update
SELECT cache_set_text('tx', 'v1');
SELECT cache_get_text('tx');                 -- v1 (own write)
ROLLBACK;
SELECT cache_get_text('tx');                 -- NULL: nothing was applied
```

`cache_add` (store only if absent) and `cache_incr` (atomic counter) always act **immediately**, even if the transaction rolls back, so they work as locks and counters:

```sql
SELECT cache_add('lock:job:7', 'worker-3', '30 seconds');   -- t for the first caller
SELECT cache_add('lock:job:7', 'worker-4', '30 seconds');   -- f while the lock lives
SELECT cache_incr('hits:/home');                            -- 1
SELECT cache_incr('hits:/home', 10, '1 hour');              -- 11
```

For classic, immediate cache writes set `pg_cache.transactional = off` per session or per role (no restart needed):

```sql
ALTER ROLE web SET pg_cache.transactional = off;
```

### Eviction and scope

When the cache reaches `pg_cache.max_entries` keys or `pg_cache.max_memory` bytes, entries are evicted with the SIEVE algorithm (recently read entries get a second chance). The cache is **one per server**: every database sees the same keys, so prefix keys per application (`shop:product:1`). Its content is lost on every restart or crash.

### Monitor the cache

```sql
SELECT * FROM cache_stats();
```

```
 entries | max_entries | used_bytes | max_bytes | hits | misses | evictions | expired | dropped
---------+-------------+------------+-----------+------+--------+-----------+---------+---------
      16 |          16 |       1600 |   1048576 |    0 |      1 |        24 |       0 |       0
```

`evictions` growing fast means the cache is too small; `dropped` counts committed writes that could not be stored. Clear everything with `SELECT cache_flush();`.

## Step 4 — Use the cache from an application

The cache is plain SQL, so any PostgreSQL driver works. A read-through cache in Python with `psycopg`:

```python
import psycopg
from psycopg.types.json import Jsonb

DSN = "host=localhost port=5432 dbname=app user=web password=change-me"

def get_product(conn, product_id):
    key = f"product:{product_id}"
    cached = conn.execute("SELECT cache_get(%s)", (key,)).fetchone()[0]
    if cached is not None:
        return cached, "hit"
    row = conn.execute(
        "SELECT jsonb_build_object('id', id, 'name', name, 'price', price)"
        " FROM products WHERE id = %s", (product_id,)).fetchone()
    if row is None:
        return None, "miss"
    conn.execute("SELECT cache_set(%s, %s, %s::interval)",
                 (key, Jsonb(row[0]), "10 minutes"))
    return row[0], "miss"

def rename_product(conn, product_id, new_name):
    # The update and the invalidation commit (or roll back) together.
    with conn.transaction():
        conn.execute("UPDATE products SET name = %s WHERE id = %s",
                     (new_name, product_id))
        conn.execute("SELECT cache_delete(%s)", (f"product:{product_id}",))

with psycopg.connect(DSN, autocommit=True) as conn:
    print(get_product(conn, 1))
    print(get_product(conn, 1))
    rename_product(conn, 1, "Desk lamp")
    print(get_product(conn, 1))
```

Output:

```
({'id': 1, 'name': 'Lamp', 'price': 19.9}, 'miss')
({'id': 1, 'name': 'Lamp', 'price': 19.9}, 'hit')
({'id': 1, 'name': 'Desk lamp', 'price': 19.9}, 'miss')
```

Use autocommit (or short transactions): with transactional writes, a `cache_set` inside a long-running transaction is invisible to others until it commits.

## Step 5 — Store data that must survive restarts with pg_kv

`pg_kv` offers a similar API on an **unlogged table** (`kv_store`). It needs no preloading and has no memory cap. Every call is an ordinary transactional SQL statement.

```sql
SELECT kv_set('session:9f2c', '{"user":7}', '30 minutes');
SELECT kv_get('session:9f2c');                         -- {"user":7}
SELECT * FROM kv_get_many(ARRAY['session:9f2c', 'flag:new-checkout']);
SELECT kv_add('idem:order-123', 'processing', '1 day');   -- t, then f
SELECT kv_incr('signups:2026-12-14');                  -- 1
SELECT kv_expire('session:9f2c', '1 hour');
SELECT kv_ttl('session:9f2c');
SELECT kv_keys('session:%');
SELECT kv_del('session:9f2c');
```

Values are `text` (store JSON as text and cast with `::jsonb` when reading). Expired rows are hidden from reads but stay in the table until you purge them, for example every five minutes with `pg_cronjobs`:

```sql
SELECT cron_schedule('*/5 * * * *', 'SELECT kv_purge_expired()');
```

Durability trade-off: writes skip the WAL, so they are fast and are not replicated to standbys. Data **survives a clean restart** but the table is **emptied after a crash** (an immediate shutdown counts as a crash). Do not keep anything in `pg_kv` that you cannot rebuild.

## Step 6 — Rate limiting and sessions with pg_ratelimit

### Token bucket

`ratelimit_check(key, max_tokens, refill_rate, refill_interval)` returns `true` if a request is allowed. A new key starts with `max_tokens` tokens; each call takes one; `refill_rate` tokens are added per `refill_interval`:

```sql
SELECT g, ratelimit_check('ip:203.0.113.7', 3, 1, '1 second')
FROM generate_series(1, 5) g;
```

```
 g | ratelimit_check
---+-----------------
 1 | t
 2 | t
 3 | t
 4 | f
 5 | f
```

```sql
SELECT ratelimit_remaining('ip:203.0.113.7');   -- tokens left (NULL for a key not seen yet)
SELECT ratelimit_reset('ip:203.0.113.7');       -- forget one key
SELECT * FROM ratelimit_stats();                -- key, tokens, max_tokens, last_refill_time
```

### Sliding window

`ratelimit_sliding_window(key, max_requests, window)` allows at most `max_requests` per window. The window is counted in whole seconds and may be at most 60 seconds; for longer periods use `ratelimit_check`.

```sql
SELECT ratelimit_sliding_window('user:42', 100, '1 minute');
```

Buckets live in shared memory: they are shared by all databases and reset on restart. When all `pg_ratelimit.max_entries` buckets are in use and a new key arrives, idle buckets are removed to make room. A bucket is idle when its tokens have refilled to the maximum and its sliding window has no requests left, so removing it changes no decision: a new bucket for that key starts the same way. Only if no bucket is idle does the call fail with `ERROR:  pg_ratelimit: all 10000 buckets are in use`. Size `pg_ratelimit.max_entries` for the number of keys that are active at the same time (for example client IPs within one refill period), not for all keys ever seen. You can still remove keys yourself with `ratelimit_reset(key)` (or, as a superuser, `ratelimit_reset_all()`).

### Session store

Session data is kept in the ordinary (logged, durable) table `pg_ratelimit_sessions`; the TTL defaults to 24 hours:

```sql
SELECT session_set('sess-9', 'cart', '{"items":3}', '24 hours');
SELECT session_set('sess-9', 'user', '7');
SELECT session_get('sess-9', 'cart');     -- {"items": 3}
SELECT session_get_all('sess-9');         -- {"cart": {"items": 3}, "user": 7}
SELECT session_touch('sess-9', '2 hours'); -- new TTL for every key of the session
SELECT session_delete('sess-9');          -- removes the whole session
```

Expired rows are hidden but not deleted automatically; schedule a cleanup:

```sql
SELECT cron_schedule('*/15 * * * *',
    'DELETE FROM pg_ratelimit_sessions WHERE expires_at <= now()');
```

`session_touch(session_id)` without a TTL resets it to 24 hours.

## Step 7 — Reach the cache over HTTP (optional)

`pg_restapi` can call SQL functions with `POST /rpc/<function>` for the schemas listed in `pg_restapi.rpc_schemas`. Expose a small wrapper schema instead of `public`:

```sql
CREATE SCHEMA cache_api;
GRANT USAGE ON SCHEMA cache_api TO web;
CREATE FUNCTION cache_api.get(key text) RETURNS jsonb
    LANGUAGE sql VOLATILE AS $$ SELECT public.cache_get(key) $$;
CREATE FUNCTION cache_api.put(key text, value jsonb, ttl_seconds int DEFAULT 300) RETURNS void
    LANGUAGE sql VOLATILE AS $$ SELECT public.cache_set(key, value, make_interval(secs => ttl_seconds)) $$;
REVOKE ALL ON FUNCTION cache_api.get(text), cache_api.put(text, jsonb, int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION cache_api.get(text), cache_api.put(text, jsonb, int) TO web;
```

```ini
pg_restapi.rpc_schemas = 'cache_api'
```

```sh
curl -X POST http://localhost:8432/rpc/put -H 'Content-Type: application/json' \
     -d '{"key":"user:7","value":{"name":"Ana"},"ttl_seconds":600}'
curl -X POST http://localhost:8432/rpc/get -H 'Content-Type: application/json' -d '{"key":"user:7"}'
```

```json
{"name": "Ana"}
```

The default port is 8432 (`pg_restapi.port`). Authentication, roles and TLS are described in [rest-api.md](rest-api.md).

## Choosing between them

| | `pg_cache` | `pg_kv` | `pg_ratelimit` |
|---|---|---|---|
| Storage | Shared memory | Unlogged table | Shared memory (buckets), logged table (sessions) |
| Preload and restart needed | Yes | No | Yes |
| Size limit | `pg_cache.max_memory`, `pg_cache.max_entries` | Disk | `pg_ratelimit.max_entries` buckets |
| When full | SIEVE eviction | Grows | Idle buckets are removed; new keys fail only if none is idle |
| Clean restart | Emptied | Kept | Buckets emptied, sessions kept |
| Crash | Emptied | Emptied | Buckets emptied, sessions kept |
| Transactions | Writes apply on commit (`cache_add`, `cache_incr` immediate) | Fully transactional | Immediate (buckets), transactional (sessions) |
| Scope | Whole server | One database | Buckets whole server, sessions one database |
| Best for | Hot read-through caching, counters, short locks | Idempotency keys, feature flags, moderate-rate sessions | Request throttling, simple session data |

## Check that it works

```sql
SELECT cache_set_text('check', 'ok'), cache_get_text('check');   -- ok
SELECT kv_set('check', 'ok'), kv_get('check');                   -- ok
SELECT ratelimit_check('check', 1, 1, '1 minute');               -- t
SELECT entries, hits, misses FROM cache_stats();
```

## Troubleshooting

- `ERROR:  pg_cache must be loaded via "shared_preload_libraries"` or `ERROR:  pg_ratelimit must be loaded via shared_preload_libraries`: add the library to `shared_preload_libraries` and restart (Step 1).
- `ERROR:  permission denied for function cache_get_text`: grant `EXECUTE` to the role (Step 2).
- `ERROR:  pg_cache value too large (300000 bytes, maximum is 262144)`: a value may be at most a quarter of `pg_cache.max_memory`; raise it and restart.
- `ERROR:  pg_cache TTL must be a positive, finite interval` / `ERROR:  pg_kv TTL must be positive`: pass `NULL` for no expiry, never zero or a negative interval.
- `ERROR:  pg_cache value for key "tx" is not an integer` (or `pg_kv value for key ...`): `cache_incr` / `kv_incr` only work on integer values.
- `ERROR:  cannot PREPARE a transaction that has pending pg_cache writes`: do cache writes outside two-phase transactions.
- `could not access file "": No such file or directory` at startup: `ALTER SYSTEM SET shared_preload_libraries = ''` writes an empty library name; remove the line from `postgresql.auto.conf`.
- `ERROR:  window_size must be at most 60 seconds` from `ratelimit_sliding_window`: use a window of 60 seconds or less, or `ratelimit_check` for longer periods.
- `ERROR:  permission denied for function ratelimit_reset_all`: only superusers may clear all buckets unless you grant it.
- `ERROR:  permission denied for table pg_ratelimit_sessions`: grant the table privileges to the role (Step 2).
- `ERROR:  pg_ratelimit: all 10000 buckets are in use` (`HINT:  Increase pg_ratelimit.max_entries (needs a restart).`) from `ratelimit_check` or `ratelimit_sliding_window`: more keys are active at the same time than there are buckets, and none is idle. Raise `pg_ratelimit.max_entries` and restart. Until then, a superuser can free all buckets with `SELECT ratelimit_reset_all();`.
- `ratelimit_remaining()` returns NULL: no request has been seen for that key since the last restart (or the bucket was reset or removed as idle). Treat it as a full bucket.

## Reference

### Settings

| Name | Default | When it takes effect | Meaning |
|---|---|---|---|
| `shared_preload_libraries` | empty | Restart | Must include `pg_cache` and `pg_ratelimit` |
| `pg_cache.max_memory` | `32MB` | Restart | Memory for cached values; one value may use a quarter of it |
| `pg_cache.max_entries` | `10000` | Restart | Maximum number of keys (16 to 50000000) |
| `pg_cache.transactional` | `on` | Immediately (any user, `SET`) | Apply cache writes at commit; `off` makes them immediate |
| `pg_ratelimit.max_entries` | `10000` | Restart | Number of rate-limit buckets (100 to 1000000) |
| `pg_restapi.rpc_schemas` | empty | Reload | Schemas callable with `POST /rpc/<function>` |

### Functions

| Function | Returns | Notes |
|---|---|---|
| `cache_set(key text, value jsonb, ttl interval DEFAULT NULL)` | void | Transactional |
| `cache_set_text(key text, value text, ttl interval DEFAULT NULL)` | void | Transactional |
| `cache_get(key text)` / `cache_get_text(key text)` | jsonb / text | NULL if missing or expired |
| `cache_delete(key text)` | boolean | Transactional |
| `cache_expire(key text, ttl interval)` | boolean | NULL TTL removes the expiry |
| `cache_ttl(key text)` | interval | `infinity` = no expiry, NULL = missing |
| `cache_add(key text, value text, ttl interval DEFAULT NULL)` | boolean | Immediate; true if stored |
| `cache_incr(key text, delta bigint DEFAULT 1, ttl interval DEFAULT NULL)` | bigint | Immediate |
| `cache_keys(pattern text DEFAULT '%')` | setof text | LIKE pattern |
| `cache_purge_expired()` / `cache_flush()` | bigint | Entries removed |
| `cache_stats()` | record | entries, max_entries, used_bytes, max_bytes, hits, misses, evictions, expired, dropped |
| `kv_set`, `kv_add(key, value text, ttl interval DEFAULT NULL)` | void / boolean | |
| `kv_get(key)`, `kv_get_many(keys text[])` | text / table(key, value) | |
| `kv_del`, `kv_expire(key, ttl)`, `kv_ttl`, `kv_incr(key, delta DEFAULT 1, ttl DEFAULT NULL)` | | Same meaning as the `cache_` functions |
| `kv_keys(pattern DEFAULT '%')`, `kv_purge_expired()`, `kv_flush()` | | |
| `ratelimit_check(key text, max_tokens int, refill_rate float8, refill_interval interval)` | boolean | Token bucket |
| `ratelimit_sliding_window(key text, max_requests int, window_size interval)` | boolean | Window of at most 60 s |
| `ratelimit_remaining(key)`, `ratelimit_reset(key)`, `ratelimit_reset_all()`, `ratelimit_stats()` | | `ratelimit_remaining()` is NULL for an unknown key; `ratelimit_reset_all()` superuser only by default |
| `session_set(session_id text, key text, value jsonb, ttl text DEFAULT '24 hours')` | void | |
| `session_get(session_id, key)`, `session_get_all(session_id)`, `session_delete(session_id)` | jsonb / jsonb / void | |
| `session_touch(session_id text, ttl interval DEFAULT '24 hours')` | void | New TTL for all keys of a session |
