# Connection pooling and scale-to-zero

Keep the number of server connections small, and have an idle AlohaDB instance detect inactivity and hand off to your platform to stop it, with `pg_pool`, `pg_scale` and application-side pooling.

**Status in AlohaDB 22.0:** `pg_pool` is a preview and does **not** accept client connections yet. Its background worker starts and says so in the log (`the connection proxy is not implemented in this release, so port 6432 is not opened`); clients connecting to that port get `Connection refused`. There are no pool modes and no pooler authentication. Until a release adds the proxy, pool connections in the application (Step 3) or with a separate pooler that speaks the PostgreSQL wire protocol. `pg_scale` works as described below, but it only detects idleness and runs a command; stopping and starting the server is up to you.

## What you need

- AlohaDB 22.0 installed in `/opt/alohadb` with a data directory `/opt/alohadb/data` (examples use `psql -p 5432 -d app`).
- Superuser access to edit `postgresql.conf` and restart the server.
- A database named `postgres` (the `pg_scale` worker connects to it; `initdb` creates it).
- For scale-to-zero: something that can start the server again when traffic returns (a service manager, a container platform or a script). AlohaDB does not wake up by itself.
- For the Python example: Python 3 with `psycopg` and `psycopg_pool` (`pip install "psycopg[binary]" psycopg_pool`).

## Step 1 — Load the extensions

Add the libraries to `/opt/alohadb/data/postgresql.conf` (keep any you already load):

```ini
shared_preload_libraries = 'pg_pool, pg_scale'

pg_pool.port = 6432              # reserved for the pooler (default 6432)
pg_pool.size = 20                # backend connections per pool (default 20)

pg_scale.auto_suspend = off      # turned on in Step 5
pg_scale.suspend_after = 5min    # idle time before suspending (10s to 24h)
pg_scale.min_connections = 0     # suspend only with at most this many client connections
```

`shared_preload_libraries` needs a **restart**; the `pg_pool.*` and `pg_scale.*` settings can later be changed with a **reload** (`SELECT pg_reload_conf();`).

```sh
/opt/alohadb/bin/pg_ctl -D /opt/alohadb/data restart
```

The log shows both workers:

```
LOG:  pg_pool: background worker started; the connection proxy is not implemented in this release, so port 6432 is not opened (pool_size=20)
LOG:  pg_scale: background worker started (suspend_after=300s, auto_suspend=off)
```

Then create the SQL functions in the database you manage the server from:

```sql
CREATE EXTENSION pg_pool;
CREATE EXTENSION pg_scale;
```

## Step 2 — Check what pg_pool does

```sql
SELECT * FROM pool_settings();
```

```
 setting_name | setting_value
--------------+---------------
 pool_port    | 6432
 pool_size    | 20
 running      | true
 num_pools    | 0
```

`running = true` only means the worker process is alive. Test the port with a real client before relying on it:

```sh
/opt/alohadb/bin/psql "host=localhost port=6432 dbname=app user=web connect_timeout=3" -c 'SELECT 1'
```

In AlohaDB 22.0 this fails, as the startup message announced:

```
psql: error: connection to server at "localhost" (127.0.0.1), port 6432 failed: Connection refused
	Is the server running on that host and accepting TCP/IP connections?
```

`pool_status()` returns no rows and `pool_reset(pool_name)` only clears statistics (`WARNING:  pg_pool: pool "x" not found` for an unknown name). Clients must connect to the server port (`5432`) directly. Leave `pg_pool` out of `shared_preload_libraries` if you do not need it; it does not change how the server accepts connections.

## Step 3 — Pool connections in the application

A client-side pool lets many threads or requests share a few server connections. With `psycopg_pool`, 200 requests from 20 threads use at most 5 server connections:

```python
from concurrent.futures import ThreadPoolExecutor
from psycopg_pool import ConnectionPool

pool = ConnectionPool("host=localhost port=5432 dbname=app user=web password=change-me",
                      min_size=0, max_size=5, max_idle=60, open=True)

def handle(i):
    with pool.connection() as conn:
        return conn.execute("SELECT pg_backend_pid()").fetchone()[0]

with ThreadPoolExecutor(20) as ex:
    pids = list(ex.map(handle, range(200)))
print("requests:", len(pids), "server connections used:", len(set(pids)))
pool.close()
```

```
requests: 200 server connections used: 5
```

`min_size=0` with `max_idle=60` lets the pool close all its connections after a minute without traffic, which is what lets `pg_scale` see an idle server. A pool that keeps connections open (`min_size` above 0) prevents auto-suspend unless you raise `pg_scale.min_connections`.

Clients that only need HTTP can use `pg_restapi` instead: its workers keep their own server sessions, so HTTP requests do not open database connections (see [rest-api.md](rest-api.md)).

## Step 4 — Watch activity with pg_scale

The `pg_scale` worker samples `pg_stat_activity` every 10 seconds (client backends only; background workers are not counted):

```sql
SELECT * FROM scale_status();
```

```
     setting_name     |         setting_value
----------------------+-------------------------------
 auto_suspend_enabled | false
 suspend_after_secs   | 300
 min_connections      | 0
 current_connections  | 0
 active_connections   | 0
 idle_seconds         | 25.686
 last_activity        | 2026-12-14 08:11:16.750245+02
 suspended            | false
```

`scale_activity()` queries `pg_stat_activity` directly (it includes your own session):

```sql
SELECT * FROM scale_activity();
```

```
 total_connections | active_connections | idle_connections | idle_seconds |         last_activity
-------------------+--------------------+------------------+--------------+-------------------------------
                 1 |                  1 |                0 |       -1e-06 | 2026-12-14 08:11:42.437378+02
```

Idle time counts from the last time the worker saw a non-idle session (or from server start). Statements that start and finish between two samples are not seen.

An idle but open connection counts towards `current_connections`, so with `min_connections = 0` a forgotten session keeps the server awake. Close idle sessions on the server side with the standard `idle_session_timeout` (milliseconds), for example for the application role:

```sql
ALTER ROLE web SET idle_session_timeout = 60000;
```

The session is then ended with `FATAL:  terminating connection due to idle-session timeout`. Keep the client pool's `max_idle` below this value so the pool closes connections before the server does.

## Step 5 — Turn on auto-suspend

A suspend does two things, and nothing else:

1. writes the marker file `/tmp/pg_suspended` (content `suspended`), and
2. runs `pg_scale.suspend_command` as the operating-system user of the server, if it is set.

The server keeps running unless your command stops it. To stop it, use `pg_ctl` with `-W` (do not wait), because the command runs inside a server process:

```ini
pg_scale.auto_suspend = on
pg_scale.suspend_after = 5min
pg_scale.suspend_command = '/opt/alohadb/bin/pg_ctl stop -D /opt/alohadb/data -m fast -W'
```

```sql
SELECT pg_reload_conf();
```

After `suspend_after` without activity and with at most `min_connections` client connections, the log shows:

```
LOG:  pg_scale: auto-suspending database (idle for 300 seconds, connections=0)
LOG:  received fast shutdown request
LOG:  database system is shut down
```

Your platform starts the server again (`/opt/alohadb/bin/pg_ctl -D /opt/alohadb/data start`) when it is needed. Delete `/tmp/pg_suspended` when you start the server: `pg_scale` never removes it. Note that the idle timer starts at server start, so a server that nobody connects to within `suspend_after` suspends again.

Instead of stopping the server you can let the command notify your platform (for example `touch /opt/alohadb/run/suspend-requested`) and let the platform decide.

To suspend by hand (writes the marker, runs the command):

```sql
SELECT scale_suspend();
```

```
 Marker file written to /tmp/pg_suspended. Suspend command executed successfully.
```

`scale_configure(suspend_after => '10 minutes', min_connections => 1)` changes the values in shared memory without editing the configuration, but the next reload overwrites them with the configuration file values. Prefer the settings.

## Step 6 — Allow operators to use the management functions

`scale_suspend()` (which runs `pg_scale.suspend_command`), `scale_configure()` and `pool_reset()` are not executable by `PUBLIC`: only superusers may call them, and other roles get `ERROR:  permission denied for function scale_suspend`. Grant them to an operations role if needed:

```sql
CREATE ROLE ops NOLOGIN;
GRANT EXECUTE ON FUNCTION scale_suspend(), scale_configure(interval, int), pool_reset(text) TO ops;
```

The status functions (`scale_status()`, `scale_activity()`, `pool_settings()`, `pool_status()`) remain readable by every role. Databases that created `pg_scale` or `pg_pool` 1.0 with an earlier 22.0 build get these defaults with `ALTER EXTENSION pg_scale UPDATE;` and `ALTER EXTENSION pg_pool UPDATE;`.

For per-client request limits (token bucket, sliding window), see `pg_ratelimit` in [kv-cache.md](kv-cache.md).

## Check that it works

```sql
SELECT setting_name, setting_value FROM scale_status()
WHERE setting_name IN ('auto_suspend_enabled', 'suspend_after_secs', 'suspended');
SELECT * FROM pool_settings();
```

Then close all client connections (including pools) and watch the log for `pg_scale: auto-suspending database` after `suspend_after` plus up to 10 seconds.

## Troubleshooting

- `ERROR:  permission denied for function scale_suspend` (or `scale_configure`, `pool_reset`): call it as a superuser or grant it (Step 6).
- `Connection refused` on port 6432 (`pg_pool.port`): expected in AlohaDB 22.0; `pg_pool` does not open its port yet (Step 2). Connect to the server port.
- `ERROR:  pg_pool must be loaded via shared_preload_libraries` or `ERROR:  pg_scale shared memory not initialized` / `HINT:  Add pg_scale to shared_preload_libraries.`: add the library and restart.
- `ERROR:  suspend_after must be at least 10 seconds` (or `at most 24 hours`) from `scale_configure`: use a value in that range.
- Auto-suspend never fires again: after one suspend (automatic or `scale_suspend()`), `suspended` stays `true` until the server restarts; there is no resume function. If your command did not stop the server, restart it to re-arm auto-suspend.
- Auto-suspend never fires at all: check `current_connections` in `scale_status()`; open idle connections (client pools, monitoring agents, a forgotten `psql`) keep the server awake. Use `idle_session_timeout` (Step 4) or raise `pg_scale.min_connections`.
- `scale_configure` values are lost: a reload replaces them with the settings from the configuration files.
- Several clusters on one host: all of them write the same `/tmp/pg_suspended`; tell them apart with `pg_scale.suspend_command` instead of the marker file. Service managers with a private `/tmp` hide the file from other processes.
- `could not access file "": No such file or directory` at startup: `ALTER SYSTEM SET shared_preload_libraries = ''` writes an empty library name; remove the line from `postgresql.auto.conf`.

## Reference

### Settings

| Name | Default | When it takes effect | Meaning |
|---|---|---|---|
| `shared_preload_libraries` | empty | Restart | Must include `pg_pool` and/or `pg_scale` |
| `pg_pool.port` | `6432` | Reload | Port reserved for the pooler (not opened in 22.0) |
| `pg_pool.size` | `20` | Reload | Backend connections per pool (1 to 1000; not used in 22.0) |
| `pg_scale.auto_suspend` | `off` | Reload | Suspend automatically when idle |
| `pg_scale.suspend_after` | `3600` (1h) | Reload | Idle seconds before suspending (10 to 86400; units like `5min` accepted) |
| `pg_scale.min_connections` | `0` | Reload | Suspend only with at most this many client connections |
| `pg_scale.suspend_command` | empty | Reload | Shell command run on suspend, as the server's OS user |
| `idle_session_timeout` | `0` (off) | Session / role | Ends sessions idle outside a transaction (PostgreSQL setting) |

### Functions

| Function | Returns | Meaning |
|---|---|---|
| `pool_settings()` | table(setting_name, setting_value) | `pool_port`, `pool_size`, `running`, `num_pools` |
| `pool_status()` | table(pool_name, active_connections, idle_connections, waiting_clients, total_served, pool_size) | Per-pool statistics (empty in 22.0) |
| `pool_reset(pool_name text DEFAULT NULL)` | void | Reset statistics of one or all pools (superuser by default) |
| `scale_status()` | table(setting_name, setting_value) | Settings and last sample of the worker |
| `scale_activity()` | table(total_connections, active_connections, idle_connections, idle_seconds, last_activity) | Live connection counts |
| `scale_configure(suspend_after interval DEFAULT NULL, min_connections int DEFAULT NULL)` | void | Change values until the next reload (superuser by default) |
| `scale_suspend()` | text | Suspend now: marker file and `suspend_command` (superuser by default) |
