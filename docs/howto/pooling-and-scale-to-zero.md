# Connection pooling and scale-to-zero

Keep the number of server connections small, and have an idle AlohaDB instance detect inactivity and hand off to your platform to stop it, with the `pg_pool` connection pooler, application-side pooling and `pg_scale`.

`pg_pool` (AlohaDB 22.2 and later) is a connection pooler inside the server: clients connect to `pg_pool.port` (default 6432) exactly as they would to the server, and their queries run on a few shared server connections per database and role. It checks clients against the server's own `pg_hba.conf` and role passwords, so there is no separate user list, and it offers TLS with the server's certificate. `pg_scale` only detects idleness and runs a command; stopping and starting the server is up to you.

## What you need

- AlohaDB 22.2 or later installed in `/opt/alohadb` with a data directory `/opt/alohadb/data` (examples use `psql -p 5432 -d app`).
- Superuser access to edit `postgresql.conf` and restart the server.
- A database for the `pg_scale` worker to connect to: `pg_scale.database`, by default `postgres` (`initdb` creates it).
- For scale-to-zero: something that can start the server again when traffic returns (a service manager, a container platform or a script). AlohaDB does not wake up by itself.
- For the Python example: Python 3 with `psycopg` and `psycopg_pool` (`pip install "psycopg[binary]" psycopg_pool`).

## Step 1 — Load the extensions

Add the libraries to `/opt/alohadb/data/postgresql.conf` (keep any you already load):

```ini
shared_preload_libraries = 'pg_pool, pg_scale'

pg_pool.port = 6432              # the pooler's port (default 6432)
pg_pool.size = 20                # server connections per database and role (default 20)
pg_pool.mode = transaction       # or session (default transaction)

pg_scale.auto_suspend = off      # turned on in Step 5
pg_scale.suspend_after = 5min    # idle time before suspending (10s to 24h)
pg_scale.min_connections = 0     # suspend only with at most this many client connections
#pg_scale.check_interval = 10s   # how often the worker samples activity (1s to 1h)
#pg_scale.marker_file = 'pg_suspended'   # written on suspend; relative to the data directory
#pg_scale.database = 'postgres'  # database the worker connects to (restart)
```

`shared_preload_libraries` and `pg_scale.database` need a **restart**; the other `pg_pool.*` and `pg_scale.*` settings can later be changed with a **reload** (`SELECT pg_reload_conf();`).

```sh
/opt/alohadb/bin/pg_ctl -D /opt/alohadb/data restart
```

The log shows both workers:

```
LOG:  pg_pool: accepting connections on port 6432 (transaction pooling, 20 server connections per pool)
LOG:  pg_scale: background worker started (suspend_after=300s, auto_suspend=off)
```

Then create the SQL functions in the database you manage the server from:

```sql
CREATE EXTENSION pg_pool;
CREATE EXTENSION pg_scale;
```

## Step 2 — Connect through pg_pool

`pg_pool` listens on `pg_pool.port` at the same addresses as the server (`listen_addresses`, or `pg_pool.listen_addresses`), and on a Unix socket for that port next to the server's. Point clients at it instead of `5432`:

```sh
/opt/alohadb/bin/psql "host=localhost port=6432 dbname=app user=web" -c 'SELECT current_user'
```

**How clients log in.** `pg_pool` looks up the client's address, database and role in the server's `pg_hba.conf` (reloaded with the server's configuration) and does what the matching line says:

| `pg_hba.conf` method | What `pg_pool` does |
|---|---|
| `scram-sha-256`, `md5` | SCRAM-SHA-256 against the role's stored password, with channel binding over TLS. The role's password must be stored as SCRAM (the default since `password_encryption = 'scram-sha-256'`). |
| `password` | Asks for the password in clear text and checks it. Use it only over TLS. |
| `trust` | Lets the client in without a password. |
| `peer` | Unix socket only: the operating-system user must match (or be mapped in `pg_ident.conf`). |
| `reject`, no matching line | Refuses the client with the server's message. |
| anything else (`cert`, `ldap`, `gss`, ...) | Refuses the client: `pg_pool does not support the "..." authentication method`. |

**How pg_pool reaches the server.** It opens server connections with the client's role over the server's Unix socket (or `127.0.0.1` on systems without one; `pg_pool.server_host` changes this), so the server's `pg_hba.conf` must also accept that local connection. A SCRAM login lends `pg_pool` the client's SCRAM keys, which it reuses to log in to the server as that role without ever seeing or storing the password. This works with the default `local all all scram-sha-256` (or `trust`) line. Clients that log in with `trust` or `peer` give `pg_pool` no credentials, so their server connections need a `trust` or `peer`-mapped local line.

**TLS.** With `ssl = on` in the server, `pg_pool` offers TLS with the same `ssl_cert_file`, `ssl_key_file`, `ssl_ciphers`, `ssl_groups` (including the hybrid post-quantum `X25519MLKEM768` key exchange) and `ssl_min_protocol_version`, both after an SSL request and with `sslnegotiation=direct`. `sslmode=verify-full` checks the server's certificate as usual. The connection from `pg_pool` to the server is local and not encrypted.

**Pool modes.** A pool is a database and role (plus any `options` the client sends at startup). In `transaction` mode (the default) a client holds a server connection only for the length of a transaction, or one statement outside a transaction, so a few server connections serve many clients. In `session` mode a client keeps its server connection until it disconnects; the connection is reset with `DISCARD ALL` before the next client gets it. Clients beyond `pg_pool.size` busy server connections wait, for up to `pg_pool.wait_timeout`.

In transaction mode, `pg_pool` carries for each client the settings the server reports to clients (`application_name`, `client_encoding`, `DateStyle`, `IntervalStyle`, `TimeZone`, `search_path`, `default_transaction_read_only`) and sets them on whichever server connection the client gets next.

A client that creates a named prepared statement (a driver's server-side prepared statement, `PQprepare`, or SQL `PREPARE`) or runs `LISTEN` is **pinned**: from then on it keeps its server connection until it disconnects, as in session mode, and the connection is reset with `DISCARD ALL` afterwards. Its statements keep working, but that client no longer shares the connection. To keep clients shared, turn off automatic server-side prepares in the driver (for example `prepare_threshold=None` in psycopg, `prepareThreshold=0` in the JDBC driver, `statement_cache_capacity=0` in asyncpg); unnamed statements, which drivers use for parameterised queries, do not pin. `pgbench -M prepared` pins every client, so use `-M extended` to measure pooling.

What does **not** carry over between transactions in transaction mode, because the next transaction may run on a different server connection: other `SET` commands (use `SET LOCAL` inside the transaction, startup `options`, or `ALTER ROLE ... SET`), session advisory locks, temporary tables and `WITH HOLD` cursors. Use `session` mode, or connect to the server port, for clients that need them.

Check the pools:

```sql
SELECT * FROM pool_status();
```

```
 pool_name | active_connections | idle_connections | waiting_clients | total_served | pool_size | client_connections
-----------+--------------------+------------------+-----------------+--------------+-----------+--------------------
 app/web   |                  1 |                2 |               0 |        15042 |        20 |                 40
```

`total_served` counts transactions in transaction mode and sessions in session mode. Statistics are updated about once a second. `pool_reset('app/web')` (or `pool_reset()` for all pools) sets `total_served` back to zero. `pool_settings()` shows the port, size, mode, whether the pooler is accepting connections, and the total client and server connections.

## Step 3 — Pool connections in the application

Applications can also pool connections themselves, with or without `pg_pool`. A client-side pool lets many threads or requests share a few server connections. With `psycopg_pool`, 200 requests from 20 threads use at most 5 server connections:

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

The `pg_scale` worker samples `pg_stat_activity` every `pg_scale.check_interval` (default 10 seconds; client backends only, background workers are not counted):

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

Idle time counts from the last time the worker saw activity (or from server start). Activity is a session that is running a statement at the time of a sample, or any new session since the previous sample (counted from `pg_stat_database.sessions`), so a short connection between two samples is seen. A statement that starts and finishes between two samples, in a session that was already open, is not.

An idle but open connection counts towards `current_connections`, so with `min_connections = 0` a forgotten session keeps the server awake. Close idle sessions on the server side with the standard `idle_session_timeout` (milliseconds), for example for the application role:

```sql
ALTER ROLE web SET idle_session_timeout = 60000;
```

The session is then ended with `FATAL:  terminating connection due to idle-session timeout`. Keep the client pool's `max_idle` below this value so the pool closes connections before the server does.

## Step 5 — Turn on auto-suspend

A suspend does two things, and nothing else:

1. writes the marker file `pg_scale.marker_file`, by default `pg_suspended` in the data directory (content `suspended`), and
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

Your platform starts the server again (`/opt/alohadb/bin/pg_ctl -D /opt/alohadb/data start`) when it is needed. `pg_scale` removes a marker file left from before when its worker starts. Note that the idle timer starts at server start, so a server that nobody connects to within `suspend_after` suspends again.

If the server was not stopped, new activity after a suspend (a new session, or a running statement) clears the suspended state and removes the marker file, and auto-suspend is armed again. The log shows `LOG:  pg_scale: activity after suspend, resumed`. This includes the next statement of the session that called `scale_suspend()`.

The marker file is set with `pg_scale.marker_file` (superuser only; reload). A relative path is relative to the data directory, so each cluster on a host has its own. An absolute path, for example `/run/alohadb/suspended`, lets a platform watch a fixed place. An empty value writes no marker. The file is created with mode 0600 and never written through a symbolic link.

Instead of stopping the server you can let the command notify your platform (for example `touch /opt/alohadb/run/suspend-requested`) and let the platform decide.

To suspend by hand (writes the marker, runs the command):

```sql
SELECT scale_suspend();
```

```
 Marker file written to pg_suspended. Suspend command executed successfully.
```

`scale_configure(suspend_after => '10 minutes', min_connections => 1)` changes the values in shared memory without editing the configuration. They stay until the server restarts, or until the same setting is changed in the configuration and reloaded. A reload that changes other settings keeps them.

## Step 6 — Allow operators to use the management functions

`scale_suspend()` (which runs `pg_scale.suspend_command`), `scale_configure()` and `pool_reset()` are not executable by `PUBLIC`: only superusers may call them, and other roles get `ERROR:  permission denied for function scale_suspend`. Grant them to an operations role if needed:

```sql
CREATE ROLE ops NOLOGIN;
GRANT EXECUTE ON FUNCTION scale_suspend(), scale_configure(interval, int), pool_reset(text) TO ops;
```

The status functions (`scale_status()`, `scale_activity()`, `pool_settings()`, `pool_status()`) remain readable by every role. Databases that created `pg_scale` or `pg_pool` 1.0 with an early 22.0 build get these defaults with `ALTER EXTENSION pg_scale UPDATE;` and `ALTER EXTENSION pg_pool UPDATE;` (the update to `pg_pool` 1.2 also adds the `client_connections` column to `pool_status()`).

For per-client request limits (token bucket, sliding window), see `pg_ratelimit` in [kv-cache.md](kv-cache.md).

## Check that it works

```sql
SELECT setting_name, setting_value FROM scale_status()
WHERE setting_name IN ('auto_suspend_enabled', 'suspend_after_secs', 'suspended');
SELECT * FROM pool_settings();
```

`running` is `true` once `pg_pool` accepts connections. Connect through `pg_pool.port` and check that `pool_status()` shows your database and role with `total_served` going up.

Then close all client connections (including pools) and watch the log for `pg_scale: auto-suspending database` after `suspend_after` plus up to `pg_scale.check_interval`. The marker file `pg_suspended` then exists in the data directory; connect again and, within `pg_scale.check_interval`, it is gone and `suspended` is `false`.

## Troubleshooting

- `ERROR:  permission denied for function scale_suspend` (or `scale_configure`, `pool_reset`): call it as a superuser or grant it (Step 6).
- `Connection refused` on port 6432 (`pg_pool.port`): `pg_pool` is not in `shared_preload_libraries`, the server was not restarted, or the port is taken (the log says `pg_pool: could not listen on ... port 6432` and retries every 10 seconds). Clients on other machines also need `listen_addresses` (or `pg_pool.listen_addresses`) to include an outside address.
- `FATAL:  pg_pool needs a SCRAM-SHA-256 password for user "..."`: the role's password is stored as MD5, which cannot be passed on to the server. Run `SET password_encryption = 'scram-sha-256'` and set the password again with `ALTER ROLE ... PASSWORD`.
- `FATAL:  pg_pool: could not connect to the server: ...`: the client logged in to `pg_pool` but the server refused the pooler's connection; the rest of the message is the server's reason (for example `database "x" does not exist`, or a `pg_hba.conf` line for local connections that does not allow the role; see Step 2).
- `FATAL:  pg_pool does not support the "cert" authentication method` (or `ldap`, `gss`, ...): use `scram-sha-256` for the lines that match pooler clients, or connect to the server port.
- `FATAL:  pg_pool: no server connection became free within 120 seconds (pg_pool.wait_timeout)`: all `pg_pool.size` server connections of that database and role stayed busy, often because clients hold transactions open. Raise `pg_pool.size`, shorten transactions, or set `idle_in_transaction_session_timeout`.
- `FATAL:  sorry, too many clients already` from `pg_pool`: raise `pg_pool.max_client_connections`.
- A setting, temporary table or advisory lock seems to disappear between statements: transaction mode (Step 2). Use `session` mode for that client.
- Many clients wait although the server is idle, and `pool_status()` shows all `active_connections` in use: clients pinned by server-side prepared statements or `LISTEN` each hold a server connection (Step 2). Turn off automatic prepares in the driver, or raise `pg_pool.size`.
- `ERROR:  pg_pool must be loaded via shared_preload_libraries` or `ERROR:  pg_scale shared memory not initialized` / `HINT:  Add pg_scale to shared_preload_libraries.`: add the library and restart.
- `ERROR:  suspend_after must be at least 10 seconds` (or `at most 24 hours`) from `scale_configure`: use a value in that range.
- The suspend is cleared right after `scale_suspend()`: any activity after the suspend, including the next statement in the same session, resumes. Your platform should act on the marker file or the `suspend_command`, not poll `scale_status()` later.
- Auto-suspend never fires at all: check `current_connections` in `scale_status()`; open idle connections (client pools, monitoring agents, a forgotten `psql`) keep the server awake. Use `idle_session_timeout` (Step 4) or raise `pg_scale.min_connections`.
- `scale_configure` values are lost: the server restarted, or the same setting was changed in the configuration and reloaded.
- `WARNING:  pg_scale: could not write suspend marker file "...": ...`: the directory of `pg_scale.marker_file` does not exist or is not writable by the server's OS user, or the path is a symbolic link (`Too many levels of symbolic links`, refused on purpose).
- `FATAL:  database "postgres" does not exist` from the `pg_scale` worker: set `pg_scale.database` to an existing database and restart.
- `could not access file "": No such file or directory` at startup: `ALTER SYSTEM SET shared_preload_libraries = ''` writes an empty library name; remove the line from `postgresql.auto.conf`.

## Reference

### Settings

| Name | Default | When it takes effect | Meaning |
|---|---|---|---|
| `shared_preload_libraries` | empty | Restart | Must include `pg_pool` and/or `pg_scale` |
| `pg_pool.port` | `6432` | Reload | Port of the pooler (TCP, and a Unix socket in the first of `unix_socket_directories`) |
| `pg_pool.listen_addresses` | empty | Reload | Addresses the pooler listens on; empty = same as `listen_addresses` |
| `pg_pool.size` | `20` | Reload | Server connections per pool (database and role), 1 to 10000 |
| `pg_pool.mode` | `transaction` | Reload (new clients) | `transaction` or `session` |
| `pg_pool.max_client_connections` | `1000` | Reload | Client connections the pooler accepts |
| `pg_pool.wait_timeout` | `120` (s) | Reload | Disconnect a client that waited this long for a server connection; 0 = wait forever |
| `pg_pool.idle_timeout` | `600` (s) | Reload | Close server connections idle in the pool this long; 0 = keep |
| `pg_pool.tls` | `on` | Reload | Offer TLS to clients when the server has `ssl = on` |
| `pg_pool.server_host` | empty | Reload | Where the pooler reaches the server; empty = the first of `unix_socket_directories`, or `127.0.0.1` |
| `pg_scale.auto_suspend` | `off` | Reload | Suspend automatically when idle |
| `pg_scale.suspend_after` | `3600` (1h) | Reload | Idle seconds before suspending (10 to 86400; units like `5min` accepted) |
| `pg_scale.min_connections` | `0` | Reload | Suspend only with at most this many client connections |
| `pg_scale.suspend_command` | empty | Reload | Shell command run on suspend, as the server's OS user |
| `pg_scale.marker_file` | `pg_suspended` | Reload (superuser only) | File written on suspend and removed on resume; relative to the data directory; empty = none |
| `pg_scale.check_interval` | `10` (s) | Reload | How often the worker samples activity (1 s to 1 h) |
| `pg_scale.database` | `postgres` | Restart | Database the worker connects to |
| `idle_session_timeout` | `0` (off) | Session / role | Ends sessions idle outside a transaction (PostgreSQL setting) |

### Functions

| Function | Returns | Meaning |
|---|---|---|
| `pool_settings()` | table(setting_name, setting_value) | `pool_port`, `pool_size`, `pool_mode`, `running`, `num_pools`, `client_connections`, `server_connections` |
| `pool_status()` | table(pool_name, active_connections, idle_connections, waiting_clients, total_served, pool_size, client_connections) | One row per pool (`database/role`) |
| `pool_reset(pool_name text DEFAULT NULL)` | void | Set `total_served` of one or all pools back to zero (superuser by default) |
| `scale_status()` | table(setting_name, setting_value) | Settings and last sample of the worker |
| `scale_activity()` | table(total_connections, active_connections, idle_connections, idle_seconds, last_activity) | Live connection counts |
| `scale_configure(suspend_after interval DEFAULT NULL, min_connections int DEFAULT NULL)` | void | Change values until a restart or a configuration change of the same setting (superuser by default) |
| `scale_suspend()` | text | Suspend now: marker file and `suspend_command` (superuser by default) |
