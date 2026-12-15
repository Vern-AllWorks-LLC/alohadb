# High availability with streaming replication and a commit quorum

Run a primary with two hot standbys, make every commit wait until at least one standby has it, and promote a standby by hand when the primary fails.

## What you need

- AlohaDB 22.1 unpacked in `/opt/alohadb`.
- For a test on one machine: three data directories and three free ports. This guide uses `/opt/alohadb/data1` (port 5432, the primary), `/opt/alohadb/data2` (port 5442) and `/opt/alohadb/data3` (port 5452). In production, put each node on its own host with the same port and replace `localhost` with the host names.
- Run every command as the operating-system user that owns `/opt/alohadb` (the server refuses to run as root), from `/opt/alohadb`.

What you get: every committed transaction is on the primary and on at least one standby before the client sees `COMMIT`; both standbys answer read-only queries; when the primary fails you promote a standby with one SQL call and point the rest of the cluster at it. Promotion is manual: AlohaDB 22.1 does not elect a new primary by itself (see the note under Reference).

## Step 1 — Create and configure the primary

```sh
cd /opt/alohadb
bin/initdb -D /opt/alohadb/data1 --auth-local=peer --auth-host=scram-sha-256
```

Data checksums are on by default; leave them on, because `pg_rewind` (Step 6) needs them (or `wal_log_hints = on`).

Add to `/opt/alohadb/data1/postgresql.conf`:

```ini
port = 5432
listen_addresses = 'localhost'   # production: the address the standbys connect to
wal_level = replica              # the default; logical also works
max_wal_senders = 10
hot_standby = on                 # standbys answer read-only queries
```

Allow the replication user to connect. Append to `/opt/alohadb/data1/pg_hba.conf`:

```ini
host  replication  replicator  127.0.0.1/32  scram-sha-256
host  replication  replicator  ::1/128       scram-sha-256
```

Start the server and create the replication role and one physical replication slot per standby (a slot keeps the WAL a standby still needs, even while it is down):

```sh
bin/pg_ctl -D /opt/alohadb/data1 -l /opt/alohadb/data1.log -w start
bin/psql -p 5432 -d postgres
```

```sql
CREATE ROLE replicator WITH REPLICATION LOGIN;
\password replicator
SELECT pg_create_physical_replication_slot('node2');
SELECT pg_create_physical_replication_slot('node3');
```

`\password` asks for the password and sends it hashed, so it does not end up in your shell or psql history. Store it for the standbys in a password file readable only by you:

```sh
echo 'localhost:*:replication:replicator:<replication password>' >> ~/.pgpass
chmod 600 ~/.pgpass
```

## Step 2 — Clone the two standbys

`pg_basebackup -R` copies the primary and writes `standby.signal` plus `primary_conninfo` and `primary_slot_name` into the copy's `postgresql.auto.conf`. The `application_name` in the connection string is the name the primary uses for this standby in Step 3.

```sh
bin/pg_basebackup -d "host=localhost port=5432 user=replicator application_name=node2" \
    -D /opt/alohadb/data2 -R -X stream -S node2 -P
echo "port = 5442" >> /opt/alohadb/data2/postgresql.conf
bin/pg_ctl -D /opt/alohadb/data2 -l /opt/alohadb/data2.log -w start

bin/pg_basebackup -d "host=localhost port=5432 user=replicator application_name=node3" \
    -D /opt/alohadb/data3 -R -X stream -S node3 -P
echo "port = 5452" >> /opt/alohadb/data3/postgresql.conf
bin/pg_ctl -D /opt/alohadb/data3 -l /opt/alohadb/data3.log -w start
```

The `port` lines are only needed because all three nodes share one machine. On the primary:

```sql
SELECT application_name, state, sync_state FROM pg_stat_replication ORDER BY 1;
```

```sh
 application_name |   state   | sync_state
------------------+-----------+------------
 node2            | streaming | async
 node3            | streaming | async
```

## Step 3 — Require a commit quorum

On the primary (`bin/psql -p 5432 -d postgres`):

```sql
ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 (node2, node3)';
SELECT pg_reload_conf();
SELECT application_name, sync_state FROM pg_stat_replication ORDER BY 1;
```

```sh
 application_name | sync_state
------------------+------------
 node2            | quorum
 node3            | quorum
```

`ANY 1 (...)` means: a commit returns once any one of the listed standbys has flushed it, so with three nodes every acknowledged transaction survives the loss of any single node. Use `ANY 2 (node2, node3)` to wait for both, or `FIRST 1 (node2, node3)` to prefer `node2` and use `node3` only when `node2` is gone. A reload is enough.

How long a commit waits is set by `synchronous_commit` (per server, role, session or transaction):

| `synchronous_commit` | The commit returns when the quorum has ... |
|---|---|
| `on` (default) | flushed the WAL to disk |
| `remote_write` | written the WAL (not yet flushed) |
| `remote_apply` | replayed it, so a following read on that standby sees the change |
| `local` / `off` | nothing: no waiting for standbys for this transaction |

```sql
SET synchronous_commit = remote_apply;   -- read-your-writes on the standbys
```

## Step 4 — Connect clients

Applications list all three nodes and let libpq find the one that accepts writes:

```sh
bin/psql "host=localhost,localhost,localhost port=5432,5442,5452 dbname=postgres target_session_attrs=read-write"
```

Use `target_session_attrs=standby` (or `prefer-standby`) for read-only traffic. After a failover the same connection string reaches the new primary without changes.

## Step 5 — Fail over to a standby

When the primary is gone (here simulated with an immediate stop):

```sh
bin/pg_ctl -D /opt/alohadb/data1 -m immediate stop
```

1. Promote `node2`:

   ```sh
   bin/psql -p 5442 -d postgres -c "SELECT pg_promote()"
   ```

   It returns `t` once `node2` accepts writes.

2. On the new primary, create slots for the other nodes and restore the commit quorum:

   ```sql
   SELECT pg_create_physical_replication_slot('node3');
   SELECT pg_create_physical_replication_slot('node1');
   ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 (node1, node3)';
   SELECT pg_reload_conf();
   ```

   Until a standby connects, commits on `node2` wait (see Troubleshooting). If you must accept writes with no standby, set `synchronous_standby_names = ''` first.

3. Point `node3` at the new primary (a reload is enough):

   ```sh
   bin/psql -p 5452 -d postgres
   ```

   ```sql
   ALTER SYSTEM SET primary_conninfo = 'host=localhost port=5442 user=replicator application_name=node3';
   SELECT pg_reload_conf();
   ```

   `node3` follows the new timeline by itself; its log shows `new target timeline is 2` and `restarted WAL streaming at ... on timeline 2`.

Never start the old primary as a primary again while `node2` is in use: that splits the cluster into two diverging copies.

## Step 6 — Bring the old primary back as a standby

`pg_rewind` discards the old primary's transactions that never reached `node2` and makes it a copy of the new primary. The source connection needs a superuser (or a role granted the functions `pg_rewind` uses):

```sh
bin/pg_rewind -D /opt/alohadb/data1 \
    --source-server="host=localhost port=5442 user=postgres dbname=postgres" -R --progress
```

```sh
pg_rewind: Done!
```

`-R` writes `standby.signal`. `pg_rewind` also copies the configuration files of `node2` (`postgresql.conf`, `postgresql.auto.conf`, `pg_hba.conf`), so on a single machine restore the port before starting:

```sh
echo "port = 5432" >> /opt/alohadb/data1/postgresql.conf
bin/pg_ctl -D /opt/alohadb/data1 -l /opt/alohadb/data1.log -w start
bin/psql -p 5432 -d postgres
```

Then replace the settings copied from `node2`:

```sql
ALTER SYSTEM SET primary_conninfo = 'host=localhost port=5442 user=replicator application_name=node1';
ALTER SYSTEM SET primary_slot_name = 'node1';
ALTER SYSTEM RESET synchronous_standby_names;
SELECT pg_reload_conf();
```

## Check that it works

On the current primary:

```sql
SELECT application_name, state, sync_state FROM pg_stat_replication ORDER BY 1;
SELECT slot_name, active FROM pg_replication_slots;
```

Every standby shows `streaming` / `quorum` and every slot `active = t`. On each standby, `SELECT pg_is_in_recovery()` returns `t`, and the rows you insert on the primary are visible there.

To see the quorum at work, stop both standbys and commit on the primary: the `INSERT` does not return, and `pg_stat_activity` shows the session waiting:

```sql
SELECT pid, wait_event_type, wait_event FROM pg_stat_activity WHERE wait_event = 'SyncRep';
```

```sh
  pid   | wait_event_type | wait_event
--------+-----------------+------------
 148476 | IPC             | SyncRep
```

Start one standby and the `INSERT` returns at once.

## Troubleshooting

- **A commit hangs.** No standby in `synchronous_standby_names` is connected. If you cancel the query (Ctrl+C), the client gets

  ```sh
  WARNING:  canceling wait for synchronous replication due to user request
  DETAIL:  The transaction has already committed locally, but might not have been replicated to the standby.
  ```

  The transaction is not rolled back. Bring a standby back, or temporarily set `synchronous_standby_names = ''` and reload.
- **`FATAL:  could not start WAL streaming: ERROR:  replication slot "node2" does not exist`** in a standby's log: `primary_slot_name` names a slot that does not exist on the server it connects to (typical after a failover or `pg_rewind`). Create the slot on the primary or set `primary_slot_name` to the right one and reload.
- **`FATAL:  could not create any TCP/IP sockets`** when starting a rewound node on a single machine: `pg_rewind` copied the source's `postgresql.conf` and with it the source's `port`.
- **`ERROR:  cannot execute INSERT in a read-only transaction`**: the client is connected to a standby. Use `target_session_attrs=read-write`.
- **`pg_basebackup: unrecognized option '--application-name=...'`**: put `application_name=...` in the `-d` connection string instead.
- A standby's `sync_state` stays `async`: its `application_name` in `primary_conninfo` does not match a name in `synchronous_standby_names`.
- Inactive slots keep WAL on the primary without limit. Drop the slot of a node you retire (`SELECT pg_drop_replication_slot('node3')`), or cap it with `max_slot_wal_keep_size`.

## Reference

| Setting | Default | Takes effect | Meaning |
|---|---|---|---|
| `wal_level` | `replica` | restart | must be `replica` or `logical` for standbys |
| `max_wal_senders` | `10` | restart | maximum concurrent replication connections |
| `hot_standby` | `on` | restart | standbys accept read-only queries |
| `synchronous_standby_names` | `''` | reload | `ANY n (...)` quorum or `FIRST n (...)` priority list of standby `application_name`s; empty = asynchronous |
| `synchronous_commit` | `on` | per session or transaction | how far a commit waits: `remote_apply`, `on`, `remote_write`, `local`, `off` |
| `primary_conninfo` | `''` | reload | standby: connection string to the primary |
| `primary_slot_name` | `''` | reload | standby: replication slot to use on the primary |
| `max_slot_wal_keep_size` | `-1` | reload | maximum WAL a slot may retain (`-1` = unlimited) |
| `wal_log_hints` | `off` | restart | needed by `pg_rewind` only when data checksums are off |

Functions and programs used: `pg_create_physical_replication_slot(name)`, `pg_drop_replication_slot(name)`, `pg_promote()`, `pg_is_in_recovery()`, `pg_reload_conf()`, the views `pg_stat_replication`, `pg_replication_slots` and `pg_stat_activity`, and `bin/pg_basebackup`, `bin/pg_rewind`, `bin/pg_ctl`.

About `replication_mode = 'raft'` and the `raft_*` settings: they are accepted by AlohaDB 22.1, but in this release they do not change replication behaviour. There is no leader election, no automatic failover and no Raft commit quorum; commits wait only as set by `synchronous_standby_names`. Leave `replication_mode` at its default, `streaming`, and use the setup above.
